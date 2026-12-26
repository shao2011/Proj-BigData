# Bài học kinh nghiệm (Lessons Learned) — IT4931

Tài liệu tổng hợp đầy đủ **11 nhóm bài học kinh nghiệm** theo đúng mẫu chuẩn của môn học, đúc kết trực tiếp từ quá trình thiết kế, triển khai và tối ưu hệ thống Lambda Architecture xử lý tai nạn giao thông Hoa Kỳ.

---

### Bài học 1: Thu thập dữ liệu — Xử lý đa nguồn, chất lượng kém, dữ liệu đến trễ và trùng lặp

#### Mô tả vấn đề
- **Bối cảnh và nền tảng:** Dữ liệu US Traffic Accidents gồm 46 cột có nhiều trường bị khuyết (`NaN` ở `Precipitation(in)`, `Wind_Speed(mph)`, `City`, `Weather_Condition`), cộng thêm kịch bản thực tế có gói tin đến trễ (late-arriving events), gói tin lặp lại do cơ chế at-least-once của producer, và gói tin hỏng cấu trúc JSON.
- **Thách thức gặp phải:** Nếu producer chỉ đọc một vài cột thô và đẩy nguyên giá trị `NaN` vào JSON (tạo JSON không hợp lệ theo chuẩn RFC 8259), đồng thời tầng streaming chưa có cơ chế phân tách gói tin lỗi hoặc bản ghi trùng lặp, toàn bộ luồng rất dễ gián đoạn.
- **Tác động đến hệ thống:** Gây lỗi parse ở Spark/Cassandra (đặc biệt khi trường khóa chính bị `null`/`NaN`), sai lệch số liệu đếm khi có duplicate, hoặc làm sập cả pipeline khi gặp 1 bản ghi hỏng.

#### Cách tiếp cận đã thử
- **Cách 1:** Bỏ qua (drop âm thầm) mọi bản ghi lỗi ngay tại consumer. Nhược điểm: mất khả năng truy vết dữ liệu hỏng.
- **Cách 2:** Ép kiểu mặc định cho mọi trường. Nhược điểm: làm sai lệch giá trị thống kê (ví dụ biến `null` thành `0` cho nhiệt độ/tầm nhìn).

#### Giải pháp cuối cùng
- Chuẩn hóa payload tại `producer/producer.py` (chuyển `NaN` thành `null` hợp lệ, giữ 25 cột giá trị, gắn `event_ts` và `ingested_at`).
- Phân tách luồng ngay tại `spark_jobs/ingestion/kafka_to_hdfs.py`: bản ghi hợp lệ đi vào Bronze Parquet, bản ghi lỗi định dạng/thiếu khóa được định tuyến sang **Dead-Letter Queue** (`traffic-accidents-dlq`) kèm lý do lỗi (`dlq_reason`).
- Áp dụng `withWatermark("event_ts", "10 minutes").dropDuplicates(["id", "event_ts"])` để khử trùng lặp có giới hạn bộ nhớ state.

#### Điểm rút ra
- Luôn thiết kế DLQ ngay từ tầng ingestion; không để một "poison pill message" làm tắc nghẽn toàn bộ luồng dữ liệu.

---

### Bài học 2: Xử lý dữ liệu với Spark — Tối ưu job, quản lý bộ nhớ và phân vùng

#### Mô tả vấn đề
- **Bối cảnh và nền tảng:** Batch Layer cần tính toán 6 bảng phân tích khác nhau (State Risk, City Hotspots, Hourly Trends, Severity Pivot, Road Feature Unpivot, Anomaly Detection) từ cùng một tập dữ liệu Silver.
- **Thách thức gặp phải:** Nếu mỗi nhánh đọc lại từ đầu từ HDFS và chạy lại chuỗi UDF cleaning, toàn bộ job sẽ bị lặp lại I/O và CPU nhiều lần. Tương tự, việc union lặp lại trong vòng lặp gây độ phức tạp `O(N^2)` hoặc hardcode `.master("local[*]")` sẽ khiến ứng dụng không tận dụng được cụm Worker.
- **Tác động đến hệ thống:** Lãng phí tài nguyên cụm Spark Worker, tăng thời gian chạy batch theo cấp số nhân, hoặc gây tràn bộ nhớ executor khi shuffle dữ liệu lớn.

#### Cách tiếp cận đã thử
- **Cách 1:** Giữ `silver_df` ở dạng lazy DataFrame không cache. Đánh đổi: Spark tính lại DAG 6 lần.
- **Cách 2:** `cache()` mặc định (`MEMORY_ONLY`). Đánh đổi: Khi dữ liệu Kaggle đầy đủ lớn hơn RAM worker, các partition bị evict và phải tính lại.

#### Giải pháp cuối cùng
- Loại bỏ `.master("local[*]")` để `spark-submit --master spark://spark-master:7077` phân bổ đều executor trên các Spark Worker.
- Lưu Silver DataFrame bằng `persist(StorageLevel.MEMORY_AND_DISK)` trước khi rẽ 6 nhánh phân tích và gọi `unpersist()` sau khi xong.
- Bật Adaptive Query Execution (`spark.sql.adaptive.enabled=true`), cấu hình `spark.sql.shuffle.partitions` hợp lý, và dùng `F.broadcast()` cho bảng chiều nhỏ (`us_states_dim`, `weather_severity_dim`) thay vì để Spark shuffle dữ liệu lớn.

#### Điểm rút ra
- Chỉ `persist(MEMORY_AND_DISK)` cho DataFrame được tái sử dụng nhiều lần, và luôn kiểm tra Spark UI / `executedPlan` để xác nhận Broadcast Join và Partition Pruning thực sự được kích hoạt.

---

### Bài học 3: Xử lý luồng — Exactly-once, cửa sổ thời gian, quản lý state và phục hồi

#### Mô tả vấn đề
- **Bối cảnh và nền tảng:** Speed Layer phải liên tục tổng hợp dữ liệu tai nạn từ Kafka và cập nhật vào Cassandra gần thời gian thực.
- **Thách thức gặp phải:** Nếu streaming job thiếu `withWatermark`, thiếu `checkpointLocation`, hoặc gọi `DROP TABLE IF EXISTS` + `CREATE TABLE` trong mỗi micro-batch, bộ nhớ state sẽ phình vô hạn, lịch sử các cửa sổ cũ bị xóa mất và không thể khôi phục offset khi container khởi động lại.
- **Tác động đến hệ thống:** State lưu trữ trong bộ nhớ Spark tăng vô hạn theo thời gian (OOM crash khi chạy lâu), dữ liệu các cửa sổ cũ bị xóa mất sau mỗi batch, và không thể phục hồi offset Kafka khi pod khởi động lại.

#### Cách tiếp cận đã thử
- **Cách 1:** Dùng `outputMode("complete")` ghi lại toàn bộ bảng mỗi trigger. Đánh đổi: Không kết hợp được với `withWatermark` khi không giới hạn state, chi phí ghi Cassandra tăng tuyến tính theo tổng thời gian chạy.
- **Cách 2:** Dùng `outputMode("update")` không có watermark. Đánh đổi: State vẫn phình vô hạn.

#### Giải pháp cuối cùng
- Sử dụng `outputMode("update")` kết hợp `withWatermark("event_ts", "10 minutes")` để Spark tự động dọn dẹp state của các cửa sổ quá hạn.
- Cấu hình `checkpointLocation` cho từng streaming query trên HDFS (`hdfs://hdfs-namenode:9000/checkpoints/speed_layer/...`) để lưu offset và trạng thái tổng hợp.
- Ghi vào Cassandra bằng `spark-cassandra-connector` với `mode("append")` (thực chất là **idempotent upsert** theo Primary Key `(window_date, window_start, ...)`), hoàn toàn loại bỏ `DROP TABLE`.

#### Điểm rút ra
- Tính **idempotency** của sink (Cassandra upsert theo khóa chính tự nhiên của cửa sổ thời gian) kết hợp với **HDFS checkpointing** là nền tảng để đạt ngữ nghĩa end-to-end exactly-once trong Structured Streaming.

---

### Bài học 4: Lưu trữ dữ liệu — Định dạng lưu trữ, phân vùng và bài toán Small Files

#### Mô tả vấn đề
- **Bối cảnh và nền tảng:** Dữ liệu từ Kafka cần được lưu trữ lâu dài trên HDFS cho Batch Layer.
- **Thách thức gặp phải:** Nếu consumer khởi tạo SparkSession cho **mỗi 1 bản ghi Kafka** và ghi thành **1 thư mục CSV riêng lẻ** trên HDFS, hệ thống sẽ rơi vào *Small Files Problem*. Ngoài ra, ở `v1.6`, việc để cả *bulk load* batch và *Structured Streaming `FileStreamSink`* cùng ghi chung vào `/data/accidents/bronze` khiến Spark tạo thư mục `_spark_metadata`, làm trình đọc Parquet mặc định chỉ thấy các tệp streaming và bỏ qua toàn bộ 7,73 triệu dòng bulk.
- **Tác động đến hệ thống:** Tạo ra hàng trăm nghìn file nhỏ trên HDFS, làm cạn kiệt bộ nhớ NameNode (mỗi block/file tốn ~150 bytes metadata trong RAM NameNode) và làm chậm thảm hại bước đọc Batch do chi phí mở đóng file quá lớn.

#### Cách tiếp cận đã thử
- **Cách 1:** Ghi nối tiếp vào file CSV trên HDFS rồi chạy job gộp định kỳ (`batch/submit.py`). Đánh đổi: Vẫn tạo nhiều file tạm trung gian, không hỗ trợ nén cột và predicate pushdown.
- **Cách 2:** Lưu JSON nén Gzip trên HDFS. Đánh đổi: Không split được file khi đọc song song và phải đọc toàn bộ cột dù truy vấn chỉ cần 3–4 cột.

#### Giải pháp cuối cùng
- Thay thế hoàn toàn `consumer.py` bằng `spark_jobs/ingestion/kafka_to_hdfs.py` chạy micro-batch 60 giây.
- Gom nhóm dữ liệu theo `repartition(F.col("year_month"))` và lưu dưới dạng **Parquet nén Snappy**, phân vùng theo `partitionBy("year_month")` (`ADR-007` — 87 tháng thay vì > 100.000 thư mục `(event_date, state)`), đồng thời đồng bộ `spark.hadoop.dfs.replication=2`. Kết quả thực nghiệm trên 7.728.394 dòng: CSV `2,85 GiB` nén xuống còn `488,6 MB` (**giảm 83,25% dung lượng**).
- Chuẩn hóa parser timestamp (`parse_timestamp_col`) để xử lý chuỗi nanosecond (`2022-02-09 18:55:00.000000000`) trong tập full Kaggle mà không gặp `SparkUpgradeException` trên Spark 3.5.
- Xử lý triệt để xung đột `_spark_metadata` trong `v1.7` (`ADR-009`) bằng cách tách đường dẫn ghi thành `/data/accidents/bronze/bulk` (batch/backfill) và `/data/accidents/bronze/stream` (`FileStreamSink`), kết hợp helper `read_bronze_df` đẩy bộ lọc `year_month`, `event_date`, `state` xuống từng nhánh trước khi `unionByName(..., allowMissingColumns=True)`.

#### Điểm rút ra
- Parquet + Snappy + phân vùng hợp lý (không quá nhỏ, tránh over-partitioning) giúp vừa giải quyết triệt để bài toán Small Files trên NameNode, vừa hỗ trợ **Column Pruning** và **Partition Pruning** cho Spark Batch.
- Không bao giờ ghi trộn đầu ra *batch Parquet* với *Structured Streaming `FileStreamSink`* vào cùng một thư mục trên Data Lake; luôn cô lập nhánh `stream/` để giữ trọn đảm bảo giao dịch của `_spark_metadata`.

---

### Bài học 5: Tích hợp hệ thống — Service discovery, xử lý lỗi và đồng bộ giữa các tầng

#### Mô tả vấn đề
- **Bối cảnh và nền tảng:** Hệ thống tích hợp 7 công nghệ khác nhau (Producer, Kafka, HDFS, Spark, Cassandra, Trino, Superset).
- **Thách thức gặp phải:** Khi nhiều dịch vụ cấu hình thủ công độc lập, rất dễ phát sinh lệch tên topic Kafka (hoa/thường), sai tên service seed Cassandra, lệch tên cột giữa bảng Cassandra và Superset, hoặc rò rỉ đường dẫn máy cá nhân vào script triển khai.
- **Tác động đến hệ thống:** Dịch vụ không tìm thấy nhau hoặc crash lúc runtime khi tích hợp toàn tuyến.

#### Cách tiếp cận đã thử
- **Cách 1:** Sửa tay từng biến trong code mỗi lần đổi môi trường. Đánh đổi: Dễ sai sót khi chuyển từ Docker Compose sang Kubernetes.
- **Cách 2:** Cấu hình tĩnh qua file properties riêng rẽ không có kiểm thử chéo.

#### Giải pháp cuối cùng
- Đưa toàn bộ endpoint và thông số tích hợp vào Kubernetes `ConfigMap` (`pipeline-config`) và biến môi trường chuẩn hóa (`KAFKA_BOOTSTRAP_SERVERS`, `HDFS_URI`, `CASSANDRA_HOST`, `CASSANDRA_KEYSPACE`).
- Dùng Kubernetes Headless Service (`kafka-headless`, `cassandra-headless`) cho DNS nội bộ ổn định của `StatefulSet`, và ClusterIP/NodePort cho client truy cập.
- Viết bộ test tự động `tests/unit/test_configs.py` kiểm tra chéo tên bảng Cassandra, tên topic Kafka, và cú pháp YAML giữa toàn bộ các thành phần trước khi triển khai.

#### Điểm rút ra
- Coi cấu hình tích hợp (schema, tên topic, tên service) là "hợp đồng" chung và kiểm chứng tự động bằng test tĩnh giúp triệt tiêu 80% lỗi tích hợp trước khi chạy cụm.

---

### Bài học 6: Tối ưu hiệu năng — Cache, chiến lược Join và phân bổ tài nguyên

#### Mô tả vấn đề
- **Bối cảnh và nền tảng:** Khi xử lý tập dữ liệu lớn (hàng trăm nghìn đến hàng triệu dòng Kaggle), bước join bảng sự kiện với bảng thông tin bang/thời tiết và tính toán baseline Z-score là điểm nghẽn chính.
- **Thách thức gặp phải:** Default Spark join dễ dẫn đến shuffle toàn bộ bảng sự kiện lớn hoặc cấp phát bộ nhớ executor không phù hợp với worker pod limit trên Kubernetes.
- **Tác động đến hệ thống:** Thời gian chạy Batch tăng cao, xuất hiện hiện tượng *spill to disk* hoặc OOMKilled trên pod Spark Worker.

#### Cách tiếp cận đã thử
- **Cách 1:** Để Spark tự quyết định thuật toán join mà không kiểm tra kế hoạch thực thi. Đánh đổi: Khi thống kê bảng chưa có hoặc bảng hơi vượt ngưỡng, Spark có thể chọn Sort-Merge Join cho bảng nhỏ 50 dòng.
- **Cách 2:** Tăng giới hạn RAM một container duy nhất. Đánh đổi: Không tận dụng được xử lý song song phân tán.

#### Giải pháp cuối cùng
- Chủ động dùng `F.broadcast()` cho bảng nhỏ (`us_states_dim`, `weather_severity_dim`) và `hint("merge")` (Sort-Merge Join) cho cặp bảng lớn `(daily_city_hour x baseline)`.
- Khi chạy full 7,73M dòng, phát hiện *data skew* mạnh ở bang `CA` (~1,74M dòng) khiến `repartition(16, "state")` gây `SparkOutOfMemoryError` ở cấu hình `1W × 2c/3G` và `1,66 GB` disk spill ở `2W × 2c/3G` (`277,9s`). Khắc phục bằng `repartition(64, "state", "year_month")` + `AQE skewJoin` + nâng worker lên `4W × 4c/8G` (`6G` executor) → **triệt tiêu `disk_spill` về `0,0 MB`** và giảm thời gian Batch xuống **`143,2s`** (**1,94x**).
- Với Spark MLlib trên dữ liệu mất cân bằng lớp (19,46% `Severity >= 3`), thêm `--use-class-weights` (`weightCol`) và đối chiếu `GBTClassifier` (`EXP-003`) giúp nâng `F1_pos` từ `0,0171` lên **`0,5149`** (gấp **30,1 lần**) và `AUC-ROC` từ `0,7758` lên **`0,8155`** với thời gian train nhanh gấp đôi RF.

#### Điểm rút ra
- Luôn cân đối `SPARK_WORKER_MEMORY` nhỏ hơn Kubernetes container memory limit (~15–20% headroom cho off-heap và PySpark Python daemon).

---

### Bài học 7: Giám sát & gỡ lỗi — Metrics, log tập trung và phân tích nguyên nhân gốc

#### Mô tả vấn đề
- **Bối cảnh và nền tảng:** Trong hệ thống phân tán nhiều container/pod, lỗi có thể xảy ra ở tầng Kafka, Executor Spark, hoặc kết nối Cassandra mà không hiển thị rõ ở terminal client.
- **Thách thức gặp phải:** Nếu không bật `spark.eventLog.enabled` và không có hệ thống thu thập metrics tập trung, Spark History Server sẽ không có dữ liệu để phân tích stage/executor khi job chậm hoặc lỗi.
- **Tác động đến hệ thống:** Khó xác định job chậm do stage nào (data skew, GC, hay network I/O) và không có số liệu khách quan cho báo cáo.

#### Cách tiếp cận đã thử
- **Cách 1:** Chỉ đọc `kubectl logs` thủ công sau khi job lỗi. Đánh đổi: Khi pod bị khởi động lại hoặc job hoàn thành xong, chi tiết DAG/stage timeline bị mất.

#### Giải pháp cuối cùng
- Kích hoạt `spark.eventLog.enabled=true` trỏ vào volume dùng chung với **Spark History Server** (`:18081`).
- Triển khai **Prometheus + Grafana** (`k8s/07-monitoring.yaml`) scrape endpoint `/metrics/prometheus` của Spark Master và ứng dụng Spark, kết hợp `kubectl top pods` trong script benchmark.
- Ghi lại Physical Execution Plans (`explain_plans.txt`) ngay trong mỗi lần chạy Batch Layer.

#### Điểm rút ra
- Bộ ba **Spark History Server + Prometheus/Grafana + Execution Plan logs** biến việc debug hệ thống phân tán từ "đoán mò" sang phân tích định lượng theo từng stage và task.

---

### Bài học 8: Mở rộng (Scaling) — Scale ngang Spark Workers và lập kế hoạch tài nguyên

#### Mô tả vấn đề
- **Bối cảnh và nền tảng:** Khối lượng dữ liệu tăng theo thời gian (từ tập mẫu 1.3k dòng lên hàng trăm nghìn/triệu dòng), đòi hỏi hệ thống mở rộng năng lực xử lý theo chiều ngang (horizontal scaling).
- **Thách thức gặp phải:** Cấu hình `docker-compose.yml` ban đầu có số lượng worker cố định, muốn mở rộng phải sửa file cấu hình thủ công và không có cơ chế tự động co giãn theo tải CPU.
- **Tác động đến hệ thống:** Không chứng minh được khả năng mở rộng tuyến tính/gần tuyến tính của kiến trúc phân tán.

#### Cách tiếp cận đã thử
- **Cách 1:** Scale dọc (tăng CPU/RAM cho 1 worker duy nhất). Đánh đổi: Chạm trần phần cứng một node và không kiểm chứng được phân tán.

#### Giải pháp cuối cùng
- Triển khai `spark-worker` dưới dạng Kubernetes `Deployment` có thể scale tức thì bằng `kubectl scale` (`1 → 2 → 4` workers) kết hợp **HorizontalPodAutoscaler (HPA)** (`minReplicas: 2`, `maxReplicas: 6`, ngưỡng CPU 75%).
- Xây dựng script `tests/scalability/run_scalability_test.sh` tự động tạo dữ liệu mở rộng (`data_amplifier.py`), chạy batch qua các mức 1/2/4 workers và ghi nhận `duration_sec` + `speedup_vs_1w` vào CSV.

#### Điểm rút ra
- Tách stateless compute (`spark-worker` Deployment) khỏi stateful storage (`HDFS`, `Kafka`, `Cassandra` StatefulSets) giúp việc scale ngang tầng tính toán trên Kubernetes diễn ra nhanh chóng và an toàn.

---

### Bài học 9: Chất lượng dữ liệu & kiểm thử — Unit test, Integration test và Benchmark

#### Mô tả vấn đề
- **Bối cảnh và nền tảng:** Dự án gồm nhiều thành phần Python, SQL, CQL và hàng loạt file YAML Kubernetes; việc chỉnh sửa một cột dữ liệu hoặc một tham số cấu hình rất dễ làm gãy thành phần khác.
- **Thách thức gặp phải:** Trước đây toàn bộ việc kiểm thử chỉ thực hiện bằng tay sau khi bật hết container, tốn nhiều thời gian khởi động cụm mỗi khi sửa một lỗi nhỏ.
- **Tác động đến hệ thống:** Chu kỳ phát triển chậm, dễ phát sinh lỗi ngầm giữa schema Cassandra, Spark job và Superset.

#### Cách tiếp cận đã thử
- **Cách 1:** Viết test phụ thuộc trực tiếp vào PySpark và cụm Docker đang chạy. Đánh đổi: Không chạy được nhanh trên máy dev nhẹ hoặc CI không có cụm.

#### Giải pháp cuối cùng
- Tách toàn bộ logic nghiệp vụ thuần Python vào `spark_jobs/common/logic.py` (không phụ thuộc PySpark) để chạy **unit test tức thì** (`tests/unit/test_transformations.py`).
- Xây dựng **cross-config consistency tests** (`tests/unit/test_configs.py`) kiểm tra toàn bộ YAML, sự khớp nối tên bảng giữa `cassandra/schema.cql` ↔ `spark_jobs` ↔ `trino/lambda_views.sql` ↔ `superset/dashboard_spec.json`, và cấm `.master("local")` hoặc `DROP TABLE`.

#### Điểm rút ra
- Thiết kế "Pure-Python Core + Thin PySpark Wrapper" giúp kiểm thử logic nghiệp vụ nhanh gấp hàng chục lần mà vẫn đảm bảo hành vi nhất quán khi đóng gói lên cụm Spark.

---

### Bài học 10: Bảo mật & quản trị — Tách cấu hình nhạy cảm, quyền chạy container và quản trị dữ liệu

#### Mô tả vấn đề
- **Bối cảnh và nền tảng:** Các container hiện đại như `apache/spark:3.5.1` chạy dưới user không phải root (`uid=185`), còn Superset và các hệ thống dữ liệu cần phân tách secret và tránh gán quyền quá rộng hoặc hardcode mật khẩu/đường dẫn cá nhân.
- **Thách thức gặp phải:** Nếu không xử lý quyền thư mục `.ivy2` hoặc đường dẫn mount trên container non-root, `spark-submit --packages` sẽ lỗi permission denied khi tải Maven dependencies; đồng thời việc hardcode đường dẫn cá nhân hoặc chạy mặc định dưới user `root` gây rủi ro bảo mật khi triển khai cụm dùng chung.
- **Tác động đến hệ thống:** Job Spark thất bại ngay lúc khởi chạy hoặc gây rủi ro bảo mật khi triển khai lên cụm dùng chung.

#### Cách tiếp cận đã thử
- **Cách 1:** Đổi securityContext ép container Spark chạy với `runAsUser: 0` (root). Đánh đổi: Vi phạm nguyên tắc least-privilege trên Kubernetes.

#### Giải pháp cuối cùng
- Giữ container chạy non-root, cấu hình tường minh `--conf spark.jars.ivy=/tmp/.ivy2` và thư mục events `/tmp/spark-events` có quyền ghi rõ ràng.
- Loại bỏ toàn bộ đường dẫn cá nhân khỏi mã nguồn, quản lý tham số tập trung qua ConfigMap/biến môi trường, và tách riêng `schema.cql` (idempotent) với `reset_schema.cql` (destructive) để tránh thao tác nhầm xóa dữ liệu production.

#### Điểm rút ra
- Tuân thủ nguyên tắc least-privilege và tách biệt script khởi tạo an toàn (idempotent) khỏi script xóa dữ liệu (destructive) là thói quen bắt buộc khi vận hành hệ thống dữ liệu trên Kubernetes.

---

### Bài học 11: Chịu lỗi — Nhân bản dữ liệu, phục hồi pod và duy trì dịch vụ

#### Mô tả vấn đề
- **Bối cảnh và nền tảng:** Một hệ thống dữ liệu lớn phân tán phải tiếp tục hoạt động hoặc tự phục hồi khi một broker Kafka, một Spark worker, một node Cassandra hoặc một DataNode HDFS gặp sự cố.
- **Thách thức gặp phải:** Nếu chỉ chạy 1 node Cassandra (`RF=1`) hoặc thiếu nhân bản ở HDFS/Kafka, chỉ cần 1 container dừng là toàn bộ hệ thống ngừng hoạt động và mất dữ liệu.
- **Tác động đến hệ thống:** Single Point of Failure (SPOF) ở tầng lưu trữ và không đáp ứng được bài kiểm thử fault-tolerance của môn học.

#### Cách tiếp cận đã thử
- **Cách 1:** Chỉ tăng `replicas` trên Kubernetes mà không thiết lập nhân bản ở tầng ứng dụng (`RF=1`, không anti-affinity). Đánh đổi: Các pod có thể dồn vào cùng 1 node và dữ liệu vẫn mất khi 1 pod chết.

#### Giải pháp cuối cùng
- Thiết kế nhân bản đồng bộ từ tầng ứng dụng đến tầng hạ tầng và đã kiểm chứng thực tế trên Docker Compose 3-node HA (tất cả `RPO = 0`):
  - **Kafka (`RTO = 14,29s`):** 3 brokers, `replication_factor=2`, `min.insync.replicas=2` (đọc liên tục khi mất 1 broker, ghi tạm dừng để bảo toàn CP/durability tới khi phục hồi).
  - **HDFS (`RTO = 3,61s`):** 2–3 DataNodes, `dfs.replication=2`; dùng `-Ddfs.client.use.datanode.hostname=false` để tránh `UnresolvedAddressException` khi Docker DNS xóa hostname container vừa dừng.
  - **Cassandra (`RTO = 10,81s`):** 3 nodes, `replication_factor=2`, `LOCAL_ONE` đọc/ghi zero-downtime.
  - **Spark (`RTO = 5,71s`):** Task retry tự động theo DAG lineage khi mất 1 worker giữa job (`1,76M` dòng hoàn tất `exit=0`).
- Cung cấp 4 kịch bản chaos test tự động trong `tests/fault_tolerance/` để đo đạc thời gian phục hồi (RTO) và xác minh toàn vẹn dữ liệu.

#### Điểm rút ra
- Khả năng chịu lỗi đòi hỏi sự phối hợp cả hai tầng: **Kubernetes** chịu trách nhiệm khởi động lại pod và rải pod ra các node khác nhau (anti-affinity + PVC), còn **hệ thống phân tán** (Kafka/HDFS/Cassandra/Spark) chịu trách nhiệm nhân bản dữ liệu (`RF >= 2`) và định tuyến lại yêu cầu trong lúc pod đang khôi phục.
