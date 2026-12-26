# 05. Nhật ký Quyết định Kiến trúc (Architecture Decision Records — ADRs)

> Ghi nhận các quyết định thiết kế nền tảng theo **Template B** trong [DOC_STANDARDS.md](../DOC_STANDARDS.md). Mỗi thay đổi kiến trúc lớn sau này phải bổ sung một bản ghi `ADR-00X` mới vào tài liệu này.

---

### ADR-001: Chọn Kiến trúc Lambda thay vì Kiến trúc Kappa
- **Trạng thái:** Accepted
- **Truy vết:** `SYS-02`, `FR-02`, `FR-04`, `FR-05`
- **Bối cảnh:** Hệ thống cần cả giám sát luồng thời gian thực lẫn phân tích lịch sử nhiều năm (tập Kaggle ~7.7 triệu bản ghi) và huấn luyện mô hình ML đa vòng.
- **Các phương án & Đánh đổi:**
  - *Kappa Architecture:* Chỉ duy trì một pipeline streaming và lưu lịch sử trong Kafka để replay. Nhược điểm: giữ hàng GB/TB dữ liệu nhiều năm trên Kafka tốn kém và không phù hợp cho các phép tính toàn cục/đa vòng (*Sort-Merge Join baseline*, *RandomForest*).
  - *Lambda Architecture:* Tách Speed Layer (trễ thấp) và Batch Layer (toàn cục trên HDFS Master Dataset), hợp nhất tại Serving Layer. Nhược điểm: phải duy trì hai nhánh code xử lý (được giảm nhẹ nhờ dùng chung Spark DataFrame API và logic chuẩn hóa).
- **Quyết định:** Chọn **Lambda Architecture**.
- **Hệ quả:** Đạt được khả năng *reprocessing* toàn bộ lịch sử bất kỳ lúc nào mà vẫn giữ độ trễ cảnh báo luồng ở mức 30–60 giây.

---

### ADR-002: Lưu Bronze bằng Micro-batch Snappy Parquet thay cho Ghi từng dòng CSV lên HDFS
- **Trạng thái:** Accepted *(khóa phân vùng cập nhật bởi ADR-007; tách đường dẫn `bulk`/`stream` cập nhật bởi ADR-009)*
- **Truy vết:** `FR-02`, `NFR-06`
- **Bối cảnh:** Khi lưu trực tiếp từng thông điệp Kafka thành một tệp/thư mục CSV riêng lẻ lên HDFS, hệ thống đối mặt bài toán *Small Files Problem* nghiêm trọng làm suy giảm hiệu năng NameNode và tốc độ đọc Batch.
- **Các phương án & Đánh đổi:**
  - *Giữ ghi CSV từng dòng + job gộp định kỳ:* Vẫn gây *Small Files Problem* làm tràn RAM NameNode và tốn thêm job dọn dẹp phức tạp.
  - *Structured Streaming Micro-batch → Snappy Parquet phân vùng `(event_date, state)`:* Gom dữ liệu theo cửa sổ 60s, hỗ trợ *Partition & Column Pruning* và nén cột tự nhiên. Nhược điểm: độ trễ xuất hiện dữ liệu trên HDFS tối đa ~60s (hoàn toàn chấp nhận được vì Speed Layer đã phục vụ real-time).
- **Quyết định:** Chọn **Micro-batch Snappy Parquet Archiver** kết hợp DLQ cho bản ghi lỗi.
- **Hệ quả:** Giảm hàng nghìn lần số lượng tệp trên NameNode và tăng tốc đọc chọn cột cho Batch/ML.

---

### ADR-003: Dùng Idempotent Cassandra Upsert thay cho `DROP TABLE` mỗi Micro-Batch
- **Trạng thái:** Accepted
- **Truy vết:** `FR-04`, `FR-09`, `NFR-05`
- **Bối cảnh:** Nếu streaming job gọi `DROP TABLE` và `CREATE TABLE` lại bảng Cassandra trong mỗi lần chạy micro-batch, lịch sử các cửa sổ trước sẽ bị xóa và các truy vấn đồng thời từ Trino/Superset sẽ gặp lỗi gián đoạn.
- **Các phương án & Đánh đổi:**
  - *`DROP/CREATE` mỗi batch:* Xóa sạch lịch sử các cửa sổ trước đó và gây lỗi mất metadata/bảng khi Trino & Superset truy vấn đồng thời.
  - *Idempotent Upsert qua Primary Key `(window_date, window_start, ...)` kết hợp `withWatermark` & HDFS Checkpoint:* Bảo toàn chuỗi thời gian, không gián đoạn truy vấn và cho phép chạy lại batch an toàn.
- **Quyết định:** Cấm hoàn toàn `DROP TABLE` trong mọi streaming/batch job; bắt buộc dùng **Idempotent Upsert** qua `spark-cassandra-connector`.
- **Hệ quả:** Đạt ngữ nghĩa *end-to-end exactly-once* ở tầng phục vụ và cho phép Trino hợp nhất Lambda sạch sẽ.

---

### ADR-004: Dùng Trino MPP Làm Lớp Truy vấn Hợp nhất thay vì Kết nối BI Trực tiếp hoặc ETL sang RDBMS
- **Trạng thái:** Accepted
- **Truy vết:** `FR-09`, `FR-10`
- **Bối cảnh:** Superset cần giao diện SQL chuẩn để truy vấn các bảng NoSQL Cassandra và hợp nhất kết quả giữa Batch Views và Speed Views.
- **Các phương án & Đánh đổi:**
  - *Kết nối trực tiếp từ BI vào Cassandra hoặc ETL thêm sang PostgreSQL:* Thiếu khả năng JOIN/UNION linh hoạt giữa các bảng `batch_*`, `rt_*`, `ml_*`, hoặc phát sinh thêm một kho dữ liệu dư thừa.
  - *Đặt Trino làm lớp truy vấn MPP ở giữa:* Tách Compute khỏi Storage, hỗ trợ đầy đủ SQL `JOIN`/`UNION ALL` ngay trên Cassandra mà không nhân bản dữ liệu. Nhược điểm: thêm 1 container Coordinator nhẹ (`-Xmx2G`).
- **Quyết định:** Dùng **Trino** làm cổng SQL duy nhất cho Apache Superset.
- **Hệ quả:** Thực hiện được **Lambda Serving Merge** (`Batch <= cutoff ∪_ALL RT > cutoff`) bằng SQL chuẩn ngay tại thời điểm truy vấn.

---

### ADR-005: Phân kỳ Triển khai (Docker Compose Giai đoạn 1 → Kubernetes Giai đoạn 2)
- **Trạng thái:** Accepted
- **Truy vết:** `SYS-05`, `NFR-01`, `NFR-03`, `NFR-08`
- **Bối cảnh:** Giảng viên cho phép dùng Docker cho đồ án, trong khi hạ tầng Kubernetes cần nhiều bước cấu hình node/network/storage và tốn thời gian gỡ lỗi khi hệ thống đang phát triển.
- **Các phương án & Đánh đổi:**
  - *Làm thẳng Kubernetes từ đầu:* Khó lặp nhanh khi tinh chỉnh code/pipeline.
  - *Phân kỳ 2 giai đoạn:* Hoàn thiện, kiểm thử hiệu năng (`--scale spark-worker=1..4`) và chịu lỗi trên **Docker Compose** trước; chuẩn hóa toàn bộ endpoint qua biến môi trường để chuyển mượt sang **Kubernetes (`kind`/Minikube)** ở Giai đoạn 2.
- **Quyết định:** Triển khai và nghiệm thu **Docker Compose trước**, giữ **Kubernetes cho Giai đoạn 2**.
- **Hệ quả:** Rút ngắn vòng lặp kiểm thử trên tập full dataset 2.9 GB mà không làm mất khả năng mở rộng lên K8s.

---

### ADR-006: Tích hợp Spark MLlib RandomForest (`Severity >= 3`) với Mô hình Tách Pha Training–Scoring
- **Trạng thái:** Superseded by ADR-008
- **Truy vết:** `SYS-03`, `ML-01`, `ML-02`, `NFR-06`
- **Bối cảnh:** Nhóm cần bổ sung năng lực dự đoán bằng ML thiết thực nhưng vẫn giữ đúng trọng tâm môn học về kỹ thuật xử lý dữ liệu phân tán (không biến đồ án thành bài toán tuning ML đơn lẻ).
- **Các phương án & Đánh đổi:**
  - *Huấn luyện mô hình phức tạp (Deep Learning / XGBoost ngoài Spark):* Tách rời hệ sinh thái Spark và vi phạm cảnh báo phạm vi của môn học.
  - *Dùng `spark.ml` `RandomForestClassifier` đóng gói thành `PipelineModel` trên HDFS:* Chạy phân tán tự nhiên trên Spark Workers, ít nhạy cảm với scale dữ liệu, trích xuất được *Feature Importances* trực quan và dễ giải thích khi bảo vệ.
- **Quyết định:** Dùng **`RandomForestClassifier`** cho bài toán phân loại nhị phân `Severity >= 3`, tách Offline Training và Batch Scoring qua HDFS Model Store.
- **Hệ quả:** Vừa có năng lực dự đoán + giải thích yếu tố rủi ro trên Superset, vừa giữ vững kiến trúc dữ liệu lớn làm trung tâm.

---

### ADR-007: Chuyển Khóa Phân vùng HDFS Data Lake sang `year_month` (`yyyy-MM`) cho Tập Dữ liệu Đầy đủ
- **Trạng thái:** Accepted
- **Truy vết:** `FR-02`, `FR-03`, `NFR-02`, `NFR-06`
- **Bối cảnh:** Khi chuyển từ tập mẫu 1 ngày sang tập dữ liệu đầy đủ (~7,73 triệu bản ghi, trải dài 2.572 ngày và 49 bang), chiến lược phân vùng cũ `(event_date, state)` ở Bronze và `event_date` ở Silver tạo ra hơn 100.000 thư mục con Bronze và ~41.000 tệp nhỏ Silver. Điều này gây quá tải bộ nhớ metadata của HDFS NameNode, làm chậm quá trình quét danh mục tệp và phá vỡ mục tiêu kích thước tệp Parquet tối ưu. Đồng thời, trên cụm Compose 2 DataNodes, client Hadoop mặc định yêu cầu hệ số nhân bản `3` dẫn đến cảnh báo *under-replicated blocks*.
- **Các phương án & Đánh đổi:**
  - *Phương án A — Giữ nguyên `(event_date, state)`:* Cô lập tệp chi tiết nhất theo ngày và bang, nhưng bùng nổ số lượng tệp nhỏ (> 100.000 thư mục), làm suy giảm nghiêm trọng hiệu năng NameNode và I/O khi đọc toàn bộ lịch sử.
  - *Phương án B — Phân vùng `(year_month, state)`:* Giảm xuống ~87 × 49 ≈ 4.263 thư mục. Tuy nhiên, phân bố tai nạn lệch mạnh theo bang khiến các bang nhỏ chỉ có vài KB/tháng trong khi vẫn sinh hàng nghìn thư mục.
  - *Phương án C — Phân vùng `year_month` (`yyyy-MM`, ~87 thư mục) cho cả Bronze và Silver:* Mỗi tháng tạo một phân vùng gọn nhẹ (~7–12 MB Snappy Parquet/tệp), giữ nguyên `event_date` và `state` làm cột dữ liệu bên trong Parquet để tận dụng *Parquet min/max statistics & Predicate Pushdown*; giữ thao tác *hash repartition* theo `state` trong bộ nhớ Spark trước các nhánh tổng hợp/join; đồng bộ `dfs.replication=2` tại tầng client khớp với cấu hình DataNodes của cụm Compose.
- **Quyết định:** Chọn **Phương án C (`partitionBy("year_month")` kết hợp Parquet Predicate Pushdown trên `event_date`, `state` và `dfs.replication=2`)**.
- **Hệ quả:** Giảm hơn 1.000 lần số lượng thư mục phân vùng trên HDFS NameNode, đạt kích thước tệp Parquet hợp lý khi đọc toàn bộ lịch sử lẫn lọc theo khoảng thời gian, loại bỏ cảnh báo *under-replicated blocks*. Lưu ý vận hành: cần xóa checkpoint streaming Bronze cũ và nạp lại Bronze/Silver khi áp dụng thay đổi lược đồ phân vùng.

---

### ADR-008: Tinh gọn Pipeline MLlib — Loại bỏ Batch Scoring & Chọn `GBTClassifier` + `weightCol`
- **Trạng thái:** Accepted
- **Truy vết:** `SYS-03`, `FR-02`, `FR-10`, `ML-01`, `ML-02`, `NFR-06`
- **Bối cảnh:** Trong thực nghiệm trên tập Kaggle đầy đủ (7,73M dòng, `Severity >= 3` chiếm 19,46%), cấu hình `RandomForestClassifier` mặc định bị lệch lớp nặng (`F1_pos = 0,0171`), trong khi `GBTClassifier` kết hợp cân bằng trọng số lớp (`weightCol`) đạt chất lượng vượt trội và nhanh gấp đôi RF 100/12 (`EXP-003`). Đồng thời, bước chấm điểm theo lô trên chính tập lịch sử đã huấn luyện tạo thêm bảng `ml_state_risk_predictions` dư thừa so với mục tiêu nghiệp vụ thực tế của hệ thống.
- **Các phương án & Đánh đổi:**
  - *Phương án A — Giữ Batch Scoring và bảng dự đoán riêng:* Tốn thêm một lần quét toàn bộ 7,73M dòng và duy trì thêm 1 bảng Cassandra / 1 truy vấn Trino / 1 biểu đồ chồng lấn ngữ nghĩa với `batch_state_risk_summary`.
  - *Phương án B — Loại bỏ pha Batch Scoring, chốt `GBTClassifier` + `weightCol` và tập trung vào độ tin cậy mô hình (`auc_pr`, `pos_f1`) cùng Top-15 Feature Importances:* Vẫn giữ nguyên việc lưu `PipelineModel` lên HDFS để sẵn sàng mở rộng suy luận thời gian thực ở Giai đoạn 2, giảm độ phức tạp vận hành và phục vụ trực tiếp việc diễn giải yếu tố rủi ro cho người dùng cuối.
- **Quyết định:** Chọn **Phương án B** (thay thế `ADR-006`).
- **Hệ quả:** Tinh gọn còn **14 bảng Cassandra** (2 bảng `ml_*`) và **13 biểu đồ Superset**; mô hình đánh giá tập trung vào hai chỉ số nhạy với mất cân bằng lớp (`auc_pr`, `pos_f1`) và bảng xếp hạng đặc trưng sạch theo `run_id` mới nhất.

---

### ADR-009: Tách Đường dẫn Bronze (`bronze/bulk` và `bronze/stream`) để Cô lập `_spark_metadata` của `FileStreamSink`
- **Trạng thái:** Accepted
- **Truy vết:** `FR-02`, `FR-03`, `NFR-02`, `NFR-06`
- **Bối cảnh:** Khi bộ nạp lịch sử (*bulk load* batch Parquet) và bộ lưu trữ luồng (*Structured Streaming `FileStreamSink`*) cùng ghi vào chung thư mục `/data/accidents/bronze`, Spark tạo thư mục `_spark_metadata` (`FileStreamSinkLog`). Trình đọc Parquet mặc định sẽ ưu tiên đọc danh sách tệp được đánh dấu trong `_spark_metadata`, khiến toàn bộ dữ liệu bulk (~7,73 triệu dòng) bị bỏ qua khỏi Batch/ML.
- **Các phương án & Đánh đổi:**
  - *Phương án A — Tách thành `/data/accidents/bronze/bulk` và `/data/accidents/bronze/stream`:* `_spark_metadata` chỉ nằm riêng trong `bronze/stream`. Tầng đọc hợp nhất downstream đọc an toàn từng nhánh (bỏ qua nhánh chưa tồn tại/rỗng; hỗ trợ fallback đọc thẳng gốc Bronze), đẩy bộ lọc phân vùng và vị từ xuống từng nhánh rồi hợp nhất cột linh hoạt. Ưu điểm: giữ trọn vẹn tính giao dịch của `FileStreamSink`, không bao giờ đọc nhầm tệp đang ghi dở, bảo toàn `Partition Pruning` và `Predicate Pushdown`. Nhược điểm: cần một lớp đọc hợp nhất thay vì một đường dẫn đơn.
  - *Phương án B — Giữ chung thư mục và đọc bằng `basePath` + glob `year_month=*`:* Tránh di chuyển thư mục nhưng bỏ qua hoàn toàn `_spark_metadata`, mất đảm bảo giao dịch của Structured Streaming và có nguy cơ đọc tệp bán phần chưa commit khi job ghi đang chạy.
- **Quyết định:** Chọn **Phương án A (tách `bronze/bulk` và `bronze/stream` kết hợp lớp đọc hợp nhất có đẩy bộ lọc xuống từng nhánh)**.
- **Hệ quả:** Đảm bảo đọc đủ cả dữ liệu lịch sử bulk lẫn các micro-batch stream đã commit; giữ nguyên `PartitionFilters`/`PushedFilters` trên từng nhánh quét Parquet; trên cụm HDFS đang chạy chỉ cần di chuyển metadata các phân vùng `year_month=*` (~1 giây) mà không phải xóa hay nạp lại dữ liệu.
