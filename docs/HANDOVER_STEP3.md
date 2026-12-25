# Tài liệu Bàn giao — Chuyển sang Bước 3 (Full Dataset, Scalability, Fault-Tolerance & Tuning)

> **Mục đích:** Giúp phiên chat mới tiếp quản ngay công việc tại **Bước 3** mà không mất ngữ cảnh thiết kế, quyết định kỹ thuật hay trạng thái hạ tầng hiện tại.

---

## 1. Bối cảnh, Ranh giới Thư mục & Quy chuẩn Tài liệu

- **Môn học:** *IT4931 – Lưu trữ và Xử lý Dữ liệu lớn* (SOICT / HUST). Tài liệu yêu cầu & slide của thầy nằm tại `/home4/haons/Proj-BigDataStorProc/class-references/`.
- **Ranh giới tuyệt đối:**
  - `/home4/haons/Proj-BigDataStorProc/bigdata`: Prototype gốc — **giữ nguyên read-only, không chỉnh sửa**.
  - `/home4/haons/Proj-BigDataStorProc/project`: Thư mục làm việc chính thức.
- **Lộ trình phân kỳ (`ADR-005`):**
  - **Giai đoạn 1 (Hiện tại):** Hoàn thiện, chạy full dataset và kiểm thử Scalability + Fault-Tolerance trên **Docker / Docker Compose**.
  - **Giai đoạn 2 (Sau Bước 3):** Triển khai lại trên **Kubernetes (`kind` / Minikube)** dùng manifests sẵn có tại `project/k8s/`.
- **Quy chuẩn tài liệu (Bắt buộc tuân thủ khi thay đổi hệ thống):** Đọc [DOC_STANDARDS.md](./DOC_STANDARDS.md).
  - Mọi thay đổi yêu cầu → cập nhật [REQUIREMENTS.md](./requirements/REQUIREMENTS.md) & [CHANGELOG.md](./requirements/CHANGELOG.md).
  - Mọi thay đổi quyết định kiến trúc (như đổi khóa phân vùng `year_month`) → ghi thêm `ADR-007` vào [05-ADRS.md](./design/05-ADRS.md) và cập nhật [03-DETAILED-DATA-DESIGN.md](./design/03-DETAILED-DATA-DESIGN.md).
  - Mọi thử nghiệm tinh chỉnh cấu hình / siêu tham số → ghi vào **Experiment Log** trong [06-BASELINE-AND-TUNING.md](./design/06-BASELINE-AND-TUNING.md).

---

## 2. Hiện trạng Đã Hoàn thành (Baseline v1.0 Verified)

### 2.1. Tài liệu & Kiểm thử Tĩnh
- Đã hoàn thiện bộ yêu cầu (`docs/requirements/`), bộ 6 tài liệu thiết kế SE (`docs/design/01..06`), `SPARK_TECHNIQUES.md`, `REPORT_OUTLINE.md`, `LESSONS_LEARNED.md` (11 nhóm).
- `python3 -m unittest discover -s /home4/haons/Proj-BigDataStorProc/project/tests/unit -v`: **15/15 tests OK**; toàn bộ `.py` pass `py_compile`; toàn bộ `.sh` pass `bash -n`.

### 2.2. Dữ liệu Đầy đủ Đã Tải & Khảo sát Xong
- Đường dẫn: `/home4/haons/Proj-BigDataStorProc/project/data/full/US_Accidents_March23.csv` (**2.9 GB**).
- Thống kê thực tế:
  - **46 cột** (khớp 100% `RAW_KAGGLE_CSV_SCHEMA`), tổng **7.728.394 bản ghi**.
  - Dải thời gian: `2016-01-14 20:18:33` → `2023-03-31 23:30:00` (**2.572 ngày**, **87 tháng**, **49 bang**).
  - Phân bố `Severity`: `1` (`67.366`), `2` (`6.156.981`), `3` (`1.299.337`), `4` (`204.710`) → **19.46% là mức nghiêm trọng cao (`>= 3`)** (mất cân bằng lớp nhẹ).
  - Dữ liệu khuyết: `Precipitation(in)` (`2.203.586`), `Visibility(mi)` (`177.098`), `Weather_Condition` (`173.459`), `Temperature(F)` (`163.853`), `City` (`253`).

### 2.3. Smoke Test End-to-End (trên tập mẫu `2022-09-06.csv` — 1.332 dòng)
- **Bulk Load:** `1.332` bản ghi → `/data/accidents/bronze` (Parquet + Snappy) + đồng bộ 2 bảng chiều.
- **Batch Layer:** `1.332` dòng trong `24.462s`; ghi đủ 6 bảng `batch_*` (`38`, `261`, `24`, `38`, `6`, `314` dòng) + `batch_metadata`; xác nhận `BroadcastHashJoin` & `SortMergeJoin` trong `/tmp/spark_explain_plans.txt`.
- **Spark MLlib (`RandomForestClassifier`):** `train=1.087`, `test=245`, **`AUC-ROC = 0.8185`**, **`AUC-PR = 0.6348`**, **`Accuracy = 0.7429`**, **`F1 = 0.6572`**; model lưu tại `/models/severity_rf_model`; ghi `ml_model_metrics` (`1`), `ml_feature_importance` (`15`), `ml_state_risk_predictions` (`38`).
- **Streaming & DLQ:** `kafka_to_hdfs.py` đẩy payload lỗi vào `traffic-accidents-dlq`; `speed_layer.py` ghi đủ 5 bảng `rt_*` (`7`, `16`, `18`, `65`, `118` dòng).
- **Trino & UI:** `lambda_views.sql` chạy sạch trên `lambda-trino`; các cổng HTTP đều trả về 200.

---

## 3. Lưu ý Quan trọng về Môi trường Host & Các Điểm Đã Khắc phục

1. **Phần cứng server:** 40 CPU cores, 251 GiB RAM (rất dư dả để nâng tài nguyên Spark Worker khi chạy full 7.73M dòng).
2. **Ràng buộc Docker Engine `19.03.6`:** Host chặn syscall `clone3`/`faccessat2` của `glibc >= 2.34`. Vì vậy trong `docker-compose.yml` **bắt buộc giữ** các tag tương thích gốc: `cassandra:4.0.1`, `trinodb/trino:351`, `apache/superset:1.5.3` (cùng `apache/spark:3.5.1`, `confluentinc/cp-kafka:7.5.3`, `bde2020/hadoop-*`).
3. **Cổng dịch vụ (không đụng cổng đang chạy khác trên server):**
   - Superset chạy ở **`http://localhost:18090`** (cổng `8090` đã có dịch vụ khác dùng).
   - Spark Master `8080`, History Server `18081`, Trino `8085`, HDFS NameNode `9870`, Grafana `3000`, Prometheus `9090`, Kafka External `29092`.
4. **Trạng thái cụm lúc bàn giao:** Toàn bộ **18 container** đang `Up 24 hours` (HDFS 2 DataNodes healthy, Cassandra 3-node ring `UN`, Kafka 3 brokers, Spark Master + 2 Workers).
   - **Lưu ý trước khi chạy Batch nặng / Scalability:** Hai job streaming nền (`kafka_to_hdfs.py` và `speed_layer.py`) trong `lambda-spark-master` có thể đang giữ `4 cores` (`2 + 2`). Khi chạy test Scalability/Batch full dataset, hãy dừng 2 job streaming đó (`docker exec lambda-spark-master pkill -f "kafka_to_hdfs.py|speed_layer.py"`) để giải phóng toàn bộ CPU/RAM cho Batch & ML!
5. **Tương thích Python & Thư viện:**
   - Host chạy **Python 3.7.3** (không dùng cú pháp 3.8+ như `:=`, `X | Y`, `match/case`).
   - Container Spark chạy Python 3.8.10; thư viện bổ sung (`numpy`, `kafka-python`) nằm trong `/workspace/project/.spark_pydeps`.

---

## 4. Kế hoạch Chi tiết cho Bước 3 (Việc cần làm ở Session Mới)

1. **Bước 3.1 — Giải quyết bẫy phân vùng trước khi nạp 7.73M dòng (`ADR-007`):**
   - *Vấn đề:* `csv_bulk_to_hdfs.py` và `kafka_to_hdfs.py` hiện đang `partitionBy("event_date", "state")`. Với 2.572 ngày × 49 bang, tập full sẽ tạo **> 100.000 thư mục con** trên HDFS (tốn RAM NameNode và chậm cực độ).
   - *Giải pháp cần làm:* Thêm cột `year_month` (`yyyy-MM`, chỉ có **87 tháng**) làm khóa phân vùng cho Bronze & Silver (`partitionBy("year_month")` hoặc `partitionBy("year_month", "state")` — ưu tiên `partitionBy("year_month")` ~87 thư mục để đạt kích thước tệp Parquet chuẩn HDFS, hoặc đánh giá kỹ), ghi nhận thành **`ADR-007`** trong `05-ADRS.md` và cập nhật `03-DETAILED-DATA-DESIGN.md`.
2. **Bước 3.2 — Nạp Full Dataset (7.73M dòng) & Đo Mốc Baseline (`EXP-000`):**
   - Chạy `compose_run_bulk_load.sh /workspace/project/data/full/US_Accidents_March23.csv overwrite`.
   - Đo thời gian nạp, dung lượng HDFS Parquet so với 2.9 GB CSV gốc (tính % tỷ lệ nén cho `NFR-06`).
   - Chạy `compose_run_batch.sh` và `compose_run_ml.sh` trên 7.73M dòng, ghi số liệu gốc vào dòng `EXP-000` của [06-BASELINE-AND-TUNING.md](./design/06-BASELINE-AND-TUNING.md).
3. **Bước 3.3 — Kiểm thử Scalability (`NFR-03`) & Fault-Tolerance (`NFR-04`):**
   - Chạy kịch bản Scalability trên dữ liệu lớn (`1 → 2 → 4` `spark-worker`, ghi nhận `duration_sec`, `speedup_vs_1w`, `docker stats` vào `docs/benchmarks/`). *Lưu ý:* `run_scalability_compose.sh` hiện dùng `data_amplifier.py`; cần chỉnh hoặc thêm tùy chọn chạy trực tiếp trên **Full Kaggle Dataset** đã nạp sẵn trong HDFS.
   - Chạy [test_compose_failover.sh](../tests/fault_tolerance/test_compose_failover.sh) (đã có `--ha` 3 Cassandra nodes), đo chính xác **RTO** và xác nhận **RPO = 0** cho Kafka, HDFS, Spark Worker và Cassandra.
4. **Bước 3.4 — Tuning Hệ thống & MLlib (`EXP-001`, `EXP-002`, …):**
   - Tuning Spark: nâng `SPARK_SHUFFLE_PARTITIONS` (`16 → 64/128`), nâng tài nguyên `spark-worker` (từ `2 cores / 3G` lên `4 cores / 8G`), kiểm tra data skew trên Spark History Server (`18081`).
   - Tuning MLlib: xử lý mất cân bằng lớp (`19.46%` positive) bằng `weightCol` hoặc threshold tuning, thử `numTrees=100, maxDepth=12` hoặc so sánh `GBTClassifier`, ghi nhận cải thiện `AUC-PR` & `F1`.
   - Cập nhật trạng thái `Pending Cluster Run → Implemented / Verified` trong [REQUIREMENTS.md](./requirements/REQUIREMENTS.md) và điền số liệu thật vào `docs/benchmarks/README.md` + `LESSONS_LEARNED.md`.

---

## 5. Prompt Gợi ý để Bắt đầu Session Mới

Bạn có thể copy đoạn sau gửi cho Agent ở phiên chat mới:

> Hãy đọc kỹ tài liệu bàn giao tại `/home4/haons/Proj-BigDataStorProc/project/docs/HANDOVER_STEP3.md`, cùng `docs/DOC_STANDARDS.md` và `docs/design/06-BASELINE-AND-TUNING.md`.
> Nhắc lại: giữ nguyên hoàn toàn `/home4/haons/Proj-BigDataStorProc/bigdata`, chỉ làm việc trong `/home4/haons/Proj-BigDataStorProc/project`.
> Bây giờ chúng ta thực hiện **Bước 3**:
> 1. Giải quyết bài toán phân vùng cho full dataset `US_Accidents_March23.csv` (7.73M dòng, 87 tháng) và ghi nhận `ADR-007`.
> 2. Nạp full dataset lên HDFS, chạy Batch Layer + Spark MLlib để lấy số liệu mốc Baseline (`EXP-000`).
> 3. Thực hiện kiểm thử Scalability (`1 → 2 → 4` Spark workers) và Fault-Tolerance (`test_compose_failover.sh`) rồi tiến hành Tuning (`EXP-001`, `EXP-002`,...).
> Hãy kiểm tra nhanh trạng thái 18 container hiện tại và đề xuất kế hoạch triển khai chi tiết cho Bước 3 nhé.
