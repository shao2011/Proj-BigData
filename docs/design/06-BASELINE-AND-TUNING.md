# 06. Mốc Chuẩn Baseline v1.0 & Sổ tay Tinh chỉnh (Tuning Guide)

> **Quy tắc từ [DOC_STANDARDS.md](../DOC_STANDARDS.md):** Toàn bộ con số cấu hình, ngưỡng thời gian và siêu tham số mô hình được quản lý tập trung tại đây. Khi thử nghiệm tuning, chỉ cần cập nhật **Bảng Experiment Log (Mục 3)** và đề xuất `ADR` mới nếu thay đổi cấu trúc.

---

## 1. Bảng Cấu hình & Siêu tham số Baseline v1.0

| Tầng / Thành phần | Tham số | Giá trị Baseline v1.0 | Mục tiêu thiết kế |
|---|---|---|---|
| **Kafka Cluster** | Brokers / Raw Partitions / DLQ Partitions | `3` / `6` / `3` | Cân bằng độ song song và tách luồng lỗi |
| **Kafka Durability** | Replication Factor / `min.insync.replicas` / `acks` | `2` / `2` / `all` | Bảo đảm `RPO = 0` khi mất 1 broker |
| **Kafka Producer** | `compression_type` / `linger_ms` / `retries` | `gzip` / `20 ms` / `5` | Tối ưu băng thông và khả năng tự phục hồi |
| **HDFS Storage** | DataNodes (Compose / K8s) / `dfs.replication` | `2` (Compose), `3` (K8s) / `2` (server & Spark client) | Chịu lỗi mất 1 DataNode, tránh *under-replicated blocks* |
| **HDFS Lake** | Format / Compression / Bronze & Silver Partition | `Parquet` / `Snappy` / `year_month` (`yyyy-MM`, `ADR-007`) | Chống Small Files (87 thư mục), hỗ trợ Partition & Column Pruning |
| **Bronze Archiver** | Trigger interval / Watermark delay | `60s` / `10 minutes` | Gom tệp lớn trên HDFS, khử trùng lặp an toàn |
| **Speed Layer** | Window / Alert Slide / Trigger / Watermark | `1m` / `5m slide 2,5m (150s)` / `30s` / `10m` | Độ trễ ≤ 30–60s và giới hạn State Store |
| **Speed Alerts** | `ALERT_COUNT_THRESHOLD` & `avg_severity` | `>= 3` **VÀ** `>= 3.0` *(1 cờ duy nhất)* | Loại bỏ nhiễu cảnh báo giả từ 1 vụ đơn lẻ |
| **Spark Cluster** | Worker resources / Default workers / Driver & Executor RAM | `2 cores, 3 GB RAM` / `2` workers / `2G` & `2G` | Baseline vừa vặn máy dev, scale được `1 → 2 → 4+` |
| **Spark SQL** | `shuffle.partitions` / `adaptive.enabled` / Silver Cache | `8` (Stream), `16` (Batch/ML) / `true` / `MEMORY_AND_DISK` | Tránh recompute DAG và tránh OOM khi spill |
| **Spark Batch** | Silver hash repartition / Z-score threshold | `16` (theo `state`) / `z_score >= 2.0` **VÀ** `observed_count >= 3` | Cân bằng tải xử lý và loại bỏ nhiễu `OR avg_severity >= 3.0` |
| **Spark MLlib** | Thuật toán / `maxIter` / `maxDepth` / Split | `GBTClassifier` + `--use-class-weights` *(mặc định từ `EXP-003`; giữ tùy chọn `RandomForest`)* / `50` / `6` / `80-20` | Tối ưu `AUC-PR` & `pos_f1`, xuất Top-15 importances sạch |
| **Cassandra** | Keyspace RF / Consistency (`input` & `output`) / Heap | `2` / `LOCAL_ONE` / `1G (New 256M)` | Ưu tiên Availability (`AP`), ghi upsert thông lượng cao |
| **Trino & Superset** | Trino Heap `-Xmx` / Dashboard refresh | `2G` / `30s` | Phục vụ truy vấn hợp nhất Lambda tương tác |

---

## 2. Sổ tay Tinh chỉnh Khi Chạy Tập Dữ liệu Đầy đủ (~7.7M dòng Kaggle)

1. **Chống bùng nổ thư mục phân vùng (`event_date × state` → `year_month`):**
   - Tập Kaggle kéo dài 2016–2023 (~2.572 ngày × 49 bang > 100.000 thư mục con). Đã chốt chuyển khóa phân vùng sang `year_month` (`yyyy-MM`, 87 thư mục) cho cả Bronze và Silver theo **`ADR-007`**, đồng thời giữ `event_date` và `state` trong cột Parquet để tận dụng *Predicate Pushdown*.
2. **Mở rộng độ song song Shuffle & Bộ nhớ Executor:**
   - Tăng `SPARK_SHUFFLE_PARTITIONS` từ `16` lên **`64–128`** cho 2.9 GB CSV kết hợp AQE; trên máy server nhiều RAM có thể tăng `SPARK_WORKER_MEMORY` lên `8g–16g` và `SPARK_WORKER_CORES=4` để loại bỏ disk spill.
   - Theo dõi *straggler tasks* trên Spark History Server đối với các bang lớn (`CA`, `FL`, `TX`) để kích hoạt skew-join optimization nếu cần.
3. **Điều chỉnh Consistency & Streaming Throughput:**
   - Nếu đẩy tốc độ stream lên hàng nghìn sự kiện/giây, tăng `STREAM_TRIGGER_SECONDS` (`30s → 60s`) và giảm `WATERMARK_DELAY` (`10m → 2–5m`) để giảm áp lực State Store và số lần upsert Cassandra.
   - Trên cụm Cassandra 3 node HA, có thể thử nghiệm tăng `RF=3` và đối chiếu độ trễ giữa `LOCAL_ONE` vs `LOCAL_QUORUM`.
4. **Cải thiện Chất lượng Dự đoán MLlib:**
   - Tập US Accidents bị mất cân bằng lớp (`Severity >= 3` chiếm thiểu số): thử nghiệm thêm `weightCol` cân bằng trọng số lớp, tinh chỉnh ngưỡng quyết định (*threshold tuning*) tối ưu `F1` / `AUC-PR`, tăng `numTrees` (`50 → 100`), `maxDepth` (`8 → 12`), hoặc đối chiếu với `GBTClassifier`.

---

## 3. Nhật ký Thử nghiệm Tinh chỉnh (Experiment Log)

| Mã thử nghiệm | Ngày | Tham số thay đổi (so với Baseline v1.0) | Quy mô dữ liệu & Hạ tầng | Thời gian / Thông lượng | Chỉ số chất lượng (Latency / AUC / F1) | Kết luận (Giữ / Bỏ) |
|---|---|---|---|---|---|---|
| `EXP-000` | `2026-12-10` | Baseline v1.0 (`ADR-007` `year_month`; `2G` exec/driver, `shuffle=16`, RF `50/8`) | Full 7,728,394 rows, 2W (`2c/3G`) | Bulk `134.5s` (488.6 MB, -83.3%); Batch `277.9s` (`disk_spill=1.66 GB`); ML `812.6s` (Train `696.1s`) | `AUC-ROC=0.7758`, `AUC-PR=0.4693`, `Acc=0.8068`, `F1_w=0.7224`, `F1_pos=0.0171` | Mốc đối chiếu gốc (cần giảm spill & xử lý mất cân bằng lớp) |
| `EXP-001` | `2026-12-10` | Worker `4c/8G` (`16c/32G`), `exec=6G, driver=4G`, `shuffle=64`, `AQE skewJoin`, `repartition(state, year_month)` | Full 7,728,394 rows, 4W (`4c/8G`) | Batch **`143.2s`** (wall `223.2s`, **1.94x** vs EXP-000), **`mem_spill=0.0 MB`**, **`disk_spill=0.0 MB`** | Ghi đủ 6 bảng `batch_*` + `1,253,374` anomaly events | **Giữ** (triệt tiêu 100% disk spill, giảm 48.5% thời gian Batch) |
| `EXP-002` | `2026-12-10` | RF `numTrees=100, maxDepth=12` + `--use-class-weights` (`w_pos=2.57, w_neg=0.62`), `exec/driver=6G, shuffle=64` | Full 7,728,394 rows, 4W (`4c/8G`) | ML Train `986.3s` (wall `1143.0s`) | `AUC-ROC=0.7963`, `AUC-PR=0.4853`, `Acc=0.7171`, `F1_w=0.7440`, `Rec_pos=0.7353`, **`F1_pos=0.5030`** | Cải thiện **29.4x** `F1_pos`, nhưng train chậm (~16.4 phút) |
| `EXP-003` | `2026-12-10` | **`GBTClassifier` (`maxIter=50, maxDepth=6`)** + `--use-class-weights`, `exec/driver=6G, shuffle=64` | Full 7,728,394 rows, 4W (`4c/8G`) | ML Train **`487.0s`** (wall `499.6s`, **2x** nhanh hơn RF 100/12) | **`AUC-ROC=0.8155`**, **`AUC-PR=0.5245`**, `Acc=0.7140`, `F1_w=0.7423`, `Rec_pos=0.7796`, **`F1_pos=0.5149`** | **Giữ (Winner)** — vượt trội mọi chỉ số & nhanh gấp đôi |
| `EXP-004` | `2026-12-25` | Đồng bộ `v1.6` (`ADR-008`): gỡ `FR-11`, `rt_state_hotspots.sum_risk_index`, `rt_anomaly_alerts` (`5m/150s`, `count>=3 & sev>=3.0`), `batch_anomaly_events` (`z>=2.0 & count>=3`), lưu `pos_f1` + làm sạch Top-15 features, Superset `1.5.3` (13 charts, `GENERIC_CHART_AXES=True`) | Full 7,728,394 rows, 4W (`4c/8G`), HA 3-node Cassandra (khởi tạo mới volumes) | Bulk `91s` (490.9 MB Bronze); Batch **`194.9s`** (wall `282.3s` incl. Ivy); ML Train `680.9s` (wall `700.2s`) | `batch_anomaly_events` **`180,017`** (-85.64% vs `1,253,374`); **`AUC-ROC=0.8151`**, **`AUC-PR=0.5268`**, `Acc=0.7116`, `F1_w=0.7401`, **`pos_f1=0.5131`**; Speed smoke-test 5/5 bảng `rt_*`; Superset API `13/13 PASS` | **Giữ (Production Baseline v1.6)** |
