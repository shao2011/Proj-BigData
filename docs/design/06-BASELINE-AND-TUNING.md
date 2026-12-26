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
| **HDFS Lake** | Format / Compression / Bronze & Silver Partition | `Parquet` / `Snappy` / `bronze/{bulk,stream}` & `silver`, partition `year_month` (`ADR-007`, `ADR-009`) | Chống Small Files (87 thư mục), cô lập `_spark_metadata`, hỗ trợ Partition & Column Pruning |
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

### 2.1. Chế độ Demo Tương tác Nhanh (10–20s) cho 5 Biểu đồ Real-time (4 Núm vặn)

> Chỉ **5 biểu đồ RT (`#1–#5`)** cập nhật theo luồng sự kiện; 8 biểu đồ Batch/ML (`#6–#13`) chỉ thay đổi khi chạy lại Batch/ML. Việc chỉ tăng tốc `producer.py` đơn lẻ là **chưa đủ** vì độ trễ hiển thị phụ thuộc vào 4 mắt xích nối tiếp nhau:

| Thứ tự | Mắt xích | Cấu hình khuyến nghị khi demo | Tác dụng & Đánh đổi |
|---|---|---|---|
| **1** | **Producer (`producer.py`)** | Chạy liên tục với `--loop --rate 50` (hoặc `100` msg/s) | Đảm bảo luôn có sự kiện mới liên tục và đủ mật độ để kích hoạt cả Biểu đồ #5 (`count >= 3 AND avg_severity >= 3.0`). |
| **2** | **Speed Layer (`speed_layer.py`)** | Hạ `--trigger-seconds 10` (hoặc `5`) và nâng `--conf spark.cores.max=4` (hoặc `6`, thay vì mặc định `2` cores đang chia cho 5 query song song) | Giảm `e2e p50` từ `13,35s → 7,05s` (theo kết quả `B3 / EXP-007`), đổi lại chi phí điều phối tăng khiến thông lượng tối đa mỗi micro-batch giảm (`2.014 → 726 msg/s`). |
| **3** | **Superset Cache & Auto-refresh** | Đặt `cache_timeout` thấp (`5s` hoặc `1s`) cho 5 dataset `rt_*` (hoặc bấm **Force Refresh** trên UI); hạ `refresh_frequency` của Dashboard từ `30s → 10s` | Tránh hiện tượng Superset trả lại kết quả cache cũ dù Cassandra đã có dữ liệu mới. |
| **4** | **Phạm vi hiển thị lúc Demo** | Áp dụng Time Range Filter (VD: `Last 15 minutes`) hoặc thực hiện *Soft Reset* tầng RT (xem §2.2) | Giúp tỷ trọng trên #2, #3, #4 biến động rõ bằng mắt thường và tránh khoảng trống thời gian dài giữa các đợt chạy cũ trên #1. |

### 2.2. Trước Khi Demo: Soft Reset Tầng Real-time vs Full Reset Hệ thống

- **Khuyến nghị: KHÔNG chạy Full Reset (`docker-compose down -v`) sát giờ bảo vệ**, vì sẽ xóa toàn bộ HDFS Bronze `7,73M` dòng, 6 bảng Batch, 2 bảng ML (tốn ~20–30 phút chạy lại Bulk + Batch + ML GBT) và làm mất các gói `pip` đã cài sẵn trong container Superset. *(Chỉ chạy Full Reset để diễn tập khả năng tái dựng từ đầu trước ngày bảo vệ ít nhất 1–2 ngày.)*
- **Quy trình Soft Reset Tầng Real-time (~15–30 giây — giữ nguyên 100% 8 biểu đồ Batch/ML & HDFS Bronze bulk):**
  1. Dừng 2 job streaming nền (`kafka_to_hdfs.py`, `speed_layer.py`) trên `lambda-spark-master`.
  2. `TRUNCATE` đúng 5 bảng `rt_*` trên Cassandra: `rt_accidents_by_window`, `rt_severity_by_window`, `rt_weather_by_window`, `rt_state_hotspots`, `rt_anomaly_alerts`.
  3. Xóa checkpoint `/checkpoints/speed_layer` trên HDFS *(tùy chọn xóa thêm `/checkpoints/kafka_to_hdfs` và `/data/accidents/bronze/stream/*` nếu muốn làm sạch cả luồng archive stream)*.
  4. Khởi chạy lại `speed_layer.py` với `--starting-offsets latest --trigger-seconds 10` (`--conf spark.cores.max=4`) và `producer.py --loop --rate 50`.

---

## 3. Nhật ký Thử nghiệm Tinh chỉnh (Experiment Log)

| Mã thử nghiệm | Ngày | Tham số thay đổi (so với Baseline v1.0) | Quy mô dữ liệu & Hạ tầng | Thời gian / Thông lượng | Chỉ số chất lượng (Latency / AUC / F1) | Kết luận (Giữ / Bỏ) |
|---|---|---|---|---|---|---|
| `EXP-000` | `2026-12-10` | Baseline v1.0 (`ADR-007` `year_month`; `2G` exec/driver, `shuffle=16`, RF `50/8`) | Full 7,728,394 rows, 2W (`2c/3G`) | Bulk `134.5s` (488.6 MB, -83.3%); Batch `277.9s` (`disk_spill=1.66 GB`); ML `812.6s` (Train `696.1s`) | `AUC-ROC=0.7758`, `AUC-PR=0.4693`, `Acc=0.8068`, `F1_w=0.7224`, `F1_pos=0.0171` | Mốc đối chiếu gốc (cần giảm spill & xử lý mất cân bằng lớp) |
| `EXP-001` | `2026-12-10` | Worker `4c/8G` (`16c/32G`), `exec=6G, driver=4G`, `shuffle=64`, `AQE skewJoin`, `repartition(state, year_month)` | Full 7,728,394 rows, 4W (`4c/8G`) | Batch **`143.2s`** (wall `223.2s`, **1.94x** vs EXP-000), **`mem_spill=0.0 MB`**, **`disk_spill=0.0 MB`** | Ghi đủ 6 bảng `batch_*` + `1,253,374` anomaly events | **Giữ** (triệt tiêu 100% disk spill, giảm 48.5% thời gian Batch) |
| `EXP-002` | `2026-12-10` | RF `numTrees=100, maxDepth=12` + `--use-class-weights` (`w_pos=2.57, w_neg=0.62`), `exec/driver=6G, shuffle=64` | Full 7,728,394 rows, 4W (`4c/8G`) | ML Train `986.3s` (wall `1143.0s`) | `AUC-ROC=0.7963`, `AUC-PR=0.4853`, `Acc=0.7171`, `F1_w=0.7440`, `Rec_pos=0.7353`, **`F1_pos=0.5030`** | Cải thiện **29.4x** `F1_pos`, nhưng train chậm (~16.4 phút) |
| `EXP-003` | `2026-12-10` | **`GBTClassifier` (`maxIter=50, maxDepth=6`)** + `--use-class-weights`, `exec/driver=6G, shuffle=64` | Full 7,728,394 rows, 4W (`4c/8G`) | ML Train **`487.0s`** (wall `499.6s`, **2x** nhanh hơn RF 100/12) | **`AUC-ROC=0.8155`**, **`AUC-PR=0.5245`**, `Acc=0.7140`, `F1_w=0.7423`, `Rec_pos=0.7796`, **`F1_pos=0.5149`** | **Giữ (Winner)** — vượt trội mọi chỉ số & nhanh gấp đôi |
| `EXP-004` | `2026-12-25` | Đồng bộ `v1.6` (`ADR-008`): gỡ `FR-11`, `rt_state_hotspots.sum_risk_index`, `rt_anomaly_alerts` (`5m/150s`, `count>=3 & sev>=3.0`), `batch_anomaly_events` (`z>=2.0 & count>=3`), lưu `pos_f1` + làm sạch Top-15 features, Superset `1.5.3` (13 charts, `GENERIC_CHART_AXES=True`) | Full 7,728,394 rows, 4W (`4c/8G`), HA 3-node Cassandra (khởi tạo mới volumes) | Bulk `91s` (490.9 MB Bronze); Batch **`194.9s`** (wall `282.3s` incl. Ivy); ML Train `680.9s` (wall `700.2s`) | `batch_anomaly_events` **`180,017`** (-85.64% vs `1,253,374`); **`AUC-ROC=0.8151`**, **`AUC-PR=0.5268`**, `Acc=0.7116`, `F1_w=0.7401`, **`pos_f1=0.5131`**; Speed smoke-test 5/5 bảng `rt_*`; Superset API `13/13 PASS` | **Giữ (Production Baseline v1.6)** |
| `EXP-005` | `2026-12-26` | `[B1]` Quét Kafka partitions (`3/6/12`) × codec (`none/gzip/snappy`) + CAP failover `RF=2` vs `RF=3` (`min.isr=2`, round-robin 6p) | 3 Kafka brokers, `60.000` JSON events (~658 B), `acks=all` | `snappy` 6p/12p: **`71.090` / `76.825 msg/s`** (`-74,7%` đĩa); `gzip`: `32.310–40.053 msg/s` (`-87,1%` đĩa) | `RF=2/min.isr=2`: mất 1 broker lỗi **`64/95`** ghi (`NotEnoughReplicasError`), `RTO=11.23s`, `RPO=0`; **`RF=3/min.isr=2`**: **`168/168 WRITE_OK`**, `RTO=11.35s`, `RPO=0` | **Giữ** `6p` cho `v1.6`; **Đề xuất `v1.7`:** nâng **`RF=3`** + cân nhắc `snappy` khi tải lớn |
| `EXP-006` | `2026-12-26` | `[B2]` HDFS Partition Pruning & Predicate Pushdown (`7,73M`) + Parquet Codec (`uncompressed/snappy/gzip/zstd`, năm `2022`) | Full Bronze 87 tháng (`491 MB`); `2022` = `1.762.952` dòng, 4W (`4c/8G`) | Full scan `4.247s` vs `year_month` **`0.495s`** (`8.58x`) vs `event_date`-only `1.033s` (`2.09x` chậm); write `snappy 11.1s / zstd 11.7s / gzip 12.7s` | Size 2022: `uncomp 192.75 MB`, `snappy 113.41 MB (-41.2%)`, `gzip 84.44 MB (-56.2%)`, **`zstd 85.49 MB (-55.7%)`**; xác minh `PartitionFilters` & `PushedFilters` | **Giữ** `year_month` (`ADR-007`); **Đề xuất `v1.7`:** cân nhắc **`zstd`** thay `snappy` |
| `EXP-007` | `2026-12-26` | `[B3]` Speed Layer tải (`100→500→1000→2000 msg/s`), trigger (`10s/30s/60s`) & watermark (`2m/5m/10m`) | 5 queries `update`, `2c/1G exec`, `shuffle=8`, Cassandra HA | `2000 msg/s`: `processed=2.918,7 msg/s`; trigger `10s→60s`: `726→2.014 msg/s` | Toàn bộ **`8/8 PASS`** SLO `≤60s` (`2000 msg/s` `p95=25.94s`, `458 MB` state); `10s` trigger `p50=7.05s`; `2m` WM giảm **`52%`** state rows / **`35.5%`** RAM (`drop=33.232`) | **Giữ** `30s/10m` cho `v1.6`; **Đề xuất:** giảm `WM=5m` khi tải cao (đỡ RAM, vẫn giữ độ trễ `p95=13.78s`) |
| `EXP-008` | `2026-12-26` | `[B4]` So sánh quy tắc cảnh báo luồng cũ (`5m/1m`, `count>=5 OR sev>=3`) vs `v1.6` (`5m/150s`, `count>=3 AND sev>=3`) | `10.000` dòng Kaggle thực tế trải trên khung 30 phút | Đánh giá song song trên cùng DataFrame Spark & ghi Cassandra test | Cũ: `1.126` alerts (`26` nhiễu 1 vụ, `avg_sev=2.305`) → **`v1.6`: `12` alerts (`-98.93%`), `0` nhiễu 1 vụ (`-100%`), `avg_sev=3.083`** | **Giữ (đã xác nhận)** quy tắc `v1.6` (đối xứng `-85.64%` Batch #11) |
| `EXP-009` | `2026-12-26` | `[B5]` Spark Batch Ablation: `v16_full` vs `no_cache` vs `no_broadcast` vs `no_aqe` *(bypass `_spark_metadata` bằng `basePath`)* | Full `7.728.394` dòng, 4W (`4c/8G`), `exec=6G, driver=4G, shuffle=64` | **`v16_full: 150.3s`**; `no_cache: 245.9s (+63.6%)`; `no_broadcast: 164.1s (+9.2%)`; `no_aqe: 152.3s (+1.3%)` | `spill=0 MB`, `anomalies=180.017` nhất quán; `no_aqe` tăng tasks **`1.075→1.522 (+41.6%)`**; `no_broadcast` chuyển sang `SortMergeJoin` | **Giữ** toàn bộ 3 tối ưu `v1.6`; **đã khắc phục ở `v1.7` (`ADR-009`):** tách `bronze/bulk` và `bronze/stream` cô lập `_spark_metadata` |
| `EXP-010` | `2026-12-26` | `[B6]` Cassandra Tunable Consistency (`LOCAL_ONE` vs `LOCAL_QUORUM`) × `RF=2` vs `RF=3`, khỏe (`3/3`) vs dừng `cassandra-2` (`2/3`) | Cụm 3-node HA, keyspace tạm (`500k` / `50k` rows) | `3/3 UN` write: `RF=2` `28.9s→43.2s (+49.3%)`; `RF=3` `25.2s→33.9s (+34.2%)`; Trino `p50 ~521–546 ms` | `2/3 UN`: `RF=2+QUORUM` **FAIL** Spark write & `16/20` CQL keys; **`RF=3+QUORUM` PASS** Spark write (`14.52s`) & **`20/20` CQL keys** | **Giữ** `RF=2 + LOCAL_ONE` cho AP `v1.6`; **Đề xuất `v1.7`:** nâng `RF=3` nếu bật `LOCAL_QUORUM` |
| `EXP-011` | `2026-12-26` | `[B7]` Trino Zero-ETL concurrency (`1→5→10` client) × heap (`-Xmx2G` vs `-Xmx4G`) | Dữ liệu thật `v1.6` (14 bảng), 13 queries (`lambda_views` + Superset), `1.248` lượt | `-Xmx2G`: `p50 = 135/514/2.791 ms`; `-Xmx4G`: `p50 = 168/901/2.728 ms` | Tỷ lệ lỗi **`0.0%`**; peak RAM `3.621 MiB` (`2G`) vs `4.386 MiB` (`4G`); nút thắt `c=10` do quét bảng `batch_anomaly_events` (`180k` dòng) | **Giữ** `-Xmx2G` cho `v1.6` (đủ dùng, không cần tăng heap) |
