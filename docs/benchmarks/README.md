# Tài liệu Kiểm thử Hiệu năng & Chịu lỗi (Benchmarks)

## 1. Giai đoạn 1: Kiểm thử trên Docker Compose (Chính)

### 1.1. Đo Scalability (`1 → 2 → 4` Spark Workers)
Chạy khi cụm Docker Compose đang hoạt động (`./scripts/start_compose.sh --workers 2 --ha`):
```bash
./tests/scalability/run_scalability_compose.sh
```
Script tự động khuếch đại dữ liệu bằng `producer/data_amplifier.py`, nạp vào HDFS Bronze, scale `spark-worker` qua `1 → 2 → 4` container, chạy `batch_layer.py` và lưu kết quả vào `docs/benchmarks/scalability_compose_results.csv`.

### 1.2. Kiểm thử Fault-Tolerance (Docker Compose)
```bash
./tests/fault_tolerance/test_compose_failover.sh
```
Kiểm thử tuần tự: dừng `lambda-kafka-2` (RF=2), dừng `lambda-hdfs-datanode-2` (RF=2), dừng 1 `spark-worker` giữa lúc chạy batch, và dừng `lambda-cassandra-2` (khi chạy profile `--ha`).

---

## 2. Giai đoạn 2: Kiểm thử trên Kubernetes (`kind` / Minikube)

- Scalability K8s: `./tests/scalability/run_scalability_test.sh` (ghi vào `docs/benchmarks/scalability_results.csv`).
- Fault-tolerance K8s:
  - `./tests/fault_tolerance/test_kafka_failover.sh`
  - `./tests/fault_tolerance/test_spark_failover.sh`
  - `./tests/fault_tolerance/test_cassandra_failover.sh`
  - `./tests/fault_tolerance/test_hdfs_failover.sh`

---

### 1.3. Kết quả Thực nghiệm Đã Đo trên Full Kaggle Dataset (7.728.394 dòng)

#### A. Hiệu quả Lưu trữ & Nén HDFS Parquet (`NFR-06`, `ADR-007`)
- **Dữ liệu gốc (`US_Accidents_March23.csv`):** `3.058.183.727 bytes` (~`2,85 GiB`).
- **HDFS Bronze (`Parquet + Snappy`, 87 phân vùng `year_month`):** `512.288.536 bytes` (~`488,6 MB` logical; `1.024.577.072 bytes` với `RF=2`) → **giảm 83,25% dung lượng đĩa** (thời gian nạp: `134,459s`), `hdfs fsck` **HEALTHY**.
- **HDFS Silver (`Parquet + Snappy`, 87 phân vùng `year_month`):** `684.639.499 bytes` (~`652,9 MB` logical), `hdfs fsck` **HEALTHY**.

#### B. Kết quả Scalability (`1 → 2 → 4` Spark Workers — `NFR-03`)
- **Phương pháp đo:** Chạy `batch_layer.py` trên toàn bộ **7.728.394 dòng** (`BENCH_MODE=full`, `SKIP_CASSANDRA=1` để tách bạch thuần hiệu năng mở rộng Spark Compute/HDFS), cấu hình đồng nhất `2 cores / 6 GB RAM` mỗi worker (`4g` executor/driver, `SPARK_SHUFFLE_PARTITIONS=64`). Chi tiết CSV: [scalability_compose_results.csv](./scalability_compose_results.csv).
- **Lưu ý ngưỡng bộ nhớ:** Khi thử nghiệm cấu hình Baseline hẹp `1 worker (2 cores / 3 GB, 2g executor, shuffle=16)` trên toàn bộ 7.73M dòng, job gặp `SparkOutOfMemoryError` sau `1734,47s` do lệch phân vùng theo bang `CA` (~1,74M dòng dồn vào một task). Nâng lên `6 GB` worker (`4g` executor, `shuffle=64`) giúp cả 3 mốc chạy ổn định không OOM.

| Số Spark Workers | Tổng Cores / RAM | Số dòng xử lý | Thời gian chạy (s) | Speedup vs 1W | Trạng thái |
|---|---|---|---|---|---|
| 1 | 2 cores / 6 GB | 7.728.394 | 524,786 | 1,000x | `PASS` |
| 2 | 4 cores / 12 GB | 7.728.394 | 316,620 | 1,657x | `PASS` |
| 4 | 8 cores / 24 GB | 7.728.394 | 220,368 | 2,381x | `PASS` |

- **Kiểm chứng End-to-End 4 Workers (có ghi đầy đủ 6 bảng `batch_*` + `batch_metadata` lên Cassandra):** `188,472s` Spark internal (`270,264s` wall-clock) trên toàn bộ 7.728.394 dòng.

#### C. Kết quả Fault-Tolerance (`NFR-04`, Cụm 3-node HA)
Chi tiết CSV: [failover_compose_results.csv](./failover_compose_results.csv).

| Tầng | Kịch bản lỗi | RTO đo được | RPO | Tính liên tục dịch vụ | Trạng thái |
|---|---|---|---|---|---|
| **Kafka** | Dừng `lambda-kafka-2` (`RF=2, min.isr=2`) | **14,29s** | `RPO = 0` (`10/10` msgs) | Đọc liên tục; ghi tạm dừng theo `min.insync.replicas=2` (bảo toàn CP/durability) tới khi broker phục hồi | `PASS` |
| **HDFS** | Dừng `lambda-hdfs-datanode-2` (`RF=2`) | **3,61s** | `RPO = 0` (`1.943.478 B` đọc trực tiếp) | Đọc zero-downtime qua bản sao còn lại (`-Ddfs.client.use.datanode.hostname=false`), `fsck` **HEALTHY** | `PASS` |
| **Spark** | Dừng 1 `spark-worker` giữa job (`1.762.452` dòng năm 2022) | **5,71s** | `RPO = 0` (DAG lineage retry) | Executor mất task tự chạy lại trên worker còn lại (`127,718s`, `exit=0`) | `PASS` |
| **Cassandra** | Dừng `lambda-cassandra-2` (`RF=2, LOCAL_ONE`) | **10,81s** | `RPO = 0` (`7.728.394` rows intact) | Đọc CQL zero-downtime, node tự gia nhập lại ring (`3 × UN`) | `PASS` |
