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

---

### 1.4. Kết quả Benchmark & Tuning Bổ sung (`B1–B7`, `v1.6`)

> Các script benchmark cô lập nằm tại `project/tests/benchmarks/` (không sửa đổi logic pipeline chính `v1.6`). Chi tiết kế hoạch tại [BENCHMARK_TUNING_PLAN.md](./BENCHMARK_TUNING_PLAN.md).

#### A. `B1` — Kafka Partitions, Compression & CAP/ISR Failover *(TV 1)*
Chi tiết CSV: [b1_kafka_tuning.csv](./b1_kafka_tuning.csv) (`60.000` JSON events/lần, payload TB `658,3 B`, `acks=all, linger_ms=20`).

| Partitions | Codec | Throughput (msg/s) | Băng thông (MB/s) | Avg / p95 (ms) | Disk logical (MB) | Giảm vs `none` |
|---|---|---|---|---|---|---|
| `3` / `6` / `12` | `none` | `54.054` / `58.140` / `77.720` | `33,94` / `36,50` / `48,80` | `222,7` / `191,6` / `61,7` | `38,26` | `0,0%` (`1,00x`) |
| `3` / `6` / `12` | `gzip` | `34.843` / `32.310` / `40.053` | `21,88` / `20,29` / `25,15` | `8,8` / `9,0` / `7,9` | `4,87` / `4,93` / `5,00` | **`-86,9% .. -87,3%`** (`7,7–7,9x`) |
| `3` / `6` / `12` | `snappy` | `65.147` / **`71.090`** / **`76.825`** | `40,90` / `44,63` / `48,23` | `82,7` / `29,3` / `13,9` | `9,68` | **`-74,7%`** (`3,95x`) |

- **CAP / ISR Failover** (gửi round-robin đều cả 6 partition, dừng `lambda-kafka-2`):
  - `RF=2, min.insync.replicas=2`: đọc `OK`, ghi **`PARTIAL_PAUSED_CP`** (**`31` OK / `64` lỗi `NotEnoughReplicasError`**, đúng ~`2/3` số partition nằm trên `kafka-2`), `RTO = 11,23s`, `RPO = 0` (`205/205 acked`).
  - **`RF=3, min.insync.replicas=2`**: đọc `OK`, ghi **`WRITE_OK` (`168` OK / `0` lỗi)** — zero-downtime cả đọc lẫn ghi, `RTO = 11,35s`, `RPO = 0` (`463/463 acked`).
- **Đánh đổi:** `gzip` tiết kiệm băng thông/đĩa tối đa (`~87%`), phù hợp tải vừa; `snappy` nhanh gấp `~1,9–2,2x` `gzip` mà vẫn nén `~74,7%`. Nâng `RF=2 → RF=3` tăng `50%` chi phí đĩa/network nhưng xóa bỏ gián đoạn ghi khi mất 1 broker.

#### B. `B2` — HDFS Partition Pruning, Predicate Pushdown & Parquet Codec *(TV 1)*
Chi tiết CSV: [b2_hdfs_pruning_codec.csv](./b2_hdfs_pruning_codec.csv) (Full Bronze `7,73M` dòng; codec đo trên cả năm `2022` = `1.762.952` dòng).

| Kịch bản `B2a` | Rows khớp | Read (s) | Speedup vs Full | `PartitionFilters` | `PushedFilters` |
|---|---|---|---|---|---|
| `full_scan_87m` | `7.728.894` | `4,247` | `1,00x` | *(rỗng)* | *(rỗng)* |
| `prune_1_month` (`year_month='2022-09'`) | `139.516` | **`0,495`** | **`8,58x`** | `year_month = 2022-09` | *(rỗng)* |
| `prune_1_month_1_state` (`+ state='CA'`) | `30.900` | `0,760` | `5,59x` | `year_month = 2022-09` | `IsNotNull(state), EqualTo(state,CA)` |
| `filter_event_date_only` *(thiếu `year_month`)* | `139.516` | `1,033` | `4,11x` *(chậm **2,09x** vs pruning)* | *(rỗng)* | *(rỗng)* |

| Codec Parquet (`B2b`, 2022) | Logical Size (MB) | Tỷ lệ nén vs `uncompressed` | Giảm dung lượng | Write (s) | Read (s) |
|---|---|---|---|---|---|
| `uncompressed` | `192,75` | `1,000x` | `0,00%` | `10,530` | `1,263` |
| `snappy` *(v1.6)* | `113,41` | `1,700x` | `-41,16%` | `11,103` | `1,500` |
| `gzip` | **`84,44`** | **`2,283x`** | **`-56,19%`** | `12,723` | `1,245` |
| **`zstd`** | `85,49` | `2,255x` | **`-55,65%`** | `11,749` | `1,362` |

- **Đánh đổi:** `zstd` nén gần sát `gzip` (`85,49` vs `84,44 MB`, tốt hơn `snappy` thêm `~14,5 điểm %`) nhưng ghi nhanh hơn `gzip` (`11,75s` vs `12,72s`).

#### C. `B3` — Speed Layer Throughput, Latency & State Store *(TV 2)*
Chi tiết CSV: [b3_streaming_tuning.csv](./b3_streaming_tuning.csv) (5 queries `outputMode("update")`, `2 cores / 1G exec`, `shuffle=8`).

| Kịch bản | Rate (msg/s) | Trigger / Watermark | Processed (msg/s) | Batch `p50`/`p95` (ms) | E2E `p50`/`p95` (s) | State rows / RAM max | Dropped (WM) | SLO ≤60s |
|---|---|---|---|---|---|---|---|---|
| `B3a` | `100` | `30s` / `10m` | `243,8` | `9.665` / `25.754` | `10,97` / `25,39` | `63.227` / `15,1 MB` | `1.124` | `PASS` |
| `B3a/b` | `500` | `30s` / `10m` | `1.517,1` | `7.808` / `18.050` | `10,29` / `14,89` | `746.487` / `187,3 MB` | `16.535` | `PASS` |
| `B3a` | `1.000` | `30s` / `10m` | `2.482,5` | `10.627` / `29.165` | `12,86` / `31,05` | `713.922` / `236,6 MB` | `13.754` | `PASS` |
| `B3a` | `2.000` | `30s` / `10m` | **`2.918,7`** | `17.411` / `25.124` | `19,81` / **`25,94`** | `1.369.143` / **`458,2 MB`** | `22.285` | `PASS` |
| `B3b` | `500` | **`10s`** / `10m` | `726,1` | `5.850` / `15.998` | **`7,05`** / `14,44` | `292.406` / `72,0 MB` | `5.769` | `PASS` |
| `B3b` | `500` | **`60s`** / `10m` | `2.013,9` | `11.982` / `22.191` | `13,35` / `22,41` | `414.887` / `124,5 MB` | `3.595` | `PASS` |
| `B3b` | `500` | `30s` / **`2m`** | `573,0` | `23.633` / `28.688` | `26,97` / `32,07` | `358.429` / **`120,9 MB`** | **`33.232`** | `PASS` |
| `B3b` | `500` | `30s` / **`5m`** | `1.587,6` | `7.971` / `15.837` | `9,57` / `13,78` | `750.704` / `170,9 MB` | `17.167` | `PASS` |

- **Đánh đổi:** Giảm trigger `60s → 10s` hạ `e2e p50` từ `13,35s → 7,05s` nhưng giảm thông lượng xử lý mỗi micro-batch (`2.014 → 726 msg/s`). Giảm watermark `10m → 2m` cắt **`52,0%`** state rows (`746k → 358k`) và **`35,5%`** RAM (`187,3 → 120,9 MB`), đổi lại drop dữ liệu trễ gấp đôi (`16.535 → 33.232`).

#### D. `B4` — Định lượng Giảm Nhiễu Cảnh báo Luồng (`FR-08`, Biểu đồ #5) *(TV 2)*
Chi tiết CSV: [b4_alert_noise_comparison.csv](./b4_alert_noise_comparison.csv) (`10.000` dòng Kaggle thực tế trải trên khung 30 phút; phân bố `Severity`: `{1: 73, 2: 8.044, 3: 1.693, 4: 190}`).

| Quy tắc | Cửa sổ | Điều kiện lọc | Tổng cảnh báo | Nhiễu 1 vụ (`count=1`) | `< 3` vụ | `avg_severity` | Giảm tổng / giảm nhiễu 1 vụ |
|---|---|---|---|---|---|---|---|
| Cũ (`v1.0–v1.5`) | `5m / slide 1m` | `(count >= 5) OR (avg_sev >= 3.0)` | `1.126` | `26` | `48` | `2,305` | `0%` / `0%` |
| **Mới (`v1.6`)** | `5m / slide 150s` | `(count >= 3) AND (avg_sev >= 3.0)` | **`12`** | **`0`** | **`0`** | **`3,083`** | **`-98,93%` / `-100,0%`** |

#### E. `B5` — Spark Batch Optimization A/B Test *(TV 3)*
Chi tiết CSV: [b5_spark_ablation.csv](./b5_spark_ablation.csv) (Full `7.728.394` dòng, `4W 4c/8G`, `exec=6G, driver=4G, shuffle=64`, `anomalies=180.017` nhất quán ở cả 4 chế độ, `spill = 0 MB`).

| Cấu hình | Spark Time (s) | Chênh lệch vs `v1.6` | Shuffle R / W (GB) | Exec CPU (s) | Tasks / Stages | Plans (`BHJ/SMJ/AQE`) |
|---|---|---|---|---|---|---|
| **`v16_full`** | **`150,307`** | `0,00%` | `5,68 / 5,68` | `1.736,7` | `1.075 / 37` | `T / T / T` |
| `no_cache` | `245,859` | **`+63,57%`** | `6,28 / 6,02` | `3.002,2` | `1.292 / 54` | `T / T / T` |
| `no_broadcast` | `164,131` | **`+9,20%`** | `5,68 / 5,68` | `1.841,4` | `1.076 / 36` | `F / T / T` |
| `no_aqe` | `152,271` | `+1,31%` | `5,70 / 5,58` | `1.799,2` | **`1.522`** (`+41,6%`) / `34` | `T / T / F` |

> **Phát hiện vận hành quan trọng (`_spark_metadata` — đã khắc phục ở `v1.7`, `ADR-009`):** Khi `kafka_to_hdfs.py` (`FileStreamSink`) ghi trực tiếp vào chung thư mục `/data/accidents/bronze` với dữ liệu bulk load, Spark tạo thư mục `_spark_metadata`, khiến `spark.read.parquet(bronze_path)` mặc định chỉ đọc `440` dòng streaming thay vì `7.728.394` dòng. Trong quá trình chạy benchmark `B5` trước đó đã tạm dùng `.option("basePath", bronze_path).parquet(".../year_month=*")`. Từ **`v1.7` (`ADR-009`)**, lỗi này đã được xử lý dứt điểm bằng cách tách `/data/accidents/bronze/bulk` và `/data/accidents/bronze/stream`, đồng thời đọc hợp nhất cả hai nhánh qua `read_bronze_df` kèm đẩy bộ lọc xuống từng nhánh.

#### F. `B6` — Cassandra Tunable Consistency & Replication Factor *(TV 4)*
Chi tiết CSV: [b6_cassandra_consistency.csv](./b6_cassandra_consistency.csv) (Keyspace test riêng, `500k` dòng khi `3/3 UN`, `50k` dòng khi dừng `lambda-cassandra-2`).

| Trạng thái | `RF` | Consistency | `R+W>N` | Spark Write (s) / rows/s | Trino Read `p50` (ms) | CQL Write / Read (20 keys) |
|---|---|---|---|---|---|---|
| `3/3 UN` | `2` | `LOCAL_ONE` | Không | `28,93` / `17.281` | `537,9` (`10/10`) | `20/20` / `20/20` |
| `3/3 UN` | `2` | `LOCAL_QUORUM` | Có | `43,21` / `11.573` *(**+49,3%**)* | `546,1` (`10/10`) | `20/20` / `20/20` |
| `3/3 UN` | `3` | `LOCAL_ONE` | Không | `25,25` / `19.806` | `545,2` (`10/10`) | `20/20` / `20/20` |
| `3/3 UN` | `3` | `LOCAL_QUORUM` | Có | `33,87` / `14.762` *(**+34,2%**)* | `521,1` (`10/10`) | `20/20` / `20/20` |
| `2/3 UN` *(mất node 2)* | `2` | `LOCAL_ONE` | Không | `18,29` (`PASS`) | `592,1` (`5/5`) | `20/20` / `20/20` |
| `2/3 UN` *(mất node 2)* | `2` | `LOCAL_QUORUM` | Có | `31,47` (**`FAIL`** `Unavailable`) | `555,2` (`5/5`)* | **`4/20` OK (`16` lỗi)** |
| `2/3 UN` *(mất node 2)* | `3` | `LOCAL_ONE` | Không | `16,13` (`PASS`) | `586,0` (`5/5`) | `20/20` / `20/20` |
| `2/3 UN` *(mất node 2)* | **`3`** | **`LOCAL_QUORUM`** | **Có** | **`14,52` (`PASS`)** | `541,0` (`5/5`) | **`20/20` / `20/20`** |

*(\*Trino Cassandra connector mặc định đọc ở `LOCAL_ONE` nên không bị chặn khi node 2 dừng.)*

#### G. `B7` — Trino Zero-ETL Query Latency & Concurrency *(TV 4)*
Chi tiết CSV: [b7_trino_concurrency.csv](./b7_trino_concurrency.csv) (`1.248` lượt truy vấn trên 13 queries `lambda_views.sql` + Superset charts, dữ liệu thật `v1.6`, tỷ lệ lỗi **`0,0%`**).

| Heap | Concurrency | Execs | Errors | Avg (ms) | `p50` (ms) | `p95` (ms) | `max` (ms) | Peak RAM (MiB) |
|---|---|---|---|---|---|---|---|---|
| **`-Xmx2G`** | `1` / `5` / `10` | `39` / `195` / `390` | `0` | `228` / `814` / `2.688` | `135` / `514` / `2.791` | `804` / `2.919` / `4.627` | `870` / `4.453` / `7.441` | `2.957` / `3.228` / `3.621` |
| `-Xmx4G` | `1` / `5` / `10` | `39` / `195` / `390` | `0` | `293` / `1.090` / `2.701` | `168` / `901` / `2.728` | `1.180` / `3.023` / `4.566` | `1.257` / `4.591` / `11.103` | `2.500` / `2.779` / `4.386` |

- **Đánh đổi:** Tăng heap `-Xmx2G → -Xmx4G` không cải thiện độ trễ ở `c=1/5/10` vì nút thắt thực sự nằm ở thao tác quét bảng Cassandra (chẳng hạn `S11_batch_anomalies_top1000` quét `180k` dòng mất `844 ms` ở `c=1` và `3.489–4.290 ms` ở `c=10`). **Giữ `-Xmx2G`** là tối ưu bộ nhớ cho `v1.6`.
