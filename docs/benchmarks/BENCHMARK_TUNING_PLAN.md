# Kế hoạch Benchmark & Tuning Bổ sung (`B1–B7`, tùy chọn `B8`)

> **Mốc nền hiện tại:** `v1.6` (`EXP-004`) · **Dữ liệu chuẩn:** `US_Accidents_March23.csv` (`7.728.394` dòng, đã nạp sẵn trong HDFS Bronze `year_month` ~`490 MB`).  
> **Mục tiêu:** Bổ sung đầy đủ số liệu định lượng cho các tham số còn đang chọn theo lý thuyết thiết kế, cân bằng bằng chứng thực nghiệm cho cả 4 thành viên (xem [TEAM_CONTRIBUTION.md](../TEAM_CONTRIBUTION.md)).

---

## 1. Quy tắc An toàn Vận hành Cụm

- Chỉ làm việc trong `/home4/haons/Proj-BigDataStorProc/project/` (giữ `/home4/haons/Proj-BigDataStorProc/bigdata` ở chế độ read-only); tuân thủ [DOC_STANDARDS.md](../DOC_STANDARDS.md).
- **KHÔNG xóa hay nạp lại HDFS Bronze 7,73M dòng** (chỉ đọc từ dữ liệu sẵn có).
- **Cô lập thử nghiệm:** Với `B1`, `B4`, `B6`, ưu tiên dùng **topic / bảng / keyspace test riêng** (hoặc khôi phục đúng cấu hình chuẩn `v1.6` ngay sau khi đo xong và dọn tài nguyên tạm).
- **Dừng 2 job streaming nền** (`kafka_to_hdfs.py`, `speed_layer.py`) trước khi chạy các benchmark nặng về Spark/HDFS (`B2`, `B5`) để giải phóng toàn bộ CPU/RAM; bật lại sau khi hoàn tất.
- **Lưu trữ kết quả:** Ghi CSV chi tiết vào `project/docs/benchmarks/`, tổng hợp vào [benchmarks/README.md](./README.md) và bổ sung các dòng `EXP-005..EXP-011` vào [06-BASELINE-AND-TUNING.md](../design/06-BASELINE-AND-TUNING.md).

---

## 2. Tổng quan & Thứ tự Thực hiện Gợi ý

| Mã | Mức ưu tiên | Thành viên | Trọng tâm lý thuyết IT4931 | Ước tính |
|---|---|---|---|---|
| **`B3`** | **Cao nhất** | TV 2 *(Speed)* | Structured Streaming SLO (`NFR-05`), Throughput, Latency & State Store | ~25–30 phút |
| **`B1`** | **Cao** | TV 1 *(Kafka)* | Partitioning, Compression, ISR & **CAP/Durability (`RF=2` vs `RF=3`)** | ~15–20 phút |
| **`B5`** | **Cao** | TV 3 *(Spark)* | A/B test Cache, Broadcast Join & AQE (`NFR-02`) | ~25–35 phút |
| **`B6`** | **Trung bình–Cao** | TV 4 *(Cassandra)* | **Tunable Consistency (`R + W > N`)** & Replication Factor trên cụm HA | ~15–20 phút |
| **`B2`** | **Trung bình** | TV 1 *(HDFS)* | Partition Pruning, Predicate Pushdown & Columnar Codec trade-off | ~15 phút |
| **`B4`** | **Trung bình** | TV 2 *(Speed)* | Định lượng giảm nhiễu cảnh báo luồng (`FR-08`, Biểu đồ #5) | ~10 phút |
| **`B7`** | **Trung bình** | TV 4 *(Trino)* | Zero-ETL Query Latency (`p50`/`p95`) & Concurrency (`FR-09`, `FR-10`) | ~15 phút |
| **`B8`** | *Tùy chọn* | TV 4 *(Infra)* | Re-run Scalability `1→2→4` có ghi Cassandra (`v1.6`) hoặc K8s (`NFR-08`) | ~30+ phút |

---

## 3. Đặc tả Chi tiết Từng Benchmark

### `B1` — Kafka Partitions, Compression & CAP/ISR Failover *(TV 1)*
- **Truy vết:** `FR-01`, `NFR-04` (Kafka 3 brokers).
- **Biến cố định:** Cụm 3 Kafka brokers (`lambda-kafka-1..3`), `acks=all`, `linger_ms=20`, payload JSON chuẩn 25 trường (~50.000–100.000 events trên topic test riêng `bench-raw-*`).
- **Kịch bản & Biến độc lập:**
  - *(B1a — Throughput & Bandwidth):* Quét số partitions (`3` vs `6` vs `12`) × `compression_type` (`none` vs `gzip` vs `snappy`).
  - *(B1b — CAP / ISR Failover):* Dừng `lambda-kafka-2` giữa lúc gửi liên tục ở 2 cấu hình: `RF=2, min.insync.replicas=2` vs **`RF=3, min.insync.replicas=2`**.
- **Chỉ số đo:** Throughput (`msg/s`, `MB/s`), tỷ lệ nén payload/log trên broker, trạng thái đọc/ghi và thời gian gián đoạn (RTO) khi dừng 1 broker.
- **CSV đầu ra gợi ý:** `docs/benchmarks/b1_kafka_tuning.csv`.

| Partitions | Codec | Throughput (msg/s) | MB/s | RF / min.isr | Hành vi khi mất 1 broker |
|---|---|---|---|---|---|
| 3 / 6 / 12 | none / gzip / snappy | … | … | 2/2 vs 3/2 | Read OK, Write paused vs **Read & Write OK** |

---

### `B2` — HDFS Partition Pruning, Predicate Pushdown & Parquet Codec *(TV 1)*
- **Truy vết:** `FR-02`, `NFR-02`, `NFR-06` (`ADR-007`).
- **Biến cố định:** HDFS Bronze 7,73M dòng (87 tháng), 4 Spark Workers (`4c/8G`), dừng 2 job streaming nền.
- **Kịch bản & Biến độc lập:**
  - *(B2a — Pruning & Pushdown):* So sánh thời gian đọc + đếm/tổng hợp giữa: (1) Full Scan cả 87 tháng, (2) Lọc 1 tháng (`year_month = '2022-09'`), (3) Lọc 1 tháng + 1 bang (`state = 'CA'`), (4) Lọc chỉ theo `event_date` (không lọc `year_month` để kiểm tra có bị quét dư phân vùng không). Kiểm chứng `PartitionFilters` & `PushedFilters` trong physical plan.
  - *(B2b — Parquet Codec):* Ghi lại **1 năm dữ liệu** (VD: `2022`, ~1,76M dòng) sang thư mục tạm `/tmp/bench_codec_*` với 3 codec: `snappy`, `gzip`, `zstd` *(hoặc `uncompressed` làm mốc gốc)*.
- **Chỉ số đo:** Thời gian đọc (s), số files/bytes được quét, dung lượng lưu trữ (MB), tỷ lệ nén so với `uncompressed`/CSV.
- **CSV đầu ra gợi ý:** `docs/benchmarks/b2_hdfs_pruning_codec.csv`.

---

### `B3` — Speed Layer Throughput, Latency & State Store *(TV 2)*
- **Truy vết:** `FR-04`, `NFR-05` (`SLO ≤ 30–60s`).
- **Biến cố định:** Speed Layer 5 queries `outputMode("update")`, Cassandra HA 3 nodes, checkpoint test riêng `/checkpoints/bench_speed_*`.
- **Kịch bản & Biến độc lập:**
  - *(B3a — Tải tăng dần):* Đẩy `producer.py` qua topic test ở các mức **`100 → 500 → 1.000 → 2.000 msg/s`** (mỗi mức chạy 3–5 phút để ổn định).
  - *(B3b — Trigger & Watermark):* Ở mức tải đại diện (VD: `500 msg/s`), so sánh `STREAM_TRIGGER_SECONDS` (`10s` vs `30s` vs `60s`) và `WATERMARK_DELAY` (`2m` vs `5m` vs `10m`).
- **Chỉ số đo:** Lấy từ Spark Structured Streaming `lastProgress` / Spark History Server: `inputRowsPerSecond`, `processedRowsPerSecond`, `batchDuration (ms)`, `end-to-end latency (p50/p95 s)`, và kích thước State Store (`numRowsTotal`, `memoryUsedBytes`).
- **CSV đầu ra gợi ý:** `docs/benchmarks/b3_streaming_tuning.csv`.

---

### `B4` — Định lượng Giảm Nhiễu Cảnh báo Luồng (`FR-08`, Biểu đồ #5) *(TV 2)*
- **Truy vết:** `FR-08`, `FR-10` (#5).
- **Biến cố định:** Phát **cùng 1 tập dữ liệu stream** (VD: `5.000–10.000` bản ghi thực tế từ mẫu Kaggle có phân bố `Severity` tự nhiên) vào 2 query đọc song song trên cùng Spark session (ghi ra bảng test hoặc in đếm bộ nhớ).
- **Biến độc lập (2 quy tắc):**
  - *Cũ:* `window(5 minutes, 1 minute)` và lọc `(count >= 5) OR (avg_severity >= 3.0)`.
  - *Mới (`v1.6`):* `window(5 minutes, 150 seconds)` và lọc `(count >= 3) AND (avg_severity >= 3.0)`.
- **Chỉ số đo:** Tổng số dòng cảnh báo sinh ra, số cảnh báo "nhiễu 1 vụ đơn lẻ" (`count = 1`), tỷ lệ phần trăm giảm nhiễu (cung cấp số liệu đối xứng với con số **`-85,64%`** của Batch #11).
- **CSV đầu ra gợi ý:** `docs/benchmarks/b4_alert_noise_comparison.csv`.

---

### `B5` — Spark Batch Optimization A/B Test *(TV 3)*
- **Truy vết:** `FR-05`, `FR-06`, `FR-07`, `NFR-02`.
- **Biến cố định:** Full Bronze 7,73M dòng, `4W (4c/8G)`, `exec=6G, driver=4G`, `shuffle=64`, `SKIP_CASSANDRA=1`, dừng 2 job streaming nền.
- **Biến độc lập (chạy 4 cấu hình đối chiếu — bằng biến môi trường/flag tạm hoặc script benchmark riêng để không làm hỏng code chính `batch_layer.py`):**
  1. **Full Optimized (`v1.6`):** Cache `MEMORY_AND_DISK` + Broadcast Join + AQE `true`.
  2. **Tắt Cache:** Bỏ `.persist(MEMORY_AND_DISK)` trên `silver_df`.
  3. **Tắt Broadcast Join:** `spark.sql.autoBroadcastJoinThreshold=-1` và bỏ `F.broadcast()` khi join bảng chiều.
  4. **Tắt AQE:** `spark.sql.adaptive.enabled=false` (và tắt `skewJoin`).
- **Chỉ số đo:** Thời gian thực thi tổng (s), tổng *Shuffle Read / Write (GB)*, *Memory / Disk Spill (MB/GB)* (lấy từ Spark event logs / History Server).
- **CSV đầu ra gợi ý:** `docs/benchmarks/b5_spark_ablation.csv`.

---

### `B6` — Cassandra Tunable Consistency & Replication Factor *(TV 4)*
- **Truy vết:** `FR-02`, `NFR-04` (định lý CAP — $R + W > N$).
- **Biến cố định:** Cụm Cassandra HA 3 nodes (`3 × UN`), dùng **keyspace test riêng** (`bench_consistency_rf2`, `bench_consistency_rf3`) và xóa sau khi đo.
- **Biến độc lập:**
  - Consistency: **`LOCAL_ONE`** vs **`LOCAL_QUORUM`**.
  - Replication Factor: **`RF=2`** vs **`RF=3`**.
  - Trạng thái cụm: Đủ 3 nodes vs **dừng `lambda-cassandra-2`** (1/3 node).
- **Chỉ số đo:** Thời gian ghi lô từ Spark (s) trên tập ~500k–1M dòng tổng hợp/bảng test, độ trễ đọc từ Trino (ms), và kết quả thành công/thất bại của đọc & ghi khi mất 1 node.
- **CSV đầu ra gợi ý:** `docs/benchmarks/b6_cassandra_consistency.csv`.

---

### `B7` — Trino Query Latency & Concurrency *(TV 4)*
- **Truy vết:** `FR-09`, `FR-10` (Zero-ETL Serving).
- **Biến cố định:** Dữ liệu thật `v1.6` trong Cassandra (`14` bảng), chạy 3 câu truy vấn `lambda_views.sql` và đại diện 13 truy vấn Superset.
- **Biến độc lập:**
  - Mức đồng thời: **`1 → 5 → 10` client song song**.
  - Trino Heap: **`-Xmx2G`** (Baseline) vs **`-Xmx4G`**.
- **Chỉ số đo:** Độ trễ từng nhóm truy vấn **`p50` / `p95` / `max` (ms)**, tỷ lệ lỗi/timeout, RAM sử dụng (`docker stats`).
- **CSV đầu ra gợi ý:** `docs/benchmarks/b7_trino_concurrency.csv`.

---

### `B8` *(Tùy chọn mở rộng)* — Scalability `v1.6` E2E / Kubernetes Phase 2 *(TV 4)*
- Chạy lại `./tests/scalability/run_scalability_compose.sh` trên bản `v1.6` có bật ghi Cassandra (`SKIP_CASSANDRA=0`) để so sánh với mốc thuần Compute `SKIP_CASSANDRA=1` trước đó; hoặc triển khai thử nghiệm `project/k8s/` trên `kind`/Minikube cho `NFR-08`.

---

## 4. Prompt Gợi ý để Mở Session Chạy Toàn bộ `B1–B7`

```text
Hãy đọc kỹ các tệp sau trước khi thực hiện:
- /home4/haons/Proj-BigDataStorProc/project/docs/benchmarks/BENCHMARK_TUNING_PLAN.md
- /home4/haons/Proj-BigDataStorProc/project/docs/benchmarks/README.md
- /home4/haons/Proj-BigDataStorProc/project/docs/design/06-BASELINE-AND-TUNING.md
- /home4/haons/Proj-BigDataStorProc/project/docs/DOC_STANDARDS.md

Quy tắc bắt buộc:
- Giữ nguyên /home4/haons/Proj-BigDataStorProc/bigdata (read-only), chỉ làm việc trong /home4/haons/Proj-BigDataStorProc/project/.
- KHÔNG xóa hay nạp lại HDFS Bronze 7,73M dòng.
- Dùng topic/bảng/keyspace/checkpoint test tạm cho B1, B3, B4, B6 và dọn sạch + khôi phục cụm về đúng cấu hình chuẩn v1.6 sau khi hoàn tất.
- Dừng 2 job streaming nền trước khi chạy B2, B5 và bật lại khi chạy B3, B4 hoặc sau khi xong.

Nhiệm vụ:
1. Lần lượt thực thi đầy đủ các benchmark từ B1 đến B7 theo thứ tự ưu tiên (B3 → B1 → B5 → B6 → B2 → B4 → B7), ưu tiên viết script benchmark gọn nhẹ trong thư mục tạm hoặc tests/benchmarks/ (không làm hỏng logic chính của pipeline v1.6).
2. Lưu đầy đủ CSV kết quả từng bài vào project/docs/benchmarks/b1_*.csv .. b7_*.csv.
3. Cập nhật bảng tổng hợp số liệu & nhận xét đánh đổi (trade-offs) vào project/docs/benchmarks/README.md và bổ sung các dòng thử nghiệm EXP-005..EXP-011 vào project/docs/design/06-BASELINE-AND-TUNING.md.
4. Xuất báo cáo tóm tắt: mỗi benchmark nêu rõ số liệu đo, kết luận kỹ thuật gắn với lý thuyết IT4931, và xác nhận cấu hình nào nên GIỮ làm v1.6 hay ĐỀ XUẤT tuning tiếp theo.
```
