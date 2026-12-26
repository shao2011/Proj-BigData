# Phân chia Đóng góp & Thuyết trình Nhóm 4 Thành viên (IT4931)

> **Phiên bản hệ thống:** `v1.7` (`EXP-004..EXP-011` + `ADR-009`) · **Dataset chuẩn:** Kaggle US Traffic Accidents (`7.728.394` dòng, `2,85 GiB` CSV, 87 tháng)  
> **Nguyên tắc phân chia:** Mỗi thành viên nắm giữ trọn vẹn **3 trục** để bảo vệ độc lập và cân bằng: **(1) Thành phần & Mã nguồn**, **(2) Mã Requirements giải quyết**, và **(3) Số liệu Tuning & Đo đạc so sánh**.  
> **Chi tiết số liệu benchmark:** Xem tại [benchmarks/README.md](./benchmarks/README.md) và [06-BASELINE-AND-TUNING.md](./design/06-BASELINE-AND-TUNING.md) *(kế hoạch gốc: [BENCHMARK_TUNING_PLAN.md](./benchmarks/BENCHMARK_TUNING_PLAN.md))*.

---

## 1. Bảng Tổng hợp Phân chia Nhóm 4 Thành viên

| Thành viên | Vai trò / Mảng phụ trách | Requirements giải quyết | Tuning & Số liệu nổi bật (`EXP-000..EXP-011`) |
|---|---|---|---|
| **TV 1 (Leader)** | Kiến trúc Tổng thể, Ingestion (Kafka) & HDFS Data Lake | `SYS-01..04`, `FR-01`, `FR-02` *(HDFS)*, `FR-03`, `NFR-04` *(Kafka + HDFS)*, `NFR-06` *(Parquet)* | `ADR-007` (>100k → **87** thư mục), `ADR-009` (`bronze/bulk` & `bronze/stream`), nén Bronze **-83,25%**, failover Kafka (`14,29s`) & HDFS (`3,61s`), **`B1`** (`snappy` **`76.825 msg/s`**, `RF=3` **`168/168 WRITE_OK`**) & **`B2`** (Pruning **`8,58x`**, `zstd` **`-55,7%`**). |
| **TV 2** | Speed Layer (Spark Structured Streaming) & Cảnh báo Luồng | `FR-04`, `FR-08` *(Speed)*, `NFR-05` | 5/5 bảng `rt_*`, sửa *Average of Averages* (#4), **`B3`** (**`8/8 PASS`** SLO `≤60s` tới `2.000 msg/s`, WM `2m` giảm `35,5%` RAM) & **`B4`** (cảnh báo `1.126 → 12`, **`-98,93%`** / **`-100%`** nhiễu 1 vụ). |
| **TV 3** | Batch Analytics, Spark Optimization & Spark MLlib | `FR-05`, `FR-06`, `FR-07`, `FR-08` *(Batch Z-score)*, `ML-01`, `ML-02`, `NFR-02`, `NFR-06` *(Schema)* | `EXP-001` (`1,66 GB → 0 MB` spill, **1,94x**), Z-score **`-85,64%`** nhiễu, `EXP-004` GBT (`AUC-PR=0,5268`, `pos_f1=0,5131`), **`B5`** (bỏ Cache **`+63,6%`**, bỏ Broadcast **`+9,2%`**, bỏ AQE **`+41,6%` tasks**). |
| **TV 4** | Serving Layer (Cassandra, Trino), Superset BI & Hạ tầng / Kiểm thử | `SYS-05`, `FR-02` *(Cassandra)*, `FR-09`, `FR-10`, `NFR-01`, `NFR-03`, `NFR-04` *(Spark + Cassandra)*, `NFR-07`, `NFR-08` | Scalability `1→2→4` (**2,381x**), failover Spark (`5,71s`) & Cassandra (`10,81s`), `13/13` biểu đồ Superset, **`B6`** (`RF=3+QUORUM` **`20/20`** khi mất node) & **`B7`** (Trino **`1.248/1.248`**, `0,0%` lỗi, giữ `-Xmx2G`). |

---

## 2. Chi tiết Đóng góp & Câu hỏi Phản biện Trọng tâm

### TV 1 (Leader) — Kiến trúc Tổng thể, Ingestion (Kafka) & HDFS Data Lake
- **(1) Thành phần & Tài liệu / Mã nguồn nắm giữ:**
  - Kiến trúc Lambda tổng thể, mô hình ELT/ETL/Zero-ETL và các quyết định thiết kế: [01-ARCHITECTURE-HLD.md](./design/01-ARCHITECTURE-HLD.md), [05-ADRS.md](./design/05-ADRS.md) (`ADR-001`, `ADR-002`, `ADR-007`, `ADR-009`).
  - Thu thập luồng & cô lập lỗi DLQ: [producer.py](../producer/producer.py), [kafka_to_hdfs.py](../spark_jobs/ingestion/kafka_to_hdfs.py), cụm Kafka 3 brokers.
  - Nạp lô lịch sử (*Historical Bootstrapping & Backfill*): [csv_bulk_to_hdfs.py](../spark_jobs/ingestion/csv_bulk_to_hdfs.py).
  - HDFS Data Lake (Bronze tách `bronze/bulk` & `bronze/stream` cô lập `_spark_metadata`, Silver Parquet + Snappy, `year_month` partitioning).
- **(2) Requirements giải quyết:** `SYS-01`, `SYS-02`, `SYS-03`, `SYS-04`, `FR-01` *(Ingestion + DLQ)*, `FR-02` *(vế HDFS Lake)*, `FR-03`, `NFR-04` *(Kafka & HDFS)*, `NFR-06` *(hiệu quả nén Parquet)*.
- **(3) Số liệu Tuning & Đo đạc:**
  - *Cơ sở `v1.6`:* Tối ưu phân vùng `ADR-007` (>100.000 thư mục `(event_date, state)` → **87 thư mục** `year_month`); nén CSV `2,85 GiB` → Bronze **`488,6–490,9 MB` (-83,25%)** (nạp `91s–134,5s`), Silver **`652,9 MB`**; Failover Kafka (`RTO = 14,29s`, `RPO = 0`) & HDFS (`RTO = 3,61s`, `RPO = 0`).
  - *`B1` (`EXP-005` — Kafka):* `snappy` 6p/12p đạt **`71.090` / `76.825 msg/s`** (`-74,7%` đĩa, nhanh ~`1,9–2,2x` `gzip`), `gzip` nén **`-87,1%`**; CAP/ISR failover khi dừng 1/3 broker: `RF=2, min.isr=2` lỗi **`64/95`** ghi (`NotEnoughReplicasError`, `RTO = 11,23s`), còn **`RF=3, min.isr=2`** đạt **`168/168 WRITE_OK`** zero-downtime cả đọc lẫn ghi (`RTO = 11,35s`, `RPO = 0`).
  - *`B2` (`EXP-006` — HDFS):* Partition Pruning `year_month` đọc 1 tháng **`0,495s`** vs Full Scan `4,247s` (**`8,58x`**), nhanh gấp **`2,09x`** lọc chỉ theo `event_date` (`1,033s`); codec **`zstd`** nén **`-55,7%`** (gần ngang `gzip -56,2%`, vượt trội `snappy -41,2%`) mà ghi nhanh hơn `gzip` (`11,75s` vs `12,72s`).
- **Câu hỏi phản biện cần chuẩn bị:**
  1. Tại sao chọn Kiến trúc **Lambda** thay vì **Kappa** cho bài toán phân tích nhiều năm & huấn luyện ML?
  2. Vì sao cần 2 đường nạp vào HDFS Bronze (Kafka Archiver vs Bulk Load bỏ qua Kafka)? Phân biệt *Bootstrapping*, *Backfill* và *Reprocessing*.
  3. Tại sao chiến lược phân vùng `(event_date, state)` gây áp lực nghiêm trọng lên RAM NameNode (*Small Files Problem*) và `year_month` khắc phục thế nào?
  4. Với Kafka `RF=2, min.insync.replicas=2`, điều gì xảy ra khi mất 1/3 broker — khác gì so với `RF=3, min.insync.replicas=2`?
  5. Tại sao ghi chung Bulk Load và Structured Streaming `FileStreamSink` vào cùng thư mục Bronze lại gây lỗi ẩn dữ liệu do `_spark_metadata`, và `ADR-009` giải quyết triệt để như thế nào (kèm di chuyển metadata `O(1)` trên HDFS)?

---

### TV 2 — Speed Layer (Spark Structured Streaming) & Cảnh báo Luồng
- **(1) Thành phần & Mã nguồn nắm giữ:**
  - Stream Processing Engine: [speed_layer.py](../spark_jobs/streaming/speed_layer.py) (5 truy vấn `outputMode("update")` song song ghi vào 5 bảng `rt_*`).
  - Cơ chế *Event-time Watermarking* (`10m`), *Stateful Deduplication*, *HDFS Checkpointing* và *Idempotent Cassandra Upsert* (`ADR-003`).
  - Thiết kế lại logic cảnh báo luồng `5m / slide 150s` (`accident_count >= 3 AND avg_severity >= 3.0`) và cột cộng tính `sum_risk_index` sửa lỗi *Average of Averages*.
- **(2) Requirements giải quyết:** `FR-04`, `FR-08` *(vế Speed Layer `rt_anomaly_alerts`)*, `NFR-05` *(Latency ≤ 30–60s, giới hạn State Store, end-to-end exactly-once)*.
- **(3) Số liệu Tuning & Đo đạc:**
  - *Cơ sở `v1.6`:* Kiểm chứng thông luồng 5/5 bảng `rt_*` trên luồng có tiêm nhiễu `--late-ratio`, `--dup-ratio`, `--corrupt-ratio`; sửa sai số toán học `AVG(avg_risk_index)` → `SUM(sum_risk_index)/SUM(accident_count)`; giảm lặp cảnh báo bằng bước trượt `150s`.
  - *`B3` (`EXP-007` — Streaming SLO):* **`8/8 PASS`** SLO `≤ 60s` kể cả ở **`2.000 msg/s`** (`processed = 2.918,7 msg/s`, `e2e p95 = 25,94s`, State RAM `458,2 MB`); giảm trigger `60s → 10s` hạ `e2e p50` từ `13,35s → 7,05s` (giảm thông lượng `2.014 → 726 msg/s`); giảm watermark `10m → 2m` cắt **`52,0%`** state rows & **`35,5%`** RAM (`187,3 → 120,9 MB`), đổi lại drop late events gấp đôi (`16.535 → 33.232`).
  - *`B4` (`EXP-008` — Alert Noise):* Quy tắc `v1.6` (`5m/150s`, `count >= 3 AND avg_sev >= 3.0`) cắt cảnh báo từ **`1.126 → 12` (-98,93%)** và triệt tiêu **`100%`** nhiễu 1 vụ (`26 → 0`, `avg_severity` tăng `2,305 → 3,083`).
- **Câu hỏi phản biện cần chuẩn bị:**
  1. Giải thích sự khác nhau giữa *Event-time* và *Processing-time*; cơ chế `watermark = 10 minutes` xử lý sự kiện đến trễ và chặn tràn RAM State Store ra sao?
  2. Ba yếu tố nào kết hợp với nhau để đạt ngữ nghĩa *end-to-end exactly-once* trong Speed Layer?
  3. Vì sao lấy `AVG(avg_risk_index)` trên các cửa sổ 1 phút lại sai về mặt toán học (*Average of Averages*)?
  4. Tại sao cửa sổ trượt `5m / slide 150s` kèm điều kiện `AND` vẫn có sự đánh đổi giữa độ trễ phát hiện sớm và lượng cảnh báo lặp (*alert fatigue*)?

---

### TV 3 — Batch Analytics, Spark Optimization & Spark MLlib
- **(1) Thành phần & Mã nguồn nắm giữ:**
  - Batch Analytics Engine: [batch_layer.py](../spark_jobs/batch/batch_layer.py), [logic.py](../spark_jobs/common/logic.py), [transformations.py](../spark_jobs/common/transformations.py).
  - Các kỹ năng Spark trung cấp: Window (`dense_rank`, `row_number`, `rowsBetween`, `lag`), `pivot`, unpivot `stack()`, `percentile_approx`, 4 PySpark UDF, Broadcast Join vs Sort-Merge Join, Cache `MEMORY_AND_DISK`, AQE `skewJoin`, Physical Execution Plans ([SPARK_TECHNIQUES.md](./SPARK_TECHNIQUES.md)).
  - Batch Z-score Anomaly (`z_score >= 2.0 AND observed_count >= 3`) và Spark MLlib Pipeline: [train_severity_model.py](../spark_jobs/ml/train_severity_model.py) (`ADR-008`).
- **(2) Requirements giải quyết:** `FR-05`, `FR-06`, `FR-07`, `FR-08` *(vế Batch `batch_anomaly_events`)*, `ML-01`, `ML-02`, `NFR-02`, `NFR-06` *(Schema resilience khi xử lý & suy luận)*.
- **(3) Số liệu Tuning & Đo đạc:**
  - *Cơ sở `v1.6`:*
    - `EXP-000 → EXP-001`: Khắc phục `SparkOutOfMemoryError` do skew bang `CA` (~1,74M dòng), giảm Batch `277,9s → 143,2s` (**1,94x**), triệt tiêu disk spill **`1,66 GB → 0 MB`**.
    - `EXP-004` Z-score: Giảm nhiễu `batch_anomaly_events` từ **`1.253.374` → `180.017` dòng (-85,64%)**.
    - `EXP-000 → EXP-004` MLlib: Chuyển từ `RF 50/8` (`F1_pos = 0,0171`) → `RF 100/12 + weightCol` (`F1_pos = 0,5030`, `986,3s`) → **`GBT 50/6 + weightCol`** (`AUC-ROC = 0,8151`, **`AUC-PR = 0,5268`**, **`pos_f1 = 0,5131`**, train nhanh gấp đôi RF tuned).
  - *`B5` (`EXP-009` — Spark Ablation trên 7,73M dòng, `4W 4c/8G`):* Full `v1.6` = **`150,3s`** (`0 MB` spill); tắt **Cache `silver_df`** chậm thêm **`+63,57%`** (`245,9s`); tắt **Broadcast Join** chậm thêm **`+9,20%`** (`164,1s`); tắt **AQE** tăng số task **`+41,6%`** (`1.075 → 1.522`). Đồng thời phát hiện thực chiến bẫy `_spark_metadata` khi streaming & bulk load ghi chung Bronze (đã phối hợp xử lý dứt điểm ở `v1.7` qua `ADR-009` & `read_bronze_df`, 4 unit tests mới).
- **Câu hỏi phản biện cần chuẩn bị:**
  1. Khi nào Catalyst chọn **Broadcast Hash Join**, khi nào dùng **Sort-Merge Join**? Vì sao phải đặt `hint("merge")` cho baseline Z-score?
  2. Vì sao `repartition(shuffle_partitions, "state", "year_month")` lại phá được data skew bang `CA` và đưa disk spill về `0 MB`?
  3. Đánh đổi hiệu năng giữa PySpark Python UDF (tốn serialization JVM↔Python) so với Spark native expressions là gì?
  4. Tại sao với dữ liệu mất cân bằng lớp (~19,5%), ta lại dùng **`auc_pr`** và **`pos_f1`** thay cho `Accuracy`? *(Lưu ý trung thực về biến `distance_mi` và phân biệt correlation vs causality trong Feature Importance.)*

---

### TV 4 — Serving Layer (Cassandra, Trino), Superset BI & Hạ tầng / Kiểm thử
- **(1) Thành phần & Mã nguồn nắm giữ:**
  - Cassandra Query-driven 14 bảng (HA 3 nodes): [schema.cql](../cassandra/schema.cql).
  - Trino MPP & Lambda Merge (`ADR-004`): [lambda_views.sql](../trino/lambda_views.sql).
  - Apache Superset Dashboard 13 biểu đồ (đã rà chuẩn thang đo & UX trên `1.5.3`): [dashboard_spec.json](../superset/dashboard_spec.json), [build_dashboard_zip.py](../superset/build_dashboard_zip.py), [superset_init.sh](../superset/superset_init.sh).
  - Hạ tầng Docker Compose, Kubernetes manifests (`k8s/`), Observability (Spark History Server, Prometheus, Grafana), Unit & Cross-config Tests (`tests/unit/`), Benchmark scripts (`tests/scalability/`, `tests/fault_tolerance/`).
- **(2) Requirements giải quyết:** `SYS-05`, `FR-02` *(vế Cassandra Serving)*, `FR-09`, `FR-10`, `NFR-01`, `NFR-03`, `NFR-04` *(Spark & Cassandra)*, `NFR-07`, `NFR-08` *(manifests)*.
- **(3) Số liệu Tuning & Đo đạc:**
  - *Cơ sở `v1.6`:* Scalability `1 → 2 → 4` Spark Workers trên 7,73M dòng (`524,79s → 316,62s [1,657x] → 220,37s [2,381x]`; E2E 4W có ghi Cassandra `194,9s` Spark ở `EXP-004`); Failover Spark Worker (`RTO = 5,71s`) & Cassandra 3-node HA (`RTO = 10,81s`), `RPO = 0`; kiểm chứng **`13/13` biểu đồ** render trên Superset `1.5.3` và toàn bộ unit tests `PASS`.
  - *`B6` (`EXP-010` — Cassandra CAP):* Ở `3/3 UN`, `LOCAL_QUORUM` làm ghi chậm hơn `+49,3%` (`RF=2`) / `+34,2%` (`RF=3`); khi dừng 1/3 node, `RF=2 + LOCAL_QUORUM` **FAIL** (`16/20` lỗi `Unavailable`), còn **`RF=3 + LOCAL_QUORUM`** **PASS** cả Spark write (`14,52s`) lẫn **`20/20`** CQL keys.
  - *`B7` (`EXP-011` — Trino Concurrency):* Chạy **`1.248/1.248` lượt truy vấn `0,0%` lỗi** (`c=1/5/10`); nâng heap `-Xmx2G → -Xmx4G` không cải thiện độ trễ (`p50`: `135/514/2.791 ms` vs `168/901/2.728 ms`) do nút thắt quét `180k` dòng `batch_anomaly_events` → giữ **`-Xmx2G`**.
- **Câu hỏi phản biện cần chuẩn bị:**
  1. Cách chọn **Partition Key** và **Clustering Key** trong Cassandra để tránh *hot partition* và khớp truy vấn đọc?
  2. Tại sao đặt Trino MPP ở giữa thay vì ETL dữ liệu sang PostgreSQL (`Zero-ETL`)? Cơ chế `last_batch_cutoff` có rủi ro trùng/hụt gì ở ranh giới giữa Batch và Speed?
  3. Giải thích vì sao tăng `1 → 4` Spark Workers (4× tài nguyên) chỉ đạt speedup **`2,381x`** dưới góc nhìn **Định luật Amdahl** và chi phí shuffle/I/O?
  4. Phân biệt *SPOF mất dữ liệu* (`RPO=0` đã được bảo vệ bằng `RF=2`) vs *SPOF gián đoạn dịch vụ* (HDFS NameNode, Spark Master, ZooKeeper, Trino hiện vẫn 1 node ở môi trường Compose).

---

## 3. Mạch Thuyết trình Gợi ý (4 Phần Nối tiếp Liền mạch)

1. **TV 1 (Leader — 25%):** Bài toán & Requirements → Kiến trúc Lambda (`ELT → ETL → Zero-ETL`) & ADRs → Ingestion Kafka/DLQ & HDFS Data Lake (`ADR-007`, nén `-83,25%`, `B1`, `B2`).
2. **TV 2 (20%):** Speed Layer Structured Streaming → Watermark/Dedup/Exactly-Once → Cảnh báo `5m/150s` & `sum_risk_index` (`B3`, `B4`).
3. **TV 3 (30%):** 6 nhóm kỹ năng Spark Batch → Tối ưu phá skew bang `CA` (`EXP-001`, `B5`) → Z-score `-85,64%` nhiễu → MLlib `GBT + weightCol` & Feature Importances (`EXP-004`).
4. **TV 4 (25%):** Cassandra Query-driven (`B6`) & Trino Lambda Merge (`B7`) → Demo trực tiếp Dashboard **13 biểu đồ** Superset → Kết quả Scalability `1→2→4`, Chaos Failover 4 tầng & Lộ trình K8s Phase 2.
