# 01. Thiết kế Kiến trúc Tổng thể (High-Level Design — HLD)

> **Mốc thiết kế:** Baseline v1.0 · **Tuân thủ:** [DOC_STANDARDS.md](../DOC_STANDARDS.md) · **Truy vết:** `SYS-01..05`, `NFR-01..08`

---

## 1. Bối cảnh & Mục tiêu Kiến trúc

Hệ thống giải quyết bài toán lưu trữ, phân tích và giám sát **dữ liệu tai nạn giao thông Hoa Kỳ (US Traffic Accidents)** trên hai trục yêu cầu đồng thời:
1. **Độ trễ thấp (Speed):** Phát hiện nhanh điểm nóng và cảnh báo bất thường theo cửa sổ phút khi sự kiện mới phát sinh (`FR-04`, `FR-08`, `NFR-05`).
2. **Độ chính xác toàn cục & Tái xử lý (Batch & ML):** Lưu giữ toàn bộ dữ liệu gốc bất biến trên quy mô hàng triệu bản ghi để thực hiện các phép phân tích thống kê đa vòng, xếp hạng toàn cục, đối chiếu baseline lịch sử và huấn luyện mô hình học máy ước lượng mức độ đóng góp đặc trưng rủi ro (`FR-02`, `FR-05..07`, `ML-01..02`).

Để dung hòa hai mục tiêu này, hệ thống chọn **Kiến trúc Lambda** (`ADR-001`) làm kiến trúc tổng thể.

---

## 2. Sơ đồ Kiến trúc Tổng thể (Container View)

```mermaid
flowchart LR
    SRC["Nguồn Dữ liệu<br/>(Stream Events / Bulk CSV)"]

    subgraph ING["Subsystem 1: Ingestion & Decoupling"]
        MQ["Distributed Commit Log<br/>(Kafka: Raw & DLQ)"]
    end

    subgraph SPEED["Subsystem 2: Speed Layer"]
        STR["Stream Processing Engine<br/>(Spark Structured Streaming)"]
    end

    subgraph BATCH["Subsystem 3: Storage, Batch & ML"]
        LAKE["Distributed File System<br/>(HDFS: Bronze, Silver & Model Store)"]
        BAT["Batch Analytics Engine<br/>(Spark Core / SQL)"]
        ML["Predictive ML Engine<br/>(Spark MLlib Pipeline)"]
        LAKE --> BAT
        LAKE --> ML
    end

    subgraph SERVE["Subsystem 4: Serving, Query & BI"]
        NOSQL["Wide-Column NoSQL<br/>(Cassandra: RT, Batch, ML Views)"]
        MPP["Distributed MPP SQL<br/>(Trino: Lambda Merge)"]
        BI["BI Visualization<br/>(Apache Superset)"]
        NOSQL --> MPP --> BI
    end

    OBS["Subsystem 5: Observability<br/>(Spark History, Prometheus, Grafana)"]

    SRC -->|"At-least-once"| MQ
    SRC -.->|"Historical Bulk Load"| LAKE
    MQ -->|"Group A (Stream)"| STR
    MQ -->|"Group B (Archive)"| LAKE
    STR -->|"Idempotent Upsert"| NOSQL
    BAT -->|"Idempotent Upsert"| NOSQL
    ML -->|"Metrics & Importances"| NOSQL
```

---

## 3. Phân định Mô hình Xử lý Dữ liệu (ELT, ETL & Zero-ETL Query)

Kiến trúc hệ thống kết hợp **ELT** tại tầng Data Lake và **ETL** tại các luồng xử lý phục vụ theo mô hình *Medallion (Bronze → Silver → Serving)*:

| Luồng dữ liệu | Phân loại | Extract | Transform | Load |
|---|---|---|---|---|
| **Nguồn / Kafka → HDFS Bronze** (`FR-02`, `ADR-002`) | **ELT (EL + Light T)** | Đọc CSV 46 cột hoặc stream JSON từ Kafka. | *Biến đổi tối thiểu:* lọc 25 trường chuẩn, `NaN → null`, kiểm tra hợp lệ (tách lỗi sang DLQ), khử trùng lặp, chuyển Parquet. | Nạp vào **HDFS Bronze** làm *Immutable Master Dataset* cho reprocessing. |
| **HDFS Bronze → Silver → Cassandra `batch_*`** (`FR-05..08`) | **Batch ETL** *(pha T của ELT)* | Đọc Bronze Parquet (*Partition Pruning*) + bảng chiều tham chiếu. | Làm sạch, clamp thời lượng, chạy UDF rủi ro, *Broadcast / Sort-Merge Join*, *Window*, *Pivot/Unpivot*, *Z-score*. | Ghi **HDFS Silver** và upsert vào 6 bảng `batch_*` + `batch_metadata`. |
| **Kafka → Streaming → Cassandra `rt_*`** (`FR-04`, `FR-08`) | **Streaming ETL** | Đọc micro-batch liên tục từ Kafka. | Parse JSON, UDF rủi ro, *watermark + dedup*, tổng hợp cửa sổ 1 phút & cảnh báo trượt 5 phút. | Upsert idempotent vào 5 bảng `rt_*` trên Cassandra. |
| **HDFS Silver → Spark MLlib → Cassandra `ml_*`** (`ML-01..02`) | **ML Feature & Reliability ETL** | Đọc Silver Parquet từ HDFS. | `Imputer` → `StringIndexer` → `OneHotEncoder` → `VectorAssembler` → `RandomForest` / `GBT` + `weightCol` (periodic retrain). | Lưu `PipelineModel` lên HDFS và upsert kết quả vào 2 bảng `ml_*`. |

- **Zero-ETL Query-time Merge (`Cassandra → Trino → Superset`, `FR-09`, `ADR-004`):** Tầng truy vấn cố ý **không** dùng ETL để nhân bản dữ liệu sang một RDBMS khác; Trino thực hiện đọc phân tán trực tiếp từ Cassandra và hợp nhất Batch/Speed Views tại thời điểm truy vấn.

---

## 4. Chiến lược Đáp ứng Yêu cầu Phi chức năng (NFR Architecture Strategy)

| Nhóm NFR | Chiến lược Kiến trúc Cốt lõi | Cơ chế Bảo đảm |
|---|---|---|
| **Phân tán & Mở rộng (`NFR-01`, `NFR-03`)** | Tách biệt hoàn toàn tầng tính toán phi trạng thái (*Spark Workers, Trino*) khỏi tầng lưu trữ có trạng thái (*Kafka, HDFS, Cassandra*). | Scale ngang số worker xử lý song song mà không cần di chuyển hay phân mảnh lại dữ liệu gốc. |
| **Chịu lỗi (`NFR-04`)** | Lưu trữ gốc bất biến trên HDFS + nhân bản dữ liệu đồng bộ `RF >= 2` ở cả 3 tầng lưu trữ/truyền tin + cơ chế retry theo DAG lineage và checkpointing. | Không tồn tại Single Point of Failure gây mất dữ liệu (`RPO = 0`); dịch vụ vẫn tiếp tục khi mất 1 node/broker/worker. |
| **Hiệu năng & Lưu trữ (`NFR-02`, `NFR-06`)** | Lưu dữ liệu dạng cột nén *Parquet + Snappy* phân vùng theo `year_month` (`ADR-007`) kết hợp *Predicate Pushdown* trên `event_date`/`state`; dùng *Broadcast Join* cho bảng chiều nhỏ, *Sort-Merge Join* cho bảng lớn, và *MEMORY_AND_DISK* cache cho dữ liệu dùng chung. | Triệt tiêu *Small Files Problem*; tối thiểu hóa disk I/O và network shuffle. |
| **Độ tin cậy Luồng (`NFR-05`)** | *Event-time Watermarking* kết hợp *HDFS Checkpoint* và *Idempotent Sink Upsert*. | Chặn phình bộ nhớ State Store và bảo đảm ngữ nghĩa *end-to-end exactly-once*. |
| **Giám sát & Quản trị (`NFR-07`)** | Thu thập event logs, metrics JMX/Prometheus tập trung và kiểm thử hợp đồng chéo tự động. | Minh bạch trạng thái thực thi phân tán và thuận tiện hiệu chỉnh từ Baseline v1.0. |

---

## 5. Ma trận Truy vết Yêu cầu → Thiết kế (Requirements-to-Design Traceability)

| Mã Yêu cầu | Phân hệ Đảm nhiệm | Tài liệu Thiết kế Chi tiết |
|---|---|---|
| `SYS-01..05` | Toàn hệ thống | [01-ARCHITECTURE-HLD.md](./01-ARCHITECTURE-HLD.md), [05-ADRS.md](./05-ADRS.md) |
| `FR-01` | Event Producer & Ingestion Broker (kèm DLQ) | [02-COMPONENT-DESIGN.md](./02-COMPONENT-DESIGN.md) (§1), [03-DETAILED-DATA-DESIGN.md](./03-DETAILED-DATA-DESIGN.md) (§1) |
| `FR-02`, `FR-03` | Distributed Storage Lake (HDFS + Cassandra) | [02-COMPONENT-DESIGN.md](./02-COMPONENT-DESIGN.md) (§2, §6), [03-DETAILED-DATA-DESIGN.md](./03-DETAILED-DATA-DESIGN.md) (§2, §3) |
| `FR-04`, `FR-08`, `NFR-05` | Speed Processing Engine | [02-COMPONENT-DESIGN.md](./02-COMPONENT-DESIGN.md) (§3), [03-DETAILED-DATA-DESIGN.md](./03-DETAILED-DATA-DESIGN.md) (§3) |
| `FR-05..08`, `NFR-02` | Batch Analytics Engine | [02-COMPONENT-DESIGN.md](./02-COMPONENT-DESIGN.md) (§4), [03-DETAILED-DATA-DESIGN.md](./03-DETAILED-DATA-DESIGN.md) (§4) |
| `ML-01`, `ML-02`, `NFR-06` | Predictive ML Engine | [02-COMPONENT-DESIGN.md](./02-COMPONENT-DESIGN.md) (§5), [03-DETAILED-DATA-DESIGN.md](./03-DETAILED-DATA-DESIGN.md) (§4) |
| `FR-09`, `FR-10` | Serving Store, MPP Query & BI | [02-COMPONENT-DESIGN.md](./02-COMPONENT-DESIGN.md) (§6), [03-DETAILED-DATA-DESIGN.md](./03-DETAILED-DATA-DESIGN.md) (§3, §4) |
| `NFR-01`, `NFR-03`, `NFR-04`, `NFR-07`, `NFR-08` | Deployment, Ops & Observability | [04-DEPLOYMENT-AND-OPS.md](./04-DEPLOYMENT-AND-OPS.md), [06-BASELINE-AND-TUNING.md](./06-BASELINE-AND-TUNING.md) |
