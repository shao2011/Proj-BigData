# US Traffic Accidents — Distributed Lambda Architecture (IT4931)

Hệ thống xử lý, dự đoán rủi ro và phân tích dữ liệu lớn **end-to-end** theo mô hình **Lambda Architecture** (Kafka → HDFS Bronze/Silver Lake + Spark Structured Streaming + Spark Batch + Spark MLlib → Cassandra Serving Layer → Trino → Apache Superset + Prometheus/Grafana).

> **Bối cảnh & Yêu cầu theo dõi:**
> - [Bối cảnh dự án (PROJECT_CONTEXT.md)](./docs/requirements/PROJECT_CONTEXT.md) — Dự án được nâng cấp trong `project/` từ prototype gốc `bigdata/` (giữ nguyên `bigdata/`).
> - [Bảng yêu cầu FR / ML / NFR (REQUIREMENTS.md)](./docs/requirements/REQUIREMENTS.md) — Theo dõi chi tiết các yêu cầu của thầy giáo và yêu cầu riêng của nhóm.

---

## 1. Lộ trình triển khai hai giai đoạn

1. **Giai đoạn 1 (Ưu tiên hoàn thiện & kiểm thử trước) — Docker / Docker Compose:**
   - Triển khai đầy đủ cụm phân tán nhiều container: HDFS (`1 NameNode + 2 DataNodes`), Kafka (`3 Brokers, RF=2`), Cassandra (`1–3 Nodes HA`), Spark Standalone (`Master + N Workers` scale ngang `1 → 2 → 4`), Trino, Superset, Prometheus & Grafana.
   - Tập trung hoàn thiện trên **bộ dữ liệu Kaggle US Traffic Accidents** (tập mẫu dev hoặc file đầy đủ) + 2 bảng chiều tĩnh.
   - Tích hợp **Spark MLlib** (`RandomForestClassifier`) dự đoán nguy cơ tai nạn nghiêm trọng (`Severity >= 3`).
2. **Giai đoạn 2 (Mở rộng sau khi nghiệm thu Giai đoạn 1) — Kubernetes (`kind` / Minikube) & Dữ liệu mở rộng:**
   - Triển khai lại lên cụm Kubernetes multi-node bằng bộ manifests có sẵn trong [k8s/](./k8s/).
   - Đánh giá mở rộng phân tích chiều dài nhiều năm hoặc crawl bổ sung dữ liệu ngoài nếu khả thi.

---

## 2. Kiến trúc tổng quan

```mermaid
flowchart LR
    subgraph Source["Data Source & Ingestion"]
        CSV["Kaggle US Accidents CSV<br/>(sample / full / amplified)"]
        PROD["producer.py<br/>(25-col JSON, late/dup/corrupt sim)"]
        CSV --> PROD
    end

    subgraph Broker["Kafka Cluster (3 Brokers, RF=2)"]
        RAW["traffic-accidents-raw<br/>(6 partitions)"]
        DLQ["traffic-accidents-dlq<br/>(3 partitions)"]
    end

    subgraph Speed["Speed Layer (Spark Structured Streaming)"]
        STR["speed_layer.py<br/>Watermark + Dedup + 5 Queries"]
    end

    subgraph Batch["Batch & ML Layer (HDFS + Spark)"]
        ARCH["kafka_to_hdfs.py / csv_bulk_to_hdfs.py"]
        HDFS["HDFS (RF=2)<br/>Bronze & Silver Parquet + ML Model"]
        BAT["batch_layer.py<br/>Window, Pivot/Unpivot, Broadcast & SMJ, Z-score"]
        ML["train_severity_model.py<br/>(Spark MLlib GBT / RF)"]
        ARCH --> HDFS --> BAT
        HDFS --> ML
    end

    subgraph Serving["Serving & BI Layer"]
        CASS["Cassandra<br/>5 rt_* + 6 batch_* + 2 ml_* + batch_metadata"]
        TRINO["Trino :8085<br/>Lambda Merge & ML SQL Views"]
        SUP["Apache Superset :18090<br/>13-Chart Dashboard"]
        CASS --> TRINO --> SUP
    end

    PROD --> RAW
    RAW --> STR
    RAW --> ARCH
    ARCH -->|"Malformed JSON"| DLQ
    STR -->|"Idempotent Upsert"| CASS
    BAT -->|"Idempotent Upsert"| CASS
    ML -->|"Metrics & Importances"| CASS
```

---

## 3. Cấu trúc thư mục

- `data/sample/`: Tập mẫu `2022-09-06.csv`, `sample10.csv` (46 cột chuẩn Kaggle).
- `data/reference/`: Bảng chiều `us_states_dim.csv` (50 bang + DC) và `weather_severity_dim.csv`.
- `producer/`: Kafka Producer (`producer.py`) và bộ khuếch đại dữ liệu (`data_amplifier.py`).
- `spark_jobs/`:
  - `common/`: Logic nghiệp vụ thuần Python (`logic.py`), PySpark schemas (`schemas.py`), SparkSession + UDFs + Cassandra upsert (`transformations.py`).
  - `ingestion/`: `kafka_to_hdfs.py` (Bronze Parquet archiver + DLQ), `csv_bulk_to_hdfs.py` (nạp file Kaggle dung lượng lớn vào HDFS).
  - `streaming/`: `speed_layer.py` (5 truy vấn Structured Streaming + watermarking + checkpoint).
  - `batch/`: `batch_layer.py` (đủ 6 nhóm kỹ năng Spark trung cấp + xuất execution plans).
  - `ml/`: `train_severity_model.py` (huấn luyện GBT / RandomForest trên Spark MLlib, xuất metrics `auc_pr`/`pos_f1` & Top-15 Feature Importances).
- `cassandra/`: Schema chuẩn `schema.cql` (14 bảng) và `reset_schema.cql`.
- `trino/`: Cấu hình Trino (`etc/`) và truy vấn hợp nhất Lambda (`lambda_views.sql`).
- `superset/`: `superset_init.sh`, `dashboard_spec.json` (13 datasets & 13 biểu đồ), và `build_dashboard_zip.py`.
- `docker-compose/`: Hạ tầng Phase 1 (`docker-compose.yml`, `hadoop.env`, `prometheus.yml`).
- `k8s/`: Hạ tầng Phase 2 (`kind-config.yaml`, `00`–`07`, `jobs/`).
- `scripts/`: Script vận hành Phase 1 Compose (`start_compose.sh`, `stop_compose.sh`, `compose_run_bulk_load.sh`, `compose_run_streaming.sh`, `compose_run_batch.sh`, `compose_run_ml.sh`) và Phase 2 K8s (`setup_k8s_tools.sh`, `deploy_k8s.sh`, `run_streaming_k8s.sh`, `run_batch_k8s.sh`, `teardown_k8s.sh`).
- `tests/`: Unit/config tests (`tests/unit/`), Scalability benchmarks (`tests/scalability/`), Fault-tolerance tests (`tests/fault_tolerance/`).
- `docs/`: Quy chuẩn tài liệu ([DOC_STANDARDS.md](./docs/DOC_STANDARDS.md)), Yêu cầu ([docs/requirements/](./docs/requirements/)), Thiết kế Hệ thống chuẩn SE ([docs/design/](./docs/design/)), Ánh xạ kỹ thuật Spark ([SPARK_TECHNIQUES.md](./docs/SPARK_TECHNIQUES.md)), Đề cương báo cáo, 11 nhóm Lessons Learned và bảng benchmark.

---

## 4. Hướng dẫn chạy nhanh — Giai đoạn 1 (Docker Compose)

1. **Khởi động cụm Docker Compose** (mặc định 2 Spark workers; thêm `--ha` để bật 3 Cassandra nodes, `--monitoring` để bật Prometheus/Grafana):
   ```bash
   ./scripts/start_compose.sh --workers 2 --ha --monitoring
   ```
2. **Nạp dữ liệu lịch sử (tập mẫu hoặc file Kaggle đầy đủ) vào HDFS Bronze Parquet:**
   ```bash
   ./scripts/compose_run_bulk_load.sh
   # Hoặc với file Kaggle đầy đủ đặt trong project/data/full/US_Accidents_March23.csv:
   # ./scripts/compose_run_bulk_load.sh /workspace/project/data/full/US_Accidents_March23.csv overwrite
   ```
3. **Bật luồng Streaming (Bronze Archiver + Speed Layer) & chạy Producer đẩy dữ liệu:**
   ```bash
   ./scripts/compose_run_streaming.sh
   pip install -r producer/requirements.txt
   python3 producer/producer.py --bootstrap-servers localhost:29092 --rate 20 --loop
   ```
4. **Chạy Batch Layer & Pipeline Spark MLlib:**
   ```bash
   ./scripts/compose_run_batch.sh
   ./scripts/compose_run_ml.sh
   ```
5. **Truy cập giao diện quản trị & Dashboard:**
   - **Apache Superset:** `http://localhost:18090` (`admin` / `admin`, có thể đổi qua `SUPERSET_PORT`)
   - **Trino UI:** `http://localhost:8085`
   - **Spark Master UI:** `http://localhost:8080` | **Spark History Server:** `http://localhost:18081`
   - **HDFS NameNode UI:** `http://localhost:9870`
   - **Grafana (khi bật `--monitoring`):** `http://localhost:3000` (`admin` / `admin`)

---

## 5. Kiểm thử & Mở rộng sang Giai đoạn 2 (Kubernetes)

- **Unit & Cross-config tests (chạy trực tiếp trên máy host):**
  ```bash
  python3 -m unittest discover -s tests/unit -v
  ```
- **Scalability test (Phase 1 Docker Compose, scale `spark-worker` 1 → 2 → 4):**
  ```bash
  ./tests/scalability/run_scalability_compose.sh
  ```
- **Fault-tolerance failover test (Phase 1 Docker Compose):**
  ```bash
  ./tests/fault_tolerance/test_compose_failover.sh
  ```
- **Phase 2 (Kubernetes `kind` / Minikube):**
  ```bash
  ./scripts/setup_k8s_tools.sh
  ./scripts/deploy_k8s.sh
  ./scripts/run_streaming_k8s.sh
  ./scripts/run_batch_k8s.sh
  ```
