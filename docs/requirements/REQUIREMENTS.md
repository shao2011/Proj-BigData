# Đặc tả & Theo dõi Yêu cầu Hệ thống (Requirements Specification & Traceability)

**Phiên bản:** `v1.7` | **Cập nhật:** `2026-12-26`  
**Tài liệu liên quan:**
- Bối cảnh & quyết định chiến lược: [PROJECT_CONTEXT.md](./PROJECT_CONTEXT.md)
- Tài liệu gốc của thầy: `class-references/teacher-requirements/Projects.pdf`, `class-references/teacher-requirements/yêu cầu về project - web thầy.pdf`

**Quy ước trạng thái theo dõi:**
- `Implemented`: Đã hoàn thiện mã nguồn/cấu hình và vượt qua kiểm thử tĩnh/unit test.
- `Pending Cluster Run`: Đã có mã nguồn/script hoàn chỉnh, chờ chạy thực nghiệm trên Docker Compose / K8s với bộ dữ liệu đầy đủ để ghi nhận số liệu thực tế.
- `Planned (Phase 2)`: Lộ trình mở rộng sau khi hoàn tất nghiệm thu Giai đoạn 1.

**Quy ước nhãn phân loại FR (`Phần 2`):**
- `[Business-FR]`: Yêu cầu chức năng xuất phát từ bối cảnh sử dụng & giá trị nghiệp vụ thực tế (*WHAT*).
- `[Technical-Requirement]`: Yêu cầu kỹ thuật / ràng buộc cài đặt của hệ thống phân tán & đề bài môn IT4931 (*HOW*).
- `[Business-FR + Technical-Requirement]`: Yêu cầu lai gồm cả hai vế — tách rõ *Vế Business (WHAT)* và *Vế Technical (HOW)*.

---

## Tóm tắt Bảng Theo dõi Nhanh (Traceability Matrix)

| Nhóm | ID | Tên tóm tắt | Nguồn gốc | Giai đoạn | Trạng thái |
|---|---|---|---|---|---|
| Hệ thống | `SYS-01..05` | Pipeline end-to-end, Lambda, Stack chuẩn, Boundary, 2-phase Docker → K8s | Thầy + Nhóm | Phase 1 → 2 | `Implemented` (Phase 1) |
| Chức năng | `FR-01..10` | Thu thập/DLQ, HDFS (Bronze/Silver/Model) + Cassandra (`rt_`/`batch_`/`ml_*`), Historical Bootstrapping/Backfill, Speed Layer, 6 nhóm Spark Batch, Anomaly Detection (backend), Trino Lambda Merge, Superset 13 charts (5 RT + 6 Batch + 2 ML); đã loại bỏ `FR-11` | Thầy + Nhóm | Phase 1 | `Implemented` |
| Thuần ML | `ML-01..02` | Định nghĩa bài toán/đặc trưng/RF & GBT + `weightCol`, Đánh giá (`AUC-ROC`, `AUC-PR`, `Accuracy`, `F1`, `F1_pos`, Feature Importances) | Nhóm | Phase 1 | `Verified` (Full 7,73M) |
| Phi chức năng | `NFR-01..08` | Docker phân tán (kể cả ML), Tối ưu Spark, Scalability `1→2→4`, Fault-Tolerance RF=2, Latency, Parquet & Schema Resilience, Monitoring, K8s Phase 2 | Thầy + Nhóm | Phase 1 → 2 | `Verified` (`NFR-02..06` Compose) / `Planned` (`NFR-08` K8s) |
| Mở rộng | `BACKLOG-01..03` | Full Kaggle multi-year, Kubernetes/Minikube, Đánh giá crawl dữ liệu ngoài | Nhóm | Phase 2 | `Planned (Phase 2)` |

---

## Phần 1: Sản phẩm / Hệ thống cần xây dựng (`SYS-*`)

### 1.1. Theo yêu cầu bắt buộc của thầy
- **`SYS-01` — Pipeline Dữ liệu lớn Hoàn chỉnh (End-to-End):**
  - **Mô tả chi tiết:** Xây dựng và cài đặt một hệ thống lưu trữ và xử lý dữ liệu lớn khép kín với đầy đủ các mắt xích theo đúng tài liệu *Projects.pdf*:
    `Thu thập dữ liệu (Collection) → Hàng đợi tin nhắn (Message Queue) → Lưu trữ phân tán (Distributed Storage) → Xử lý & Phân tích (Processing & Analysis) → Cơ sở dữ liệu phục vụ (NoSQL Serving) → Truy vấn & Trực quan hóa (Query & Dashboard)`.
  - **Nguồn gốc:** Thầy (bắt buộc) | **Giai đoạn:** Phase 1 | **Trạng thái:** `Implemented`
  - **Nghiệm thu:** [README.md](../../README.md), [01-ARCHITECTURE-HLD.md](../design/01-ARCHITECTURE-HLD.md)

- **`SYS-02` — Mô hình Kiến trúc Lambda (hoặc Kappa):**
  - **Mô tả chi tiết:** Hệ thống phải triển khai rõ ràng **Kiến trúc Lambda** gồm 3 tầng phối hợp:
    1. *Batch Layer:* Lưu trữ dữ liệu gốc bất biến (master dataset) và tính toán trước các góc nhìn lịch sử chính xác cao (*batch views*).
    2. *Speed Layer:* Bù đắp độ trễ của Batch Layer bằng xử lý luồng gần thời gian thực (*real-time views*).
    3. *Serving Layer:* Hợp nhất và phục vụ truy vấn độ trễ thấp trên cả dữ liệu batch lẫn real-time.
  - **Nguồn gốc:** Thầy (bắt buộc) | **Giai đoạn:** Phase 1 | **Trạng thái:** `Implemented`
  - **Nghiệm thu:** [speed_layer.py](../../spark_jobs/streaming/speed_layer.py), [batch_layer.py](../../spark_jobs/batch/batch_layer.py), [lambda_views.sql](../../trino/lambda_views.sql)

- **`SYS-03` — Stack Công nghệ Chuẩn & Phạm vi Trọng tâm:**
  - **Mô tả chi tiết:** Sử dụng bộ công nghệ trọng tâm của môn học: **Apache Spark** (xử lý lô, luồng & MLlib phân tán; nếu dùng framework khác phải giải thích và so sánh ưu/nhược điểm), **HDFS** (lưu trữ phân tán), **Apache Kafka** (hàng đợi tin nhắn phân tán), **NoSQL Cassandra** (serving store), **Trino** (SQL query engine — khớp bài giảng Presto/Trino) và **Apache Superset** (trực quan hóa).
  - **Lưu ý phạm vi từ slide thầy (`Projects.pdf` trang 3):** *"This course is not about Machine learning modeling"* — trọng tâm chấm điểm là **kỹ thuật lưu trữ, xử lý phân tán và khai phá tri thức phục vụ bài toán thực tế**; phần MLlib đóng vai trò workload phân tán bổ trợ chạy trên cùng nền tảng dữ liệu.
  - **Bàn giao bắt buộc:** Mã nguồn kèm tài liệu + cấu hình triển khai + bộ kịch bản kiểm thử scalability/fault-tolerance + **Báo cáo 4 phần** (Định nghĩa bài toán, Kiến trúc & Thiết kế, Chi tiết triển khai & Giám sát, và **11 nhóm Lessons Learned** theo đúng mẫu).
  - **Nguồn gốc:** Thầy (bắt buộc) | **Giai đoạn:** Phase 1 | **Trạng thái:** `Implemented`
  - **Nghiệm thu:** [docker-compose.yml](../../docker-compose/docker-compose.yml), [REPORT_OUTLINE.md](../REPORT_OUTLINE.md), [LESSONS_LEARNED.md](../LESSONS_LEARNED.md)

### 1.2. Cụ thể hóa cho bài toán của nhóm
- **`SYS-04` — Bài toán, Phạm vi Dữ liệu & Ranh giới Thư mục:**
  - **Mô tả chi tiết:** Xây dựng **Hệ thống Lưu trữ, Giám sát Thời gian thực, Phân tích và Dự đoán Rủi ro Tai nạn Giao thông Hoa Kỳ (US Traffic Accidents)**.
  - **Nguồn dữ liệu Giai đoạn 1:** Bộ dữ liệu **Kaggle US Traffic Accidents** (`sobhanmoosavi/us-accidents`, 46 thuộc tính về vị trí, thời gian, mức độ nghiêm trọng `Severity 1..4`, thời tiết, hạ tầng đường bộ) — dùng `data/sample/2022-09-06.csv` khi dev nhanh và nạp file đầy đủ (`US_Accidents_March23.csv`, ~7.7 triệu dòng) khi kiểm thử quy mô lớn — kết hợp 2 bảng chiều tĩnh có độ phủ 100% ([us_states_dim.csv](../../data/reference/us_states_dim.csv), [weather_severity_dim.csv](../../data/reference/weather_severity_dim.csv)).
  - **Phạm vi triển khai:** Toàn bộ mã nguồn, cấu hình hạ tầng, kiểm thử và tài liệu được quản lý nhất quán trong `project/`.
  - **Nguồn gốc:** Nhóm đề xuất | **Giai đoạn:** Phase 1 | **Trạng thái:** `Implemented`

- **`SYS-05` — Lộ trình Triển khai Hai Giai đoạn (Docker Compose trước → Kubernetes sau):**
  - **Mô tả chi tiết:** Vì thầy cho phép triển khai trên **Docker** (không bắt buộc phải làm ngay trên K8s/Cloud), nhóm chốt triển khai và kiểm chứng hoàn chỉnh **Giai đoạn 1 trên Docker / Docker Compose** đa container phân tán (HDFS NameNode + 2 DataNodes, 3 Kafka Brokers, Cassandra 1–3 nodes HA, Spark Master + `N` scalable Workers, Trino, Superset, Prometheus/Grafana), sau đó mới chuyển sang **Giai đoạn 2 trên Kubernetes (`kind` / Minikube)**.
  - **Nguồn gốc:** Nhóm + Thầy cho phép | **Giai đoạn:** Phase 1 (Compose) → Phase 2 (K8s) | **Trạng thái:** `Implemented` (Compose) / `Planned (Phase 2)` (K8s run)
  - **Nghiệm thu:** [start_compose.sh](../../scripts/start_compose.sh), [k8s/](../../k8s/)

---

## Phần 2: Các Yêu cầu Chức năng — Functional Requirements (`FR-*`)

### 2.1. Các FR bắt buộc từ đề bài của thầy (và các năng lực nền tảng cốt lõi)

- **`FR-01` `[Business-FR + Technical-Requirement]` — Thu thập, Xử lý Dữ liệu Thực tế & Cô lập Dữ liệu Lỗi (DLQ):**
  - *Vế Business (WHAT):* Hệ thống phải tiếp nhận an toàn dữ liệu tai nạn giao thông thực tế vốn thường gặp các thách thức: *thiếu dữ liệu (missing data / NaN)*, *sai lệch định dạng / cấu trúc bất thường*, *dữ liệu trùng lặp (duplicates)*, và *dữ liệu đến trễ (late-arriving events)*; đồng thời **cô lập các bản ghi lỗi** để không làm gián đoạn hoặc sập toàn bộ luồng vận hành.
  - *Vế Technical (HOW):*
    - `producer.py` chuyển 46 cột CSV thành JSON 25 cột chuẩn, chuyển `NaN → null` hợp chuẩn RFC 8259, gắn `event_ts` & `ingested_at`, hỗ trợ tham số `--late-ratio`, `--dup-ratio`, `--corrupt-ratio` để mô phỏng và kiểm chứng toàn tuyến.
    - *Dead-Letter Queue (DLQ — gộp từ `FR-08`):* Mọi thông điệp Kafka bị lỗi cú pháp JSON hoặc vi phạm ràng buộc (thiếu `id`, mã `state` không hợp lệ, `severity` ngoài `1..4`) được `kafka_to_hdfs.py` tự động đẩy sang topic `traffic-accidents-dlq` kèm lý do lỗi (`dlq_reason`).
  - **Nguồn gốc:** Thầy (bắt buộc) + Nhóm (DLQ) | **Giai đoạn:** Phase 1 | **Trạng thái:** `Implemented`
  - **Nghiệm thu:** [producer.py](../../producer/producer.py), [kafka_to_hdfs.py](../../spark_jobs/ingestion/kafka_to_hdfs.py), [logic.py](../../spark_jobs/common/logic.py)

- **`FR-02` `[Business-FR + Technical-Requirement]` — Lưu trữ Phân tán Hai Tầng (HDFS Data Lake + Model Store + NoSQL Serving):**
  - *Vế Business (WHAT):* Lưu trữ bất biến toàn bộ dữ liệu gốc lịch sử phục vụ tái xử lý (*reprocessing*), lưu trữ mô hình ML đã huấn luyện để tái sử dụng, và duy trì kho dữ liệu tổng hợp độ trễ thấp phục vụ truy vấn & Dashboard.
  - *Vế Technical (HOW):*
    - Toàn bộ dữ liệu gốc bất biến (*Bronze*) và dữ liệu đã làm sạch (*Silver*) được lưu trên **HDFS** dưới dạng **Parquet nén Snappy**, phân vùng theo `year_month` (`yyyy-MM`, 87 tháng theo `ADR-007`) kết hợp giữ `event_date` và `state` làm cột Parquet để phục vụ *partition pruning* và chống bùng nổ thư mục nhỏ trên tập 7,73 triệu dòng.
    - Tầng Bronze được tách thành hai đường dẫn vật lý `/data/accidents/bronze/bulk` (nạp lịch sử/backfill) và `/data/accidents/bronze/stream` (`FileStreamSink` micro-batch) nhằm cô lập hoàn toàn `_spark_metadata` (`ADR-009`).
    - Lưu trữ artifact mô hình MLlib đã huấn luyện (`PipelineModel`) trên HDFS tại `${HDFS_URI}/models/severity_rf_model`.
    - Triệt tiêu bài toán **Small Files Problem** bằng cơ chế gom micro-batch Snappy Parquet thay vì ghi từng dòng CSV thành thư mục riêng.
    - Các góc nhìn tổng hợp (**5 bảng `rt_*`**, **6 bảng `batch_*`**, **2 bảng phục vụ đánh giá & giải thích ML: `ml_model_metrics`, `ml_feature_importance`**, và **`batch_metadata`**) được lưu trên **Cassandra** tối ưu theo mẫu truy vấn đọc.
  - **Nguồn gốc:** Thầy (bắt buộc) + Nhóm (khắc phục lỗi cũ & lưu trữ ML artifacts) | **Giai đoạn:** Phase 1 | **Trạng thái:** `Implemented`
  - **Nghiệm thu:** [kafka_to_hdfs.py](../../spark_jobs/ingestion/kafka_to_hdfs.py), [train_severity_model.py](../../spark_jobs/ml/train_severity_model.py), [schema.cql](../../cassandra/schema.cql)

- **`FR-03` `[Business-FR]` — Nạp Lô Dữ liệu Lịch sử (Historical Bootstrapping & Backfill):**
  - **Mô tả chi tiết:** Hỗ trợ nạp trực tiếp tệp dữ liệu lịch sử CSV 46 cột chuẩn Kaggle (`US_Accidents_March23.csv` hàng triệu dòng) thẳng vào tầng **HDFS Bronze Parquet** theo cùng lược đồ chuẩn với luồng Kafka (bỏ qua Kafka để không làm ngập hoặc nhiễu Speed Layer). Yêu cầu này phục vụ 2 kịch bản vận hành thực tế của Kiến trúc Lambda:
    1. *Nạp khởi tạo ban đầu (Historical Bootstrapping):* Nạp một lần kho dữ liệu lịch sử quy mô lớn (2016–2023, ~7,73M dòng) vào Data Lake làm nền cho Batch baseline và huấn luyện MLlib ngay khi dựng hệ thống.
    2. *Nạp bù / Vá dữ liệu quá khứ (Backfill):* Mô phỏng viễn cảnh bổ sung khối lượng lớn dữ liệu quá khứ khi luồng thu thập trước đó bị gián đoạn/thiếu dữ liệu hoặc nguồn gửi bổ sung lô dữ liệu trễ (tách biệt với *Reprocessing* từ Bronze bất biến khi chỉ sửa logic Batch).
    *(Lưu ý: công cụ sinh dữ liệu giả phục vụ kiểm thử tải `data_amplifier.py` không thuộc chức năng nghiệp vụ mà là công cụ kiểm thử của `NFR-03`.)*
  - **Nguồn gốc:** Nhóm đề xuất | **Giai đoạn:** Phase 1 | **Trạng thái:** `Implemented`
  - **Nghiệm thu:** [csv_bulk_to_hdfs.py](../../spark_jobs/ingestion/csv_bulk_to_hdfs.py)

- **`FR-04` `[Technical-Requirement]` — Xử lý Luồng với Spark Structured Streaming (Speed Layer):**
  - **Mục tiêu nghiệp vụ (WHAT):** Tính toán liên tục các chỉ số tai nạn và điểm nóng gần thời gian thực theo cửa sổ phút.
  - **Yêu cầu kỹ thuật môn học (HOW):** Đọc stream từ Kafka, áp dụng đúng chế độ `outputMode("update")`, dùng **event-time watermarking** (`10 minutes`) để xử lý dữ liệu đến trễ, khử trùng lặp có giới hạn state (`dropDuplicates(["id", "event_ts"])`), bật **HDFS checkpointing**, và ghi **idempotent upsert** vào Cassandra qua `spark-cassandra-connector` (không sử dụng `DROP TABLE` trong micro-batch).
  - **Nguồn gốc:** Thầy (bắt buộc — nhóm kỹ năng Spark #5) | **Giai đoạn:** Phase 1 | **Trạng thái:** `Implemented`
  - **Nghiệm thu:** [speed_layer.py](../../spark_jobs/streaming/speed_layer.py)

- **`FR-05` `[Technical-Requirement]` — Tổng hợp Phức tạp trên Spark Batch (Kỹ năng Spark #1):**
  - **Mục tiêu nghiệp vụ (WHAT):** Tổng hợp tri thức lịch sử đa chiều (Top-10 thành phố điểm nóng, xu hướng theo giờ, phân bố mức độ nghiêm trọng theo bang, tác động hạ tầng đường bộ).
  - **Yêu cầu kỹ thuật môn học (HOW):** Thể hiện các phép tổng hợp nâng cao trên Spark SQL/DataFrame:
    1. *Window functions:* `dense_rank()` xếp hạng Top-10 thành phố điểm nóng theo từng bang; `row_number()` tìm thời tiết chủ đạo; `rowsBetween(-2, 0)` tính trung bình trượt 3 giờ (`moving_avg_3h`); `lag()` tính biến thiên số vụ theo từng giờ (`hour_delta`).
    2. *Pivot:* `pivot("severity", [1, 2, 3, 4])` chuyển mức độ nghiêm trọng từ dòng thành cột theo từng bang.
    3. *Unpivot:* `stack(3, 'junction', junction, 'traffic_signal', traffic_signal, 'crossing', crossing)` phân tích ảnh hưởng của từng yếu tố hạ tầng giao thông.
    4. *Hàm tổng hợp tùy biến:* `percentile_approx(duration_min, array(0.5, 0.9, 0.99))` đo phân bố thời gian ùn tắc.
  - **Nguồn gốc:** Thầy (bắt buộc — nhóm kỹ năng Spark #1) | **Giai đoạn:** Phase 1 | **Trạng thái:** `Implemented`
  - **Nghiệm thu:** [batch_layer.py](../../spark_jobs/batch/batch_layer.py) (`build_city_hotspots`, `build_hourly_trends`, `build_severity_pivot`, `build_road_feature_impact`)

- **`FR-06` `[Technical-Requirement]` — Biến đổi Nâng cao & UDF Tùy biến (Kỹ năng Spark #2):**
  - **Mục tiêu nghiệp vụ (WHAT):** Chuẩn hóa dữ liệu tai nạn thô và suy diễn các chỉ số nghiệp vụ dẫn xuất (nhóm thời tiết, điểm nguy hiểm thời tiết 1–4, khung giờ, chỉ số rủi ro tổng hợp 0–100).
  - **Yêu cầu kỹ thuật môn học (HOW):** Xây dựng pipeline làm sạch đa tầng (parse đa định dạng timestamp, chuẩn hóa chuỗi bang/thành phố, tính và clamp `duration_min` trong `[0, 1440]`, suy diễn `event_date`, `event_hour`, `day_of_week`, `is_weekend`) kết hợp **4 PySpark UDF tùy biến**: `weather_group_udf`, `weather_hazard_udf` (trả về StructType nhãn + điểm nguy hiểm 1–4 dựa trên thời tiết + tầm nhìn + lượng mưa), `time_slot_udf` (6 khung giờ giao thông), và `risk_index_udf` (chỉ số rủi ro tổng hợp 0–100).
  - **Nguồn gốc:** Thầy (bắt buộc — nhóm kỹ năng Spark #2) | **Giai đoạn:** Phase 1 | **Trạng thái:** `Implemented`
  - **Nghiệm thu:** [logic.py](../../spark_jobs/common/logic.py), [transformations.py](../../spark_jobs/common/transformations.py)

- **`FR-07` `[Technical-Requirement]` — Chiến lược Join Tối ưu (Kỹ năng Spark #3):**
  - **Mục tiêu nghiệp vụ (WHAT):** Chuẩn hóa tỷ lệ tai nạn theo dân số/tài xế từng bang và so sánh quan sát thực tế với mức nền lịch sử.
  - **Yêu cầu kỹ thuật môn học (HOW):** Cài đặt tường minh cả hai chiến lược Join theo đúng yêu cầu môn học:
    1. *Broadcast Join:* Dùng `F.broadcast()` nối bảng sự kiện lớn Silver với 2 bảng chiều nhỏ (`us_states_dim` 51 dòng và `weather_severity_dim` ~46 dòng) để tính tỷ lệ tai nạn trên 100.000 dân và 10.000 tài xế mà không shuffle bảng lớn.
    2. *Sort-Merge Join:* Dùng `hint("merge")` nối bảng thống kê theo `(event_date, state, city, event_hour)` với bảng baseline lịch sử kích thước lớn theo `(state, city, event_hour)` để phát hiện bất thường.
  - **Nguồn gốc:** Thầy (bắt buộc — nhóm kỹ năng Spark #3) | **Giai đoạn:** Phase 1 | **Trạng thái:** `Implemented`
  - **Nghiệm thu:** `build_state_risk_summary`, `build_anomaly_events` trong [batch_layer.py](../../spark_jobs/batch/batch_layer.py)

### 2.2. Các FR nhóm tự định nghĩa cho vận hành hệ thống US Traffic Accidents

- **`FR-08` `[Business-FR]` — Phát hiện Bất thường & Sinh Cờ Cảnh báo (Real-time & Batch Anomaly Detection):**
  - **Mô tả chi tiết:** Đóng vai trò **phần xử lý hậu trường (*backend*)** phục vụ yêu cầu nghiệp vụ **"Giám sát Cảnh báo sớm thời gian thực"** (ghép cặp với phần hiển thị *front-end* trên Dashboard tại `FR-10`), đồng thời phát hiện bất thường thống kê trên dữ liệu lịch sử:
    - *Cảnh báo luồng thời gian thực (Speed Layer — `rt_anomaly_alerts`):* Trên cửa sổ trượt **5 phút, bước trượt 2,5 phút (`150s`)**, chỉ phát sinh **1 loại cờ cảnh báo duy nhất** khi một bang thỏa mãn **đồng thời** `accident_count >= 3` **VÀ** `avg_severity >= 3.0` (bỏ phân cấp `alert_level` và nhãn `alert_reason` để tránh nhiễu báo động giả từ 1 vụ đơn lẻ). *(Phần cô lập dữ liệu lỗi DLQ đã chuyển về `FR-01`; phần duy trì 4 bảng `rt_*` khác thuộc `FR-04`.)*
    - *Phát hiện bất thường thống kê lịch sử (Batch Layer — `batch_anomaly_events`):* Tính `Z-score` so với baseline trung bình & độ lệch chuẩn theo `(state, city, event_hour)`; **bỏ điều kiện `OR avg_severity >= 3.0` gây nhiễu**, chỉ giữ các đợt bùng phát thống kê thực sự (**`z_score >= 2.0` và `observed_count >= 3`**), vẫn lưu kèm `baseline_mean` và `avg_severity` làm ngữ cảnh.
  - **Nguồn gốc:** Nhóm đề xuất (cụ thể hóa phân tích bất thường từ slide 5 của thầy) | **Giai đoạn:** Phase 1 | **Trạng thái:** `Verified` (`rt_anomaly_alerts` 2 cảnh báo `150s` smoke-test; `batch_anomaly_events` `180.017` dòng trên 7,73M)
  - **Nghiệm thu:** [speed_layer.py](../../spark_jobs/streaming/speed_layer.py), [batch_layer.py](../../spark_jobs/batch/batch_layer.py)

- **`FR-09` `[Business-FR + Technical-Requirement]` — Hợp nhất Góc nhìn Lambda & Đối chiếu Ngữ cảnh trên Trino (Unified Serving):**
  - *Vế Business (WHAT):* Cung cấp cho người dùng góc nhìn tra cứu liền mạch giữa dữ liệu lịch sử và dữ liệu mới phát sinh (không đứt gãy hay đếm trùng), đồng thời cho phép đối chiếu các cảnh báo tức thời đặt cạnh ngữ cảnh rủi ro lịch sử của từng bang để hỗ trợ đánh giá mức độ nghiêm trọng.
  - *Vế Technical (HOW — hệ quả kỹ thuật của Kiến trúc Lambda):* Batch Layer ghi mốc thời gian xử lý mới nhất (`last_batch_cutoff`, `max_event_date`) vào `batch_metadata`. Trino thực hiện *query-time merge* hợp nhất kết quả lịch sử từ `batch_*` (`<= last_batch_cutoff`) và dữ liệu mới từ `rt_*` (`> last_batch_cutoff`) qua `UNION ALL`, cùng câu truy vấn `LEFT JOIN` giữa cảnh báo thời gian thực (`rt_anomaly_alerts`) và ngữ cảnh rủi ro lịch sử từng bang (`batch_state_risk_summary`) trực tiếp trên Cassandra không qua ETL sang RDBMS trung gian.
  - **Nguồn gốc:** Nhóm đề xuất | **Giai đoạn:** Phase 1 | **Trạng thái:** `Implemented`
  - **Nghiệm thu:** [lambda_views.sql](../../trino/lambda_views.sql)

- **`FR-10` `[Business-FR]` — Dashboard Trực quan hóa & Giám sát (Apache Superset — 13 Biểu đồ):**
  - **Mô tả chi tiết:** Đầu ra cuối cùng (*front-end*) của toàn bộ pipeline phục vụ người dùng cuối, gồm cả phần **hiển thị và giám sát các cờ cảnh báo sớm thời gian thực** được sinh từ `FR-08`. Cung cấp script tự động cài đặt dialect Trino, đăng ký kết nối `Trino-Cassandra` và import bundle Dashboard **"US Traffic Accidents - Lambda Analytics"** gồm **13 biểu đồ** (đã tinh gọn từ 14 biểu đồ — loại bỏ biểu đồ #14 `ml_state_risk_predictions`):

  | # | Nhóm / Tên biểu đồ | (1) Ngữ nghĩa & Phạm vi số liệu | (2) Đặc tả kỹ thuật (Loại, Trục / Cột, Window vs History) |
  |---|---|---|---|
  | **1** | **RT:** `Accidents per Minute` | Biến động tổng số vụ tai nạn theo từng phút gần thời gian thực. **Chú thích End User:** *"Mỗi điểm thể hiện tổng số vụ tai nạn xảy ra trong vòng 1 phút tính từ mốc thời gian trên trục ngang (ví dụ: `14:00` tương ứng `14:00–14:01`)."* | **Line** · Nguồn: `rt_accidents_by_window` · **X:** `window_start` (`time_grain_sqla: PT1M`, `date_trunc('minute', ...)`, nhãn `Thời điểm bắt đầu khung 1 phút`) · **Y:** `SUM(accident_count)` · **Scope:** Từng cửa sổ 1 phút (*tumbling*). |
  | **2** | **RT:** `Accidents by Severity` | Cơ cấu tỷ trọng số vụ theo mức độ nghiêm trọng `1..4` tích lũy từ đầu (hoặc theo khung lọc thời gian trên Dashboard). | **Pie** · Nguồn: `rt_severity_by_window` · **Nhóm:** `severity` · **Giá trị:** `SUM(accident_count)` · **Scope:** Tích lũy các cửa sổ 1p. |
  | **3** | **RT:** `Weather Condition Breakdown` | Xếp hạng tổng số vụ tai nạn theo từng nhóm thời tiết (`Clear`, `Cloudy`, `Rain`, `Fog_Visibility`, `Snow_Ice`, `Storm_Wind`, `Other`); nhóm cao nhất luôn ở thanh trên cùng. | **Horizontal Bar** (sort `DESC`) · Nguồn: `rt_weather_by_window` · **Nhóm:** `weather_group` · **Giá trị:** `SUM(accident_count)` · **Scope:** Tích lũy các cửa sổ 1p. |
  | **4** | **RT:** `Top Live State Hotspots` | Điểm nóng theo từng bang gồm tổng số vụ và chỉ số rủi ro trung bình có trọng số (sửa lỗi *Average of Averages*) tích lũy từ luồng. | **Table (`show_cell_bars: true`, aggregate)** · Nguồn: `rt_state_hotspots` · **Nhóm:** `state` (`Bang`) · **Chỉ số (2 thanh bar độc lập):** `Tổng số vụ` (`SUM(accident_count)`), `Chỉ số rủi ro TB (0–100)` (`SUM(sum_risk_index) / NULLIF(SUM(accident_count), 0)`) · **Sort:** `Tổng số vụ DESC` · **Scope:** Tích lũy các cửa sổ 1p theo bang. |
  | **5** | **RT:** `Live Anomaly Alerts` | Danh sách cảnh báo sớm (*front-end* của `FR-08`) khi 1 bang có **đồng thời** `accident_count >= 3` **VÀ** `avg_severity >= 3.0` trong 5 phút. **Chú thích End User:** *"Mỗi dòng ứng với 1 bang trong khung 5 phút bắt đầu từ mốc thời gian hiển thị (`[t, t+5p)`)."* | **Raw Records Table** (sort `window_start DESC`, bỏ `alert_level`, `alert_reason` & nhãn `MAX`/`AVG`) · Nguồn: `rt_anomaly_alerts` · **Cột:** `window_start` (`Thời điểm bắt đầu khung 5p`), `state` (`Bang`), `accident_count` (`Số vụ 5p`), `avg_severity` (`Mức độ TB`) · **Scope:** Cửa sổ trượt `5m / slide 2,5m` × bang. |
  | **6** | **Batch:** `State Risk — Per-100k Rate` | Xếp hạng mật độ tai nạn chuẩn hóa trên 100.000 dân giữa các bang (đã bỏ `total_accidents` để tránh lệch thang đo và trùng vai trò với #9). | **Horizontal Bar** (sort `DESC`) · Nguồn: `batch_state_risk_summary` · **Nhóm:** `state` · **Giá trị:** `accidents_per_100k_pop` (nhãn `Số vụ / 100.000 dân`) · **Scope:** Full History theo bang. |
  | **7** | **Batch:** `Top Hotspot Cities by State` | Bảng xếp hạng Top-10 thành phố nhiều tai nạn nhất của mỗi bang (`city_rank`), kèm rủi ro trung bình và thời tiết chủ đạo; mặc định ưu tiên các điểm nóng lớn nhất toàn quốc. | **Raw Records Table** (bỏ nhãn `MAX`/`AVG`, sort mặc định `accident_count DESC`, hỗ trợ lọc `state`) · Nguồn: `batch_city_hotspots` · **Cột:** `state`, `city_rank`, `city`, `dominant_weather_group`, `accident_count`, `avg_risk_index` · **Scope:** Full History theo `(bang, thành phố)`. |
  | **8** | **Batch:** `Hourly Trends & 3h Moving Avg` | Nhịp điệu tai nạn trung bình theo 24 khung giờ (`0..23`) kèm đường làm mượt trung bình trượt 3 giờ cùng đơn vị (*số vụ TB/ngày tại khung giờ X*). | **Line** · Nguồn: `batch_hourly_trends` · **X:** `event_hour` (`0..23`) · **Y:** `AVG(accident_count)`, `AVG(moving_avg_3h)` (sửa lỗi lệch ~2.500 lần khi dùng `SUM`) · **Scope:** Trung bình qua các ngày lịch sử (hoặc 1 ngày nếu lọc `event_date`). |
  | **9** | **Batch:** `Severity Distribution Pivot by State` | Vừa cho thấy tổng quy mô số vụ tuyệt đối của từng bang, vừa thể hiện cơ cấu nặng/nhẹ theo 4 mức `Severity 1..4` ngay trên cùng 1 thanh. | **Horizontal Stacked Bar** (sort `total_count DESC`) · Nguồn: `batch_severity_pivot` · **Nhóm:** `state` · **Giá trị:** `sev_1_count..sev_4_count` (nhãn `Mức 1..4`) · **Scope:** Full History theo bang. |
  | **10** | **Batch:** `Road Infrastructure Impact` | So sánh tỷ lệ tai nạn nặng (%) và thời lượng tắc trung bình (phút) khi **có (`true`) vs không có (`false`)** nút giao, đèn tín hiệu, đường ngang. | **Table (`show_cell_bars: true`, aggregate, 6 dòng)** · Nguồn: `batch_road_feature_impact` · **Nhóm:** `road_feature` (`Yếu tố hạ tầng`), `present_flag` (`Hiện diện`) · **Chỉ số (2 thanh bar độc lập):** `Tỷ lệ tai nạn nặng (%)` (`AVG(high_severity_rate) * 100`), `Thời lượng tắc TB (phút)` (`AVG(avg_duration_min)`) · **Sort:** `(road_feature, present_flag) ASC` · **Scope:** Full History. |
  | **11** | **Batch:** `Statistical Anomaly Events (Z-Score)` | Danh sách các đợt bùng phát số vụ bất thường thống kê so với mức nền lịch sử tại `(ngày, bang, thành phố, giờ)` (`z_score >= 2.0` và `observed_count >= 3`; bỏ `OR avg_severity >= 3.0`). | **Raw Records Table** (sort `z_score DESC`, bỏ nhãn `MAX`) · Nguồn: `batch_anomaly_events` · **Cột:** `event_date`, `state`, `city`, `event_hour`, `observed_count`, `baseline_mean`, `z_score`, `avg_severity` · **Scope:** Từng điểm `(ngày, thành phố, giờ)` so với baseline Full History. |
  | **12** | **ML:** `Model Evaluation & Reliability Metrics` | Bảng chỉ số độ tin cậy của mô hình (đo trên 20% tập kiểm thử độc lập) làm **căn cứ đánh giá mức độ đáng tin** của Biểu đồ #13. **Chú thích End User:** *"Với nhóm tai nạn nghiêm trọng (~19,5%, mức nền ngẫu nhiên ~`0,20`), `AUC-PR` và `F1 lớp nghiêm trọng` càng cao thì Biểu đồ #13 càng đáng tin."* | **Raw Records Table** (sort `trained_at DESC`, đổi tên khỏi `"RandomForest"`) · Nguồn: `ml_model_metrics` · **Cột:** `model_name`, `run_id`, `trained_at`, **`auc_pr`**, **`pos_f1`** (bỏ `auc_roc`, `accuracy`, `f1_score` khỏi bảng hiển thị) · **Scope:** Periodic Retrain (test 20%). |
  | **13** | **ML:** `Top Risk Feature Importances` | Xếp hạng Top-15 đặc trưng ảnh hưởng mạnh nhất tới nguy cơ tai nạn nghiêm trọng (`Severity >= 3`), cập nhật định kỳ mỗi khi nạp thêm dữ liệu và retrain mô hình. | **Horizontal Bar** (sort `importance DESC`, chỉ lọc **`run_id` mới nhất**, tên đặc trưng làm sạch bỏ `_imp`/`_num` và đổi `_ohe_` → ` = `) · Nguồn: `ml_feature_importance` · **Nhóm:** `feature_name` · **Giá trị:** `importance` · **Scope:** Periodic Retrain (toàn cục). |

  > **Ghi chú kỹ thuật cho các biểu đồ:**
  > - **Biểu đồ #2, #3, #4 (RT):** Nguồn dữ liệu gốc tính theo cửa sổ 1 phút không chồng lấn; mặc định trên Superset đang tích lũy toàn bộ dữ liệu trong bảng (không đặt TTL/time filter cứng để tránh trống dữ liệu khi tạm dừng producer).
  > - **Biểu đồ #12 & #13 (ML):** Cập nhật định kỳ theo chu kỳ huấn luyện lại mô hình (không phải biểu đồ tĩnh mãi mãi cũng không cập nhật theo phút).

  - **Nguồn gốc:** Thầy (bắt buộc Dashboard) + Nhóm (chi tiết 13 biểu đồ) | **Giai đoạn:** Phase 1 | **Trạng thái:** `Verified (API 13/13)` *(Superset `1.5.3` + `GENERIC_CHART_AXES=True`; trình duyệt kiểm chứng thủ công tại `http://localhost:18090`)*
  - **Nghiệm thu:** [superset_init.sh](../../superset/superset_init.sh), [dashboard_spec.json](../../superset/dashboard_spec.json), [dashboard_export.zip](../../superset/dashboard_export.zip)

---

## Phần 3: Yêu cầu Thuần Học máy — Pure ML Modeling (`ML-*`)

> Phần này chỉ chứa các yêu cầu thuộc về **bài toán khoa học dữ liệu / mô hình học máy** (định nghĩa nhãn, thiết kế đặc trưng, thuật toán và thước đo đánh giá mô hình). Các phần hạ tầng lưu trữ model và hiển thị Dashboard đã được phân bổ về đúng chức năng hệ thống trong Phần 2 (`FR-02`, `FR-10`) và Phần 4 (`NFR-01`, `NFR-02`, `NFR-06`).

- **`ML-01` — Định nghĩa Bài toán, Thiết kế Đặc trưng & Huấn luyện Mô hình Phân loại:**
  - **Mô tả chi tiết:**
    - *Bài toán:* Phân loại nhị phân dự đoán nguy cơ một vụ tai nạn rơi vào nhóm nghiêm trọng cao (**`label = 1.0`** khi `Severity >= 3`, ngược lại `0.0`), phục vụ ước lượng và cập nhật định kỳ mức độ đóng góp tương đối của các đặc trưng rủi ro mỗi khi nạp thêm dữ liệu mới.
    - *Đặc trưng đầu vào (18 features):* 14 đặc trưng số (`event_hour`, `day_of_week`, nhiệt độ, độ ẩm, áp suất, tầm nhìn, tốc độ gió, lượng mưa, `distance_mi`, `hazard_score`, cùng 4 cờ hạ tầng/cuối tuần `junction`, `traffic_signal`, `crossing`, `is_weekend`) được điền khuyết trung vị bằng `Imputer(strategy="median")`; 4 đặc trưng phân loại (`weather_group`, `time_slot`, `sunrise_sunset`, `state`) được mã hóa qua `StringIndexer` + `OneHotEncoder`.
    - *Mô hình:* Gom vector bằng `VectorAssembler` và huấn luyện trên Spark MLlib với **`RandomForestClassifier`** (baseline `numTrees=50`, `maxDepth=8`) và **`GBTClassifier`** kết hợp tùy chọn `--use-class-weights` (`weightCol`) để xử lý mất cân bằng lớp 19,46% (`EXP-003` chọn GBT làm mô hình thắng cuộc).
  - **Nguồn gốc:** Nhóm đề xuất | **Giai đoạn:** Phase 1 | **Trạng thái:** `Verified` (`EXP-003` GBT `AUC-ROC=0,8155`, `AUC-PR=0,5245`, `F1_pos=0,5149` trên 7,73M dòng)
  - **Nghiệm thu:** [train_severity_model.py](../../spark_jobs/ml/train_severity_model.py)

- **`ML-02` — Đánh giá Chất lượng & Khả năng Giải thích Mô hình (Model Evaluation & Feature Importance):**
  - **Mô tả chi tiết:**
    - Phân chia tập dữ liệu 80% huấn luyện / 20% kiểm thử (`randomSplit`).
    - Đo lường khách quan trên tập kiểm thử độc lập bằng `BinaryClassificationEvaluator` (**AUC-ROC**, **AUC-PR**) và `MulticlassClassificationEvaluator` (**Accuracy**, **F1-score**, **Precision/Recall/F1 lớp dương `pos_f1`**); trên Dashboard (`FR-10`, Biểu đồ #12) **chỉ hiển thị 2 chỉ số trọng tâm cho lớp mất cân bằng là `auc_pr` và `pos_f1`** để làm căn cứ tin cậy cho người dùng.
    - Trích xuất **Top-15 Feature Importances** từ mô hình cây (`RandomForest` / `GBT`) và ánh xạ ngược từ metadata của `VectorAssembler` về tên đặc trưng dễ đọc (làm sạch hậu tố `_imp`/`_num` và đổi `_ohe_` → ` = `) nhằm giải thích và cập nhật định kỳ theo **`run_id` mới nhất** các yếu tố tác động mạnh nhất tới tai nạn nghiêm trọng (`FR-10`, Biểu đồ #13).
  - **Nguồn gốc:** Nhóm đề xuất | **Giai đoạn:** Phase 1 | **Trạng thái:** `Verified` (`EXP-002` & `EXP-003` trên 7,73M dòng)
  - **Nghiệm thu:** [train_severity_model.py](../../spark_jobs/ml/train_severity_model.py) (`_extract_feature_importances`), `ml_model_metrics`, `ml_feature_importance`

---

## Phần 4: Các Yêu cầu Phi chức năng — Non-Functional Requirements (`NFR-*`)

### 4.1. Các NFR bắt buộc từ đề bài của thầy

- **`NFR-01` — Thực thi Phân tán Thực sự (Cả Streaming, Batch & ML Workload):**
  - **Mô tả chi tiết:** Toàn bộ thành phần chạy tách container theo vai trò dịch vụ. Mọi Spark job (Ingestion, Speed Layer, Batch Layer và cả Spark MLlib train/predict) tuyệt đối không hardcode `.master("local[*]")`, bắt buộc chạy qua Spark Standalone Master (`spark://spark-master:7077`) và phân bổ task lên nhiều `spark-worker` container độc lập. Trong Giai đoạn 1 dùng Docker Compose hỗ trợ `--scale spark-worker=N`; Giai đoạn 2 chuyển sang Kubernetes (`StatefulSet`/`Deployment`/`HPA`).
  - **Nguồn gốc:** Thầy (bắt buộc) + Nhóm (phân kỳ Compose → K8s) | **Giai đoạn:** Phase 1 → 2 | **Trạng thái:** `Implemented`
  - **Nghiệm thu:** [transformations.py](../../spark_jobs/common/transformations.py), [docker-compose.yml](../../docker-compose/docker-compose.yml), [test_configs.py](../../tests/unit/test_configs.py)

- **`NFR-02` — Tối ưu Hiệu năng Spark & Quản lý Bộ nhớ (Kỹ năng Spark #4):**
  - **Mô tả chi tiết:** Áp dụng và kiểm chứng bằng Execution Plan (`executedPlan`) các kỹ thuật tối ưu: *Partition Pruning* & *Parquet Predicate Pushdown* (đọc Bronze theo `year_month`, `event_date` & `state` theo `ADR-007`), *Hash Repartitioning* theo `state` trong bộ nhớ, chiến lược *Cache/Persistence* (`StorageLevel.MEMORY_AND_DISK` cho `silver_df` dùng chung 6 nhánh và giải phóng bằng `unpersist()`), *AQE* (`spark.sql.adaptive.enabled=true`), đảm bảo cả Batch Analytics lẫn MLlib train/scoring chạy ổn định trên tập Kaggle 7.7 triệu dòng không bị tràn bộ nhớ (OOM), và xuất physical plans ra file phục vụ báo cáo.
  - **Nguồn gốc:** Thầy (bắt buộc — nhóm kỹ năng Spark #4) | **Giai đoạn:** Phase 1 | **Trạng thái:** `Verified` (`EXP-001` giảm Batch `277,9s → 143,2s`, triệt tiêu `1,66 GB → 0 MB` disk spill)
  - **Nghiệm thu:** [batch_layer.py](../../spark_jobs/batch/batch_layer.py), [SPARK_TECHNIQUES.md](../SPARK_TECHNIQUES.md)

- **`NFR-03` — Khả năng Mở rộng Ngang (Scalability — Có Kiểm thử Định lượng):**
  - **Mô tả chi tiết:** Hệ thống phải chứng minh khả năng tăng thông lượng / giảm thời gian xử lý khi tăng số lượng Spark Workers theo chiều ngang (`1 → 2 → 4` workers) trên tập dữ liệu lớn (dữ liệu khuếch đại hoặc full Kaggle `US_Accidents_March23.csv`). Kết quả phải đo được **thời gian chạy (s)**, **hệ số tăng tốc (`speedup_vs_1w`)** và **tài nguyên CPU/RAM** (`docker stats` / `kubectl top`).
  - **Nguồn gốc:** Thầy (bắt buộc) + Nhóm (mục tiêu `1→2→4`) | **Giai đoạn:** Phase 1 (Compose) & Phase 2 (K8s) | **Trạng thái:** `Verified (Phase 1 Compose)` — Full 7,73M dòng (`2c/6G`, `shuffle=64`): `524,786s` (1W) → `316,620s` (2W, `1,657x`) → `220,368s` (4W, `2,381x`); 4W có ghi Cassandra `270,264s`.
  - **Nghiệm thu:** [run_scalability_compose.sh](../../tests/scalability/run_scalability_compose.sh), [scalability_compose_results.csv](../benchmarks/scalability_compose_results.csv), [run_scalability_test.sh](../../tests/scalability/run_scalability_test.sh), [data_amplifier.py](../../producer/data_amplifier.py)

- **`NFR-04` — Khả năng Chịu lỗi & Phục hồi (Fault-Tolerance — Có Kiểm thử Chaos):**
  - **Mô tả chi tiết:** Không tồn tại điểm lỗi đơn lẻ (*SPOF*) gây mất dữ liệu đã xác nhận (**RPO = 0**) nhờ cơ chế nhân bản đồng bộ ở mọi tầng lưu trữ/truyền tin:
    - Kafka: 3 brokers, `replication_factor=2`, `min.insync.replicas=2`, producer `acks="all"`.
    - HDFS: 2–3 DataNodes, `dfs.replication=2`.
    - Cassandra: hỗ trợ cụm 3 nodes (`--ha` trên Compose / `StatefulSet` trên K8s), `replication_factor=2`, consistency `LOCAL_ONE`.
    - Spark: tự động retry task khi 1 worker dừng giữa job và khôi phục streaming từ HDFS checkpoint.
    - Phải kiểm thử thực tế bằng kịch bản dừng/xóa container/pod ở cả 4 tầng và ghi nhận thời gian phục hồi (**RTO**).
  - **Nguồn gốc:** Thầy (bắt buộc) + Nhóm (chỉ tiêu RF=2, RPO=0) | **Giai đoạn:** Phase 1 (Compose) & Phase 2 (K8s) | **Trạng thái:** `Verified (Phase 1 Compose)` — Cả 4 tầng `PASS` (`RPO=0`): Kafka `RTO=14,29s`, HDFS `RTO=3,61s`, Spark `RTO=5,71s`, Cassandra `RTO=10,81s`.
  - **Nghiệm thu:** [test_compose_failover.sh](../../tests/fault_tolerance/test_compose_failover.sh), [failover_compose_results.csv](../benchmarks/failover_compose_results.csv), [tests/fault_tolerance/](../../tests/fault_tolerance/)

### 4.2. Chỉ tiêu Định lượng (SLO) & Độ bền Vận hành Nhóm Tự Đề Xuất

- **`NFR-05` — Độ trễ Xử lý Luồng, Giới hạn State & Exactly-Once:**
  - **Mô tả chi tiết:** Độ trễ end-to-end từ Kafka qua Speed Layer tới Cassandra đạt **≤ 30–60 giây** (trigger 30s); bộ nhớ state của Spark Streaming bị chặn an toàn bằng `withWatermark("event_ts", "10 minutes")` (tránh OOM khi chạy dài ngày); kết hợp HDFS checkpoint + idempotent Cassandra upsert đảm bảo ngữ nghĩa *end-to-end exactly-once*.
  - **Nguồn gốc:** Thầy (yêu cầu state/exactly-once) + Nhóm (chỉ tiêu ≤ 30–60s) | **Giai đoạn:** Phase 1 | **Trạng thái:** `Verified` (`B3` / `EXP-007` — `8/8 PASS` SLO `≤ 60s` tới `2.000 msg/s`, `e2e p95 = 25,94s`, State RAM `458,2 MB`)

- **`NFR-06` — Hiệu quả Lưu trữ, Độ bền Schema (kể cả Inference) & Tương thích Môi trường:**
  - **Mô tả chi tiết:**
    - Lưu trữ Parquet + Snappy giúp giảm dung lượng đĩa **60–75%** so với CSV thô (~2.9 GB) và hỗ trợ column pruning.
    - *Độ bền schema khi suy luận (Inference Resilience):* Pipeline MLlib xử lý an toàn cột bị null hoàn toàn trước `Imputer`, và đặt `handleInvalid="keep"` cho `StringIndexer`/`OneHotEncoder`/`VectorAssembler` để job chấm điểm không bao giờ crash khi gặp bang hoặc loại thời tiết mới ngoài tập train.
    - Mọi script Python tương thích cú pháp Python 3.7+, toàn bộ endpoint đọc từ biến môi trường / CLI flags (không hardcode đường dẫn cá nhân).
  - **Nguồn gốc:** Nhóm đề xuất | **Giai đoạn:** Phase 1 | **Trạng thái:** `Verified` (Bronze nén **-83,25%**: `2,85 GiB → 488,6 MB` trên 7,73M dòng)

- **`NFR-07` — Giám sát, Kiểm thử Tự động & Báo cáo 11 Nhóm Bài học:**
  - **Mô tả chi tiết:** Tích hợp **Spark History Server** (`spark.eventLog.enabled=true`), **Prometheus + Grafana** thu thập metrics của Spark Master/Applications, bộ **Unit & Cross-config Consistency Tests** (kiểm chứng đồng bộ tên bảng giữa Cassandra ↔ Spark ↔ Trino ↔ Superset, parse YAML, cấm `local[*]` / `DROP TABLE`), và hoàn thiện đầy đủ **11 nhóm Lessons Learned** theo đúng mẫu báo cáo của thầy.
  - **Nguồn gốc:** Thầy (yêu cầu giám sát & 11 nhóm Lessons Learned) + Nhóm | **Giai đoạn:** Phase 1 | **Trạng thái:** `Implemented`
  - **Nghiệm thu:** [tests/unit/](../../tests/unit/), [LESSONS_LEARNED.md](../LESSONS_LEARNED.md)

- **`NFR-08` — Di trú & Kiểm chứng trên Kubernetes (`kind` / Minikube):**
  - **Mô tả chi tiết:** Đóng gói toàn bộ kiến trúc thành Kubernetes `StatefulSet`, `Deployment`, `Service`, `ConfigMap`, `PVC`, `Job/CronJob` và `HorizontalPodAutoscaler` (`minReplicas: 2, maxReplicas: 6`), thực hiện chạy kiểm chứng phân tán multi-node ở Giai đoạn 2 sau khi đã nghiệm thu Giai đoạn 1 trên Docker Compose.
  - **Nguồn gốc:** Thầy + Nhóm | **Giai đoạn:** Phase 2 | **Trạng thái:** `Planned (Phase 2)` (manifests đã sẵn sàng tại [k8s/](../../k8s/))

---

## Phần 5: Danh mục Mở rộng Giai đoạn 2 (`BACKLOG-*`)

| ID | Mô tả mở rộng | Điều kiện tiên quyết & Đánh giá khả thi |
|---|---|---|
| `BACKLOG-01` | **Phân tích chiều dài nhiều năm (2016–2023) trên Full Kaggle Dataset (~7.7M dòng):** Theo dõi xu hướng theo năm/tháng/mùa, tác động giai đoạn COVID-19 và bản đồ mật độ tọa độ `Lat/Lng` | Đã tải xong `US_Accidents_March23.csv` (2.9 GB); nạp vào HDFS qua `csv_bulk_to_hdfs.py` sau khi nghiệm thu baseline Giai đoạn 1 |
| `BACKLOG-02` | **Triển khai & Kiểm thử trên Kubernetes (`kind` / Minikube):** Chạy `setup_k8s_tools.sh`, `deploy_k8s.sh` và đối chiếu kết quả benchmark với Docker Compose | Hoàn tất kiểm thử & số liệu Giai đoạn 1 trên Docker Compose |
| `BACKLOG-03` | **Đánh giá crawl & ghép nối dữ liệu bổ sung ngoài Kaggle:** Ví dụ dữ liệu dân số chi tiết cấp hạt (*County*), mạng lưới cao tốc hoặc lịch ngày lễ liên bang | Chỉ thực hiện khi chứng minh được: (1) crawl ổn định, (2) có khóa ghép nối chuẩn với Kaggle, (3) độ phủ > 95% số dòng Kaggle, và (4) tạo thêm insight rõ ràng cho dashboard |
