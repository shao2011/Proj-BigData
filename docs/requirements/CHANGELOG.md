# Nhật ký Thay đổi Yêu cầu (Requirements Changelog)

## `v1.7` — 2026-12-26
- **Khắc phục dứt điểm lỗi `_spark_metadata` theo Phương án A (`ADR-009`):**
  - Tách đường dẫn ghi Bronze trên HDFS thành `/data/accidents/bronze/bulk` (`csv_bulk_to_hdfs.py`) và `/data/accidents/bronze/stream` (`kafka_to_hdfs.py`) nhằm cô lập thư mục `_spark_metadata` của `FileStreamSink`.
  - Bổ sung helper dùng chung `read_bronze_df` trong `spark_jobs/common/transformations.py` đọc an toàn cả hai nhánh (bỏ qua nhánh trống/chưa tồn tại, fallback đọc trực tiếp `bronze_path` nếu chưa tách), đẩy bộ lọc `year_month`, `event_date`, `state` xuống từng nhánh trước khi `unionByName(..., allowMissingColumns=True)`.
  - Áp dụng `read_bronze_df` trong `batch_layer.py` và nhánh fallback của `train_severity_model.py`; đồng bộ `scripts/start_compose.sh`, `tests/fault_tolerance/test_compose_failover.sh` và các script benchmark `B2`, `B5`, `B6`.
- **Chuẩn hóa & làm sạch tài liệu công khai trong `project/`:**
  - Cập nhật `03-DETAILED-DATA-DESIGN.md`, bổ sung `ADR-009` vào `05-ADRS.md`, cập nhật `LESSONS_LEARNED.md`, `docs/benchmarks/README.md`, `SPARK_TECHNIQUES.md`, `06-BASELINE-AND-TUNING.md`.
  - Dọn sạch ghi chú nội bộ và xóa `docs/HANDOVER_STEP3.md`.
- **Khắc phục tương thích Apache Superset `1.5.3` + Trino `351` (`superset/`):**
  - Thêm workaround ghi đè `TrinoDialect._get_server_version_info` trong `superset/superset_config.py` để tránh lỗi `Function 'version' not registered` trên `trinodb/trino:351`.
  - **Biểu đồ #1 (`RT: Accidents per Minute`):** Bổ sung `time_grain_sqla: "PT1M"` (sinh `date_trunc('minute', ...)` thay vì mặc định `P1D`).
  - **Biểu đồ #4 (`RT: Top Live State Hotspots`) & #10 (`Batch: Road Infrastructure Impact`):** Chuyển từ `mixed_timeseries` (không hỗ trợ `GENERIC_CHART_AXES` trên Superset `1.5.3`) sang `table` (`query_mode: "aggregate"`) bật `show_cell_bars: true` với thanh bar độc lập cho từng chỉ số; giữ công thức trung bình có trọng số `SUM(sum_risk_index) / NULLIF(SUM(accident_count), 0)` ở #4 và sắp xếp gọn `(road_feature, present_flag)` trên 6 dòng ở #10.

## `v1.6` — 2026-12-25
- **Chốt thiết kế chi tiết 13 biểu đồ (`FR-10`), sửa logic cảnh báo/bất thường (`FR-08`) và đồng bộ `ML-02`:**
  - **`FR-08` (logic backend):**
    - *Speed Layer (`rt_anomaly_alerts`):* Đổi cửa sổ trượt sang **`5m / slide 2,5m (150s)`**, chỉ sinh **1 loại cờ cảnh báo duy nhất** khi thỏa mãn đồng thời `accident_count >= 3` **VÀ** `avg_severity >= 3.0` (bỏ `alert_level` và `alert_reason`).
    - *Batch Layer (`batch_anomaly_events`):* Bỏ điều kiện `OR avg_severity >= 3.0` gây nhiễu; chỉ giữ `z_score >= 2.0` và `observed_count >= 3`.
  - **`FR-10` (13 biểu đồ):**
    - **#1:** Đổi nhãn trục X & bổ sung chú thích khung 1 phút cho End User. **#2:** Giữ nguyên. **#3:** Horizontal Bar Chart sort `DESC`.
    - **#4:** Sửa lỗi *Average of Averages* bằng `SUM(sum_risk_index) / SUM(accident_count)` (Cách A) và đổi sang **Mixed Bar + Line 2 trục Y**.
    - **#5:** Raw Records Table sort `window_start DESC`, bỏ `alert_level`/`alert_reason` & nhãn `MAX`/`AVG`, thêm chú thích khung 5p.
    - **#6:** Bỏ `total_accidents`, chỉ giữ `accidents_per_100k_pop`, đổi sang **Horizontal Bar** sort `DESC`.
    - **#7:** Raw Records Table giữ `city_rank`, sort mặc định `accident_count DESC`.
    - **#8:** Sửa lỗi lệch đơn vị ~2.500 lần (`SUM(accident_count)` → **`AVG(accident_count)`**).
    - **#9:** **Horizontal Stacked Bar** sort `total_count DESC`, nhãn `Mức 1..4`.
    - **#10:** Bỏ `(Unpivoted)`, **Mixed Bar + Line 2 trục Y** (`high_severity_rate * 100` `%` vs `avg_duration_min` phút).
    - **#11:** Raw Records Table sort `z_score DESC`, hiện đủ `observed_count`, `baseline_mean`, `z_score`, `avg_severity`.
    - **#12:** Raw Records Table sort `trained_at DESC`, đổi tên khỏi `"RandomForest"`, **chỉ hiển thị `auc_pr` và `pos_f1`** kèm chú thích End User.
    - **#13:** **Horizontal Bar** sort `importance DESC`, chỉ lọc `run_id` mới nhất, làm sạch tên đặc trưng (bỏ `_imp`/`_num`, đổi `_ohe_` → ` = `).
  - **`ML-02`:** Đồng bộ hiển thị 2 chỉ số (`auc_pr`, `pos_f1`) cho #12 và làm sạch tên đặc trưng theo `run_id` mới nhất cho #13.
  - Ghi nhận toàn bộ checklist thay đổi kỹ thuật vào [PENDING_CHANGES.md](../PENDING_CHANGES.md) cho phiên thực thi sau.

## `v1.5` — 2026-12-25
- **Chuẩn hóa phân loại FR, làm rõ đặc tả biểu đồ & tinh gọn phạm vi ML:**
  - Bổ sung quy ước nhãn phân loại trong `REQUIREMENTS.md`: `[Business-FR]` (*WHAT*), `[Technical-Requirement]` (*HOW*), và nhãn kép `[Business-FR + Technical-Requirement]` (tách rõ 2 vế cho `FR-01`, `FR-02`, `FR-09`).
  - **`FR-01`:** Gộp cơ chế cô lập dữ liệu lỗi Dead-Letter Queue (`traffic-accidents-dlq`) từ `FR-08` về `FR-01`.
  - **`FR-03`:** Làm rõ 2 kịch bản thực tế của Kiến trúc Lambda là *Historical Bootstrapping* (nạp khởi tạo ban đầu) và *Backfill* (nạp bù/vá dữ liệu quá khứ); chuyển công cụ sinh dữ liệu giả `data_amplifier.py` về mục công cụ kiểm thử của `NFR-03`.
  - **`FR-04..07`:** Gắn nhãn `[Technical-Requirement]` và thêm 1 dòng nêu mục tiêu nghiệp vụ (*WHAT*) mở đầu mỗi mục.
  - **`FR-08` & `FR-10`:** Tách rõ `FR-08` là phần *backend* phát hiện bất thường & sinh cờ cảnh báo (`rt_anomaly_alerts`, `batch_anomaly_events`) phục vụ bài toán *"Giám sát Cảnh báo sớm thời gian thực"* ghép cặp với *front-end* `FR-10`. Bổ sung bảng đặc tả chi tiết **13 biểu đồ** trên `FR-10` (5 RT + 6 Batch + 2 ML: `#12 Model Evaluation & Reliability Metrics` làm căn cứ tin cậy cho `#13 Top Risk Feature Importances`), ghi rõ ngữ nghĩa, loại biểu đồ, trục/cột, phạm vi `Window` / `Full History` / `Periodic Retrain` và ghi chú kỹ thuật chờ sửa code (`#12` đổi tên khỏi "RandomForest", `#13` lọc `run_id` mới nhất).
  - **`FR-09`:** Tách rõ 2 vế Business (góc nhìn liền mạch & đối chiếu ngữ cảnh) và Technical (hệ quả Kiến trúc Lambda: `last_batch_cutoff` + Trino `UNION ALL` / `LEFT JOIN`).
  - **Loại bỏ `FR-11` (`predict_batch.py`)** cùng tham chiếu `ml_state_risk_predictions` khỏi `FR-02`, `FR-09`, `FR-10` (sẽ dọn mã nguồn, bảng Cassandra, Query #4 Trino, Biểu đồ #14 và đồng bộ `docs/design/` sau khi chốt xong phần biểu đồ).
  - Đồng bộ mô tả **`ML-01` & `ML-02`** theo kết quả `EXP-003` (`RandomForest` baseline + `GBTClassifier` & `weightCol`, đánh giá thêm `F1_pos`).

## `v1.4` — 2026-12-10
- **Hoàn thành Nghiệm thu Full Dataset 7,73M dòng, Scalability, Fault-Tolerance & Tuning (Bước 3):**
  - Chuyển `NFR-02`, `NFR-03`, `NFR-04`, `NFR-06`, `ML-01`, `ML-02` sang trạng thái **`Verified`** với số liệu đo thực tế trên `US_Accidents_March23.csv` (7.728.394 dòng).
  - Bổ sung `AQE skewJoin` + `repartition(state, year_month)` (`EXP-001`: Batch `143,2s`, `0 MB` disk spill), xử lý class imbalance bằng `--use-class-weights` và đối chiếu `GBTClassifier` (`EXP-003`: `AUC-ROC=0,8155`, `AUC-PR=0,5245`, `F1_pos=0,5149`), khóa port `spark-master` về `127.0.0.1` trong `docker-compose.yml`.

## `v1.3` — 2026-12-10
- **Chuyển khóa phân vùng HDFS Bronze & Silver sang `year_month` (`yyyy-MM`, `ADR-007`):**
  - Cập nhật `FR-02` và `NFR-02` trong [REQUIREMENTS.md](./REQUIREMENTS.md) để phản ánh chiến lược phân vùng `year_month` (87 thư mục thay vì > 100.000 thư mục `(event_date, state)`), giữ `event_date` và `state` làm cột Parquet cho *Predicate Pushdown* và *hash repartition* theo `state` trong bộ nhớ Spark.
  - Đồng bộ `spark.hadoop.dfs.replication=2` tại client Spark và tham số hóa tài nguyên Spark (`SPARK_WORKER_CORES`, `SPARK_WORKER_MEMORY`, `SPARK_EXECUTOR_MEMORY`, `SPARK_DRIVER_MEMORY`, `SPARK_SHUFFLE_PARTITIONS`) phục vụ benchmark và tuning Bước 3.

## `v1.2` — 2026-12-06
- **Chuẩn hóa phân loại Yêu cầu ML vs Yêu cầu Hệ thống Dữ liệu (Data Platform & Serving):**
  - Chỉ giữ lại các yêu cầu **thuần học máy** trong Phần 3 (`ML-01`: định nghĩa bài toán/đặc trưng/thuật toán; `ML-02`: đánh giá `AUC-ROC`, `AUC-PR`, `Accuracy`, `F1` & giải thích Feature Importances).
  - Chuyển các phần thuộc về lưu trữ và vận hành dữ liệu sang Phần 2 (`FR-*`): lưu artifact model trên HDFS + 3 bảng `ml_*` vào `FR-02`; pipeline chấm điểm theo lô (`predict_batch.py`) thành `FR-11`; truy vấn Trino đối chiếu kết quả ML vào `FR-09`; 3 biểu đồ ML trên Superset vào `FR-10`.
  - Bổ sung các ràng buộc vận hành cho workload ML (chạy phân tán trên Spark Workers không OOM và độ bền schema khi inference với `handleInvalid="keep"` + bảo vệ `Imputer`) vào `NFR-01`, `NFR-02`, `NFR-06`.

## `v1.1` — 2026-12-06
- **Mở rộng chi tiết toàn bộ [REQUIREMENTS.md](./REQUIREMENTS.md):** Tách bạch rõ **Yêu cầu bắt buộc của thầy** và **Yêu cầu nhóm tự cụ thể hóa** trong cả 4 phần (Sản phẩm & Kiến trúc, Functional Requirements, Machine Learning Pipeline, và Non-Functional Requirements / SLO), bổ sung đầy đủ mô tả kỹ thuật, lý do nghiệp vụ, tiêu chí nghiệm thu và tệp liên quan cho từng mã `SYS-*`, `FR-*`, `ML-*`, `NFR-*`, `BACKLOG-*`.

## `v1.0` — 2026-12-06
- **Khởi tạo tài liệu hóa yêu cầu & bối cảnh:** Tạo [PROJECT_CONTEXT.md](./PROJECT_CONTEXT.md) và [REQUIREMENTS.md](./REQUIREMENTS.md).
- **Chốt phạm vi dữ liệu Giai đoạn 1:** Tập trung vào bộ dữ liệu **Kaggle US Traffic Accidents** và các bảng chiều tĩnh có độ phủ 100%; dời phần crawl dữ liệu ngoài và mở rộng chiều dài nhiều năm sang Giai đoạn 2 (`BACKLOG-01`, `BACKLOG-03`).
- **Bổ sung nhóm yêu cầu Học máy (`ML-01` .. `ML-04`):** Thêm pipeline dự đoán tai nạn nghiêm trọng (`Severity >= 3`) bằng Spark MLlib `RandomForestClassifier`, lưu metrics/feature importance/predictions vào Cassandra và trực quan hóa trên Superset.
- **Ưu tiên lộ trình triển khai:** Đưa **Docker / Docker Compose** thành môi trường hoàn thiện và kiểm thử chính cho **Giai đoạn 1** (cho phép scale `spark-worker` `1 → 2 → 4`, chạy đầy đủ test scalability và failover); giữ **Kubernetes (`kind` / Minikube)** cho **Giai đoạn 2**.
