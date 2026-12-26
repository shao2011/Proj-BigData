# 03. Thiết kế Chi tiết Dữ liệu, Lược đồ & Thuật toán (Detailed Design)

> Đặc tả mức chi tiết cho hợp đồng dữ liệu, cấu trúc lưu trữ vật lý, mô hình bảng NoSQL và công thức xử lý (`FR-01..10`, `ML-01..02`).

---

## 1. Hợp đồng Dữ liệu Sự kiện Chuẩn (Canonical Event Contract)

### 1.1. Sự kiện Tai nạn Chuẩn (25 trường nghiệp vụ + 2 trường thời gian hệ thống)
- **Định danh & Mức độ:** `id` (chuỗi duy nhất, bắt buộc), `source`, `severity` (số nguyên `1..4`, bắt buộc).
- **Thời gian:** `start_time`, `end_time`, `event_ts` (thời điểm phát sinh dùng cho watermarking), `ingested_at` (thời điểm producer đẩy vào Kafka).
- **Không gian:** `start_lat` (`[-90, 90]`), `start_lng` (`[-180, 180]`), `distance_mi`, `street`, `city`, `county`, `state` (mã 2 ký tự chữ cái, bắt buộc), `zipcode`, `timezone`.
- **Thời tiết & Hạ tầng:** `temperature_f`, `humidity_pct`, `pressure_in`, `visibility_mi`, `wind_speed_mph`, `precipitation_in`, `weather_condition`, `junction` (bool), `traffic_signal` (bool), `crossing` (bool), `sunrise_sunset`.
- **Quy tắc chuẩn hóa & kiểm tra hợp lệ:** Mọi giá trị thiếu (`NaN`) chuyển thành `null`; bản ghi không có `id`, `state` không phải 2 chữ cái, thiếu `start_time`, `severity ∉ [1,4]` hoặc tọa độ vượt biên sẽ bị loại khỏi luồng chính và đẩy sang DLQ.

### 1.2. Phong bì Dead-Letter Queue (DLQ Envelope)
Mỗi thông điệp lỗi đẩy sang topic DLQ gồm 6 trường: `raw_value` (payload gốc), `source_topic`, `kafka_partition`, `kafka_offset`, `dlq_reason` (`malformed_json` | `schema_validation_failed`), và `dlq_ts`.

---

## 2. Cấu trúc Vật lý HDFS Data Lake

| Vùng lưu trữ | Đường dẫn logic trên HDFS | Định dạng & Nén | Chiến lược Phân vùng / Phân phối | Mục đích |
|---|---|---|---|---|
| **Bronze (Bulk)** | `/data/accidents/bronze/bulk` | Parquet + Snappy | Partition theo `year_month` (`yyyy-MM`, 87 tháng; `ADR-007`); không chứa `_spark_metadata` (`ADR-009`) | Lưu bất biến dữ liệu lịch sử / backfill; chống *Small Files* & hỗ trợ *Partition/Column Pruning* |
| **Bronze (Stream)** | `/data/accidents/bronze/stream` | Parquet + Snappy | Partition theo `year_month`; cô lập `_spark_metadata` của `FileStreamSink` (`ADR-009`) | Lưu bất biến micro-batch từ Kafka; downstream Batch/ML đọc hợp nhất cả `bulk` và `stream` kèm đẩy bộ lọc xuống từng nhánh |
| **Silver** | `/data/accidents/silver` | Parquet + Snappy | Partition theo `year_month` (`ADR-007`); *hash repartition* theo `state` trong bộ nhớ trước tổng hợp/join | Dữ liệu sạch + UDF features dùng chung cho Batch & ML |
| **Reference** | `/data/reference/*` | CSV (1 file/bảng) | Kích thước nhỏ (51 bang; ~46 loại thời tiết) | Phục vụ *Broadcast Hash Join* |
| **Checkpoints** | `/checkpoints/{kafka_to_hdfs, kafka_to_dlq, speed_layer/*}` | Spark Checkpoint | Theo từng streaming query | Lưu Kafka offset & State Store cho *exactly-once* |
| **Model Store** | `/models/severity_rf_model` | Spark `PipelineModel` | Ghi đè nguyên tử theo phiên bản mới nhất | Lưu artifact mô hình đã huấn luyện (dự phòng mở rộng suy luận Phase 2) |

---

## 3. Thiết kế Bảng Query-Driven trên Cassandra (Keyspace `traffic_accidents`)

Nguyên tắc: Chọn **Partition Key** để phân tán dữ liệu theo ngày/vùng/bang tránh điểm nóng (*hot partition*) và chọn **Clustering Key** khớp đúng thứ tự sắp xếp truy vấn.

| Nhóm | Tên bảng | Partition Key | Clustering Key & Thứ tự | Các chỉ số lưu trữ chính |
|---|---|---|---|---|
| **Speed** | `rt_accidents_by_window` | `(window_date)` | `window_start DESC` | `accident_count`, `avg_severity`, `avg_distance_mi`, `avg_risk_index` |
| **Speed** | `rt_severity_by_window` | `(window_date)` | `window_start DESC, severity ASC` | `accident_count` theo mức độ nghiêm trọng |
| **Speed** | `rt_weather_by_window` | `(window_date)` | `window_start DESC, weather_group ASC, weather_condition ASC` | `accident_count`, `avg_severity` |
| **Speed** | `rt_state_hotspots` | `(window_date)` | `window_start DESC, state ASC` | `accident_count`, `high_severity_count`, `avg_risk_index`, `sum_risk_index` |
| **Speed** | `rt_anomaly_alerts` | `(alert_date)` | `window_start DESC, state ASC` | `accident_count`, `avg_severity` |
| **Batch** | `batch_state_risk_summary` | `(region)` | `state ASC` | `total_accidents`, `high_severity_accidents`, `accidents_per_100k_pop`, `accidents_per_10k_drivers` |
| **Batch** | `batch_city_hotspots` | `(state)` | `city_rank ASC, city ASC` | Top-10 thành phố mỗi bang, `accident_count`, `dominant_weather_group` |
| **Batch** | `batch_hourly_trends` | `(event_date)` | `event_hour ASC` | `time_slot`, `moving_avg_3h`, `hour_delta`, `p50/p90/p99_duration_min` |
| **Batch** | `batch_severity_pivot` | `(state)` | — | Ma trận pivot `sev_1_count .. sev_4_count`, `total_count`, `severe_ratio` |
| **Batch** | `batch_road_feature_impact` | `(road_feature)` | `present_flag ASC` | Kết quả unpivot (`junction`, `traffic_signal`, `crossing`), `high_severity_rate` |
| **Batch** | `batch_anomaly_events` | `(event_date)` | `state ASC, city ASC, event_hour ASC` | `observed_count`, `baseline_mean`, `baseline_stddev`, `z_score`, `severity_anomaly_flag` |
| **Meta** | `batch_metadata` | `(job_name)` | — | `last_batch_cutoff`, `max_event_date`, `rows_processed`, `duration_sec` |
| **ML** | `ml_model_metrics` | `(model_name)` | `trained_at DESC, run_id DESC` | `train_rows`, `test_rows`, `auc_roc`, `auc_pr`, `accuracy`, `f1_score`, `pos_f1` |
| **ML** | `ml_feature_importance` | `(model_name, run_id)` | `feature_rank ASC, feature_name ASC` | `importance` của Top-15 đặc trưng (đã làm sạch tên) |

---

## 4. Đặc tả Thuật toán & Công thức Nghiệp vụ

1. **Chuẩn hóa Thời lượng (`duration_min`):** Tính $(\text{end\_ts} - \text{start\_ts}) / 60$, điền mặc định `30.0` phút nếu thiếu và chặn biên an toàn trong $[0, 1440]$ phút (24 giờ) để loại bỏ nhiễu đồng hồ.
2. **Chỉ số Rủi ro Tổng hợp (`risk_index` $\in [0, 100]$):**
   $$\text{RiskIndex} = 45 \cdot \frac{\text{severity}}{4} + 25 \cdot \frac{\text{hazard\_score}}{4} + 15 \cdot \frac{\min(\text{duration\_min}, 360)}{360} + 15 \cdot \frac{\min(\text{distance\_mi}, 25)}{25}$$
   Trong đó `hazard_score` $\in \{1, 2, 3, 4\}$ tổng hợp từ nhóm thời tiết, tầm nhìn (`visibility_mi`) và lượng mưa (`precipitation_in`).
3. **Phát hiện Bất thường (Real-time & Batch `Z-score`):**
   - *Speed Layer:* Cửa sổ trượt `5 phút`, bước trượt `2,5 phút (150s)` theo `(window_start, state)`; phát sinh 1 loại cờ cảnh báo duy nhất khi **đồng thời** `accident_count >= 3` **VÀ** `avg_severity >= 3.0`.
   - *Batch Layer:* Tính trung bình ($\mu$) và độ lệch chuẩn ($\sigma$) lịch sử theo nhóm `(state, city, event_hour)`. Thực hiện *Sort-Merge Join* với tập quan sát ngày `(event_date, state, city, event_hour)` và chỉ giữ các đợt bùng phát thống kê khi $Z = \frac{x - \mu}{\sigma} \ge 2.0$ **VÀ** `observed_count >= 3` (lưu kèm `baseline_mean` và `avg_severity` làm ngữ cảnh).
4. **Hợp nhất Lambda Serving View (Trino):**
   - Đọc mốc `cutoff = MAX(last_batch_cutoff)` từ `batch_metadata`, sau đó kết hợp:
     $$\text{Unified} = \text{BatchView}(t \le \text{cutoff}) \;\cup_{\text{ALL}}\; \text{RealtimeView}(t > \text{cutoff})$$
   - Riêng chỉ số `avg_risk_index` hợp nhất được tính có trọng số từ `SUM(sum_risk_index) / SUM(accident_count)` để tránh lỗi *Average of Averages*.
5. **Pipeline Spark MLlib (`ML-01`, `ML-02`):**
   - Nhãn mục tiêu: $y = 1$ nếu `severity >= 3`, ngược lại $y = 0$.
   - 14 đặc trưng số qua `Imputer(median)` + 4 đặc trưng phân loại qua `StringIndexer(keep)` → `OneHotEncoder(keep)` → `VectorAssembler` → `GBTClassifier` (mặc định, kèm cân bằng trọng số lớp `weightCol`) / `RandomForestClassifier`, đánh giá trên tỷ lệ tách `80/20`.
   - Lưu đầy đủ các chỉ số đánh giá (gồm cả `pos_f1`) vào `ml_model_metrics` và trích xuất Top-15 Feature Importances (làm sạch tên đặc trưng, lọc `run_id` mới nhất ở tầng truy vấn/hiển thị).
