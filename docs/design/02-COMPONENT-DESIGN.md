# 02. Thiết kế Các Thành phần (Component Design)

> Mọi thành phần dưới đây được đặc tả theo **Template A** trong [DOC_STANDARDS.md](../DOC_STANDARDS.md), tập trung vào cơ chế phân tán, hợp đồng dữ liệu và khả năng chịu lỗi.

---

### 1. Event Producer & Ingestion Broker (Apache Kafka)
- **Trách nhiệm & Truy vết:** Đáp ứng `FR-01`, `NFR-04` | Quyết định liên quan: `ADR-001`, `ADR-002`.
- **Cơ chế lý thuyết cốt lõi:**
  - *Append-Only Partitioned Commit Log:* Lưu trữ tuần tự các sự kiện theo phân vùng, tách rời hoàn toàn tốc độ sinh dữ liệu của Producer khỏi tốc độ tiêu thụ của các Consumer.
  - *Consumer Group Fan-out:* Hai nhóm đọc độc lập (*Speed Layer* và *Bronze Archiver*) tự quản lý vị trí `offset` riêng trên cùng một topic nguồn.
  - *Partitioning theo khóa bang (`state`):* Phân tán tải đều trên cụm multi-broker trong khi vẫn giữ thứ tự tương đối của các sự kiện trong cùng một bang.
  - *Leader–Follower Replication & ISR:* Mọi ghi nhận xác thực chỉ thành công khi tập bản sao đồng bộ (*In-Sync Replicas*) xác nhận đủ ngưỡng an toàn.
- **Giao diện & Hợp đồng dữ liệu (Interfaces):**
  - *Input:* Dòng bản ghi tai nạn chuẩn hóa 25 trường + `event_ts` + `ingested_at` (JSON UTF-8, `NaN → null`).
  - *Output:* Hai topic phân vùng (`raw` cho sự kiện chính, `dlq` cho bản ghi hỏng/vi phạm ràng buộc); ngữ nghĩa ghi **at-least-once** với nén batch và retry tự động.
- **Chế độ lỗi & Chịu lỗi (Failure Modes):**
  - *Broker dừng đột ngột:* ZooKeeper/Controller bầu lại Leader từ ISR; Producer tự retry và chuyển hướng sang Leader mới mà không mất bản ghi đã ack.
  - *Payload hỏng hoặc thiếu trường khóa:* Không làm tắc consumer; bản ghi lỗi được cô lập sang DLQ kèm lý do lỗi.

---

### 2. Distributed Storage Lake (Hadoop HDFS)
- **Trách nhiệm & Truy vết:** Đáp ứng `FR-02`, `FR-03`, `NFR-04`, `NFR-06` | Quyết định liên quan: `ADR-002`, `ADR-007`.
- **Cơ chế lý thuyết cốt lõi:**
  - *Tách Metadata (NameNode RAM) & Data Blocks (DataNodes):* Thiết kế cho mô hình *Write-Once-Read-Many (WORM)* trên các tệp kích thước lớn.
  - *Triệt tiêu Small Files Problem:* Thay vì ghi từng sự kiện thành một tệp nhỏ (làm cạn kiệt RAM NameNode), dữ liệu stream được gom theo micro-batch, khử trùng lặp và nén thành tệp **Parquet + Snappy** theo cấu trúc **Bronze → Silver + Model Store**.
  - *Lưu trữ dạng cột (Columnar Storage) & Partitioning:* Tách thư mục theo `year_month` (`yyyy-MM`, `ADR-007`) kết hợp lưu `event_date` và `state` trong cột Parquet cho phép *Partition Pruning* theo tháng, *Parquet Predicate Pushdown* theo ngày/bang và *Column Pruning* mà không bùng nổ số lượng thư mục trên NameNode.
- **Giao diện & Hợp đồng dữ liệu (Interfaces):**
  - *Input:* Micro-batch từ Kafka Archiver hoặc nạp lô trực tiếp (*Historical Bulk Load*) từ tệp CSV lịch sử quy mô lớn.
  - *Output:* Tệp Parquet bất biến (Bronze/Silver), thư mục Checkpoint của Streaming, và Artifact `PipelineModel` cho MLlib; ngữ nghĩa đảm bảo **exactly-once** ở tầng Bronze nhờ checkpoint + deduplication.
- **Chế độ lỗi & Chịu lỗi (Failure Modes):**
  - *Mất 1 DataNode:* Cơ chế block replication (`RF=2`) cho phép NameNode phục vụ đọc từ bản sao còn lại mà không gián đoạn Batch job.
  - *Lỗi giữa chừng khi ghi Batch/Stream:* Cơ chế commit theo checkpoint / dynamic partition overwrite đảm bảo không sinh dữ liệu rác bán phần.

---

### 3. Speed Processing Engine (Spark Structured Streaming)
- **Trách nhiệm & Truy vết:** Đáp ứng `FR-04`, `FR-08`, `NFR-05` | Quyết định liên quan: `ADR-001`, `ADR-003`.
- **Cơ chế lý thuyết cốt lõi:**
  - *Unbounded Table & Micro-Batch Incremental Execution:* Coi luồng Kafka như bảng dữ liệu mở rộng liên tục; mỗi trigger thực thi kế hoạch tăng dần trên dữ liệu mới.
  - *Event-Time Watermarking:* Phân biệt thời điểm phát sinh sự kiện (`event_ts`) với thời điểm xử lý; giữ cửa sổ mở cho sự kiện đến trễ trong ngưỡng cho phép và giải phóng bộ nhớ *State Store* khi quá hạn.
  - *End-to-End Exactly-Once:* Đạt được nhờ hợp lực 3 yếu tố: *Replayable Source (Kafka offsets)* + *HDFS State Checkpointing* + *Idempotent Sink (Cassandra primary-key upsert)*.
- **Giao diện & Hợp đồng dữ liệu (Interfaces):**
  - *Input:* Topic Kafka `raw` (JSON UTF-8).
  - *Output:* 5 luồng tổng hợp song song (`outputMode=update`) cập nhật vào nhóm bảng Real-time (`rt_*`) trên Cassandra, gồm các chỉ số cửa sổ 1 phút và cảnh báo bùng phát cửa sổ trượt 5 phút.
- **Chế độ lỗi & Chịu lỗi (Failure Modes):**
  - *Dữ liệu đến trễ & Trùng lặp:* `withWatermark` + `dropDuplicates` theo `(id, event_ts)` loại bỏ bản ghi lặp và chặn tràn RAM State Store.
  - *Pod/Container streaming khởi động lại:* Đọc lại offset và state cuối cùng từ HDFS checkpoint để tiếp tục chính xác điểm dừng.

---

### 4. Batch Analytics Engine (Apache Spark Core & SQL)
- **Trách nhiệm & Truy vết:** Đáp ứng `FR-05`, `FR-06`, `FR-07`, `FR-08`, `FR-09`, `NFR-02` | Quyết định liên quan: `ADR-001`.
- **Cơ chế lý thuyết cốt lõi:**
  - *In-Memory DAG & Catalyst Optimizer:* Giảm triệt để disk I/O so với MapReduce truyền thống; bật *Adaptive Query Execution (AQE)* tối ưu kế hoạch vật lý theo kích thước dữ liệu thực tế lúc chạy.
  - *Tối ưu ranh giới Shuffle:* Sử dụng **Broadcast Hash Join** (phát bảng chiều nhỏ tới mọi executor, tránh shuffle bảng lớn) và **Sort-Merge Join** (sắp xếp + ghép nối song song cho hai tập dữ liệu lớn khi tính baseline Z-score).
  - *Tái sử dụng dữ liệu trung gian:* Làm sạch đa tầng và giữ tầng Silver trong bộ nhớ bằng **`MEMORY_AND_DISK`** trước khi rẽ 6 nhánh phân tích (*Window, Pivot, Unpivot, Custom Aggregations, Z-score*).
- **Giao diện & Hợp đồng dữ liệu (Interfaces):**
  - *Input:* Bronze Parquet trên HDFS (có hỗ trợ lọc *Partition Pruning* theo ngày/bang) + 2 bảng chiều tham chiếu tĩnh.
  - *Output:* Silver Parquet đã làm sạch, 6 bảng Batch Views (`batch_*`) + mốc đồng bộ `last_batch_cutoff` trong `batch_metadata` trên Cassandra, và file Physical Execution Plans.
- **Chế độ lỗi & Chịu lỗi (Failure Modes):**
  - *Mất 1 Spark Worker giữa lúc chạy:* Spark Master cấp phát lại task bị mất cho worker còn lại dựa trên *DAG lineage* mà không mất kết quả.
  - *Áp lực bộ nhớ khi dữ liệu lớn:* `MEMORY_AND_DISK` tự động spill phân vùng tràn ra đĩa thay vì gây sập OOM toàn bộ executor.

---

### 5. Predictive ML Engine (Spark MLlib)
- **Trách nhiệm & Truy vết:** Đáp ứng `ML-01`, `ML-02`, `NFR-06` | Quyết định liên quan: `ADR-008` (thay thế `ADR-006`).
- **Cơ chế lý thuyết cốt lõi:**
  - *`spark.ml` Transformer / Estimator Pipeline:* Gắn kết chuỗi tiền xử lý (`Imputer` → `StringIndexer` → `OneHotEncoder` → `VectorAssembler`) và bộ phân loại phân tán (`GBTClassifier` kết hợp cân bằng trọng số lớp `weightCol`, đối chiếu cùng baseline `RandomForestClassifier`) thành một `PipelineModel` thống nhất.
  - *Huấn luyện Định kỳ (Periodic Retraining):* Tập trung vào việc đánh giá độ tin cậy mô hình (`AUC-PR`, `F1` lớp nghiêm trọng) và ước lượng Top-15 yếu tố rủi ro (*Feature Importances*) mỗi khi dữ liệu mới được nạp thêm, đồng thời lưu `PipelineModel` trên HDFS để sẵn sàng mở rộng suy luận thời gian thực ở Giai đoạn 2.
- **Giao diện & Hợp đồng dữ liệu (Interfaces):**
  - *Input:* Silver Parquet (fallback Bronze nếu Silver chưa tồn tại) gồm 18 đặc trưng (14 số, 4 phân loại) với nhãn mục tiêu nhị phân `Severity >= 3`.
  - *Output:* `PipelineModel` lưu trên HDFS; 2 bảng `ml_model_metrics` và `ml_feature_importance` trên Cassandra.
- **Chế độ lỗi & Chịu lỗi (Failure Modes):**
  - *Giá trị chưa từng gặp hoặc cột null hoàn toàn lúc huấn luyện/đánh giá:* Cơ chế `handleInvalid="keep"` và kiểm tra cột null trước `Imputer` bảo đảm job không crash trên dữ liệu mới hoặc mẫu nhỏ.

---

### 6. Serving Store, MPP Query Engine & BI (Cassandra + Trino + Superset)
- **Trách nhiệm & Truy vết:** Đáp ứng `FR-02`, `FR-09`, `FR-10`, `NFR-04` | Quyết định liên quan: `ADR-003`, `ADR-004`.
- **Cơ chế lý thuyết cốt lõi:**
  - *Cassandra (CAP — AP + Tunable Consistency):* Kiến trúc *Masterless Ring* dùng *Consistent Hashing* và *Gossip protocol*; thiết kế bảng **Query-driven** phi chuẩn hóa với Partition Key (phân phối node) và Clustering Key (sắp xếp vật lý trên SSTable). Dùng **Idempotent Upsert** theo khóa chính để cập nhật an toàn không khóa bảng.
  - *Trino (MPP Coordinator–Worker):* Tách biệt Compute–Storage qua Connector SPI, thực thi truy vấn SQL phân tán trên đường ống bộ nhớ (*in-memory pipelined execution*), thực hiện **Lambda Merge** hợp nhất Batch Views và Speed Views tại thời điểm đọc.
  - *Superset:* Lớp trực quan hóa kết nối Trino cung cấp 3 nhóm góc nhìn (*Real-time, Batch, ML*).
- **Giao diện & Hợp đồng dữ liệu (Interfaces):**
  - *Input:* Ghi upsert song song từ Spark Streaming/Batch/ML vào Cassandra; truy vấn SQL qua Trino SQLAlchemy URI.
  - *Output:* 14 bảng NoSQL phục vụ độ trễ thấp, các câu truy vấn hợp nhất Lambda và Dashboard 13 biểu đồ.
- **Chế độ lỗi & Chịu lỗi (Failure Modes):**
  - *Mất 1 Cassandra Node (khi bật cụm HA 3 nodes):* Với `RF=2` và `LOCAL_ONE`, coordinator định tuyến đọc/ghi sang replica sống sót và đồng bộ lại qua *Hinted Handoff / Read Repair* khi node phục hồi.
  - *Refresh Dashboard trùng lúc cập nhật dữ liệu:* Do không bao giờ dùng `DROP TABLE`, metadata và truy vấn Trino luôn liên tục, không gặp lỗi bảng biến mất.
