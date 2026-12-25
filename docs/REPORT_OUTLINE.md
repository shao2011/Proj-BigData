# Đề cương Báo cáo Đồ án Môn học IT4931

Cấu trúc này bám sát **Phần II. Yêu cầu báo cáo** trong tài liệu hướng dẫn của giảng viên.

## Chương 1: Định nghĩa bài toán
1. **Bài toán lựa chọn:** Hệ thống thu thập, lưu trữ, phân tích và cảnh báo tai nạn giao thông Hoa Kỳ (US Traffic Accidents) theo thời gian thực và theo lô.
2. **Phân tích mức độ phù hợp với dữ liệu lớn (4Vs):**
   - *Volume:* Bộ dữ liệu đầy đủ Kaggle US Accidents lên tới ~7.7 triệu bản ghi (hơn 3 GB CSV thô), cần lưu trữ phân tán HDFS dạng Parquet nén Snappy.
   - *Velocity:* Dòng sự kiện tai nạn phát sinh liên tục, cần Kafka phân vùng + Spark Structured Streaming xử lý gần thời gian thực.
   - *Variety:* Dữ liệu kết hợp chuỗi sự kiện JSON từ Kafka, dữ liệu lịch sử 46 cột CSV, và các bảng chiều dân số/thời tiết.
   - *Veracity:* Dữ liệu thực tế có thiếu giá trị (`Temperature`, `Precipitation`, `City`), định dạng lỗi, trùng lặp ID và đến trễ — cần bước validate, DLQ, watermark và cleaning.
3. **Phạm vi và giới hạn dự án:** Tập trung vào kỹ thuật lưu trữ phân tán, xử lý song song, thống kê/chuỗi thời gian/bất thường; kết hợp một pipeline Spark MLlib dự đoán mức độ nghiêm trọng (`Severity >= 3`). Giai đoạn 1 tập trung hoàn thiện trên bộ dữ liệu Kaggle US Accidents với Docker Compose trước khi mở rộng sang Kubernetes ở Giai đoạn 2 (chi tiết tại [REQUIREMENTS.md](./requirements/REQUIREMENTS.md)).

## Chương 2: Kiến trúc và thiết kế
1. Kiến trúc tổng thể **Lambda Architecture (Baseline v1.0)** & Truy vết yêu cầu ([01-ARCHITECTURE-HLD.md](./design/01-ARCHITECTURE-HLD.md), [05-ADRS.md](./design/05-ADRS.md)).
2. Thiết kế từng Component & Cơ chế lý thuyết ([02-COMPONENT-DESIGN.md](./design/02-COMPONENT-DESIGN.md)): Kafka, HDFS, Spark Structured Streaming, Spark Batch, Spark MLlib, Cassandra, Trino & Superset.
3. Thiết kế chi tiết Dữ liệu, Lược đồ & Thuật toán ([03-DETAILED-DATA-DESIGN.md](./design/03-DETAILED-DATA-DESIGN.md)): Event Contract 25 trường, HDFS Bronze/Silver Layout, Cassandra 14 bảng (`rt_*`, `batch_*`, `ml_*`, `batch_metadata`), Trino Lambda Merge & ML Pipeline.
4. Triển khai, Mở rộng, Chịu lỗi & Mốc Baseline v1.0 ([04-DEPLOYMENT-AND-OPS.md](./design/04-DEPLOYMENT-AND-OPS.md), [06-BASELINE-AND-TUNING.md](./design/06-BASELINE-AND-TUNING.md)).

## Chương 3: Chi tiết triển khai & Kỹ thuật xử lý
1. Hạ tầng **Giai đoạn 1: Docker Compose đa container** (scalable `spark-worker`, Kafka 3 brokers, Cassandra HA) và **Giai đoạn 2: Kubernetes** (`kind`/Minikube StatefulSets, anti-affinity, PVC, HPA).
2. Chi tiết 6 nhóm kỹ năng Spark trung cấp & MLlib (xem [SPARK_TECHNIQUES.md](./SPARK_TECHNIQUES.md)) kèm ảnh chụp **Spark UI / Execution Plans** (`BroadcastHashJoin`, `SortMergeJoin`, `PartitionFilters`).
3. Hệ thống giám sát: Spark History Server, Prometheus metrics, Grafana dashboards, Superset 13-chart dashboard.

## Chương 4: Kiểm thử Hiệu năng, Khả năng Mở rộng & Chịu lỗi
1. **Kiểm thử Scalability** (scale Spark Workers `1 → 2 → 4`, ghi nhận thời gian thực thi, speedup, CPU/RAM từ [docs/benchmarks/README.md](./benchmarks/README.md)).
2. **Kiểm thử Fault-Tolerance** (tắt/xóa `kafka`, `spark-worker`, `hdfs-datanode`, `cassandra`, ghi nhận thời gian khôi phục và xác minh không mất dữ liệu).

## Chương 5: Bài học kinh nghiệm (11 nhóm Lessons Learned)
- Trình bày đầy đủ 11 nhóm theo đúng mẫu trong [LESSONS_LEARNED.md](./LESSONS_LEARNED.md).
