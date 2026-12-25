# Bối cảnh Dự án (Project Context) — IT4931

## 1. Thông tin chung
- **Môn học:** Lưu trữ và Xử lý Dữ liệu lớn (*Big Data Storage and Processing* — **IT4931**, SOICT / HUST).
- **Bài toán lựa chọn:** Xây dựng hệ thống thu thập, lưu trữ phân tán, xử lý luồng/lô, dự đoán mức độ nghiêm trọng bằng Spark MLlib và trực quan hóa dữ liệu **Tai nạn Giao thông Hoa Kỳ (US Traffic Accidents)** theo **Kiến trúc Lambda**.

## 2. Nguồn gốc & Quy tắc tổ chức thư mục
- **`/home4/haons/Proj-BigDataStorProc/bigdata`:** Phiên bản prototype ban đầu còn dang dở (được kế thừa từ template cũ, mới có phần streaming thô, cụm HDFS đang bị comment, chưa có Batch Analytics hoàn chỉnh và còn lỗi thiết kế như `DROP TABLE` mỗi micro-batch, `local[*]`, small-files problem). **Giữ nguyên thư mục này làm mốc tham chiếu (read-only).**
- **`/home4/haons/Proj-BigDataStorProc/project`:** Thư mục làm việc chính thức. Toàn bộ quá trình sửa lỗi, thiết kế lại kiến trúc, hoàn thiện mã nguồn, kiểm thử và viết tài liệu đều thực hiện tại đây.
- **Tài liệu chuẩn của giảng viên:**
  - Yêu cầu & hướng dẫn đồ án: `/home4/haons/Proj-BigDataStorProc/class-references/teacher-requirements` (`Projects.pdf`, `yêu cầu về project - web thầy.pdf`).
  - Slide bài giảng môn học dùng làm tài liệu tham khảo kỹ thuật: `/home4/haons/Proj-BigDataStorProc/class-references/slides` (HDFS, Lambda/Kappa, NoSQL/CAP/Presto, Kafka, Spark, Spark Structured Streaming, Spark ML, Kubernetes…).

## 3. Các quyết định chiến lược đã chốt (2026-12-06)

1. **Phân kỳ môi trường triển khai (Docker Compose trước → Kubernetes sau):**
   - Thầy giáo cho phép triển khai trên môi trường **Docker** (không bắt buộc phải làm ngay trên Kubernetes/Cloud nếu chưa cần).
   - **Giai đoạn 1 (Ưu tiên hoàn thiện & kiểm thử trước):** Chạy đầy đủ pipeline phân tán bằng **Docker / Docker Compose** với nhiều container tách biệt (`hdfs-namenode`, 2 `hdfs-datanode`, `zookeeper`, 3 `kafka` brokers, `cassandra` hỗ trợ multi-node HA, `spark-master` + `spark-worker` có thể scale 1→2→4 container, `trino`, `superset`, `prometheus`/`grafana`).
   - **Giai đoạn 2 (Mở rộng nâng cao):** Chuyển đổi và kiểm thử lại trên **Kubernetes (`kind` / Minikube)** dựa trên bộ manifests đã chuẩn bị trong `k8s/`.

2. **Phạm vi dữ liệu (Tập trung Kaggle US Accidents trước):**
   - Trong Giai đoạn 1, hoàn thiện trọn vẹn toàn bộ yêu cầu hệ thống trên **bộ dữ liệu Kaggle US Traffic Accidents** (dùng `data/sample/2022-09-06.csv` khi phát triển nhanh, nạp file Kaggle đầy đủ khi chạy quy mô lớn) kết hợp 2 bảng chiều tĩnh có độ phủ 100% (`us_states_dim.csv`, `weather_severity_dim.csv`).
   - Việc crawl thêm nguồn dữ liệu ngoài hoặc mở rộng phân tích chiều dài nhiều năm sẽ chỉ xem xét ở Giai đoạn 2 sau khi đánh giá tính khả thi (khả năng ghép nối khóa, độ phủ trên các bản ghi Kaggle và giá trị nghiệp vụ mang lại).

3. **Tích hợp Mô hình Học máy (Spark MLlib):**
   - Dù trọng tâm môn học là lưu trữ & xử lý phân tán, hệ thống tích hợp thêm **pipeline Spark MLlib dự đoán nguy cơ tai nạn nghiêm trọng (`Severity >= 3`)** để tăng tính thực tiễn và đáp ứng trọn vẹn mục phân tích nâng cao, đồng thời vẫn giữ nguyên tỷ trọng cốt lõi cho Lambda Architecture và kỹ năng Spark phân tán.
