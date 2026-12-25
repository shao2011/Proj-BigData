# Quy chuẩn Viết & Bảo trì Tài liệu Thiết kế (Documentation Standards)

Tài liệu này quy định phương pháp luận, cấu trúc, nguyên tắc viết và quy trình cập nhật bộ tài liệu của dự án theo chuẩn **Software Engineering (SE)**: đi từ **Yêu cầu (`requirements/`) → Thiết kế Hệ thống (`design/`) → Ánh xạ Triển khai (`SPARK_TECHNIQUES.md`) → Kiểm chứng (`benchmarks/`)**.

> **Bắt buộc:** Mọi thay đổi kiến trúc, component, schema hoặc tham số baseline về sau phải tuân thủ quy chuẩn này để tài liệu luôn đồng bộ với hệ thống.

---

## 1. Bốn Nguyên tắc Cốt lõi khi Viết Tài liệu Thiết kế

1. **Design-First, Code-Agnostic (Thiết kế trước, độc lập mã nguồn):**
   - Tài liệu trong `docs/design/` mô tả **cơ chế phân tán, hợp đồng dữ liệu (data contracts), đánh đổi kiến trúc (trade-offs) và luồng điều khiển** ở mức khái niệm và đặc tả kỹ thuật.
   - Không trích dẫn tên hàm Python, số dòng hay giải thích chi tiết từng đoạn code trong `docs/design/` (việc ánh xạ xuống tệp mã nguồn nằm riêng tại [SPARK_TECHNIQUES.md](./SPARK_TECHNIQUES.md)).
2. **Ngắn gọn, Giàu thông tin (Concise & High-Signal):**
   - Trình bày cô đọng, ưu tiên sơ đồ Mermaid, bảng đối chiếu, công thức toán học và gạch đầu dòng có cấu trúc thay cho văn xuôi dài dòng.
3. **Truy vết Hai chiều (Bidirectional Traceability):**
   - Mọi phân hệ, component và quyết định thiết kế đều phải gắn rõ mã yêu cầu đáp ứng (`SYS-*`, `FR-*`, `ML-*`, `NFR-*`) và mã quyết định kiến trúc liên quan (`ADR-*`).
4. **Tách Thiết kế Cố định khỏi Tham số Tinh chỉnh (Stable Design vs Tunable Knobs):**
   - Các con số cấu hình, ngưỡng thời gian, kích thước phân vùng và siêu tham số mô hình chỉ lưu tập trung tại [06-BASELINE-AND-TUNING.md](./design/06-BASELINE-AND-TUNING.md) — không rải rác làm nhiễu các tài liệu thiết kế ổn định (`01`–`05`).

---

## 2. Cấu trúc Chuẩn của Bộ Tài liệu (`docs/`)

| Pha SE | Thư mục / Tệp | Vai trò |
|---|---|---|
| **Quy chuẩn** | `docs/DOC_STANDARDS.md` | Luật viết, quy trình cập nhật và mẫu chuẩn |
| **1. Requirements** | `docs/requirements/` | Bối cảnh, Yêu cầu chức năng/phi chức năng/ML & Changelog |
| **2. System Design** | `docs/design/01-ARCHITECTURE-HLD.md` | High-Level Design (Context, Lambda Containers, Chiến lược NFR) |
| | `docs/design/02-COMPONENT-DESIGN.md` | Component Design (Cấu trúc chuẩn cho từng phân hệ) |
| | `docs/design/03-DETAILED-DATA-DESIGN.md` | Detailed Design (Event Contract, HDFS Layout, Cassandra PK/CK, Công thức) |
| | `docs/design/04-DEPLOYMENT-AND-OPS.md` | Triển khai 2 giai đoạn, Scalability, Fault-Tolerance & Monitoring |
| | `docs/design/05-ADRS.md` | Architecture Decision Records (`ADR-001` .. `ADR-00N`) |
| | `docs/design/06-BASELINE-AND-TUNING.md` | Mốc cấu hình Baseline, Sổ tay Tuning & Nhật ký thử nghiệm |
| **3. Code Map** | `docs/SPARK_TECHNIQUES.md` | Ánh xạ kỹ thuật Spark & MLlib xuống tệp mã nguồn thực tế |
| **4. Verification** | `docs/benchmarks/`, `docs/REPORT_OUTLINE.md`, `docs/LESSONS_LEARNED.md` | Kết quả đo đạc thực nghiệm, Đề cương báo cáo & 11 nhóm bài học |

---

## 3. Quy trình Cập nhật Tài liệu khi Hệ thống Thay đổi (Change Protocol)

| Loại thay đổi | Hành động bắt buộc đối với Tài liệu |
|---|---|
| **Thay đổi phạm vi / yêu cầu bài toán** | 1. Cập nhật bảng & mô tả trong [REQUIREMENTS.md](./requirements/REQUIREMENTS.md).<br>2. Ghi nhận phiên bản mới vào [CHANGELOG.md](./requirements/CHANGELOG.md).<br>3. Cập nhật bảng truy vết ở `01-ARCHITECTURE-HLD.md` nếu thêm/bớt mã yêu cầu. |
| **Thay đổi quyết định kiến trúc** *(VD: đổi schema phân vùng, đổi thuật toán ML, chuyển sang K8s)* | 1. Thêm 1 bản ghi `ADR-00X` mới vào `05-ADRS.md` (không xóa ADR cũ; đổi trạng thái thành *Superseded by ADR-00X* nếu thay thế).<br>2. Cập nhật phần tương ứng trong `02-COMPONENT-DESIGN.md` / `03-DETAILED-DATA-DESIGN.md` / `04-DEPLOYMENT-AND-OPS.md`. |
| **Tinh chỉnh cấu hình hoặc siêu tham số** *(VD: tăng `shuffle.partitions`, đổi `numTrees`, đổi `watermark`)* | **Không cần sửa `01`–`05`.** Chỉ cần thêm 1 dòng thử nghiệm vào **Experiment Log** (và cập nhật mốc mới nếu chốt làm Baseline tiếp theo) trong `06-BASELINE-AND-TUNING.md`. |
| **Chạy benchmark hoặc failover test** | Ghi số liệu đo được vào `docs/benchmarks/` và đối chiếu lại trạng thái nghiệm thu trong `REQUIREMENTS.md`. |

---

## 4. Bộ Mẫu Chuẩn (Templates)

### Template A — Component Design Spec (dùng trong `02-COMPONENT-DESIGN.md`)
```markdown
### [Tên Component]
- **Trách nhiệm & Truy vết:** Đáp ứng `[FR-xx, NFR-yy]` | Quyết định liên quan: `[ADR-00z]`
- **Cơ chế lý thuyết cốt lõi:** [Nguyên lý hệ thống phân tán / bài toán giải quyết]
- **Giao diện & Hợp đồng dữ liệu (Interfaces):**
  - *Input:* [Nguồn, định dạng, giao thức]
  - *Output:* [Đích, định dạng, ngữ nghĩa đảm bảo: at-least-once / exactly-once / idempotent]
- **Chế độ lỗi & Chịu lỗi (Failure Modes):** [Điều gì xảy ra khi lỗi payload / mất node / trễ mạng & cách phục hồi]
```

### Template B — Architecture Decision Record (dùng trong `05-ADRS.md`)
```markdown
### ADR-00X: [Tên quyết định ngắn gọn]
- **Trạng thái:** Accepted | Superseded by ADR-00Y
- **Truy vết:** `[SYS-xx / FR-yy / NFR-zz]`
- **Bối cảnh:** [Vấn đề kỹ thuật hoặc ràng buộc gặp phải]
- **Các phương án & Đánh đổi:**
  - *Phương án A:* [Ưu / Nhược]
  - *Phương án B:* [Ưu / Nhược]
- **Quyết định:** [Phương án được chọn & lý do cốt lõi]
- **Hệ quả:** [Tác động tích cực và điểm cần lưu ý vận hành]
```

### Template C — Tuning Experiment Log (dùng trong `06-BASELINE-AND-TUNING.md`)
```markdown
| Mã thử nghiệm | Ngày | Tham số thay đổi (so với Baseline) | Quy mô dữ liệu & Hạ tầng | Thời gian / Thông lượng | Chỉ số chất lượng (Latency / AUC / F1) | Kết luận (Giữ / Bỏ) |
```
