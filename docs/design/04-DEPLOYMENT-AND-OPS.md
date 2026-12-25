# 04. Thiết kế Triển khai, Mở rộng, Chịu lỗi & Giám sát

> Đặc tả kiến trúc hạ tầng và vận hành đáp ứng `SYS-05`, `NFR-01`, `NFR-03`, `NFR-04`, `NFR-07`, `NFR-08`.

---

## 1. Kiến trúc Triển khai Hai Giai đoạn

Nguyên tắc thiết kế hạ tầng là **phân tách Compute phi trạng thái** (*Spark Workers, Trino*) khỏi **Storage có trạng thái** (*HDFS, Kafka, Cassandra* gắn volume bền vững) nhằm cho phép co giãn và thay thế tầng tính toán tức thì.

```mermaid
flowchart TB
    subgraph P1["Giai đoạn 1: Docker Compose (Môi trường hoàn thiện & kiểm thử chính)"]
        DC_NET["Bridge Network (lambda-net)"]
        DC_ST["Stateful Containers + Volumes<br/>(HDFS NN+2DN | Kafka x3 + ZK | Cassandra x1..3)"]
        DC_CP["Scalable Compute<br/>(Spark Master + N Workers --scale 1..4 | Trino | Superset)"]
        DC_ST <--> DC_NET <--> DC_CP
    end

    subgraph P2["Giai đoạn 2: Kubernetes Multi-Node (kind / Minikube)"]
        K_ST["StatefulSets + Headless Services + PVC<br/>(PodAntiAffinity rải đều các node)"]
        K_CP["Deployments + HPA (2..6 Spark Workers)<br/>+ CronJob Batch + NodePort Ingress"]
    end

    P1 -.->|"Chuẩn hóa cấu hình qua Env / ConfigMap"| P2
```

- **Giai đoạn 1 (Docker Compose):** Dùng cho phát triển, kiểm chứng toàn tuyến với full dataset và đo đạc Scalability/Fault-tolerance. Dịch vụ `spark-worker` không khóa `container_name` hay host port để mở rộng ngang `1 → 2 → 4` trực tiếp; cụm Cassandra 3 node bật linh hoạt qua profile HA.
- **Giai đoạn 2 (Kubernetes):** Di trú nguyên khối sang cụm `kind` 4 node (`1 control-plane + 3 workers`) hoặc Minikube với `StatefulSet` giữ danh tính DNS cố định và `HorizontalPodAutoscaler` tự động co giãn theo CPU.

---

## 2. Mô hình Mở rộng Ngang (Scalability Design)

- **Cơ chế:** Mở rộng theo chiều ngang bằng cách bổ sung `spark-worker` container/pod (mỗi worker giữ cấu hình cố định `2 cores / 3 GB RAM` ở mốc Baseline), giữ nguyên các cụm lưu trữ HDFS/Cassandra.
- **Giới hạn lý thuyết & Các điểm nghẽn cần theo dõi:**
  - *Định luật Amdahl:* Phần khởi tạo SparkContext, thu thập metrics về Driver và ghi các bảng tổng hợp nhỏ là tuần tự nên hệ số tăng tốc (*speedup*) luôn nhỏ hơn số worker danh nghĩa.
  - *Tỷ lệ Partition / Cores:* Để khai thác hết `N` workers mới mở rộng, số `shuffle.partitions` và số partition đọc từ HDFS phải lớn hơn hoặc bằng `2–3×` tổng số cores.
  - *Data Skew:* Phân bố tai nạn thực tế lệch mạnh về các bang lớn (CA, FL, TX); khi scale worker, các task thuộc bang lớn có thể trở thành nút cổ chai (*straggler tasks*).

---

## 3. Ma trận Chế độ Lỗi & Chịu lỗi (Fault-Tolerance Design)

Hệ thống loại bỏ điểm lỗi đơn lẻ (*SPOF*) với mục tiêu **`RPO = 0`** đối với dữ liệu đã xác nhận thông qua 3 lớp bảo vệ: *Dữ liệu gốc bất biến trên HDFS*, *Nhân bản `RF=2`*, và *Phục hồi qua Checkpoint / DAG Lineage*.

| Kịch bản sự cố (mất 1 node/container) | Cơ chế tự động bảo vệ | Tác động dữ liệu & Khả năng phục hồi (RPO / RTO) |
|---|---|---|
| **Mất 1/3 Kafka Broker** | `RF=2`, `min.insync.replicas=2`; Controller bầu lại Leader partition từ tập ISR; Producer `acks=all` tự retry. | **RPO = 0**; độ trễ tăng thoáng qua vài giây trong lúc chuyển Leader. |
| **Mất 1 HDFS DataNode** | `dfs.replication=2` bảo toàn mọi block trên DataNode còn lại; NameNode chuyển hướng luồng đọc. | **RPO = 0**; đọc Bronze/Silver Parquet vẫn thông suốt. |
| **Mất 1 Spark Worker giữa Job** | Master phát hiện timeout heartbeat; *DAG lineage* cho phép tính lại các partition bị mất trên worker sống sót. Streaming khôi phục từ HDFS checkpoint. | Không mất dữ liệu kết quả; thời gian hoàn thành job tăng nhẹ do chạy lại task bị mất. |
| **Mất 1/3 Cassandra Node (HA)** | Kiến trúc *Masterless Ring*, `RF=2`, `LOCAL_ONE`: điều phối đọc/ghi sang bản sao sống và đồng bộ bù qua *Hinted Handoff / Read Repair*. | **RPO = 0**; truy vấn đọc/ghi từ Spark và Trino không bị gián đoạn. |

---

## 4. Kiến trúc Giám sát & Quan sát (Observability)

- **Phân tích Thực thi Spark (Spark History Server):** Lưu toàn bộ event logs giúp kiểm tra timeline từng stage, thời gian GC, lượng shuffle read/write và phát hiện *data skew* khi chạy tập full 7.7M dòng.
- **Metrics Hệ thống (Prometheus + Grafana):** Thu thập chỉ số thời gian thực từ Spark Master/Applications (`/metrics/prometheus`), kết hợp `docker stats` / `kubectl top` trong các kịch bản benchmark.
- **Kiểm chứng Tối ưu (Execution Plans):** Mỗi lần chạy Batch xuất Physical Execution Plans (`PartitionFilters`, `BroadcastHashJoin`, `SortMergeJoin`) làm bằng chứng kỹ thuật cho thiết kế.
