# Hướng dẫn Mở rộng Multi-Node (Node 1 Live Server + Node 2 Windows) & Backup sang MinIO riêng

Tài liệu này hướng dẫn:
1. **Cập nhật máy Server chính (Node 1 — đang chạy thật)** mà **không mất dữ liệu** và **giữ nguyên nguồn data** (Last.fm API, Kafka chính, MinIO, Postgres, HBase, Redis).
2. **Khởi chạy các node mở rộng trên máy Windows (Node 2)** qua `docker-compose.node2.yml` (`kafka-2`, `airflow-worker-2`, `airflow-spark-worker-2`, `spark-speed-layer-2`, `api-2`, `speed-api-2`, `dashboard-2`).
3. **Vận hành Backup tự động** đẩy toàn bộ Data Lake, PostgreSQL, Redis, HBase lên một **MinIO Server khác**.
4. **Cơ chế Distributed Lock bằng Redis** (`common/locks.py`) thay thế `FileLock` cục bộ.

---

## 1. Cấu hình trên máy Server chính đang chạy thật (Node 1)

### Bước 1.1: Lấy `KAFKA_CLUSTER_ID` hiện tại của Kafka Node 1
Chạy lệnh sau trên Server Node 1 (trước khi sửa `.env`):
```bash
docker exec kafka_container grep cluster.id /var/lib/kafka/data/meta.properties
```
Ví dụ output: `cluster.id=MkU3OEVBNTcwNTJENDM2Qk` -> giữ nguyên chuỗi này cho `KAFKA_CLUSTER_ID` ở cả Node 1 và Node 2.

### Bước 1.2: Bổ sung biến vào `.env` trên Node 1
Tham khảo file mẫu [node1-server.env.example](file:///c:/Users/ADMIN/Desktop/MyProject/bigdata-music-analytics/docker/env/node1-server.env.example). Các biến quan trọng cần thêm/cập nhật vào `.env` đang có trên Server Node 1 (giữ nguyên toàn bộ password và `AIRFLOW_FERNET_KEY` hiện tại):

```dotenv
# IP Tailscale của Server Node 1 (kiểm tra bằng: tailscale ip -4)
NODE1_HOST=100.72.238.14
HOST_BIND_IP=100.72.238.14
REDIS_SPEED_BIND_IP=100.72.238.14

# Kafka mở KRaft controller (:9093) và quảng bá qua Tailscale
KAFKA_BIND_IP=0.0.0.0
KAFKA_EXTERNAL_HOST=100.72.238.14
KAFKA_EXTERNAL_PORT=9092
KAFKA_CONTROLLER_PORT=9093
KAFKA_INTER_BROKER_LISTENER=EXTERNAL
KAFKA_CLUSTER_ID=<cluster_id_lay_o_buoc_1_1>
KAFKA_REPLICATION_FACTOR=1

# Cổng Postgres mở cho worker Node 2 & backup
AIRFLOW_POSTGRES_PORT=5432
BPR_POSTGRES_PORT=5433

# Redis Distributed Lock (kèm fallback nếu offline)
LOCK_BACKEND=redis
LOCK_FALLBACK_TO_FILE=true
```

### Bước 1.3: Rolling update trên Server Node 1 (Không mất dữ liệu)
Pull code mới về Server Node 1 và chạy:
```bash
git pull
docker compose --profile all up -d --build
```
Các named volume (`batch_kafka_data`, `batch_minio_data`, `airflow_postgres_data`, `bpr_pgdata`, `hbase_data_v2`, `redis_data`, `redis_speed_data`) đều được giữ nguyên.

---

## 2. Khởi chạy các Node mở rộng trên máy Windows (Node 2)

### Bước 2.1: Tạo `.env` trên máy Windows
Copy file [node2-windows.env.example](file:///c:/Users/ADMIN/Desktop/MyProject/bigdata-music-analytics/docker/env/node2-windows.env.example) thành `.env` ở thư mục gốc trên máy Windows, rồi điền:
- `NODE1_HOST`: IP Tailscale của Server Node 1.
- `NODE2_HOST`: IP Tailscale của máy Windows (chạy `tailscale ip -4`).
- `KAFKA_CLUSTER_ID`: Phải **trùng tuyệt đối** với Bước 1.1.
- Các mật khẩu (`REDIS_PASSWORD`, `MINIO_ROOT_PASSWORD`, `AIRFLOW_POSTGRES_PASSWORD`, `BPR_POSTGRES_PASSWORD`, `AIRFLOW_FERNET_KEY`, `AIRFLOW_JWT_SECRET`, `AIRFLOW_API_SECRET_KEY`): **trùng với Node 1**.

### Bước 2.2: Khởi động stack mở rộng trên máy Windows
Từ thư mục gốc dự án trên máy Windows:

```powershell
# Mở rộng toàn bộ (Kafka Broker 2 + Airflow Workers + Spark Speed + Serving API/Dashboard)
docker compose -f docker-compose.node2.yml --profile all up -d --build

# Hoặc chỉ bật từng phần theo nhu cầu:
docker compose -f docker-compose.node2.yml --profile kafka up -d
docker compose -f docker-compose.node2.yml --profile batch up -d --build
docker compose -f docker-compose.node2.yml --profile stream up -d --build
docker compose -f docker-compose.node2.yml --profile serving up -d --build
```

### Bước 2.3: Kiểm tra Kafka Broker 2 & nhân bản Replication Factor lên 2
1. Kiểm tra trên Node 1 xem Broker 2 đã join KRaft cluster chưa:
   ```bash
   docker exec kafka_container /opt/kafka/bin/kafka-metadata-quorum.sh --bootstrap-server localhost:9094 describe --replication
   ```
2. Các topic mới sau khi đặt `KAFKA_REPLICATION_FACTOR=2` sẽ tự có 2 bản sao. Với các topic đã tạo trước đó (đang có replication=1), có thể tăng lên 2 bằng `kafka-reassign-partitions.sh`:
   ```bash
   # Tạo file reassign.json với 2 broker [1, 2] cho các partition của events.bronze.lastfm
   docker exec -i kafka_container /opt/kafka/bin/kafka-reassign-partitions.sh \
     --bootstrap-server localhost:9094 \
     --reassignment-json-file /tmp/reassign.json --execute
   ```

---

## 3. Cơ chế Backup sang MinIO Server khác

### Kiến trúc Backup (`scripts/backup.py`)
Script `scripts/backup.py` (và Airflow DAG `music_backup_daily` chạy lúc `02:00 UTC`) sao lưu 4 thành phần lên một MinIO server riêng (`BACKUP_MINIO_ENDPOINT`):
1. **MinIO Data Lake (`lake/<bucket>/...`):** Mirror tăng dần (bỏ qua object đã trùng `size` + `etag`) cho các bucket `bronze`, `silver`, `gold`, `quality`, `silver-demo`.
2. **PostgreSQL (`postgres/<YYYY-MM-DD>/...`):** Chạy `pg_dump -Fc` cho `airflow-postgres` và `bpr-postgres`.
3. **Redis (`redis/<YYYY-MM-DD>/...`):** Trigger `BGSAVE` và dump toàn bộ key của `redis` (Celery/Lock) và `redis-speed` ra `.jsonl.gz`.
4. **HBase (`hbase/<YYYY-MM-DD>/...`):** Scan và nén `.jsonl.gz` các bảng `music_user_metrics`, `fact_listen`, `music_scrobble_events`, `music_late_events`.
5. **Retention:** Tự động xóa snapshot của `postgres/`, `redis/`, `hbase/` cũ hơn `BACKUP_RETENTION_DAYS` (mặc định 14 ngày).

### Dựng Backup MinIO (tùy chọn trên Windows hoặc server khác) & Chạy thử
```powershell
# (Tùy chọn) Bật MinIO Backup riêng trên máy Windows ở cổng 29000 / Console 29001
docker compose -f docker-compose.node2.yml --profile backup-minio up -d

# Chạy thử không ghi dữ liệu (dry-run)
python -m scripts.backup --dry-run

# Chạy backup thật ngay lập tức qua Docker
docker compose -f docker-compose.node2.yml --profile backup run --rm backup-runner
```

---

## 4. Redis Distributed Lock (`common/locks.py`)
- Toàn bộ lock trong Producer (`batch/bronze/producer/pipeline.py`), Silver (`batch/silver/job.py`, `spark_job.py`, `__main__.py`, `batch/airflow_tasks.py`), và Embeddings (`batch/embeddings.py`) đều đi qua `common.locks.distributed_lock`.
- Khi `LOCK_BACKEND=redis` và có `REDIS_LOCK_URL`, worker trên cả Node 1 và Node 2 đều khóa tập trung tại key `music:lock:<name>` trên Redis Node 1 (có TTL chống deadlock khi worker crash).
- Trên Node 2 production, đặt `LOCK_FALLBACK_TO_FILE=false` để đảm bảo không bao giờ tự rơi về khóa cục bộ gây race condition. Trong môi trường dev/test offline, giữ `LOCK_FALLBACK_TO_FILE=true` (hoặc `LOCK_BACKEND=file`) để tự dùng `FileLock`.
