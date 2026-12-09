# Big Data Music Analytics (Kiến trúc Lambda)

Hệ thống phân tích thói quen và xu hướng nghe nhạc từ Last.fm theo kiến trúc **Lambda** (kết hợp **Batch Layer** và **Speed Layer** với tầng **Serving** thống nhất). Kiến trúc chi tiết và hợp đồng dữ liệu: `docs/architecture.md`.

Worker Gold dùng **Spark 3.5.6 + Delta 3.3.3** để đọc `fact_listen` và tổng hợp báo cáo. [Hướng dẫn chạy Gold với Spark](docs/spark_batch.md)

```text
Last.fm ── producer batch (Airflow, mỗi giờ) ──► Kafka events.bronze.lastfm ──► batch consumer → MinIO Bronze
                                                        │                                            │
                       replay ──► Kafka events.demo.lastfm                     Silver (Delta Lake)
                                                        │                                            │
                                Spark Structured Streaming (đọc cả hai topic)                Gold (Parquet trên MinIO)
                                                        │  process_events()                          │
              ┌─────────────────────────────────────────┴───────────────┐                            │
              ▼                                                         ▼                            ▼
   HBase: event thô, fact_listen,                        redis-speed: khử trùng event_id,            │
   snapshot theo user/ngày                               thống kê user, top-K 5 phút → 24 giờ        │
                                                                                                     ▼
                                                                                          API HTTP Batch Gold
                                                                                                     │
                                                                                          Dashboard Streamlit
```

---

## 1. Chuẩn bị môi trường

```powershell
Copy-Item .env.example .env
# Điền LASTFM_API_KEY, REDIS_PASSWORD, MINIO_ROOT_USER, MINIO_ROOT_PASSWORD, MINIO_ACCESS_KEY, MINIO_SECRET_KEY
```

| Dịch vụ | Biến cổng (`.env`) | Mặc định trên Host | Phạm vi lắng nghe |
| :--- | :--- | :--- | :--- |
| Dashboard (Streamlit) | `DASHBOARD_PORT` | `8501` | `${HOST_BIND_IP:-127.0.0.1}` |
| HTTP API | `API_PORT` | `8001` → `8000` | `${HOST_BIND_IP:-127.0.0.1}` |
| MinIO API, Console | `MINIO_API_PORT`, `MINIO_CONSOLE_PORT` | `9000`, `9001` | `${HOST_BIND_IP:-127.0.0.1}` |
| Kafka External | `KAFKA_EXTERNAL_PORT` | `9092` | `${HOST_BIND_IP:-127.0.0.1}` |
| Redis (broker của Airflow) | `REDIS_PORT` | `6379` (cần mật khẩu) | `${HOST_BIND_IP:-127.0.0.1}` |
| Redis của speed (`redis-speed`) | `REDIS_SPEED_HOST_PORT` | `6380` (cần mật khẩu) | `127.0.0.1` |
| Airflow | `AIRFLOW_PORT` | `8082` | Máy chạy batch |
| API speed (`speed-api`) | `SPEED_API_HOST_PORT` | `8002` → `8000` | `127.0.0.1` |
| HBase Master, Thrift | — | `16010`, `9090` | `${HOST_BIND_IP:-127.0.0.1}` |

---

## 2. Khởi động bằng Docker Compose

`docker-compose.yml` gốc nạp các file con trong `docker/compose/` (`infra.yml`, `batch.yml`, `scheduler.yml`, `stream.yml`, `serving.yml`) theo profile.

### A. Đọc kết quả Gold đã xuất qua API và Dashboard
```powershell
docker compose --profile gold up -d --build
docker compose --profile gold logs --tail 20 api
```
Để tính lại Gold từ Silver, dùng profile `batch` ở mục C.

### B. Chỉ bật luồng Stream (Speed Layer + API + Dashboard)
Khởi động `kafka`, `kafka-init`, `redis`, `redis-speed`, `hbase`, `stream-init`, `spark-speed-layer`, `speed-api`, `api`, `dashboard`:
```powershell
docker compose --profile stream up -d --build
docker compose --profile stream logs -f spark-speed-layer speed-api
```
Đọc Kafka chung của nhóm qua Tailscale (`SPEED_KAFKA_BOOTSTRAP`, `SPEED_CHECKPOINT`): xem `docs/speed-layer.md`.

### C. Chỉ bật luồng Batch (Ingestion → Bronze → Silver → Gold + Serving)
Airflow điều phối ingestion, Silver và Gold. Sau khi khởi động, bật DAG `music_batch_hourly` và `music_speed_models_daily` trong giao diện Airflow (mặc định cổng 8082).
Profile này khởi động Airflow, PostgreSQL, các worker và Ollama. Khi thiết lập từ `.env.example`, đặt mật khẩu quản trị, mật khẩu PostgreSQL, JWT secret và API secret riêng. Tạo giá trị cho `AIRFLOW_FERNET_KEY` bằng `python -c "import base64,secrets; print(base64.urlsafe_b64encode(secrets.token_bytes(32)).decode())"`.
```powershell
docker compose --profile batch up -d --build
```

Mở Airflow ở `http://localhost:8082` và đăng nhập bằng `AIRFLOW_ADMIN_USER` và `AIRFLOW_ADMIN_PASSWORD` trong `.env`. Bật DAG `music_batch_hourly` để tạo dữ liệu Silver và `music_gold_als_daily` nếu cần kết quả Spark ALS lúc 00:45 giờ Việt Nam. Hai DAG thay Celery Beat được bật khi tạo lần đầu.

DAG `music_gold_bpr_daily` tự bật khi tạo lần đầu và chạy lúc 00:45 giờ Việt Nam trên
`airflow-worker`. ALS chạy trên `airflow-spark-worker`. Để xuất BPR ngay, chọn
**Trigger DAG** cho `music_gold_bpr_daily`. Khi triển khai với file `.env` cũ, thêm
`MINIO_GOLD_BPR_PREFIX=user_recommendations_bpr`, `BPR_POSTGRES_HOST=bpr-postgres`
và đặt mật khẩu riêng cho `BPR_POSTGRES_PASSWORD` trước khi chạy Compose.

DAG đọc `fact_listen` từ Silver và train một mô hình BPR cho cả Gold và Speed. Với mỗi
người nghe, job xếp hạng các bài chưa nghe, ghi tối đa 10 bài đứng đầu vào bảng Delta
`gold/user_recommendations_bpr` và gửi tối đa `RECOMMENDATION_TOP_N` bài (mặc định 50)
cùng điểm BPR gốc sang Redis của Speed. Vector người dùng và bài hát được lưu trong
`bpr_user_factors` và `bpr_track_factors` của PostgreSQL, cùng `model_sha256` với bản Gold.
Nếu Redis lỗi sau khi Gold đã ghi xong, Airflow retry sẽ nạp lại điểm từ file Parquet của lần train đó.

Trên dashboard batch, chọn **Gợi ý bài hát**, chọn **ALS** hoặc **BPR** rồi nhập ID người nghe.
API tương ứng là `GET /batch/gold/recommendations/user_recommendations?algorithm=bpr&user_id=<id>`.
Bỏ `algorithm` để đọc ALS.

Ở phút 45 mỗi giờ, DAG `music_track_embeddings_hourly` chạy trên `airflow-worker`. Worker đọc
`dim_track` và `dim_artist` tại `SILVER_BASE_PATH`, lấy tên gốc và tối đa 5 tag của bài (dùng tag
của nghệ sĩ khi bài thiếu tag). Lần đầu có dữ liệu, Ollama tự tải `nomic-embed-text:v1.5`.
Các lần sau chỉ gửi lại bài có nội dung đầu vào thay đổi hoặc chưa có trong đầu ra.

Vector 768 chiều được lưu trên máy host ở `data/embeddings/nomic_v15/part-*.parquet`.
Mỗi dòng gồm `track_id`, `model`, `input_hash` (SHA-256 của văn bản UTF-8 gửi Ollama) và
`embedding`. Cache notebook cũ chỉ có ID và vector, có thể đã dùng thêm mô tả bài hát.
Lần chạy đầu của worker tạo bộ vector từ nội dung Silver hiện tại. Theo dõi tiến độ bằng
log của tác vụ `sync_track_embeddings` trong Airflow.

### D. Bật toàn bộ hệ thống Lambda (Batch + Stream + Gold + Serving)
```powershell
docker compose --profile all up -d --build
```

### E. Phát lại dữ liệu giả (`replay`) để demo và đo tải luồng Stream
`replay` ghi vào `events.demo.lastfm` (Spark đọc, `batch-consumer` không đọc nên dữ liệu giả không lẫn vào tầng Bronze):
```powershell
python -m stream.tools.gen_sample_events --users 30 --events 3000 --days 14
docker compose --profile replay run --rm -e REPLAY_RATE=200 replay

# Muốn dời mốc thời gian về hiện tại để xem top 5m / 1h:
docker compose --profile replay run --rm replay python stream/producer/replay_scrobbles.py `
  --bootstrap-servers kafka:9094 --file /app/dataset/sample/scrobbles.jsonl --rate 200 --shift-to-now
```

Demo thời gian thực bằng dữ liệu **thật** (các lần chạy producer đã lưu ở `data/producer/runs/`, thời điểm dời về hiện tại) và nạp lịch sử từ Bronze:
```powershell
docker compose --profile replay run --rm replay-real                 # 5 event/giây; đổi bằng $env:REPLAY_RATE
python -m stream.tools.fetch_bronze                                  # tải Bronze về data/replay/bronze_team.jsonl
docker compose --profile replay run --rm replay-bronze
```

*(Các dịch vụ cũ `scrobble-producer`, `metadata-worker`, `metadata-sink` được giữ dưới `--profile legacy`, mặc định không bật vì message của producer batch đã kèm sẵn metadata.)*

---

## 3. Truy cập Dashboard & HTTP API

* [Dashboard Batch Gold](http://localhost:8501) mở mục **Giờ và thứ trong tuần**, gồm 24 giờ UTC, bảy thứ và biểu đồ nhiệt 7 × 24. Mục **Ngày thường và cuối tuần** so sánh hai loại ngày. Bấm **Làm mới kết quả Gold** để đọc lần xuất hoàn tất mới nhất.
* **Endpoints của HTTP API (`http://localhost:8001`):**

```powershell
# Kiểm tra sức khỏe API
Invoke-RestMethod 'http://localhost:8001/health'

# Batch Gold: lấy manifest mới nhất và đọc bảng phân trang (limit 1..1000)
$gold = Invoke-RestMethod 'http://localhost:8001/batch/gold'
$page = Invoke-RestMethod "http://localhost:8001/batch/gold/weekday_hour_distribution?run_id=$($gold.run_id)&limit=168"
$page.rows
```

### Thể loại ưa thích

Chọn **Thể loại ưa thích** trên dashboard. Gold dùng `fact_listen.tags` của Silver (ưu tiên tag bài hát, sau đó dùng tag nghệ sĩ). Một lượt có ba tag hợp lệ đóng góp ⅓ lượt quy đổi cho mỗi tag. Dashboard hiển thị số lượt và số người có tag. Tỷ lệ thể loại của từng người dùng mẫu số là số lượt có tag của người đó. Các thống kê giờ và thứ ở màn hình chính vẫn tính toàn bộ lượt nghe.

| Bảng sau `/batch/gold/` | Cách đọc |
|---|---|
| `user_genre_top` | Top 10 tag của từng người. `pct` là phần trăm trên toàn bộ gu của người đó. `so_luot` đếm sự kiện mang tag, `luot_quy_doi` chia trọng số cho các tag. |
| `global_genre` | `share_pct_tb` là tỷ trọng trung bình trên tất cả người có tag, kể cả người có tỷ trọng 0 cho tag đang xét. Đọc cùng `so_user` để thấy có bao nhiêu người đóng góp. |
| `genre_diversity` | Entropy Shannon cơ số 2 trên toàn bộ tag, kèm số tag và tỷ lệ tag đứng đầu (0–1). Entropy bằng 0 khi chỉ nghe một tag. |
| `genre_by_hour`, `genre_by_weekday` | Tám tag đứng đầu toàn nhóm theo 24 giờ UTC hoặc bảy thứ UTC. Dashboard chuyển giữa lượt quy đổi và tỷ lệ trong tổng của tám tag ở từng hàng. Tỷ lệ để trống khi tổng hàng bằng 0. |
| `genre_similarity` | Cosine trên toàn bộ phân bố tag. Mỗi cặp có tag chung xuất hiện một lần. Hai người đều có hồ sơ nhưng không có tag chung có cosine bằng 0 và được lược khỏi bảng. Các tag phổ biến có thể làm điểm cao. |
| `genre_pairs` | Số sự kiện mang đồng thời hai tag khác nhau. Mỗi cạnh là một cặp tag không phân biệt thứ tự. |

Dùng `?user_id=...` để lọc thứ hạng, độ đa dạng hoặc các cặp của một người. Với `genre_similarity`, thêm `&peer=...` để xem một cặp cụ thể. Tất cả các bảng hỗ trợ `run_id`, `offset` và `limit`. Lần đầu chuyển từ DuckDB (Gold v3) sang Spark, worker xuất bản Gold v4 từ phiên bản Silver hiện có.

Nếu muốn chạy API hoặc Dashboard trực tiếp bằng Python trên máy local:
```powershell
pip install -r requirements/api.txt -r requirements/ui.txt
python -m api --port 8001
python -m streamlit run ui/app.py
```

### API speed và gợi ý bài nghe tiếp (`http://localhost:8002`)

Service `speed-api` (profile `stream`) đọc Redis của speed và HBase. Khi có request gợi ý, Speed mặc định trộn 70% điểm realtime với 30% điểm BPR đã chuẩn hóa. DAG `music_gold_bpr_daily` cập nhật BPR lúc 00:45 và `music_speed_models_daily` cập nhật ALS lúc 09:00 giờ Việt Nam.

```powershell
Invoke-RestMethod 'http://localhost:8002/users/<user>/analytics?top=10&recent=10'
Invoke-RestMethod 'http://localhost:8002/global/top?kind=tracks&window=1h&k=10'
Invoke-RestMethod 'http://localhost:8002/users/<user>/recommendations?k=10'      # rerank=bpr|als|none, rerank_weight=0.3
Invoke-RestMethod -Method Post -ContentType 'application/json' -Body '{"track_id": "t:..."}' `
  'http://localhost:8002/users/<user>/recommendations/click'
# Train BPR cho Gold và Speed
docker compose exec airflow-scheduler airflow dags trigger music_gold_bpr_daily
# Train ALS cho Speed
docker compose exec airflow-scheduler airflow dags trigger music_speed_models_daily
```

Chi tiết: `docs/speed-layer.md` (speed layer, replay, Kafka chung), `docs/recommendation-current.md` (công thức gợi ý, phạt, đánh giá).

---

## 4. Cấu trúc dự án

```text
common/              Hợp đồng dữ liệu dùng chung: ids, bronze_event, fact_listen, nạp .env (env.py)
batch/               Pipeline Batch: bronze (producer, consumer), silver (Delta Lake), gold (Spark/Parquet),
                     datalake (MinIO client), airflow_tasks (tác vụ Airflow)
airflow/dags/        Lịch batch, train mô hình và đồng bộ embedding
stream/              Pipeline Speed: processing (Spark & lõi pipeline), storage (Redis, HBase),
                     producer (replay & legacy), metadata (legacy), bootstrap, tools
api/                 Điểm khởi chạy API đọc kết quả Batch Gold từ MinIO
ui/                  Giao diện Streamlit Dashboard (ui/app.py)
docker/              Tập trung toàn bộ *.Dockerfile theo từng pipeline và các file docker/compose/*.yml
requirements/        Khai báo thư viện tách theo dịch vụ (common, batch, gold, stream, api, ui, dev)
docs/                Tài liệu kiến trúc (architecture.md, batch_pipeline.md, stream-flow.md, fields.csv...)
tests/               Bộ unit test và integration test cho cả Batch, Gold, Stream và Serving API
```

---

## 5. Kiểm thử

```powershell
pip install -r requirements/dev.txt
python -m unittest discover -s tests -t . -v

# Chạy thêm integration test Lua trên Redis thật (localhost:6380 db 15, bị xóa sạch):
docker compose --profile stream up -d redis-speed
python -m unittest tests.test_integration_redis -v
```
