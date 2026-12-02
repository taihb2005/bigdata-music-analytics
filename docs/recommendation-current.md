# Luồng Recommendation hiện tại

Branch áp dụng: `feat/recommendation`

Hệ thống gợi ý là hybrid: **batch** train ALS/BPR trên toàn bộ lịch sử mỗi ngày; **speed** cập nhật đồ thị
"nghe cùng nhau" theo từng lượt nghe. API trộn hai nguồn, rồi giảm điểm các bài gợi ý user vừa bấm nghe.

```text
BATCH (mỗi ngày 02:00 UTC)                     SPEED (mỗi micro-batch)
Silver fact_listen (Delta trên MinIO)          Kafka: lượt nghe mới
        │ đọc thẳng Delta, chỉ cột cần                 │
        ▼                                              ▼
Ma trận user × track (log1p)                   Redis speed: session, co-listen,
        │                                      same-artist, trending, metadata bài
        ▼                                              │
Train ALS + BPR (implicit, CPU)                        │  nghe đúng bài vừa gợi ý
        │                                              │  → ghi "phạt" bài đó
        ├─► Gold: s3://gold/recommendation/<model>/<run>/
        └─► Redis speed: Top-50 điểm mỗi user + metadata bài còn thiếu
                                │                      │
                                ▼                      ▼
                API GET /users/<u>/recommendations
                ứng viên realtime ∪ Top-N của model → trộn theo rerank_weight
                → nhân hệ số phạt → giới hạn mỗi nghệ sĩ → top-k
                → ghi lại danh sách đã gợi ý (để nhận ra lượt "bấm nghe")
```

## 1. Batch: train ALS/BPR

Task Celery `batch.recommendation.train_models` (queue `silver_cleaning`, Beat chạy 02:00 UTC hằng ngày):

1. Đọc **bản hiện hành** của bảng Delta `s3://silver/fact_listen` thẳng qua S3 (`deltalake`), chỉ các cột
   `user_id, track_id, track_name, artist_name, album_name, artist_id, listened_at`. Delta log quyết định file
   nào còn hiệu lực, nên không tải file đã bị thay thế. Nếu đọc thẳng lỗi thì dự phòng bằng cách tải cả thư
   mục về đĩa như cũ.
2. Gom số lượt nghe theo `(user_id, track_id)` bằng pyarrow, trọng số `log1p(play_count)`, dựng ma trận sparse
   `user × track` (kết quả y hệt bản cũ dùng dict nhưng nhanh hơn ~7 lần: 2 s so với 14 s trên 742k lượt).
3. Train ALS và BPR bằng `implicit` (CPU). Top-N cho mỗi user bỏ các bài user đã nghe trong lịch sử
   (`filter_already_liked_items`).
4. Ghi artifact vào Gold: `s3://gold/recommendation/<model>/<epoch>/` gồm `<model>_recommendations.parquet`,
   `user_mapping.json`, `track_mapping.json`, `_manifest.json`.
5. Nạp Top-N vào Redis speed (thay hẳn lần chạy trước, TTL 7 ngày).
6. Ghi metadata (tên bài, nghệ sĩ, album) cho các bài model gợi ý mà Redis speed **chưa có** (không ghi đè
   metadata realtime). Trước đây ~5% bài model gợi ý bị API bỏ qua vì thiếu metadata.

Kết quả lần chạy thật gần nhất (Silver của nhóm): 742k lượt nghe, 828 user × 355k bài, ALS 20 vòng + BPR 100
vòng, 41.400 dòng mỗi model, điền 2.693 metadata, tổng 63 giây.

Train thủ công từ Delta local:

```powershell
python -m batch.gold.recommendation --input data/delta/silver/fact_listen `
  --output data/gold/recommendation/bpr --model bpr --iterations 100 --top-n 50 --threads 4
```

### Biến môi trường

| Biến | Mặc định | Ý nghĩa |
|---|---|---|
| `SILVER_PUSH_MINIO` | `false` | Phải là `true` thì Silver mới được đẩy lên MinIO (task train đọc từ đó) |
| `MINIO_SILVER_BUCKET` / `MINIO_RECOMMENDATION_PREFIX` | `silver` / `fact_listen` | Bảng Silver đầu vào |
| `MINIO_GOLD_BUCKET` / `MINIO_GOLD_PREFIX` | `gold` / `recommendation` | Nơi ghi artifact |
| `RECOMMENDATION_TOP_N` | `50` | Số bài gợi ý mỗi user |
| `RECOMMENDATION_FACTORS` | `64` | Số chiều latent |
| `RECOMMENDATION_ALS_ITERATIONS` | `20` | Số vòng ALS |
| `RECOMMENDATION_BPR_ITERATIONS` | `100` | Số vòng BPR |
| `RECOMMENDATION_THREADS` | `4` | Số luồng CPU |
| `RECOMMENDATION_WEIGHT_MODE` | `log1p` | `log1p` hoặc `count` |
| `SPEED_REDIS_URL` | `redis://redis-speed:6379/0` | Redis của speed (xem mục 2) |
| `SPEED_REDIS_PASSWORD` | (trống → `REDIS_PASSWORD`) | Mật khẩu Redis speed nếu khác Redis batch |

`RECOMMENDATION_ITERATIONS` cũ vẫn được đọc nếu không đặt biến riêng cho từng model. (Trước đây compose luôn
đặt biến này bằng 20 nên BPR chỉ chạy 20 vòng thay vì 100.)

## 2. Triển khai

**Image batch** (`docker/batch.Dockerfile`) cần:

- `libgomp1`: thiếu thì `implicit` không import được trên `python:3.12-slim`.
- `ENV PYTHONPATH=/app`: Celery chỉ thêm thư mục làm việc vào `sys.path` lúc nạp app rồi gỡ ra; task import
  `stream.processing.model_scores` lúc chạy nên thiếu biến này sẽ báo `No module named 'stream'`.
- `implicit`, `scipy` trong `requirements/batch.txt` (`interactions.py` import trực tiếp).

**Batch worker phải tới được Redis speed:**

- Batch và speed chạy chung một máy: mặc định `redis://redis-speed:6379/0` qua mạng `music-net`
  (`redis-speed` khai báo trong `docker/compose/infra.yml`, bật cùng profile `batch`).
- Artifact ghi vào bucket gold dưới prefix `RECOMMENDATION_GOLD_PREFIX` (mặc định `recommendation`), tách khỏi
  `MINIO_GOLD_PREFIX` (`batch_analysis`) của gold-worker.
- Khác máy (qua Tailscale):
  - Máy speed: đặt `REDIS_SPEED_BIND_IP=<ip-tailscale-máy-speed>` trong `.env` (`tailscale ip -4`), rồi tạo lại
    `redis-speed`: `docker compose --profile stream up -d redis-speed`. Mặc định cổng chỉ mở ở `127.0.0.1`.
    Không dùng `0.0.0.0`: cổng sẽ lộ ra cả wifi chung (Redis chỉ có mật khẩu bảo vệ).
  - Máy batch: `SPEED_REDIS_URL=redis://<ip-tailscale-máy-speed>:6380/0` (cổng `REDIS_SPEED_HOST_PORT`) và
    `SPEED_REDIS_PASSWORD` = `REDIS_PASSWORD` của máy speed nếu hai máy khác mật khẩu.
  - Kiểm tra từ máy batch: `redis-cli -h <ip-tailscale-máy-speed> -p 6380 -a <mật-khẩu> ping` → `PONG`.

## 3. Dữ liệu trên Redis speed

| Khóa | Kiểu | Nội dung | TTL |
|---|---|---|---|
| `analytics:v2:rec:user:<u>:session` | ZSET | 50 bài user nghe gần nhất → lúc nghe | 30 ngày |
| `analytics:v2:rec:co:<track>` | ZSET | bài hay được nghe cùng (cách ≤ 30 phút) → số lần | 30 ngày |
| `analytics:v2:rec:artist:<artist>` | ZSET | bài của nghệ sĩ → lượt nghe | 30 ngày |
| `analytics:v2:rec:pop:<giờ>` | ZSET | lượt nghe theo giờ (cho "trending 24 giờ") | 3 ngày |
| `analytics:v2:rec:track:<track>` | HASH | tên bài, nghệ sĩ, album, artist_id | 30 ngày |
| `analytics:v2:rec:model:{als,bpr}:user:<u>` | ZSET | Top-50 của model → điểm (batch nạp) | 7 ngày |
| `analytics:v2:rec:user:<u>:served` | ZSET | bài API vừa gợi ý → lúc gợi ý | 6 giờ |
| `analytics:v2:rec:user:<u>:penalty` | ZSET | bài gợi ý user đã bấm nghe → lúc bấm | 7 ngày |

## 4. Ứng viên realtime

Với 5 bài user nghe gần nhất (bài mới nhất trọng số 1, bài trước 0.5, rồi 0.25...):

| Nguồn | Trọng số | Nhãn `source` |
|---|---|---|
| Nghe cùng nhau (co-visitation, cùng user, cách ≤ 30 phút) | 1.0 | `co_listen` |
| Bài khác của cùng nghệ sĩ | 0.3 | `same_artist` |
| Thịnh hành 24 giờ qua | 0.1 | `trending` |

Mỗi nguồn chuẩn hóa về `0..1` trước khi cộng. Luôn bỏ 50 bài user vừa nghe. Lấy tối đa
`max(5·k, 50)` ứng viên tốt nhất.

## 5. Trộn với model (rerank)

Mặc định `rerank=bpr`, `rerank_weight=0.3` (chọn bằng đánh giá ở mục 8):

```text
tập ứng viên = top realtime ∪ Top-N của BPR (bỏ bài vừa nghe)
điểm = (1 − w) × realtime_chuẩn_hóa + w × BPR_chuẩn_hóa
```

- Bài chỉ có ở model vẫn được xét, nên gợi ý offline mạnh không bị mất chỉ vì chưa có trong đồ thị realtime.
- Model được chọn chưa có điểm cho user (chưa train, hết hạn) thì **dùng model còn lại**; không có cả hai thì
  chỉ còn realtime. Trường `rerank_model` trong kết quả cho biết model thực sự đã dùng (`null` nếu không có).
- Nhãn `source`: `bpr_rerank`/`als_rerank` khi phần điểm model (`w × model`) lớn hơn phần realtime
  (`(1 − w) × realtime`); ngược lại giữ nhãn realtime (`co_listen`, `same_artist`, `trending`).
- Khi bật rerank, điểm model **không** cộng thêm vào điểm realtime nữa (trước đây bị tính hai lần).

`rerank=none`: không có bước trộn; điểm ALS và BPR (mỗi model chuẩn hóa riêng rồi lấy trung bình) được cộng
vào điểm realtime như một nguồn thứ tư, trọng số 1.0, nhãn `model`.

Mặc định cũ là `w = 0.7`: phần realtime đóng góp tối đa 0.3 trong khi bài đứng đầu của model đã được 0.7,
nên thứ hạng do BPR quyết định (gần như mọi bài mang nhãn `bpr_rerank`) và chất lượng đoán bài nghe tiếp giảm
mạnh (mục 8).

## 6. Phạt bài gợi ý đã bấm nghe

Mục tiêu: user đã nghe một bài từ danh sách gợi ý thì lần sau nhường chỗ cho bài khác, thay vì cứ gợi ý lại.

**Nhận biết "bấm nghe gợi ý"**, có hai đường, cùng ghi vào `rec:user:<u>:penalty`:

1. Tự động từ luồng scrobble: mỗi lần API trả gợi ý, các bài trong danh sách được ghi vào
   `rec:user:<u>:served` (6 giờ). Khi speed xử lý một lượt nghe mà bài đó nằm trong `served` và **lúc nghe**
   rơi vào `[lúc gợi ý − 5 phút, lúc gợi ý + 6 giờ]`, bài đó bị phạt. So theo lúc nghe nên dữ liệu cũ nạp lại
   hoặc replay không bị tính nhầm. Thêm `record=0` vào GET để không ghi `served` (ví dụ khi debug).
2. Giao diện báo trực tiếp khi user bấm (không phải chờ scrobble về từ Last.fm):

   ```text
   POST /users/<username>/recommendations/click
   {"track_id": "t:abacf142c3606612"}
   ```

**Cách phạt:** điểm cuối của bài bị nhân với

```text
1 − 0.8 × 0.5^(thời gian từ lúc bấm / 24 giờ)
```

Vừa bấm: còn 20% điểm. Sau 1 ngày: 60%. Sau 3 ngày: 90%. Sau 7 ngày: xóa khỏi danh sách phạt. Bấm lại thì
tính lại từ đầu. Bài bị phạt có thêm trường `penalty` (phần điểm bị trừ, ví dụ `0.8`). Các hằng số nằm ở đầu
`stream/processing/recommend_store.py` (`PENALTY_STRENGTH`, `PENALTY_HALF_LIFE`, `PENALTY_MAX_AGE`,
`SERVED_WINDOW`).

Lưu ý: bài nằm trong 50 bài user nghe gần nhất vẫn bị **loại hẳn** như trước. Phạt có tác dụng (1) ngay sau
khi bấm, trước khi scrobble về, và (2) sau khi bài đã ra khỏi 50 bài gần nhất mà model vẫn còn gợi ý nó.

## 7. API

```text
GET /users/<username>/recommendations?k=10
    &rerank=bpr|als|none     (mặc định bpr)
    &rerank_weight=0..1      (mặc định 0.3)
    &anchors=5&per_artist=2
    &record=0                (không ghi danh sách đã gợi ý)

POST /users/<username>/recommendations/click   {"track_id": "t:..."}
```

Ví dụ kết quả:

```json
{
  "username": "hictorvugo",
  "based_on": [{"track_id": "t:14a0…", "track": "Sozinho no Touge", "artist": "YUNG BUDA", "played_at": 1795759113}],
  "items": [
    {"track_id": "t:…", "track": "Run Your Mouth", "artist": "The Marías", "album": null,
     "score": 0.6959, "source": "bpr_rerank", "reason": "xếp hạng lại bằng BPR"},
    {"track_id": "t:…", "track": "Circles", "artist": "Pierce the Veil", "album": null,
     "score": 0.14, "source": "bpr_rerank", "reason": "xếp hạng lại bằng BPR", "penalty": 0.8}
  ],
  "rerank_model": "bpr",
  "generated_at": 1796136600
}
```

User chưa có lịch sử nhận bài thịnh hành (`trending`).

## 8. Đánh giá và chọn `rerank_weight`

Công cụ: `stream/tools/evaluate_recs.py --models`. Đánh giá **prequential** trên
`data/replay/bronze_team.jsonl` (260.296 lượt nghe của nhóm):

1. 80% lượt nghe đầu (theo thời gian) nạp vào trạng thái realtime, đồng thời train ALS/BPR **chỉ trên phần
   này** (802 user × 127.539 bài) rồi nạp vào Redis như batch hằng ngày. Không để dữ liệu tương lai lọt vào.
2. 20% sau (từ 26/11/2026): trước mỗi lượt nghe, hỏi top-10 bằng trạng thái hiện có, xem bài user thật sự
   nghe tiếp có nằm trong đó không; rồi mới nạp lượt nghe đó. Chấm 1.500 lượt (bỏ lượt nghe lại bài trong
   50 bài gần nhất, vì gợi ý luôn loại các bài đó).

| Cách | Hit@5 | Hit@10 | MRR@10 |
|---|---|---|---|
| Chỉ co-listen | 8.1% | 9.5% | 0.056 |
| Realtime (co-listen + cùng nghệ sĩ + trending), không model | 7.9% | 9.3% | 0.056 |
| **Rerank BPR, w = 0.3 (mặc định mới)** | 7.4% | 8.9% | 0.053 |
| Rerank ALS, w = 0.3 | 7.5% | 8.9% | 0.053 |
| Rerank ALS, w = 0.5 | 6.0% | 7.1% | 0.034 |
| Rerank BPR, w = 0.5 | 5.6% | 6.2% | 0.035 |
| Realtime + ALS/BPR cộng vào điểm (`rerank=none`) | 4.7% | 5.5% | 0.030 |
| Rerank ALS, w = 0.7 | 1.1% | 1.3% | 0.004 |
| Rerank BPR, w = 0.7 (mặc định cũ) | 0.3% | 0.6% | 0.003 |
| Chỉ ALS | 0.3% | 0.4% | 0.002 |
| Chỉ BPR | 0.1% | 0.3% | 0.000 |
| Chỉ trending | 0.1% | 0.1% | 0.000 |

Kết luận:

- Mặc định cũ (`rerank=bpr`, `w = 0.7`) đoán bài nghe tiếp **kém hơn realtime ~15 lần**. Model càng nặng ký
  càng tệ: ALS/BPR học "gu" dài hạn, còn bài user nghe tiếp phụ thuộc mạnh vào bài vừa nghe (co-listen).
- Đã đổi mặc định sang **`w = 0.3`** (`DEFAULT_RERANK_WEIGHT` trong `recommend_store.py`): ngang realtime
  trong sai số (±0,75 điểm % với 1.500 lượt chấm), vẫn giữ model để lấp chỗ trống khi realtime ít ứng viên
  (user mới nghe bài lạ, đồ thị co-listen thưa).
- `rerank=none` (cộng điểm model trọng số 1.0 vào điểm realtime) cũng làm giảm gần một nửa Hit@10; nếu dùng
  chế độ này nên hạ `W_FACTOR`.
- Thước đo này chỉ chấm "bài nghe ngay tiếp theo". Giá trị của model nằm ở khám phá dài hạn, cần thước đo
  khác (ví dụ Hit@50 trên các bài user nghe trong 7 ngày sau) trước khi tăng lại `w`. BPR đạt train AUC 99,9%
  với 64 chiều cho ~800 user, nhiều khả năng overfit: nên thử giảm `RECOMMENDATION_FACTORS` hoặc tăng
  regularization rồi đánh giá lại.

Chạy lại (khoảng 20 phút, dùng db 14 riêng của `redis-speed`, kết quả ở `data/eval/recs_models.json`):

```powershell
python -m stream.tools.evaluate_recs --file data/replay/bronze_team.jsonl --models --max-evals 1500 `
  --out data/eval/recs_models.json
```

## 9. Chạy và kiểm tra

```powershell
# Toàn bộ stack
docker compose --profile all up -d --build

# Train ngay, không chờ 02:00
docker compose exec celery-silver-worker celery -A batch.scheduler.celery_app call batch.recommendation.train_models
docker compose logs -f celery-silver-worker

# Gọi API
curl "http://localhost:8002/users/<user>/recommendations?k=10"
curl -X POST -H "Content-Type: application/json" -d '{\"track_id\": \"t:...\"}' `
  "http://localhost:8002/users/<user>/recommendations/click"

# Đánh giá (db 14 riêng của redis-speed, không đụng dữ liệu API)
python -m stream.tools.evaluate_recs --file data/replay/bronze_team.jsonl --models --max-evals 1500
```

Test: `python -m pytest tests -q` (gợi ý: `tests/test_recommend.py`, train: `tests/test_recommendation_training.py`).

## 10. Còn lại

- Phạt hiện tính theo từng bài; chưa phạt "bỏ qua" (gợi ý mà user không nghe) và chưa phạt cả nghệ sĩ.
- Danh sách `served` chỉ ghi khi gọi qua API; client gọi thẳng `recommend()` trong Python không ghi.
