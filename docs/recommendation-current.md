# Luồng Recommendation hiện tại

Hệ thống gợi ý là hybrid: **batch** train ALS/BPR trên toàn bộ lịch sử mỗi ngày; **speed** cập nhật đồ thị
"nghe cùng nhau" theo từng lượt nghe. API trộn hai nguồn, rồi giảm điểm các bài gợi ý user vừa bấm nghe.

**Ai train điểm ALS/BPR cho speed (chốt 09/12):** batch train (mục 1), speed **kéo** kết quả về Redis
(`python -m stream.tools.pull_model_scores`, mục 1.1). Một model dùng chung cho Gold và speed. Speed chỉ **đọc**
MinIO của batch; batch không ghi thẳng vào `redis-speed` (cổng chỉ mở cho máy speed), nên bước "nạp Redis" của
DAG bên batch không dùng cho máy speed ở máy khác. `stream/tools/train_model_scores.py` giữ làm dự phòng.

```text
BATCH (mỗi ngày)                               SPEED (mỗi micro-batch)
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

DAG `music_gold_bpr_daily` train BPR lúc 00:45 trên queue `default`. DAG
`music_speed_models_daily` train ALS lúc 09:00 trên queue `gold`. Cả hai dùng giờ Việt Nam.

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
5. Với BPR, lưu factors vào pgvector và ghi tối đa 10 bài đứng đầu của mỗi user cùng điểm BPR gốc
   vào bảng Delta `MINIO_GOLD_BPR_PREFIX`. Nạp Top-N vào Redis speed (TTL 7 ngày). Gold lưu
   đường dẫn Parquet của lần train để có thể nạp lại đúng điểm nếu bước Redis cần chạy lại.
6. Ghi metadata (tên bài, nghệ sĩ, album) cho các bài model gợi ý mà Redis speed **chưa có** (không ghi đè
   metadata realtime). Trước đây ~5% bài model gợi ý bị API bỏ qua vì thiếu metadata.

Kết quả lần chạy thật gần nhất (Silver của nhóm): 742k lượt nghe, 828 user × 355k bài, ALS 20 vòng + BPR 100
vòng, 41.400 dòng mỗi model, điền 2.693 metadata, tổng 63 giây.

### 1.1. Speed kéo điểm từ batch (cách đang dùng từ 09/12)

`stream/tools/pull_model_scores.py`: với mỗi model, tìm thư mục `gold/<RECOMMENDATION_GOLD_PREFIX>/<model>/<epoch>/`
mới nhất **đã có `_manifest.json`** (batch ghi manifest cuối cùng, nên có manifest là lần chạy đã xong), tải
`<model>_recommendations.parquet` (~0,5 MB), ghi metadata bài nếu file có cột `track/artist`, rồi thay toàn bộ
`rec:model:<model>:user:*` (`replace_all`). TTL = 7 ngày **tính từ `<epoch>`** (lúc batch train): batch ngừng
train thì điểm vẫn hết hạn đúng hẹn; lần chạy đã quá 7 ngày thì bỏ qua. Không nạp được model nào thì thoát mã 1.

```powershell
python -m stream.tools.pull_model_scores                  # cả ALS và BPR
python -m stream.tools.pull_model_scores --models bpr      # chỉ BPR
```

Máy speed chạy bằng Task Scheduler "Speed - pull ALS-BPR tu batch" lúc 09:30 hằng ngày (chạy bù khi máy bật lại; một lần lấy được cả BPR 00:45 và ALS 09:00 của cùng ngày),
gọi `data/scheduled/pull_model_scores.cmd`, log `data/logs/pull_model_scores.log`. Lần 09/12: ALS + BPR mỗi model
41.550 dòng, 831 user, ~35 s (chủ yếu là quét khóa cũ trong Redis).

### 1.2. Speed tự train (dự phòng, dùng tới 09/12)

`stream/tools/train_model_scores.py` làm bước 1–3, 5, 6 ở trên bằng đúng code của batch, bỏ bước 4 (không upload
Gold). Redis mặc định là `SPEED_REDIS_URL`, nếu không có thì `redis://<REDIS_SPEED_BIND_IP>:<REDIS_SPEED_HOST_PORT>/0`.

```powershell
python -m stream.tools.train_model_scores                 # cả ALS và BPR
python -m stream.tools.train_model_scores --models bpr     # chỉ BPR
```

Chạy hằng ngày bằng lịch của máy chạy speed (Task Scheduler / cron). Điểm có TTL 7 ngày, nên lỡ vài ngày vẫn còn
điểm cũ. Lần chạy 08/12/2026: 1,15 triệu lượt, 831 user × 510k bài, tải Silver qua Tailscale ~200 s, ALS 34 s,
BPR 28 s, 41.550 dòng mỗi model.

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
| `MINIO_GOLD_BUCKET` / `RECOMMENDATION_GOLD_PREFIX` | `gold` / `recommendation` | Nơi ghi artifact |
| `RECOMMENDATION_TOP_N` | `50` | Số bài gợi ý mỗi user |
| `RECOMMENDATION_FACTORS` | `64` | Số chiều latent |
| `RECOMMENDATION_ALS_ITERATIONS` | `20` | Số vòng ALS |
| `RECOMMENDATION_BPR_ITERATIONS` | `100` | Số vòng BPR |
| `RECOMMENDATION_REGULARIZATION` | `0.01` | Hệ số regularization |
| `RECOMMENDATION_BPR_LEARNING_RATE` | `0.01` | Learning rate của BPR (trước 04/12 là 0.05, xem mục 8.1) |
| `RECOMMENDATION_THREADS` | `4` | Số luồng CPU |
| `RECOMMENDATION_WEIGHT_MODE` | `log1p` | `log1p` hoặc `count` |
| `SPEED_REDIS_URL` | `redis://redis-speed:6379/0` | Redis của speed (xem mục 2) |
| `SPEED_REDIS_PASSWORD` | (trống → `REDIS_PASSWORD`) | Mật khẩu Redis speed nếu khác Redis batch |

Mọi tham số train đều đặt được riêng cho từng model bằng `RECOMMENDATION_<ALS|BPR>_<THAM_SỐ>` (ví dụ
`RECOMMENDATION_BPR_FACTORS`); biến riêng thắng biến chung `RECOMMENDATION_<THAM_SỐ>`, không có thì dùng
`DEFAULT_PARAMS` trong `batch/gold/recommendation/trainer.py` (hàm `model_params_from_env`, `evaluate_recs
--models` cũng dùng hàm này). Vì vậy `RECOMMENDATION_ITERATIONS` cũ vẫn có tác dụng nếu không đặt biến riêng.
(Trước đây compose luôn đặt biến này bằng 20 nên BPR chỉ chạy 20 vòng thay vì 100.) Biến mới chỉ cần thêm vào
`.env` của Airflow worker chạy model tương ứng.

## 2. Triển khai

Image Airflow (`docker/airflow.Dockerfile`) có `libgomp1`, `implicit`, `scipy` và module
`stream.processing.model_scores` để worker train trên CPU và ghi điểm vào Redis.

**Batch worker phải tới được Redis speed:**

- Batch và speed chạy chung một máy: mặc định `redis://redis-speed:6379/0` qua mạng `music-net`
  (`redis-speed` khai báo trong `docker/compose/infra.yml`, bật cùng profile `batch`).
- Artifact ghi vào bucket gold dưới prefix `RECOMMENDATION_GOLD_PREFIX` (mặc định `recommendation`), tách khỏi
  `MINIO_GOLD_PREFIX` (`batch_analysis`) của báo cáo Gold.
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
| `analytics:v2:rec:pop:24h` | ZSET | tổng 24 bucket giờ, Spark tính sẵn sau micro-batch (tối đa 1 lần/60 s) | 3 ngày |
| `analytics:v2:rec:track:<track>` | HASH | tên bài, nghệ sĩ, album, artist_id | 30 ngày |
| `analytics:v2:rec:model:{als,bpr}:user:<u>` | ZSET | Top-50 của model → điểm (`pull_model_scores`) | 7 ngày từ lúc batch train |
| `analytics:v2:rec:user:<u>:served` | ZSET | bài API vừa gợi ý → lúc gợi ý + hạng × 0,001 | 6 giờ |
| `analytics:v2:rec:user:<u>:penalty` | ZSET | bài gợi ý user đã bấm nghe → lúc bấm | 7 ngày |
| `analytics:v2:rec:user:<u>:skip` | ZSET | bài gợi ý bị bỏ qua → số lần | 3 ngày từ lần bỏ qua cuối |

## 4. Ứng viên realtime

Với 5 bài user nghe gần nhất (bài mới nhất trọng số 1, bài trước 0.5, rồi 0.25...):

| Nguồn | Trọng số | Nhãn `source` |
|---|---|---|
| Nghe cùng nhau (co-visitation, cùng user, cách ≤ 30 phút) | 1.0 | `co_listen` |
| Bài khác của cùng nghệ sĩ | 0.3 | `same_artist` |
| Thịnh hành 24 giờ qua | 0.1 | `trending` |

Bảng thịnh hành 24 giờ (`rec:pop:24h`) do Spark tính sau micro-batch có lượt nghe mới (`refresh_popular`), API
chỉ đọc. Trước đây API tự cộng 24 bucket khi cache hết hạn: 0,6 s lúc máy rảnh, 4–6 s khi máy quá tải, vượt
timeout 4 s của UI.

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

## 6. Phạt bài gợi ý: đã bấm nghe và bị bỏ qua

Mục tiêu: user đã nghe một bài từ danh sách gợi ý thì lần sau nhường chỗ cho bài khác, thay vì cứ gợi ý lại;
bài user thấy mà lướt qua thì giảm nhẹ (mục 6.1).

**Nhận biết "bấm nghe gợi ý"**, có hai đường, cùng ghi vào `rec:user:<u>:penalty`:

1. Tự động từ luồng scrobble: mỗi lần API trả gợi ý, các bài trong danh sách được ghi vào
   `rec:user:<u>:served` (6 giờ). Khi speed xử lý một lượt nghe mà bài đó nằm trong `served` và **lúc nghe**
   rơi vào `[lúc gợi ý − 5 phút, lúc gợi ý + 6 giờ]`, bài đó bị phạt. So theo lúc nghe nên dữ liệu cũ nạp lại
   hoặc replay không bị tính nhầm. Thêm `record=0` vào GET để không ghi `served` (ví dụ khi debug).
2. Giao diện báo trực tiếp khi user bấm (không phải chờ scrobble về từ Last.fm):

   ```text
   POST /users/<username>/recommendations/click
   {"track_id": "t:abacf142c3606612", "shown": ["t:…", "t:…", "t:abacf142c3606612", "…"]}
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

### 6.1. Phạt bài bị bỏ qua

User bấm nghe bài hạng 4 nghĩa là đã thấy 3 bài đứng trên mà không chọn: 3 bài đó bị tính **bỏ qua** một lần
(`rec:user:<u>:skip`). Danh sách đứng trên lấy từ `shown` (UI gửi danh sách đang hiển thị khi bấm) hoặc, nếu
không có, từ thứ hạng đã ghi trong `served` (cả khi lượt nghe về qua scrobble). Bài được bấm không có trong
`shown` thì không tính bỏ qua bài nào. Chỉ tính bài đứng TRÊN: bài đứng dưới có thể user chưa kịp xem.

Điểm nhân `0.85^(số lần bỏ qua)`, không thấp hơn `0.4`: bỏ qua 1 lần còn 85%, 3 lần 61%, từ 6 lần trở đi 40%.
Nhẹ hơn phạt bấm nghe vì bỏ qua không chắc là không thích. Đếm tự xóa sau 3 ngày không bị bỏ qua thêm. Bài
có thêm trường `skip_penalty` (ví dụ `0.15`); `POST .../click` trả `skipped` (các bài bị tính bỏ qua).
Hằng số: `SKIP_DECAY`, `SKIP_FLOOR`, `SKIP_TTL`. `apply_penalties=False` tắt cả hai loại phạt.

## 7. API

```text
GET /users/<username>/recommendations?k=10
    &rerank=bpr|als|none     (mặc định bpr)
    &rerank_weight=0..1      (mặc định 0.3)
    &anchors=5&per_artist=2
    &record=0                (không ghi danh sách đã gợi ý)

POST /users/<username>/recommendations/click   {"track_id": "t:...", "shown": ["t:...", ...]}   (shown: tùy chọn)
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
- Thước đo này chỉ chấm "bài nghe ngay tiếp theo". Thước đo dài hạn (`--horizon-days`, `--long-k`) ở mục 8.1.

### 8.1. Thước đo dài hạn và dò tham số ALS/BPR (03/12/2026)

**Giới hạn dữ liệu:** `bronze_team.jsonl` chỉ phủ **3,6 ngày** lượt nghe (23/11 16:00 → 27/11 07:00 UTC). Với
mốc cắt 80% (26/11 19:00) chỉ còn 12 giờ phía sau, nên thước đo 7 ngày không chấm được lượt nào. Mục này dùng
**mốc cắt 50% (24/11 17:00) và horizon 1 ngày**. Muốn đo đúng 7 ngày cần dữ liệu dài hơn 2 tuần.

**Gợi ý đầy đủ** (`evaluate_recs --models --train-ratio 0.5 --horizon-days 1`, 1.500 lượt chấm bài kế tiếp, 593
lượt chấm dài hạn; kết quả ở `data/eval/recs_long.json`):

| Cách | Hit@10 | MRR@10 | Hit@50 1 ngày | Recall@50 1 ngày |
|---|---|---|---|---|
| Realtime (co-listen + cùng nghệ sĩ + trending) | 5.4% | 0.037 | 36.6% | 4.7% |
| Chỉ co-listen | 5.4% | 0.036 | 28.0% | 4.4% |
| Rerank ALS, w = 0.3 | 5.3% | 0.035 | 37.1% | 4.4% |
| **Rerank BPR, w = 0.3 (mặc định)** | 5.3% | 0.035 | 35.4% | 3.9% |
| Rerank ALS, w = 0.5 | 4.4% | 0.025 | 35.4% | 4.0% |
| Rerank BPR, w = 0.5 | 4.1% | 0.026 | 33.4% | 3.3% |
| Rerank ALS, w = 0.7 | 0.5% | 0.002 | 33.6% | 3.5% |
| Realtime + model (`rerank=none`) | 3.3% | 0.019 | 30.2% | 2.9% |
| Chỉ ALS | 0.1% | 0.000 | 28.0% | 1.9% |
| Chỉ BPR | 0.3% | 0.001 | 22.8% | 1.3% |
| Chỉ trending | 0.1% | 0.000 | 5.9% | 0.2% |

Sai số chuẩn của Hit@50 với 593 lượt khoảng ±2 điểm %.

- Ngay cả ở thước đo "gu" trong 1 ngày, **model không làm realtime tốt hơn**: rerank w = 0.3 ngang realtime,
  tăng `w` thì kém đi. **Giữ `w = 0.3`.** Lý do khả dĩ: phần realtime đã có "cùng nghệ sĩ" và co-listen bao
  quát gu gần đây; model chỉ thấy dữ liệu tới lúc train.
- ALS nhỉnh hơn BPR ở mọi `w` (Hit@50 37,1% so với 35,4%, recall 4,4% so với 3,9%). Từng cặp nằm trong sai
  số, nhưng cùng chiều với lượt dò tham số bên dưới.

**Dò tham số model thuần** (`stream/tools/sweep_models.py --train-ratio 0.5 --horizon-days 1`): train trên phần
trước mốc cắt (776 user × 84.714 bài), chấm top-50 của model trên các bài user nghe trong 1 ngày sau mà chưa nghe
trước đó và model biết: 238 user, 879 lượt. Có thêm 3.663 lượt nghe bài hoàn toàn mới, không model nào gợi ý được.
Kết quả: `data/eval/sweep_als.json`, `data/eval/sweep_bpr.json`.

| Cấu hình | Hit@50 | Recall@50 |
|---|---|---|
| Phổ biến (baseline) | 10,1% | 0,034 |
| ALS 16 chiều, reg 0,01 | 16,0% | 0,067 |
| ALS 32 chiều, reg 0,01 | 17,6% | 0,075 |
| **ALS 64 chiều, reg 0,01 (mặc định)** | **18,9%** | **0,080** |
| ALS 128 chiều, reg 10 | 21,4% | 0,088 |
| BPR 16 chiều, reg 0,1, lr 0,05 | 8,8% | 0,030 |
| BPR 64 chiều, reg 0,1, lr 0,01 | 12,2% | 0,042 |
| BPR 64 chiều, reg 0,01, lr 0,05, 100 vòng (mặc định cũ) | 13,0% | 0,041 |
| **BPR 64 chiều, reg 0,01, lr 0,01, 100 vòng (mặc định từ 04/12)** | **18,1%** | **0,061** |
| BPR 128 chiều, reg 0,01, lr 0,01, 100 vòng | 20,2% | 0,078 |

Sai số chuẩn của Hit@50 với 238 user khoảng ±2,5 điểm %. Một lượt dò thử với mốc cắt 80% (12 giờ phía sau,
552 user) cho cùng thứ tự.

- **Không có dấu hiệu overfit.** Train AUC 99,9% chỉ phản ánh ma trận rất thưa. Giảm số chiều hoặc tăng
  regularization đều làm kết quả trên dữ liệu giữ lại **kém đi** hoặc không đổi.
- **ALS: giữ mặc định.** 128 chiều/reg 10 nhỉnh hơn, nhưng nằm trong sai số.
- **BPR: learning rate 0,05 quá cao → đã hạ mặc định xuống 0,01 (04/12).** Recall 0,041 → 0,061 (mốc cắt
  50%); ở mốc cắt 80% hai mức ngang nhau. Thêm 128 chiều lên 0,078: `RECOMMENDATION_BPR_FACTORS=128` (chưa đặt
  làm mặc định, train lâu hơn). Lợi ích sau rerank nhỏ vì w = 0.3.
- ALS tốt hơn BPR ở cả model thuần lẫn sau rerank, nhưng chênh lệch sau rerank nằm trong sai số; nhóm **giữ
  `rerank=bpr`** làm mặc định của API (quyết định 04/12).

```powershell
python -m stream.tools.sweep_models --file data/replay/bronze_team.jsonl --train-ratio 0.5 --horizon-days 1
python -m stream.tools.evaluate_recs --file data/replay/bronze_team.jsonl --models --max-evals 1500 `
  --train-ratio 0.5 --horizon-days 1 --out data/eval/recs_long.json      # ~45 phút
```

## 9. Chạy và kiểm tra

```powershell
# Toàn bộ stack
docker compose --profile all up -d --build

# Chạy thêm một lượt train và kiểm tra trạng thái trong Airflow
docker compose exec airflow-scheduler airflow dags trigger music_gold_bpr_daily
docker compose exec airflow-scheduler airflow dags list-runs music_gold_bpr_daily
docker compose exec airflow-scheduler airflow dags trigger music_speed_models_daily
docker compose exec airflow-scheduler airflow dags list-runs music_speed_models_daily

# Gọi API
curl "http://localhost:8002/users/<user>/recommendations?k=10"
curl -X POST -H "Content-Type: application/json" -d '{\"track_id\": \"t:...\"}' `
  "http://localhost:8002/users/<user>/recommendations/click"

# Đánh giá (db 14 riêng của redis-speed, không đụng dữ liệu API)
python -m stream.tools.evaluate_recs --file data/replay/bronze_team.jsonl --models --max-evals 1500
```

Test: `python -m pytest tests -q` (gợi ý: `tests/test_recommend.py`, train: `tests/test_recommendation_training.py`).

## 10. Còn lại

- Phạt tính theo từng bài, chưa phạt cả nghệ sĩ. "Bỏ qua" chỉ tính khi user bấm một bài khác trong danh sách;
  user đóng danh sách mà không bấm gì thì không tính.
- Trên Windows gọi API bằng `127.0.0.1` thay vì `localhost`: `localhost` thử IPv6 `::1` trước, cổng API chỉ mở
  IPv4 nên mỗi request mất thêm ~2 s.
- Danh sách `served` chỉ ghi khi gọi qua API; client gọi thẳng `recommend()` trong Python không ghi.
