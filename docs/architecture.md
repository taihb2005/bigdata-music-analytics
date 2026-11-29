# Kiến trúc tổng quan và thỏa thuận tích hợp batch – speed

Cập nhật: 2026-11-27. Tài liệu này mô tả kiến trúc chung của project và những điểm nhóm batch và nhóm speed phải dùng giống nhau.

**Đã chốt:** producer của nhóm batch (`batch/bronze/producer/`) là **nguồn dữ liệu vào duy nhất**. Producer cũ của speed (`stream/producer/produce_scrobbles.py`) ngừng dùng cho dữ liệu thật. Trong compose, nó đã chuyển sang profile `legacy`, nên mặc định không chạy.

**Đã chốt:** mỗi layer trả lời một nhóm câu hỏi riêng, **không cộng số với nhau**:
- **Speed:** phân tích thời gian thực (đang nghe gì, top 5 phút → 24 giờ, hôm nay).
- **Batch:** phân tích theo ngày trong tuần (thói quen nghe theo `dow`, `hour`).

Vì vậy không cần mốc T để ghép hai view (mục 5). Mục 6 là các câu hỏi chưa có câu trả lời, mỗi câu kèm một phương án đề xuất; mục 7 có danh sách cần chốt theo thứ tự ưu tiên.

---

## 1. Tổng quan

Project theo kiến trúc **Lambda**:

- **Một nguồn vào:** producer → Kafka.
- **Hai nhánh xử lý song song:**
  - **Batch:** chậm, tính trên toàn bộ lịch sử. Phụ trách phân tích theo ngày trong tuần.
  - **Speed:** nhanh, chỉ tính phần dữ liệu mới. Phụ trách phân tích thời gian thực.
- **Tầng serving** trả kết quả của hai nhánh qua cùng một API, **song song** chứ không cộng số (mục 5).

```mermaid
flowchart LR
    LF[Last.fm API]

    subgraph ING[Ingestion - nhóm batch]
        BEAT[Celery Beat<br/>phút 0 mỗi giờ] --> WK[Celery Worker<br/>lấy scrobble + metadata<br/>chuẩn hóa, kiểm tra schema]
    end

    LF --> WK
    WK --> K[(Kafka<br/>events.bronze.lastfm<br/>events.bronze.dead-letter)]

    subgraph BATCH[Batch layer - nhóm batch]
        C[batch-consumer<br/>micro-batch theo partition] --> BR[(MinIO bucket bronze<br/>events/*.jsonl.gz)]
        BR --> SV[(Silver Delta Lake<br/>fact_listen, dim_*)]
        SV -.chưa có.-> SB[Batch job<br/>phân tích theo ngày trong tuần]
        SB -.chưa có.-> BV[(Batch view)]
    end

    subgraph SPEED[Speed layer - nhóm speed]
        SS[Spark Structured Streaming<br/>micro-batch 10s] --> RV[(Redis riêng của speed<br/>realtime view)]
        SS --> HB[(HBase<br/>fact_listen)]
    end

    DEMO[(Kafka<br/>events.demo.lastfm<br/>replay, dữ liệu giả)]
    K --> C
    K --> SS
    DEMO --> SS

    subgraph SERVE[Serving]
        API[API HTTP<br/>trả song song batch view và realtime view]
    end

    BV -.-> API
    RV --> API
    HB --> API
    API --> UI[Dashboard / demo]
```

Nét đứt là phần chưa làm hoặc phải sửa.

| Thành phần | Nhóm | Code (trên `main`) | Trạng thái |
|---|---|---|---|
| Producer: Celery Beat + Worker | batch | `batch/bronze/producer/`, `batch/scheduler/` | **Có.** Mỗi giờ lấy trọn giờ trước của từng user. |
| Kafka | chung | `docker/kafka.yml` | **Có.** Một broker cho cả project. |
| Consumer Kafka → MinIO Bronze | batch | `batch/bronze/consumer/`, `batch/datalake/` | **Có.** Mục 2, bước 4. |
| Silver | batch | `batch/silver/` | **Có.** Bronze → Silver trên Delta Lake. |
| Batch job, batch view (theo ngày trong tuần) | batch | — | **Chưa có.** Nhóm batch bổ sung mục 4.1. |
| Spark speed layer, Redis, HBase | speed | `stream/processing/`, `stream/storage/`, `stream/common/bronze_event.py` | **Có.** Đọc `events.bronze.lastfm` và `events.demo.lastfm`. |
| Metadata worker/sink của speed | speed | `stream/metadata/` | Chỉ phục vụ event định dạng cũ (message batch đã kèm metadata). Mặc định tắt (profile `legacy`). |
| API serving | speed (tạm) | `stream/api/server.py` | Có. Mới đọc dữ liệu của speed; cần thêm endpoint đọc batch view (mục 5). |
| Hạ tầng | chung | `docker-compose.yml` (gốc) gọi `docker/docker-compose.network.yml`, `docker/kafka.yml`, `batch/docker-compose.yml` | `docker compose config` chạy được. Mặc định 14 service; thêm `replay` (profile `replay`) và `scrobble-producer` (profile `legacy`) khi cần. |

---

## 2. Luồng dữ liệu

1. **Lập lịch.** Celery Beat chạy ở phút 0 mỗi giờ, tạo cho mỗi user trong `LASTFM_USERS` một task kèm `trigger_time` (Unix giây, UTC). Worker nhận task trễ hay phải chạy lại thì vẫn dùng đúng mốc này.
2. **Lấy dữ liệu.** Worker gọi `user.getRecentTracks` cho cửa sổ `[trigger_time − 3600, trigger_time)`. Với mỗi scrobble, worker gọi thêm `track.getInfo`, `artist.getInfo`, `album.getInfo`, rồi gộp thành **một event** và kiểm tra theo JSON Schema (`batch/bronze/producer/schema.py`).
3. **Ghi Kafka.**
   - Event hợp lệ vào topic `events.bronze.lastfm`. Event lỗi vào `events.bronze.dead-letter`, kèm lý do.
   - Key là username. Producer bật idempotence và `acks=all`.
   - Bản sao của mỗi lần chạy được lưu ở `data/producer/runs/` để gửi lại khi cần.
4. **Batch, tầng Bronze** (`batch/bronze/consumer/`):
   - Consumer group `batch-bronze-consumer`, commit offset thủ công.
   - Gom message theo từng partition thành file JSONL nén gzip. Ghi file khi đủ `BATCH_BUFFER_SIZE_BYTES` (mặc định 128 MB) hoặc hết `BATCH_FLUSH_INTERVAL_SECONDS` (compose đặt 60 giây, code mặc định 1800 giây).
   - Upload lên MinIO dưới dạng `.tmp`, rồi copy sang tên chính thức và xóa `.tmp`. **Chỉ sau đó** mới commit offset. Đây là at-least-once: có thể có bản ghi trùng, nên tầng Silver phải khử trùng theo `event_id`.
   - Đường dẫn object: `bronze/events/events_p{partition}_{offset_đầu}_{offset_cuối}_{unix_giây}.jsonl.gz`.
   - Message sai schema bị đưa vào DLQ. File `.tmp` bị bỏ dở quá 24 giờ thì tự dọn.
5. **Batch, Silver:** có (`batch/silver/`, Delta Lake). **Batch view theo ngày trong tuần:** chưa có (mục 4.1).
6. **Speed** (`stream/`):
   - Spark Structured Streaming đọc **cùng topic** với nhóm batch, cộng thêm `events.demo.lastfm`. Offset do checkpoint riêng quản lý (`spark-speed-layer-v6`), cứ 10 giây một micro-batch.
   - Username lấy từ `user_profile.name`. Thời lượng bài và tag lấy thẳng từ message, không gọi Last.fm.
   - Khử trùng theo `event_id` bằng Redis, cập nhật realtime view trên Redis, và ghi `fact_listen` vào HBase.
   - Dữ liệu giả (replay) ghi vào `events.demo.lastfm`. Batch consumer không đọc topic này, nên dữ liệu giả không lẫn vào Bronze.
7. **Serving.** Một API trả hai nhóm kết quả riêng: phân tích thời gian thực từ Redis/HBase của speed, và phân tích theo ngày trong tuần từ batch view (mục 5).

---

## 3. Hợp đồng dữ liệu (hai nhóm phải dùng giống nhau)

### 3.1. Kafka

| Mục | Giá trị hiện tại (`main`) |
|---|---|
| Broker | Một Kafka chung (`docker/kafka.yml`). Trong Docker network dùng `kafka:9094`, từ máy host dùng `localhost:9092`. |
| Image | `apache/kafka:latest`. **Nên ghim phiên bản** (ví dụ `apache/kafka:4.4.0`), vì `latest` có thể đổi giữa các máy. |
| Topic chính | `events.bronze.lastfm`, 3 partition |
| Topic lỗi | `events.bronze.dead-letter` (biến `DLQ_TOPIC` / `KAFKA_DLQ_TOPIC`) |
| Topic demo | `events.demo.lastfm`: producer batch chế độ `--demo` (`source = demo`) và replay của speed (`source = replay`). Speed đọc, batch consumer không đọc. |
| Key | username Last.fm |
| Value | một event JSON UTF-8 theo schema mục 3.2 |
| Consumer | Batch dùng group `batch-bronze-consumer`. Speed do Spark quản offset qua checkpoint `spark-speed-layer-v6`. Hai bên độc lập. |
| Lưu giữ (retention) | Chưa đặt, đang dùng mặc định của Kafka (7 ngày). Đủ nếu consumer batch không ngừng lâu hơn thế. |

### 3.2. Schema message

Code kiểm tra schema là `batch/bronze/producer/schema.py` (`schema_version = "1.0"`). Lệnh xuất JSON Schema:

```powershell
docker compose run --rm --no-deps app python -m batch.producer schema
```

`docs/schemas.md` đang ghi lệnh với `docker/compose.producer.yml`, nhưng file đó không có trên `main`. Cần sửa lại.

| Nhóm trường | Nội dung chính |
|---|---|
| Phần bao ngoài | `schema_version`, `event_id`, `source` (`lastfm`/`demo`), `trigger_time`, `ingested_at` (ISO 8601, UTC), `metadata_errors[]` |
| `scrobble_event` | `name`, `mbid`, `loved` (`"0"`/`"1"`), `date.uts` (chuỗi số, Unix giây), `artist{name,mbid}`, `album{name,mbid}`, `image[]` |
| `user_profile` | `name` (username), `country`, `playcount`, `registered`, … |
| `track_metadata` | `duration` (ms, dạng chuỗi), `listeners`, `playcount`, `userplaycount`, `toptags.tag[]`, `wiki` |
| `artist_metadata` | `stats.userplaycount`, `similar.artist[]`, `tags.tag[]`, `bio` |
| `album_metadata` | `playcount`, `userplaycount`, `tracks.track[]`, `wiki` |

Quy ước:
- Trường mà API không trả về để `null` hoặc danh sách rỗng, **không** tự điền 0.
- Các số liệu metadata là ảnh chụp tại lúc crawl, không phải giá trị tại lúc nghe.
- Đổi schema (thêm, bớt hay đổi kiểu trường) thì phải tăng `schema_version` và báo cho cả hai nhóm.

Consumer batch (`batch/bronze/consumer/dlq.py`) hiện chỉ kiểm tra lỏng: có `event_id` và có thông tin user/bài. Nó không kiểm tra theo JSON Schema đầy đủ.

### 3.3. Khóa

| Khóa | Công thức | Ai tính |
|---|---|---|
| `event_id` | `"lastfm:" + sha256(json([username.casefold(), uts, artist_name, track_name, album_name]))` | **Producer**, có sẵn trong message. Consumer **không tự tính lại**. |
| `user_id` | `username.strip().lower()` | Consumer |
| `track_id` | `"t:" + sha1(artist_norm ␟ track_norm)[:16]` | Consumer |
| `artist_id` | `"a:" + sha1(artist_norm)[:16]` | Consumer |
| `album_id` | `"al:" + sha1(artist_norm ␟ album_norm)[:16]` | Consumer |

- `*_norm = normalize_text(tên)`: chuẩn hóa NFKC, casefold, gộp khoảng trắng, giữ dấu tiếng Việt. Ký tự ␟ là `\x1f`.
- Code tham chiếu là `stream/common/ids.py`. Batch nên **import thẳng file này** hoặc bọc nó thành UDF, không tự viết lại. Đề xuất chuyển file này ra một thư mục trung lập (ví dụ `common/`) để batch không phụ thuộc vào `stream/`.
- Các khóa thực thể **không dùng MBID**, vì MBID lúc có lúc không với cùng một bài.
- Công thức `event_id` cũ của speed (`sha1(user_id, listened_at, track_id)[:32]`) **bỏ**. Từ giờ chỉ dùng `event_id` lấy từ message.

### 3.4. Thời gian

- Mọi timestamp lưu ở dạng **Unix giây UTC**. Celery cũng đã đặt `timezone="UTC"`.
- `listened_date`, `hour` tính theo **UTC**. `dow` theo ISO: 1 = Thứ hai … 7 = Chủ nhật.
- Muốn hiển thị theo giờ Việt Nam thì chuyển ở tầng hiển thị, không chuyển trong dữ liệu.

### 3.5. Ánh xạ message → `fact_listen`

Hai layer phải ra **cùng một dòng** `fact_listen` (danh sách trường trong `docs/fields.csv`) từ cùng một message:

| Trường `fact_listen` | Lấy từ |
|---|---|
| `event_id` | `event_id` |
| `user_id` | `lower(user_profile.name)` |
| `listened_at` | `int(scrobble_event.date.uts)` |
| `listened_date`, `dow`, `hour` | tính từ `listened_at`, theo UTC |
| `track_name` / `track_norm` / `track_id` / `track_mbid` | `scrobble_event.name`, chuẩn hóa, mục 3.3; MBID rỗng thì `null` |
| `artist_*` | `scrobble_event.artist.{name,mbid}` |
| `album_*` | `scrobble_event.album.{name,mbid}`; tên rỗng thì `album_id = null` |
| `loved` | `scrobble_event.loved == "1"` |
| `duration_ms` | `int(track_metadata.duration)`; `null` hoặc `"0"` thì `null` |
| `tags` | tối đa 5 `name` đầu trong `track_metadata.toptags.tag`; nếu rỗng thì lấy từ `artist_metadata.tags.tag` |
| `tag_source` | `"track"`, `"artist"`, hoặc `null` nếu không có tag |
| `crawled_at` | `ingested_at` chuyển sang Unix giây |

Hàm ánh xạ là `to_fact_listen` trong `stream/common/fact_listen.py`, đã làm đúng theo bảng trên. Test ở `tests/test_bronze_event.py`, dùng một message mẫu được kiểm tra bằng chính JSON Schema của batch. Batch nên dùng lại hàm này cho tầng Silver, hoặc ít nhất chạy cùng message mẫu đó để so kết quả.

---

## 4. Batch view và realtime view

### 4.1. Batch view (nhóm batch bổ sung)

Tầng Silver đã có code ở `batch/silver/` (ghi Delta Lake), nhưng mục này chưa cập nhật theo code đó. Cần ghi rõ:

- **Silver:**
  - Định dạng: Delta hay Iceberg (`docs/batch_pipeline.md` có nhắc cả hai).
  - Bucket và đường dẫn trên MinIO.
  - Cách phân vùng: đề xuất theo `listened_date`.
  - Khử trùng theo `event_id`.
- **Spark batch đọc Bronze thế nào.** Tên file Bronze chỉ có partition Kafka, offset và thời điểm ghi, **không** chia theo ngày. Nên mỗi lần chạy phải đọc lại toàn bộ, hoặc phải tự lưu danh sách file đã xử lý.
- **Batch tính ra những gì:** phân tích theo ngày trong tuần (đã chốt). Ví dụ: lượt nghe và thời lượng theo `dow`, theo `dow` × `hour`; top bài/nghệ sĩ/thể loại theo từng `dow`; so sánh ngày thường với cuối tuần. Ghi rõ danh sách chỉ số và tính trên khoảng thời gian nào (toàn bộ lịch sử hay N tuần gần nhất).
- **Batch view lưu ở đâu:** đề xuất HBase, bảng riêng có tiền tố `batch_` (ví dụ `batch_user_dow`, row key `user_id#dow`). Kèm row key, các cột và thời điểm tính (`computed_at`) để API trả kèm.
- **Lịch chạy** của batch.

### 4.2. Realtime view (speed, đã có)

| Dữ liệu | Nơi lưu | Thời gian giữ |
|---|---|---|
| Thống kê user theo ngày: lượt nghe, thời lượng, top bài/nghệ sĩ/album | Redis `analytics:v2:*` theo `listened_date` | 30 ngày |
| Thống kê cộng dồn của user (trong code gọi là "toàn thời gian") | Redis | 90 ngày từ lần nghe cuối, nên thực chất là "gần đây". Hiển thị với nhãn gần đây, không trình bày như số liệu dài hạn. |
| Danh sách lượt nghe gần nhất | Redis | giới hạn theo số lượng |
| Top-K toàn cục 5 phút → 24 giờ | Redis | theo cửa sổ |
| `fact_listen`, event thô, event đến muộn, snapshot theo ngày | HBase `fact_listen`, `music_scrobble_events`, `music_late_events`, `music_user_metrics_realtime` | TTL 30 ngày tính từ lúc ghi (`HBASE_EVENT_TTL_DAYS`), bằng thời gian giữ khóa theo ngày trên Redis. Lịch sử dài hạn nằm ở batch. |

---

## 5. Phân chia phân tích và serving

Hai layer trả lời hai nhóm câu hỏi khác nhau, nên **không ghép số**:

| | Speed (thời gian thực) | Batch (theo ngày trong tuần) |
|---|---|---|
| Câu hỏi | Đang nghe gì, vừa nghe gì; top bài/nghệ sĩ/album 5 phút → 24 giờ; hôm nay nghe bao nhiêu | Thói quen nghe theo thứ và giờ; mỗi thứ trong tuần hay nghe gì |
| Dữ liệu | Redis `redis-speed`, HBase `fact_listen` (30 ngày) | Batch view (mục 4.1), tính từ Silver |
| Độ tươi | Khoảng 10 giây sau khi message vào Kafka; độ trễ đầu-cuối 1–2 giờ do producer lấy theo giờ (mục 6 vấn đề 3), demo bằng replay dữ liệu thật | Theo lịch chạy của batch |
| Endpoint | `/users/<u>/analytics`, `/trend`, `/events`, `/global/top` (đã có) | Ví dụ `/users/<u>/weekly` (cần thêm) |

- **Không có mốc T.** Mốc T chỉ cần khi một con số được cộng từ cả hai layer (ví dụ tổng lượt nghe tới bây giờ). Không có chỉ số nào như vậy, nên không cần khóa watermark và không có nguy cơ đếm hai lần.
- **Serving vẫn có:** một API trả cả hai nhóm kết quả. Trong báo cáo ghi rõ đây là lựa chọn có chủ đích: mỗi layer phụ trách một nhóm câu hỏi, tầng serving trả song song.
- **Nếu sau này cần một chỉ số ghép** thì mới thêm mốc T: batch ghi ngày cuối đã tính xong vào `redis-speed`, API lấy batch view cho các ngày ≤ T cộng khóa ngày của speed cho các ngày > T.
- **Cần chốt:** batch view lưu ở đâu, định dạng ra sao (mục 4.1), và ai viết endpoint đọc batch view.

---

## 6. Vấn đề còn mở

| # | Vấn đề | Đề xuất |
|---|---|---|
| 1 | ~~**Vẫn có hai producer.**~~ **Đã xử lý:** `scrobble-producer` chuyển sang profile `legacy`, và Spark đã đọc `events.bronze.lastfm`. | Không bật profile `legacy` cùng lúc với producer batch. |
| 2 | ~~**Redis dùng chung db 0.**~~ **Đã xử lý:** speed dùng Redis riêng `redis-speed` (cổng host 6380), `redis` chỉ còn cho Celery. Trước đó: sau khi gộp compose chỉ còn một Redis. Celery dùng db 0 (broker) và db 1 (kết quả). Speed cũng dùng `redis://redis:6379/0`, với `maxmemory 512mb` + `noeviction`. Hàng đợi Celery và realtime view cùng nằm trong db 0, cùng chịu một giới hạn bộ nhớ. | Đổi speed sang db 2, hoặc tách hai instance Redis (một cho Celery, một cho realtime view). Tôi khuyên tách hai instance: Redis đầy thì speed báo lỗi ghi, nhưng Celery không bị kẹt theo. |
| 3 | **Độ trễ của speed 1–2 giờ.** **Chốt cho đợt báo cáo:** giữ producer theo giờ; demo thời gian thực bằng replay các lần chạy thật của producer (`replay-real`, dữ liệu trong `data/producer/runs/`, thời điểm dời về hiện tại). Producer chỉ lấy trọn giờ trước nó, nên một lượt nghe lúc 07:05 phải đến khoảng 08:00 mới vào Kafka; speed tự xử lý trong khoảng 10 giây. | Báo cáo ghi rõ: độ trễ xử lý của speed ~10 giây, độ trễ đầu-cuối do chu kỳ một giờ của producer, demo dùng replay dữ liệu thật. Sau báo cáo: rút cửa sổ producer xuống khoảng 5 phút (`batch/bronze/producer/window.py`, lịch trong `batch/scheduler/celery_app.py`), tính cùng vấn đề 5. |
| 4 | **Scrobble đến muộn bị bỏ sót.** Last.fm nhận scrobble muộn (nghe offline, client gửi sau), mà cửa sổ đã đóng thì không bao giờ lấy lại. | Mỗi lần chạy lấy chồng lên cửa sổ trước (ví dụ thêm 1 giờ về trước). Trùng lặp thì khử bằng `event_id` ở cả hai layer. |
| 5 | **Số request Last.fm.** Mỗi scrobble tốn khoảng 3 request metadata, kèm username, và cache chỉ sống trong một job. Với 406 user và 1 worker (`--concurrency=1`) ở mức 0,4 giây/request, một vòng có thể không xong trong một giờ. | Gọi metadata **không kèm username** (dùng chung giữa các user), cache giữa các job (Redis), mặc định không lưu `wiki`/`bio`/danh sách bài của album. Cần đo thực tế với đủ số user. |
| 6 | **File Bronze nhỏ.** Compose đặt `BATCH_FLUSH_INTERVAL_SECONDS=60`. Lượng dữ liệu theo giờ ít, nên mỗi phút một file chỉ vài KB, trái với mục tiêu 128–256 MB trong `docs/batch_pipeline.md`. | Để mặc định 1800 giây hoặc lâu hơn khi chạy thật. Dùng 60 giây chỉ cho demo. |
| 7 | **Cấu hình chưa ghim, cổng mở rộng:** Kafka `apache/kafka:latest`, MinIO dùng image cá nhân `taihb2005/minio:1.0.0` với mật khẩu mặc định ghi sẵn trong compose. Kafka (9092), MinIO (9000, 9001) và Redis (6379) mở ra mọi địa chỉ của máy, trong khi Kafka không có xác thực. Kafka cũng không còn giới hạn bộ nhớ như bản cũ của speed. | Ghim phiên bản Kafka (bản cũ của speed dùng `3.8.0`). Dùng image chính thức `minio/minio`. Bắt buộc đặt mật khẩu trong `.env`. Đổi cổng về `127.0.0.1:...` và đặt lại `mem_limit` cho Kafka. |
| 8 | **Gợi ý bài hát (ALS, BPR).** **Đã chốt:** batch train ALS/BPR và gợi ý theo giờ/ngày/tuần; speed gợi ý theo bài user vừa nghe. **Speed đã có** đồ thị "nghe cùng nhau" cập nhật mỗi micro-batch và `GET /users/<u>/recommendations` (`stream/processing/recommend_store.py`). | **Cần chốt với batch:** xuất item factors của BPR/ALS vào Gold (ví dụ `gold/recsys/<run>/item_factors.parquet`: `track_id`, `vector`, `model`, `trained_at`, kèm `_manifest.json`), dùng `track_id` chung. Speed cộng điểm mô hình vào cùng công thức (tham số `factor_scores`). |

---

## 7. Việc cần làm

### Nhóm speed

Đã xong:
- Spark đọc `events.bronze.lastfm` và `events.demo.lastfm` thay cho `scrobble.raw`, bootstrap `kafka:9094`, checkpoint `spark-speed-layer-v6`.
- Đọc user từ `user_profile.name`. Khử trùng theo `event_id` của message. Lấy `duration_ms` và `tags` từ message (mục 3.5), không gửi `metadata.request` cho message batch.
- `stream/common/fact_listen.py` làm theo mục 3.5. `event_id` không còn tính lại; công thức cũ trong `ids.py` chỉ còn cho producer cũ.
- "Đến muộn" với message batch tính từ `trigger_time`.
- `scrobble-producer` chuyển sang profile `legacy`. Replay ghi vào `events.demo.lastfm`.
- Test: `tests/test_bronze_event.py`.
- Redis riêng `redis-speed` cho speed (mục 6, vấn đề 2).
- `gen_sample_events` sinh message schema "1.0" của batch; replay dời thời gian và tính lại `event_id` theo công thức producer (`tests/test_sample_events.py`).
- Metadata worker/sink chuyển sang profile `legacy`.
- TTL 30 ngày cho các bảng HBase tăng theo thời gian (`tests/test_hbase_ttl.py`).

Còn lại:
- Endpoint đọc batch view theo ngày trong tuần (ví dụ `/users/<u>/weekly`), sau khi batch chốt nơi lưu và định dạng (mục 5).
- Hiển thị thống kê cộng dồn của user với nhãn "gần đây (90 ngày)" (mục 4.2).

### Nhóm batch

- Batch view phân tích theo ngày trong tuần (mục 4.1): danh sách chỉ số, nơi lưu, định dạng, lịch chạy. Cập nhật mục 4.1 theo code Silver đã có.
- Trả lời các vấn đề 3–7 ở mục 6. Sửa lệnh trong `docs/schemas.md`.

### Cần chốt giữa hai nhóm (theo thứ tự ưu tiên)

1. **Batch view** (mục 4.1 và 5): chỉ số theo ngày trong tuần, nơi lưu, định dạng, lịch chạy, và ai viết endpoint đọc.
2. **Độ trễ của producer** (mục 6, vấn đề 3): đã chốt tạm cho báo cáo (giữ theo giờ, demo bằng replay dữ liệu thật). Sau báo cáo mới rút cửa sổ.
3. **Scrobble đến muộn** (vấn đề 4): lấy chồng cửa sổ trước.
4. **Số request Last.fm** (vấn đề 5): đo một vòng với đủ số user; giảm user hoặc cache metadata nếu không kịp.
5. **Hạ tầng dùng chung** (vấn đề 7): ghim phiên bản Kafka, image MinIO chính thức, cổng `127.0.0.1`, retention của Kafka (speed chỉ dựng lại được realtime view từ dữ liệu Kafka còn giữ).

### Chung

- ~~Merge `batch-pipeline` vào `main`.~~ Đã xong.
- Một message mẫu (đã bỏ thông tin cá nhân) và một test ánh xạ `fact_listen` dùng chung cho cả hai nhóm.
