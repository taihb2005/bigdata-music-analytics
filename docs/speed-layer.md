# Speed layer (`stream/`)

Phần thời gian thực của hệ thống: Spark Structured Streaming đọc Kafka, cập nhật Redis (`redis-speed`) và HBase, API speed và gợi ý bài nghe tiếp. Cách bật toàn hệ thống: `README.md`. Kiến trúc chung: `docs/architecture.md`. Từng bước xử lý: `docs/stream-flow.md`. Gợi ý: `docs/recommendation-current.md`.

## Chạy

```powershell
docker compose --profile stream up -d --build      # kafka, redis-speed, hbase, stream-init, spark-speed-layer, speed-api
docker compose --profile stream logs -f spark-speed-layer speed-api
```

| Dịch vụ | Cổng host | Ghi chú |
|---|---|---|
| API speed (`speed-api`) | 8002 (`SPEED_API_HOST_PORT`) → 8000 | thống kê realtime, top-K, scrobble HBase, gợi ý |
| Redis của speed (`redis-speed`) | 6380 (`REDIS_SPEED_HOST_PORT`), `127.0.0.1` | Redis `redis` (6379) chỉ dành cho Celery |
| HBase Master, Thrift | 16010, 9090 | không mở REST 8080 |

Message của producer batch đã kèm metadata (thời lượng bài, tag), nên speed **không gọi Last.fm** cho chúng. Metadata worker/sink chỉ còn phục vụ event định dạng cũ nên mặc định không chạy (profile `legacy`).

## Gợi ý bài nghe tiếp (thời gian thực)

```bash
curl "localhost:8002/users/<username>/recommendations?k=10"     # tùy chọn: anchors=5, per_artist=2
```

Speed gợi ý dựa vào **những bài user vừa nghe** (`stream/processing/recommend_store.py`). Phần chính là thành phần thời gian thực; điểm ALS/BPR (train trên toàn bộ lịch sử Silver) chỉ dùng để xếp hạng lại:

- **Đồ thị "nghe cùng nhau"**, cập nhật ở mỗi micro-batch: hai bài cùng một user nghe cách nhau ≤ 30 phút (theo lúc nghe, nên event lệch thứ tự vẫn ghép đúng) được cộng một điểm. Mỗi bài giữ tối đa 50 láng giềng, mọi khóa có TTL 30 ngày.
- **Điểm** = 1.0·nghe-cùng + 0.3·cùng-nghệ-sĩ + 0.1·thịnh-hành-24h (xếp hạng lại bằng điểm BPR/ALS, `rerank_weight` 0.3), mỗi nguồn chuẩn hóa về [0, 1]; bài nghe gần nhất nặng ký nhất (bài trước đó ×0.5, rồi ×0.25...).
- Bỏ bài user vừa nghe, tối đa 2 bài mỗi nghệ sĩ, mỗi gợi ý kèm lý do (`reason`). User chưa có lịch sử thì trả bài đang thịnh hành.
- Khóa bài hát là `track_id` chung (`common/ids.py`), khớp với batch, để ghép điểm BPR/ALS.

Điểm ALS/BPR do **batch train** (DAG `music_gold_bpr_daily` 00:45, `music_speed_models_daily` 09:00 giờ VN) và
xuất lên `gold/recommendation/<als|bpr>/<epoch>/` trên MinIO của batch. Speed **tự kéo** bản mới nhất về
`redis-speed` (chỉ đọc MinIO, batch không cần cổng hay mật khẩu Redis của speed):

```bash
python -m stream.tools.pull_model_scores       # đặt lịch hằng ngày (máy speed: 09:30); TTL 7 ngày tính từ lúc batch train
python -m stream.tools.train_model_scores      # dự phòng: speed tự train từ Silver nếu batch ngừng xuất
```

Chi tiết: `docs/recommendation-current.md` mục 1.1.

Dữ liệu đã xử lý trước khi có phần gợi ý thì nạp bù (khử trùng theo `event_id`, chạy lại không đếm dôi):

```bash
python -m stream.tools.backfill_recs --file data/replay/bronze_team.jsonl --file data/producer/runs
```

## Đọc Kafka chung của nhóm (qua Tailscale)

Mặc định speed đọc Kafka trong compose này (`kafka:9094`). Muốn đọc Kafka chung, nơi producer batch của nhóm ghi vào, đặt trong `.env`:

```bash
SPEED_KAFKA_BOOTSTRAP=100.72.238.14:9092      # máy chạy Kafka chung, cần Tailscale
SPEED_CHECKPOINT=spark-speed-layer-v7-team    # BẮT BUỘC đổi khi đổi Kafka: offset hai Kafka khác nhau
STREAM_MAX_OFFSETS_PER_TRIGGER=10000           # đọc bù nhanh hơn (mặc định 2000)
```

Rồi tạo lại riêng Spark: `docker compose --profile stream up -d --no-deps spark-speed-layer`. Replay (`replay`, `replay-real`) cũng ghi vào Kafka này, vào topic `events.demo.lastfm` mà batch consumer không đọc.

Khi đọc Kafka chung, dùng profile `stream` trên máy speed. Nếu máy này cũng chạy Airflow, tạm dừng lịch `music_batch_hourly` bằng `docker compose exec airflow-scheduler airflow dags pause music_batch_hourly` để tránh hai máy cùng gọi Last.fm bằng một API key.

## Demo thời gian thực bằng dữ liệu thật

Producer batch lấy dữ liệu theo giờ, nên lượt nghe thật tới speed trễ 1–2 giờ (`docs/architecture.md`, mục 6 vấn đề 3). Để demo, phát lại **các lần chạy thật** mà producer đã lưu ở `data/producer/runs/`, với thời điểm dời về hiện tại:

```powershell
docker compose --profile replay run --rm replay-real                          # 5 event/giây
$env:REPLAY_RATE=20; docker compose --profile replay run --rm replay-real     # đổi tốc độ (đặt trên máy host, -e không có tác dụng)
```

`replay-real` phát **toàn bộ** các lần chạy (khoảng 56 nghìn lượt, từ tháng 7 tới 29/11) theo thứ tự lúc nghe, nên phải gửi gần hết mới tới đoạn "gần bây giờ". Như vậy cửa sổ 5 phút/1 giờ trống rất lâu. Để demo, dùng chế độ **live**: cắt N phút cuối ra file nhỏ (đọc nhanh, không phải đọc lại 689 MB), rồi gửi đúng nhịp lúc nghe thật, với lúc nghe = lúc gửi. 60 phút cuối có 3.693 lượt, khoảng 1 lượt/giây, và không lượt nào bị tính là đến muộn.

```powershell
python stream/producer/replay_scrobbles.py --file data/producer/runs --last-minutes 60 --save data/replay/demo_live.jsonl   # một lần, ~20 giây
docker run --rm --network music-net -v "${PWD}\data\replay:/app/replay:ro" -v "${PWD}\stream\producer:/app/stream/producer:ro" `
  music-stream:local python -u stream/producer/replay_scrobbles.py --bootstrap-servers kafka:9094 --file /app/replay/demo_live.jsonl --live   # --speed 2 để tua nhanh
```

Phải gửi qua mạng Docker (`kafka:9094`). Cổng 9092 trên host quảng bá địa chỉ Kafka của máy batch, nên client chạy ngoài Docker sẽ ghi nhầm sang Kafka bên đó. Mỗi lần phát lại tạo `event_id` mới, nên lượt nghe demo được cộng vào thống kê của user.

- Bài, nghệ sĩ, thời lượng, tag là dữ liệu thật; chỉ thời điểm nghe được dời (giữ khoảng cách giữa các lượt nghe), và `event_id` được tính lại theo công thức của producer.
- Các lần chạy chồng nhau được khử trùng theo `event_id` rồi phát theo thứ tự thời gian. Ghi vào `events.demo.lastfm`, nên không lẫn vào Bronze.
- Trong lúc phát, mở `/global/top?kind=tracks&window=5m` và `/users/<username>/analytics` để thấy số liệu đổi sau khoảng 10 giây (một micro-batch).
- Báo cáo nên ghi: speed xử lý trong khoảng 10 giây kể từ khi message vào Kafka; độ trễ đầu-cuối hiện do chu kỳ một giờ của producer quyết định; demo dùng replay dữ liệu thật với thời gian dời về hiện tại.

## Replay để demo và đo tải

Poll thật chỉ cho khoảng 1 event/giây hoặc ít hơn, không đủ để đo thông lượng. Dùng dữ liệu giả theo đúng schema "1.0" của producer batch (`source = demo`, kèm thời lượng bài và tag, `event_id` cùng công thức với producer):

```bash
python -m stream.tools.gen_sample_events --users 30 --events 3000 --days 14
REPLAY_RATE=200 docker compose --profile replay run --rm replay   # PowerShell: $env:REPLAY_RATE=200; docker compose ...
# Muốn top "5 phút / 1 giờ gần nhất" như đang chạy thật: dời cả log về hiện tại
docker compose --profile replay run --rm replay python stream/producer/replay_scrobbles.py   --bootstrap-servers kafka:9094 --file /app/dataset/sample/scrobbles.jsonl --rate 200 --shift-to-now
```

- Replay ghi vào **`events.demo.lastfm`** (mặc định, không lấy `KAFKA_TOPIC` của `.env`). Spark đọc topic này, batch consumer thì không, nên dữ liệu giả không lẫn vào tầng Bronze.
- Mặc định giữ nguyên thời điểm nghe và `ingested_at` trong file (độ trễ giả lập 30–400 giây), nên event không bị coi là đến muộn. `--shift-to-now` dời cả log (giữ độ trễ từng event) và tính lại `event_id`.
- Replay đặt `source=replay`, và Spark chỉ gửi yêu cầu metadata cho event `source=lastfm` (`--metadata-sources`), nên dữ liệu giả **không tốn request Last.fm**. Phát lại log thật muốn có metadata thì thêm `--source lastfm`.
- Trên Git Bash (Windows), thêm `MSYS_NO_PATHCONV=1` trước lệnh, nếu không đường dẫn `/app/...` sẽ bị đổi thành `C:/Program Files/Git/app/...`.

## Speed layer

Spark **chỉ đọc Kafka** (`events.bronze.lastfm`, `events.demo.lastfm`) rồi gọi `stream/processing/pipeline.py::process_events` cho từng partition. Message batch không có trường `user`, nên Spark lấy username từ `user_profile.name`. Không có watermark hay cửa sổ stateful của Spark. Thay vào đó:

- **Metadata có sẵn:** với message batch (`schema_version` = `"1.0"`), thời lượng bài và tag lấy thẳng từ message (`track_metadata`, `artist_metadata`), không gửi `metadata.request`.
- **Khử trùng** `event_id` (do producer tính) bằng Lua trên Redis (khóa có TTL `--dedupe-days`, mặc định 7 ngày); chạy lại micro-batch hay replay hai lần không đếm dôi. Phần gợi ý dùng chung khóa này (chỉ cập nhật khi event mới); `rec:seen:<event_id>` chỉ dùng khi nạp bù bằng `backfill_recs` / `evaluate_recs`.
- **Mọi khóa Redis đều có TTL** (thống kê toàn thời gian của user: `--user-ttl-days` 90, gia hạn mỗi lần nghe) và Redis chạy `noeviction`: đầy bộ nhớ thì báo lỗi ghi chứ không lặng lẽ xóa khóa khử trùng.
- Khóa user **không phân biệt hoa thường** (`Alice` = `alice`), khớp `fact_listen.user_id`.
- Khi khởi động, Spark so checkpoint với offset Kafka; nếu checkpoint đi trước (topic bị tạo lại) thì dừng và báo lỗi, thay vì bỏ qua message mới.
- **Thống kê theo user** (tổng và top bài/nghệ sĩ/album cộng dồn, summary theo ngày, 50 lượt gần nhất). Theo ngày chỉ giữ summary (lượt nghe, yêu thích, thời lượng) để ghi snapshot HBase; không giữ top theo ngày. Thành viên của top bài và album có dạng `nghệ sĩ - tên`, nên hai bài cùng tên của hai nghệ sĩ không bị gộp.
- **Top-K toàn cục** theo cửa sổ 5 phút và 1 giờ, tính theo **thời gian nghe** (không phải thời gian xử lý).
- **HBase** (tầng serving): `music_scrobble_events` (event thô), `fact_listen` (dòng phẳng khớp bảng trường nhóm đã chốt: `docs/fields.csv`), snapshot theo user/ngày (ghi một lần mỗi user mỗi partition, không ghi cho từng event) và các bảng metadata.
- Event đến muộn (> `--late-after-seconds`, mặc định 1800) được ghi thêm vào `music_late_events`. Với message batch, độ trễ tính từ `trigger_time` (lúc cửa sổ producer đóng), vì producer lấy trọn giờ trước nên tính từ lúc nghe thì event nào cũng trễ tới 1 giờ.

`event_id` lấy nguyên từ message của producer, không tính lại. Khóa thực thể (`t:`, `a:`, `al:`) tính bằng `common/ids.py`, dựa trên tên chuẩn hóa chứ không dựa MBID, để batch và stream ghép được theo cùng khóa (`docs/architecture.md` mục 3.3).

## API

```bash
curl "localhost:8002/users?q=abc&model=bpr&limit=50"        # danh sách user (nhiều lượt nghe trước); quét Redis ở nền, làm mới 10 phút/lần
curl "localhost:8002/users/<username>/recommendations?k=10"   # gợi ý bài nghe tiếp (rerank BPR/ALS)
curl "localhost:8002/users/<username>/analytics?top=10&recent=10"
curl "localhost:8002/users/<username>/trend?n=20"            # xu hướng N lượt nghe gần nhất
curl "localhost:8002/users/<username>/events?limit=20"       # từ HBase
curl "localhost:8002/global/top?kind=tracks&window=1h&k=10"  # kind: tracks, artists, albums; window: 5m, 15m, 1h, 6h, 24h
python stream/tools/show_user_analytics.py <username>        # bản dòng lệnh
```

Không truyền `end`, "bây giờ" là bucket mới nhất có dữ liệu (đúng khi replay dữ liệu cũ).

Thống kê của `/analytics` (summary, top bài/nghệ sĩ/album) là **cộng dồn gần đây**, không phải toàn thời gian: khóa của user bị xóa khi user không nghe 90 ngày. Response có `scope` để hiển thị đúng nhãn:

```json
"scope": {"label": "gần đây", "since": "2026-11-12T08:01:00+00:00", "until": "2026-12-02T09:10:00+00:00",
          "retention_days": 90, "description": "Cộng dồn từ 2026-11-12; bị xóa nếu user không nghe 90 ngày. Không phải số liệu toàn thời gian."}
```

`since` là lượt nghe sớm nhất speed còn giữ (tính theo lúc nghe). User có dữ liệu từ trước bản này thì `since` = `null` cho tới khi khóa hết hạn và được tạo lại; dashboard nên ghi "gần đây" mà không kèm ngày bắt đầu.

Top album toàn cục cần chạy phiên bản API và Spark mới; dữ liệu album được tích lũy từ lúc phiên bản này chạy, không hồi tố các event cũ.

## Giới hạn tốc độ và dung lượng của Last.fm (đọc trước khi chạy 500 user)

- **Tổng** request/giây tới Last.fm (producer + metadata worker) do `LASTFM_MAX_RPS` quyết định (mặc định 1.0), chia sẻ qua Redis. Gặp lỗi 29, cả hệ thống nghỉ 60 giây; lỗi 26/10 (key bị khóa/sai) thì dừng.
- Poll một vòng tất cả user cần ít nhất `số user ÷ LASTFM_MAX_RPS` giây. Vì vậy producer **chỉ poll user trạng thái `A`** (đang hoạt động, khoảng 406/500 user) và giãn lịch của user im lặng (60 giây → tối đa 900 giây). Muốn poll thêm: `--statuses A,?` hoặc `all`.
- **Con số thật:** 406 user ở 1 request/giây nghĩa là mỗi user được poll **khoảng 7 phút một lần trở lên** (worker còn dùng chung giới hạn), không phải 60 giây. Producer in cảnh báo này khi khởi động. Muốn độ trễ thấp hơn thì giảm số user.
- Điều khoản API của Last.fm giới hạn dữ liệu được lưu ở **100 MB** (cần xin phép bằng văn bản nếu muốn nhiều hơn; khi dùng cho học thuật nên liên hệ trước). Ước tính thô 500 user × ~147 lượt nghe/ngày ≈ 50–70 MB event mỗi ngày trong HBase. Vì vậy: metadata dùng chung giữa các user, **không lưu** `wiki`, `bio`, danh sách bài của album và tên thật (thêm `--store-long-text`, `--keep-realname` cho `metadata-sink` nếu thật sự cần), và nên thu nhỏ danh sách user khi chạy dài ngày.

## Producer

Producer chính là **producer batch** (`batch/bronze/producer/`, hướng dẫn: `docs/producer.md`). Nó ghi vào `events.bronze.lastfm` theo schema `batch/bronze/producer/schema.py`.

**Producer cũ của speed (ngừng dùng).** Nó vẫn còn trong repo, chạy được bằng `docker compose --profile legacy up scrobble-producer`, nhưng ghi vào `scrobble.raw` mà Spark không còn đọc. Không bật song song với producer batch: cả hai dùng chung API key Last.fm. Mô tả cũ: `stream/producer/produce_scrobbles.py` poll theo lịch từng user, chỉ lấy scrobble mới bằng tham số `from` (không lấy lại 50 bài gần nhất mỗi lần), gọi `user.getRecentTracks` với `extended=1` (để có `loved`). Lần chạy đầu chỉ lấy scrobble trong `--backfill-minutes` (mặc định 10) phút gần nhất, không đẩy ~25.000 event cũ. Nếu user có nhiều hơn `--max-pages` trang bài mới (ví dụ producer tắt lâu), producer lấy các trang **cũ nhất** trước và đọc tiếp ở lần poll sau, nên không bỏ sót bài nào. Checkpoint (event đã gửi và `last_uts`) nằm ở `dataset/state/<user>_seen.json`.

```bash
python stream/producer/produce_scrobbles.py --once --statuses A --limit 50   # chạy thử trên máy
```

## Metadata

Phần này chỉ áp dụng cho event định dạng cũ có `source=lastfm` (message batch đã kèm metadata). Mặc định artist, track, album là yêu cầu **dùng chung** (không truyền `username` cho Last.fm): cùng một bài do nhiều user nghe chỉ tốn một request. `userplaycount` theo từng user chỉ lấy khi chạy Spark với `--per-user-stats` (mỗi cặp user × mục một request, rất tốn). Lỗi tạm thời được thử lại có backoff, lỗi vĩnh viễn không thử lại, và lỗi 29 không bị đưa vào dead-letter. Yêu cầu vào dead-letter được ghi `failed` và **không bị gửi lại trong `--failure-backoff`** (mặc định 6 giờ) dù bài đó được nghe lại.

## Nâng cấp từ bản cũ

- Speed dùng Redis riêng `redis-speed` (volume `redis_speed_data`, cổng host 6380); Redis `redis` chỉ còn cho Celery của batch. Redis mới bắt đầu trống, nên checkpoint Spark đổi sang `spark-speed-layer-v6`: Spark đọc lại Kafka từ đầu để dựng lại realtime view (HBase ghi lại cùng row key, không sinh trùng). Khóa `analytics:v2:*` cũ trong Redis của batch không còn được đọc; không cần thì xóa tay.
- `metadata-worker` và `metadata-sink` chuyển sang profile `legacy`. Container cũ còn chạy thì gỡ: `docker compose --profile legacy rm -sf metadata-worker metadata-sink`.
- HBase: các bảng `fact_listen`, `music_scrobble_events`, `music_late_events`, `music_user_metrics_realtime` có TTL `HBASE_EVENT_TTL_DAYS` (mặc định 30 ngày). Bảng tạo mới tự có TTL; bảng đã có từ trước thì `stream-init` in ra lệnh `alter` để chạy một lần trong `hbase shell`.
- `gen_sample_events` sinh message schema "1.0" của batch; file `dataset/sample/scrobbles.jsonl` cũ (định dạng cũ) vẫn replay được, nên sinh lại để demo giống dữ liệu thật.
- (Bản trước) checkpoint `spark-speed-layer-v5` đổi topic sang `events.bronze.lastfm`, `events.demo.lastfm`. Checkpoint `v4` thuộc topic `scrobble.raw`, không dùng nữa.
- Replay ghi vào `events.demo.lastfm` thay cho `scrobble.raw`.

- Xóa khóa Redis cũ `analytics:user:*` (khóa mới có tiền tố `analytics:v2`, thành viên top đã đổi sang `nghệ sĩ - tên`).
- Khóa `analytics:v2:user:*` tạo bởi bản trước đợt 2 **không có TTL** và có thể viết hoa (`RU-SHUTNICK`), trong khi bản mới dùng chữ thường. Chúng không được đọc nữa và không tự hết hạn; nếu không cần thì xóa tay.
- (Bản trước) checkpoint `spark-speed-layer-v4`: Kafka bản trước nữa ghi log vào `/tmp` trong container (mất khi tạo lại), nên checkpoint v3 không còn khớp. Nay Kafka ghi vào volume (`KAFKA_LOG_DIRS`).
- HBase dùng volume mới `hbase_data_v2` cùng volume ZooKeeper `hbase_zk`. Volume cũ `hbase_data` bị kẹt "Master is initializing" nên được giữ nguyên, không dùng nữa (bản sao lưu: `dataset/state/backup/`). Không cần thì xóa: `docker volume rm bigdata-music-analytics_hbase_data`.
- Row key HBase theo user đổi sang chữ thường; id thực thể metadata đổi từ MBID sang tên chuẩn hóa, nên các dòng metadata cũ không còn được dùng.
- Bảng HBase `fact_listen` được `stream-init` và Spark tự tạo.
- Tạo `.env` từ `.env.example`; `redis/redis.conf` không còn cần cho Docker.
