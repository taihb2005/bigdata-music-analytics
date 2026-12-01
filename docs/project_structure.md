# Cấu trúc thư mục và Mục đích các thành phần

Tài liệu này mô tả chi tiết cây thư mục của dự án **Big Data Music Analytics** (kiến trúc Lambda phân tích dữ liệu nghe nhạc Last.fm), chức năng của từng module và mối liên hệ giữa các tệp cấu hình.

---

## 1. Sơ đồ tổng quan cây thư mục

```text
bigdata-music-analytics/
├── batch/                      # Nhánh Batch Layer (Ingestion -> Bronze -> Silver -> Gold)
│   ├── bronze/                 # Thu thập từ Last.fm (Producer) & ghi thô xuống MinIO (Consumer)
│   ├── silver/                 # Làm sạch, kiểm định chất lượng & ghi bảng hình sao Delta Lake
│   ├── gold/                   # Tổng hợp phân tích thói quen nghe nhạc (Worker, API & UI riêng)
│   ├── datalake/               # Client giao tiếp MinIO / S3 & lưu trữ giả lập phục vụ kiểm thử
│   ├── scheduler/              # Lập lịch tự động hàng giờ bằng Celery Beat & Celery Workers
│   ├── common/                 # Cấu hình dùng chung, chuẩn hóa văn bản & sinh khóa cho Batch
│   ├── crawl.py                # Entrypoint CLI chạy nhanh công cụ crawler Last.fm
│   ├── Dockerfile              # Image Docker cho toàn bộ dịch vụ Ingestion, Bronze & Silver
│   ├── docker-compose.yml      # Cấu hình các dịch vụ Docker của nhánh Batch & hạ tầng MinIO
│   └── requirements.txt        # Thư viện Python của nhánh Batch (Producer, Consumer, Silver)
│
├── stream/                     # Nhánh Speed Layer / Realtime Streaming
│   ├── bootstrap/              # Khởi tạo bảng HBase & topic Kafka trước khi chạy stream
│   ├── common/                 # Đọc sự kiện Bronze, sinh khóa, ánh xạ fact_listen, Last.fm client
│   ├── processing/             # Spark Structured Streaming, lõi xử lý sự kiện & Lua Redis
│   ├── storage/                # Đọc/ghi HBase (tầng lưu trữ) & đọc thống kê nóng từ Redis
│   ├── api/                    # HTTP REST API chỉ đọc phục vụ thống kê trực tuyến (Stream)
│   ├── producer/               # Công cụ phát lại dữ liệu mẫu (replay) & producer cũ (legacy)
│   ├── metadata/               # Worker & Sink lấy bổ sung metadata cho sự kiện định dạng cũ
│   └── tools/                  # Công cụ dòng lệnh sinh dữ liệu giả lập & tra cứu nhanh user
│
├── docker/                     # Cấu hình hạ tầng Docker & Dockerfiles chuyên biệt
│   ├── gold/                   # Multi-stage Dockerfile cho tầng Gold (worker, api, dashboard)
│   ├── python-stream/          # Dockerfile cho các dịch vụ Python nhẹ của nhánh Stream
│   ├── spark/                  # Dockerfile cho Spark Structured Streaming (Speed Layer)
│   ├── kafka.yml               # Cấu hình Kafka broker (chế độ KRaft) dùng chung toàn dự án
│   └── docker-compose.network.yml # Định nghĩa dải mạng nội bộ dùng chung giữa các container
│
├── dataset/                    # Tập dữ liệu tĩnh đầu vào & trạng thái checkpoint
│   ├── users/                  # Danh sách người dùng Last.fm (.json) để lập lịch thu thập
│   ├── sample/                 # Dữ liệu mẫu (.jsonl) sinh ra để replay kiểm thử tải
│   ├── state/                  # Checkpoint của Spark Streaming & trạng thái xử lý cục bộ
│   └── LastFM User Charts.xlsx # Bảng danh sách user gốc ban đầu
│
├── data/                       # Dữ liệu phát sinh trong quá trình vận hành (gitignored)
│   ├── producer/               # Bản lưu các đợt chạy producer (runs/) & lịch Celery Beat
│   └── delta/                  # Các bảng Delta Lake tầng Silver & Quality khi chạy local
│
├── docs/                       # Tài liệu kiến trúc, hợp đồng dữ liệu & hướng dẫn vận hành
├── notebooks/                  # Jupyter Notebook phân tích khám phá & đối chiếu kết quả Batch
├── reports/                    # Biểu đồ và hình ảnh xuất ra từ quá trình phân tích
├── scripts/                    # Script tiện ích chuẩn bị dữ liệu ban đầu
├── redis/                      # File cấu hình mẫu cho Redis khi chạy ngoài Docker
├── tests/                      # Bộ Unit Test & Integration Test cho toàn bộ dự án
│
├── docker-compose.yml          # Compose gốc tích hợp toàn bộ hệ sinh thái (Batch + Stream)
├── compose.gold.yml            # Compose độc lập để chạy riêng cụm phục vụ tầng Batch Gold
├── compose.batch.local.yml     # Override đổi cổng MinIO khi chạy thử nghiệm cục bộ
├── streamlit_app.py            # Giao diện Dashboard Streamlit cho luồng Trực tuyến (Stream)
├── requirements.txt            # Thư viện Python cho nhánh Stream
├── requirements-ui.txt         # Thư viện chạy giao diện Streamlit của nhánh Stream
├── .env.example                # Mẫu khai báo biến môi trường chuẩn của dự án
└── README.md                   # Hướng dẫn tổng quan và cách khởi chạy hệ thống
```

---

## 2. Chi tiết từng thư mục và tệp tin

### 2.1. Thư mục gốc (Root) — Điều phối & Cấu hình chung

| Tệp tin | Mục đích |
| :--- | :--- |
| `docker-compose.yml` | Entrypoint Docker Compose tổng thể, dùng `include` kết nối Kafka (`docker/kafka.yml`), mạng (`docker/docker-compose.network.yml`), nhánh Batch (`batch/docker-compose.yml`) và khai báo toàn bộ nhánh Stream (`redis`, `hbase`, `stream-init`, `spark-speed-layer`, `api`, `replay`). |
| `compose.gold.yml` | Stack Docker Compose gọn nhẹ chạy độc lập tầng **Batch Gold** (`gold-worker`, `api`, `dashboard`) đọc dữ liệu từ Silver trên MinIO hoặc thư mục `data/delta`. |
| `compose.batch.local.yml` | File ghi đè cổng MinIO sang `9100`/`9101` khi máy host đã có dịch vụ khác chiếm cổng `9000`/`9001`. |
| `.env` / `.env.example` | Chứa thông tin xác thực và tham số cấu hình cho Last.fm API, MinIO, Kafka, Redis, Celery, Silver và Gold. |
| `streamlit_app.py` | Giao diện Dashboard Streamlit theo dõi trực tuyến thống kê nghe nhạc, xu hướng, lịch sử HBase và bảng xếp hạng toàn hệ thống từ API của nhánh Stream. |
| `requirements.txt` | Danh sách thư viện cốt lõi cho nhánh Stream (`kafka-python`, `redis`, `happybase`, `openpyxl`). |
| `requirements-ui.txt` | Danh sách thư viện để chạy `streamlit_app.py` trên máy local (`streamlit`, `pandas`). |

---

### 2.2. `batch/` — Nhánh xử lý Batch (Medallion Architecture: Bronze → Silver → Gold)

Thực hiện thu thập định kỳ theo cửa sổ giờ, lưu trữ bất biến và chuẩn hóa dữ liệu lịch sử chính xác.

* **`batch/bronze/producer/`** — **Thu thập dữ liệu (Ingestion Producer):**
  * `lastfm.py`, `crawl.py`: Gọi API Last.fm (`user.getRecentTracks` kèm `track/artist/album.getInfo`), xử lý phân trang và lỗi mạng.
  * `cache.py`: Cache metadata bền vững để giảm số lượng request trùng lặp tới Last.fm.
  * `window.py`: Tính toán và cố định khung thời gian thu thập tròn giờ theo chuẩn UTC (`[trigger_time - 3600, trigger_time)`).
  * `schema.py`: Chuẩn hóa cấu trúc JSON (`schema_version = "1.0"`), sinh `event_id` tất định và kiểm định theo JSON Schema.
  * `kafka.py`: Ghi sự kiện hợp lệ vào topic `events.bronze.lastfm` (bật idempotence) và sự kiện lỗi vào `events.bronze.dead-letter`.
  * `pipeline.py`, `demo.py`: Điều phối luồng chạy theo lô/backfill và chế độ sinh dữ liệu demo.
* **`batch/bronze/consumer/`** — **Ghi nhận vào Data Lake tầng Bronze:**
  * `kafka_consumer.py`, `partition_buffer.py`: Đọc từ Kafka theo từng partition, gom micro-batch theo dung lượng (`BATCH_BUFFER_SIZE_BYTES`) hoặc thời gian (`BATCH_FLUSH_INTERVAL_SECONDS`), nén `.jsonl.gz` và ghi nguyên tử (qua file `.tmp`) lên bucket `bronze` của MinIO trước khi commit offset thủ công (đảm bảo *at-least-once*).
  * `dlq.py`: Đẩy các bản ghi hỏng định dạng sang Dead-Letter Queue.
* **`batch/silver/`** — **Làm sạch & Chuẩn hóa sang Delta Lake tầng Silver:**
  * `file_selector.py`: Đối chiếu danh sách file Bronze trên MinIO với lịch sử đã xử lý để chỉ đọc các file mới.
  * `validator.py`: Kiểm tra điều kiện nghiệp vụ, phân loại bản ghi hợp lệ (`VALID`) và bản ghi lỗi/cảnh báo chất lượng.
  * `transformer.py`, `deduplicator.py`: Chuyển đổi JSON lồng sang mô hình hình sao gồm bảng sự kiện `fact_listen`, các bảng chiều (`dim_user`, `dim_track`, `dim_artist`, `dim_album`), `user_item_stats` và khử trùng theo `event_id`.
  * `schemas.py`, `delta_writer.py`: Định nghĩa PyArrow schema và thực hiện giao dịch ghi/merge nguyên tử vào Delta Lake (`silver` và `quality`).
  * `minio_sync.py`, `job.py`: Đồng bộ bảng Delta cục bộ lên MinIO và điều phối trọn vẹn một chu kỳ chạy Silver.
* **`batch/gold/`** — **Tổng hợp phân tích & Phục vụ tầng Gold:**
  * `analytics.py`, `job.py`, ` __main__.py`: Đọc một phiên bản snapshot cố định của bảng Delta `fact_listen`, tính toán các bảng phân tích thói quen nghe nhạc bằng DuckDB (phân bố theo giờ, thứ, giờ×thứ, ngày thường vs. cuối tuần).
  * `catalog.py`, `parquet.py`: Xuất kết quả dưới dạng Parquet bất biến lên MinIO (`s3a://gold/batch_analysis/<run_id>/`) và công bố `_manifest.json` chỉ khi toàn bộ bảng đã ghi hoàn tất.
  * `api.py`: HTTP server nhẹ đọc trực tiếp các trang Parquet của lần xuất Gold hoàn tất mới nhất.
  * `dashboard.py`: Giao diện Streamlit chuyên biệt trực quan hóa các bảng và biểu đồ nhiệt (7 × 24) của tầng Gold.
* **`batch/scheduler/`** — **Lập lịch tự động:**
  * `celery_app.py`, `tasks.py`: Cấu hình Celery Beat kích hoạt tự động hàng giờ để đẩy task thu thập (`lastfm_ingestion`) và task làm sạch (`silver_cleaning`) qua Redis broker.
* **`batch/datalake/`** (`storage.py`): Wrapper thống nhất thao tác upload/download/list trên MinIO S3, ổ đĩa local và bộ nhớ giả lập cho unit test.
* **`batch/common/`**: Chứa `config.py` (quản lý cấu hình tập trung từ biến môi trường và CLI), `ids.py` (chuẩn hóa tên & sinh khóa thực thể) và `fact_listen.py` (ánh xạ dòng sự kiện phẳng).

---

### 2.3. `stream/` — Nhánh xử lý Thời gian thực (Speed Layer)

Xử lý sự kiện độ trễ thấp ngay khi vừa vào Kafka để cung cấp số liệu tức thời trước khi nhánh Batch kịp tổng hợp.

* **`stream/bootstrap/`** (`init_stream_resources.py`): Khởi tạo tự động các bảng và column family trên HBase cùng các topic nội bộ của nhánh Stream.
* **`stream/common/`**:
  * `bronze_event.py`: Trích xuất thông tin user, thời lượng bài hát và danh sách tag nhúng sẵn từ message chuẩn của producer batch.
  * `ids.py`, `fact_listen.py`: Giữ cùng công thức chuẩn hóa khóa (`t:`, `a:`, `al:`) và cùng cấu trúc bảng phẳng `fact_listen` với nhánh Batch để hai nhánh ghép nối đồng nhất.
  * `lastfm_client.py`, `rate_limit.py`, `metadata_common.py`, `kafka_utils.py`: Client gọi Last.fm có bộ giới hạn tốc độ chia sẻ qua Redis và xử lý commit Kafka an toàn khi rebalance.
* **`stream/processing/`**:
  * `spark_speed_layer.py`: Job Spark Structured Streaming đọc song song hai topic `events.bronze.lastfm` (dữ liệu thật) và `events.demo.lastfm` (dữ liệu giả lập), kiểm tra chống tụt lùi checkpoint và gọi hàm xử lý theo từng partition.
  * `pipeline.py`: Chứa toàn bộ logic xử lý một lô sự kiện (tách rời khỏi Spark để kiểm thử nhanh không cần JVM).
  * `realtime_store.py`: Chứa các đoạn mã Lua chạy nguyên tử trên Redis để vừa khử trùng `event_id` (TTL 7 ngày), vừa cộng dồn lượt nghe/thời lượng theo user và bảng xếp hạng cửa sổ trượt (`5m`, `15m`, `1h`, `6h`, `24h`).
* **`stream/storage/`**:
  * `hbase_store.py`: Ghi và truy vấn lịch sử lượt nghe thô (`music_scrobble_events`), bảng phẳng `fact_listen`, ảnh chụp thống kê theo ngày và sự kiện đến trễ (`music_late_events`).
  * `redis_reader.py`, `redis_utils.py`: Cung cấp hàm đọc nhanh các ZSET/HASH thống kê trên Redis cho API và CLI.
* **`stream/api/`** (`server.py`): HTTP API chỉ đọc (dùng `ThreadingHTTPServer` chuẩn của Python và connection pool tới HBase Thrift) phục vụ các endpoint `/health`, `/users/<username>/{analytics,trend,events}` và `/global/top`.
* **`stream/producer/`**:
  * `replay_scrobbles.py`: Đẩy tập sự kiện mẫu vào `events.demo.lastfm` với tốc độ tùy chỉnh (`--rate`) và tùy chọn dời thời gian về hiện tại (`--shift-to-now`) để đo tải mà không làm bẩn tầng Bronze.
  * `produce_scrobbles.py`: Producer cũ của nhánh Speed (đã chuyển sang profile `legacy`, ngừng dùng mặc định).
* **`stream/metadata/`** (`metadata_worker.py`, `metadata_sink.py`): Chuỗi worker bất đồng bộ gọi bổ sung metadata từ Last.fm cho các sự kiện định dạng cũ chưa có sẵn metadata trong message.
* **`stream/tools/`**: `gen_sample_events.py` (tạo file dữ liệu giả đúng chuẩn schema) và `show_user_analytics.py` (in thống kê của user trực tiếp trên terminal).

---

### 2.4. `docker/` — Đóng gói Image & Hạ tầng mạng

* `docker/kafka.yml`: Triển khai Apache Kafka 1 node đóng cả hai vai trò `broker` và `controller` (KRaft, không cần ZooKeeper riêng cho Kafka), lắng nghe cổng `9094` trong mạng Docker và `9092` ra ngoài host.
* `docker/docker-compose.network.yml`: Khai báo các bridge network có dải subnet cố định (`bigdata-common-net`, `batch-net`) để kết nối giữa hạ tầng lưu trữ và các worker.
* `docker/gold/`: Multi-stage `Dockerfile` đóng gói 3 target riêng biệt (`worker`, `api`, `dashboard`) tối ưu dung lượng cho tầng Gold.
* `docker/python-stream/Dockerfile`: Đóng gói môi trường Python 3.12 kèm `happybase`/`thriftpy2` cho `stream-init`, `api`, `replay` và `metadata-*`.
* `docker/spark/Dockerfile`: Mở rộng từ image chính thức `spark:4.2.0-python3`, cài bổ sung driver kết nối Kafka, Redis và HBase cho `spark-speed-layer`.

---

### 2.5. Các thư mục Hỗ trợ, Phân tích & Kiểm thử

* **`dataset/`**: Lưu trữ dữ liệu đầu vào tĩnh được quản lý trong repo, bao gồm file Excel gốc (`LastFM User Charts.xlsx`) và các danh sách người dùng JSON trong `dataset/users/` (`showoffs_all_users.json`, `batch_lastfm_usernames.json`). Các thư mục con `dataset/sample/` và `dataset/state/` chứa dữ liệu sinh tạm khi chạy replay và checkpoint của Spark.
* **`data/`**: Thư mục lưu dữ liệu vận hành cục bộ (được loại trừ khỏi Git và Docker build context), gồm `data/producer/runs/` (bản sao JSON các đợt thu thập), `data/producer/celerybeat-schedule` và `data/delta/` (kho Delta Lake cục bộ của Silver & Quality).
* **`scripts/`** (`extract_users.py`): Tiện ích đọc file Excel thống kê người dùng Last.fm và xuất ra danh sách JSON chuẩn cho Producer.
* **`notebooks/`** (`batch_analysis.ipynb`): Notebook PySpark 3.5 thực hiện phân tích chuyên sâu trên bảng Delta Silver và kiểm chứng đối chiếu công thức tính toán với tầng Gold.
* **`reports/figures/`**: Lưu các biểu đồ tĩnh phục vụ báo cáo phân tích dữ liệu.
* **`docs/`**: Hệ thống tài liệu kỹ thuật của nhóm:
  * `architecture.md`: Kiến trúc Lambda tổng thể và hợp đồng tích hợp giữa hai nhóm Batch – Speed.
  * `fields.csv` & `schemas.md`: Danh mục trường chuẩn của `fact_listen` và đặc tả JSON Schema sự kiện đầu vào.
  * `producer.md` & `README_PRODUCER.md`: Thiết kế và hướng dẫn vận hành Producer thu thập Last.fm.
  * `batch_pipeline.md` & `data_cleaning_pipeline.md`: Thiết kế luồng lưu trữ Bronze và quy tắc làm sạch dữ liệu tầng Silver/Quality.
  * `stream-flow.md` & `CHANGES.md`: Luồng xử lý chi tiết của nhánh Speed Layer và nhật ký thay đổi qua các phiên bản.
* **`tests/`**: Bộ kiểm thử tự động bao phủ toàn diện dự án:
  * Nhánh Batch & Gold: `test_producer.py`, `test_batch_consumer.py`, `test_bronze_to_silver.py`, `test_gold.py`, `test_batch_analysis_notebook.py`.
  * Nhánh Stream & Hợp đồng chung: `test_bronze_event.py`, `test_pipeline.py`, `test_fixes.py`, `test_review_fixes.py`, `test_integration_redis.py` (chạy trực tiếp Lua script trên Redis thật) cùng bộ giả lập trong `fakes.py`.
