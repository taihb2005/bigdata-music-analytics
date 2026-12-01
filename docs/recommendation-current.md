# Luồng Recommendation hiện tại

Branch áp dụng: `feat/recommendation`

Hệ thống hiện dùng kiến trúc hybrid gồm hai phần:

```text
Batch ALS/BPR                         Stream realtime
Silver fact_listen                    Kafka event mới
        │                                      │
        ▼                                      ▼
User-item matrix                     Redis realtime state
        │                                      │
        ▼                                      ▼
Train ALS/BPR                        Candidate realtime
        │                                      │
        ▼                                      │
Top-N theo user                      │
        │                                      │
        ▼                                      │
Redis model scores ◄─────────────────────────┘
        │
        ▼
BPR rerank → API recommendation
```

## 1. Batch recommendation

Batch đọc bảng Silver `fact_listen` từ MinIO:

```text
s3://silver/fact_listen
```

Các trường chính:

```text
user_id
track_id
event_id
listened_at
```

Mỗi cặp `user_id + track_id` được gom lại thành số lần nghe. Trọng số mặc định:

```python
confidence = log1p(play_count)
```

Sau đó tạo ma trận sparse:

```text
user × track
```

### ALS

ALS được train bằng thư viện `implicit` trên CPU.

Mặc định:

```env
RECOMMENDATION_FACTORS=64
RECOMMENDATION_ITERATIONS=20
RECOMMENDATION_THREADS=4
```

### BPR

BPR cũng được train bằng `implicit` trên CPU. BPR học thứ tự ưu tiên giữa bài user đã nghe và bài chưa nghe.

Train thủ công:

```powershell
python -m batch.gold.recommendation `
  --input data/delta/silver/fact_listen `
  --output data/gold/recommendation/bpr `
  --model bpr `
  --iterations 100 `
  --top-n 50 `
  --threads 4
```

Kết quả gồm:

```text
bpr_recommendations.parquet
user_mapping.json
track_mapping.json
_manifest.json
```

Artifact tự động được ghi vào:

```text
s3://gold/recommendation/<model>/<run_id>/
```

## 2. Lịch train tự động

Celery Beat đăng ký task:

```text
batch.recommendation.train_models
```

Lịch mặc định:

```text
02:00 UTC mỗi ngày
```

Task thực hiện:

```text
Đọc Silver từ MinIO
→ tạo user-item matrix
→ train ALS
→ train BPR
→ ghi artifact vào Gold
→ nạp Top-N score vào Redis speed
```

Worker chạy task này trên queue `silver_cleaning`.

Điều kiện bắt buộc:

```env
SILVER_PUSH_MINIO=true
MINIO_SILVER_BUCKET=silver
MINIO_RECOMMENDATION_PREFIX=fact_listen
MINIO_GOLD_BUCKET=gold
MINIO_GOLD_PREFIX=recommendation
```

Nếu Silver chưa được đẩy lên MinIO, task train sẽ không có dữ liệu đầu vào.

## 3. Redis model scores

Top-N của từng model được lưu vào Redis:

```text
analytics:v2:rec:model:als:user:<user>
analytics:v2:rec:model:bpr:user:<user>
```

Score được lưu dưới dạng Redis Sorted Set:

```text
track_id → model_score
```

Khi có cả ALS và BPR, hệ thống chuẩn hóa score của từng model rồi lấy trung bình.

## 4. Realtime candidate generation

Stream cập nhật Redis sau mỗi lượt nghe mới. Realtime recommendation tạo ứng viên từ:

### Co-visitation

Hai bài được xem là nghe cùng nhau nếu cùng một user nghe trong khoảng tối đa 30 phút.

```text
co-visitation score = số lần hai bài xuất hiện gần nhau
```

### Same artist

Đề xuất các bài khác của cùng nghệ sĩ với bài user vừa nghe.

### Popularity

Đề xuất các bài phổ biến trong 24 giờ gần nhất.

### Candidate pool

Realtime tạo candidate pool tối đa khoảng 50 bài trước khi rerank.

## 5. BPR rerank

API mặc định bật BPR rerank:

```text
Realtime candidate pool
→ lấy BPR score
→ kết hợp điểm realtime và BPR
→ sort lại
→ trả Top-N
```

Công thức mặc định:

```text
final rerank score = 0.3 × realtime_score + 0.7 × bpr_score
```

API:

```text
GET /users/<username>/recommendations?k=10
```

Tùy chỉnh:

```text
GET /users/alice/recommendations?k=10&rerank=bpr&rerank_weight=0.7
```

Tắt rerank:

```text
GET /users/alice/recommendations?k=10&rerank=none
```

Nếu Redis chưa có BPR score, hệ thống fallback về realtime recommendation.

## 6. Điểm realtime

Khi không xét bước rerank cuối, điểm candidate realtime gồm:

```text
1.0 × co-visitation
0.3 × same artist
0.1 × popularity
1.0 × model score ALS/BPR nếu có
```

Các nguồn được chuẩn hóa về khoảng `0..1`.

Bài user vừa nghe gần nhất có trọng số cao hơn:

```text
bài mới nhất: 1.0
bài trước đó: 0.5
bài trước nữa: 0.25
```

Sau cùng hệ thống:

- loại bài user đã nghe;
- giới hạn số bài trên mỗi nghệ sĩ;
- sắp xếp giảm dần theo score;
- trả Top-N.

## 7. Chạy local

Khởi động toàn bộ stack:

```powershell
docker compose up -d --build
```

Kiểm tra service:

```powershell
docker compose ps
```

Xem worker và scheduler:

```powershell
docker compose logs -f celery-beat celery-silver-worker
```

Kiểm tra API:

```powershell
curl "http://localhost:8001/users/alice/recommendations?k=10"
```

## 8. Trạng thái hiện tại

Đã có:

- realtime co-visitation;
- same-artist và popularity;
- user-item sparse matrix;
- CPU ALS;
- CPU BPR;
- xuất Top-N Parquet;
- upload Gold MinIO;
- nạp model scores vào Redis;
- BPR rerank;
- API recommendation;
- fallback khi chưa có model score;
- Celery schedule train tự động.

Điều cần bảo đảm khi chạy thật:

- `.env` có đầy đủ biến MinIO, Kafka, Redis và Last.fm;
- `SILVER_PUSH_MINIO=true`;
- Kafka đã có event;
- Silver `fact_listen` đã tồn tại trên MinIO;
- Redis speed truy cập được từ batch worker qua `data-net`;
- lần train đầu tiên có đủ dữ liệu lịch sử.

