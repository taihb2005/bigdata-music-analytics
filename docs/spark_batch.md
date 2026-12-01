# Chạy Gold với Spark (Thống kê & Gợi ý Item-KNN trong 4GB RAM)

Worker `gold-worker` dùng Spark 3.5.6, Delta Lake 3.3.3 và Java 17 trong image `music-gold:local`, chạy bên trong giới hạn cứng `4GB RAM` (`mem_limit: 4g`, `spark.driver.memory=2200m`). Một tiến trình `SparkSession` duy nhất điều phối tuần tự hai luồng dữ liệu từ snapshot cố định (`versionAsOf`) của tầng Silver:

1. **Thống kê thói quen & thể loại (`gold/batch_analysis/<run_id>/`):** Kiểm tra mỗi `GOLD_INTERVAL_SECONDS` (mặc định `900` giây), tổng hợp 12 bảng báo cáo theo UTC và công bố `_manifest.json` v4.
2. **Gợi ý bài hát Pruned Item-KNN (`gold/recommendations/<run_id>/`):** Lập lịch chạy tự động lúc **`00:45 UTC` mỗi ngày** (ngay sau khi job làm sạch Silver `00:30 UTC` chốt xong trọn bộ dữ liệu của ngày hôm trước), phủ 100% người dùng trong Data Lake (`silver/fact_listen` hợp nhất với `silver/dim_user` nếu có) và xuất hai bảng Parquet:
   - `user_recommendations`: Top-N bài hát gợi ý cho từng người dùng (kết hợp khám phá bài mới, nghe lặp lại có kiểm soát `REPEAT_GAMMA` và bù `GlobalPopularity` cho user mới / ít dữ liệu).
   - `item_similar_tracks`: Top-K bài hát tương đồng nhất cho từng bài hát theo Shrunk Cosine.

Toàn bộ hằng số cố định của mô hình Item-KNN, kích thước lô chấm điểm, lịch chạy hàng ngày và ngân sách bộ nhớ Spark 4GB được quản lý tập trung tại `batch/gold/knn_constants.py`. Khi chỉnh sửa hằng số mô hình trong file này và khởi động lại `gold-worker`, hệ thống tự nhận diện thay đổi cấu hình so với manifest gần nhất và huấn luyện bản mới.

## Chạy bằng Compose

Đặt `GOLD_SILVER_PATH` và `GOLD_MINIO_ENDPOINT` theo nơi lưu dữ liệu hiện có (ví dụ `s3a://silver/fact_listen` và `minio:9000`).

```powershell
docker compose --profile gold build gold-worker api
docker compose --profile gold run --rm --no-deps gold-worker python -m scripts.check_spark_migration
docker compose --profile gold up -d --no-deps api gold-worker
```

Chạy thủ công một lượt Item-KNN ngay lập tức (không chờ tới `00:45 UTC`):

```powershell
docker compose --profile gold run --rm --no-deps gold-worker python -m batch.gold run --target knn
# Thêm --force nếu muốn ép huấn luyện lại dù snapshot Silver chưa đổi:
docker compose --profile gold run --rm --no-deps gold-worker python -m batch.gold run --target knn --force
```

## Truy vấn HTTP API Gợi ý

```powershell
# Xem manifest mới nhất của luồng Item-KNN (số user, số cạnh KNN, siêu tham số)
Invoke-RestMethod 'http://localhost:8001/batch/gold/recommendations'

# Tra cứu danh sách bài hát gợi ý của một user cụ thể
Invoke-RestMethod 'http://localhost:8001/batch/gold/recommendations/user_recommendations?user_id=mudduck&limit=20'

# Tra cứu danh sách bài hát tương tự của một track_id
Invoke-RestMethod 'http://localhost:8001/batch/gold/recommendations/item_similar_tracks?track_id=t:0123456789abcdef&limit=10'
```

## Kiểm thử Gold (khóa cứng 4GB RAM)

```powershell
docker run --rm --memory=4g --memory-swap=4g --mount "type=bind,source=${PWD}/tests,target=/app/tests,readonly" music-gold:local python -m unittest tests.test_gold tests.test_gold_item_knn -q
docker run --rm --memory=4g --memory-swap=4g --mount "type=bind,source=${PWD}/tests,target=/app/tests,readonly" -e RUN_BATCH_SPARK_TEST=1 music-gold:local python -m unittest tests.test_spark_batch tests.test_gold_item_knn -v
```
