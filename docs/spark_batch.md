# Chạy Batch Silver & Gold với Spark (Giới hạn toàn bộ Pipeline trong máy Linux 12GB RAM)

Toàn bộ luồng xử lý Batch nặng (**Silver làm sạch + Delta VACUUM + Gold Analytics + Gold Spark ALS**) dùng chung **Spark 3.5.6 + Delta Lake 3.3.3 + Java 17** bên trong image `music-airflow:local`, được điều phối tuần tự qua worker `airflow-spark-worker` (`-q silver,gold --concurrency 1`) dưới trần cứng **`2560m` (2.5 GB RAM)** (`spark.driver.memory=1024m`, `spark.memory.fraction=0.55`, `spark.memory.storageFraction=0.20`, `MaxDirectMemorySize=160m`, `MaxMetaspaceSize=192m`, `ReservedCodeCacheSize=64m`, `MALLOC_ARENA_MAX=2`, `StorageLevel.DISK_ONLY`).

## 1. Luồng Silver bằng Spark (`SILVER_ENGINE=spark`)

1. **Stage 1 — Đọc streaming & Staging Snappy Parquet theo chunk (`batch/silver/spark_staging.py`):**
   - Đọc streaming từng dòng từ `.jsonl.gz` (không `gz.read()` toàn bộ file vào RAM).
   - Kiểm tra hợp đồng (`validate_raw_line`) và chuẩn hóa (`transform_valid_event`) giữ nguyên 100% logic thống nhất ID và lưu `raw_bytes_b64` khi lỗi UTF-8.
   - Ghi đệm ra các file Snappy Parquet tạm theo từng lô `SILVER_PARSE_CHUNK_ROWS` (mặc định `5000` dòng), cô lập nguyên tử từng file để loại sạch file Gzip hỏng vào `failed_files`.
2. **Stage 2 — Spark SQL & Delta MERGE thuần JVM (`batch/silver/spark_delta_writer.py`, `batch/silver/spark_job.py`):**
   - Không dùng Python UDF / không fork thêm `pyspark.worker`.
   - Khử trùng `listen_versions` và `fact_listen` bằng Spark Window trên `DISK_ONLY`; đếm `already_present` bằng `left_semi` join (không tải cột `event_id` về Python).
   - Chọn snapshot mới nhất và coalesce trường tùy chọn cho 5 bảng Dimension/Stats cả trong batch lẫn trực tiếp trong `DeltaTable.merge` trên bảng đích.
   - Sau mỗi lượt chạy hoặc `VACUUM`, `spark.stop()` tự động giải phóng toàn bộ bộ nhớ JVM trả về hệ điều hành.

## 2. Ngân sách RAM Toàn hệ thống (`--profile all`, 12GB Linux Server)

| Nhóm | Service | `mem_limit` | Giới hạn nội bộ (JVM / Process) |
| :--- | :--- | :--- | :--- |
| **Infra** | `kafka` | `768m` | `KAFKA_HEAP_OPTS="-Xms256m -Xmx512m"` |
| | `minio` | `384m` | `GOMEMLIMIT=300MiB` |
| | `redis` | `384m` | `--maxmemory 256mb` |
| | `hbase` | `1536m` | `HBASE_HEAPSIZE=512`, `-XX:+UseG1GC` |
| **Airflow** | `airflow-postgres` | `384m` | `shared_buffers=64MB`, `work_mem=4MB` |
| | `airflow-apiserver` | `640m` | `AIRFLOW__API__WORKERS=1` |
| | `airflow-scheduler` | `512m` | `AIRFLOW__SCHEDULER__PARSING_PROCESSES=1` |
| | `airflow-dag-processor` | `384m` | `AIRFLOW__DAG_PROCESSOR__PARSING_PROCESSES=1` |
| | `airflow-triggerer` | `256m` | Idle nhẹ |
| | `airflow-worker` (`ingestion`) | `640m` | `--concurrency 2` (thuần Python) |
| | `airflow-spark-worker` (`silver,gold`) | `2560m` | `--concurrency 1`, `local[2]`, `driver.memory=1024m`, `MALLOC_ARENA_MAX=2` |
| **Stream** | `spark-speed-layer` | `1536m` | `local[2]`, `--driver-memory 768m`, `maxOffsetsPerTrigger=1000` |
| **Serving** | `api`, `dashboard` | `256m`, `384m` | Tổng toàn bộ `--profile all`: **`10,624m` (~10.38 GB)** |

## 3. Kiểm thử Spark Silver & Gold (khóa cứng 2.5GB RAM)

```bash
docker compose --profile batch build airflow-spark-worker
docker run --rm --memory=2560m --memory-swap=2560m \
  -v "${PWD}/common:/opt/airflow/app/common:ro" \
  -v "${PWD}/batch:/opt/airflow/app/batch:ro" \
  -v "${PWD}/tests:/opt/airflow/app/tests:ro" \
  -e RUN_BATCH_SPARK_TEST=1 \
  -e BATCH_SPARK_DRIVER_MEMORY=1024m \
  -e MALLOC_ARENA_MAX=2 \
  -e SILVER_ENGINE=spark \
  music-airflow:local python -m unittest tests.test_silver_spark tests.test_spark_batch tests.test_gold_als -v
```
