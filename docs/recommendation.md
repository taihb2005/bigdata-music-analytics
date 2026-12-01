# Offline ALS/BPR recommendation

Branch `feat/recommendation` now supports CPU training for implicit-feedback ALS and BPR.

The scheduled Celery task `batch.recommendation.train_models` runs daily at 02:00 UTC.
It reads `s3://MINIO_SILVER_BUCKET/MINIO_RECOMMENDATION_PREFIX`, writes versioned
artifacts to `s3://MINIO_GOLD_BUCKET/MINIO_GOLD_PREFIX`, and refreshes the speed Redis
instance. The task is routed to the existing `silver_cleaning` worker queue.

Install the batch dependencies:

```powershell
pip install -r batch/requirements.txt
```

Train from a local Silver Delta/Parquet table:

```powershell
python -m batch.gold.recommendation --input data/delta/silver/fact_listen --output data/gold/recommendation/als --model als --factors 64 --iterations 20 --top-n 50 --threads 4
```

Train BPR with the same input:

```powershell
python -m batch.gold.recommendation --input data/delta/silver/fact_listen --output data/gold/recommendation/bpr --model bpr --factors 64 --iterations 100 --top-n 50 --threads 4
```

Load an exported model into the speed Redis instance:

```powershell
python -m stream.tools.load_model_scores `
  --file data/gold/recommendation/als/als_recommendations.parquet `
  --model als --redis-url redis://localhost:6380/0
```

The API automatically reads ALS scores from Redis and blends them with the existing
co-visitation, same-artist, and popularity scores:

```text
GET /users/<username>/recommendations?k=10
```

The API reranks the candidate pool with BPR by default. Use `rerank=none` to disable
the final rerank, or set `rerank_weight=0..1` (default `0.7`) to control the BPR/ALS
contribution:

```text
GET /users/alice/recommendations?k=10&rerank=bpr&rerank_weight=0.7
```

If no model scores are loaded, the realtime recommendation continues to work as a
fallback. If both ALS and BPR are loaded, each model is normalized independently and
their scores are averaged before being blended with the realtime sources.
