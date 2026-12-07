# Offline ALS/BPR recommendation

Branch `feat/recommendation` now supports CPU training for implicit-feedback ALS and BPR.

The scheduled Celery task `batch.recommendation.train_models` runs daily at 02:00 UTC.
It reads the current version of the Delta table `s3://MINIO_SILVER_BUCKET/MINIO_RECOMMENDATION_PREFIX`
directly (only the needed columns), writes versioned artifacts to `s3://MINIO_GOLD_BUCKET/MINIO_GOLD_PREFIX`,
and refreshes the speed Redis instance (`SPEED_REDIS_URL`, `SPEED_REDIS_PASSWORD`): Top-N scores per user
plus track metadata that speed does not have yet. The task is routed to the `silver_cleaning` worker queue.
Iterations are set per model with `RECOMMENDATION_ALS_ITERATIONS` (20) and `RECOMMENDATION_BPR_ITERATIONS` (100).

See `docs/recommendation-current.md` (Vietnamese) for the full design, Redis keys, the click penalty and
the evaluation used to pick `rerank_weight`.

Install the batch dependencies:

```powershell
pip install -r requirements/batch.txt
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

With `rerank=none` the API blends the normalized average of ALS and BPR into the
co-visitation, same-artist, and popularity scores:

```text
GET /users/<username>/recommendations?k=10&rerank=none
```

By default the API merges the realtime candidates with the BPR Top-N and ranks them by
`(1 - w) * realtime + w * model` (`rerank=bpr|als|none`, `rerank_weight=w`, default `0.3`; the old
default `0.7` predicted the next track ~15x worse than realtime alone, see the evaluation section of
`docs/recommendation-current.md`).
If the requested model has no scores for the user, the other model is used; the response
field `rerank_model` tells which one:

```text
GET /users/alice/recommendations?k=10&rerank=bpr&rerank_weight=0.3
```

If no model scores are loaded, the realtime recommendation continues to work as a
fallback.

Tracks the user played from the recommendation list are down-weighted for a while so other
tracks get a chance (score × `1 - 0.8 * 0.5^(age / 24h)`). A play counts as a click when the
track was served by the API in the previous 6 hours, or when the client reports it:

```text
POST /users/alice/recommendations/click   {"track_id": "t:..."}
```
