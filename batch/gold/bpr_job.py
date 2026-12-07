"""Publish the notebook's learned factors to pgvector and its per-user Top 10 to Gold."""
from __future__ import annotations

from datetime import datetime, timezone
import hashlib
from uuid import uuid4

import psycopg
import pyarrow as pa
from deltalake import CommitProperties, write_deltalake
from pgvector.psycopg import register_vector
from threadpoolctl import threadpool_limits

from common.env import PROJECT_ROOT, require_env
from .bpr_model import load_bpr, recommend_bpr
from .catalog import GoldCatalog, Settings
from .delta_recommendations import DeltaRecommendationStore


SCHEMA = pa.schema([
    ("user_id", pa.string()), ("rank", pa.int32()), ("track_id", pa.string()),
    ("track_name", pa.string()), ("artist_name", pa.string()), ("score", pa.float32()),
])


def save_factors(conn, model, digest):
    users, tracks = model["user_ids"], model["track_ids"]
    uf, tf = model["user_factors"], model["item_factors"]
    if uf.ndim != 2 or not uf.shape[1] or uf.shape[0] != len(users) or tf.shape != (len(tracks), uf.shape[1]):
        raise ValueError("Kích thước các ma trận BPR không khớp với danh mục.")
    with conn.cursor() as cur:
        # Serialize schema bootstrap and imports; readers see only committed model versions.
        cur.execute("SELECT pg_advisory_xact_lock(hashtext('music_batch.bpr_factors'))")
        cur.execute("CREATE EXTENSION IF NOT EXISTS vector")
        cur.execute("""
            CREATE TABLE IF NOT EXISTS bpr_models (
                model_sha256 text PRIMARY KEY, n_factors integer NOT NULL
            )
        """)
        cur.execute("""
            CREATE TABLE IF NOT EXISTS bpr_user_factors (
                model_sha256 text REFERENCES bpr_models, user_id text, embedding vector NOT NULL,
                PRIMARY KEY (model_sha256, user_id)
            )
        """)
        cur.execute("""
            CREATE TABLE IF NOT EXISTS bpr_track_factors (
                model_sha256 text REFERENCES bpr_models, track_id text, embedding vector NOT NULL,
                PRIMARY KEY (model_sha256, track_id)
            )
        """)
        cur.execute("INSERT INTO bpr_models VALUES (%s, %s) ON CONFLICT DO NOTHING RETURNING model_sha256",
                    (digest, uf.shape[1]))
        if cur.fetchone() is None:
            return
    register_vector(conn)
    with conn.cursor() as cur:
        for copy_command, ids, factors in (
            ("COPY bpr_user_factors (model_sha256, user_id, embedding) FROM STDIN (FORMAT BINARY)", users, uf),
            ("COPY bpr_track_factors (model_sha256, track_id, embedding) FROM STDIN (FORMAT BINARY)", tracks, tf),
        ):
            with cur.copy(copy_command) as copy:
                copy.set_types(["text", "text", "vector"])
                for item_id, factor in zip(ids, factors):
                    copy.write_row((digest, str(item_id), factor))


def recommendation_batches(model):
    rows = []
    for user_id in model["user_ids"]:
        top = recommend_bpr(model, user_id, k=10)
        for rank, track in enumerate(top.itertuples(index=False), start=1):
            rows.append({"user_id": str(user_id), "rank": rank, "track_id": track.track_id,
                         "track_name": track.track_name, "artist_name": track.artist_name, "score": track.score})
        if len(rows) >= 4096:
            yield pa.RecordBatch.from_pylist(rows, schema=SCHEMA)
            rows.clear()
    if rows:
        yield pa.RecordBatch.from_pylist(rows, schema=SCHEMA)


def refresh_bpr_recommendations():
    settings = Settings.for_bpr_recommendations()
    store = DeltaRecommendationStore(settings, algorithm="bpr")
    path = PROJECT_ROOT / "music_bpr" / "listening_bpr.npz"
    with path.open("rb") as artifact:
        # Hash and load the same file even if a new export replaces its path during the run.
        digest = hashlib.file_digest(artifact, "sha256").hexdigest()
        artifact.seek(0)
        model = load_bpr(artifact)

    with psycopg.connect(host=require_env("BPR_POSTGRES_HOST"), dbname="music_bpr", user="music_bpr",
                         password=require_env("BPR_POSTGRES_PASSWORD"), connect_timeout=15) as conn:
        save_factors(conn, model, digest)

    GoldCatalog(settings).ensure_bucket()
    latest = store.latest()
    if latest and latest["model_sha256"] == digest:
        return {"status": "unchanged", "run_id": latest["run_id"], "model_sha256": digest}

    now = datetime.now(timezone.utc)
    metadata = {"model_sha256": digest, "generated_at_utc": now.isoformat(),
                "run_id": now.strftime("%Y%m%dT%H%M%S%fZ_") + uuid4().hex[:8]}
    # Each user's matrix-vector product streams the same catalog. Bound BLAS CPU use
    # so the separate Spark worker can run the ALS job concurrently.
    with threadpool_limits(limits=1, user_api="blas"):
        batches = pa.RecordBatchReader.from_batches(SCHEMA, recommendation_batches(model))
        write_deltalake(store.table_uri, batches, mode="overwrite", storage_options=settings.delta_options(),
                        commit_properties=CommitProperties(custom_metadata=metadata))
    return {"status": "succeeded", "users": len(model["user_ids"]), "tracks": len(model["track_ids"]), **metadata}
