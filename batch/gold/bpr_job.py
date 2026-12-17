"""Publish a single Silver-trained BPR model to pgvector, Gold and Speed."""
from __future__ import annotations

from datetime import datetime, timezone
import hashlib
import json
import os

import psycopg
import pyarrow as pa
import pyarrow.parquet as pq
from deltalake import CommitProperties, write_deltalake
from pgvector.psycopg import register_vector
from threadpoolctl import threadpool_limits

from common.env import require_env
from batch.datalake.storage import MinioStorageClient
from .catalog import Settings
from .delta_recommendations import DeltaRecommendationStore
from .recommendation.job import GOLD_BPR_TOP_N, refresh_speed_scores, train_and_export_model


SCHEMA = pa.schema([
    ("user_id", pa.string()), ("rank", pa.int32()), ("track_id", pa.string()),
    ("track_name", pa.string()), ("artist_name", pa.string()), ("score", pa.float32()),
])


def save_factors(conn, model, matrix):
    users, tracks = matrix.user_ids, matrix.item_ids
    uf, tf = model.user_factors, model.item_factors
    if uf.ndim != 2 or not uf.shape[1] or uf.shape[0] != len(users) or tf.shape != (len(tracks), uf.shape[1]):
        raise ValueError("Kích thước các ma trận BPR không khớp với danh mục.")
    sha = hashlib.sha256()
    for ids, factors in ((users, uf), (tracks, tf)):
        sha.update(json.dumps([ids, factors.shape, str(factors.dtype)], ensure_ascii=False).encode())
        sha.update(memoryview(factors).cast("B"))
    digest = sha.hexdigest()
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
            return digest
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
    return digest


def refresh_bpr_recommendations(run_epoch: int, top_n=None):
    settings = Settings.for_bpr_recommendations()
    storage = MinioStorageClient(settings.endpoint, settings.access, settings.secret, settings.secure)
    storage.ensure_bucket(settings.bucket)
    store = DeltaRecommendationStore(settings, algorithm="bpr")
    latest = store.latest()
    published_epoch = int(latest["training_epoch"]) if latest and "training_epoch" in latest else -1
    if published_epoch > run_epoch:
        return {"status": "superseded", "run_id": latest["run_id"]}
    if published_epoch == run_epoch:
        run_id = latest["run_id"]
        scores_object = latest["scores_object"]
    else:
        with threadpool_limits(limits=1, user_api="blas"):
            export = train_and_export_model("bpr", run_epoch, top_n)
        scores_object = export.scores_object
        with psycopg.connect(
            host=require_env("BPR_POSTGRES_HOST"),
            port=int(os.getenv("BPR_POSTGRES_PORT", "5432")),
            dbname="music_bpr",
            user="music_bpr",
            password=require_env("BPR_POSTGRES_PASSWORD"),
            connect_timeout=15,
        ) as conn:
            digest = save_factors(conn, export.model, export.interactions)
        started = datetime.fromtimestamp(run_epoch, timezone.utc)
        run_id = started.strftime("%Y%m%dT%H%M%S%fZ_") + digest[:8]
        metadata = {"run_id": run_id, "model_sha256": digest, "scores_object": scores_object,
                    "generated_at_utc": datetime.now(timezone.utc).isoformat(), "training_epoch": str(run_epoch)}
        top_ten = pa.Table.from_pylist([
            {**row, "track_name": row["track"], "artist_name": row["artist"]}
            for row in export.rows if row["rank"] <= GOLD_BPR_TOP_N
        ], schema=SCHEMA)
        write_deltalake(store.table_uri, top_ten, mode="overwrite", storage_options=settings.delta_options(),
                        commit_properties=CommitProperties(custom_metadata=metadata))
    # Redis always receives the exact score artifact referenced by the committed Gold snapshot.
    raw = storage.get_object_bytes(settings.bucket, scores_object)
    rows = pq.read_table(pa.BufferReader(raw)).to_pylist()
    metadata_written = refresh_speed_scores("bpr", rows)
    return {"status": "succeeded", "run_id": run_id, "score_rows": len(rows), "metadata_written": metadata_written}
