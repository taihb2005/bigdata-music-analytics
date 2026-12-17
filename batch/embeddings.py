"""Incrementally publish Nomic track vectors from the current Silver dimensions."""
from __future__ import annotations

from collections import defaultdict
import hashlib
import os
from pathlib import Path
from tempfile import NamedTemporaryFile

import numpy as np
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq
import requests
from deltalake.exceptions import TableNotFoundError
from filelock import Timeout
from common.locks import LockTimeoutError, distributed_lock

from batch.common.config import MinioConfig
from batch.gold.recommendation.interactions import delta_storage_options, read_silver_table


MODEL = "nomic-embed-text:v1.5"
DIMENSIONS = 768
BATCH_SIZE = 32
SCHEMA = pa.schema([
    ("track_id", pa.string()), ("model", pa.string()), ("input_hash", pa.string()),
    ("embedding", pa.list_(pa.float32(), DIMENSIONS)),
])


def catalog_shards(silver_path):
    """One prompt per track. A change to the artist is visible to every associated track."""
    base = str(silver_path).rstrip("/\\").replace("s3a://", "s3://", 1)
    options = None
    if base.startswith("s3://"):
        cfg = MinioConfig.from_env()
        options = delta_storage_options(cfg.endpoint, cfg.access_key, cfg.secret_key, cfg.secure)
    elif not all((Path(base) / table / "_delta_log").is_dir() for table in ("dim_artist", "dim_track")):
        raise TableNotFoundError("Silver dimensions have not been published yet")
    artists = read_silver_table(f"{base}/dim_artist", ["artist_id", "artist_name", "tags"], options)
    by_artist = {row["artist_id"]: row for row in artists.to_pylist()}
    tracks = read_silver_table(f"{base}/dim_track", ["track_id", "track_name", "artist_id", "tags"], options)
    shards = defaultdict(dict)
    for block in tracks.to_batches(max_chunksize=4096):
        for track in block.to_pylist():
            artist = by_artist.get(track["artist_id"])
            if not artist:
                continue  # Silver may still be publishing the matching artist.
            tags = (track["tags"] or artist["tags"] or [])[:5]
            text = (f"clustering: Track: {track['track_name']} | Artist: {artist['artist_name']}"
                    f" | Tags: {', '.join(tags)}")
            tid = track["track_id"]
            shard = hashlib.sha256(tid.encode()).hexdigest()[:2]
            shards[shard][tid] = (text, hashlib.sha256(text.encode()).hexdigest())
    return shards


def embed(session, url, texts):
    payload = {"model": MODEL, "input": texts}
    response = session.post(f"{url}/api/embed", json=payload, timeout=(5, 300))
    if response.status_code == 404 and "not found" in response.text.lower():
        pull = session.post(f"{url}/api/pull", json={"model": MODEL, "stream": False}, timeout=(5, 1800))
        pull.raise_for_status()
        response = session.post(f"{url}/api/embed", json=payload, timeout=(5, 300))
    response.raise_for_status()
    vectors = np.asarray(response.json()["embeddings"], dtype=np.float32)
    if vectors.shape != (len(texts), DIMENSIONS) or not np.isfinite(vectors).all():
        raise ValueError("Ollama returned invalid or missing track vectors")
    return pa.FixedSizeListArray.from_arrays(pa.array(vectors.ravel()), DIMENSIONS)


def update_shard(path, prompts, session, url):
    previous = {}
    if path.exists():
        keys = pq.read_table(path, columns=["track_id", "input_hash"])
        previous = dict(zip(keys["track_id"].to_pylist(), keys["input_hash"].to_pylist()))
    changed = [tid for tid, (_, digest) in prompts.items() if previous.get(tid) != digest]
    if not changed:
        return 0

    # Keep the previous file readable until every batch in its replacement has succeeded.
    with NamedTemporaryFile(dir=path.parent, prefix=".embedding-", suffix=".tmp", delete=False) as tmp:
        pending = Path(tmp.name)
    try:
        with pq.ParquetWriter(pending, SCHEMA) as writer:
            if previous:
                old = pq.read_table(path)
                replaced = pc.is_in(old["track_id"], value_set=pa.array(changed))
                writer.write_table(old.filter(pc.invert(replaced)))
            for start in range(0, len(changed), BATCH_SIZE):
                ids = changed[start:start + BATCH_SIZE]
                vectors = embed(session, url, [prompts[tid][0] for tid in ids])
                writer.write_table(pa.Table.from_arrays([
                    pa.array(ids), pa.array([MODEL] * len(ids)),
                    pa.array([prompts[tid][1] for tid in ids]), vectors,
                ], schema=SCHEMA))
        pending.replace(path)
    finally:
        pending.unlink(missing_ok=True)
    return len(changed)


def sync_track_embeddings(silver_path, output_dir, ollama_url):
    output = Path(output_dir)
    output.mkdir(parents=True, exist_ok=True)
    try:
        with distributed_lock(
            "track_embeddings",
            fallback_path=output / ".sync.lock",
            timeout=1800,
            blocking_timeout=0,
        ):
            try:
                shards = catalog_shards(silver_path)
            except TableNotFoundError:
                return {"status": "waiting_for_silver", "embedded": 0}
            embedded = 0
            with requests.Session() as session:
                for shard, prompts in sorted(shards.items()):
                    embedded += update_shard(output / f"part-{shard}.parquet", prompts, session, ollama_url.rstrip("/"))
            return {"status": "ok", "tracks": sum(map(len, shards.values())), "embedded": embedded}
    except (Timeout, LockTimeoutError, TimeoutError):
        return {"status": "already_running", "embedded": 0}


def run_from_env():
    return sync_track_embeddings(
        os.getenv("SILVER_BASE_PATH", "data/delta/silver"),
        os.getenv("EMBEDDING_OUTPUT_DIR", "data/embeddings/nomic_v15"),
        os.getenv("EMBEDDING_OLLAMA_URL", "http://localhost:11434"),
    )
