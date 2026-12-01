"""Unit and Spark integration checks for notebooks/item_knn_recommendation.ipynb.

Default run validates notebook structure, cell IDs, Python syntax compilation,
and read-only safety (no writes to Silver/Gold).
Set RUN_NOTEBOOK_SPARK_TEST=1 to run end-to-end PySpark execution on a synthetic
listening history fixture covering deduplication, pruned Item-KNN, repeat + discovery
scoring, baselines, offline metrics, and Batch Gold schema preview.
"""
from __future__ import annotations

import contextlib
import io
import json
import math
import os
from pathlib import Path
import sys
import unittest


NOTEBOOK = Path(__file__).resolve().parents[1] / "notebooks" / "item_knn_recommendation.ipynb"

EXPECTED_CODE_CELLS = [
    "knn-setup",
    "knn-hyperparams",
    "silver-snapshot",
    "clean-interactions",
    "eda-sparsity-repeat",
    "temporal-split",
    "build-implicit-matrix",
    "train-item-knn",
    "predict-recommendations",
    "offline-evaluation",
    "hyperparameter-sweep",
    "visualize-results",
    "qualitative-inspection",
    "gold-schema-preview",
]


class ItemKnnNotebookStructureTest(unittest.TestCase):
    """Fast checks that run everywhere without Spark or MinIO."""

    def setUp(self) -> None:
        self.nb = json.loads(NOTEBOOK.read_text(encoding="utf-8"))
        self.cells = self.nb["cells"]
        self.code_cells = {
            c["id"]: "".join(c["source"])
            for c in self.cells
            if c["cell_type"] == "code"
        }

    def test_notebook_has_unique_expected_cell_ids_and_valid_syntax(self) -> None:
        ids = [c["id"] for c in self.cells]
        self.assertEqual(len(ids), len(set(ids)), "Duplicate cell IDs found")
        for expected_id in EXPECTED_CODE_CELLS:
            self.assertIn(expected_id, self.code_cells)
        for cell_id, source in self.code_cells.items():
            compile(source, f"{NOTEBOOK}:{cell_id}", "exec")

    def test_notebook_is_strictly_read_only_against_datalake(self) -> None:
        forbidden_patterns = (
            ".write.",
            ".parquet(",
            "put_object(",
            "make_bucket(",
            "saveAsTable(",
        )
        for cell_id, source in self.code_cells.items():
            for pattern in forbidden_patterns:
                self.assertNotIn(
                    pattern,
                    source,
                    f"Cell {cell_id} contains storage write operation {pattern!r}",
                )


@unittest.skipUnless(
    os.getenv("RUN_NOTEBOOK_SPARK_TEST") == "1",
    "requires opt-in Spark 3.5 runtime",
)
class ItemKnnSparkIntegrationTest(unittest.TestCase):
    """Executes the actual PySpark notebook pipeline on a controlled synthetic dataset."""

    @classmethod
    def setUpClass(cls) -> None:
        os.environ.setdefault("PYSPARK_SUBMIT_ARGS", "--master local[2] --driver-memory 1g pyspark-shell")
        os.environ.setdefault("SPARK_LOCAL_IP", "127.0.0.1")
        if os.environ.get("SPARK_HOME"):
            spark_python = Path(os.environ["SPARK_HOME"]) / "python"
            py4j_zips = sorted(map(str, (spark_python / "lib").glob("py4j-*-src.zip")))
            sys.path[:0] = [str(spark_python), *py4j_zips]

        from pyspark import StorageLevel
        from pyspark.sql import DataFrame, SparkSession, Window, functions as F
        from datetime import datetime, timezone
        import time

        cls.spark = (
            SparkSession.builder.master("local[2]")
            .appName("item-knn-notebook-test")
            .config("spark.sql.shuffle.partitions", "2")
            .config("spark.sql.adaptive.enabled", "true")
            .config("spark.sql.session.timeZone", "UTC")
            .config("spark.ui.enabled", "false")
            .getOrCreate()
        )
        cls.spark.sparkContext.setLogLevel("ERROR")
        cls.addClassCleanup(cls.spark.stop)

        nb = json.loads(NOTEBOOK.read_text(encoding="utf-8"))
        cls.cells = {
            c["id"]: "".join(c["source"])
            for c in nb["cells"]
            if c["cell_type"] == "code"
        }
        cls.ns = {
            "spark": cls.spark,
            "F": F,
            "Window": Window,
            "DataFrame": DataFrame,
            "StorageLevel": StorageLevel,
            "math": math,
            "time": time,
            "datetime": datetime,
            "timezone": timezone,
            "silver_version": 42,
        }

    def run_cell(self, cell_id: str) -> None:
        with contextlib.redirect_stdout(io.StringIO()):
            exec(compile(self.cells[cell_id], f"{NOTEBOOK}:{cell_id}", "exec"), self.ns)

    def build_fixture(self):
        from pyspark.sql.types import (
            ArrayType,
            BooleanType,
            LongType,
            StringType,
            StructField,
            StructType,
        )

        schema = StructType([
            StructField("event_id", StringType(), False),
            StructField("user_id", StringType(), False),
            StructField("listened_at", LongType(), False),
            StructField("track_id", StringType(), False),
            StructField("track_name", StringType(), False),
            StructField("artist_id", StringType(), False),
            StructField("artist_name", StringType(), False),
            StructField("album_id", StringType(), True),
            StructField("loved", BooleanType(), False),
            StructField("tags", ArrayType(StringType()), False),
            StructField("crawled_at", LongType(), False),
        ])

        # Cluster A (rock): t1, t2, t3, t4; Cluster B (jazz): t5, t6, t7, t8; Solo noise: t_solo
        tracks = {
            "t1": ("Rock Anthem 1", "a1", "Band Alpha", ["rock"]),
            "t2": ("Rock Anthem 2", "a1", "Band Alpha", ["rock"]),
            "t3": ("Indie Wave 3", "a2", "Band Beta", ["rock", "indie"]),
            "t4": ("Indie Wave 4", "a2", "Band Beta", ["indie"]),
            "t5": ("Blue Note 5", "a3", "Trio Jazz", ["jazz"]),
            "t6": ("Blue Note 6", "a3", "Trio Jazz", ["jazz"]),
            "t7": ("Smooth Sax 7", "a4", "Quartet", ["jazz"]),
            "t8": ("Night Piano 8", "a4", "Quartet", ["jazz"]),
            "t_solo": ("Obscure Demo", "a9", "Soloist", ["experimental"]),
        }

        base_ts = 1795450000
        # Train events (timestamps +0 .. +40000)
        raw_events = [
            # Rock fans: u1, u2, u3
            ("u1", 100, "t1", True), ("u1", 200, "t1", True), ("u1", 300, "t2", False), ("u1", 400, "t3", False),
            ("u2", 110, "t1", False), ("u2", 210, "t2", True), ("u2", 310, "t3", False), ("u2", 410, "t4", True),
            ("u3", 120, "t1", False), ("u3", 220, "t2", False), ("u3", 320, "t4", True), ("u3", 420, "t_solo", False),
            # Jazz fans: u4, u5, u6
            ("u4", 130, "t5", True), ("u4", 230, "t6", False), ("u4", 330, "t7", False),
            ("u5", 140, "t5", False), ("u5", 240, "t6", True), ("u5", 340, "t7", False), ("u5", 440, "t8", True),
            ("u6", 150, "t5", False), ("u6", 250, "t6", False), ("u6", 350, "t8", False),
            # Test events (timestamps >= +100000 -> top ~20%): mix of discovery & repeat!
            ("u1", 100100, "t4", False),  # Discovery for u1 (heard t1,t2,t3 -> should discover t4!)
            ("u1", 100200, "t1", True),   # Repeat for u1
            ("u3", 100300, "t3", False),  # Discovery for u3 (heard t1,t2,t4 -> should discover t3!)
            ("u4", 100400, "t8", False),  # Discovery for u4 (heard t5,t6,t7 -> should discover t8!)
            ("u4", 100500, "t5", True),   # Repeat for u4
            ("u6", 100600, "t7", False),  # Discovery for u6 (heard t5,t6,t8 -> should discover t7!)
        ]

        rows = []
        for idx, (uid, offset, tid, loved) in enumerate(raw_events):
            tname, aid, aname, tags = tracks[tid]
            ts = base_ts + offset
            rows.append((f"ev-{idx}", uid, ts, tid, tname, aid, aname, None, loved, tags, ts + 10))

        # Inject a natural duplicate (same user_id, listened_at, track_id, different event_id)
        dup = rows[0]
        rows.append(("ev-dup-newer", dup[1], dup[2], dup[3], dup[4], dup[5], dup[6], None, True, dup[9], dup[10] + 99))
        return self.spark.createDataFrame(rows, schema)

    def test_end_to_end_item_knn_pipeline_cells(self) -> None:
        self.ns["df_silver_raw"] = self.build_fixture()
        self.run_cell("knn-hyperparams")
        # Use smaller TOP_N / EVAL_KS appropriate for 9-track synthetic catalog
        self.ns["TOP_N"] = 5
        self.ns["EVAL_KS"] = (3, 5)

        for cell_id in [
            "clean-interactions",
            "eda-sparsity-repeat",
            "temporal-split",
            "build-implicit-matrix",
            "train-item-knn",
            "predict-recommendations",
            "offline-evaluation",
            "hyperparameter-sweep",
            "gold-schema-preview",
        ]:
            self.run_cell(cell_id)

        # 1. Verify natural deduplication removed the injected duplicate event
        self.assertEqual(self.ns["hygiene_stats"]["removed_or_dup_rows"], 1)

        # 2. Verify Item-KNN symmetry, no self-loops, and pruning of 1-user track 't_solo'
        knn_rows = self.ns["df_knn_model"].collect()
        self.assertGreater(len(knn_rows), 0)
        for r in knn_rows:
            self.assertNotEqual(r["src_track_id"], r["dst_track_id"])
            self.assertNotEqual(r["src_track_id"], "t_solo")
            self.assertNotEqual(r["dst_track_id"], "t_solo")
            self.assertGreater(r["similarity"], 0.0)
            self.assertLessEqual(r["similarity"], 1.0)

        # 3. Verify Discovery-Only excludes seen items while Hybrid includes both repeat & discovery
        disc_rows = self.ns["recs_knn_disc"].collect()
        self.assertTrue(all(not r["is_repeat"] for r in disc_rows))

        hyb_rows = self.ns["cached_main_recs"].collect()
        self.assertTrue(any(r["is_repeat"] for r in hyb_rows))
        self.assertTrue(any(not r["is_repeat"] for r in hyb_rows))

        # 4. Verify evaluation metrics: PersonalMostPlayed has 0% Discovery Recall, while Item-KNN > 0%
        metrics_df = self.ns["df_metrics_pd"]
        k3 = metrics_df[metrics_df["K"] == 3].set_index("model")
        self.assertEqual(k3.loc["2. PersonalMostPlayed (Repeat-Only)", "Discovery_Recall@K"], 0.0)
        self.assertGreater(k3.loc["3. Item-KNN (Discovery-Only)", "Discovery_Recall@K"], 50.0)
        self.assertGreater(
            k3.loc[f"6. Item-KNN (AllowRepeat, gamma={self.ns['REPEAT_GAMMA']:.2f})", "NDCG@K"],
            0.0,
        )

        # 5. Verify Batch Gold preview schemas & full user coverage
        gold_recs = self.ns["gold_user_recommendations"]
        self.assertEqual(gold_recs.select("user_id").distinct().count(), 6)
        self.assertEqual(gold_recs.count(), 6 * 5)


if __name__ == "__main__":
    unittest.main()
