from __future__ import annotations

import unittest

from batch.gold.recommendation.interactions import build_interaction_matrix


class InteractionMatrixTests(unittest.TestCase):
    def test_builds_sparse_matrix_and_aggregates_repeated_listens(self) -> None:
        matrix = build_interaction_matrix([
            {"username": "alice", "track_id": "b"},
            {"username": "alice", "track_id": "b"},
            {"username": "alice", "track_id": "a"},
            {"username": "bob", "track_id": "a"},
        ])
        self.assertEqual(matrix.user_ids, ("alice", "bob"))
        self.assertEqual(matrix.item_ids, ("a", "b"))
        self.assertEqual(matrix.matrix.shape, (2, 2))
        self.assertGreater(float(matrix.matrix[0, 1]), float(matrix.matrix[0, 0]))


if __name__ == "__main__":
    unittest.main()
