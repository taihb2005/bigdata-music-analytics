"""CLI: python -m batch.gold.recommendation --input data/delta/silver/fact_listen --model als."""
from __future__ import annotations

import argparse

from .interactions import MATRIX_COLUMNS, build_interaction_matrix_from_arrow, read_silver_table
from .trainer import train_model, write_artifact


def main() -> None:
    parser = argparse.ArgumentParser(description="Train CPU ALS/BPR and export Top-N recommendations")
    parser.add_argument("--input", required=True, help="Silver Delta/Parquet path")
    parser.add_argument("--output", required=True, help="Output Gold artifact directory")
    parser.add_argument("--model", choices=("als", "bpr"), default="als")
    parser.add_argument("--factors", type=int, default=64)
    parser.add_argument("--iterations", type=int, default=None)
    parser.add_argument("--top-n", type=int, default=50)
    parser.add_argument("--threads", type=int, default=4)
    parser.add_argument("--weight-mode", choices=("count", "log1p"), default="log1p")
    args = parser.parse_args()

    table = read_silver_table(args.input, MATRIX_COLUMNS)
    matrix = build_interaction_matrix_from_arrow(table, weight_mode=args.weight_mode)
    iterations = args.iterations if args.iterations is not None else (20 if args.model == "als" else 100)
    _, recommendations = train_model(
        matrix, model_name=args.model, factors=args.factors, iterations=iterations,
        top_n=args.top_n, num_threads=args.threads,
    )
    path = write_artifact(recommendations, args.output, model_name=args.model, interactions=matrix)
    print(f"Đã ghi {len(recommendations)} recommendation rows: {path}")


if __name__ == "__main__":
    main()
