"""Load every persisted mock PipelineModel in a fresh Spark process."""
from __future__ import annotations

import argparse
import json
from pathlib import Path

from pyspark.ml import PipelineModel

from ml.riesgo_justin.spark import create_spark


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--models", default="/app/models")
    parser.add_argument("--version", default="mock-v1")
    args = parser.parse_args()
    root = Path(args.models) / args.version
    manifest = root / "manifest.json"
    if not manifest.is_file():
        raise SystemExit(f"Falta manifiesto de modelos: {manifest}")
    payload = json.loads(manifest.read_text(encoding="utf-8"))
    expected = {(d, h) for d in ("dengue", "leptospirosis") for h in (2, 3, 4)}
    models = {}
    spark = create_spark()
    try:
        for disease, horizon in sorted(expected):
            path = root / disease / f"h={horizon}"
            if not (path / "metadata").is_file() and not (path / "metadata").is_dir():
                raise SystemExit(f"Falta PipelineModel persistido: {path}")
            models[f"{disease}/h={horizon}"] = PipelineModel.load(str(path))
        if len(models) != len(expected):
            raise SystemExit(f"Se cargaron {len(models)} modelos de {len(expected)}")
        print(json.dumps({
            "mode": "mock",
            "version": args.version,
            "models_loaded": sorted(models),
            "manifest_feature_columns": len(payload.get("feature_columns", [])),
            "persistence_verified": True,
        }, ensure_ascii=False), flush=True)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
