"""Fresh-process persistence check and mock inference smoke test."""
from __future__ import annotations

import argparse
import json

from .inference import infer_alerts
from .spark import create_spark
from .training import FIXTURES, read_calendar
from .validation import read_historical


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--historical", default=str(FIXTURES / "historico-semanal"))
    parser.add_argument("--calendar", default=str(FIXTURES / "calendario-mock.json"))
    parser.add_argument("--models", default="models")
    parser.add_argument("--version", default="mock-v1")
    parser.add_argument("--year", type=int, default=2025)
    parser.add_argument("--week", type=int, default=2)
    parser.add_argument("--output", default="outputs/alertas-mock-verificadas.jsonl")
    args = parser.parse_args()
    spark = create_spark()
    try:
        rows = infer_alerts(
            read_historical(spark, args.historical), read_calendar(spark, args.calendar),
            args.models, args.version, args.year, args.week, "fresh-process-mock", "mock",
        )
        scored = [row for row in rows if row["probabilidad_brote"] is not None]
        if not scored:
            raise SystemExit("Ningún score válido: PipelineModel no se recargó o faltan features")
        from pathlib import Path
        target = Path(args.output)
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_text("".join(json.dumps(row, ensure_ascii=False, default=str) + "\n" for row in rows), encoding="utf-8")
        print(json.dumps({"mock": True, "alerts": len(rows), "scored": len(scored), "output": str(target)}))
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
