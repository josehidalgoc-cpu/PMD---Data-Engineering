"""Join weekly Kafka snapshots, infer province risk, and publish alert records.

The demo input is explicitly mock. The online job needs a persisted PipelineModel,
an explicit epidemiological calendar, and four prior weeks in the configured history.
"""
from __future__ import annotations

import argparse
import json
from datetime import date, datetime
from pathlib import Path
import os

from pyspark.sql import functions as F
from pyspark.sql.types import StringType, StructField, StructType

from ml.riesgo_justin.config import settings
from ml.riesgo_justin.inference import infer_alerts
from ml.riesgo_justin.schemas import HISTORICAL_SCHEMA
from ml.riesgo_justin.spark import create_spark
from ml.riesgo_justin.training import read_calendar
from ml.riesgo_justin.validation import read_historical
from .state import EventStore


def _batch_handler(spark, args, historical, calendar):
    def handle(batch, batch_id):
        store = EventStore(args.state_db)
        output = Path(args.output)
        output.parent.mkdir(parents=True, exist_ok=True)
        # Preserve pre-existing materializations when introducing the durable outbox.
        if output.exists():
            for line in output.read_text(encoding="utf-8").splitlines():
                old = json.loads(line)
                if old.get('modelo_version') != args.model_version or old.get('run_id') != args.run_id:
                    continue
                store.db.execute("INSERT OR IGNORE INTO outbox(logical_key,revision,payload,published) VALUES (?,?,?,1)",
                                 (old["alerta_id"], old["revision_alerta"], line))
            store.db.commit()
        paired: dict[tuple[str, int, int], dict] = {}
        rejects_before = store.db.execute("SELECT count(*) FROM rejects").fetchone()[0]
        columns = ["topic", "key", "value"] + (["headers"] if "headers" in batch.columns else [])
        for row in batch.select(*columns).toLocalIterator():
            try:
                incoming = json.loads(row["value"])
            except (TypeError, json.JSONDecodeError):
                store.reject("JSON inválido", row["value"])
                store.db.commit()
                continue
            if not isinstance(incoming, dict):
                store.reject("JSON no es un objeto", row["value"])
                store.db.commit()
                continue
            headers = row["headers"] if "headers" in columns else []
            event_mode = next((bytes(h["value"]).decode() for h in (headers or []) if h["key"] == "data_mode"), "mock")
            if event_mode != ("real" if args.mode == "real" else "mock"):
                continue
            event_version = next((bytes(h['value']).decode() for h in (headers or []) if h['key'] == 'model_version'), None)
            if args.source == 'kafka' and event_version != args.model_version:
                continue
            result = store.apply(row["topic"], row["value"], row["key"])
            if result is None and isinstance(incoming.get("provincia_id"), str) and isinstance(incoming.get("anio"), int) and isinstance(incoming.get("semana_epidemiologica"), int):
                saved = store.db.execute("""SELECT a.payload,b.payload FROM current a JOIN current b
                    ON a.province_id=b.province_id AND a.year=b.year AND a.week=b.week
                    WHERE a.topic='casos-reportados' AND b.topic='clima' AND a.province_id=? AND a.year=? AND a.week=?""",
                    (incoming["provincia_id"], incoming["anio"], incoming["semana_epidemiologica"])).fetchone()
                if saved:
                    cases, climate = map(json.loads, saved)
                    result = {**cases, **climate, "casos_revision": cases["revision"], "clima_revision": climate["revision"]}
            if result:
                key = (result["provincia_id"], int(result["anio"]), int(result["semana_epidemiologica"]))
                previous = paired.get(key)
                if previous is None or (result["casos_revision"], result["clima_revision"]) > (previous["casos_revision"], previous["clima_revision"]):
                    paired[key] = result

        rejects = store.db.execute(
            "SELECT reason,raw FROM rejects ORDER BY id LIMIT -1 OFFSET ?", (rejects_before,)
        ).fetchall()
        if rejects:
            with (output.parent / "rechazos.jsonl").open("a", encoding="utf-8") as stream:
                for reason, raw in rejects:
                    stream.write(json.dumps({"reason": reason, "raw": raw}, ensure_ascii=False) + "\n")

        alerts = []
        known_pairs = store.db.execute("""SELECT a.payload,b.payload FROM current a JOIN current b
            ON a.province_id=b.province_id AND a.year=b.year AND a.week=b.week
            WHERE a.topic='casos-reportados' AND b.topic='clima'""").fetchall()
        consumed_rows = [{**json.loads(a), **json.loads(b)} for a, b in known_pairs]
        if consumed_rows:
            consumed = spark.read.schema(HISTORICAL_SCHEMA).json(spark.sparkContext.parallelize([
                json.dumps({name: row.get(name) for name in HISTORICAL_SCHEMA.fieldNames()}, ensure_ascii=False)
                for row in consumed_rows], 1))
            key_fields = ["provincia_id", "anio", "semana_epidemiologica"]
            observations = historical.join(consumed.select(*key_fields), key_fields, "left_anti").unionByName(consumed)
        else:
            observations = historical
        grouped = {}
        for (pid, year, week), pair in sorted(paired.items()):
            prefix = f"{pid}|{year}|{week:02}|"
            previous = [json.loads(r[0]) for r in store.db.execute("SELECT payload FROM outbox WHERE logical_key LIKE ?", (prefix+"%|"+args.run_id,))]
            if len(previous) == 6 and all(r["revision_casos"] == pair["casos_revision"] and r["revision_clima"] == pair["clima_revision"] for r in previous):
                continue
            grouped.setdefault((year, week), []).append(pair)
        for (year, week), pairs in sorted(grouped.items()):
            encoded = [json.dumps({name: pair.get(name) for name in HISTORICAL_SCHEMA.fieldNames()}, ensure_ascii=False) for pair in pairs]
            current = spark.read.schema(HISTORICAL_SCHEMA).json(
                spark.sparkContext.parallelize(encoded, 1)
            )
            provinces = {pair["provincia_id"] for pair in pairs}
            observations = observations.filter(
                ~((F.col("provincia_id").isin(sorted(provinces))) &
                  (F.col("anio") == year) & (F.col("semana_epidemiologica") == week))
            ).unionByName(current)
            inferred = infer_alerts(
                observations, calendar, args.models, args.model_version, year, week,
                args.run_id, mode=args.mode, province_ids=provinces,
                revisions={pair["provincia_id"]: (pair["casos_revision"], pair["clima_revision"]) for pair in pairs},
            )
            for alert in inferred:
                previous = store.db.execute("SELECT revision FROM outbox WHERE logical_key=?", (alert["alerta_id"],)).fetchone()
                alert["revision_alerta"] = (previous[0]+1) if previous else 1
            alerts.extend(inferred)

        for alert in alerts:
            clean = json.loads(json.dumps(alert, ensure_ascii=False, default=str))
            store.record_outbox(alert["alerta_id"], alert["revision_alerta"], clean)
        pending = store.db.execute("SELECT logical_key,payload FROM outbox WHERE published=0").fetchall()
        if pending:
            alerts = [json.loads(payload) for _, payload in pending]
            rows = [(row["alerta_id"] + "|" + str(row["revision_alerta"]),
                     json.dumps(row, ensure_ascii=False, default=str)) for row in alerts]
            sink = spark.createDataFrame(rows, StructType([
                StructField("key", StringType(), False), StructField("value", StringType(), False)
            ]))
            (sink.selectExpr("CAST(key AS STRING)", "CAST(value AS STRING)")
             .write.format("kafka")
             .option("kafka.bootstrap.servers", settings.kafka_bootstrap_servers)
             .option("topic", settings.topic_alerts).save())
            sink.select("value").coalesce(1).write.mode("overwrite").text(
                f"hdfs://namenode:9000/processed/alertas-riesgo/{args.mode}/{args.run_id}/batch={batch_id}")
            store.db.executemany("UPDATE outbox SET published=1 WHERE logical_key=?", [(key,) for key, _ in pending])
            store.db.commit()
        materialized = store.db.execute("SELECT payload FROM outbox ORDER BY logical_key").fetchall()
        if materialized:
            temporary = output.with_suffix(".tmp")
            temporary.write_text("".join(row[0]+"\n" for row in materialized), encoding="utf-8")
            temporary.replace(output)
        store.close()
    return handle


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--source", choices=["kafka", "mock-files"], default="kafka")
    parser.add_argument("--mock-dir", default="contratos/fixtures/stream-events-mock")
    parser.add_argument("--state-db", default="streaming/state/events.sqlite")
    parser.add_argument("--checkpoint", default=settings.checkpoint_path)
    parser.add_argument("--output", default="streaming/output/alertas.jsonl")
    parser.add_argument("--ready-file", default="")
    parser.add_argument("--historical", default=settings.historical_path)
    parser.add_argument("--calendar", default="contratos/fixtures/calendario-mock.json")
    parser.add_argument("--models", default="models")
    parser.add_argument("--model-version", default=settings.model_version)
    parser.add_argument("--run-id", default="stream-mock-v1")
    parser.add_argument("--mode", choices=["mock", "real", "retrospectivo", "as_of"], default="mock")
    parser.add_argument("--offsets", choices=["earliest", "latest"], default="earliest")
    parser.add_argument("--once", action="store_true", help="consume available files for a mock smoke run")
    args = parser.parse_args()

    ready_file = Path(args.ready_file or (args.state_db + ".ready"))
    ready_file.parent.mkdir(parents=True, exist_ok=True)
    ready_file.unlink(missing_ok=True)
    spark = create_spark()
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    try:
        historical = read_historical(spark, args.historical).cache()
        calendar = read_calendar(spark, args.calendar).cache()
        if args.source == "kafka":
            source = (spark.readStream.format("kafka")
                      .option("kafka.bootstrap.servers", settings.kafka_bootstrap_servers)
                      .option("subscribe", f"{settings.topic_cases},{settings.topic_climate}")
                      .option("includeHeaders", "true")
                      .option("startingOffsets", args.offsets).load()
                      .select(F.col("topic"), F.col("key").cast("string").alias("key"),
                              F.col("value").cast("string").alias("value"), F.col("headers")))
        else:
            Path(args.mock_dir).mkdir(parents=True, exist_ok=True)
            source = spark.readStream.schema("topic STRING, key STRING, value STRING").json(args.mock_dir)
        writer = source.writeStream.foreachBatch(_batch_handler(spark, args, historical, calendar))
        if args.once:
            writer = writer.trigger(availableNow=True)
        else:
            writer = writer.trigger(processingTime="10 seconds")
        query = writer.option("checkpointLocation", args.checkpoint).start()
        if not query.isActive:
            raise RuntimeError("Structured Streaming no quedó activo")
        ready_file.write_text(json.dumps({
            "query_id": str(query.id), "run_id": args.run_id,
            "started_at": datetime.utcnow().isoformat() + "Z",
        }), encoding="utf-8")
        query.awaitTermination()
    finally:
        ready_file.unlink(missing_ok=True)
        spark.stop()


if __name__ == "__main__":
    main()
