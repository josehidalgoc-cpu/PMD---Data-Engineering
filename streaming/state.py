"""Estado durable local para deduplicar eventos Kafka o de replay mock.

SQLite es un adaptador de desarrollo de un solo proceso; no reemplaza almacenamiento
compartido de producción. No se promete exactly-once extremo a extremo.
"""
from __future__ import annotations

import json
import sqlite3
from pathlib import Path

TOPICS = {"casos-reportados", "clima"}
KEY_FIELDS = ("provincia_id", "anio", "semana_epidemiologica")


class EventStore:
    def __init__(self, path: str):
        target = Path(path)
        target.parent.mkdir(parents=True, exist_ok=True)
        self.db = sqlite3.connect(str(target), timeout=30)
        self.db.execute("PRAGMA journal_mode=WAL")
        self.db.executescript("""
        CREATE TABLE IF NOT EXISTS events(event_id TEXT PRIMARY KEY, topic TEXT NOT NULL,
            province_id TEXT NOT NULL, year INTEGER NOT NULL, week INTEGER NOT NULL,
            revision INTEGER NOT NULL, payload TEXT NOT NULL, payload_hash TEXT NOT NULL);
        CREATE TABLE IF NOT EXISTS current(topic TEXT NOT NULL, province_id TEXT NOT NULL,
            year INTEGER NOT NULL, week INTEGER NOT NULL, revision INTEGER NOT NULL,
            event_id TEXT NOT NULL, payload TEXT NOT NULL,
            PRIMARY KEY(topic, province_id, year, week));
        CREATE TABLE IF NOT EXISTS rejects(id INTEGER PRIMARY KEY, reason TEXT, raw TEXT);
        CREATE TABLE IF NOT EXISTS outbox(logical_key TEXT PRIMARY KEY, revision INTEGER NOT NULL,
            payload TEXT NOT NULL, published INTEGER NOT NULL DEFAULT 0);
        """)
        self.db.commit()

    def reject(self, reason: str, raw: str):
        self.db.execute("INSERT INTO rejects(reason,raw) VALUES (?,?)", (reason, raw))

    def apply(self, topic: str, raw: str, kafka_key: str | None = None) -> dict | None:
        try:
            event = json.loads(raw)
            pid, year, week = event["provincia_id"], int(event["anio"]), int(event["semana_epidemiologica"])
            revision, event_id = int(event["revision"]), event["event_id"]
            if topic not in TOPICS or event.get("schema_version") != 1 or len(pid) != 2 or not 1 <= week <= 53 or revision < 1:
                raise ValueError("topic/schema/key/revision inválidos")
            expected_key = f"{pid}|{year}|{week:02d}"
            if kafka_key is not None and kafka_key != expected_key:
                raise ValueError("Kafka key no coincide con provincia|año|semana")
            required = {"provincia", "fecha_inicio_semana", "fecha_fin_semana", "fecha_corte"}
            required |= ({"casos_dengue", "casos_leptospirosis", "casos_dengue_disponible_desde", "casos_leptospirosis_disponible_desde"}
                         if topic == "casos-reportados" else
                         {"lluvia_mm", "temperatura_media_c", "humedad_media_pct", "agua_estancada_pct", "densidad_poblacional", "clima_disponible_desde"})
            if required - set(event):
                raise ValueError(f"campos faltantes: {sorted(required - set(event))}")
            expected_id = f"{topic}|{pid}|{year}|{week:02d}|{revision}"
            if event_id != expected_id:
                raise ValueError("event_id no determinista según topic|provincia|año|semana|revision")
            import hashlib
            encoded = json.dumps(event, sort_keys=True, ensure_ascii=False)
            digest = hashlib.sha256(encoded.encode()).hexdigest()
        except Exception as exc:
            self.reject(str(exc), raw)
            self.db.commit()
            return None
        duplicate = self.db.execute("SELECT payload_hash,topic,province_id,year,week,revision FROM events WHERE event_id=?", (event_id,)).fetchone()
        if duplicate:
            if duplicate[0] != digest:
                self.reject("conflicto de contenido para event_id repetido", raw)
                self.db.commit()
            return None
        key = (topic, pid, year, week)
        current = self.db.execute("SELECT c.revision,e.payload_hash FROM current c JOIN events e ON c.event_id=e.event_id WHERE c.topic=? AND c.province_id=? AND c.year=? AND c.week=?", key).fetchone()
        if current:
            old_revision, old_hash = current
            if revision < old_revision:
                return None
            if revision == old_revision:
                if digest != old_hash:
                    self.reject("conflicto de contenido para misma revision", raw)
                self.db.commit()
                return None
        self.db.execute("INSERT INTO events VALUES (?,?,?,?,?,?,?,?)", (event_id, topic, pid, year, week, revision, encoded, digest))
        self.db.execute("INSERT INTO current VALUES (?,?,?,?,?,?,?) ON CONFLICT(topic,province_id,year,week) DO UPDATE SET revision=excluded.revision,event_id=excluded.event_id,payload=excluded.payload",
                        (topic, pid, year, week, revision, event_id, encoded))
        cases = self.db.execute("SELECT payload FROM current WHERE topic='casos-reportados' AND province_id=? AND year=? AND week=?", (pid, year, week)).fetchone()
        climate = self.db.execute("SELECT payload FROM current WHERE topic='clima' AND province_id=? AND year=? AND week=?", (pid, year, week)).fetchone()
        self.db.commit()
        if not (cases and climate):
            return None
        return {**json.loads(cases[0]), **json.loads(climate[0]), "casos_revision": json.loads(cases[0])["revision"],
                "clima_revision": json.loads(climate[0])["revision"]}

    def record_outbox(self, logical_key: str, revision: int, payload: dict):
        self.db.execute("INSERT INTO outbox(logical_key,revision,payload) VALUES (?,?,?) ON CONFLICT(logical_key) DO UPDATE SET revision=excluded.revision,payload=excluded.payload,published=0 WHERE excluded.revision>outbox.revision",
                        (logical_key, revision, json.dumps(payload, ensure_ascii=False)))
        self.db.commit()

    def close(self):
        self.db.close()
