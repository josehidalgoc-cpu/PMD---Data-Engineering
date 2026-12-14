import json
import tempfile
import unittest
from pathlib import Path

from streaming.state import EventStore


def evt(topic, rev=1, event_id=None, dengue=4):
    key = "09|2025|02"
    base = {"schema_version": 1, "event_id": event_id or f"{topic}|{key}|{rev}", "revision": rev,
            "provincia_id": "09", "provincia": "Guayas", "anio": 2025, "semana_epidemiologica": 2,
            "fecha_inicio_semana": "2025-01-05", "fecha_fin_semana": "2025-01-11", "fecha_corte": "2026-11-30"}
    if topic == "casos-reportados":
        return {**base, "casos_dengue": dengue, "casos_leptospirosis": None,
                "casos_dengue_disponible_desde": None, "casos_leptospirosis_disponible_desde": None}
    return {**base, "lluvia_mm": 10.0, "temperatura_media_c": 20.0, "humedad_media_pct": 80.0,
            "agua_estancada_pct": 2.0, "densidad_poblacional": 10.0, "clima_disponible_desde": None}


class EventStateTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.store = EventStore(str(Path(self.tmp.name) / "state.sqlite"))

    def tearDown(self):
        self.store.close()
        self.tmp.cleanup()

    def test_pairing_order_duplicate_and_revisions(self):
        c = json.dumps(evt("clima"))
        cases = json.dumps(evt("casos-reportados"))
        self.assertIsNone(self.store.apply("clima", c))
        paired = self.store.apply("casos-reportados", cases)
        self.assertEqual((1, 1), (paired["casos_revision"], paired["clima_revision"]))
        self.assertIsNone(self.store.apply("casos-reportados", cases))
        revised = self.store.apply("casos-reportados", json.dumps(evt("casos-reportados", 2, dengue=7)))
        self.assertEqual(7, revised["casos_dengue"])
        self.assertIsNone(self.store.apply("casos-reportados", json.dumps(evt("casos-reportados", 2, dengue=99))))
        self.assertEqual(1, self.store.db.execute("SELECT count(*) FROM rejects").fetchone()[0])

    def test_unseen_older_revision_is_ignored(self):
        self.store.apply("casos-reportados", json.dumps(evt("casos-reportados", 2, dengue=7)))
        self.assertIsNone(self.store.apply("casos-reportados", json.dumps(evt("casos-reportados", 1, dengue=4))))
        self.assertEqual(0, self.store.db.execute("SELECT count(*) FROM rejects").fetchone()[0])

    def test_invalid_schema_is_rejected(self):
        self.assertIsNone(self.store.apply("clima", '{"schema_version":2}'))
        self.assertEqual(1, self.store.db.execute("SELECT count(*) FROM rejects").fetchone()[0])

    def test_mismatched_kafka_key_is_rejected(self):
        self.assertIsNone(self.store.apply("clima", json.dumps(evt("clima")), "11|2025|02"))
        reject = self.store.db.execute("SELECT reason FROM rejects").fetchone()[0]
        self.assertIn("Kafka key", reject)


if __name__ == "__main__":
    unittest.main()
