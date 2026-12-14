import unittest

from dashboard.data import filter_alerts, latest_alert_revisions, rank_alerts


class DashboardDataTests(unittest.TestCase):
    def setUp(self):
        self.rows = [
            {"alerta_id":"a","revision_alerta":1,"run_id":"r","modelo_version":"m","enfermedad":"dengue","anio":2025,"semana_epidemiologica":2,"horizonte_semanas":2,"provincia_id":"09","probabilidad_brote":0.8},
            {"alerta_id":"a","revision_alerta":2,"run_id":"r","modelo_version":"m","enfermedad":"dengue","anio":2025,"semana_epidemiologica":2,"horizonte_semanas":2,"provincia_id":"09","probabilidad_brote":0.3},
            {"alerta_id":"b","revision_alerta":1,"run_id":"r","modelo_version":"m","enfermedad":"dengue","anio":2025,"semana_epidemiologica":2,"horizonte_semanas":2,"provincia_id":"01","probabilidad_brote":0.7},
        ]

    def test_latest_revision_wins_and_filter_scopes(self):
        rows = filter_alerts(self.rows, run_id="r", model_version="m", disease="dengue", origin="2025|02", horizon=2)
        self.assertEqual(2, len(rows))
        self.assertEqual(0.3, next(r for r in rows if r["alerta_id"] == "a")["probabilidad_brote"])

    def test_ranking_descending_then_id(self):
        ranked = rank_alerts(latest_alert_revisions(self.rows))
        self.assertEqual(["01", "09"], [r["provincia_id"] for r in ranked])


if __name__ == "__main__":
    unittest.main()
