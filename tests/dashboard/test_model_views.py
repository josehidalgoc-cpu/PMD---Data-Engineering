import json
import sqlite3
import tempfile
import unittest
from pathlib import Path

import pandas as pd

from dashboard.model_views import (read_versioned_json, evaluation_table, confusion_figure,
                                   channel_series, heatmap_table, importance_figure)
from dashboard.traceability import collect_traceability
from dashboard.ui import provincial_map, ranking_html


class ModelViewsTests(unittest.TestCase):
    def test_artifacts_cannot_mix_version_or_mode(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory)/'analytics.json'
            path.write_text(json.dumps({'model_version': 'real-v2', 'mock': False}), encoding='utf8')
            self.assertIsNone(read_versioned_json(path, 'real-v1', 'real'))
            self.assertIsNone(read_versioned_json(path, 'real-v2', 'mock'))
            self.assertIsNotNone(read_versioned_json(path, 'real-v2', 'real'))

    def test_metrics_and_matrix_preserve_stored_values_and_orientation(self):
        metrics = {'n': 20, 'recall': .6, 'f1': .5, 'roc_auc': .7,
                   'matriz_confusion': {'tn': 9, 'fp': 1, 'fn': 4, 'tp': 6}}
        table = evaluation_table({'selected': {'dengue/h=2': {'algorithm': 'GBT', 'test': metrics}}})
        self.assertEqual(.6, table.iloc[0]['Recall'])
        self.assertEqual(20, table.iloc[0]['N test'])
        self.assertEqual([[9, 1], [4, 6]], [list(r) for r in confusion_figure(metrics).data[0].z])

    def test_channel_uses_exported_ml_result_and_preserves_unknown_cases(self):
        hist = pd.DataFrame({'provincia_id': ['01', '01'], 'anio': [2025, 2025],
            'semana_epidemiologica': [1, 2], 'fecha_inicio_semana': ['2024-12-29', '2025-01-05'],
            'casos_dengue': [None, 99]})
        exported = {'channel_columns': ['_t_pid', 'anio_objetivo', 'semana_objetivo', 'canal_endemico'],
                    'channels': {'dengue': [['01', 2025, 1, 7.25], ['01', 2025, 2, None]]}}
        result = channel_series(hist, exported, 'dengue', '01', '2025-01-04')
        self.assertEqual(1, len(result))
        self.assertEqual(7.25, result.iloc[0].canal_endemico)
        self.assertTrue(pd.isna(result.iloc[0].casos_dengue))

    def test_heatmap_keeps_only_available_history_and_latest_revision(self):
        base = dict(run_id='r', modelo_version='v', enfermedad='dengue', horizonte_semanas=2,
                    anio=2026, provincia='Azuay', provincia_id='01')
        rows = [dict(base, alerta_id='a', revision_alerta=1, semana_epidemiologica=47, probabilidad_brote=.8),
                dict(base, alerta_id='a', revision_alerta=2, semana_epidemiologica=47, probabilidad_brote=.3),
                dict(base, alerta_id='b', revision_alerta=1, semana_epidemiologica=48, probabilidad_brote=None),
                dict(base, alerta_id='c', revision_alerta=1, semana_epidemiologica=49, probabilidad_brote=.9),
                dict(base, alerta_id='d', modelo_version='other', revision_alerta=1, semana_epidemiologica=46, probabilidad_brote=.7)]
        table = heatmap_table(rows, 'r', 'v', 'dengue', 2, '2026|48')
        self.assertEqual(['2026 · SE 47', '2026 · SE 48'], list(table.columns))
        self.assertEqual(.3, table.iloc[0, 0])
        self.assertTrue(pd.isna(table.iloc[0, 1]))

    def test_importance_chart_keeps_zero_and_exact_values(self):
        figure = importance_figure([{'feature': 'rain', 'importance': 0}, {'feature': 'cases', 'importance': 1}])
        self.assertEqual([0, 1], list(figure.data[0].x))
        self.assertEqual(['rain', 'cases'], list(figure.data[0].y))
        self.assertEqual(['rain', 'cases'], list(figure.layout.yaxis.tickvals))

    def test_map_preserves_polygons_and_isolates_galapagos_in_inset(self):
        geometry = {'type': 'Polygon', 'coordinates': [[[0, 0], [1, 0], [1, 1], [0, 0]]]}
        geo = {'type': 'FeatureCollection', 'features': [
            {'type': 'Feature', 'properties': {'provincia_id': pid, 'provincia': name}, 'geometry': geometry}
            for pid, name in [('01', 'Azuay'), ('20', 'Galápagos')]]}
        alerts = [{'provincia_id': pid, 'nivel_riesgo': 'bajo', 'probabilidad_brote': .2} for pid in ['01', '20']]
        fig = provincial_map(geo, alerts, 3)
        self.assertEqual((0, 1), fig.layout.mapbox.domain.y)
        self.assertEqual(['01'], list(fig.data[0].locations))
        self.assertEqual('mapbox2', fig.data[1].subplot)
        self.assertEqual(['20'], list(fig.data[1].locations))
        self.assertEqual(geometry, fig.data[1].geojson['features'][1]['geometry'])
        self.assertEqual(3, fig.data[1].customdata[0][3])

    def test_ranking_escapes_names_and_keeps_exact_bar_and_risk(self):
        html = ranking_html([{'provincia': '<A&B>', 'probabilidad_brote': .8, 'nivel_riesgo': 'alto'}])
        self.assertIn('&lt;A&amp;B&gt;', html)
        self.assertIn('width:80.0000%', html)
        self.assertIn('0.80', html)
        self.assertIn('Alto', html)
        self.assertIn('class="is-top"', html)
        self.assertIn('risk-chip risk-alto', html)

    def test_water_map_keeps_observed_percentages_and_unknown_island(self):
        geometry = {'type': 'Polygon', 'coordinates': [[[0, 0], [1, 0], [1, 1], [0, 0]]]}
        geo = {'type': 'FeatureCollection', 'features': [
            {'type': 'Feature', 'properties': {'provincia_id': pid, 'provincia': pid}, 'geometry': geometry}
            for pid in ['01', '02', '20']]}
        fig = provincial_map(geo, [], 2, 'Agua estancada (%)', {'01': 0.0, '02': 12.5, '20': float('nan')})
        self.assertEqual([0.0, 12.5], list(fig.data[0].z))
        self.assertEqual(12.5, fig.data[0].zmax)
        self.assertEqual('mapbox2', fig.data[1].subplot)
        self.assertEqual('Sin datos', fig.data[1].name)
        self.assertTrue(fig.data[1].showlegend)
        self.assertFalse(any(trace.name in ['Bajo', 'Medio', 'Alto'] for trace in fig.data))

    def test_water_map_missing_values_do_not_become_zero_measurements(self):
        geometry = {'type': 'Polygon', 'coordinates': [[[0, 0], [1, 0], [1, 1], [0, 0]]]}
        geo = {'type': 'FeatureCollection', 'features': [
            {'type': 'Feature', 'properties': {'provincia_id': '01', 'provincia': 'Azuay'}, 'geometry': geometry}]}
        fig = provincial_map(geo, [], 2, 'Agua estancada (%)', {'01': None})
        self.assertTrue(all(trace.name == 'Sin datos' for trace in fig.data))
        self.assertTrue(any('Sin observaciones SAR' in annotation.text for annotation in fig.layout.annotations))

    def test_traceability_reads_persisted_state_without_inventing_missing_data(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            out_dir = root / 'outputs' / 'real'
            state_dir = root / 'streaming' / 'state'
            out_dir.mkdir(parents=True)
            state_dir.mkdir(parents=True)

            (out_dir / 'quality.json').write_text(json.dumps({
                'row_count': 8688, 'fecha_inicio': '2019-12-29', 'fecha_fin': '2026-12-05',
            }), encoding='utf8')
            (out_dir / 'source-inventory.json').write_text(json.dumps({
                'dataset_sha256': 'abc123def456789',
                'files': [{'path': 'msp/a.pdf'}, {'path': 'chirps/rain.csv'}],
            }), encoding='utf8')
            (out_dir / 'model-verification.json').write_text(json.dumps({
                'persistence_verified': True, 'models_loaded': ['dengue/h=2'], 'verified_at': '2026-12-14T15:50:50Z',
            }), encoding='utf8')
            (state_dir / 'v1-replay.json').write_text(json.dumps({
                'published_messages': 96, 'weeks': [[2026, 48]],
            }), encoding='utf8')
            (state_dir / 'real-demo.ready').write_text(json.dumps({
                'run_id': 'run-1', 'started_at': '2026-12-14T15:51:32Z',
            }), encoding='utf8')

            db_path = state_dir / 'v1.sqlite'
            con = sqlite3.connect(db_path)
            con.execute('CREATE TABLE events(event_id TEXT PRIMARY KEY, topic TEXT)')
            con.execute('CREATE TABLE rejects(id INTEGER PRIMARY KEY)')
            con.execute('CREATE TABLE outbox(logical_key TEXT PRIMARY KEY, published INTEGER)')
            con.execute("INSERT INTO events VALUES ('e1', 'casos-reportados'), ('e2', 'clima')")
            con.execute('INSERT INTO outbox VALUES ("k1", 1), ("k2", 0)')
            con.commit()
            con.close()

            alerts_path = root / 'alerts.jsonl'
            alerts_path.write_text('{"alerta_id":"a1"}\n', encoding='utf8')
            sample = {
                'alerta_id': '01|2026|48|dengue|2|v1|run-1',
                'revision_alerta': 2,
                'enfermedad': 'dengue',
                'provincia': 'Azuay',
                'anio': 2026,
                'semana_epidemiologica': 48,
                'horizonte_semanas': 2,
                'probabilidad_brote': 0.74,
                'nivel_riesgo': 'alto',
                'fecha_corte': '2026-12-05',
                'generado_en': '2026-12-14T16:00:00Z',
            }
            trace = collect_traceability(
                root, 'real', 'run-1', 'v1', [sample], [sample], [sample], [sample], alerts_path,
                manifest={'trained_at_utc': '2026-12-14T15:15:42Z', 'selected': {'dengue/h=2': {'algorithm': 'GBT'}}},
                analytics={'importances': {'dengue/h=2': []}},
            )
            self.assertEqual(1, trace['live']['materialized_active'])
            self.assertEqual(8688, trace['history']['historical_rows'])
            self.assertEqual(2, trace['history']['source_files'])
            self.assertEqual(2, trace['history']['kafka_events_in'])
            self.assertEqual(1, trace['history']['outbox_published'])
            self.assertEqual(1, trace['history']['outbox_pending'])
            self.assertEqual('01|2026|48|dengue|2|v1|run-1', trace['sample_alert']['identificador'])
            self.assertEqual('0.74', trace['sample_alert']['score'])

            empty_trace = collect_traceability(Path(directory) / 'missing', 'mock', 'r', 'm', [], [], [], [], root / 'none.jsonl')
            self.assertIsNone(empty_trace['history']['kafka_events_in'])
            self.assertIsNone(empty_trace['sample_alert'])


if __name__ == '__main__':
    unittest.main()
