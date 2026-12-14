import json
import tempfile
import unittest
from pathlib import Path

import pandas as pd

from dashboard.model_views import (read_versioned_json, evaluation_table, confusion_figure,
                                   channel_series, heatmap_table, importance_figure)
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


if __name__ == '__main__':
    unittest.main()
