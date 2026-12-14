"""Read-only export for the UI: existing ML channel function and saved tree models.

Run with the existing Spark runtime; never fits or overwrites a model.
"""
import argparse
import json
from pathlib import Path

from pyspark.ml import PipelineModel
from ml.riesgo_justin.features import build_endemic_channels
from ml.riesgo_justin.spark import create_spark


def export(mode):
    root = Path(__file__).resolve().parents[1]
    manifest_path = root / f'outputs/{mode}/model-manifest.json'
    if mode == 'mock' and not manifest_path.exists():
        manifest_path = root / 'models/mock-v2/manifest.json'
    manifest = json.loads(manifest_path.read_text(encoding='utf8'))
    if manifest['mock'] != (mode == 'mock'):
        raise ValueError('Manifest mode mismatch')
    spark = create_spark()
    try:
        observations = spark.read.parquet(manifest['source']).cache()
        columns = ['_t_pid', 'anio_objetivo', 'semana_objetivo',
                   '_years_observed', '_baseline_mean', '_baseline_sd', 'canal_endemico']
        channels = {}
        for disease in ('dengue', 'leptospirosis'):
            # Exactly the function used by build_labels; no dashboard reimplementation.
            frame = build_endemic_channels(observations, disease).select(*columns)
            channels[disease] = [list(r) for r in frame.collect()]
        importances, unavailable = {}, {}
        for key, selected in manifest['selected'].items():
            if not isinstance(selected, dict) or not selected.get('path'):
                continue
            try:
                model = PipelineModel.load(selected['path'])
                assembler, tree = model.stages[-2:]
                names = list(assembler.getInputCols())
                values = tree.featureImportances.toArray().tolist()
                original = selected['used_features']
                if names != [f'{name}__imputado' for name in original] or len(values) != len(original):
                    raise ValueError('Feature order differs from the persisted assembler')
                importances[key] = [{'feature': name, 'importance': value}
                                    for name, value in zip(original, values)]
            except Exception as exc:
                unavailable[key] = type(exc).__name__
        payload = {'model_version': manifest['model_version'], 'mock': manifest['mock'],
                   'dataset_sha256': manifest.get('dataset_sha256'),
                   'channel_method': 'ml.riesgo_justin.features.build_endemic_channels',
                   'channel_columns': columns, 'channels': channels,
                   'importances': importances, 'importance_unavailable': unavailable}
        target = root / f'outputs/{mode}/dashboard-analytics.json'
        target.parent.mkdir(parents=True, exist_ok=True)
        temporary = target.with_suffix('.tmp')
        temporary.write_text(json.dumps(payload, ensure_ascii=False, allow_nan=False), encoding='utf8')
        temporary.replace(target)
        print(json.dumps({'export': str(target), 'channel_rows': {k: len(v) for k, v in channels.items()},
                          'importance_models': len(importances), 'unavailable': unavailable}))
    finally:
        spark.stop()


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--mode', choices=['real', 'mock'], default='real')
    export(parser.parse_args().mode)
