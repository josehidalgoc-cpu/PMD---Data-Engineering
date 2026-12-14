"""Content-addressed versions shared by batch, training, streaming and replay."""
import hashlib
import json
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]


def versions(dataset_sha256):
    data_code = b''.join((ROOT / name).read_bytes().replace(b'\r\n', b'\n') for name in (
        'ml/riesgo_justin/prepare_sources.py', 'ml/riesgo_justin/real_batch.py',
        'procesamiento/batch/integrar_historico.py', 'ingesta/msp/extraer_tablas.py',
        'ingesta/msp/extraer_graficos_dengue.py', 'ingesta/msp/construir_serie_semanal.py',
        'ingesta/msp/unir_series.py'))
    model_code = b''.join((ROOT / name).read_bytes().replace(b'\r\n', b'\n') for name in (
        'ml/riesgo_justin/training.py', 'ml/riesgo_justin/features.py',
        'ml/riesgo_justin/validation.py', 'ml/riesgo_justin/schemas.py'))
    data_id = dataset_sha256[:12] + '-' + hashlib.sha256(data_code).hexdigest()[:8]
    return {'dataset_sha256': dataset_sha256, 'data_version': data_id,
            'historical_path': '/processed/historico-semanal-versiones/' + data_id,
            'model_version': 'real-a08ba63-' + data_id + '-' + hashlib.sha256(model_code).hexdigest()[:8]}


def current():
    return json.loads((ROOT / 'outputs/real/runtime.json').read_text())


if __name__ == '__main__':
    print(current()['model_version'])
