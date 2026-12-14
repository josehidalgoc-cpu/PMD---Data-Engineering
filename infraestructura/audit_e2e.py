"""Independent evidence from persisted Parquet, Kafka capture, state and Streamlit."""
import hashlib
import json
import os
import sqlite3
from pathlib import Path

import pyarrow.dataset as ds
from streamlit.testing.v1 import AppTest

ROOT = Path('/app')
mode = os.getenv('DATA_MODE', 'real')
runtime = json.loads((ROOT/'outputs/real/runtime.json').read_text()) if mode == 'real' else {'model_version':'mock-v2'}
version = runtime['model_version']
alerts = [json.loads(s) for s in (ROOT/f'streaming/output/alertas-{mode}.jsonl').read_text().splitlines() if s]
alerts = [r for r in alerts if r['modelo_version'] == version]
assert alerts and all(r['modo'] == mode and r['probabilidad_brote'] is not None for r in alerts)
assert len({r['alerta_id'] for r in alerts}) == len(alerts)
assert all(0 <= r['probabilidad_brote'] <= 1 for r in alerts)
kafka_file = ROOT/'outputs/validation/kafka-alerts.jsonl'
kafka = [json.loads(s) for s in kafka_file.read_text().splitlines() if s.startswith('{')]
captured = {(r['alerta_id'], r['revision_alerta']) for r in kafka}
assert all((r['alerta_id'], r['revision_alerta']) in captured for r in alerts)
db = sqlite3.connect(ROOT/f'streaming/state/{version}.sqlite')
counts = {name:db.execute(f'SELECT count(*) FROM {name}').fetchone()[0] for name in ['events','current','rejects','outbox']}
counts['unpublished'] = db.execute('SELECT count(*) FROM outbox WHERE published=0').fetchone()[0]
assert counts['rejects'] == counts['unpublished'] == 0
hist = ds.dataset(ROOT/f'outputs/{mode}/historico-dashboard.parquet',format='parquet',partitioning='hive').to_table().to_pandas()
assert len(hist.provincia_id.unique()) == 24
assert not hist.duplicated(['provincia_id','anio','semana_epidemiologica']).any()
geo = json.loads((ROOT/f'outputs/{mode}/provincias.geojson').read_text())
assert len(geo['features']) == 24
assert {f['properties']['provincia_id'] for f in geo['features']} == set(hist.provincia_id)
assert all(f['geometry']['type'] in ['Polygon','MultiPolygon'] for f in geo['features'])
os.environ.update(ALERTS_PATH=f'/app/streaming/output/alertas-{mode}.jsonl',
                  GEOJSON_PATH_LOCAL=f'/app/outputs/{mode}/provincias.geojson',
                  HISTORICAL_PATH_LOCAL=f'/app/outputs/{mode}/historico-dashboard.parquet')
app = AppTest.from_file('/app/dashboard/app.py',default_timeout=120).run()
assert not app.exception, str(app.exception)
filter_results=[]
for disease in ['dengue','leptospirosis']:
    for horizon in [2,3,4]:
        next(x for x in app.selectbox if x.label == 'Enfermedad').set_value(disease)
        next(x for x in app.selectbox if x.label == 'Horizonte').set_value(horizon)
        app.run()
        assert not app.exception, str(app.exception)
        assert len(app.get('plotly_chart')) == 2
        table=app.dataframe[0].value
        assert len(table) > 0 and table['Score'].notna().all()
        filter_results.append({'disease':disease,'horizon':horizon,'ranking_rows':len(table)})
evidence={'mode':mode,'model_version':version,'alerts':len(alerts),'kafka_confirmed':True,
          'state':counts,'historical_rows':len(hist),'geo_provinces':24,'filters':filter_results,
          'alerts_sha256':hashlib.sha256((ROOT/f'streaming/output/alertas-{mode}.jsonl').read_bytes()).hexdigest()}
target=ROOT/f'docs/evidencias/e2e-{mode}.json'
target.write_text(json.dumps(evidence,indent=2))
print(json.dumps(evidence))
