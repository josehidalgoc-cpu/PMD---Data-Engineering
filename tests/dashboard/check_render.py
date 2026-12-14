import json
import os
from pathlib import Path
from streamlit.testing.v1 import AppTest

root=Path('/app')
manifest=json.loads((root/'outputs/real/model-manifest.json').read_text())
analytics=json.loads((root/'outputs/real/dashboard-analytics.json').read_text())
assert len(analytics['importances'])==6
for key, items in analytics['importances'].items():
    assert len(items)==len(manifest['selected'][key]['used_features'])
    assert abs(sum(r['importance'] for r in items)-1)<1e-9
app=AppTest.from_file('/app/dashboard/app.py',default_timeout=120).run()
checks=[]
for disease,horizon in [('dengue',2),('leptospirosis',4)]:
    next(x for x in app.selectbox if x.label=='Enfermedad').set_value(disease)
    next(x for x in app.selectbox if x.label=='Horizonte').set_value(horizon)
    app.run()
    assert not app.exception,str(app.exception)
    assert [t.label for t in app.tabs]==['Panorama','Análisis temporal','Modelos','Fuentes','Trazabilidad']
    assert len(app.get('plotly_chart'))==6
    assert sum(x.value.count('data-ranking-row') for x in app.markdown)==24
    assert len(app.dataframe)>=2
    assert len(app.dataframe[0].value)==6
    assert sum('class="ar-trace-table"' in x.value for x in app.markdown)==2
    actual={m.label:m.value for m in app.metric}
    active_run=next(x for x in app.selectbox if x.label=='run_id').value
    active_version=next(x for x in app.selectbox if x.label=='modelo_version').value
    persisted=[json.loads(line) for line in Path(os.environ['ALERTS_PATH']).read_text().splitlines() if line.strip()]
    expected_count=sum(row.get('modo')=='real' and row.get('run_id')==active_run and
                       row.get('modelo_version')==active_version for row in persisted)
    assert actual['Alertas materializadas']==f'{expected_count:,}'
    expected=manifest['selected'][f'{disease}/h={horizon}']['test']
    for label,key in [('Recall','recall'),('F1','f1'),('AUC ROC','roc_auc')]:
        assert actual[label]==f'{expected[key]:.3f}',(label,actual[label])
    checks.append({'disease':disease,'horizon':horizon,'charts':6,'ranking':24,'metrics_match_manifest':True})
next(x for x in app.selectbox if x.label=='Vista del mapa').set_value('Agua estancada (%)')
app.run()
assert not app.exception, str(app.exception)
assert len(app.get('plotly_chart'))==6
assert sum(x.value.count('data-ranking-row') for x in app.markdown)==24
next(x for x in app.selectbox if x.label=='Vista del mapa').set_value('Riesgo')
app.run()
assert not app.exception, str(app.exception)
print(json.dumps({'passed':checks,'map_views':['Riesgo','Agua estancada (%)'],'importance_models':6,'channels':{k:len(v) for k,v in analytics['channels'].items()}},ensure_ascii=False))
