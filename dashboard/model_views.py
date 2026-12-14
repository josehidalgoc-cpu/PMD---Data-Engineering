"""Plotly views over existing evaluation and read-only ML exports."""
import json
from pathlib import Path

import pandas as pd
import plotly.graph_objects as go

from dashboard.data import filter_alerts

INK, TEAL, MIST = '#123B4A', '#1F7A8C', '#F5F8F8'
PLOT_CONFIG = {'displaylogo': False, 'displayModeBar': 'hover', 'modeBarButtonsToRemove': ['lasso2d', 'select2d'], 'scrollZoom': False}


def read_versioned_json(path, version, mode):
    target = Path(path)
    if not target.exists():
        return None
    payload = json.loads(target.read_text(encoding='utf8'))
    if payload.get('model_version') != version or payload.get('mock') != (mode == 'mock'):
        return None
    return payload


def evaluation_table(manifest):
    rows = []
    for key, value in manifest.get('selected', {}).items():
        if not isinstance(value, dict) or not value.get('test'):
            continue
        disease, horizon = key.split('/h=')
        test = value['test']
        rows.append({'Enfermedad': disease.capitalize(), 'Semanas': int(horizon),
                     'Modelo': value['algorithm'], 'N test': test['n'],
                     'Recall': test['recall'], 'F1': test['f1'], 'AUC': test['roc_auc']})
    return pd.DataFrame(rows)


def styled(fig, height=360):
    fig.update_layout(height=height, margin=dict(l=12, r=12, t=36, b=12),
                      paper_bgcolor='white', plot_bgcolor='white',
                      font=dict(family='IBM Plex Sans', size=13, color=INK),
                      hoverlabel=dict(bgcolor='white',font=dict(family='IBM Plex Sans',size=13),bordercolor='#D9DEE0'),
                      legend=dict(orientation='h',y=1.1,font=dict(size=12)),
                      xaxis=dict(showgrid=False,zeroline=False,tickfont=dict(size=12)),
                      yaxis=dict(gridcolor='#EDF1F1',zeroline=False,tickfont=dict(size=12),nticks=5))
    return fig


def confusion_figure(metrics):
    m = metrics['matriz_confusion']
    fig = go.Figure(go.Heatmap(z=[[m['tn'], m['fp']], [m['fn'], m['tp']]],
        x=['Sin brote', 'Brote'], y=['Sin brote', 'Brote'], texttemplate='%{z:d}',
        colorscale=[[0, MIST], [1, TEAL]], colorbar=dict(title='N'),
        hovertemplate='Observado: %{y}<br>Predicción: %{x}<br>N: %{z}<extra></extra>'))
    fig.update_xaxes(title='Predicción del modelo')
    fig.update_yaxes(title='Etiqueta observada', autorange='reversed')
    return styled(fig, 380)


def feature_label(name):
    labels = {'temperatura_media_c_t': 'Temperatura (°C)', 'humedad_media_pct_t': 'Humedad (%)',
              'agua_estancada_area_elegible_pct_t': 'Agua en área elegible (%)',
              'densidad_poblacional_t': 'Densidad (hab/km²)',
              'lluvia_suma_t_menos_1_a_4': 'Lluvia acumulada · t−1 a t−4 (mm)'}
    if name in labels:
        return labels[name]
    for prefix, label in [('lluvia', 'Lluvia'), ('casos_dengue', 'Casos de dengue'),
                          ('casos_leptospirosis', 'Casos de leptospirosis')]:
        if name.startswith(prefix+'_t_menos_'):
            lag = name.rsplit('_', 1)[1]
            return f'{label} · t−{lag}' + (' (mm)' if prefix == 'lluvia' else '')
    return name


def importance_figure(items):
    table = pd.DataFrame(items).sort_values('importance')
    fig = go.Figure(go.Bar(x=table.importance, y=[feature_label(name) for name in table.feature], orientation='h',
                          marker_color=TEAL, hovertemplate='%{y}<br>Importancia: %{x:.4f}<extra></extra>'))
    fig.update_xaxes(title='Importancia por reducción de impureza', rangemode='tozero')
    fig.update_yaxes(automargin=True, tickmode='array', tickvals=[feature_label(name) for name in table.feature])
    return styled(fig, max(350, 25 * len(items) + 80))


def channel_series(hist, analytics, disease, pid, cutoff):
    records = analytics.get('channels', {}).get(disease, [])
    channel = pd.DataFrame(records, columns=analytics['channel_columns']).rename(columns={
        '_t_pid': 'provincia_id', 'anio_objetivo': 'anio', 'semana_objetivo': 'semana_epidemiologica'})
    series = hist[(hist.provincia_id == pid) &
                  (pd.to_datetime(hist.fecha_inicio_semana) <= pd.Timestamp(cutoff))].copy()
    return series.merge(channel, on=['provincia_id', 'anio', 'semana_epidemiologica'],
                        how='left', validate='one_to_one').sort_values('fecha_inicio_semana').tail(52)


def channel_figure(series, disease):
    cases = series[f'casos_{disease}']
    fig = go.Figure()
    fig.add_trace(go.Scatter(x=series.fecha_inicio_semana, y=series.canal_endemico,
        name='Canal endémico (media + 2 DE)', connectgaps=False,
        line=dict(color=TEAL, width=2, dash='dash')))
    fig.add_trace(go.Scatter(x=series.fecha_inicio_semana, y=cases, name='Casos observados',
        connectgaps=False, line=dict(color=INK, width=2)))
    fig.update_yaxes(title='Casos semanales', rangemode='tozero', tickformat=',d')
    fig.update_layout(legend=dict(orientation='h', y=1.15))
    return styled(fig, 340)


def heatmap_table(rows, run, version, disease, horizon, origin):
    historic = filter_alerts(rows, run_id=run, model_version=version, disease=disease, horizon=horizon)
    historic = [r for r in historic if f"{r['anio']}|{int(r['semana_epidemiologica']):02}" <= origin]
    if not historic:
        return pd.DataFrame()
    data = pd.DataFrame([{'Provincia': r['provincia'],
                          'Semana': f"{r['anio']} · SE {int(r['semana_epidemiologica']):02}",
                          'Score': r.get('probabilidad_brote')} for r in historic])
    return data.pivot(index='Provincia', columns='Semana', values='Score').sort_index().sort_index(axis=1)


def heatmap_figure(table):
    fig = go.Figure(go.Heatmap(z=table.values, x=list(table.columns), y=list(table.index),
        zmin=0, zmax=1, colorscale=[[0, MIST], [.3, '#F2D675'], [.7, '#E07B39'], [1, '#9E2A2B']],
        hoverongaps=False, colorbar=dict(title='Score'),
        hovertemplate='%{y}<br>%{x}<br>Score: %{z:.2f}<extra></extra>'))
    fig.update_yaxes(autorange='reversed', automargin=True, tickmode='array', tickvals=list(table.index))
    fig.update_xaxes(title='Semana de origen', type='category')
    return styled(fig, max(350, 22 * len(table) + 100))


def render_evaluation(st, manifest, analytics, disease, horizon):
    if not manifest:
        st.info('Sin manifiesto de evaluación para esta versión.')
        return
    selected = manifest.get('selected', {}).get(f'{disease}/h={horizon}', {})
    metrics = selected.get('test') if isinstance(selected, dict) else None
    if metrics:
        st.caption(f"{selected['algorithm']} · Prueba 2025–2026 · N = {metrics['n']:,}")
    left, right = st.columns([1, 1.4], gap='large')
    with left:
        with st.container(key='model-metrics'):
            cols = st.columns(3)
            for col, (label, key) in zip(cols, [('Recall', 'recall'), ('F1', 'f1'), ('AUC ROC', 'roc_auc')]):
                value = (metrics or {}).get(key)
                col.metric(label, f'{value:.3f}' if value is not None else '—')
        st.subheader('Matriz de confusión')
        if metrics:
            st.plotly_chart(confusion_figure(metrics), width='stretch', key='model-confusion', config=PLOT_CONFIG)
        else:
            st.info('Sin métricas de prueba para esta combinación.')
    with right:
        st.subheader('Importancia de variables')
        items = (analytics or {}).get('importances', {}).get(f'{disease}/h={horizon}')
        if items:
            st.plotly_chart(importance_figure(items), width='stretch', key='model-importances', config=PLOT_CONFIG)
        else:
            st.info('Importancias no disponibles para este modelo.')
    with st.container(key='horizons-section'):
        st.subheader('Comparación de horizontes')
        st.dataframe(evaluation_table(manifest), hide_index=True, width='stretch',
                     column_config={name: st.column_config.NumberColumn(format='%.3f') for name in ['Recall', 'F1', 'AUC']})
