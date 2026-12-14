"""Streamlit dashboard. Mocks nunca se cargan silenciosamente como fallback."""
from __future__ import annotations

import json
import os
from pathlib import Path

import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
from plotly.subplots import make_subplots
import streamlit as st

from dashboard.data import filter_alerts, load_jsonl, rank_alerts

ROOT = Path(__file__).resolve().parents[1]
FIXTURE = ROOT / "contratos" / "fixtures"


def _simplify_open(points, tolerance: float):
    """Douglas-Peucker for one open ring segment; coordinates stay lon/lat."""
    if len(points) <= 2:
        return points
    x1, y1 = points[0]
    x2, y2 = points[-1]
    dx, dy = x2 - x1, y2 - y1
    denom = dx * dx + dy * dy
    best_index, best_distance = None, -1.0
    for index, (x, y) in enumerate(points[1:-1], 1):
        if denom:
            t = max(0.0, min(1.0, ((x - x1) * dx + (y - y1) * dy) / denom))
            px, py = x1 + t * dx, y1 + t * dy
        else:
            px, py = x1, y1
        distance = (x - px) ** 2 + (y - py) ** 2
        if distance > best_distance:
            best_index, best_distance = index, distance
    if best_index is None or best_distance <= tolerance * tolerance:
        return [points[0], points[-1]]
    left = _simplify_open(points[:best_index + 1], tolerance)
    right = _simplify_open(points[best_index:], tolerance)
    return left[:-1] + right


def _simplify_ring(ring, tolerance: float):
    points = [tuple(point) for point in ring]
    closed = len(points) > 3 and points[0] == points[-1]
    if not closed:
        return [list(point) for point in _simplify_open(points, tolerance)]
    points = points[:-1]
    if len(points) <= 3:
        return [list(point) for point in (*points, points[0])]
    first = points[0]
    pivot = max(range(1, len(points)), key=lambda i: (points[i][0] - first[0]) ** 2 + (points[i][1] - first[1]) ** 2)
    first_half = _simplify_open(points[:pivot + 1], tolerance)
    second_half = _simplify_open(points[pivot:] + [first], tolerance)
    simplified = first_half[:-1] + second_half[:-1]
    unique = list(dict.fromkeys(simplified))
    if len(unique) < 3:
        unique = points[:3]
    return [list(point) for point in (*unique, unique[0])]


def _simplify_geojson(geo, tolerance: float = 0.01):
    """Reduce oversized province outlines for dashboard rendering only."""
    simplified = json.loads(json.dumps(geo))
    for feature in simplified.get("features", []):
        geometry = feature.get("geometry") or {}
        kind, coordinates = geometry.get("type"), geometry.get("coordinates", [])
        if kind == "Polygon":
            geometry["coordinates"] = [_simplify_ring(ring, tolerance) for ring in coordinates]
        elif kind == "MultiPolygon":
            geometry["coordinates"] = [[_simplify_ring(ring, tolerance) for ring in polygon]
                                       for polygon in coordinates]
    return simplified


@st.cache_data(show_spinner=False)
def _geojson(path: str):
    geo = json.loads(Path(path).read_text(encoding="utf-8"))
    if Path(path).stat().st_size > 2_000_000:
        return _simplify_geojson(geo)
    return geo


@st.cache_data(show_spinner=False)
def _history(path: str):
    import pyarrow.dataset as ds
    return ds.dataset(path, format="parquet", partitioning="hive").to_table().to_pandas()


@st.fragment(run_every=10)
def refresh_alerts():
    path = Path(os.getenv("ALERTS_PATH", str(FIXTURE/"alertas-mock.jsonl")))
    signature = (path.stat().st_mtime_ns, path.stat().st_size) if path.exists() else None
    previous = st.session_state.get("_alerts_signature")
    st.session_state["_alerts_signature"] = signature
    if signature != previous:
        st.rerun()


def render_dashboard():
    st.markdown((ROOT/'dashboard/assets/brand.css').read_text(), unsafe_allow_html=True)
    logo = (ROOT/'dashboard/assets/logo.svg').read_text()
    st.markdown(f'<div class="afterrain-brand">{logo}<div><strong>AfterRain</strong><span>Vigilancia experimental de brotes post-inundación · Ecuador</span></div></div>', unsafe_allow_html=True)
    st.title("Prioridad de intervención")
    st.caption("Dengue y leptospirosis · horizontes de 2 a 4 semanas · scores experimentales, sin calibración sanitaria")
    expected_mode = os.getenv('DATA_MODE', 'mock')
    st.sidebar.header('Explorar el riesgo')
    st.sidebar.button('Actualizar alertas')
    with st.sidebar.expander('Configuración técnica'):
        alert_path = st.text_input('Alertas JSONL', os.getenv('ALERTS_PATH', str(FIXTURE/'alertas-mock.jsonl')))
        geo_path = st.text_input('GeoJSON', os.getenv('GEOJSON_PATH_LOCAL', str(FIXTURE/'provincias-sin-geometria-mock.geojson')))
        historical = st.text_input('Histórico Parquet', os.getenv('HISTORICAL_PATH_LOCAL', str(FIXTURE/'historico-semanal')))
    rows = [r for r in load_jsonl(alert_path) if r.get('modo') == expected_mode]
    if expected_mode == 'real':
        runtime = ROOT/'outputs/real/runtime.json'
        if runtime.exists():
            version = json.loads(runtime.read_text())['model_version']
            rows = [r for r in rows if r.get('modelo_version') == version]
    if not rows:
        st.info('Esperando alertas del pipeline para el modo seleccionado.')
        st.stop()
    with st.sidebar.expander('Versión y ejecución'):
        run = st.selectbox('run_id', sorted({r.get('run_id', '') for r in rows}))
        model = st.selectbox('modelo_version', sorted({r.get('modelo_version', '') for r in rows}))
    disease = st.sidebar.selectbox('Enfermedad', sorted({r['enfermedad'] for r in rows}), format_func=str.capitalize)
    origins = sorted({f"{r['anio']}|{int(r['semana_epidemiologica']):02}" for r in rows})
    origin = st.sidebar.selectbox('Semana de origen', origins, index=len(origins)-1, format_func=lambda v: v.replace('|', ' · SE '))
    horizon = st.sidebar.selectbox('Horizonte', sorted({int(r['horizonte_semanas']) for r in rows}), format_func=lambda h: f'{h} semanas')
    selected = filter_alerts(rows, run_id=run, model_version=model, disease=disease, origin=origin, horizon=horizon)
    if not selected:
        st.info('No hay alertas que coincidan con estos filtros.')
        st.stop()
    current = selected[0]
    st.caption(f"{'REAL · retrospectivo' if expected_mode == 'real' else 'MOCK · datos simulados'} · Origen {current['anio']}, SE {current['semana_epidemiologica']:02} → objetivo {current['anio_objetivo']}, SE {current['semana_objetivo']:02} · Corte {current['fecha_corte']}")
    if expected_mode == 'real':
        st.caption('Publicación histórica no verificada. SAR: porcentaje del área observada elegible; cobertura parcial. Estos resultados no son un aviso epidemiológico oficial.')
    ranked = rank_alerts(selected)
    metrics = st.columns(3)
    metrics[0].metric('Provincias con score', f'{len(ranked)} / 24')
    metrics[1].metric('Riesgo alto', sum(r.get('nivel_riesgo') == 'alto' for r in selected))
    metrics[2].metric('Primera prioridad', ranked[0]['provincia'] if ranked else 'Sin datos')
    left, right = st.columns([3, 2])
    with left:
        st.subheader('Mapa de riesgo')
        try:
            geo = _geojson(geo_path)
            if not all(f.get('geometry') for f in geo.get('features', [])):
                st.info('La cartografía configurada no contiene geometrías provinciales.')
            else:
                scores = {r['provincia_id']: r for r in selected}
                data = []
                for f in geo['features']:
                    p = f['properties']; r = scores.get(p['provincia_id'], {})
                    data.append({'provincia_id': p['provincia_id'], 'provincia': p['provincia'],
                                 'nivel': r.get('nivel_riesgo') or 'sin datos', 'score': r.get('probabilidad_brote')})
                fig = px.choropleth_mapbox(pd.DataFrame(data), geojson=geo, locations='provincia_id',
                    featureidkey='properties.provincia_id', color='nivel',
                    color_discrete_map={'bajo': '#F2D675', 'medio': '#E07B39', 'alto': '#9E2A2B', 'sin datos': '#D9DEE0'},
                    category_orders={'nivel': ['bajo', 'medio', 'alto', 'sin datos']},
                    hover_name='provincia', hover_data={'provincia_id': False, 'score': ':.2f'},
                    mapbox_style='carto-positron', zoom=4.6, center={'lat': -1.5, 'lon': -79.4}, opacity=0.85)
                fig.update_layout(height=330, margin=dict(l=0,r=0,t=0,b=0), legend=dict(orientation='h', y=1.02), font=dict(family='IBM Plex Sans',color='#10252D'))
                st.plotly_chart(fig, width='stretch')
                st.caption('Galápagos: desplaza el mapa hacia el oeste. Sin observación se muestra en gris.')
        except Exception as exc:
            st.error(f'No se pudo cargar el mapa: {exc}')
    with right:
        st.subheader('Ranking de riesgo')
        if ranked:
            table = pd.DataFrame([{'Provincia': r['provincia'], 'Score': r['probabilidad_brote'], 'Riesgo': r['nivel_riesgo'].capitalize()} for r in ranked])
            table.index = table.index + 1
            st.dataframe(table, width='stretch', height=330, column_config={'Score': st.column_config.NumberColumn('Score',format='%.2f')})
            st.download_button('Descargar ranking', table.to_csv(index_label='Prioridad').encode('utf-8-sig'), f'afterrain-{disease}-{origin.replace("|","-")}.csv', 'text/csv')
        else:
            st.info('Sin scores disponibles en este corte.')
    st.subheader('Casos y lluvia observados')
    try:
        hist = _history(historical)
        names = {r['provincia_id']: r['provincia'] for r in selected}
        pid = st.selectbox('Provincia', sorted(names), format_func=names.get, key='province')
        # Limit the chart by the actual origin date, including within the same year.
        series = hist[(hist.provincia_id == pid) & (pd.to_datetime(hist.fecha_inicio_semana) <= pd.Timestamp(current['fecha_fin_semana']))].sort_values(['anio','semana_epidemiologica']).tail(52)
        case_col = 'casos_dengue' if disease == 'dengue' else 'casos_leptospirosis'
        fig = make_subplots(specs=[[{'secondary_y': True}]])
        fig.add_trace(go.Bar(x=series.fecha_inicio_semana, y=series.lluvia_mm, name='Lluvia (mm)',marker_color='#9CCDD6'), secondary_y=False)
        fig.add_trace(go.Scatter(x=series.fecha_inicio_semana,y=series[case_col],name='Casos semanales',mode='lines',connectgaps=False,line=dict(color='#123B4A',width=2)),secondary_y=True)
        fig.update_layout(height=260,margin=dict(l=0,r=0,t=15,b=0),paper_bgcolor='#FFFFFF',plot_bgcolor='#FFFFFF',legend=dict(orientation='h',y=1.15),font=dict(family='IBM Plex Sans',color='#10252D'))
        fig.update_yaxes(title_text='Lluvia (mm)',secondary_y=False,showgrid=False,rangemode='tozero')
        import math
        observed_cases = pd.to_numeric(series[case_col], errors='coerce').dropna()
        max_cases = float(observed_cases.max()) if len(observed_cases) else 0.0
        fig.update_yaxes(title_text='Casos',secondary_y=True,gridcolor='#EDF1F1',range=[0,max(1,max_cases)*1.12],dtick=max(1,math.ceil(max_cases/4)),tickformat=',d')
        st.plotly_chart(fig,width='stretch')
        st.caption('52 semanas hasta el origen seleccionado. Los huecos son datos desconocidos; cero indica observación confirmada.')
    except Exception as exc:
        st.error(f'No se pudo leer el histórico: {exc}')
    with st.expander('Calidad y procedencia'):
        quality = ROOT/f'outputs/{expected_mode}/quality.json'
        if quality.exists():
            report=json.loads(quality.read_text())
            st.write('Disponibilidad histórica: desconocida. Evaluación retrospectiva; no acredita anticipación operativa.')
            st.json({k:report.get(k) for k in ['row_count','fecha_inicio','fecha_fin','null_counts','methods','contract_exceptions']})
        else:
            st.write('Fixture sintético determinista para pruebas de software; no representa desempeño epidemiológico.')


def main():
    st.set_page_config(page_title='AfterRain · riesgo provincial', layout='wide')
    refresh_alerts()
    render_dashboard()


if __name__ == '__main__':
    main()
