"""Streamlit dashboard. Mocks nunca se cargan silenciosamente como fallback."""
from __future__ import annotations

import json
import os
from pathlib import Path

import pandas as pd
import streamlit as st

from dashboard.data import filter_alerts, load_jsonl, rank_alerts
from dashboard.ui import provincial_map, ranking_html, observations_figure, PLOT_CONFIG
from dashboard.model_views import (read_versioned_json, render_evaluation, channel_series,
                                   channel_figure, heatmap_table, heatmap_figure)
from dashboard.traceability import collect_traceability, render_traceability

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


@st.cache_data(show_spinner=False)
def _model_json(path, version, mode, signature):
    return read_versioned_json(path, version, mode)


def model_artifact(path, version, mode):
    try:
        signature = path.stat().st_mtime_ns if path.exists() else None
        return _model_json(str(path), version, mode, signature)
    except (OSError, ValueError):
        return None


@st.fragment(run_every=10)
def refresh_alerts():
    path = Path(os.getenv("ALERTS_PATH", str(FIXTURE/"alertas-mock.jsonl")))
    signature = (path.stat().st_mtime_ns, path.stat().st_size) if path.exists() else None
    previous = st.session_state.get("_alerts_signature")
    st.session_state["_alerts_signature"] = signature
    if signature != previous:
        st.rerun()


def render_dashboard():
    from html import escape
    st.markdown((ROOT/'dashboard/assets/brand.css').read_text(encoding='utf8'), unsafe_allow_html=True)
    expected_mode = os.getenv('DATA_MODE', 'mock')
    with st.sidebar:
        st.header('Ajustes')
        with st.expander('Configuración técnica'):
            alert_path = st.text_input('Alertas JSONL', os.getenv('ALERTS_PATH', str(FIXTURE/'alertas-mock.jsonl')))
            geo_path = st.text_input('GeoJSON', os.getenv('GEOJSON_PATH_LOCAL', str(FIXTURE/'provincias-sin-geometria-mock.geojson')))
            historical = st.text_input('Histórico Parquet', os.getenv('HISTORICAL_PATH_LOCAL', str(FIXTURE/'historico-semanal')))
    rows = [r for r in load_jsonl(alert_path) if r.get('modo') == expected_mode]
    runtime = ROOT/'outputs/real/runtime.json'
    if expected_mode == 'real' and runtime.exists():
        version = json.loads(runtime.read_text(encoding='utf8'))['model_version']
        rows = [r for r in rows if r.get('modelo_version') == version]
    if not rows:
        st.info('Esperando alertas del pipeline.')
        st.stop()
    with st.sidebar.expander('Versión y ejecución'):
        run = st.selectbox('run_id', sorted({r.get('run_id', '') for r in rows}))
        model = st.selectbox('modelo_version', sorted({r.get('modelo_version', '') for r in rows}))
    context_rows = [r for r in rows if r.get('run_id') == run and r.get('modelo_version') == model]
    if not context_rows:
        st.info('Sin alertas para esta ejecución y versión.')
        st.stop()
    cut = max(r['fecha_corte'] for r in context_rows)
    logo = (ROOT/'dashboard/assets/logo.svg').read_text(encoding='utf8')
    mode_label = 'Datos reales' if expected_mode == 'real' else 'Datos simulados'
    st.markdown(f'<div class="ar-header"><div class="ar-brand">{logo}<h1>AfterRain</h1></div><div class="ar-context"><span>{mode_label}</span><span>Corte <b>{escape(cut)}</b></span></div></div>', unsafe_allow_html=True)
    with st.container(key='global-filters'):
        a, b, c, d = st.columns([2, 2, 2, 1], gap='medium', vertical_alignment='bottom')
        disease = a.selectbox('Enfermedad', sorted({r['enfermedad'] for r in rows}), format_func=str.capitalize)
        origins = sorted({f"{r['anio']}|{int(r['semana_epidemiologica']):02}" for r in rows})
        origin = b.selectbox('Semana de origen', origins, index=len(origins)-1, format_func=lambda v: v.replace('|', ' · SE '))
        horizon = c.selectbox('Horizonte', sorted({int(r['horizonte_semanas']) for r in rows}), format_func=lambda h: f'{h} semanas')
        d.button('Actualizar alertas', type='primary', width='stretch')
    selected = filter_alerts(rows, run_id=run, model_version=model, disease=disease, origin=origin, horizon=horizon)
    if not selected:
        st.info('Sin alertas para estos filtros.')
        st.stop()
    current = selected[0]
    st.markdown('<div class="ar-notice">Evaluación retrospectiva sin calibración sanitaria. No constituye un aviso epidemiológico oficial. Limitaciones en Fuentes.</div>', unsafe_allow_html=True)
    manifest_path = ROOT/f'outputs/{expected_mode}/model-manifest.json'
    if expected_mode == 'mock' and not manifest_path.exists():
        manifest_path = ROOT/f'models/{model}/manifest.json'
    manifest = model_artifact(manifest_path, model, expected_mode)
    analytics = model_artifact(ROOT/f'outputs/{expected_mode}/dashboard-analytics.json', model, expected_mode)
    panorama, temporal, models, sources, traceability = st.tabs(['Panorama', 'Análisis temporal', 'Modelos', 'Fuentes', 'Trazabilidad'])
    ranked = rank_alerts(selected)
    with panorama:
        with st.container(key='summary'):
            metrics = st.columns(4)
            metrics[0].metric('Provincias evaluadas', f'{len(ranked)} / 24')
            metrics[1].metric('Riesgo alto', sum(r.get('nivel_riesgo') == 'alto' for r in selected))
            metrics[2].metric('Primera prioridad', ranked[0]['provincia'] if ranked else 'Sin datos')
            metrics[3].metric('Semana objetivo', f"{current['anio_objetivo']} · SE {current['semana_objetivo']:02}")
        left, right = st.columns([1.65, 1], gap='large')
        with left:
            title, control = st.columns([1.7, 1], vertical_alignment='bottom')
            title.subheader('Mapa provincial')
            map_view = control.selectbox('Vista del mapa', ['Riesgo', 'Agua estancada (%)'],
                                         key='map-view', label_visibility='collapsed')
            title.caption('Riesgo de brote' if map_view == 'Riesgo' else 'SAR · área observada elegible')
            try:
                geo = _geojson(geo_path)
                if not all(f.get('geometry') for f in geo.get('features', [])):
                    st.info('Cartografía provincial sin geometrías disponibles.')
                else:
                    water = None
                    if map_view == 'Agua estancada (%)':
                        water_history = _history(historical)
                        week = water_history[(water_history.anio == current['anio']) &
                            (water_history.semana_epidemiologica == current['semana_epidemiologica'])]
                        water = dict(zip(week.provincia_id, week.agua_estancada_pct))
                    st.plotly_chart(provincial_map(geo, selected, horizon, map_view, water),
                                    width='stretch', config=PLOT_CONFIG, key='provincial-map')
            except Exception as exc:
                st.error(f'No se pudo cargar el mapa: {exc}')
        with right:
            st.subheader('Ranking de riesgo')
            if ranked:
                st.markdown(ranking_html(ranked), unsafe_allow_html=True)
                table = pd.DataFrame([{'Provincia': r['provincia'], 'Score': r['probabilidad_brote'], 'Riesgo': r['nivel_riesgo'].capitalize()} for r in ranked])
                st.download_button('Descargar ranking', table.to_csv(index_label='Prioridad').encode('utf-8-sig'), f'afterrain-{disease}-{origin.replace("|", "-")}.csv', 'text/csv')
            else:
                st.info('Sin scores disponibles.')
    hist_row_count = None
    with temporal:
        try:
            hist = _history(historical)
            hist_row_count = len(hist)
            names = {r['provincia_id']: r['provincia'] for r in selected}
            selector, _ = st.columns([1, 2])
            pid = selector.selectbox('Provincia', sorted(names), format_func=names.get, key='province')
            series = hist[(hist.provincia_id == pid) & (pd.to_datetime(hist.fecha_inicio_semana) <= pd.Timestamp(current['fecha_fin_semana']))].sort_values(['anio', 'semana_epidemiologica']).tail(52)
            left, right = st.columns(2, gap='large')
            with left:
                st.subheader('Casos y lluvia observados')
                st.plotly_chart(observations_figure(series, disease), width='stretch', config=PLOT_CONFIG, key='observed-cases-rain')
            with right:
                st.subheader('Canal endémico')
                if analytics:
                    endemic = channel_series(hist, analytics, disease, pid, current['fecha_fin_semana'])
                    st.plotly_chart(channel_figure(endemic, disease), width='stretch', config=PLOT_CONFIG, key='endemic-channel')
                else:
                    st.info('Canal no disponible para esta versión.')
        except Exception as exc:
            st.error(f'No se pudo leer la serie: {exc}')
        with st.container(key='heatmap-section'):
            heatmap = heatmap_table(rows, run, model, disease, horizon, origin)
            st.subheader(f'Alertas históricas · {len(heatmap.columns)} semanas disponibles')
            if not heatmap.empty:
                st.plotly_chart(heatmap_figure(heatmap), width='stretch', config=PLOT_CONFIG, key='historical-alerts')
            else:
                st.info('Sin alertas históricas para estos filtros.')
    with models:
        render_evaluation(st, manifest, analytics, disease, horizon)
    with sources:
        st.subheader('Cobertura del histórico')
        quality_path = ROOT/f'outputs/{expected_mode}/quality.json'
        quality = json.loads(quality_path.read_text(encoding='utf8')) if quality_path.exists() else {}
        a, b = st.columns([1, 1], gap='large')
        with a:
            if quality:
                st.write(f"{quality.get('row_count', '—'):,} registros provinciales semanales")
                nulls = quality.get('null_counts', {})
                fields = {'casos_dengue':'Casos de dengue', 'casos_leptospirosis':'Casos de leptospirosis', 'lluvia_mm':'Lluvia (mm)', 'temperatura_media_c':'Temperatura (°C)', 'humedad_media_pct':'Humedad (%)', 'agua_estancada_pct':'Agua en área elegible (%)', 'densidad_poblacional':'Densidad (hab/km²)'}
                st.dataframe(pd.DataFrame([{'Variable': label, 'Nulos': nulls.get(key)} for key, label in fields.items()]), hide_index=True, width='stretch')
            else:
                st.write('Fixture sintético de pruebas.')
        with b:
            with st.expander('Limitaciones metodológicas', expanded=True):
                st.markdown('- Publicación histórica no verificada; no se acredita operación as-of.\n- SAR: porcentaje del área observada elegible, con cobertura parcial; no equivale al porcentaje provincial total.\n- Casos desconocidos y lluvia faltante permanecen nulos. Open-Meteo representa un punto por provincia.\n- Densidad de referencia 2022 y máscara JRC posterior; calendario MSP pendiente de verificación completa.\n- Recall bajo en leptospirosis. Scores no calibrados para decisiones sanitarias.\n- ROC y Precision–Recall omitidas: no hay pares score–etiqueta guardados; no se recalcula la evaluación.\n- El mapa de calor contiene solo alertas disponibles, sin interpolación ni semanas añadidas.')
        with st.container(key='methods-section'):
            with st.expander('Métodos y procedencia'):
                st.write('Canal endémico: función original del ML; media + 2 desviaciones muestrales de la misma semana y provincia, mínimo dos años observados. Para 2025–2026, referencia congelada en 2020–2024. No se imputan huecos en las series.')
                st.write('Importancias: reducción de impureza del modelo persistido; no expresan causalidad. Métricas y matrices: manifiesto de prueba temporal, sin modificar selección o umbrales.')
                st.json({key: quality.get(key) for key in ['fecha_inicio', 'fecha_fin', 'methods', 'contract_exceptions']})
    with traceability:
        trace = collect_traceability(
            ROOT, expected_mode, run, model, rows, context_rows, selected, ranked,
            alert_path, manifest=manifest, analytics=analytics, historical_rows=hist_row_count,
        )
        render_traceability(st, trace)


def main():
    st.set_page_config(page_title='AfterRain · vigilancia provincial', layout='wide', initial_sidebar_state='collapsed')
    refresh_alerts()
    render_dashboard()


if __name__ == '__main__':
    main()
