"""Read-only pipeline traceability helpers over existing manifests and streaming state."""
from __future__ import annotations

from datetime import datetime, timezone
from html import escape
import json
from pathlib import Path
import sqlite3


def _read_json(path: Path) -> dict:
    try:
        if path.is_file():
            data = json.loads(path.read_text(encoding='utf-8'))
            return data if isinstance(data, dict) else {}
    except (OSError, json.JSONDecodeError):
        return {}
    return {}


def _read_sqlite_counts(path: Path) -> dict:
    if not path.is_file():
        return {}
    con = None
    try:
        con = sqlite3.connect(f'file:{path.resolve().as_posix()}?mode=ro', uri=True)
        events_total = con.execute('SELECT COUNT(*) FROM events').fetchone()[0]
        by_topic = {topic: count for topic, count in con.execute('SELECT topic, COUNT(*) FROM events GROUP BY topic').fetchall()}
        rejects_total = con.execute('SELECT COUNT(*) FROM rejects').fetchone()[0]
        outbox_total = con.execute('SELECT COUNT(*) FROM outbox').fetchone()[0]
        outbox_published = con.execute('SELECT COUNT(*) FROM outbox WHERE published = 1').fetchone()[0]
        outbox_pending = con.execute('SELECT COUNT(*) FROM outbox WHERE published = 0').fetchone()[0]
        return {
            'events_total': int(events_total),
            'events_by_topic': by_topic,
            'rejects_total': int(rejects_total),
            'outbox_total': int(outbox_total),
            'outbox_published': int(outbox_published),
            'outbox_pending': int(outbox_pending),
        }
    except sqlite3.Error:
        return {}
    finally:
        if con is not None:
            con.close()


def _format_utc(timestamp_seconds: float | None) -> str | None:
    if timestamp_seconds is None:
        return None
    return datetime.fromtimestamp(timestamp_seconds, tz=timezone.utc).strftime('%Y-%m-%d %H:%M:%S UTC')


def collect_traceability(
    root: Path,
    mode: str,
    run_id: str,
    model_version: str,
    rows: list[dict],
    context_rows: list[dict],
    selected: list[dict],
    ranked: list[dict],
    alert_path: str | Path,
    manifest: dict | None = None,
    analytics: dict | None = None,
    historical_rows: int | None = None,
) -> dict:
    """Assemble live JSONL counts and persisted execution metadata without probing services."""
    out_dir = root / 'outputs' / mode
    state_dir = root / 'streaming' / 'state'

    quality = _read_json(out_dir / 'quality.json')
    inventory = _read_json(out_dir / 'source-inventory.json')
    ingestion = _read_json(out_dir / 'ingestion.json')
    verification = _read_json(out_dir / 'model-verification.json')
    replay = _read_json(state_dir / f'{model_version}-replay.json')
    ready = _read_json(state_dir / f'{mode}-demo.ready')
    sqlite_stats = _read_sqlite_counts(state_dir / f'{model_version}.sqlite')

    files = inventory.get('files') if isinstance(inventory.get('files'), list) else []
    source_groups: dict[str, int] = {}
    for entry in files:
        if isinstance(entry, dict) and entry.get('path'):
            group = str(entry['path']).split('/', 1)[0]
            source_groups[group] = source_groups.get(group, 0) + 1

    alerts_file = Path(alert_path)
    alerts_mtime = None
    try:
        if alerts_file.is_file():
            alerts_mtime = _format_utc(alerts_file.stat().st_mtime)
    except OSError:
        alerts_mtime = None

    last_generated = max((r.get('generado_en') for r in context_rows if r.get('generado_en')), default=None)
    cut_date = max((r.get('fecha_corte') for r in context_rows if r.get('fecha_corte')), default=None)

    sample_source = ranked[0] if ranked else (selected[0] if selected else (context_rows[0] if context_rows else None))
    sample_alert = None
    if isinstance(sample_source, dict):
        score = sample_source.get('probabilidad_brote')
        sample_alert = {
            'identificador': sample_source.get('alerta_id'),
            'revision': sample_source.get('revision_alerta'),
            'enfermedad': str(sample_source.get('enfermedad', '—')).capitalize(),
            'provincia': sample_source.get('provincia'),
            'origen': f"{sample_source.get('anio')} · SE {int(sample_source.get('semana_epidemiologica', 0)):02}",
            'horizonte': f"{sample_source.get('horizonte_semanas')} semanas",
            'score': f'{float(score):.2f}' if score is not None else 'Sin score',
            'riesgo': str(sample_source.get('nivel_riesgo') or 'sin datos').capitalize(),
        }

    selected_models = {}
    if isinstance(manifest, dict) and isinstance(manifest.get('selected'), dict):
        selected_models = {k: v for k, v in manifest['selected'].items() if isinstance(v, dict)}

    return {
        'mode': mode,
        'run_id': run_id,
        'model_version': model_version,
        'live': {
            'alerts_path': str(alerts_file),
            'materialized_total': len(rows),
            'materialized_active': len(context_rows),
            'filtered_selected': len(selected),
            'last_generated_utc': last_generated,
            'alerts_file_mtime_utc': alerts_mtime,
            'cut_date': cut_date,
        },
        'history': {
            'historical_rows': quality.get('row_count') if quality.get('row_count') is not None else historical_rows,
            'fecha_inicio': quality.get('fecha_inicio'),
            'fecha_fin': quality.get('fecha_fin'),
            'source_files': len(files) if files else None,
            'source_groups': source_groups,
            'dataset_sha256': inventory.get('dataset_sha256') or (manifest or {}).get('dataset_sha256'),
            'pdfs_sha256_verified': ingestion.get('pdfs_sha256_verified'),
            'weekly_non_null_cases': ingestion.get('weekly_non_null_cases'),
            'replay_messages': replay.get('published_messages'),
            'replay_weeks': replay.get('weeks'),
            'kafka_events_in': sqlite_stats.get('events_total'),
            'kafka_events_by_topic': sqlite_stats.get('events_by_topic', {}),
            'kafka_rejects': sqlite_stats.get('rejects_total'),
            'outbox_generated': sqlite_stats.get('outbox_total'),
            'outbox_published': sqlite_stats.get('outbox_published'),
            'outbox_pending': sqlite_stats.get('outbox_pending'),
            'models_selected': len(selected_models) if selected_models else None,
            'trained_at_utc': (manifest or {}).get('trained_at_utc'),
            'persistence_verified': verification.get('persistence_verified'),
            'models_loaded': len(verification['models_loaded']) if isinstance(verification.get('models_loaded'), list) else None,
            'verified_at_utc': verification.get('verified_at'),
            'analytics_ready': bool(analytics),
            'importance_models': len((analytics or {}).get('importances', {})),
            'streaming_ready_run': ready.get('run_id'),
            'streaming_started_at': ready.get('started_at'),
        },
        'sample_alert': sample_alert,
    }


def _fmt_count(value) -> str:
    return f'{int(value):,}' if value is not None else 'No disponible'


def _kv_table_html(rows: list[tuple[str, str]]) -> str:
    body = ''.join(
        f'<tr><th>{escape(label)}</th><td>{escape(str(value))}</td></tr>'
        for label, value in rows
    )
    return f'<div class="ar-trace-card"><table class="ar-trace-table"><tbody>{body}</tbody></table></div>'


def render_traceability(st, trace: dict) -> None:
    """Render compact pipeline traceability separating live JSONL vs persisted run history."""
    live = trace['live']
    hist = trace['history']

    st.subheader('Arquitectura e interfaces locales')
    st.markdown(
        '<div class="ar-arch">'
        '<span class="ar-arch-step">Kafka</span><span class="ar-arch-arrow">→</span>'
        '<span class="ar-arch-step">Spark</span><span class="ar-arch-arrow">→</span>'
        '<span class="ar-arch-step">MLlib</span><span class="ar-arch-arrow">→</span>'
        '<span class="ar-arch-step">Kafka / JSONL</span><span class="ar-arch-arrow">→</span>'
        '<span class="ar-arch-step">Dashboard</span>'
        '</div>'
        '<div class="ar-links">'
        '<a href="http://localhost:8080" target="_blank" rel="noopener noreferrer">Spark Master UI (:8080)</a>'
        '<a href="http://localhost:8081" target="_blank" rel="noopener noreferrer">Spark Worker UI (:8081)</a>'
        '<a href="http://localhost:9870" target="_blank" rel="noopener noreferrer">HDFS NameNode UI (:9870)</a>'
        '<a href="http://localhost:9864" target="_blank" rel="noopener noreferrer">HDFS DataNode UI (:9864)</a>'
        '</div>',
        unsafe_allow_html=True,
    )
    st.caption('Puertos locales de Docker Compose. Este panel no consulta el socket Docker ni verifica disponibilidad remota de servicios.')

    with st.container(key='trace-section-live'):
        st.subheader('Indicadores en vivo · archivo consumido por el dashboard')
        with st.container(key='trace-live'):
            cols = st.columns(4)
            cols[0].metric('Alertas materializadas', _fmt_count(live['materialized_active']))
            cols[1].metric('En archivo JSONL', _fmt_count(live['materialized_total']))
            cols[2].metric('Filtro actual', _fmt_count(live['filtered_selected']))
            cols[3].metric('Corte epidemiológico', live['cut_date'] or '—')
        st.caption(
            f"Última generación en JSONL: {live['last_generated_utc'] or 'No disponible'} · "
            f"Archivo modificado: {live['alerts_file_mtime_utc'] or 'No disponible'}"
        )

    with st.container(key='trace-section'):
        topics = hist.get('kafka_events_by_topic') or {}
        topic_detail = ', '.join(f'{k}: {v:,}' for k, v in sorted(topics.items())) if topics else 'Sin desglose local'
        group_detail = ', '.join(f'{k}: {v}' for k, v in sorted((hist.get('source_groups') or {}).items()))

        left, right = st.columns([1.2, 1], gap='large')
        with left:
            st.subheader('Registro histórico de ejecución')
            st.caption('Manifiestos y estado persistido de la última corrida; no monitorea salud en vivo de contenedores.')
            period = f" ({hist['fecha_inicio']} → {hist['fecha_fin']})" if hist.get('fecha_inicio') and hist.get('fecha_fin') else ''
            sha = hist['dataset_sha256'][:12] if hist.get('dataset_sha256') else '—'
            sources_text = f"{_fmt_count(hist['source_files'])} archivos ({group_detail})" if hist.get('source_files') is not None else 'Fixture sintético / sin inventario real'
            if hist.get('pdfs_sha256_verified') is not None:
                sources_text += f" · {hist['pdfs_sha256_verified']} PDF verificados"
            models_text = f"{trace['model_version']} · {_fmt_count(hist['models_selected'])} modelos"
            if hist.get('persistence_verified'):
                models_text += f" · recarga verificada ({hist['models_loaded']})"

            run_rows = [
                ('Histórico procesado', f"{_fmt_count(hist['historical_rows'])} filas{period}"),
                ('Fuentes utilizadas', f"{sources_text} · sha256 {sha}"),
                ('Entrada Kafka', f"{_fmt_count(hist['kafka_events_in'])} eventos ({topic_detail}) · replay {_fmt_count(hist['replay_messages'])} · rechazos {_fmt_count(hist['kafka_rejects'])}"),
                ('Modelos MLlib activos', models_text),
                ('Alertas generadas / publicadas', f"Outbox {_fmt_count(hist['outbox_generated'])} · publicadas {_fmt_count(hist['outbox_published'])} · pendientes {_fmt_count(hist['outbox_pending'])}"),
                ('Marcas temporales', f"Entrenamiento: {hist.get('trained_at_utc') or '—'} · Inicio streaming: {hist.get('streaming_started_at') or '—'}"),
            ]
            st.markdown(_kv_table_html(run_rows), unsafe_allow_html=True)

        with right:
            st.subheader('Ejemplo de alerta materializada')
            st.caption('Registro real leído desde el archivo JSONL según el filtro activo.')
            sample = trace.get('sample_alert')
            if sample:
                sample_rows = [
                    ('Identificador', sample['identificador']),
                    ('Revisión', str(sample['revision'])),
                    ('Enfermedad', sample['enfermedad']),
                    ('Provincia', sample['provincia']),
                    ('Origen', sample['origen']),
                    ('Horizonte', sample['horizonte']),
                    ('Score / Riesgo', f"{sample['score']} ({sample['riesgo']})"),
                ]
                st.markdown(_kv_table_html(sample_rows), unsafe_allow_html=True)
            else:
                st.info('Sin alertas disponibles para mostrar un ejemplo.')
