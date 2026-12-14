"""AfterRain presentation: province geometry, territorial ranking and observations."""
from html import escape
import math

import pandas as pd
import plotly.graph_objects as go
from plotly.subplots import make_subplots

from dashboard.model_views import styled, PLOT_CONFIG

RISK = {'bajo': '#F2D675', 'medio': '#E07B39', 'alto': '#9E2A2B', 'sin datos': '#D9DEE0'}


def provincial_map(geo, selected, horizon):
    scores = {r['provincia_id']: r for r in selected}
    fig = go.Figure()
    for level, color in RISK.items():
        for islands, subplot in [(False, 'mapbox'), (True, 'mapbox2')]:
            records = []
            for feature in geo['features']:
                p = feature['properties']
                alert = scores.get(p['provincia_id'], {})
                if (p['provincia_id'] == '20') != islands:
                    continue
                if (alert.get('nivel_riesgo') or 'sin datos') == level:
                    records.append((p, alert))
            if records:
                fig.add_trace(go.Choroplethmapbox(geojson=geo,
                    locations=[p['provincia_id'] for p, _ in records],
                    featureidkey='properties.provincia_id', z=[1] * len(records),
                    zmin=0, zmax=1, colorscale=[[0, color], [1, color]],
                    marker=dict(line=dict(color='#58717A', width=.7), opacity=.95),
                    customdata=[[p['provincia'], r.get('probabilidad_brote'), level.capitalize(), horizon]
                                for p, r in records],
                    hovertemplate='<b>%{customdata[0]}</b><br>Score: %{customdata[1]:.2f}<br>Riesgo: %{customdata[2]}<br>Horizonte: %{customdata[3]} semanas<extra></extra>',
                    name=level.capitalize(), subplot=subplot, showscale=False,
                    showlegend=not islands, legendgroup=level))
    fig.update_layout(mapbox=dict(style='white-bg', center=dict(lat=-1.65, lon=-78.5), zoom=5.85,
                                  domain=dict(x=[0, 1], y=[0, 1])),
        mapbox2=dict(style='white-bg', center=dict(lat=-.7, lon=-90.8), zoom=4.9,
                     domain=dict(x=[.015, .25], y=[.025, .29])),
        legend=dict(orientation='h', x=.02, y=1, title=None, bgcolor='rgba(255,255,255,.9)'),
        dragmode='pan')
    fig.add_shape(type='rect', xref='paper', yref='paper', x0=.01, x1=.255, y0=.02, y1=.32,
                  line=dict(color='#D9DEE0', width=1), layer='above')
    fig.add_annotation(x=.025, y=.315, xref='paper', yref='paper', text='Galápagos',
                       showarrow=False, xanchor='left', font=dict(size=12))
    styled(fig, 560)
    fig.update_layout(margin=dict(l=0, r=0, t=0, b=0), legend=dict(x=.02, y=.99))
    return fig


def ranking_html(ranked):
    rows = []
    for i, r in enumerate(ranked, 1):
        score = float(r['probabilidad_brote'])
        level = r['nivel_riesgo']
        color = RISK.get(level, RISK['sin datos'])
        rows.append(f'<tr data-ranking-row><td class="rank">{i:02}</td>'
            f'<td class="territory" title="{escape(r["provincia"], quote=True)}">{escape(r["provincia"])}</td>'
            f'<td class="score"><div class="score-value">{score:.2f}</div>'
            f'<div class="score-track"><span style="width:{score * 100:.4f}%;background:{color}"></span></div></td>'
            f'<td class="risk"><span class="risk-dot" style="background:{color}"></span>{escape(level.capitalize())}</td></tr>')
    return '<div class="ar-ranking" data-afterrain-ranking><table aria-label="Ranking territorial"><thead><tr><th>#</th><th>Provincia</th><th class="score">Score</th><th>Riesgo</th></tr></thead><tbody>'+''.join(rows)+'</tbody></table></div>'


def observations_figure(series, disease):
    fig = make_subplots(specs=[[{'secondary_y': True}]])
    fig.add_trace(go.Bar(x=series.fecha_inicio_semana, y=series.lluvia_mm, name='Lluvia (mm)',
        marker_color='#9CCDD6', hovertemplate='%{x|%d %b %Y}<br>Lluvia: %{y:.1f} mm<extra></extra>'), secondary_y=False)
    fig.add_trace(go.Scatter(x=series.fecha_inicio_semana, y=series[f'casos_{disease}'],
        name='Casos observados', mode='lines', connectgaps=False, line=dict(color='#123B4A', width=2),
        hovertemplate='%{x|%d %b %Y}<br>Casos: %{y:,.0f}<extra></extra>'), secondary_y=True)
    maximum = pd.to_numeric(series[f'casos_{disease}'], errors='coerce').max()
    maximum = 0 if pd.isna(maximum) else float(maximum)
    fig.update_yaxes(title_text='Lluvia (mm)', secondary_y=False, showgrid=False, rangemode='tozero')
    fig.update_yaxes(title_text='Casos', secondary_y=True, range=[0, max(1, maximum)*1.12],
                     dtick=max(1, math.ceil(maximum/4)), tickformat=',d')
    return styled(fig, 340)
