"""Shared data access for the V2 dashboard: one in-process DuckDB over serve/*.parquet, with a privacy guard at load time.

Every page reads through q(); the connection is a process-wide singleton (st.cache_resource) and every query opens its own
cursor, so concurrent sessions never share a cursor. Query results are cached for an hour (st.cache_data).
"""
import json
import os
from pathlib import Path

import duckdb
import pandas as pd
import streamlit as st

HERE = Path(__file__).resolve().parent
SERVE = Path(os.environ.get('V2_SERVE_DIR', HERE / 'serve'))
K_MIN = 5
REQUIRED = ['dim_public', 'agg_actuals', 'agg_forecasts', 'eval_daily_level', 'eval_daily_series', 'eval_level', 'selection_public',
            'selection_share', 'tests', 'recon_delta', 'curve_groups', 'curve_fit', 'curve_by_N']
OPTIONAL = ['scaling_summary', 'scaling_strong', 'sizeup', 'scaling_weak', 'partition_sweep', 'runs', 'interval_calibration']
SERIES_TABLES = ['agg_actuals', 'agg_forecasts', 'eval_daily_series', 'selection_public']
COLORS = {'actual': '#1f2328', 'forecast': '#2a78d6', 'sn48': '#d4a017', 'd14g': '#2f9e6e', 'bu': '#8a5cd1', 'rbgbm': '#c2408a',
          'alert': '#e0662f', 'muted': '#59636e'}
VARIANT_COLORS = {'final': COLORS['forecast'], 'd14g': COLORS['d14g'], 'rbgbm': COLORS['rbgbm'], 'bu': COLORS['bu'], 'sn48': COLORS['sn48']}
LEVEL_NAMES = {0: 'L0 Tổng', 1: 'L1 Tariff', 2: 'L2 Tariff×ACORN', 3: 'L3 Pseudo-feeder (proxy)', 4: 'L4 Hộ (chỉ thống kê gộp)'}


class PrivacyError(RuntimeError):
    """Raised when the extract would expose a series below the aggregation threshold or a household (design section 5)."""


def privacy_guard(con, present):
    bad = con.execute(f'SELECT count(*) FROM dim_public WHERE level > 3 OR n_households < {K_MIN}').fetchone()[0]
    if bad:
        raise PrivacyError(f'dim_public has {bad} series with level > 3 or fewer than {K_MIN} households')
    for t in SERIES_TABLES:
        if t in present:
            n = con.execute(f'SELECT count(*) FROM {t} WHERE unique_id NOT IN (SELECT unique_id FROM dim_public)').fetchone()[0]
            if n:
                raise PrivacyError(f'{t} has {n} rows of non-public series')
    for t in present:
        cols = set(con.execute(f'DESCRIBE {t}').df()['column_name'])
        if t.startswith('curve') and {'y', 'ds'} <= cols:
            raise PrivacyError(f'{t} carries a load series of a random group')


def open_db(serve=None):
    serve = Path(serve or SERVE)
    con = duckdb.connect(database=':memory:')
    present = []
    for t in REQUIRED + OPTIONAL:
        p = serve / f'{t}.parquet'
        if p.exists():
            con.execute(f"CREATE VIEW {t} AS SELECT * FROM read_parquet('{p.as_posix()}')")
            present.append(t)
        elif t in REQUIRED:
            raise FileNotFoundError(f'missing serve table {p}')
    privacy_guard(con, present)
    lin = json.loads((serve / 'lineage.json').read_text(encoding='utf-8'))
    return con, present, lin


@st.cache_resource
def db():
    return open_db()


@st.cache_data(ttl='1h', max_entries=200, show_spinner=False)
def q(sql, params=None):
    con = db()[0]
    cur = con.cursor()
    try:
        return cur.execute(sql, params or []).df()
    finally:
        cur.close()


def has(table):
    return table in db()[1]


def lineage():
    return db()[2]


def variant_label(v):
    return lineage()['variants'].get(v, {}).get('label', v)


def origin_caption(origin):
    o = pd.Timestamp(origin)
    return (f'Phát hành 00:00 UTC ngày {o:%d/%m/%Y}; dữ liệu đến hết {o - pd.Timedelta(days=1):%d/%m/%Y}; '
            f'dự báo 48 nửa giờ {o:%d/%m} 00:30 → {o + pd.Timedelta(days=1):%d/%m} 00:00. Đơn vị: kWh mỗi nửa giờ.')


def add_band(fig, x, lo, hi, rgba, name):
    """Uncertainty band the Plotly way: an invisible upper trace, then the lower one filled to it."""
    import plotly.graph_objects as go
    fig.add_trace(go.Scatter(x=x, y=hi, mode='lines', line=dict(width=0), hoverinfo='skip', showlegend=False))
    fig.add_trace(go.Scatter(x=x, y=lo, mode='lines', line=dict(width=0), fill='tonexty', fillcolor=rgba, hoverinfo='skip', name=name))


def rgba(hex_color, alpha):
    h = hex_color.lstrip('#')
    return f'rgba({int(h[0:2], 16)},{int(h[2:4], 16)},{int(h[4:6], 16)},{alpha})'


def public_series():
    return q('SELECT unique_id, level, parent_id, tariff, acorn_grp, feeder_id, n_households, mean_load_scale, s48_mae '
             'FROM dim_public ORDER BY level, unique_id')


def eval_origins():
    return pd.to_datetime(q('SELECT DISTINCT origin FROM agg_forecasts ORDER BY origin')['origin']).tolist()


def default_origin():
    """A day with a clear peak: the EVAL origin whose Total actual maximum is the highest."""
    d = q("SELECT f.origin, max(a.y) AS peak FROM (SELECT DISTINCT origin FROM agg_forecasts) f "
          "JOIN agg_actuals a ON a.level = 0 AND a.ds > f.origin AND a.ds <= f.origin + INTERVAL 1 DAY "
          "GROUP BY f.origin ORDER BY peak DESC LIMIT 1")
    return pd.Timestamp(d['origin'].iloc[0]) if len(d) else eval_origins()[0]


def forecast(unique_id, origin, variants):
    return q('SELECT variant, ds, h, yhat, lo80, hi80, lo95, hi95 FROM agg_forecasts WHERE unique_id = ? AND origin = ? '
             'AND list_contains(?, variant) ORDER BY variant, ds', [unique_id, pd.Timestamp(origin), list(variants)])


def actuals(unique_id, start, end):
    return q('SELECT ds, y FROM agg_actuals WHERE unique_id = ? AND ds > ? AND ds <= ? ORDER BY ds',
             [unique_id, pd.Timestamp(start), pd.Timestamp(end)])


def forecast_figure(unique_id, origin, variants, evaluation_mode, history_days=2, title=None):
    """Actuals (history only in operations mode), P50 of each variant, 80/95% bands of the first variant that has them."""
    import plotly.graph_objects as go
    o = pd.Timestamp(origin)
    end = o + pd.Timedelta(days=1) if evaluation_mode else o
    act = actuals(unique_id, o - pd.Timedelta(days=history_days), end)
    fc = forecast(unique_id, o, variants)
    fig = go.Figure()
    banded = False
    for v in variants:
        f = fc[fc['variant'] == v]
        if f.empty:
            continue
        col = VARIANT_COLORS.get(v, COLORS['forecast'])
        if not banded and f['hi95'].notna().all():
            add_band(fig, f['ds'], f['lo95'], f['hi95'], rgba(col, 0.10), f'Dải 95% ({variant_label(v)})')
            add_band(fig, f['ds'], f['lo80'], f['hi80'], rgba(col, 0.22), f'Dải 80% ({variant_label(v)})')
            banded = True
        fig.add_trace(go.Scatter(x=f['ds'], y=f['yhat'], mode='lines', line=dict(color=col, width=2,
                                 dash='dot' if v == 'sn48' else 'solid'), name=f'P50 {variant_label(v)}'))
    fig.add_trace(go.Scatter(x=act['ds'], y=act['y'], mode='lines', line=dict(color=COLORS['actual'], width=1.6), name='Thực tế'))
    fig.add_vline(x=o, line=dict(color=COLORS['muted'], width=1, dash='dash'))
    fig.update_layout(height=420, margin=dict(l=10, r=10, t=40 if title else 10, b=10), title=title,
                      legend=dict(orientation='h', yanchor='bottom', y=1.02, x=0), yaxis_title='kWh / nửa giờ', hovermode='x unified')
    return fig
