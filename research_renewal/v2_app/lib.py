"""Shared data access for the V2 dashboard: one in-process DuckDB over serve/*.parquet, with a privacy guard at load time,
plus serve/facts.json (project-level numbers copied from committed evidence by build_facts.py).

Every page reads through q(); the connection is a process-wide singleton (st.cache_resource) and every query opens its own
cursor, so concurrent sessions never share a cursor. Query results are cached for an hour (st.cache_data).
"""
import json
import os
import re
from pathlib import Path

import duckdb
import pandas as pd
import streamlit as st

_LOADED_MTIME = os.path.getmtime(__file__)   # streamlit_app.py reloads this module when the file is newer

HERE = Path(__file__).resolve().parent
SERVE = Path(os.environ.get('V2_SERVE_DIR', HERE / 'serve'))
K_MIN = 5
REQUIRED = ['dim_public', 'agg_actuals', 'agg_forecasts', 'eval_daily_level', 'eval_daily_series', 'eval_level', 'selection_public',
            'selection_share', 'tests', 'recon_delta', 'curve_groups', 'curve_fit', 'curve_by_N']
OPTIONAL = ['scaling_summary', 'scaling_strong', 'sizeup', 'scaling_weak', 'partition_sweep', 'runs', 'interval_calibration']
SERIES_TABLES = ['agg_actuals', 'agg_forecasts', 'eval_daily_series', 'selection_public']
METER_ID = re.compile(r'MAC\d{6}')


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
    # Bounded resources: the extract is 80 MB, but DuckDB's defaults (80% of RAM, one thread per logical CPU) over-allocate on a
    # busy laptop or a 1 GB cloud container and fail with "Allocation failure". Spill to a temp dir instead of failing.
    con = duckdb.connect(database=':memory:', config={'memory_limit': os.environ.get('V2_DUCKDB_MEMORY', '1GB'),
                                                       'threads': int(os.environ.get('V2_DUCKDB_THREADS', '2')),
                                                       'preserve_insertion_order': False})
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


@st.cache_data(ttl='1h', max_entries=300, show_spinner=False)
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


# ---------------------------------------------------------------- facts.json (project numbers with sources)
@st.cache_resource
def facts():
    p = SERVE / 'facts.json'
    if not p.exists():
        return None
    text = p.read_text(encoding='utf-8')
    if METER_ID.search(text):
        raise PrivacyError('facts.json contains a raw meter id')
    return json.loads(text)


def fact(key, default=None):
    f = facts()
    return f['numbers'].get(key, {}).get('value', default) if f else default


def fact_source(*keys):
    f = facts()
    if not f:
        return ''
    srcs = []
    for k in keys:
        s = f['numbers'].get(k, {}).get('source', '')
        s = s.split(' → ')[0].split(':row=')[0]
        if s and s not in srcs:
            srcs.append(s)
    return '; '.join(srcs)


def frame(*path):
    f = facts()
    node = f
    for p in path:
        node = node[p]
    return pd.DataFrame(node)


# ---------------------------------------------------------------- hierarchy and forecasts
def variant_label(v):
    return lineage()['variants'].get(v, {}).get('label', v)


def public_series():
    return q('SELECT unique_id, level, parent_id, tariff, acorn_grp, feeder_id, n_households, mean_load_scale, s48_mae '
             'FROM dim_public ORDER BY level, unique_id')


def node(uid):
    ps = public_series()
    return ps[ps['unique_id'] == uid].iloc[0]


def children(uid):
    ps = public_series()
    return ps[ps['parent_id'] == uid]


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


def origin_caption(origin):
    o = pd.Timestamp(origin)
    return (f'Phát hành 00:00 UTC ngày {o:%d/%m/%Y}, chỉ dùng dữ liệu đến hết {o - pd.Timedelta(days=1):%d/%m/%Y}; '
            f'dự báo 48 nửa giờ từ {o:%d/%m} 00:00 đến {o + pd.Timedelta(days=1):%d/%m} 00:00. Đơn vị: kWh mỗi nửa giờ. '
            'Giờ London mùa đông trùng UTC.')
