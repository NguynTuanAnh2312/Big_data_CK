"""Optional local API over the same serve/ extract (design section 8). Run: uvicorn api.main:app --port 8000 (from v2_app/).

Endpoints: GET /health, GET /series?level=, GET /forecast?series=&origin=&variant=&quantiles=. Household (L4) series are never
listed or served; the DuckDB connection is opened once in the lifespan handler and every request uses its own cursor.
"""
import json
import os
from contextlib import asynccontextmanager
from pathlib import Path

import duckdb
from fastapi import FastAPI, HTTPException, Query

SERVE = Path(os.environ.get('V2_SERVE_DIR', Path(__file__).resolve().parents[1] / 'serve'))
K_MIN = 5
STATE = {}


@asynccontextmanager
async def lifespan(app):
    con = duckdb.connect(database=':memory:')
    for t in ('dim_public', 'agg_forecasts'):
        con.execute(f"CREATE VIEW {t} AS SELECT * FROM read_parquet('{(SERVE / f'{t}.parquet').as_posix()}')")
    bad = con.execute(f'SELECT count(*) FROM dim_public WHERE level > 3 OR n_households < {K_MIN}').fetchone()[0]
    if bad:
        raise RuntimeError(f'serve extract violates the k = {K_MIN} rule ({bad} series)')
    STATE['con'] = con
    STATE['public'] = set(con.execute('SELECT unique_id FROM dim_public').df()['unique_id'])
    STATE['lineage'] = json.loads((SERVE / 'lineage.json').read_text(encoding='utf-8'))
    yield
    con.close()
    STATE.clear()


app = FastAPI(title='V2 forecast factory API', version='1.0', lifespan=lifespan)


@app.get('/health')
def health():
    lin = STATE['lineage']
    return {'status': 'ok', 'serve_run_id': lin['run_id'], 'n_public_series': len(STATE['public']), 'final_system': lin['final_system']}


@app.get('/series')
def series(level: int | None = Query(None, ge=0, le=4)):
    if level == 4:
        raise HTTPException(status_code=403, detail='household series (L4) are never served')
    cur = STATE['con'].cursor()
    try:
        sql = 'SELECT unique_id, level, n_households FROM dim_public' + (' WHERE level = ?' if level is not None else '') + ' ORDER BY level, unique_id'
        return cur.execute(sql, [level] if level is not None else []).df().to_dict('records')
    finally:
        cur.close()


@app.get('/forecast')
def forecast(series: str, origin: str, variant: str = 'final', quantiles: bool = True):
    if series not in STATE['public']:
        raise HTTPException(status_code=404, detail='unknown or non-public series')
    if variant not in STATE['lineage']['variants']:
        raise HTTPException(status_code=400, detail=f"variant must be one of {sorted(STATE['lineage']['variants'])}")
    cols = 'ds, h, yhat' + (', lo80, hi80, lo95, hi95' if quantiles else '')
    cur = STATE['con'].cursor()
    try:
        df = cur.execute(f'SELECT {cols} FROM agg_forecasts WHERE unique_id = ? AND origin = CAST(? AS TIMESTAMP) AND variant = ? ORDER BY h',
                         [series, origin, variant]).df()
    finally:
        cur.close()
    if df.empty:
        raise HTTPException(status_code=404, detail='no forecast for this origin')
    df['ds'] = df['ds'].astype(str)
    df = df.astype(object).where(df.notna(), None)          # SN48 has no interval: NaN -> JSON null
    return {'series': series, 'origin': origin, 'variant': variant, 'unit': 'kWh per half hour',
            'issued': f'{origin} 00:00 UTC, data up to the previous day', 'rows': df.to_dict('records')}
