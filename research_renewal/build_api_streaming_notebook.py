"""Build 27_api_streaming_cpu.ipynb (V2, optional: local FastAPI over serve/ and a Structured Streaming replay monitor)."""

import hashlib
import json
import pprint
import subprocess
from pathlib import Path

HERE = Path(__file__).resolve().parent
TARGET = HERE / '27_api_streaming_cpu.ipynb'
PROTOCOL_PATH = HERE / 'protocol_v2.json'
APP_DIR = HERE / 'v2_app'
FILES = {p.relative_to(APP_DIR).as_posix(): p.read_text(encoding='utf-8')
         for d in ('api', 'stream') for p in sorted((APP_DIR / d).rglob('*.py')) if '__pycache__' not in p.parts}
try:
    PROTOCOL_COMMIT = subprocess.run(['git', 'rev-list', '-n', '1', 'v2-protocol'], cwd=HERE, capture_output=True,
                                     text=True, check=True).stdout.strip()
    BUILD_COMMIT = subprocess.run(['git', 'rev-parse', 'HEAD'], cwd=HERE, capture_output=True, text=True, check=True).stdout.strip()
except (OSError, subprocess.CalledProcessError):
    PROTOCOL_COMMIT = BUILD_COMMIT = 'unknown'
FILES_SHA256 = hashlib.sha256(json.dumps(FILES, sort_keys=True).encode('utf-8')).hexdigest()
NB18_DATA_SHA256 = '196a0b014bbbad8b092f115a30100962be8e34028c063bf7d26b3a3d7f958ac5'


def md(text):
    return {'cell_type': 'markdown', 'metadata': {}, 'source': text.strip('\n')}


def code(text):
    return {'cell_type': 'code', 'metadata': {}, 'execution_count': None, 'outputs': [], 'source': text.strip('\n')}


CELLS = []
CELLS.append(md(r'''
# NB27 — API local và streaming replay (tùy chọn, chỉ CPU)

Hai thành phần tùy chọn của tầng serving (mục 8 của thiết kế), cùng đọc bản trích `serve/` của NB26:

1. **FastAPI** (`api/main.py`): `GET /health`, `GET /series?level=` (không bao giờ liệt kê L4), `GET /forecast?series=&origin=` (48 dòng, có khoảng 80/95%). Notebook kiểm các endpoint và quy tắc riêng tư bằng `TestClient`, rồi đo độ trễ p50/p95 trong tiến trình (chưa tính mạng).
2. **Streaming replay** (`stream/monitor.py`): mỗi "ngày mô phỏng" số thực được ghi thành một tệp Parquet. Spark `readStream` (`maxFilesPerTrigger = 1`) đọc từng tệp, `foreachBatch` chấm với dự báo day-ahead rồi ghi `monitor/`, gồm sai số theo ngày, cảnh báo vượt P90 và nMAE trượt 7 ngày.
   - **Tiêu chí xong:** kết quả streaming khớp `eval` batch của hệ thống cuối (NB23b) trên 7 ngày.
   - Có thêm phép thử **khởi động lại**: dừng sau 4 ngày, chạy tiếp với cùng checkpoint, kết quả phải đúng 7 ngày, không trùng, không sót.

### Chạy trên Kaggle
Gắn `v2-hierarchy-data` và output NB26. Chỉ cần CPU. Chạy local bản live: `python -m stream.replay` và `uvicorn api.main:app` trong `v2_app/`.
'''))

CELLS.append(code(r'''
import importlib.util, subprocess, sys
for package, spec in [('pyspark', 'pyspark==4.0.4'), ('pyarrow', 'pyarrow'), ('pandas', 'pandas'), ('duckdb', 'duckdb'),
                      ('fastapi', 'fastapi'), ('httpx', 'httpx'), ('IPython', 'IPython')]:
    if importlib.util.find_spec(package) is None:
        subprocess.check_call([sys.executable, '-m', 'pip', 'install', '-q', spec])
print('Python', sys.version)
'''))

CELLS.append(code('''
CONFIG = {
    'input_root': '/kaggle/input',
    'output_root': '/kaggle/working',
    'scratch_root': '/tmp',
    'data_root': '', 'store26_root': '',
    'verify_input_hashes': True,
    'expected_data_manifest_sha256': %r,
    'replay_days': 7,
    'restart_after_days': 4,
    'latency_requests': 300,
    'latency_seed': 27,
    'match_tol': 1e-6,
    'spark_master': 'local[4]',
    'driver_memory': '6g',
    'shuffle_partitions': 8,
    'protocol_tag': 'v2-protocol',
    'protocol_commit': %r,
    'build_commit': %r,
    'files_sha256': %r,
}
''' % (NB18_DATA_SHA256, PROTOCOL_COMMIT, BUILD_COMMIT, FILES_SHA256)))

CELLS.append(md(r'''
## Mã API và monitor (nhúng nguyên văn từ `v2_app/`)
'''))

CELLS.append(code('FILES = %s' % pprint.pformat(FILES, width=200)))

CELLS.append(code(r'''
from datetime import datetime, timezone
from pathlib import Path
import hashlib, json, os, shutil, sys, time, zipfile
import numpy as np
import pandas as pd
from IPython.display import display, FileLink

run_id = 'V2_27_APISTREAM_' + datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%SZ')
out = Path(CONFIG['output_root']) / run_id
for d in [out / 'tables', out / 'eventlog', out / 'monitor_sample']:
    d.mkdir(parents=True)
scratch = Path(CONFIG['scratch_root']) / (run_id + '_scratch')
scratch.mkdir(parents=True)
checks = []


def check(label, ok, detail='', skip=False):
    status = 'SKIP' if skip else ('PASS' if ok else 'FAIL')
    checks.append({'check': label, 'status': status, 'detail': str(detail)})
    print(status, label, str(detail)[:400])
    pd.DataFrame(checks).to_csv(out / 'checks.csv', index=False)
    return ok


def require(label, ok, detail=''):
    if not check(label, ok, detail):
        raise ValueError(f'{label}: {detail}')


def sha256(path):
    h = hashlib.sha256()
    with open(path, 'rb') as f:
        for block in iter(lambda: f.read(1 << 20), b''):
            h.update(block)
    return h.hexdigest()


def read_json(p):
    try:
        return json.loads(Path(p).read_text(encoding='utf-8-sig'))
    except (ValueError, OSError):
        return None


DATA_HASH = CONFIG['expected_data_manifest_sha256']
if CONFIG['store26_root']:
    root26 = Path(CONFIG['store26_root'])
else:
    hits = sorted([m.parent for m in Path(CONFIG['input_root']).rglob('STORE_MANIFEST.json')
                   if str((read_json(m) or {}).get('run_id', '')).startswith('V2_26_SERVE_')
                   and (read_json(m) or {}).get('input_data_manifest_sha256') == DATA_HASH and (m.parent / 'app' / 'serve').is_dir()],
                  key=lambda p: read_json(p / 'STORE_MANIFEST.json')['run_id'])
    require('STORE26_FOUND', len(hits) >= 1, hits)
    root26 = hits[-1]
serve = root26 / 'app' / 'serve'
man = read_json(root26 / 'STORE_MANIFEST.json')
bad = [f['path'] for f in man['files'] if not (serve / f['path']).is_file() or (CONFIG['verify_input_hashes'] and sha256(serve / f['path']) != f['sha256'])]
require('SERVE_FILES_INTACT', not bad, {'files': len(man['files']), 'bad': bad[:5]})
c = root26 / 'checks.csv'
if c.is_file():
    c = pd.read_csv(c)
    require('STORE26_RUN_ALL_PASS', c['status'].isin(['PASS', 'SKIP']).all(), c['status'].value_counts().to_dict())
app_dir = scratch / 'v2_app'
for rel, text in FILES.items():
    p = app_dir / rel
    p.parent.mkdir(parents=True, exist_ok=True)
    p.write_text(text, encoding='utf-8')
sys.path.insert(0, str(app_dir))
os.environ['V2_SERVE_DIR'] = str(serve)
lineage = json.loads((serve / 'lineage.json').read_text(encoding='utf-8'))
print('serve:', serve, '| run', lineage['run_id'], '| final', lineage['final_system'])
'''))

# ---------------------------------------------------------------- API
CELLS.append(md(r'''
## 1. API: endpoint, riêng tư, độ trễ
'''))

CELLS.append(code(r'''
from fastapi.testclient import TestClient
import importlib
import api.main as api_main
importlib.reload(api_main)
pub = pd.read_parquet(serve / 'dim_public.parquet')
fc = pd.read_parquet(serve / 'agg_forecasts.parquet', columns=['variant', 'unique_id', 'origin', 'h', 'yhat', 'hi80'])
origins = sorted(fc['origin'].unique())
with TestClient(api_main.app) as client:
    h = client.get('/health')
    require('API_HEALTH', h.status_code == 200 and h.json()['n_public_series'] == len(pub), h.json())
    s = client.get('/series')
    require('API_SERIES_PUBLIC_ONLY', s.status_code == 200 and len(s.json()) == len(pub) and max(r['level'] for r in s.json()) <= 3
            and min(r['n_households'] for r in s.json()) >= 5, len(s.json()))
    r4 = client.get('/series', params={'level': 4})
    require('API_REFUSES_L4_LIST', r4.status_code == 403, r4.status_code)
    hh_id = 'Total/Std/Affluent/F001/MAC000000'
    rf = client.get('/forecast', params={'series': hh_id, 'origin': str(pd.Timestamp(origins[0]).date())})
    require('API_REFUSES_L4_FORECAST', rf.status_code == 404, rf.status_code)
    o = pd.Timestamp(origins[len(origins) // 2])
    r = client.get('/forecast', params={'series': 'Total', 'origin': str(o.date())})
    body = r.json()
    ref = fc[(fc['variant'] == 'final') & (fc['unique_id'] == 'Total') & (fc['origin'] == o)].sort_values('h')
    got = pd.DataFrame(body['rows'])
    require('API_FORECAST_MATCHES_SERVE', r.status_code == 200 and len(got) == 48 and np.allclose(got['yhat'], ref['yhat'], rtol=1e-6)
            and np.allclose(got['hi80'], ref['hi80'], rtol=1e-6), {'rows': len(got)})
    rng = np.random.default_rng(CONFIG['latency_seed'])
    ids, vs = pub['unique_id'].to_numpy(), list(lineage['variants'])
    lat = []
    for i in range(CONFIG['latency_requests']):
        t0 = time.perf_counter()
        rr = client.get('/forecast', params={'series': ids[rng.integers(len(ids))], 'origin': str(pd.Timestamp(origins[rng.integers(len(origins))]).date()),
                                             'variant': vs[rng.integers(len(vs))]})
        lat.append((time.perf_counter() - t0) * 1000)
        assert rr.status_code == 200, rr.text
lat = np.array(lat)
api_lat = {'requests': len(lat), 'p50_ms': float(np.percentile(lat, 50)), 'p95_ms': float(np.percentile(lat, 95)), 'max_ms': float(lat.max())}
pd.DataFrame([api_lat]).to_csv(out / 'tables' / 'api_latency.csv', index=False)
check('API_LATENCY', True, api_lat)
'''))

# ---------------------------------------------------------------- streaming
CELLS.append(md(r'''
## 2. Streaming replay: khớp eval batch trên 7 ngày, khởi động lại đúng một lần

Ngày mô phỏng là các origin EVAL đầu tiên. Lượt 1 ghi 4 ngày rồi chạy `availableNow` (xử lý hết tệp đang có rồi dừng). Lượt 2 ghi 3 ngày còn lại và chạy lại **với cùng checkpoint**: file source chỉ đọc các tệp mới. Kết quả `monitor/daily_series` được so với `eval_daily_series` (tổng đủ của NB23b) cho hệ thống cuối.
'''))

CELLS.append(code(r'''
from pyspark.sql import SparkSession
import stream.monitor as mon
importlib.reload(mon)
spark = (SparkSession.builder.master(CONFIG['spark_master']).appName('NB27_stream')
         .config('spark.driver.memory', CONFIG['driver_memory'])
         .config('spark.sql.shuffle.partitions', str(CONFIG['shuffle_partitions']))
         .config('spark.sql.session.timeZone', 'UTC')
         .config('spark.sql.execution.arrow.pyspark.enabled', 'true')
         .config('spark.eventLog.enabled', 'true')
         .config('spark.eventLog.dir', (out / 'eventlog').resolve().as_uri())
         .config('spark.local.dir', str(scratch / 'spark'))
         .getOrCreate())
spark.sparkContext.setLogLevel('ERROR')
act = pd.read_parquet(serve / 'agg_actuals.parquet')
days = [pd.Timestamp(d) for d in origins[:CONFIG['replay_days']]]
work = scratch / 'stream'
sin, mdir, ckpt = work / 'stream_in', work / 'monitor', work / 'checkpoint'
progress, published = [], []
k = CONFIG['restart_after_days']
for phase, chunk in ((1, days[:k]), (2, days[k:])):
    for d in chunk:
        published.append({'day': d, 'rows': mon.write_day(sin, d, act)})
    t0 = time.perf_counter()
    qy = mon.start(spark, serve, sin, mdir, ckpt, trigger='availableNow')
    qy.awaitTermination()
    progress += [dict(p, phase=phase) for p in qy.recentProgress]
    check(f'STREAM_PHASE{phase}_DONE', qy.exception() is None, {'files': len(chunk), 'wall_s': round(time.perf_counter() - t0, 2),
                                                                'batches': len(qy.recentProgress)})
daily = spark.read.parquet(str(mdir / 'daily_series')).toPandas()
dup = int(daily.duplicated(['unique_id', 'origin']).sum())
require('STREAM_RESTART_EXACTLY_ONCE', dup == 0 and daily['origin'].nunique() == len(days) and len(daily) == len(days) * len(pub),
        {'rows': len(daily), 'expected': len(days) * len(pub), 'duplicates': dup, 'days': daily['origin'].nunique()})
eds = pd.read_parquet(serve / 'eval_daily_series.parquet')
ref = eds[(eds['variant'] == 'final') & eds['origin'].isin(days)][['unique_id', 'origin', 'n', 'sae', 'say']]
j = daily.merge(ref, on=['unique_id', 'origin'], suffixes=('_stream', '_batch'), how='outer')
rel = float((np.abs(j['sae_stream'] - j['sae_batch']) / j['sae_batch'].clip(lower=1e-12)).max())
require('STREAM_MATCHES_BATCH_EVAL', j[['sae_stream', 'sae_batch']].notna().all().all() and (j['n_stream'] == j['n_batch']).all()
        and rel < CONFIG['match_tol'], {'series_days': len(j), 'max_rel_sae': rel})
alerts = spark.read.parquet(str(mdir / 'alerts')).toPandas()
fcd = fc[(fc['variant'] == 'final') & fc['origin'].isin(days)]
exp_alerts = int(act.merge(fcd.assign(ds=fcd['origin'] + pd.to_timedelta(fcd['h'] * 30, unit='min')), on=['unique_id', 'ds'])
                 .query('y > hi80').shape[0])
require('STREAM_ALERTS_MATCH', len(alerts) == exp_alerts == int(daily['n_above_p90'].sum()), {'stream': len(alerts), 'batch': exp_alerts})
rolling = spark.read.parquet(str(mdir / 'rolling')).toPandas()
check('STREAM_ROLLING_WRITTEN', rolling['batch_id'].nunique() == len(days), {'batches': int(rolling['batch_id'].nunique())})
dur = pd.DataFrame([{'phase': p['phase'], 'batch': p['batchId'], 'rows': p['numInputRows'], 'trigger_ms': p['durationMs'].get('triggerExecution'),
                     'add_batch_ms': p['durationMs'].get('addBatch')} for p in progress if p['numInputRows'] > 0])
dur.to_csv(out / 'tables' / 'stream_batches.csv', index=False)
check('STREAM_BATCH_LATENCY', len(dur) == len(days), {'batches': len(dur), 'p50_ms': float(dur['trigger_ms'].median()),
                                                      'p95_ms': float(dur['trigger_ms'].quantile(0.95))})
daily.to_csv(out / 'monitor_sample' / 'daily_series.csv', index=False)
alerts.head(500).to_csv(out / 'monitor_sample' / 'alerts_head.csv', index=False)
spark.stop()
'''))

CELLS.append(code(r'''
summary = {'run_id': run_id, 'notebook': '27_api_streaming_cpu.ipynb', 'serve_run_id': lineage['run_id'], 'checks': checks,
           'api_latency': api_lat, 'stream_batches': dur.to_dict('records'), 'files_sha256': CONFIG['files_sha256']}
(out / 'summary.json').write_text(json.dumps(summary, ensure_ascii=False, indent=2, default=str), encoding='utf-8')
(out / 'config.json').write_text(json.dumps(CONFIG, ensure_ascii=False, indent=2), encoding='utf-8')
pd.DataFrame(checks).to_csv(out / 'checks.csv', index=False)
archive = out.with_name(run_id + '_EVIDENCE.zip')
with zipfile.ZipFile(archive, 'w', zipfile.ZIP_DEFLATED) as bundle:
    for p in sorted(out.rglob('*')):
        if p.is_file():
            bundle.write(p, run_id + '/' + p.relative_to(out).as_posix())
shutil.rmtree(scratch, ignore_errors=True)
print(pd.DataFrame(checks)['status'].value_counts().to_dict())
display(FileLink(str(archive)))
'''))

notebook = {'cells': CELLS,
            'metadata': {'kernelspec': {'display_name': 'Python 3', 'language': 'python', 'name': 'python3'},
                         'language_info': {'name': 'python'}},
            'nbformat': 4, 'nbformat_minor': 5}
for i, cell in enumerate(notebook['cells']):
    cell['id'] = f'nb27-{i:02d}'
TARGET.write_text(json.dumps(notebook, ensure_ascii=False, indent=1) + '\n', encoding='utf-8')
print('Wrote', TARGET, '| build commit', BUILD_COMMIT, '| files', sorted(FILES))
