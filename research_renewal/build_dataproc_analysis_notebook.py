"""Build 30b_dataproc_scaling_analysis.ipynb: protocol P2 (decision D21), analysis of one Dataproc run of nb30_run_all.sh.

Reads the run tree downloaded from gs://<bucket>/nb30/<run_id>/ (results/*.json, eventlog/, meta/) and writes the P2 tables,
figures, checks, summary and README. Run build_dataproc_scaling.py first: this builder embeds the sha256 of dataproc/*.
"""

import hashlib
import json
import pprint
import subprocess
from pathlib import Path

HERE = Path(__file__).resolve().parent
DP = HERE / 'dataproc'
TARGET = HERE / '30b_dataproc_scaling_analysis.ipynb'
COMMON = (HERE / 'nb29_common.py').read_text(encoding='utf-8')
PROTOCOL_TAG = 'v2-ext-protocol'
TAGGED_FILES = ['00_README_QUY_UOC_CHUNG.md', 'P2_NB30_dataproc_nhieu_nut.md']
LATER_FILES = ['P2_NB30_CACH_HIEU.md', 'AMENDMENTS.md']


def git(*args):
    return subprocess.run(['git', *args], cwd=HERE, capture_output=True, check=True).stdout


try:
    PROTOCOL_COMMIT = git('rev-list', '-n', '1', PROTOCOL_TAG).decode().strip()
    BUILD_COMMIT = git('rev-parse', 'HEAD').decode().strip()
    TAG_TIME = [l for l in (HERE / 'protocol_ext' / 'TAG_TIME.txt').read_text(encoding='utf-8').splitlines() if l.startswith('tagged_utc')][0].split()[1]
    PROTOCOL_SHA = {f: hashlib.sha256(git('show', f'{PROTOCOL_TAG}:./protocol_ext/{f}')).hexdigest() for f in TAGGED_FILES}
    for f in LATER_FILES:
        PROTOCOL_SHA[f] = hashlib.sha256(git('show', f'HEAD:./protocol_ext/{f}')).hexdigest()
    for f in TAGGED_FILES + LATER_FILES:
        assert hashlib.sha256((HERE / 'protocol_ext' / f).read_bytes()).hexdigest() == PROTOCOL_SHA[f], f'{f}: bản làm việc khác bản đã commit/tag'
except (OSError, subprocess.CalledProcessError, IndexError) as error:
    raise SystemExit(f'Không đọc được tag {PROTOCOL_TAG} hoặc tệp giao thức đã commit: {error}')
DP_FILES = {n: (DP / n).read_text(encoding='utf-8') for n in ('nb30_etl_job.py', 'nb30_j6_job.py', 'nb30_run_all.sh', 'nb30.env.example', 'VERSION_DIFF.md', 'README.md')}
JOB_SHA = {n: hashlib.sha256(DP_FILES[n].encode('utf-8')).hexdigest() for n in ('nb30_etl_job.py', 'nb30_j6_job.py', 'nb30_run_all.sh')}
P2_FROZEN = {
    'workers': [2, 4, 8], 'machine_type': 'n2-standard-4', 'executor_cores': 4, 'executor_memory': '10g', 'dynamic_allocation': False,
    'shuffle_partitions_per_core': 4, 'aqe_coalesce': False, 'etl_reps': 3, 'j6_min_reps': 5, 'j6_max_reps': 10,
    'weak_plan': {'2': 'q25', '4': 'q50', '8': 'full'}, 'weak_share': {'q25': 0.25, 'q50': 0.5, 'full': 1.0},
    'expected_ledger': {'raw_rows': 167932474, 'rejected_rows': 5560, 'conflict_rows': 0, 'collapsed_duplicate_rows': 115453, 'silver_rows': 167811461},
    'expected_l4_rows': 127236912, 'nb25_karp_flatt_e': 0.36, 'j6_bound': 2.8, 'qc1_speedup_8': 2.5, 'qc3_weak_eff': 0.8, 'protocol_tag': PROTOCOL_TAG,
}
# Kaggle environment of NB25 / NB25b (V2_25_SCALING_20261112T041015Z summary.json), for the version table
KAGGLE_ENV = {'python': '3.13.18', 'spark': '4.0.4', 'pandas': '2.3.3', 'pyarrow': '23.0.1', 'numpy': '2.1.3', 'scipy': '1.16.3', 'xgboost': '3.4.1'}


def md(text):
    return {'cell_type': 'markdown', 'metadata': {}, 'source': text.strip('\n')}


def code(text):
    return {'cell_type': 'code', 'metadata': {}, 'execution_count': None, 'outputs': [], 'source': text.strip('\n')}


CELLS = []
CELLS.append(md(r'''
# NB30b — Phân tích khả năng mở rộng trên Dataproc (P2, quyết định D21)

Notebook đọc một lượt chạy của `dataproc/nb30_run_all.sh` (thư mục `V2_30_DATAPROC_<UTC>` tải từ GCS), rồi trả lời ba câu hỏi đăng ký trước của P2:

| Câu hỏi | Dự đoán đăng ký trước |
|---|---|
| **Q-C1** Strong scaling ETL, 2 → 4 → 8 worker | S(8 so với 2) ≥ 2,5 |
| **Q-C2** Strong scaling J6 | S ≤ 1/e ≈ 2,8 (e = 0,36 từ NB25); phần tuần tự nằm ở S5 (điều hòa trên driver) |
| **Q-C3** Weak scaling ETL (25% / 50% / 100% với 2 / 4 / 8 worker) | T(2, 25%) / T(k, …) ≥ 0,8 |

P2 không đặt ngưỡng đạt/không đạt. Notebook báo đúng như đo được, rồi so với dự đoán.

### Chạy

1. **Chạy thử FIXTURE trước.** Đặt `FIXTURE = True` rồi chọn *Run All*. Ô FIXTURE sinh một cây kết quả giả cùng định dạng, gồm 3 cụm, event log và meta; nó không đọc dữ liệu thật.
2. **Lượt thật.**
   - Tải kết quả về: `gsutil -m cp -r gs://<bucket>/nb30/<run_id> .`.
   - Thêm `billing_actual.json` nếu có.
   - Gắn thư mục đó làm input. Có thể gắn thêm output của 30a để kiểm `inputs_manifest.json`.
   - Chạy notebook. Chỉ cần CPU, vài phút.
'''))
CELLS.append(code(r'''
import importlib.util, subprocess, sys
for package, spec in [('pyarrow', 'pyarrow'), ('pandas', 'pandas'), ('matplotlib', 'matplotlib'), ('IPython', 'IPython'), ('psutil', 'psutil')]:
    if importlib.util.find_spec(package) is None:
        subprocess.check_call([sys.executable, '-m', 'pip', 'install', '-q', spec])
print('Python', sys.version)
'''))
CELLS.append(md(r'''
## Cấu hình
'''))
CELLS.append(code('''
CONFIG = {
    'input_root': '/kaggle/input',
    'output_root': '/kaggle/working',
    'results_root': '',                 # thư mục V2_30_DATAPROC_<UTC>; trống: tìm meta/run_meta.json
    'stage_root': '',                   # output 30a (tùy chọn); trống: tìm inputs_manifest.json
    'workers': [2, 4, 8],
    'machine_type': 'n2-standard-4',
    'executor_cores': 4,
    'executor_memory': '10g',
    'dynamic_allocation': False,
    'shuffle_partitions_per_core': 4,
    'aqe_coalesce': False,
    'etl_reps': 3,
    'j6_min_reps': 5,
    'j6_max_reps': 10,
    'weak_plan': {'2': 'q25', '4': 'q50', '8': 'full'},
    'weak_share': {'q25': 0.25, 'q50': 0.5, 'full': 1.0},
    'expected_ledger': %s,
    'expected_l4_rows': %d,
    'nb25_karp_flatt_e': %r,
    'j6_bound': %r,
    'qc1_speedup_8': %r,
    'qc3_weak_eff': %r,
    'kaggle_env': %s,
    'protocol_tag': %r,
    'protocol_commit': %r,
    'protocol_tag_time': %r,
    'protocol_files_sha256': %s,
    'build_commit': %r,
    'job_sha256': %s,
    'fixture': False,
}
P2_FROZEN = %s
DP_FILES = %r
''' % (pprint.pformat(P2_FROZEN['expected_ledger'], width=110), P2_FROZEN['expected_l4_rows'], P2_FROZEN['nb25_karp_flatt_e'],
       P2_FROZEN['j6_bound'], P2_FROZEN['qc1_speedup_8'], P2_FROZEN['qc3_weak_eff'], pprint.pformat(KAGGLE_ENV, width=110), PROTOCOL_TAG,
       PROTOCOL_COMMIT, TAG_TIME, pprint.pformat(PROTOCOL_SHA, width=110), BUILD_COMMIT, pprint.pformat(JOB_SHA, width=110),
       pprint.pformat(P2_FROZEN, width=110, sort_dicts=False), DP_FILES)))
CELLS.append(md(r'''
## Hàm chung (`nb29_common.py`), nguyên văn
'''))
CELLS.append(code(COMMON))

# ---------------------------------------------------------------- FIXTURE
CELLS.append(md(r'''
## FIXTURE — kiểm thử toàn notebook trên cây kết quả giả

Ô này sinh một cây kết quả giả cùng định dạng với `nb30_run_all.sh`. Cây có 3 cụm (2, 4 và 8 worker) và các phần sau:

- ETL 1 + 3 lần chạy (100%) cho mỗi số worker; weak 25% ở 2 worker và 50% ở 4 worker;
- J6 với 1 khởi động và 6 lần đo;
- event log có các stage của E3, cùng meta và `billing_actual.json`.

Thời gian giả theo một mô hình Amdahl đơn giản. Ô này không đọc dữ liệu thật.
'''))
CELLS.append(code(r'''
FIXTURE = False
FIXTURE_ROOT = '/tmp/nb30b_fixture'


def make_fixture_30b(root):
    """Synthetic run tree in the nb30_run_all.sh layout. Nothing real is read."""
    import shutil
    root = Path(root)
    shutil.rmtree(root, ignore_errors=True)
    rid = 'V2_30_DATAPROC_20261201T000000Z'
    run = root / 'input' / rid
    rng = np.random.default_rng(3002)
    t = pd.Timestamp('2026-12-01 00:00:00')
    events, led = [], dict(CONFIG['expected_ledger'])
    meta = {'run_id': rid, 'protocol_tag': CONFIG['protocol_tag'], 'protocol_commit': CONFIG['protocol_commit'], 'build_commit': 'fixture',
            'region': 'us-central1', 'order': '2 4 8', 'machine_type': 'n2-standard-4', 'disk_gb': 100, 'price_node_h': 0.194236,
            'price_dataproc_vcpu_h': 0.01, 'price_disk_gb_month': 0.04, 'image_used': '3.0-debian12', 'dry_run': 0,
            'job_sha256': {k: CONFIG['job_sha256'][k] for k in ('nb30_etl_job.py', 'nb30_j6_job.py')}}
    env = {'python': '3.12.9', 'spark': '4.0.1', 'pandas': '2.3.3', 'pyarrow': '23.0.1', 'numpy': '2.1.3', 'scipy': '1.16.3', 'xgboost': '3.4.1',
           'dataproc_image_version': '3.0.5-debian12'}
    for d in ('results', 'meta/clusters', 'meta/checks', 'jobs'):
        (run / d).mkdir(parents=True)
    for n in ('nb30_etl_job.py', 'nb30_j6_job.py'):
        (run / 'jobs' / n).write_text(DP_FILES[n], encoding='utf-8', newline='\n')

    def conf(k):
        return {'spark.executor.instances': str(k), 'spark.executor.cores': '4', 'spark.executor.memory': '10g', 'spark.dynamicAllocation.enabled': 'false',
                'spark.sql.shuffle.partitions': str(16 * k), 'spark.sql.adaptive.coalescePartitions.enabled': 'false', 'spark.driver.memory': '10g'}

    def eventlog(name, k):
        d = run / 'eventlog' / name
        d.mkdir(parents=True)
        lines, sid = [], 0
        for g in ('E1a_csv_to_keys', 'E2_l4_grid_fill', 'E3_rollup_write'):
            ids = [sid, sid + 1]
            lines.append({'Event': 'SparkListenerJobStart', 'Job ID': sid, 'Stage IDs': ids, 'Properties': {'spark.jobGroup.id': f'{name}|{g}'}})
            for s_ in ids:
                for _ in range(16 * k):
                    lines.append({'Event': 'SparkListenerTaskEnd', 'Stage ID': s_, 'Task Metrics': {
                        'Executor Run Time': int(rng.integers(500, 3000)),
                        'Shuffle Read Metrics': {'Remote Bytes Read': int(rng.integers(1e6, 5e6)), 'Local Bytes Read': int(rng.integers(1e5, 1e6)),
                                                 'Fetch Wait Time': int(rng.integers(0, 50)), 'Total Records Read': 1000},
                        'Shuffle Write Metrics': {'Shuffle Bytes Written': int(rng.integers(1e6, 5e6)), 'Shuffle Write Time': int(rng.integers(1e6, 1e8)),
                                                  'Shuffle Records Written': 1000}}})
            sid += 2
        (d / 'application_1_0001').write_text('\n'.join(json.dumps(x) for x in lines) + '\n', encoding='utf-8')

    def etl(name, k, rep, subset, idx):
        share = CONFIG['weak_share'][subset]
        base = {'E1a_csv_to_keys': 600, 'E1b_keys_to_silver': 120, 'E1c_quarantine': 200, 'E2_l4_grid_fill': 260, 'E3_rollup_write': 180}
        stages = {s: v * share * (0.12 + 0.88 / (k / 2)) * 2 * rng.uniform(0.97, 1.03) for s, v in base.items()}
        l4 = CONFIG['expected_l4_rows'] if subset == 'full' else int(CONFIG['expected_l4_rows'] * share)
        r = {'job': 'ETL', 'name': name, 'workers': k, 'rep': rep, 'measured': rep >= 1, 'subset': subset, 'stages': stages, 'etl_s': sum(stages.values()),
             'error': None, 'verify': {'ledger': led if subset == 'full' else {**led, 'raw_rows': int(led['raw_rows'] * share)},
                                       'ledger_ok': True if subset == 'full' else None, 'l4_ok': True, 'agg_ok': True if subset == 'full' else None, 'ok': True,
                                       'rows_by_level': {'4': l4, '3': 2593104}}, 'conf': conf(k), 'env': env, 'executors_registered': k,
             'shuffle_partitions': 16 * k, 'nb30': {'build_commit': 'fixture'}, 'base_sha256': 'f' * 64, 'households': 4367}
        (run / 'results' / f'{name}.json').write_text(json.dumps(r), encoding='utf-8')
        eventlog(name, k)

    def j6(name, k):
        def rec(i):
            st = {'S1_features': 14 / (0.4 + 0.6 * k / 2), 'S2_gbm_score': 16 / (0.3 + 0.7 * k / 2), 'S3_baselines': 6 / (0.5 + 0.5 * k / 2),
                  'S4_bu_assemble': 8, 'S5_reconcile': 12}
            st = {s: v * rng.uniform(0.98, 1.02) for s, v in st.items()}
            return {'rep': i, 'wall_s': sum(st.values()), 'cold': i == 0, 'stages': st, 'info': {'n_series': 4467, 'n_forecasts': 4467 * 48}}
        r = {'job': 'J6', 'name': name, 'workers': k, 'warmup': rec(0), 'reps': [rec(i) for i in range(1, 7)], 'stop': 'ci_within_5pct', 'error': None,
             'reference': {'compare': {'candidates': {'ok': True}, 'final_RB_SEL_base': {'ok': True}, 'mint_RB_GBM_shrink': {'ok': True}, 'ok': True}},
             'conf': conf(k), 'env': env, 'executors_registered': k, 'shuffle_partitions': 16 * k, 'nb30': {'build_commit': 'fixture'}, 'base_sha256': 'e' * 64}
        (run / 'results' / f'{name}.json').write_text(json.dumps(r), encoding='utf-8')

    for idx, k in enumerate((2, 4, 8), start=1):
        cl = f'nb30-20261201t000000-w{k}-{idx}'
        events.append({'utc': str(t), 'event': 'cluster_create_start', 'cluster': cl})
        t += pd.Timedelta(minutes=3)
        events.append({'utc': str(t), 'event': 'cluster_create_end', 'cluster': cl})
        (run / 'meta' / 'clusters' / f'{cl}.describe.json').write_text(json.dumps({'clusterName': cl, 'config': {
            'masterConfig': {'numInstances': 1, 'machineTypeUri': 'https://x/zones/us-central1-a/machineTypes/n2-standard-4'},
            'workerConfig': {'numInstances': k, 'machineTypeUri': 'https://x/zones/us-central1-a/machineTypes/n2-standard-4'},
            'softwareConfig': {'imageVersion': '3.0.5-debian12'}}}), encoding='utf-8')
        for rep in range(4):
            etl(f'ETL_w{k}_full_i{idx}_r{rep}', k, rep, 'full', idx)
        j6(f'J6_w{k}_i{idx}', k)
        sub = CONFIG['weak_plan'][str(k)]
        if sub != 'full':
            for rep in range(4):
                etl(f'ETL_w{k}_{sub}_i{idx}_r{rep}', k, rep, sub, idx)
        t += pd.Timedelta(minutes=int(120 / k * 2 + 30))
        events += [{'utc': str(t), 'event': 'cluster_delete_end', 'cluster': cl}]
        (run / 'meta' / 'checks' / f'cluster_check_{cl}.json').write_text(json.dumps({'after': cl, 'remaining': 0}), encoding='utf-8')
    (run / 'meta' / 'checks' / 'cluster_check_final.json').write_text(json.dumps({'after': 'final', 'remaining': 0}), encoding='utf-8')
    (run / 'meta' / 'events.jsonl').write_text('\n'.join(json.dumps(e) for e in events) + '\n', encoding='utf-8')
    (run / 'meta' / 'run_meta.json').write_text(json.dumps(meta), encoding='utf-8')
    (run / 'billing_actual.json').write_text(json.dumps({'usd': 9.87, 'note': 'FIXTURE'}), encoding='utf-8')
    return run


if FIXTURE:
    fx_run = make_fixture_30b(FIXTURE_ROOT)
    CONFIG.update({'input_root': FIXTURE_ROOT + '/input', 'output_root': FIXTURE_ROOT + '/working', 'results_root': str(fx_run), 'fixture': True})
    print('FIXTURE:', fx_run)
'''))

# ---------------------------------------------------------------- load
CELLS.append(md(r'''
## Khởi tạo và đọc cây kết quả
'''))
CELLS.append(code(r'''
from datetime import datetime, timezone
import shutil, time, zipfile
import matplotlib
import matplotlib.pyplot as plt
from IPython.display import display

NOTEBOOK = '30b_dataproc_scaling_analysis.ipynb'
T0, T0_UTC = time.perf_counter(), utc_now()
run_id = 'V2_30_SCALING_' + datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%SZ')
out = Path(CONFIG['output_root']) / run_id
for d in [out / 'tables', out / 'figures', out / 'dataproc']:
    d.mkdir(parents=True, exist_ok=True)
checks = Checks(out)
ENV = env_info()
print('run_id:', run_id, '| FIXTURE:', FIXTURE)
print('CONFIG =', json.dumps(jsonable({k: v for k, v in CONFIG.items()}), ensure_ascii=False, indent=1))
print('ENV =', json.dumps(ENV, ensure_ascii=False, indent=1))
PROTO = assert_protocol_tag(CONFIG, CONFIG['input_root'])
checks.add('PROTOCOL_TAG', True, PROTO, rule='Tag v2-ext-protocol phải tồn tại (commit nhúng lúc dựng)')
dev = config_deviations(CONFIG, P2_FROZEN)
checks.require('CONFIG_MATCHES_PROTOCOL', not dev, dev or 'trùng mọi khóa', rule='Không đổi tham số đã ghi trong P2')

IR = Path(CONFIG['input_root'])
if CONFIG['results_root']:
    RR = Path(CONFIG['results_root'])
else:
    hits = sorted(m.parent.parent for m in IR.rglob('run_meta.json') if m.parent.name == 'meta'
                  and str((read_json(m) or {}).get('run_id', '')).startswith('V2_30_DATAPROC_'))
    checks.require('INPUT_RUN_FOUND', len(hits) >= 1, [str(h) for h in hits], rule='Một cây kết quả V2_30_DATAPROC_… có meta/run_meta.json')
    RR = hits[-1]
META = read_json(RR / 'meta' / 'run_meta.json') or {}
EVENTS = [json.loads(l) for l in (RR / 'meta' / 'events.jsonl').read_text(encoding='utf-8').splitlines() if l.strip()] if (RR / 'meta' / 'events.jsonl').is_file() else []
RESULTS = {p.stem: read_json(p) for p in sorted((RR / 'results').glob('*.json'))}
DESCRIBE = {p.name.replace('.describe.json', ''): read_json(p) for p in sorted((RR / 'meta' / 'clusters').glob('*.describe.json'))}
CL_CHECKS = {p.stem: read_json(p) for p in sorted((RR / 'meta' / 'checks').glob('cluster_check_*.json'))}
BILLING = read_json(RR / 'billing_actual.json')
print('Lượt:', META.get('run_id'), '|', len(RESULTS), 'kết quả |', len(DESCRIBE), 'cụm | image', META.get('image_used'))
checks.require('INPUT_RUN_COMPLETE', bool(META) and len(RESULTS) > 0 and not META.get('dry_run'),
               {'run_id': META.get('run_id'), 'results': len(RESULTS), 'clusters': len(DESCRIBE), 'dry_run': META.get('dry_run')},
               rule='Có run_meta.json, ít nhất một kết quả, không phải DRY_RUN')
checks.add('RUN_META_PROTOCOL', META.get('protocol_commit') == CONFIG['protocol_commit'], {'run': META.get('protocol_commit'), 'notebook': CONFIG['protocol_commit']},
           rule='Script chạy được dựng từ cùng tag giao thức')
jobs_seen = {n: sha256_file(RR / 'jobs' / n) for n in ('nb30_etl_job.py', 'nb30_j6_job.py') if (RR / 'jobs' / n).is_file()}
want = {k: CONFIG['job_sha256'][k] for k in ('nb30_etl_job.py', 'nb30_j6_job.py')}
checks.add('JOBS_MATCH_REPO', META.get('job_sha256') == want and all(jobs_seen.get(k) in (None, v) for k, v in want.items()),
           {'run_meta': META.get('job_sha256'), 'jobs_dir': jobs_seen, 'repo': want}, rule='Job đã chạy trùng sha256 bản trong repo (dataproc/)')
SR = Path(CONFIG['stage_root']) if CONFIG['stage_root'] else next((m.parent for m in IR.rglob('inputs_manifest.json')), None)
if SR is not None and (SR / 'inputs_manifest.json').is_file():
    im = read_json(SR / 'inputs_manifest.json')
    base_sha = {f['path']: f['sha256'] for f in im['files'] if f['path'] in ('etl_base.json', 'j6_base.json')}
    used = {r['name']: r.get('base_sha256') for r in RESULTS.values()}
    bad = [n for n, h in used.items() if h != base_sha.get('etl_base.json' if n.startswith('ETL') else 'j6_base.json')]
    checks.add('INPUTS_MANIFEST', not bad and im.get('job_sha256') == want, {'stage_run_id': im.get('stage_run_id'), 'results_with_other_base': bad[:10]},
               rule='Mọi job đọc đúng etl_base.json / j6_base.json đã ghi trong inputs_manifest.json của 30a')
else:
    checks.add('INPUTS_MANIFEST', True, 'không gắn output 30a', rule='Tùy chọn: gắn output 30a để kiểm', skip=True)
for n, text in DP_FILES.items():
    (out / 'dataproc' / n).write_text(text, encoding='utf-8', newline='\n')
for p in sorted((RR / 'meta').rglob('*')):
    if p.is_file():
        (out / 'dataproc' / 'run_meta' / p.relative_to(RR / 'meta')).parent.mkdir(parents=True, exist_ok=True)
        shutil.copy2(p, out / 'dataproc' / 'run_meta' / p.relative_to(RR / 'meta'))
IMAGE_FULL = sorted({((d or {}).get('config', {}).get('softwareConfig', {}) or {}).get('imageVersion') for d in DESCRIBE.values()} - {None})
print('Image đầy đủ (clusters describe):', IMAGE_FULL)
figure_style(plt)
'''))

# ---------------------------------------------------------------- checks on runs
CELLS.append(md(r'''
## 1. Check của P2

- `LEDGER_MATCH`: mọi lượt ETL 100% (kể cả lượt khởi động) tái lập sổ dòng của NB25b và số dòng L4.
- `L4_FINGERPRINT_MATCH`: mọi lượt ETL có dấu vân tay L4 đúng; lượt 100% còn khớp L0–L3 với DATA NB18.
- `J6_REPRODUCES_STORE`: lượt J6 tham chiếu ở mỗi số worker tái lập dự báo đã lưu.
- `CLUSTER_DELETED`: sau mỗi cụm và ở cuối lượt, không còn cụm nào của NB30.
- `CONFIG_AS_REGISTERED`: số worker, loại máy, cấu hình executor, số phân vùng shuffle và số executor đăng ký khớp mục 3 của P2.
'''))
CELLS.append(code(r'''
etl = [r for r in RESULTS.values() if r.get('job') == 'ETL']
j6 = [r for r in RESULTS.values() if r.get('job') == 'J6']
failed = [r['name'] for r in RESULTS.values() if r.get('error')]
L4_ROWS = lambda r: int(((r.get('verify') or {}).get('rows_by_level') or {}).get('4', -1))
full = [r for r in etl if r['subset'] == 'full']
led_bad = [{'name': r['name'], 'ledger': (r.get('verify') or {}).get('ledger'), 'l4_rows': L4_ROWS(r)} for r in full
           if r.get('error') or any(((r.get('verify') or {}).get('ledger') or {}).get(k) != v for k, v in CONFIG['expected_ledger'].items())
           or L4_ROWS(r) != CONFIG['expected_l4_rows']]
checks.add('LEDGER_MATCH', bool(full) and not led_bad, {'runs': len(full), 'mismatch': led_bad[:5], 'expected': CONFIG['expected_ledger'],
                                                       'expected_l4_rows': CONFIG['expected_l4_rows']},
           rule='Mọi lượt ETL 100% tái lập sổ dòng NB25b: 167.932.474 / 5.560 / 115.453 / 167.811.461; 127.236.912 dòng L4')
fp_bad = [{'name': r['name'], 'l4_ok': (r.get('verify') or {}).get('l4_ok'), 'agg_ok': (r.get('verify') or {}).get('agg_ok')} for r in etl
          if r.get('error') or not (r.get('verify') or {}).get('l4_ok') or (r['subset'] == 'full' and not (r.get('verify') or {}).get('agg_ok'))]
checks.add('L4_FINGERPRINT_MATCH', bool(etl) and not fp_bad, {'runs': len(etl), 'mismatch': fp_bad[:5]},
           rule='Dấu vân tay xxhash64 của L4 bằng giá trị NB18 (tập con: giá trị của tập con, do 30a tính); lượt 100% khớp cả L0–L3')
ref_bad = [r['name'] for r in j6 if not ((r.get('reference') or {}).get('compare') or {}).get('ok')]
checks.add('J6_REPRODUCES_STORE', bool(j6) and not ref_bad, {'runs': len(j6), 'failed': ref_bad,
           'detail': {r['name']: {k: v.get('max_rel_err') for k, v in ((r.get('reference') or {}).get('compare') or {}).items() if isinstance(v, dict)} for r in j6}},
           rule='|a − b| ≤ 1e-4 · max(|b|, 1e-3) so với NB19/NB21/NB21b/NB23 cho origin 27/02/2014')
cl_names = sorted(DESCRIBE)
left = {k: (v or {}).get('remaining') for k, v in CL_CHECKS.items()}
checks.add('CLUSTER_DELETED', bool(cl_names) and all(f'cluster_check_{c}' in left for c in cl_names) and 'cluster_check_final' in left
           and all(v == 0 for v in left.values()), left, rule='Sau mỗi cụm và cuối lượt, gcloud dataproc clusters list không còn cụm của NB30')


def wk(r):
    return int(r['workers'])


reg_bad = []
for c, d in DESCRIBE.items():
    k = int(c.split('-w')[-1].split('-')[0])
    cfg = (d or {}).get('config', {})
    mt = [cfg.get('masterConfig', {}).get('machineTypeUri', ''), cfg.get('workerConfig', {}).get('machineTypeUri', '')]
    if cfg.get('workerConfig', {}).get('numInstances') != k or not all(m.endswith('/' + CONFIG['machine_type']) for m in mt):
        reg_bad.append({'cluster': c, 'workers': cfg.get('workerConfig', {}).get('numInstances'), 'machine_types': [m.split('/')[-1] for m in mt]})
for r in RESULTS.values():
    k, cf = wk(r), r.get('conf') or {}
    want_c = {'spark.executor.instances': str(k), 'spark.executor.cores': str(CONFIG['executor_cores']), 'spark.executor.memory': CONFIG['executor_memory'],
              'spark.dynamicAllocation.enabled': 'false', 'spark.sql.shuffle.partitions': str(CONFIG['shuffle_partitions_per_core'] * CONFIG['executor_cores'] * k),
              'spark.sql.adaptive.coalescePartitions.enabled': 'false'}
    diff = {key: cf.get(key) for key, v in want_c.items() if str(cf.get(key)).lower() != v.lower()}
    if diff or r.get('executors_registered') != k:
        reg_bad.append({'run': r['name'], 'diff': diff, 'executors_registered': r.get('executors_registered')})
checks.add('CONFIG_AS_REGISTERED', bool(DESCRIBE) and not reg_bad, {'clusters': len(DESCRIBE), 'runs': len(RESULTS), 'mismatch': reg_bad[:8]},
           rule='n2-standard-4; k worker; 1 executor/worker, 4 lõi, 10g; dynamicAllocation tắt; 16·k phân vùng shuffle; coalesce tắt; đủ k executor')
ORDER = [int(x) for x in str(META.get('order', '')).split()]
not_run = [k for k in CONFIG['workers'] if k not in ORDER]
checks.add('ALL_CONFIGS_RUN', not failed and not not_run, {'failed_jobs': failed, 'workers_not_run': not_run, 'order': ORDER},
           rule='Thông tin: mọi job xong; cấu hình không chạy được báo SKIP do ngân sách', blocking=False)
'''))

# ---------------------------------------------------------------- tables
CELLS.append(md(r'''
## 2. Bảng

Mọi đại lượng tính theo median của các lần **đo**; lần khởi động (rep 0 của ETL, `warmup` của J6) bị bỏ.

- S(k) = T(2)/T(k); hiệu suất = S/(k/2).
- Karp–Flatt e = (1/S − 1/p)/(1 − 1/p), với p = k/2. P2 cũng yêu cầu p tính theo lõi vật lý, k × 2 / 4; giá trị này trùng với k/2 (cách hiểu 13).
- `core_seconds_per_1000 = wall × (k·4) / (n_forecasts / 1000)`.
- Nếu một số worker chạy hai lần (`ORDER = "2 4 8 8 4 2"`), các lần đo của cả hai lượt được gộp.
'''))
CELLS.append(code(r'''
def kf(S, p):
    return (1 / S - 1 / p) / (1 - 1 / p) if p > 1 and S else np.nan


def rank_ci(x):
    x = np.sort(np.asarray(x, float))
    n = len(x)
    lo, hi = int(np.floor((n - 1.96 * np.sqrt(n)) / 2)), int(np.ceil(1 + (n + 1.96 * np.sqrt(n)) / 2))
    return (float(x[lo - 1]), float(x[hi - 1])) if lo >= 1 and hi <= n else (np.nan, np.nan)


def add_speedup(df, col):
    base = df.loc[df['workers'] == 2, col]
    t2 = float(base.iloc[0]) if len(base) else np.nan
    df['speedup'] = t2 / df[col]
    df['p_workers_over_2'] = df['workers'] / 2
    df['p_physical'] = df['workers'] * 2 / 4
    df['efficiency'] = df['speedup'] / df['p_workers_over_2']
    df['karp_flatt'] = [kf(s, p) for s, p in zip(df['speedup'], df['p_workers_over_2'])]
    df['karp_flatt_physical'] = [kf(s, p) for s, p in zip(df['speedup'], df['p_physical'])]
    df['note'] = np.where(df['karp_flatt'] < 0, 'tăng tốc vượt p; e không diễn giải được là phần tuần tự', '')
    return df


STAGES = ['E1a_csv_to_keys', 'E1b_keys_to_silver', 'E1c_quarantine', 'E2_l4_grid_fill', 'E3_rollup_write']
raw_etl = pd.DataFrame([{'name': r['name'], 'workers': wk(r), 'subset': r['subset'], 'rep': r['rep'], 'measured': r['rep'] >= 1, 'ok': not r.get('error') and (r.get('verify') or {}).get('ok'),
                         'etl_s': r.get('etl_s'), **(r.get('stages') or {}), 'raw_rows': ((r.get('verify') or {}).get('ledger') or {}).get('raw_rows'),
                         'l4_rows': L4_ROWS(r), 'executors': r.get('executors_registered')} for r in etl],
                       columns=['name', 'workers', 'subset', 'rep', 'measured', 'ok', 'etl_s', *STAGES, 'raw_rows', 'l4_rows', 'executors'])
raw_etl.to_csv(out / 'tables' / 'NB30_etl_runs_raw.csv', index=False)
me = raw_etl[raw_etl['measured'] & raw_etl['ok'].astype(bool)].copy()
me['E1_total'] = me[['E1a_csv_to_keys', 'E1b_keys_to_silver', 'E1c_quarantine']].sum(axis=1)
RAW_ROWS = CONFIG['expected_ledger']['raw_rows']
rows = []
for k, g in me[me['subset'] == 'full'].groupby('workers'):
    row = {'workers': k, 'reps': len(g), 'etl_median_s': g['etl_s'].median(), 'etl_min_s': g['etl_s'].min(), 'etl_max_s': g['etl_s'].max(),
           'E1_total_median_s': g['E1_total'].median(), **{f'{s}_median_s': g[s].median() for s in STAGES}}
    row['raw_rows_per_s'] = RAW_ROWS / row['etl_median_s']
    rows.append(row)
etl_strong = add_speedup(pd.DataFrame(rows, columns=['workers', 'reps', 'etl_median_s', 'etl_min_s', 'etl_max_s', 'E1_total_median_s',
                                                     *[f'{s}_median_s' for s in STAGES], 'raw_rows_per_s']).sort_values('workers').reset_index(drop=True), 'etl_median_s')
etl_strong.to_csv(out / 'tables' / 'NB30_etl_strong.csv', index=False)
display(etl_strong.round(3))

wrows = []
for k in CONFIG['workers']:
    sub = CONFIG['weak_plan'][str(k)]
    g = me[(me['workers'] == k) & (me['subset'] == sub)]
    if len(g):
        wrows.append({'workers': k, 'subset': sub, 'data_share': CONFIG['weak_share'][sub], 'reps': len(g), 'etl_median_s': g['etl_s'].median(),
                      'etl_min_s': g['etl_s'].min(), 'etl_max_s': g['etl_s'].max(), 'raw_rows': int(g['raw_rows'].iloc[0]) if g['raw_rows'].notna().any() else None,
                      'l4_rows': int(g['l4_rows'].iloc[0]), 'source': 'strong run (8 x 100%)' if sub == 'full' else 'weak run'})
etl_weak = pd.DataFrame(wrows, columns=['workers', 'subset', 'data_share', 'reps', 'etl_median_s', 'etl_min_s', 'etl_max_s', 'raw_rows', 'l4_rows', 'source'])
t2w = etl_weak.loc[etl_weak['workers'] == 2, 'etl_median_s']
etl_weak['weak_efficiency'] = float(t2w.iloc[0]) / etl_weak['etl_median_s'] if len(t2w) else np.nan
etl_weak.to_csv(out / 'tables' / 'NB30_etl_weak.csv', index=False)
display(etl_weak.round(3))

J6_STAGES = ['S1_features', 'S2_gbm_score', 'S3_baselines', 'S4_bu_assemble', 'S5_reconcile']
jr = []
for r in j6:
    for rec in ([r['warmup']] if r.get('warmup') else []) + (r.get('reps') or []):
        jr.append({'name': r['name'], 'workers': wk(r), 'rep': rec['rep'], 'cold': rec['cold'], 'wall_s': rec['wall_s'], **rec['stages'],
                   'n_forecasts': rec['info'].get('n_forecasts'), 'n_series': rec['info'].get('n_series'), 'stop': r.get('stop')})
raw_j6 = pd.DataFrame(jr, columns=['name', 'workers', 'rep', 'cold', 'wall_s', *J6_STAGES, 'n_forecasts', 'n_series', 'stop'])
raw_j6.to_csv(out / 'tables' / 'NB30_j6_runs_raw.csv', index=False)
jw = raw_j6[~raw_j6['cold'].astype(bool)] if len(raw_j6) else raw_j6
rows = []
for k, g in jw.groupby('workers'):
    ci = rank_ci(g['wall_s'])
    med = g['wall_s'].median()
    nf = float(g['n_forecasts'].iloc[0])
    rows.append({'workers': k, 'reps': len(g), 'median_s': med, 'min_s': g['wall_s'].min(), 'max_s': g['wall_s'].max(), 'ci95_lo_s': ci[0], 'ci95_hi_s': ci[1],
                 'ci_note': 'rank CI95' if np.isfinite(ci[0]) else 'không có CI (n < 8): báo min/median/max',
                 'stop': ','.join(sorted(set(g['stop'].astype(str)))), 'n_forecasts': nf, 'forecasts_per_s': nf * len(g) / g['wall_s'].sum(),
                 'core_seconds_per_1000': med * (k * CONFIG['executor_cores']) / (nf / 1000)})
j6_strong = add_speedup(pd.DataFrame(rows, columns=['workers', 'reps', 'median_s', 'min_s', 'max_s', 'ci95_lo_s', 'ci95_hi_s', 'ci_note', 'stop', 'n_forecasts',
                                                    'forecasts_per_s', 'core_seconds_per_1000']).sort_values('workers').reset_index(drop=True), 'median_s')
j6_strong.to_csv(out / 'tables' / 'NB30_j6_strong.csv', index=False)
display(j6_strong.round(3))
srows = []
for k, g in jw.groupby('workers'):
    meds = {s: g[s].median() for s in J6_STAGES}
    tot = sum(meds.values())
    srows += [{'workers': k, 'stage': s, 'median_s': v, 'share': v / tot} for s, v in meds.items()]
j6_stages = pd.DataFrame(srows, columns=['workers', 'stage', 'median_s', 'share'])
j6_stages.to_csv(out / 'tables' / 'NB30_j6_stages.csv', index=False)
display(j6_stages.pivot_table(index='workers', columns='stage', values='share').round(3))
'''))

CELLS.append(md(r'''
### Shuffle của bước ROLLUP (E3), từ event log

Mỗi lượt ETL có một thư mục event log. Một stage thuộc E3 khi job chứa nó có `spark.jobGroup.id` = `<lần chạy>|E3_rollup_write`. Số liệu được cộng từ `SparkListenerTaskEnd`.
'''))
CELLS.append(code(r'''
def parse_eventlog(d):
    group_of, agg = {}, {}
    for f in sorted(Path(d).glob('*')):
        if not f.is_file():
            continue
        with open(f, encoding='utf-8', errors='replace') as fh:
            for line in fh:
                try:
                    e = json.loads(line)
                except ValueError:
                    continue
                ev = e.get('Event')
                if ev == 'SparkListenerJobStart':
                    g = (e.get('Properties') or {}).get('spark.jobGroup.id', '')
                    for s in e.get('Stage IDs', []):
                        group_of[s] = g.split('|')[-1]
                elif ev == 'SparkListenerTaskEnd':
                    m = e.get('Task Metrics') or {}
                    sr, sw = m.get('Shuffle Read Metrics') or {}, m.get('Shuffle Write Metrics') or {}
                    a = agg.setdefault(e.get('Stage ID'), {'tasks': 0, 'read_bytes': 0, 'read_records': 0, 'fetch_wait_ms': 0, 'write_bytes': 0,
                                                           'write_time_ns': 0, 'executor_run_ms': 0})
                    a['tasks'] += 1
                    a['read_bytes'] += sr.get('Remote Bytes Read', 0) + sr.get('Local Bytes Read', 0)
                    a['read_records'] += sr.get('Total Records Read', 0)
                    a['fetch_wait_ms'] += sr.get('Fetch Wait Time', 0)
                    a['write_bytes'] += sw.get('Shuffle Bytes Written', 0)
                    a['write_time_ns'] += sw.get('Shuffle Write Time', 0)
                    a['executor_run_ms'] += m.get('Executor Run Time', 0)
    return group_of, agg


sh = []
for r in etl:
    d = RR / 'eventlog' / r['name']
    if not d.is_dir():
        continue
    group_of, agg = parse_eventlog(d)
    st = [s for s, g in group_of.items() if g == 'E3_rollup_write' and s in agg]
    tot = {k: sum(agg[s][k] for s in st) for k in ('tasks', 'read_bytes', 'read_records', 'fetch_wait_ms', 'write_bytes', 'write_time_ns', 'executor_run_ms')}
    sh.append({'name': r['name'], 'workers': wk(r), 'subset': r['subset'], 'rep': r['rep'], 'measured': r['rep'] >= 1, 'e3_stages': len(st), 'e3_tasks': tot['tasks'],
               'shuffle_read_MB': tot['read_bytes'] / 1e6, 'shuffle_read_records': tot['read_records'], 'fetch_wait_s': tot['fetch_wait_ms'] / 1e3,
               'shuffle_write_MB': tot['write_bytes'] / 1e6, 'shuffle_write_time_s': tot['write_time_ns'] / 1e9, 'executor_run_s': tot['executor_run_ms'] / 1e3,
               'e3_wall_s': (r.get('stages') or {}).get('E3_rollup_write')})
shuffle = pd.DataFrame(sh, columns=['name', 'workers', 'subset', 'rep', 'measured', 'e3_stages', 'e3_tasks', 'shuffle_read_MB', 'shuffle_read_records', 'fetch_wait_s',
                                    'shuffle_write_MB', 'shuffle_write_time_s', 'executor_run_s', 'e3_wall_s'])
shuffle.to_csv(out / 'tables' / 'NB30_shuffle.csv', index=False)
display(shuffle[shuffle['measured'] & (shuffle['subset'] == 'full')].groupby('workers').median(numeric_only=True).round(2))
checks.add('SHUFFLE_FROM_EVENTLOG', len(shuffle) > 0 and (shuffle['e3_stages'] > 0).all(), {'runs': len(shuffle), 'no_e3': shuffle.loc[shuffle['e3_stages'] == 0, 'name'].tolist()[:5]},
           rule='Thông tin: mọi lượt ETL có event log với các stage của E3', blocking=False)
'''))

CELLS.append(md(r'''
### Chi phí và phiên bản

- Chi phí ước tính = giờ từ lúc bắt đầu tạo cụm tới lúc xóa xong (theo `events.jsonl`) × (k + 1) nút × đơn giá. Đơn giá = giá nút + 4 vCPU × phí Dataproc + đĩa.
- Chi phí thực tế lấy từ `billing_actual.json`.
- Bảng phiên bản so môi trường mỗi job tự ghi trên cụm với môi trường Kaggle của NB25 và NB25b.
'''))
CELLS.append(code(r'''
ev = pd.DataFrame(EVENTS)
crow = []
rate = META.get('price_node_h', 0) + 4 * META.get('price_dataproc_vcpu_h', 0) + META.get('disk_gb', 0) * META.get('price_disk_gb_month', 0) / 730
for c in cl_names:
    e = ev[ev['cluster'] == c] if len(ev) else ev
    t_on = pd.to_datetime(e.loc[e['event'] == 'cluster_create_start', 'utc']).min() if len(e) else pd.NaT
    t_off = pd.to_datetime(e.loc[e['event'].isin(['cluster_delete_end', 'cluster_delete_trap']), 'utc']).max() if len(e) else pd.NaT
    k = int(c.split('-w')[-1].split('-')[0])
    h = (t_off - t_on).total_seconds() / 3600 if pd.notna(t_on) and pd.notna(t_off) else np.nan
    crow.append({'cluster': c, 'workers': k, 'nodes': k + 1, 'hours': h, 'usd_per_node_h': rate, 'estimated_usd': h * (k + 1) * rate, 'actual_usd': np.nan})
cost = pd.DataFrame(crow, columns=['cluster', 'workers', 'nodes', 'hours', 'usd_per_node_h', 'estimated_usd', 'actual_usd'])
ACTUAL = (BILLING or {}).get('usd')
cost = pd.concat([cost, pd.DataFrame([{'cluster': 'TOTAL', 'hours': cost['hours'].sum(), 'estimated_usd': cost['estimated_usd'].sum(),
                                       'actual_usd': ACTUAL if ACTUAL is not None else np.nan}])], ignore_index=True)
cost.to_csv(out / 'tables' / 'NB30_cost.csv', index=False)
display(cost.round(3))
checks.add('COST_ACTUAL_REPORTED', ACTUAL is not None, BILLING or 'thiếu billing_actual.json', rule='Tổng chi phí thực tế từ trang Billing (P2 mục 6)',
           skip=ACTUAL is None, blocking=False)
vrows = []
for r in RESULTS.values():
    e = r.get('env') or {}
    vrows.append({'run': r['name'], **{k: e.get(k) for k in ('dataproc_image_version', 'spark', 'python', 'pandas', 'pyarrow', 'numpy', 'scipy', 'xgboost')}})
versions = pd.DataFrame(vrows)
vs = versions.drop(columns='run').drop_duplicates()
vs.insert(0, 'where', 'Dataproc')
vs = pd.concat([pd.DataFrame([{'where': 'Kaggle (NB25/NB25b)', **CONFIG['kaggle_env']}]), vs], ignore_index=True)
vs['image_used'] = META.get('image_used')
vs['image_full'] = ', '.join(IMAGE_FULL) or None
with open(out / 'dataproc' / 'VERSION_DIFF.md', 'a', encoding='utf-8') as fh:
    NL = chr(10)
    fh.write(NL + f"## Môi trường thực tế của lượt `{META.get('run_id')}`" + NL + NL
             + f"Image: `{META.get('image_used')}`, bản đầy đủ `{', '.join(IMAGE_FULL) or 'không rõ'}`." + NL + NL
             + '| ' + ' | '.join(vs.columns) + ' |' + NL + '|' + '---|' * len(vs.columns) + NL
             + ''.join('| ' + ' | '.join(str(v) for v in row) + ' |' + NL for row in vs.fillna('').itertuples(index=False)))
vs.to_csv(out / 'tables' / 'NB30_versions.csv', index=False)
display(vs)
'''))

# ---------------------------------------------------------------- figures
CELLS.append(md(r'''
## 3. Hình

- `NB30_strong_scaling.png`: tăng tốc so với 2 worker của ETL và J6, kèm đường tuyến tính S = k/2 và cận Amdahl S = 1/(e + (1 − e)/p), với e đo ở số worker lớn nhất.
- `NB30_j6_stage_share.png`: tỷ trọng S1–S5 trong thời gian J6 ở mỗi số worker.
- `NB30_weak_efficiency.png`: hiệu suất weak scaling của ETL, kèm mức dự đoán 0,8.
'''))
CELLS.append(code(r'''
from matplotlib.ticker import FuncFormatter
comma = FuncFormatter(lambda v, _: f'{v:g}'.replace('.', ','))
COL = {'meas': '#2a78d6', 'lin': '#59636e', 'amd': '#eb6834'}
fig, axes = plt.subplots(1, 2, figsize=(10.5, 3.8), sharey=True)
E_USED = {}
for ax, (name, df) in zip(axes, (('ETL (J1)', etl_strong), ('J6 (dự báo toàn hệ thống)', j6_strong))):
    if len(df):
        kk = np.array(sorted(set(CONFIG['workers']) | set(df['workers'])), float)
        ax.plot(kk, kk / 2, ls='--', lw=1.2, color=COL['lin'], label='tuyến tính S = k/2')
        last = df.sort_values('workers').iloc[-1]
        e = last['karp_flatt'] if np.isfinite(last['karp_flatt']) else np.nan
        E_USED[name] = e
        if np.isfinite(e):
            pp = np.linspace(1, kk.max() / 2, 50)
            ax.plot(pp * 2, 1 / (e + (1 - e) / pp), ls=':', lw=1.6, color=COL['amd'], label='cận Amdahl, e đo ở số worker lớn nhất')
            ax.text(0.02, 0.88, f'e = {e:.2f}'.replace('.', ','), transform=ax.transAxes, va='top', fontsize=8.5, color=COL['amd'])
        ax.plot(df['workers'], df['speedup'], marker='o', ms=7, lw=2, color=COL['meas'], label='đo được (median)', zorder=3)
        for _, r in df[df['workers'] > 2].iterrows():
            ax.annotate(f"{r['speedup']:.2f}".replace('.', ','), (r['workers'], r['speedup']), xytext=(6, -12), textcoords='offset points', fontsize=8.5)
    ax.set_xticks(CONFIG['workers']); ax.set_xlabel('Số worker (n2-standard-4)')
    ax.text(0.02, 0.97, name, transform=ax.transAxes, va='top', fontsize=9.5)
    ax.yaxis.set_major_formatter(comma)
axes[0].set_ylabel('Tăng tốc so với 2 worker')
h, l = axes[0].get_legend_handles_labels()
h2, l2 = axes[1].get_legend_handles_labels()
seen = {}
for hh_, ll_ in zip(h + h2, l + l2):
    seen.setdefault(ll_, hh_)
fig.legend(list(seen.values()), list(seen.keys()), loc='lower center', ncol=4, bbox_to_anchor=(0.5, -0.02), fontsize=8.5)
fig.tight_layout(rect=(0, 0.09, 1, 1))
fig.savefig(out / 'figures' / 'NB30_strong_scaling.png', dpi=300, bbox_inches='tight'); plt.show(); plt.close(fig)

STAGE_COL = {'S1_features': '#2a78d6', 'S2_gbm_score': '#2f9e6e', 'S3_baselines': '#8a5cd1', 'S4_bu_assemble': '#d4a017', 'S5_reconcile': '#eb6834'}
STAGE_LAB = {'S1_features': 'S1 đặc trưng', 'S2_gbm_score': 'S2 chấm GBM', 'S3_baselines': 'S3 baseline', 'S4_bu_assemble': 'S4 BU + lắp hệ thống',
             'S5_reconcile': 'S5 điều hòa (driver)'}
fig, ax = plt.subplots(figsize=(8.2, 2.9))
ks = sorted(j6_stages['workers'].unique())
left = np.zeros(len(ks))
for s in J6_STAGES:
    v = np.array([j6_stages[(j6_stages['workers'] == k) & (j6_stages['stage'] == s)]['share'].sum() for k in ks]) * 100
    ax.barh([f'{k} worker' for k in ks], v, left=left, color=STAGE_COL[s], height=0.55, edgecolor='white', linewidth=2, label=STAGE_LAB[s])
    if s == 'S5_reconcile':
        for y_, (l0, w_) in enumerate(zip(left, v)):
            ax.text(l0 + w_ / 2, y_, f'{w_:.0f}%', ha='center', va='center', fontsize=8.5, color='white')
    left += v
ax.set_xlim(0, 100); ax.set_xlabel('Tỷ trọng thời gian J6 (%, median theo bước)'); ax.grid(axis='y', visible=False)
ax.legend(loc='lower center', ncol=3, bbox_to_anchor=(0.5, 1.02), fontsize=8.5)
fig.tight_layout()
fig.savefig(out / 'figures' / 'NB30_j6_stage_share.png', dpi=300, bbox_inches='tight'); plt.show(); plt.close(fig)

fig, ax = plt.subplots(figsize=(5.6, 3.4))
ax.axhline(1.0, ls='--', lw=1.1, color=COL['lin'], label='lý tưởng = 1')
ax.axhline(CONFIG['qc3_weak_eff'], ls=':', lw=1.4, color=COL['amd'], label=f"dự đoán Q-C3 ≥ {CONFIG['qc3_weak_eff']:g}".replace('.', ','))
if len(etl_weak):
    ax.plot(etl_weak['workers'], etl_weak['weak_efficiency'], marker='o', ms=7, lw=2, color=COL['meas'], label='đo được', zorder=3)
    for _, r in etl_weak.iterrows():
        ax.annotate(f"{r['weak_efficiency']:.2f}".replace('.', ','), (r['workers'], r['weak_efficiency']), xytext=(-8, -16), textcoords='offset points', fontsize=8.5, ha='right')
ax.set_xticks(CONFIG['workers'], [f"{k}\n{int(CONFIG['weak_share'][CONFIG['weak_plan'][str(k)]] * 100)}% dữ liệu" for k in CONFIG['workers']])
ax.set_xlabel('Số worker và phần dữ liệu'); ax.set_ylabel('T(2, 25%) / T(k, dữ liệu tương ứng)')
ax.yaxis.set_major_formatter(comma); ax.set_ylim(0, max(1.15, float(np.nanmax(etl_weak['weak_efficiency'])) * 1.1 if len(etl_weak) else 1.15))
ax.legend(loc='lower left', fontsize=8.5)
fig.tight_layout()
fig.savefig(out / 'figures' / 'NB30_weak_efficiency.png', dpi=300, bbox_inches='tight'); plt.show(); plt.close(fig)
'''))

# ---------------------------------------------------------------- package
CELLS.append(md(r'''
## 4. Kết luận, `runs.parquet`, `summary.json`, README, bảng check

Câu kết luận theo mục 9 của P2. Câu J6 chọn "Đúng như dự đoán…" khi tăng tốc lớn nhất đo được ≤ 2,8 (cách hiểu 15); nếu không, chọn "Trái với dự đoán…". Nếu 8 worker không chạy, README báo 2 và 4 worker và ghi rõ cấu hình 8 worker là SKIP do ngân sách.
'''))
CELLS.append(code(r'''
num = lambda v, k=2: ('—' if v is None or not np.isfinite(v) else f'{v:.{k}f}'.replace('.', ','))
kmax_e = int(etl_strong['workers'].max()) if len(etl_strong) else None
kmax_j = int(j6_strong['workers'].max()) if len(j6_strong) else None
ETL_T = etl_strong.set_index('workers') if len(etl_strong) else None
J6_T = j6_strong.set_index('workers') if len(j6_strong) else None
skip8 = 8 not in ORDER
sent_etl = (f"Trên cụm Dataproc, ETL cho 167,9 triệu bản ghi giảm từ {num(ETL_T.loc[2, 'etl_median_s'] / 60, 1)} phút với 2 worker xuống "
            f"{num(ETL_T.loc[kmax_e, 'etl_median_s'] / 60, 1)} phút với {kmax_e} worker (tăng tốc {num(ETL_T.loc[kmax_e, 'speedup'])}, "
            f"hiệu suất {num(ETL_T.loc[kmax_e, 'efficiency'])})." if ETL_T is not None and 2 in ETL_T.index else 'ETL: không đủ lượt đo để kết luận.')
S5_SHARE = float(j6_stages[(j6_stages['workers'] == kmax_j) & (j6_stages['stage'] == 'S5_reconcile')]['share'].sum()) if kmax_j else np.nan
S_MAX = float(j6_strong['speedup'].max()) if len(j6_strong) else np.nan
if not np.isfinite(S_MAX):
    sent_j6, J6_AS_PREDICTED = 'J6: không đủ lượt đo để kết luận.', None
elif S_MAX <= CONFIG['j6_bound']:
    J6_AS_PREDICTED = True
    sent_j6 = (f"Đúng như dự đoán từ Karp–Flatt, tăng tốc của tác vụ dự báo toàn hệ thống dừng ở khoảng {num(S_MAX)}; bước điều hòa trên driver chiếm "
               f"{num(S5_SHARE * 100, 0)}% thời gian ở {kmax_j} worker.")
else:
    J6_AS_PREDICTED = False
    sent_j6 = (f"Trái với dự đoán, tăng tốc của tác vụ dự báo toàn hệ thống đạt {num(S_MAX)}, vượt cận 1/e ≈ 2,8 suy từ NB25; bước điều hòa trên driver "
               f"chiếm {num(S5_SHARE * 100, 0)}% thời gian ở {kmax_j} worker.")
if skip8:
    sent_etl += ' Cấu hình 8 worker không chạy (SKIP do ngân sách).'
QC1 = float(ETL_T.loc[8, 'speedup']) if ETL_T is not None and 8 in ETL_T.index else None
QC3 = etl_weak.set_index('workers')['weak_efficiency'].to_dict() if len(etl_weak) else {}
pred = (f"So với dự đoán: Q-C1 (S(8) ≥ 2,5) {'đạt' if QC1 is not None and QC1 >= CONFIG['qc1_speedup_8'] else ('không đạt' if QC1 is not None else 'không đo')}"
        f" (S(8) = {num(QC1) if QC1 is not None else '—'}); Q-C3 (hiệu suất weak ≥ 0,8): "
        + ', '.join(f"{k} worker {num(v)}" for k, v in sorted(QC3.items()) if k != 2) + '.')
END_UTC, WALL = utc_now(), time.perf_counter() - T0
runs = pd.DataFrame([run_row(run_id, NOTEBOOK, 'analysis', CONFIG, ENV, T0_UTC, END_UTC, WALL, {'dataproc_run_id': META.get('run_id')})]
                    + [run_row(META.get('run_id'), 'dataproc/' + ('nb30_etl_job.py' if r['job'] == 'ETL' else 'nb30_j6_job.py'), r['name'], CONFIG,
                               {**(r.get('env') or {}), 'cores_logical': 4 * wk(r), 'cores_physical': 2 * wk(r), 'cpu_model': CONFIG['machine_type']},
                               None, None, r.get('etl_s') or (r.get('total_s') or 0),
                               {'workers': wk(r), 'image_used': META.get('image_used'), 'image_full': IMAGE_FULL, 'dataproc_run_id': META.get('run_id')}) for r in RESULTS.values()])
runs.to_parquet(out / 'runs.parquet', index=False)
ct = checks.table()
counts = ct['status'].value_counts().to_dict()
summary = {'run_id': run_id, 'notebook': NOTEBOOK, 'fixture': FIXTURE, 'dataproc_run_id': META.get('run_id'), 'image_used': META.get('image_used'),
           'image_full': IMAGE_FULL, 'order': ORDER, 'protocol_tag': CONFIG['protocol_tag'], 'protocol_commit': CONFIG['protocol_commit'], 'build_commit': CONFIG['build_commit'],
           'etl_strong': jsonable(etl_strong.to_dict('records')), 'etl_weak': jsonable(etl_weak.to_dict('records')),
           'j6_strong': jsonable(j6_strong.to_dict('records')), 'j6_s5_share_at_max_workers': S5_SHARE, 'j6_max_speedup': S_MAX,
           'j6_as_predicted': J6_AS_PREDICTED, 'qc1_speedup_8': QC1, 'qc3_weak_efficiency': QC3, 'karp_flatt_used_in_figure': E_USED,
           'cost_estimated_usd': float(cost.loc[cost['cluster'] == 'TOTAL', 'estimated_usd'].iloc[0]), 'cost_actual_usd': ACTUAL,
           'skipped_workers': not_run, 'conclusion_etl': sent_etl, 'conclusion_j6': sent_j6, 'versus_prediction': pred,
           'checks': counts, 'blocking_failures': checks.blocking_failures(), 'nonblocking_failures': ct[(ct['status'] == 'FAIL') & ~ct['blocking']]['name'].tolist()}
(out / 'summary.json').write_text(json.dumps(jsonable(summary), ensure_ascii=False, indent=2), encoding='utf-8')
readme = f"""# {run_id} — NB30, khả năng mở rộng trên Dataproc (P2, D21){' — FIXTURE (dữ liệu giả)' if FIXTURE else ''}

{sent_etl}

{sent_j6}

{pred} Lượt cụm `{META.get('run_id')}`, image `{META.get('image_used')}`, thứ tự {ORDER}. Chi phí ước tính {num(summary['cost_estimated_usd'])} USD; thực tế (Billing) {num(ACTUAL) if ACTUAL is not None else 'chưa ghi'} USD. Check: {counts}. Thay đổi so với mã Kaggle: `dataproc/VERSION_DIFF.md`.
"""
(out / 'README.md').write_text(readme, encoding='utf-8')
archive = out.with_name(run_id + '_EVIDENCE.zip')
with zipfile.ZipFile(archive, 'w', zipfile.ZIP_DEFLATED) as z:
    for f in sorted(out.rglob('*')):
        if f.is_file():
            z.write(f, f'{run_id}/{f.relative_to(out).as_posix()}')
pd.set_option('display.max_colwidth', 160)
print('BẢNG CHECK')
display(ct[['name', 'status', 'blocking', 'value']])
print('summary.json =')
print(json.dumps(jsonable(summary), ensure_ascii=False, indent=1))
if checks.blocking_failures():
    raise RuntimeError(f'Check chặn bị FAIL: {checks.blocking_failures()}')
'''))

notebook = {'cells': CELLS,
            'metadata': {'kernelspec': {'display_name': 'Python 3', 'language': 'python', 'name': 'python3'}, 'language_info': {'name': 'python'}},
            'nbformat': 4, 'nbformat_minor': 5}
for i, cell in enumerate(notebook['cells']):
    cell['id'] = f'nb30b-{i:02d}'
TARGET.write_text(json.dumps(notebook, ensure_ascii=False, indent=1) + '\n', encoding='utf-8')
print('Wrote', TARGET, '| protocol', PROTOCOL_COMMIT, '| build', BUILD_COMMIT, '| jobs', {k: v[:12] for k, v in JOB_SHA.items()})
