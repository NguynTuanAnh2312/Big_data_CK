"""Build NB30 (protocol P2, decision D21): the Dataproc job files, the gcloud run script and 30a (stage inputs on GCS).

Writes
  dataproc/nb30_etl_job.py     NB25b ETL job verbatim (evidence file of V2_25B_ETL_20261112T082157Z) + NB30 wrapper
  dataproc/nb30_j6_job.py      v2_harness.py + NB25 JOB_CODE (one path-join patch, see VERSION_DIFF.md) + NB30 wrapper
  dataproc/nb30_run_all.sh     create cluster -> ETL (1+3) -> J6 -> weak ETL -> delete cluster, for each worker count
  dataproc/nb30.env.example, dataproc/VERSION_DIFF.md, dataproc/README.md
  30a_dataproc_stage_inputs_cpu.ipynb
The analysis notebook 30b is built by build_dataproc_analysis_notebook.py.
"""

import ast
import hashlib
import json
import pprint
import subprocess
from pathlib import Path

HERE = Path(__file__).resolve().parent
DP = HERE / 'dataproc'
TARGET_30A = HERE / '30a_dataproc_stage_inputs_cpu.ipynb'
HARNESS = (HERE / 'v2_harness.py').read_text(encoding='utf-8')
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


def assigned_string(path, name):
    """A module-level string constant of a builder, read with ast (the builder itself is not executed)."""
    tree = ast.parse(path.read_text(encoding='utf-8'))
    for node in tree.body:
        if isinstance(node, ast.Assign) and isinstance(node.targets[0], ast.Name) and node.targets[0].id == name:
            return node.value.value
    raise KeyError(name)


# ---- NB25b ETL job: the evidence file that ran, which must equal the committed builder's JOB_CODE + RUNNER
NB25B_RUN = 'V2_25B_ETL_20261112T082157Z'
NB25B_FILE = HERE / NB25B_RUN / 'dataproc' / 'nb25b_etl_job.py'
NB25B_TEXT = NB25B_FILE.read_text(encoding='utf-8')
assert NB25B_TEXT == assigned_string(HERE / 'build_etl_throughput_notebook.py', 'JOB_CODE') + assigned_string(HERE / 'build_etl_throughput_notebook.py', 'RUNNER')
NB25B_SHA = hashlib.sha256(NB25B_TEXT.encode('utf-8')).hexdigest()
NB25B_BODY = NB25B_TEXT.split("\n\nif __name__ == '__main__':")[0]
# ---- NB25 J6 job code (committed builder), one patch: URI-safe path join
NB25_JOB = assigned_string(HERE / 'build_scaling_notebook.py', 'JOB_CODE')
NB25_JOB_SHA = hashlib.sha256(NB25_JOB.encode('utf-8')).hexdigest()
OLD_JOIN, NEW_JOIN = 'w = lambda name: str(Path(work) / name)', 'w = lambda name: _join(work, name)'
assert NB25_JOB.count(OLD_JOIN) == 2
NB25_JOB_PATCHED = NB25_JOB.replace(OLD_JOIN, NEW_JOIN)

# ---- reference values (NB25b ledger, NB25 Karp-Flatt) and the frozen P2 settings
P2_FROZEN = {
    'workers': [2, 4, 8], 'machine_type': 'n2-standard-4', 'executor_cores': 4, 'executor_memory': '10g', 'executors_per_worker': 1,
    'dynamic_allocation': False, 'shuffle_partitions_per_core': 4, 'aqe_coalesce': False, 'etl_warmup': 1, 'etl_reps': 3,
    'j6_warmup': 1, 'j6_min_reps': 5, 'j6_max_reps': 10, 'j6_config_budget_min': 30, 'weak_seed': 20131101, 'weak_buckets': {'q25': [0], 'q50': [0, 1]},
    'weak_plan': {'2': 'q25', '4': 'q50', '8': 'full'}, 'origin': '2014-02-27', 'match_tol': 1e-4, 'max_idle': '30m', 'max_age': '6h',
    'expected_ledger': {'raw_rows': 167932474, 'rejected_rows': 5560, 'conflict_rows': 0, 'collapsed_duplicate_rows': 115453, 'silver_rows': 167811461},
    'expected_l4_rows': 127236912, 'nb25_karp_flatt_e': 0.36, 'protocol_tag': PROTOCOL_TAG,
}
META = {'protocol_tag': PROTOCOL_TAG, 'protocol_commit': PROTOCOL_COMMIT, 'protocol_tag_time': TAG_TIME, 'build_commit': BUILD_COMMIT,
        'nb25b_job_sha256': NB25B_SHA, 'nb25b_run': NB25B_RUN, 'nb25_job_sha256': NB25_JOB_SHA}

# ============================================================================ job wrappers
COMMON_WRAP = r'''
# =============================================================================== NB30 wrapper (protocol P2, D21)
import argparse, hashlib, platform, shutil, subprocess, tempfile

NB30_META = @@META@@


def _is_uri(p):
    return '://' in str(p)


def _join(base, name):
    """URI-safe join: pathlib turns gs://b/x into gs:/b/x."""
    return str(base).rstrip('/') + '/' + name


def read_text(uri):
    if _is_uri(uri):
        return subprocess.run(['gsutil', 'cat', uri], capture_output=True, check=True).stdout.decode('utf-8')
    return Path(uri).read_text(encoding='utf-8')


def write_text(uri, text):
    if _is_uri(uri):
        with tempfile.NamedTemporaryFile('w', suffix='.json', delete=False, encoding='utf-8') as f:
            f.write(text)
        subprocess.run(['gsutil', '-q', 'cp', f.name, uri], check=True)
        os.unlink(f.name)
    else:
        Path(uri).parent.mkdir(parents=True, exist_ok=True)
        Path(uri).write_text(text, encoding='utf-8')


def remove_tree(uri):
    if _is_uri(uri):
        subprocess.run(['gsutil', '-m', '-q', 'rm', '-r', uri], capture_output=True)
    else:
        shutil.rmtree(uri, ignore_errors=True)


def fetch(uri, local_dir):
    """Copy a file or directory to the driver's local disk (driver-side pandas / xgboost reads)."""
    if not _is_uri(uri):
        return uri
    dest = Path(local_dir) / uri.rstrip('/').split('/')[-1]
    dest.parent.mkdir(parents=True, exist_ok=True)
    subprocess.run(['gsutil', '-m', '-q', 'cp', '-r', uri.rstrip('/'), str(dest.parent) + '/'], check=True)
    return str(dest)


def wait_executors(spark, n, timeout_s=600):
    """Block until n executors have registered (YARN starts them asynchronously); returns (registered, seconds waited)."""
    sc, t0 = spark.sparkContext, time.perf_counter()
    while True:
        k = sc._jsc.sc().getExecutorMemoryStatus().size() - 1
        if k >= n or time.perf_counter() - t0 > timeout_s:
            return int(k), round(time.perf_counter() - t0, 1)
        time.sleep(3)


CONF_KEYS = ['spark.master', 'spark.submit.deployMode', 'spark.executor.instances', 'spark.executor.cores', 'spark.executor.memory',
             'spark.dynamicAllocation.enabled', 'spark.driver.memory', 'spark.sql.shuffle.partitions', 'spark.sql.adaptive.enabled',
             'spark.sql.adaptive.coalescePartitions.enabled', 'spark.sql.ansi.enabled', 'spark.eventLog.dir', 'spark.app.id']


def snapshot(spark):
    conf = dict(spark.sparkContext.getConf().getAll())
    conf.update({k: spark.conf.get(k, None) for k in ('spark.sql.shuffle.partitions', 'spark.sql.adaptive.coalescePartitions.enabled',
                                                     'spark.sql.ansi.enabled', 'spark.sql.adaptive.enabled')})
    env = {'python': sys.version.split()[0], 'spark': spark.version, 'platform': platform.platform(), 'host': platform.node()}
    for m in ('pandas', 'pyarrow', 'numpy', 'scipy', 'xgboost'):
        try:
            env[m] = __import__(m).__version__
        except Exception as error:
            env[m] = f'n/a ({type(error).__name__})'
    try:
        img = subprocess.run(['/usr/share/google/get_metadata_value', 'attributes/dataproc-image-version'], capture_output=True, text=True, timeout=10)
        env['dataproc_image_version'] = img.stdout.strip() or None
    except Exception:
        env['dataproc_image_version'] = None
    return {k: conf.get(k) for k in CONF_KEYS}, env


def session(name, master, conf):
    from pyspark.sql import SparkSession
    b = SparkSession.builder.appName(name)
    if master:
        b = b.master(master)
    for k, v in conf.items():
        b = b.config(k, v)
    spark = b.getOrCreate()
    spark.sparkContext.setLogLevel('ERROR')
    return spark


def base_args(description):
    ap = argparse.ArgumentParser(description=description)
    ap.add_argument('--base', required=True, help='config JSON written by 30a (gs:// or local)')
    ap.add_argument('--out', required=True, help='run root, gs://<bucket>/nb30/<run_id> (or a local directory)')
    ap.add_argument('--name', required=True)
    ap.add_argument('--workers', type=int, required=True)
    ap.add_argument('--executor-cores', type=int, default=4)
    ap.add_argument('--master', default='', help='empty on Dataproc (YARN); local[k] for a local test')
    return ap
'''

ETL_WRAP = r'''
WEAK_SEED = 20131101
SUBSETS = {'full': None, 'q25': [0], 'q50': [0, 1]}
_ACTIVE = {'tag': '', 'buckets': None}
_nb25b_stage, _nb25b_source_frame, _nb25b_verify = stage, source_frame, verify


def stage(times, name, action):
    """NB25b stage() plus a job group per step, so the event log tells which stages belong to E1/E2/E3."""
    from pyspark import SparkContext
    sc = SparkContext._active_spark_context
    if sc is not None:
        sc.setJobGroup(f"{_ACTIVE['tag']}|{name}", name)
    _nb25b_stage(times, name, action)


def bucket_of(col):
    return F.pmod(F.xxhash64(col, F.lit(WEAK_SEED)), F.lit(4))


def source_frame(spark, path, header):
    """NB25b source_frame(); weak scaling keeps the meters whose bucket is in the subset (P2 section 4)."""
    df = _nb25b_source_frame(spark, path, header)
    if _ACTIVE['buckets'] is not None:
        df = df.filter(bucket_of(F.col('meter_id')).isin(_ACTIVE['buckets']))
    return df


def verify(spark, J, w):
    """Full data: NB25b verify() unchanged. Subset: ledger recorded, L4 fingerprint against the subset's NB18 value."""
    if _ACTIVE['buckets'] is None:
        return _nb25b_verify(spark, J, w)
    led = ledger(spark, w)
    ours = spark.read.parquet(w + '/series_all_levels')
    fp = fingerprint(ours.filter(F.col('level') == 4))
    rows_out = ours.groupBy('level').count().collect()
    ok_l4 = fp.get('4') == J['expected_fp_l4']
    return {'ledger': led, 'ledger_ok': None, 'fp_l4': fp.get('4'), 'l4_ok': ok_l4, 'agg_ok': None,
            'rows_by_level': {str(int(r['level'])): int(r['count']) for r in rows_out}, 'ok': ok_l4}


def main():
    ap = base_args('NB30 J1-ETL: one ETL run (NB25b logic) on a Dataproc cluster')
    ap.add_argument('--rep', type=int, required=True, help='0 = warm-up, 1..3 = measured')
    ap.add_argument('--subset', choices=sorted(SUBSETS), default='full')
    a = ap.parse_args()
    base_text = read_text(a.base)
    J = json.loads(base_text)
    BASE_SHA = hashlib.sha256(base_text.encode('utf-8')).hexdigest()
    sp = 4 * a.workers * a.executor_cores
    J['e1_shuffle_partitions'] = J['e23_shuffle_partitions'] = sp
    evdir = _join(a.out, f'eventlog/{a.name}')
    if not _is_uri(evdir):
        Path(evdir).mkdir(parents=True, exist_ok=True)
    conf = {**J['spark_conf'], 'spark.sql.shuffle.partitions': str(sp), 'spark.sql.adaptive.coalescePartitions.enabled': 'false',
            'spark.sql.ansi.enabled': 'true', 'spark.eventLog.enabled': 'true', 'spark.eventLog.dir': evdir if _is_uri(evdir) else Path(evdir).resolve().as_uri(),
            'spark.eventLog.compress': 'false', 'spark.eventLog.rolling.enabled': 'false'}
    J['spark_conf'] = conf
    t_submit = time.perf_counter()
    spark = session(a.name, a.master, conf)
    n_exec, waited = wait_executors(spark, 0 if a.master else a.workers)
    conf_seen, env = snapshot(spark)
    _ACTIVE.update(tag=a.name, buckets=SUBSETS[a.subset])
    if SUBSETS[a.subset] is not None:
        hh = pd.DataFrame(J['households'])
        keep = set(spark.createDataFrame(hh[['meter_id']]).filter(bucket_of(F.col('meter_id')).isin(SUBSETS[a.subset]))
                   .toPandas()['meter_id'])
        J['households'] = hh[hh['meter_id'].isin(keep)].reset_index(drop=True).astype(object).to_dict('list')
        J['expected_fp_l4'] = J['weak_expected_fp_l4'][a.subset]
    work = _join(a.out, f'work/{a.name}')
    J['run'] = {'name': a.name, 'k': a.workers, 'rep': a.rep, 'master': a.master, 'work': work, 'result': ''}
    res = run(J)                         # NB25b run(): E1 -> E2 -> E3 timed, then verify(); stops the session
    res.update({'nb30': NB30_META, 'base_sha256': BASE_SHA, 'job': 'ETL', 'name': a.name, 'workers': a.workers, 'rep': a.rep, 'measured': a.rep >= 1,
                'subset': a.subset, 'buckets': SUBSETS[a.subset], 'households': len(J['households']['meter_id']),
                'shuffle_partitions': sp, 'executors_registered': n_exec, 'executor_wait_s': waited, 'conf': conf_seen, 'env': env,
                'eventlog_dir': evdir, 'submit_to_end_s': time.perf_counter() - t_submit})
    res['config'] = {k: v for k, v in res['config'].items() if k != 'work'}
    remove_tree(work)
    write_text(_join(a.out, f'results/{a.name}.json'), json.dumps(res, default=str, indent=1))
    print('NB30_RESULT', a.name, 'error' if res.get('error') else 'ok', round(res.get('etl_s') or 0, 1), 's', flush=True)


if __name__ == '__main__':
    main()
'''

J6_WRAP = r'''
STORED = {'store19': ['SN48', 'SN336', 'SWA7'], 'store21': ['GBM_L4', 'GBM_agg'], 'store21b': ['GBM_L4_kwh', 'GBM_L4_kwh_BU']}


def reference_check(spark, J, work, tol):
    """J6_REPRODUCES_STORE: the reference J6 run against the stored forecasts of NB19/NB21/NB21b/NB23 for the same origin."""
    D = pd.Timestamp(J['origin'])
    month = D.strftime('%Y-%m')

    def stored(path, models, extra=None):
        df = (spark.read.parquet(path).filter((F.col('horizon_type') == 'dayahead') & F.col('model').isin(models)
                                              & (F.col('origin_month') == month) & (F.col('origin') == ntz(D))))
        if extra is not None:
            df = df.filter(extra)
        return df

    def compare(mine, theirs, keys):
        j = mine.merge(theirs, on=keys, how='outer', indicator=True)
        both = j[j['_merge'] == 'both']
        err = np.abs(both['yhat'] - both['stored']) / np.maximum(np.abs(both['stored']), 1e-3)
        by = both.assign(err=err).groupby('model')['err'].max().to_dict() if 'model' in keys else {'all': float(err.max()) if len(err) else None}
        return {'rows': int(len(j)), 'only_one_side': int((j['_merge'] != 'both').sum()), 'max_rel_err': by,
                'ok': bool(len(both) == len(j) and len(both) > 0 and float(err.max()) <= tol)}

    cands = spark.read.parquet(_join(work, 'cands')).select('model', 'unique_id', 'h', F.col('yhat').cast('double')).toPandas()
    final = spark.read.parquet(_join(work, 'final')).filter(F.col('level') < 4).select('unique_id', 'h', F.col('yhat').cast('double')).toPandas()
    mint = spark.read.parquet(_join(work, 'mint.parquet')).filter(F.col('level') < 4).select('unique_id', 'h', F.col('yhat').cast('double')).toPandas()
    ref = None
    for key, models in STORED.items():
        p = stored(J['ref_stores'][key], models).select('model', 'unique_id', F.col('h').cast('int').alias('h'),
                                                        F.col('yhat').cast('double').alias('stored')).toPandas()
        ref = p if ref is None else pd.concat([ref, p], ignore_index=True)
    s23 = stored(J['ref_stores']['store23'], ['RB_SEL', 'RB_GBM']).select('model', 'reconciler', 'unique_id', F.col('h').cast('int').alias('h'),
                                                                           F.col('yhat').cast('double').alias('stored')).toPandas()
    out = {'candidates': compare(cands, ref, ['model', 'unique_id', 'h']),
           'final_RB_SEL_base': compare(final, s23[(s23['model'] == 'RB_SEL') & (s23['reconciler'] == 'base')][['unique_id', 'h', 'stored']], ['unique_id', 'h']),
           'mint_RB_GBM_shrink': compare(mint, s23[(s23['model'] == 'RB_GBM') & (s23['reconciler'] == 'MinT-shrink')][['unique_id', 'h', 'stored']], ['unique_id', 'h'])}
    out['ok'] = all(v['ok'] for v in out.values())
    return out


def main():
    ap = base_args('NB30 J6: "tomorrow for the whole system" (NB25 run_config) on a Dataproc cluster')
    ap.add_argument('--min-reps', type=int, default=5)
    ap.add_argument('--max-reps', type=int, default=10)
    ap.add_argument('--budget-min', type=float, default=30)
    ap.add_argument('--driver-memory', default='10g')
    ap.add_argument('--no-reference', action='store_true')
    a = ap.parse_args()
    base_text = read_text(a.base)
    J = json.loads(base_text)
    BASE_SHA = hashlib.sha256(base_text.encode('utf-8')).hexdigest()
    local = tempfile.mkdtemp(prefix='nb30_j6_')
    for key in ('dims_path', 'hh_path', 'selection_path'):
        J[key] = fetch(J[key], local)
    J['models'] = {m: fetch(p, str(Path(local) / 'models' / m)) for m, p in J['models'].items()}
    J['driver_memory'] = a.driver_memory
    sp = 4 * a.workers * a.executor_cores
    evdir = _join(a.out, f'eventlog/{a.name}')
    if not _is_uri(evdir):
        Path(evdir).mkdir(parents=True, exist_ok=True)
    conf = {'spark.sql.shuffle.partitions': str(sp), 'spark.sql.adaptive.coalescePartitions.enabled': 'false',
            'spark.sql.execution.arrow.pyspark.enabled': 'true', 'spark.python.worker.reuse': 'true', 'spark.sql.session.timeZone': 'UTC',
            'spark.sql.sources.partitionColumnTypeInference.enabled': 'false', 'spark.sql.autoBroadcastJoinThreshold': str(64 * 1024 * 1024),
            'spark.sql.ansi.enabled': 'true', 'spark.eventLog.enabled': 'true', 'spark.eventLog.dir': evdir if _is_uri(evdir) else Path(evdir).resolve().as_uri(),
            'spark.eventLog.compress': 'false', 'spark.eventLog.rolling.enabled': 'false', 'spark.local.dir': str(Path(local) / 'spark')}
    t_submit = time.perf_counter()
    spark = session(a.name, a.master, conf)
    n_exec, waited = wait_executors(spark, 0 if a.master else a.workers)
    conf_seen, env = snapshot(spark)
    work = _join(a.out, f'work/{a.name}')
    reference = None
    if not a.no_reference:
        boosters = {m: load_booster(p) for m, p in J['models'].items()}
        spark.sparkContext.setJobGroup(f'{a.name}|reference', 'J6 reference run')
        t0 = time.perf_counter()
        info = j6_full(spark, J, boosters, _join(work, 'ref'))
        reference = {'wall_s': time.perf_counter() - t0, 'times': info.pop('times'), 'info': info}
        reference['compare'] = reference_check(spark, J, _join(work, 'ref'), J['match_tol'])
        spark.catalog.clearCache()
    C = {'name': a.name, 'job': 'J6', 'k': a.workers, 'master': a.master or 'yarn', 'partitions': sp, 'n': None, 'priority': 1,
         'min_reps': a.min_reps, 'max_reps': a.max_reps, 'budget_s': a.budget_min * 60, 'work': _join(work, 'bench'),
         'local_dir': str(Path(local) / 'spark'), 'eventlog_uri': evdir}
    res = run_config(J, C)               # NB25 run_config: 1 warm-up + 5..10 reps, CI rule, own (here: the same) session; stops it
    res.update({'nb30': NB30_META, 'base_sha256': BASE_SHA, 'job': 'J6', 'name': a.name, 'workers': a.workers, 'shuffle_partitions': sp,
                'executors_registered': n_exec, 'executor_wait_s': waited, 'conf': conf_seen, 'env': env, 'reference': reference,
                'eventlog_dir': evdir, 'submit_to_end_s': time.perf_counter() - t_submit})
    remove_tree(work)
    shutil.rmtree(local, ignore_errors=True)
    write_text(_join(a.out, f'results/{a.name}.json'), json.dumps(res, default=str, indent=1))
    print('NB30_RESULT', a.name, 'error' if res.get('error') else 'ok', len(res.get('reps', [])), 'reps', flush=True)


if __name__ == '__main__':
    main()
'''

META_TEXT = pprint.pformat(META, width=120)
ETL_JOB = ('"""NB30 J1-ETL job (protocol P2, D21). Part 1 is the NB25b job file of ' + NB25B_RUN + ' verbatim (sha256 ' + NB25B_SHA +
           ', its __main__ block removed); part 2 is the NB30 wrapper.\n\nUsage (Dataproc): gcloud dataproc jobs submit pyspark nb30_etl_job.py ... -- '
           '--base gs://.../etl_base.json --out gs://.../nb30/<run_id> --name ETL_w2_full_r1 --workers 2 --rep 1 --subset full\n"""\n'
           '# =============================================================================== NB25b ETL job (verbatim)\n'
           + NB25B_BODY + '\n' + COMMON_WRAP.replace('@@META@@', META_TEXT) + ETL_WRAP)
J6_JOB = ('"""NB30 J6 job (protocol P2, D21): v2_harness.py verbatim + NB25 JOB_CODE (path-join patch only, VERSION_DIFF.md) + NB30 wrapper.\n\n'
          'Usage (Dataproc): gcloud dataproc jobs submit pyspark nb30_j6_job.py ... -- --base gs://.../j6_base.json --out gs://.../nb30/<run_id> '
          '--name J6_w2 --workers 2\n"""\n'
          '# =============================================================================== v2_harness.py (verbatim)\n' + HARNESS +
          '\n# =============================================================================== NB25 JOB_CODE (sha256 ' + NB25_JOB_SHA + ')\n'
          'import json, os, sys, time, traceback\nfrom pathlib import Path\n\n\ndef _join(base, name):\n    return str(base).rstrip("/") + "/" + name\n'
          + NB25_JOB_PATCHED + '\n' + COMMON_WRAP.replace('@@META@@', META_TEXT) + J6_WRAP)
compile(ETL_JOB, 'nb30_etl_job.py', 'exec')
compile(J6_JOB, 'nb30_j6_job.py', 'exec')

# ============================================================================ run script
RUN_ALL = r'''#!/usr/bin/env bash
# NB30 (protocol P2, D21): strong / weak scaling of ETL and J6 on Dataproc. Generated by build_dataproc_scaling.py.
#   protocol @@PROTOCOL_TAG@@ = @@PROTOCOL_COMMIT@@, build commit @@BUILD_COMMIT@@
# Usage:  cp nb30.env.example nb30.env && edit it;  bash nb30_run_all.sh nb30.env      (DRY_RUN=1 prints the gcloud calls only)
# Every cluster: --max-idle=30m --max-age=6h; the EXIT trap deletes any cluster of this run, also after an error.
set -euo pipefail
export PYTHONIOENCODING=utf-8
ENV_FILE="${1:-nb30.env}"
# shellcheck disable=SC1090
source "$ENV_FILE"
: "${PROJECT:?}" "${REGION:?}" "${BUCKET:?}"
ORDER="${ORDER:-2 4 8}"
IMAGE_VERSIONS="${IMAGE_VERSIONS:-3.0-debian12 2.3-debian12}"
PIP_PACKAGES="${PIP_PACKAGES:-xgboost==3.4.1,pandas==2.3.3,pyarrow==23.0.1,numpy==2.1.3,scipy==1.16.3,gcsfs,psutil}"
PIP_FALLBACK="${PIP_FALLBACK:-xgboost==3.4.1,gcsfs,psutil}"
MACHINE=n2-standard-4
DISK_GB="${DISK_GB:-100}"
PRICE_NODE_H="${PRICE_NODE_H:-0.194236}"     # n2-standard-4 on-demand, us-central1 (USD/h); check your region
PRICE_DATAPROC_VCPU_H="${PRICE_DATAPROC_VCPU_H:-0.010}"
PRICE_DISK_GB_MONTH="${PRICE_DISK_GB_MONTH:-0.04}"
DRY_RUN="${DRY_RUN:-0}"
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
RUN_ID="${RUN_ID:-V2_30_DATAPROC_$(date -u +%Y%m%dT%H%M%SZ)}"
TAG="$(echo "$RUN_ID" | tr 'A-Z_' 'a-z-' | sed 's/^v2-30-dataproc-//' | cut -c1-15)"
OUT="gs://$BUCKET/nb30/$RUN_ID"
INPUTS="gs://$BUCKET/nb30/inputs"
LOCAL="$HERE/runs/$RUN_ID"
mkdir -p "$LOCAL/clusters" "$LOCAL/checks"
EVENTS="$LOCAL/events.jsonl"

run() { if [ "$DRY_RUN" = "1" ]; then echo "[dry-run] $*" >&2; else "$@"; fi; }
now() { date -u +%Y-%m-%dT%H:%M:%SZ; }
event() { printf '{"utc":"%s","event":"%s","cluster":"%s","detail":"%s"}\n' "$(now)" "$1" "${2:-}" "${3:-}" >> "$EVENTS"; echo "[$(now)] $1 ${2:-} ${3:-}"; }

CREATED=()
cleanup() {
  for c in "${CREATED[@]:-}"; do
    [ -n "$c" ] || continue
    if [ "$DRY_RUN" != "1" ] && gcloud dataproc clusters describe "$c" --region "$REGION" --project "$PROJECT" >/dev/null 2>&1; then
      event cluster_delete_trap "$c"
      gcloud dataproc clusters delete "$c" --region "$REGION" --project "$PROJECT" --quiet || true
    fi
  done
  check_deleted final
  upload_meta || true
}
check_deleted() {
  local where="$1" n=0 list="[]"
  if [ "$DRY_RUN" != "1" ]; then
    list="$(gcloud dataproc clusters list --region "$REGION" --project "$PROJECT" --filter="clusterName:nb30-$TAG" --format=json || echo '[]')"
    n="$(echo "$list" | python3 -c 'import json,sys; print(len(json.load(sys.stdin)))')"
  fi
  printf '{"utc":"%s","after":"%s","prefix":"nb30-%s","remaining":%s}\n' "$(now)" "$where" "$TAG" "$n" > "$LOCAL/checks/cluster_check_$where.json"
  event cluster_list "$where" "remaining=$n"
}
upload_meta() {
  run gsutil -q -m cp -r "$LOCAL/clusters" "$LOCAL/checks" "$EVENTS" "$LOCAL/run_meta.json" "$OUT/meta/"
}
trap cleanup EXIT

# ---- 0. jobs, inputs, quota, cost estimate
SHA_ETL="$(sha256sum "$HERE/nb30_etl_job.py" | cut -d' ' -f1)"
SHA_J6="$(sha256sum "$HERE/nb30_j6_job.py" | cut -d' ' -f1)"
MAXK=0; for k in $ORDER; do [ "$k" -gt "$MAXK" ] && MAXK=$k; done
NEED_CPU=$(( (MAXK + 1) * 4 ))
if [ "$DRY_RUN" != "1" ]; then
  gsutil -q stat "$INPUTS/inputs_manifest.json" || { echo "Thiếu $INPUTS/inputs_manifest.json: chạy 30a trước." >&2; exit 2; }
  BLOC="$(gcloud storage buckets describe "gs://$BUCKET" --project "$PROJECT" --format='value(location)' | tr 'A-Z' 'a-z')"
  if [ "$BLOC" != "$REGION" ]; then echo "Bucket gs://$BUCKET ở '$BLOC', khác region cụm '$REGION': đọc dữ liệu qua mạng làm sai số đo. Dùng bucket cùng region." >&2; exit 5; fi
  QUOTA="$(gcloud compute regions describe "$REGION" --project "$PROJECT" --format=json | python3 -c 'import json,sys; q=[x for x in json.load(sys.stdin)["quotas"] if x["metric"]=="N2_CPUS"]; print(int(q[0]["limit"]) if q else 0)')"
  if [ "$QUOTA" -lt "$NEED_CPU" ]; then echo "Quota N2_CPUS ở $REGION = $QUOTA < $NEED_CPU cần cho $MAXK worker. Xin tăng quota hoặc bỏ $MAXK khỏi ORDER." >&2; exit 3; fi
fi
python3 - "$ORDER" "$PRICE_NODE_H" "$PRICE_DATAPROC_VCPU_H" "$PRICE_DISK_GB_MONTH" "$DISK_GB" <<'PY'
import sys
order, node, dp, disk_m, gb = sys.argv[1].split(), float(sys.argv[2]), float(sys.argv[3]), float(sys.argv[4]), float(sys.argv[5])
per_node = node + 4 * dp + gb * disk_m / 730
hours = {2: 3.0, 4: 2.0, 8: 1.4}          # ETL 1+3 + J6 + weak ETL 1+3 + create/delete, rough upper estimates
tot = 0
print('Ước tính chi phí (USD, giá theo giờ của tham số trong nb30.env):')
for i, k in enumerate(order):
    k = int(k); h = hours.get(k, 2.0) * (0.6 if order[:i].count(str(k)) else 1.0)
    c = (k + 1) * per_node * h; tot += c
    print(f'  {k} worker: {k + 1} nút x {per_node:.3f} USD/h x ~{h:.1f} h = {c:.2f} USD')
print(f'  Tổng dự kiến ~{tot:.2f} USD, ~{sum(hours.get(int(k), 2.0) for k in order):.1f} giờ (chưa gồm lưu trữ GCS)')
PY
run gsutil -q cp "$HERE/nb30_etl_job.py" "$HERE/nb30_j6_job.py" "$OUT/jobs/"
cat > "$LOCAL/run_meta.json" <<JSON
{"run_id": "$RUN_ID", "protocol_tag": "@@PROTOCOL_TAG@@", "protocol_commit": "@@PROTOCOL_COMMIT@@", "build_commit": "@@BUILD_COMMIT@@",
 "project_hash": "$(echo -n "$PROJECT" | sha256sum | cut -c1-12)", "region": "$REGION", "order": "$ORDER", "image_versions_tried": "$IMAGE_VERSIONS",
 "machine_type": "$MACHINE", "disk_gb": $DISK_GB, "pip_packages": "$PIP_PACKAGES", "pip_fallback": "$PIP_FALLBACK",
 "price_node_h": $PRICE_NODE_H, "price_dataproc_vcpu_h": $PRICE_DATAPROC_VCPU_H, "price_disk_gb_month": $PRICE_DISK_GB_MONTH,
 "job_sha256": {"nb30_etl_job.py": "$SHA_ETL", "nb30_j6_job.py": "$SHA_J6"}, "inputs": "$INPUTS", "out": "$OUT", "dry_run": $DRY_RUN,
 "start_utc": "$(now)"}
JSON
event run_start "" "$RUN_ID"

submit() {   # submit <cluster> <k> <job file> <name> <args...>
  local cl="$1" k="$2" job="$3" name="$4"; shift 4
  local props="spark.executor.instances=$k,spark.executor.cores=4,spark.executor.memory=10g,spark.dynamicAllocation.enabled=false"
  props="$props,spark.driver.memory=10g,spark.sql.shuffle.partitions=$((16 * k)),spark.sql.adaptive.coalescePartitions.enabled=false"
  event job_start "$cl" "$name"
  if run gcloud dataproc jobs submit pyspark "$OUT/jobs/$job" --cluster "$cl" --region "$REGION" --project "$PROJECT" \
       --properties "$props" -- --out "$OUT" --name "$name" --workers "$k" "$@" > "$LOCAL/clusters/$name.log" 2>&1; then
    event job_end "$cl" "$name ok"
  else
    event job_end "$cl" "$name FAILED"
  fi
}

SEEN=" "
IMAGE_USED=""
for idx_k in $(echo "$ORDER" | tr ' ' '\n' | nl -w1 -s: ); do
  idx="${idx_k%%:*}"; k="${idx_k##*:}"
  CL="nb30-$TAG-w$k-$idx"
  CREATED+=("$CL")
  created=0
  for img in ${IMAGE_USED:-$IMAGE_VERSIONS}; do
    for pip in "$PIP_PACKAGES" "$PIP_FALLBACK"; do
      event cluster_create_start "$CL" "image=$img pip=$pip"
      if run gcloud dataproc clusters create "$CL" --region "$REGION" --project "$PROJECT" --image-version "$img" \
           --master-machine-type "$MACHINE" --worker-machine-type "$MACHINE" --num-workers "$k" \
           --master-boot-disk-size "$DISK_GB" --worker-boot-disk-size "$DISK_GB" --max-idle 30m --max-age 6h \
           --properties "^#^dataproc:pip.packages=$pip" --quiet > "$LOCAL/clusters/$CL.create.log" 2>&1; then
        created=1; IMAGE_USED="$img"; event cluster_create_end "$CL" "image=$img pip=$pip"; break 2
      fi
      event cluster_create_failed "$CL" "image=$img pip=$pip"
      run gcloud dataproc clusters delete "$CL" --region "$REGION" --project "$PROJECT" --quiet >/dev/null 2>&1 || true
    done
  done
  if [ "$created" != "1" ]; then echo "Không tạo được cụm $CL" >&2; exit 4; fi
  if [ "$DRY_RUN" != "1" ]; then
    gcloud dataproc clusters describe "$CL" --region "$REGION" --project "$PROJECT" --format=json > "$LOCAL/clusters/$CL.describe.json"
  else
    echo "{\"clusterName\": \"$CL\", \"dry_run\": true}" > "$LOCAL/clusters/$CL.describe.json"
  fi
  # ETL strong (100%): 1 warm-up + 3 measured, one job (= one driver process, one SparkSession) each
  for rep in 0 1 2 3; do
    submit "$CL" "$k" nb30_etl_job.py "ETL_w${k}_full_i${idx}_r${rep}" --base "$INPUTS/etl_base.json" --rep "$rep" --subset full
  done
  # J6: reference run + NB25 run_config (1 warm-up + 5..10 reps)
  submit "$CL" "$k" nb30_j6_job.py "J6_w${k}_i${idx}" --base "$INPUTS/j6_base.json" --min-reps 5 --max-reps 10 --budget-min 30
  # ETL weak: 2 -> 25%, 4 -> 50% (8 x 100% is the strong run); first visit of each worker count only
  case " $SEEN " in *" $k "*) ;; *)
    case "$k" in 2) sub=q25;; 4) sub=q50;; *) sub="";; esac
    if [ -n "$sub" ]; then
      for rep in 0 1 2 3; do
        submit "$CL" "$k" nb30_etl_job.py "ETL_w${k}_${sub}_i${idx}_r${rep}" --base "$INPUTS/etl_base.json" --rep "$rep" --subset "$sub"
      done
    fi;;
  esac
  SEEN="$SEEN$k "
  event cluster_delete_start "$CL"
  run gcloud dataproc clusters delete "$CL" --region "$REGION" --project "$PROJECT" --quiet
  event cluster_delete_end "$CL"
  check_deleted "$CL"
done
python3 - "$LOCAL/run_meta.json" "$IMAGE_USED" <<'PY'
import json, sys, datetime
p = sys.argv[1]; m = json.load(open(p)); m['image_used'] = sys.argv[2]
m['end_utc'] = datetime.datetime.now(datetime.timezone.utc).strftime('%Y-%m-%dT%H:%M:%SZ'); json.dump(m, open(p, 'w'), indent=1)
PY
event run_end "" "$RUN_ID"
echo "Xong. Kết quả: $OUT  (tải về: gsutil -m cp -r $OUT .)"
'''
for k, v in {'@@PROTOCOL_TAG@@': PROTOCOL_TAG, '@@PROTOCOL_COMMIT@@': PROTOCOL_COMMIT, '@@BUILD_COMMIT@@': BUILD_COMMIT}.items():
    RUN_ALL = RUN_ALL.replace(k, v)

ENV_EXAMPLE = '''# NB30: copy to nb30.env and fill in. Never commit nb30.env (it names your project).
PROJECT=your-gcp-project
REGION=us-central1
BUCKET=your-bucket              # same region as the clusters; 30a staged the inputs under gs://$BUCKET/nb30/inputs
ORDER="2 4 8"                   # "2 4 8 8 4 2" = full warm-up-neutral order of P2; "2 4" when the budget has no room for 8 workers
IMAGE_VERSIONS="3.0-debian12 2.3-debian12"   # first image that creates a cluster is used for the whole run
PRICE_NODE_H=0.194236           # n2-standard-4 on-demand USD/h in REGION (check the pricing page)
PRICE_DATAPROC_VCPU_H=0.010
PRICE_DISK_GB_MONTH=0.04
DISK_GB=100
DRY_RUN=0
'''

VERSION_DIFF = '''# NB30 — thay đổi của job so với lượt Kaggle (NB25 / NB25b)

Tệp này ghi **mọi** thay đổi giữa mã đã chạy trên Kaggle (Spark 4.0.4, Python 3.13, `local[k]`) và mã chạy trên Dataproc, theo mục 3 của P2. Phiên bản thực tế của image, Spark, Python và các thư viện được mỗi job ghi vào `results/*.json`; 30b tổng hợp chúng thành `tables/NB30_versions.csv`.

## Mã

| # | Tệp | Thay đổi | Lý do |
|---|---|---|---|
| 1 | `nb30_j6_job.py` | Trong `j6_full` và `j6_l4`, `w = lambda name: str(Path(work) / name)` được thay bằng `w = lambda name: _join(work, name)`, với `_join` nối chuỗi bằng `/`. | `pathlib.Path('gs://b/x')` thành `gs:/b/x`, nên đường dẫn GCS bị hỏng. Với đường dẫn cục bộ, kết quả không đổi. |
| 2 | `nb30_etl_job.py` | `stage()` của NB25b được bọc để gắn job group `<lần chạy>|<bước>` trước khi gọi bản gốc. | Để 30b tách được các stage của bước ROLLUP (E3) trong event log. Logic và phần đo giờ không đổi. |
| 3 | `nb30_etl_job.py` | `source_frame()` và `verify()` được bọc. Chúng chỉ đổi hành vi khi chạy tập con của weak scaling (lọc công tơ theo `xxhash64`; đối chiếu L4 với dấu vân tay của tập con). | P2 mục 4. Ở lượt 100%, hai hàm chạy đúng bản NB25b. |
| 4 | cả hai | Số phân vùng shuffle = 16·k cho mọi bước (NB25b: 96 cho E1, 64 cho E2/E3). `spark.sql.adaptive.coalescePartitions.enabled = false`. | P2 mục 3. |
| 5 | cả hai | `spark.sql.ansi.enabled = true`. | Spark 4.0 bật mặc định; nếu image dùng Spark 3.5 thì phải đặt rõ để giữ cùng ngữ nghĩa. |
| 6 | `nb30_j6_job.py` | `dims`, bảng hộ, bảng lựa chọn và booster được chép về đĩa của driver trước khi chạy. | `pd.read_parquet` và `load_booster` của NB25 đọc tệp cục bộ. |
| 7 | cả hai | Job đợi đủ k executor đăng ký rồi mới đo. | Trên YARN, executor khởi động bất đồng bộ. |

## Môi trường

- **Image.** Dùng image Spark 4.0 nếu tạo được cụm (`3.0-debian12`); nếu không, dùng `2.3-debian12` (Spark 3.5, Python 3.11). Bản dùng thực tế nằm trong `meta/run_meta.json` (`image_used`).
- **Thư viện.** Cài bằng `dataproc:pip.packages` với các phiên bản như NB25: xgboost 3.4.1, pandas 2.3.3, pyarrow 23.0.1, numpy 2.1.3, scipy 1.16.3, cùng gcsfs. Nếu cụm không tạo được với bộ này, script thử bộ dự phòng chỉ ghim xgboost, và ghi lại.
- **Lưu trữ.** Kaggle dùng đĩa cục bộ; Dataproc dùng GCS cho dữ liệu đầu vào, dữ liệu trung gian và đầu ra (cách hiểu 6).
'''

README_DP = '''# NB30 — đo khả năng mở rộng trên Dataproc (P2, D21)

Các bước theo thứ tự:

1. **30a (Kaggle).** Gắn các input của NB25b và NB25: CSV LCL, `v2-hierarchy-data`, cùng output NB19, NB21, NB21b, NB23 (kèm `models/`). Liên kết tài khoản Google Cloud qua *Add-ons → Google Cloud Services*, điền `gcp_project` và `bucket` trong `CONFIG`, rồi chạy. Notebook kiểm hash, dựng `etl_base.json` và `j6_base.json`, rồi chép đầu vào lên `gs://<bucket>/nb30/inputs/` cùng `inputs_manifest.json`.
2. **Trên máy có `gcloud` (Cloud Shell là đủ).**
   - Chép `nb30.env.example` thành `nb30.env` rồi điền giá trị; tệp này không commit.
   - Chạy thử `DRY_RUN=1 bash nb30_run_all.sh nb30.env` để xem các lệnh sẽ chạy.
   - Chạy thật bằng `bash nb30_run_all.sh nb30.env`.
   - Mỗi số worker dùng một cụm mới (`--max-idle=30m --max-age=6h`). Cụm bị xóa ngay sau khi xong, và bẫy `EXIT` cũng xóa cụm khi có lỗi.
   - Cần quota ≥ 36 vCPU N2 cho 8 worker; script kiểm quota trước khi chạy.
3. **Tải kết quả.** Chạy `gsutil -m cp -r gs://<bucket>/nb30/<run_id> .`. Ghi tổng chi phí thực tế lấy từ trang Billing vào `<run_id>/billing_actual.json`, dạng `{"usd": 12.34, "note": "Billing > Reports, lọc theo label/thời gian"}`.
4. **30b.** Đưa thư mục `<run_id>` lên Kaggle làm dataset, hoặc chạy trên máy cá nhân, rồi chạy `30b_dataproc_scaling_analysis.ipynb`. Notebook tính bảng, hình, check và câu kết luận.

Danh sách thay đổi so với mã đã chạy trên Kaggle nằm ở `VERSION_DIFF.md`.
'''

DP.mkdir(exist_ok=True)
files = {'nb30_etl_job.py': ETL_JOB, 'nb30_j6_job.py': J6_JOB, 'nb30_run_all.sh': RUN_ALL, 'nb30.env.example': ENV_EXAMPLE,
         'VERSION_DIFF.md': VERSION_DIFF, 'README.md': README_DP}
for name, text in files.items():
    (DP / name).write_text(text, encoding='utf-8', newline='\n')
JOB_SHA = {n: hashlib.sha256(files[n].encode('utf-8')).hexdigest() for n in ('nb30_etl_job.py', 'nb30_j6_job.py', 'nb30_run_all.sh')}
gi = DP / '.gitignore'
gi.write_text('nb30.env\nruns/\n', encoding='utf-8', newline='\n')
print('Wrote dataproc/:', {k: v[:12] for k, v in JOB_SHA.items()})

# ============================================================================ 30a notebook
MAX_FILL_GAP = int(json.loads((HERE / 'protocol_v2.json').read_text(encoding='utf-8'))['panel']['max_fill_gap_slots'])
STAGE_FROZEN = {k: P2_FROZEN[k] for k in ('origin', 'match_tol', 'expected_ledger', 'weak_seed', 'weak_buckets', 'protocol_tag')}


def md(text):
    return {'cell_type': 'markdown', 'metadata': {}, 'source': text.strip('\n')}


def code(text):
    return {'cell_type': 'code', 'metadata': {}, 'execution_count': None, 'outputs': [], 'source': text.strip('\n')}


CELLS = []
CELLS.append(md(r'''
# NB30a — Kiểm và chép đầu vào lên GCS cho NB30 trên Dataproc (P2, D21)

NB30 đo strong và weak scaling theo **số nút** trên cụm Google Cloud Dataproc (2 → 4 → 8 worker `n2-standard-4`). Có hai tác vụ:

- **J1-ETL** (logic NB25b): CSV → Silver → lưới L4 → ROLLUP;
- **J6** (định nghĩa NB25(a)): dự báo "ngày mai" cho 4.467 chuỗi.

Notebook này là bước 1 trong 3:

1. **30a (notebook này).** Kiểm hash các đầu vào, tính các giá trị chuẩn (sổ dòng, dấu vân tay L4 của tập đủ và hai tập con weak), dựng `etl_base.json` và `j6_base.json`, rồi chép mọi thứ lên `gs://<bucket>/nb30/inputs/` cùng `inputs_manifest.json` (sha256 từng tệp).
2. **`dataproc/nb30_run_all.sh`.** Tạo cụm, chạy job, xóa cụm.
3. **30b.** Phân tích.

Kho dự báo chỉ được chép phần cần cho J6 và cho phép so tái lập: các phân vùng tháng 01–02/2014 (cách hiểu 9 của `protocol_ext/P2_NB30_CACH_HIEU.md`).

### Chạy trên Kaggle

1. **Chạy thử FIXTURE trước.** Đặt `FIXTURE = True` rồi chọn *Run All*. Ô FIXTURE sinh CSV giả của 24 công tơ, dựng DATA, mô hình và kho dự báo giả bằng chính mã job, rồi chép vào một thư mục cục bộ thay cho GCS. Ô này không đọc dữ liệu thật.
2. **Lượt thật.**
   - Gắn CSV LCL (8,5 GB), `v2-hierarchy-data`, và output NB19, NB21, NB21b, NB23 (gồm `models/` của NB21 và NB21b).
   - Liên kết Google Cloud qua *Add-ons → Google Cloud Services*.
   - Điền `gcp_project` và `bucket`, bật Internet, rồi chạy. Thời gian chép khoảng 20–40 phút.
'''))
CELLS.append(code(r'''
import importlib.util, subprocess, sys
for package, spec in [('pyspark', 'pyspark==4.0.4'), ('pyarrow', 'pyarrow'), ('pandas', 'pandas'), ('scipy', 'scipy'), ('xgboost', 'xgboost'),
                      ('IPython', 'IPython'), ('psutil', 'psutil'), ('google.cloud.storage', 'google-cloud-storage')]:
    try:
        found = importlib.util.find_spec(package) is not None
    except ModuleNotFoundError:
        found = False
    if not found:
        subprocess.check_call([sys.executable, '-m', 'pip', 'install', '-q', spec])
print('Python', sys.version)
'''))
CELLS.append(md(r'''
## Cấu hình

`mode = 'gcs'` chép đầu vào lên `gs://<bucket>/<gcs_prefix>`. `mode = 'local'` chép vào `local_stage_root` (FIXTURE dùng chế độ này). Các giá trị chuẩn lấy từ NB25b và NB01. `STAGE_FROZEN` là phần của P2 mà 30a dùng.
'''))
CELLS.append(code('''
CONFIG = {
    'input_root': '/kaggle/input',
    'output_root': '/kaggle/working',
    'scratch_root': '/tmp',
    'mode': 'gcs',                                  # 'gcs' | 'local'
    'gcp_project': '',                              # project Google Cloud (Add-ons -> Google Cloud Services)
    'bucket': '',                                   # bucket cùng region với cụm Dataproc
    'gcs_prefix': 'nb30/inputs',
    'local_stage_root': '',
    'csv_path': '', 'data_root': '', 'store19_root': '', 'store21_root': '', 'store21b_root': '', 'store23_root': '',
    'verify_input_hashes': True,
    'verify_csv_crc': True,
    'expected_csv_bytes': 8542818238,
    'expected_csv_crc32': 2906900970,
    'expected_data_manifest_sha256': '196a0b014bbbad8b092f115a30100962be8e34028c063bf7d26b3a3d7f958ac5',
    'expected_series': 4467,
    'expected_households': 4367,
    'expected_l4_rows': %d,
    'expected_ledger': %s,
    'max_fill_gap': %d,
    'silver_files': 96,
    'output_files_per_level': 8,
    'agg_tol': 1e-6,
    'origin': %r,
    'resid_origins': 28, 'resid_min_origins': 7, 'input_min_present_share': 0.95,
    'local_models': ['AutoETS_ZZA'], 'local_history_days': 57,
    'match_tol': %r,
    'weak_seed': %d,
    'weak_buckets': %s,
    'store_months': ['2014-01', '2014-02'],
    'spark_master': 'local[4]', 'driver_memory': '10g', 'upload_threads': 16,
    'protocol_tag': %r,
    'protocol_commit': %r,
    'protocol_tag_time': %r,
    'protocol_files_sha256': %s,
    'build_commit': %r,
    'job_sha256': %s,
    'fixture': False,
}
STAGE_FROZEN = %s
''' % (P2_FROZEN['expected_l4_rows'], pprint.pformat(P2_FROZEN['expected_ledger'], width=110), MAX_FILL_GAP, P2_FROZEN['origin'],
       P2_FROZEN['match_tol'], P2_FROZEN['weak_seed'], P2_FROZEN['weak_buckets'], PROTOCOL_TAG, PROTOCOL_COMMIT, TAG_TIME,
       pprint.pformat(PROTOCOL_SHA, width=110), BUILD_COMMIT, pprint.pformat(JOB_SHA, width=110),
       pprint.pformat(STAGE_FROZEN, width=110, sort_dicts=False))))
CELLS.append(md(r'''
## Hàm chung (`nb29_common.py`) và mã hai job Dataproc, nguyên văn

Hai job được nạp như thư viện (`__name__ = 'nb30_lib'`, nên `main()` không chạy). Notebook dùng `fingerprint`/`ledger` của job ETL và các hàm harness của job J6, nên giá trị chuẩn được tính bằng đúng mã mà cụm sẽ chạy.
'''))
CELLS.append(code(COMMON))
CELLS.append(code('JOB_TEXT = {%r: %r, %r: %r}' % ('nb30_etl_job.py', ETL_JOB, 'nb30_j6_job.py', J6_JOB)))
CELLS.append(code(r'''
JOB_SHA_NOW = {n: hashlib.sha256(t.encode('utf-8')).hexdigest() for n, t in JOB_TEXT.items()}
ETL_NS, J6_NS = {'__name__': 'nb30_lib'}, {'__name__': 'nb30_lib'}
exec(compile(JOB_TEXT['nb30_etl_job.py'], 'nb30_etl_job.py', 'exec'), ETL_NS)
exec(compile(JOB_TEXT['nb30_j6_job.py'], 'nb30_j6_job.py', 'exec'), J6_NS)
F = J6_NS['F']
print({n: s[:12] for n, s in JOB_SHA_NOW.items()})
'''))

CELLS.append(md(r'''
## FIXTURE — kiểm thử toàn notebook trên dữ liệu giả

Đặt `FIXTURE = True` rồi chọn *Run All*. Ô này sinh một bộ đầu vào giả bằng chính mã của hai job:

1. CSV dạng LCL của 24 công tơ, từ 20/12/2013 đến 28/02/2014. CSV có một dòng `Null`, một dòng trùng và một ngày bị che.
2. DATA dựng bằng E1–E3 của job ETL (sổ dòng của lượt này là giá trị chuẩn).
3. Ba booster XGBoost nhỏ; kho NB19/NB21/NB21b dựng bằng harness; kho NB23 dựng bằng một lượt `j6_full`.

Sau đó notebook chạy như lượt thật ở chế độ `local`. Ô này không đọc dữ liệu thật.
'''))
CELLS.append(code(r'''
FIXTURE = False
FIXTURE_ROOT = '/tmp/nb30a_fixture'


def make_fixture_30a(root, spark):
    """Synthetic LCL CSV -> DATA (job E1-E3) -> boosters -> stores 19/21/21b (harness) -> store 23 (j6_full). Nothing real is read."""
    import shutil
    import xgboost as xgb
    root = Path(root)
    shutil.rmtree(root, ignore_errors=True)
    inp = root / 'input'
    rng = np.random.default_rng(3001)
    rows_hh = []
    for t in ('Std', 'ToU'):
        for a in ('Affluent', 'Adversity'):
            for f in range(2):
                for i in range(3):
                    mid = f'MAC{len(rows_hh):06d}'
                    fid = f'{t}/{a}/F{f:03d}'
                    rows_hh.append({'meter_id': mid, 'tariff': t, 'acorn_grp': a, 'feeder_id': fid, 'l1_id': f'Total/{t}',
                                    'l2_id': f'Total/{t}/{a}', 'l3_id': f'Total/{fid}', 'l4_id': f'Total/{fid}/{mid}'})
    hh = pd.DataFrame(rows_hh)
    history = ['2013-12-20 00:30', '2014-02-28 00:00']
    ts = pd.date_range(history[0], history[1], freq='30min')
    hour = ts.hour.to_numpy() + ts.minute.to_numpy() / 60
    shape = 0.12 + 0.4 * np.exp(-((hour - 19) / 2.5) ** 2) + 0.1 * np.exp(-((hour - 8) / 1.5) ** 2)
    (inp / 'lcl').mkdir(parents=True)
    csv_path = inp / 'lcl' / 'CC_LCL-FullData.csv'
    with open(csv_path, 'w', encoding='utf-8', newline='') as fh:
        fh.write('LCLid,stdorToU,DateTime,KWH/hh (per half hour) ,Acorn,Acorn_grouped\n')
        for r in hh.itertuples():
            y = (0.6 + rng.random()) * shape * rng.lognormal(0, 0.3, len(ts))
            keep = rng.random(len(ts)) > 0.003
            for d, v, k in zip(ts, y, keep):
                if k:
                    fh.write(f'{r.meter_id},{r.tariff},{d:%Y-%m-%d %H:%M:%S}.0000000,{v:.3f},ACORN-X,{r.acorn_grp}\n')
        fh.write(f'{hh.meter_id[0]},Std,2014-01-05 10:00:00.0000000,Null,ACORN-X,Affluent\n')
        fh.write(f'{hh.meter_id[1]},Std,2014-01-05 10:00:00.0000000,0.250,ACORN-X,Affluent\n')
        fh.write(f'{hh.meter_id[1]},Std,2014-01-05 10:00:00.0000000,0.250,ACORN-X,Affluent\n')
    header = ['LCLid', 'stdorToU', 'DateTime', 'KWH/hh (per half hour) ', 'Acorn', 'Acorn_grouped']
    mask_ds = [f'{d:%Y-%m-%d %H:%M:%S}' for d in pd.date_range('2014-01-19 00:30', '2014-01-20 00:00', freq='30min')]
    work = str(root / 'etl_work')
    J = {'csv': str(csv_path), 'csv_header': header, 'households': hh.astype(object).to_dict('list'), 'history': history, 'mask_ds': mask_ds,
         'max_fill_gap': CONFIG['max_fill_gap'], 'e1_shuffle_partitions': 4, 'silver_files': 4, 'e23_shuffle_partitions': 4, 'output_files_per_level': 2}
    t = {}
    ETL_NS['e1'](spark, J, work, t); ETL_NS['e2'](spark, J, work, t); ETL_NS['e3'](spark, J, work, t)
    ledger = ETL_NS['ledger'](spark, work)
    data = inp / 'v2-hierarchy-data' / 'DATA'
    data.mkdir(parents=True)
    shutil.copytree(work + '/series_all_levels', data / 'series_all_levels')
    s = pd.read_parquet(data / 'series_all_levels')
    s['level'] = s['level'].astype(int)
    parent = {**{k: 'Total' for k in hh['l1_id']}, **dict(zip(hh['l2_id'], hh['l1_id'])), **dict(zip(hh['l3_id'], hh['l2_id'])), **dict(zip(hh['l4_id'], hh['l3_id']))}
    acorn = {**dict(zip(hh['l2_id'], hh['acorn_grp'])), **dict(zip(hh['l3_id'], hh['acorn_grp'])), **dict(zip(hh['l4_id'], hh['acorn_grp']))}
    tariff = {**dict(zip(hh['l1_id'], hh['tariff'])), **dict(zip(hh['l2_id'], hh['tariff'])), **dict(zip(hh['l3_id'], hh['tariff'])), **dict(zip(hh['l4_id'], hh['tariff']))}
    dims = []
    for (uid, lvl), g in s.groupby(['unique_id', 'level']):
        g = g.sort_values('ds').set_index('ds')
        sc = g.loc[(g.index > pd.Timestamp('2013-12-28')) & (g.index <= pd.Timestamp('2014-01-28')), 'y']
        d48 = (sc - sc.shift(48)).abs()
        dims.append({'unique_id': uid, 'level': lvl, 'parent_id': parent.get(uid), 'n_households': int(g['n_expected'].max()),
                     's48_mae': float(d48.mean()), 's48_mse': float((d48 ** 2).mean()), 'mean_load_scale': float(sc.mean()),
                     'energy_28d': float(sc.tail(28 * 48).sum()), 'tariff': tariff.get(uid), 'acorn_grp': acorn.get(uid)})
    dims = pd.DataFrame(dims).sort_values(['level', 'unique_id']).reset_index(drop=True)
    dims['mase_eligible'] = dims['s48_mae'] > 0
    dims.to_parquet(data / 'dim_series.parquet', index=False)
    hh.to_parquet(data / 'dim_household.parquet', index=False)
    dman = write_manifest(data, 'DATA_MANIFEST.json', 'data_files_manifest_sha256',
                          {'run_id': 'V2_18_FIXTURE', 'fixture': True, 'history': history, 'rows': int(len(s)), 'n_series': int(len(dims)),
                           'households': int(len(hh))})
    dhash = dman['data_files_manifest_sha256']

    # boosters
    series = spark.read.parquet(str(data / 'series_all_levels'))
    static = J6_NS['series_static'](dims)
    feat = J6_NS['dayahead_features'](spark, series, static, '2014-01-01 00:00', '2014-02-28 00:00', CONFIG['input_min_present_share'])
    feat.write.mode('overwrite').parquet(str(root / 'feat'))
    feat = spark.read.parquet(str(root / 'feat'))
    GF = J6_NS['GBM_FEATURES']
    tr = feat.filter((F.col('ds') <= J6_NS['ntz']('2014-01-30')) & F.col('label').isNotNull()).toPandas()
    specs = {'GBM_L4': ('reg:absoluteerror', tr['level'] == 4, 'weight'), 'GBM_agg': ('reg:absoluteerror', tr['level'] < 4, 'weight'),
             'GBM_L4_kwh': ('reg:squarederror', tr['level'] == 4, 'weight_kwh')}
    boosters = {}
    runs = {k: inp / f'V2_{k}_FIXTURE' for k in ('19', '21_GBM', '21B_GBMID', '23_SELREC')}
    for name, (obj, m, wcol) in specs.items():
        d = tr[m]
        b = xgb.train({'objective': obj, 'max_depth': 4, 'eta': 0.2, 'seed': 1, 'nthread': 2},
                      xgb.DMatrix(d[GF].astype('float32').to_numpy(), label=d['label'].to_numpy(), weight=d[wcol].to_numpy(), missing=np.nan), 20)
        mdir = (runs['21B_GBMID'] if name == 'GBM_L4_kwh' else runs['21_GBM']) / 'models' / f'{name}_eval'
        mdir.mkdir(parents=True)
        b.save_model(str(mdir / 'booster.ubj'))
        boosters[name] = b

    # stores 19 / 21 / 21b: origins D-28 .. D
    D = pd.Timestamp(CONFIG['origin'])
    lo = D - pd.Timedelta(days=CONFIG['resid_origins'])
    rows = feat.filter((F.col('ds') > J6_NS['ntz'](lo)) & (F.col('ds') <= J6_NS['ntz'](D + pd.Timedelta(days=1))))
    LM = J6_NS['LocalXGBModel']
    gf = lambda name, cond: J6_NS['gbm_forecasts'](LM(boosters[name], GF), rows.filter(cond), 'FIXTURE', name)
    st = {k: v / 'STORE' for k, v in runs.items()}
    wf = J6_NS['write_forecasts']
    wf(gf('GBM_L4', F.col('level') == 4).unionByName(gf('GBM_agg', F.col('level') < 4)), st['21_GBM'] / 'forecasts', 2)
    kwh = gf('GBM_L4_kwh', F.col('level') == 4)
    bu = J6_NS['bottom_up'](spark, kwh, hh, 'GBM_L4_kwh_BU').select(*J6_NS['FORECAST_COLUMNS'])
    wf(kwh.unionByName(bu), st['21B_GBMID'] / 'forecasts', 2)
    cal1 = pd.DataFrame({'origin': [D], 'window': ['EVAL']})
    cal1['origin_month'] = cal1['origin'].dt.strftime('%Y-%m')
    wf(J6_NS['dayahead_baselines'](series, cal1, J6_NS['calendar_sdf'](spark, cal1), 'FIXTURE', CONFIG['input_min_present_share']),
       st['19'] / 'forecasts', 2)
    st['23_SELREC'].mkdir(parents=True)
    sel = dims[['unique_id', 'level']].assign(horizon_type='dayahead', chosen_model=np.where(dims['level'] < 4, 'GBM_agg', 'GBM_L4'))
    sel.to_parquet(st['23_SELREC'] / 'selection.parquet', index=False)
    # store 23 = one j6_full run (RB_SEL/base = the assembled final system, RB_GBM/MinT-shrink = S5)
    sel[sel['horizon_type'] == 'dayahead'][['unique_id', 'level', 'chosen_model']].to_parquet(root / 'selection_da.parquet', index=False)
    Jf = {'run_id': 'FIXTURE', 'origin': CONFIG['origin'], 'series_path': str(data / 'series_all_levels'), 'dims_path': str(data / 'dim_series.parquet'),
          'hh_path': str(data / 'dim_household.parquet'), 'selection_path': str(root / 'selection_da.parquet'),
          'store21_forecasts': str(st['21_GBM'] / 'forecasts'), 'store21b_forecasts': str(st['21B_GBMID'] / 'forecasts'),
          'input_min_present_share': CONFIG['input_min_present_share'], 'resid_origins': CONFIG['resid_origins'],
          'resid_min_origins': CONFIG['resid_min_origins']}
    J6_NS['j6_full'](spark, Jf, boosters, str(root / 'j6_ref'))
    fin = pd.read_parquet(root / 'j6_ref' / 'final').assign(model='RB_SEL', reconciler='base')
    mint = pd.read_parquet(root / 'j6_ref' / 'mint.parquet').assign(model='RB_GBM', reconciler='MinT-shrink')
    s23 = pd.concat([fin[['model', 'reconciler', 'unique_id', 'level', 'h', 'yhat']], mint[['model', 'reconciler', 'unique_id', 'level', 'h', 'yhat']]])
    s23 = s23[s23['level'] < 4]                         # NB23 stores RB_SEL / RB_GBM for the aggregates only
    s23 = s23.assign(origin=D.strftime('%Y-%m-%d %H:%M:%S'), horizon_type='dayahead', origin_month=D.strftime('%Y-%m'))
    (spark.createDataFrame(s23).withColumn('origin', F.col('origin').cast('timestamp_ntz')).withColumn('h', F.col('h').cast('smallint'))
     .write.mode('overwrite').partitionBy('horizon_type', 'model', 'origin_month').parquet(str(st['23_SELREC'] / 'forecasts')))
    for k, v in st.items():
        write_manifest(v, 'STORE_MANIFEST.json', 'store_files_manifest_sha256', {'run_id': f'V2_{k}_FIXTURE', 'input_data_manifest_sha256': dhash, 'fixture': True})
    import zlib
    crc = 0
    with open(csv_path, 'rb') as fh:
        for block in iter(lambda: fh.read(8 << 20), b''):
            crc = zlib.crc32(block, crc)
    for p in ('etl_work', 'feat', 'j6_ref', 'selection_da.parquet'):
        shutil.rmtree(root / p, ignore_errors=True) if (root / p).is_dir() else (root / p).unlink(missing_ok=True)
    return {'expected_csv_bytes': csv_path.stat().st_size, 'expected_csv_crc32': crc & 0xffffffff, 'expected_data_manifest_sha256': dhash,
            'expected_series': int(len(dims)), 'expected_households': int(len(hh)), 'expected_ledger': {k: ledger[k] for k in CONFIG['expected_ledger']},
            'expected_l4_rows': int((s['level'] == 4).sum())}
'''))

CELLS.append(md(r'''
## Khởi tạo: cấu hình, môi trường, tag, job
'''))
CELLS.append(code(r'''
from datetime import datetime, timezone
import shutil, time, zipfile, zlib, csv
from concurrent.futures import ThreadPoolExecutor
from IPython.display import display
from pyspark.sql import SparkSession

NOTEBOOK = '30a_dataproc_stage_inputs_cpu.ipynb'
T0, T0_UTC = time.perf_counter(), utc_now()
run_id = 'V2_30_STAGE_' + datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%SZ')
SPARK_UTC = {'spark.sql.session.timeZone': 'UTC', 'spark.sql.ansi.enabled': 'true', 'spark.sql.sources.partitionColumnTypeInference.enabled': 'false'}


def local_spark(master, mem, tmp):
    b = SparkSession.builder.master(master).appName('NB30a_stage').config('spark.driver.memory', mem).config('spark.local.dir', tmp)
    for k, v in SPARK_UTC.items():
        b = b.config(k, v)
    s = b.getOrCreate()
    s.sparkContext.setLogLevel('ERROR')
    return s


if FIXTURE:
    Path(FIXTURE_ROOT).mkdir(parents=True, exist_ok=True)
    spark = local_spark('local[2]', '3g', FIXTURE_ROOT.rstrip('/') + '_spark_tmp')   # outside FIXTURE_ROOT, which the fixture wipes
    fx = make_fixture_30a(FIXTURE_ROOT, spark)
    print('FIXTURE:', fx)
    CONFIG.update(fx)
    CONFIG.update({'input_root': FIXTURE_ROOT + '/input', 'output_root': FIXTURE_ROOT + '/working', 'scratch_root': FIXTURE_ROOT + '/scratch',
                   'mode': 'local', 'local_stage_root': FIXTURE_ROOT + '/bucket', 'silver_files': 4, 'output_files_per_level': 2,
                   'spark_master': 'local[2]', 'driver_memory': '3g', 'upload_threads': 4, 'fixture': True})
out = Path(CONFIG['output_root']) / run_id
for d in [out / 'tables']:
    d.mkdir(parents=True, exist_ok=True)
scratch = Path(CONFIG['scratch_root']) / (run_id + '_scratch')
scratch.mkdir(parents=True, exist_ok=True)
checks, STAGE_LOG = Checks(out), []
ENV = env_info()
print('run_id:', run_id, '| FIXTURE:', FIXTURE)
print('CONFIG =', json.dumps(jsonable({k: v for k, v in CONFIG.items()}), ensure_ascii=False, indent=1))
print('ENV =', json.dumps(ENV, ensure_ascii=False, indent=1))


def stage_done(name, t0, s0):
    STAGE_LOG.append({'job': name, 'start_utc': s0, 'end_utc': utc_now(), 'wall_s': round(time.perf_counter() - t0, 2)})


PROTO = assert_protocol_tag(CONFIG, CONFIG['input_root'])
checks.add('PROTOCOL_TAG', True, PROTO, rule='Tag v2-ext-protocol phải tồn tại (commit nhúng lúc dựng); TAG_TIME.txt đính kèm phải trùng commit')
dev = config_deviations(CONFIG, STAGE_FROZEN)
if FIXTURE:
    checks.add('CONFIG_MATCHES_PROTOCOL', True, {'fixture_overrides': sorted(dev)}, rule='Lượt thật: CONFIG trùng STAGE_FROZEN (P2)', skip=True)
else:
    checks.require('CONFIG_MATCHES_PROTOCOL', not dev, dev or 'trùng mọi khóa', rule='Không đổi tham số đã ghi trong P2')
checks.require('JOBS_EMBEDDED_MATCH', JOB_SHA_NOW == {k: CONFIG['job_sha256'][k] for k in JOB_SHA_NOW}, JOB_SHA_NOW,
               rule='Mã job nhúng trùng sha256 của dataproc/*.py lúc dựng')
if CONFIG['mode'] == 'gcs':
    checks.require('GCS_TARGET_SET', bool(CONFIG['gcp_project']) and bool(CONFIG['bucket']), {'project_set': bool(CONFIG['gcp_project']), 'bucket_set': bool(CONFIG['bucket'])},
                   rule="mode = 'gcs' cần gcp_project và bucket")
    DEST = f"gs://{CONFIG['bucket']}/{CONFIG['gcs_prefix']}"
else:
    DEST = str(Path(CONFIG['local_stage_root']) / CONFIG['gcs_prefix'])
print('Đích:', DEST)
'''))

CELLS.append(md(r'''
## 1. Đầu vào: CSV, DATA NB18, kho NB19/NB21/NB21b/NB23 và mô hình

- CSV được kiểm kích thước và CRC32 như NB25b.
- DATA và các kho được tìm theo manifest. Mỗi kho phải trỏ về cùng DATA (`input_data_manifest_sha256`). Hash từng tệp được kiểm khi `verify_input_hashes = True`.
'''))
CELLS.append(code(r'''
t0, s0 = time.perf_counter(), utc_now()
IR = Path(CONFIG['input_root'])
if CONFIG['csv_path']:
    csv_path = Path(CONFIG['csv_path'])
else:
    hits = sorted(p for p in IR.rglob('*') if p.is_file() and p.name.lower() in ('cc_lcl-fulldata.csv', 'lcl-fulldata.csv'))
    checks.require('INPUT_CSV_FOUND', len(hits) == 1, [str(h) for h in hits])
    csv_path = hits[0]
size = csv_path.stat().st_size
crc = None
if CONFIG['verify_csv_crc']:
    crc = 0
    with open(csv_path, 'rb') as f:
        for block in iter(lambda: f.read(8 << 20), b''):
            crc = zlib.crc32(block, crc)
    crc &= 0xffffffff
checks.require('INPUT_CSV_INTACT', size == CONFIG['expected_csv_bytes'] and (crc is None or crc == CONFIG['expected_csv_crc32']),
               {'bytes': size, 'crc32': crc}, rule='Kích thước và CRC32 của CSV chính thức (NB25b)')
with open(csv_path, encoding='utf-8-sig', newline='') as f:
    header = next(csv.reader(f))

DATA_HASH = CONFIG['expected_data_manifest_sha256']
if CONFIG['data_root']:
    data_root = Path(CONFIG['data_root'])
else:
    hits = find_manifests(IR, 'DATA_MANIFEST.json', lambda v: v.get('data_files_manifest_sha256') == DATA_HASH, 'series_all_levels')
    checks.require('INPUT_DATA_FOUND', len(hits) == 1, [str(h) for h in hits])
    data_root = hits[0]
dman, d_fp = verify_manifest(data_root, 'DATA_MANIFEST.json', 'data_files_manifest_sha256', DATA_HASH, deep=CONFIG['verify_input_hashes'])
checks.require('INPUT_DATA_INTACT', d_fp['hash_ok'] and (d_fp['files_ok'] or not CONFIG['verify_input_hashes']), d_fp)
checks.require('INPUT_FIXTURE_MATCH', bool(dman.get('fixture')) == bool(FIXTURE), {'data_fixture': dman.get('fixture'), 'notebook_fixture': FIXTURE})

same_data = lambda prefix: (lambda v: str(v.get('run_id', '')).startswith(prefix) and v.get('input_data_manifest_sha256') == DATA_HASH)
STORE_SPEC = {'store19': ('V2_19_', 'forecasts', ['SN48', 'SN336', 'SWA7']), 'store21': ('V2_21_GBM_', 'forecasts', ['GBM_L4', 'GBM_agg']),
              'store21b': ('V2_21B_GBMID_', 'forecasts', ['GBM_L4_kwh', 'GBM_L4_kwh_BU']), 'store23': ('V2_23_SELREC_', 'selection.parquet', ['RB_SEL', 'RB_GBM'])}
STORES, STORE_FP = {}, {}
for key, (prefix, must, models) in STORE_SPEC.items():
    if CONFIG[key + '_root']:
        root = Path(CONFIG[key + '_root'])
    else:
        hits = [h for h in find_manifests(IR, 'STORE_MANIFEST.json', same_data(prefix), must)
                if all((h / 'forecasts' / 'horizon_type=dayahead' / f'model={m}').is_dir() for m in models)]
        checks.require(f'INPUT_{key.upper()}_FOUND', len(hits) >= 1, [str(h) for h in hits], rule=f'Kho {prefix}… cùng DATA, có {models}')
        root = hits[-1]
    man, fp = verify_manifest(root, 'STORE_MANIFEST.json', 'store_files_manifest_sha256', deep=CONFIG['verify_input_hashes'])
    checks.require(f'INPUT_{key.upper()}_INTACT', fp['hash_ok'] and (fp['files_ok'] or not CONFIG['verify_input_hashes']), {**fp, 'run_id': man.get('run_id')})
    STORES[key], STORE_FP[key] = root, {'run_id': man.get('run_id'), **fp}
MODELS = {'GBM_L4': STORES['store21'].parent / 'models' / 'GBM_L4_eval', 'GBM_agg': STORES['store21'].parent / 'models' / 'GBM_agg_eval',
          'GBM_L4_kwh': STORES['store21b'].parent / 'models' / 'GBM_L4_kwh_eval'}
checks.require('INPUT_MODELS_FOUND', all(p.is_dir() and any(p.rglob('*')) for p in MODELS.values()), {k: str(p) for k, p in MODELS.items()})
dims = pd.read_parquet(data_root / 'dim_series.parquet')
hh = pd.read_parquet(data_root / 'dim_household.parquet')
checks.require('SERIES_IN_DIMS', len(dims) == CONFIG['expected_series'] and len(hh) == CONFIG['expected_households'], {'series': len(dims), 'households': len(hh)})
sel = pd.read_parquet(STORES['store23'] / 'selection.parquet')
sel = sel[sel['horizon_type'] == 'dayahead'][['unique_id', 'level', 'chosen_model']]
checks.require('SELECTION_COMPLETE', sel['unique_id'].nunique() == len(dims) == len(sel), sel['chosen_model'].value_counts().to_dict())
sel.to_parquet(scratch / 'selection_da.parquet', index=False)
stage_done('inputs', t0, s0)
'''))

CELLS.append(md(r'''
## 2. Giá trị chuẩn: dấu vân tay L4, khe bị che, tập con weak scaling

Dấu vân tay dùng `fingerprint` của job ETL (tức hàm của NB25b), tính trên DATA NB18. Tập con weak gồm các công tơ có `pmod(xxhash64(meter_id, 20131101), 4)` thuộc {0} (25%) hoặc {0, 1} (50%). Hàm băm được tính bằng Spark, đúng như job sẽ tính.
'''))
CELLS.append(code(r'''
t0, s0 = time.perf_counter(), utc_now()
if not FIXTURE:
    spark = local_spark(CONFIG['spark_master'], CONFIG['driver_memory'], str(scratch / 'spark'))
ref_series = spark.read.parquet(str(data_root / 'series_all_levels'))
FP_REF = ETL_NS['fingerprint'](ref_series)
mask_ds = sorted(r['ds'].strftime('%Y-%m-%d %H:%M:%S') for r in ref_series.filter((F.col('level') == 0) & F.col('is_masked')).select('ds').collect())
checks.require('REFERENCE_FINGERPRINT', '4' in FP_REF and sum(v['rows'] for v in FP_REF.values()) == dman['rows']
               and FP_REF['4']['rows'] == CONFIG['expected_l4_rows'], FP_REF, rule='Dấu vân tay NB18 đủ dòng; L4 = số dòng L4 của NB25b')
checks.add('MASK_SLOTS', len(mask_ds) > 0, {'slots': len(mask_ds), 'first': mask_ds[:1]})
hb = spark.createDataFrame(hh[['meter_id', 'l4_id']]).withColumn('bucket', ETL_NS['bucket_of'](F.col('meter_id'))).toPandas()
WEAK_FP, WEAK_N = {}, {}
for name, buckets in CONFIG['weak_buckets'].items():
    ids = hb.loc[hb['bucket'].isin(buckets), 'l4_id']
    keep = F.broadcast(spark.createDataFrame(pd.DataFrame({'unique_id': ids.astype(object)})))
    WEAK_FP[name] = ETL_NS['fingerprint'](ref_series.filter(F.col('level') == 4).join(keep, 'unique_id'))['4']
    WEAK_N[name] = int(len(ids))
share = {k: v / len(hh) for k, v in WEAK_N.items()}
checks.add('WEAK_SUBSET_SIZES', all(abs(share[k] - 0.25 * len(b)) <= 0.05 for k, b in CONFIG['weak_buckets'].items()),
           {'households': WEAK_N, 'share': share}, rule='Tập con xấp xỉ 25% / 50% số hộ (±5 điểm %); chặn ở lượt thật, chỉ thông tin ở FIXTURE',
           blocking=not FIXTURE)
pd.DataFrame([{'level': k, **v} for k, v in sorted(FP_REF.items())] + [{'level': f'4_{k}', **v} for k, v in WEAK_FP.items()]).to_csv(
    out / 'tables' / 'NB30a_reference_fingerprints.csv', index=False)
stage_done('reference_values', t0, s0)
'''))

CELLS.append(md(r'''
## 3. Kế hoạch chép, `etl_base.json`, `j6_base.json`

Kế hoạch chép gồm: CSV; toàn bộ DATA; các phân vùng tháng 01–02/2014 của những mô hình cần trong bốn kho; ba thư mục mô hình; bảng lựa chọn day-ahead.

Hai tệp cấu hình chứa đường dẫn đích (`gs://…`). Job đọc chúng qua tham số `--base`.
'''))
CELLS.append(code(r'''
t0, s0 = time.perf_counter(), utc_now()
PLAN = []                                   # (local file, destination relative path)


def add_tree(src, rel):
    src = Path(src)
    if src.is_file():
        PLAN.append((src, rel))
        return
    for p in sorted(src.rglob('*')):
        if p.is_file() and not p.name.startswith(('.', '_')) and not p.name.endswith('.crc'):
            PLAN.append((p, f'{rel}/{p.relative_to(src).as_posix()}'))


add_tree(csv_path, f'lcl/{csv_path.name}')
for f in ('dim_series.parquet', 'dim_household.parquet', 'DATA_MANIFEST.json'):
    add_tree(data_root / f, f'data/{f}')
add_tree(data_root / 'series_all_levels', 'data/series_all_levels')
missing_parts = []
for key, (_, _, models) in STORE_SPEC.items():
    for m in models:
        for mo in CONFIG['store_months']:
            p = STORES[key] / 'forecasts' / 'horizon_type=dayahead' / f'model={m}' / f'origin_month={mo}'
            if p.is_dir():
                add_tree(p, f'{key}/forecasts/horizon_type=dayahead/model={m}/origin_month={mo}')
            elif mo == pd.Timestamp(CONFIG['origin']).strftime('%Y-%m'):
                missing_parts.append(str(p))
checks.require('STORE_PARTITIONS_PRESENT', not missing_parts, missing_parts, rule='Mọi mô hình cần so có phân vùng tháng của origin')
for m, p in MODELS.items():
    add_tree(p, f'models/{p.name}')
add_tree(scratch / 'selection_da.parquet', 'store23/selection_da.parquet')
U = lambda rel: f'{DEST}/{rel}'
SPARK_CONF = {'spark.sql.session.timeZone': 'UTC', 'spark.sql.ansi.enabled': 'true', 'spark.sql.adaptive.enabled': 'true',
              'spark.sql.parquet.compression.codec': 'snappy', 'spark.sql.sources.partitionOverwriteMode': 'static'}
etl_base = {'csv': U(f'lcl/{csv_path.name}'), 'csv_header': header, 'households': hh[['meter_id', 'l4_id', 'tariff', 'acorn_grp', 'feeder_id']].astype(object).to_dict('list'),
            'history': dman['history'], 'mask_ds': mask_ds, 'max_fill_gap': CONFIG['max_fill_gap'], 'e1_shuffle_partitions': None,
            'silver_files': CONFIG['silver_files'], 'e23_shuffle_partitions': None, 'output_files_per_level': CONFIG['output_files_per_level'],
            'expected_ledger': CONFIG['expected_ledger'], 'expected_fp_l4': FP_REF['4'], 'weak_expected_fp_l4': WEAK_FP, 'weak_households': WEAK_N,
            'reference_series': U('data/series_all_levels'), 'agg_tol': CONFIG['agg_tol'], 'spark_conf': SPARK_CONF, 'stage_run_id': run_id}
j6_base = {'run_id': 'V2_30_DATAPROC', 'origin': CONFIG['origin'], 'series_path': U('data/series_all_levels'), 'dims_path': U('data/dim_series.parquet'),
           'hh_path': U('data/dim_household.parquet'), 'selection_path': U('store23/selection_da.parquet'),
           'store21_forecasts': U('store21/forecasts'), 'store21b_forecasts': U('store21b/forecasts'),
           'models': {m: U(f'models/{p.name}') for m, p in MODELS.items()}, 'input_min_present_share': CONFIG['input_min_present_share'],
           'resid_origins': CONFIG['resid_origins'], 'resid_min_origins': CONFIG['resid_min_origins'], 'local_models': CONFIG['local_models'],
           'local_history_days': CONFIG['local_history_days'], 'driver_memory': '10g', 'match_tol': CONFIG['match_tol'],
           'ref_stores': {k: U(f'{k}/forecasts') for k in STORE_SPEC}, 'stage_run_id': run_id}
for name, obj in (('etl_base.json', etl_base), ('j6_base.json', j6_base)):
    (scratch / name).write_text(json.dumps(jsonable(obj), ensure_ascii=False, indent=1), encoding='utf-8')
    shutil.copy2(scratch / name, out / name)
    PLAN.append((scratch / name, name))
for n, text in JOB_TEXT.items():
    (scratch / n).write_text(text, encoding='utf-8', newline='\n')
    PLAN.append((scratch / n, f'jobs/{n}'))
print(len(PLAN), 'tệp,', round(sum(p.stat().st_size for p, _ in PLAN) / 1e9, 2), 'GB')
t1 = time.perf_counter()
with ThreadPoolExecutor(CONFIG['upload_threads']) as ex:
    shas = list(ex.map(lambda pr: sha256_file(pr[0]), PLAN))
MANIFEST_FILES = [{'path': rel, 'bytes': p.stat().st_size, 'sha256': h} for (p, rel), h in zip(PLAN, shas)]
print('sha256:', round(time.perf_counter() - t1, 1), 's')
stage_done('plan', t0, s0)
'''))

CELLS.append(md(r'''
## 4. Chép và kiểm

- Mỗi tệp được chép kèm metadata `sha256`. Tệp đã có ở đích với cùng kích thước và sha256 thì được bỏ qua, nên có thể chạy lại 30a sau khi bị ngắt.
- `inputs_manifest.json` được chép **sau cùng**; `nb30_run_all.sh` chỉ chạy khi thấy tệp này.
- Sau khi chép, notebook liệt kê lại đích và đối chiếu kích thước cùng sha256 của từng tệp.
'''))
CELLS.append(code(r'''
t0, s0 = time.perf_counter(), utc_now()
if CONFIG['mode'] == 'gcs':
    try:
        from kaggle_secrets import UserSecretsClient
        UserSecretsClient().set_gcloud_credentials(project=CONFIG['gcp_project'])
    except Exception as error:
        print('Không đặt được credential Kaggle (dùng ADC sẵn có):', type(error).__name__)
    from google.cloud import storage
    client = storage.Client(project=CONFIG['gcp_project'])
    bucket = client.bucket(CONFIG['bucket'])
    prefix = CONFIG['gcs_prefix'].rstrip('/') + '/'

    def put(item):
        (p, rel), h = item
        blob = bucket.blob(prefix + rel)
        if blob.exists():
            blob.reload()
            if blob.size == p.stat().st_size and (blob.metadata or {}).get('sha256') == h:
                return 'skip'
        blob.metadata = {'sha256': h}
        blob.chunk_size = 64 * 1024 * 1024
        blob.upload_from_filename(str(p), timeout=3600)
        return 'put'

    def listing():
        return {b.name[len(prefix):]: (b.size, (b.metadata or {}).get('sha256')) for b in client.list_blobs(bucket, prefix=prefix)}
else:
    base = Path(DEST)

    def put(item):
        (p, rel), h = item
        d = base / rel
        if d.is_file() and d.stat().st_size == p.stat().st_size and sha256_file(d) == h:
            return 'skip'
        d.parent.mkdir(parents=True, exist_ok=True)
        shutil.copy2(p, d)
        return 'put'

    def listing():
        return {f.relative_to(base).as_posix(): (f.stat().st_size, sha256_file(f)) for f in base.rglob('*') if f.is_file()}

big = [x for x in zip(PLAN, shas) if x[0][0].stat().st_size > 512 * 1024 * 1024]
small = [x for x in zip(PLAN, shas) if x[0][0].stat().st_size <= 512 * 1024 * 1024]
res = [put(x) for x in big]
with ThreadPoolExecutor(CONFIG['upload_threads']) as ex:
    res += list(ex.map(put, small))
manifest = {'stage_run_id': run_id, 'notebook': NOTEBOOK, 'fixture': FIXTURE, 'dest': DEST, 'protocol_tag': CONFIG['protocol_tag'],
            'protocol_commit': CONFIG['protocol_commit'], 'build_commit': CONFIG['build_commit'], 'job_sha256': JOB_SHA_NOW,
            'input_data_manifest_sha256': DATA_HASH, 'stores': STORE_FP, 'csv': {'bytes': size, 'crc32': crc}, 'files': MANIFEST_FILES}
manifest['inputs_manifest_sha256'] = hashlib.sha256(json.dumps(MANIFEST_FILES, sort_keys=True).encode()).hexdigest()
(out / 'inputs_manifest.json').write_text(json.dumps(jsonable(manifest), ensure_ascii=False, indent=1), encoding='utf-8')
mh = sha256_file(out / 'inputs_manifest.json')
put(((out / 'inputs_manifest.json', 'inputs_manifest.json'), mh))
seen = listing()
bad = [f['path'] for f in MANIFEST_FILES if seen.get(f['path']) != (f['bytes'], f['sha256'])]
checks.require('UPLOAD_VERIFIED', not bad and 'inputs_manifest.json' in seen, {'files': len(MANIFEST_FILES), 'put': res.count('put'),
               'skipped_same': res.count('skip'), 'bad': bad[:10], 'dest': DEST}, rule='Mọi tệp ở đích có đúng kích thước và sha256')
stage_done('upload', t0, s0)
'''))

CELLS.append(md(r'''
## 5. `runs.parquet`, `summary.json`, README, bảng check
'''))
CELLS.append(code(r'''
END_UTC, WALL = utc_now(), time.perf_counter() - T0
runs = pd.DataFrame([run_row(run_id, NOTEBOOK, s['job'], CONFIG, ENV, s['start_utc'], s['end_utc'], s['wall_s']) for s in STAGE_LOG]
                    + [run_row(run_id, NOTEBOOK, 'total', CONFIG, ENV, T0_UTC, END_UTC, WALL)])
runs.to_parquet(out / 'runs.parquet', index=False)
ct = checks.table()
counts = ct['status'].value_counts().to_dict()
summary = {'run_id': run_id, 'notebook': NOTEBOOK, 'fixture': FIXTURE, 'protocol_tag': CONFIG['protocol_tag'], 'protocol_commit': CONFIG['protocol_commit'],
           'build_commit': CONFIG['build_commit'], 'dest': DEST, 'files': len(MANIFEST_FILES), 'bytes': sum(f['bytes'] for f in MANIFEST_FILES),
           'inputs_manifest_sha256': manifest['inputs_manifest_sha256'], 'reference_fp_l4': FP_REF['4'], 'weak_fp_l4': WEAK_FP, 'weak_households': WEAK_N,
           'stores': STORE_FP, 'job_sha256': JOB_SHA_NOW, 'checks': counts, 'blocking_failures': checks.blocking_failures(), 'wall_s': round(WALL, 1),
           'start_utc': T0_UTC, 'end_utc': END_UTC}
(out / 'summary.json').write_text(json.dumps(jsonable(summary), ensure_ascii=False, indent=2), encoding='utf-8')
(out / 'README.md').write_text(f"""# {run_id} — NB30a, đầu vào NB30 trên Dataproc{' — FIXTURE (dữ liệu giả)' if FIXTURE else ''}

Đã chép {len(MANIFEST_FILES)} tệp ({summary['bytes'] / 1e9:.2f} GB) tới `{DEST}`. `inputs_manifest.json` có sha256 `{manifest['inputs_manifest_sha256'][:16]}…`. Dấu vân tay L4 chuẩn có {FP_REF['4']['rows']:,} dòng; tập con weak gồm {WEAK_N} hộ. Check: {counts}. Bước tiếp theo: `dataproc/nb30_run_all.sh`.
""", encoding='utf-8')
spark.stop()
shutil.rmtree(scratch, ignore_errors=True)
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
    cell['id'] = f'nb30a-{i:02d}'
TARGET_30A.write_text(json.dumps(notebook, ensure_ascii=False, indent=1) + '\n', encoding='utf-8')
print('Wrote', TARGET_30A, '| protocol', PROTOCOL_COMMIT, '| build', BUILD_COMMIT)
