"""NB30 J1-ETL job (protocol P2, D21). Part 1 is the NB25b job file of V2_25B_ETL_20261112T082157Z verbatim (sha256 99aaa08e72ecfd43b1f64c1d92dae6e0910794b9cd04142afce30acafe088f12, its __main__ block removed); part 2 is the NB30 wrapper.

Usage (Dataproc): gcloud dataproc jobs submit pyspark nb30_etl_job.py ... -- --base gs://.../etl_base.json --out gs://.../nb30/<run_id> --name ETL_w2_full_r1 --workers 2 --rep 1 --subset full
"""
# =============================================================================== NB25b ETL job (verbatim)

"""NB25b ETL job: E1 CSV -> Silver (NB01 logic), E2 Silver -> L4 grid (NB18 J1a), E3 L4 -> L0-L4 series (NB18 J1c).

Self-contained: only pyspark and pandas. Data paths go to Spark only, so they may be local or gs:// / hdfs:// paths.
Usage: python nb25b_etl_job.py config.json   (or spark-submit nb25b_etl_job.py config.json on a cluster)
"""
import json, os, sys, time, traceback
from pathlib import Path
import pandas as pd
from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql import types as T


def ntz(value):
    return F.expr(f"TIMESTAMP_NTZ'{pd.Timestamp(value).strftime('%Y-%m-%d %H:%M:%S')}'")


def stage(times, name, action):
    t0 = time.perf_counter()
    action()
    times[name] = time.perf_counter() - t0
    print(f'[{name}] {times[name]:.1f} s', flush=True)


# ---- E1: the NB01 source_frame / canonical_keys logic, unchanged
def source_frame(spark, path, header):
    def one(test):
        found = [h for h in header if test(h.strip().lower())]
        if len(found) != 1:
            raise ValueError('Missing/ambiguous source column: ' + str(header))
        return F.col('`' + found[0].replace('`', '``') + '`')
    schema = T.StructType([T.StructField(h, T.StringType(), True) for h in header])
    df = (spark.read.option('header', True).option('mode', 'FAILFAST').option('nullValue', '__NO_AUTOMATIC_NULL_TOKEN__')
          .schema(schema).csv(path))
    raw = df.select(F.trim(one(lambda s: s == 'lclid')).alias('meter_id'),
                    F.trim(one(lambda s: s in ['datetime', 'tstp'])).alias('timestamp_text'),
                    F.trim(one(lambda s: 'kwh' in s)).alias('energy_text'),
                    F.trim(one(lambda s: s == 'stdortou')).alias('tariff'))
    parsed = (raw.withColumn('source_timestamp', F.expr('try_cast(timestamp_text AS TIMESTAMP_NTZ)'))
              .withColumn('energy_kwh', F.expr('try_cast(energy_text AS DOUBLE)')))
    invalid_energy = F.col('energy_kwh').isNull() | F.isnan('energy_kwh') | (F.abs(F.col('energy_kwh')) == float('inf'))
    fractional = F.regexp_extract('timestamp_text', r'\.(\d+)', 1).rlike('[1-9]')
    off_grid = (~F.minute('source_timestamp').isin([0, 30])) | (F.second('source_timestamp') != 0) | fractional
    offset = F.col('timestamp_text').rlike(r'(Z|[+-]\d\d:?\d\d)$')
    reason = (F.when(F.col('meter_id').isNull() | (F.col('meter_id') == ''), 'missing_meter')
              .when(offset, 'explicit_offset_requires_review')
              .when(F.col('source_timestamp').isNull(), 'invalid_timestamp')
              .when(invalid_energy, 'invalid_energy')
              .when(F.col('energy_kwh') < 0, 'negative_energy')
              .when(off_grid, 'off_half_hour_grid').otherwise('candidate'))
    return parsed.withColumn('row_reason', reason)


def canonical_keys(classified):
    keys = classified.filter(F.col('row_reason') == 'candidate').groupBy('meter_id', 'source_timestamp').agg(
        F.count('*').alias('raw_multiplicity'), F.min('energy_kwh').alias('min_energy'),
        F.max('energy_kwh').alias('max_energy'),
        F.countDistinct(F.coalesce('tariff', F.lit('__MISSING__'))).alias('tariff_variants'),
        F.min('tariff').alias('tariff'))
    return keys.withColumn('key_status', F.when((F.col('min_energy') != F.col('max_energy')) | (F.col('tariff_variants') != 1),
                                                'conflict_quarantined').otherwise('accepted'))


def e1(spark, J, w, t):
    spark.conf.set('spark.sql.shuffle.partitions', str(J['e1_shuffle_partitions']))
    cl = source_frame(spark, J['csv'], J['csv_header'])
    stage(t, 'E1a_csv_to_keys', lambda: canonical_keys(cl).write.mode('overwrite').parquet(w + '/keys'))
    keys = spark.read.parquet(w + '/keys')
    clean = (keys.filter(F.col('key_status') == 'accepted')
             .select('meter_id', 'source_timestamp', F.col('min_energy').alias('energy_kwh'), 'tariff', 'raw_multiplicity')
             .withColumn('year_month', F.date_format('source_timestamp', 'yyyy-MM'))
             .withColumn('meter_bucket', F.pmod(F.xxhash64('meter_id'), F.lit(16))))
    stage(t, 'E1b_keys_to_silver', lambda: clean.repartition(J['silver_files'], 'year_month', 'meter_bucket').write.mode('overwrite')
          .partitionBy('year_month', 'meter_bucket').parquet(w + '/silver'))

    def quarantine():
        cl.filter(F.col('row_reason') != 'candidate').write.mode('overwrite').parquet(w + '/quarantine_rows')
        keys.filter(F.col('key_status') == 'conflict_quarantined').write.mode('overwrite').parquet(w + '/quarantine_keys')
    stage(t, 'E1c_quarantine', quarantine)


# ---- E2: NB18 J1a, unchanged
def e2(spark, J, w, t):
    spark.conf.set('spark.sql.shuffle.partitions', str(J['e23_shuffle_partitions']))
    hh = pd.DataFrame(J['households'])
    h0, h1 = pd.Timestamp(J['history'][0]), pd.Timestamp(J['history'][1])
    n_slots = int((h1 - h0) / pd.Timedelta(minutes=30)) + 1
    slots = spark.range(n_slots).select((F.lit(int(h0.timestamp())) + F.col('id') * 1800).cast('timestamp').cast('timestamp_ntz').alias('ds'))
    grid = slots.crossJoin(F.broadcast(spark.createDataFrame(hh[['meter_id', 'l4_id']])))
    silver = (spark.read.parquet(w + '/silver')
              .select('meter_id', F.col('source_timestamp').alias('ds'), F.col('energy_kwh').alias('y_raw'))
              .filter((F.col('ds') >= ntz(h0)) & (F.col('ds') <= ntz(h1)))
              .join(F.broadcast(spark.createDataFrame(hh[['meter_id']])), 'meter_id'))
    mask_df = F.broadcast(spark.createDataFrame(pd.DataFrame({'ds': J['mask_ds'], 'is_masked': True}))
                          .withColumn('ds', F.col('ds').cast('timestamp_ntz')))
    fill = Window.partitionBy('meter_id').orderBy('ds').rowsBetween(-J['max_fill_gap'], 0)
    l4 = (grid.join(silver, ['meter_id', 'ds'], 'left')
          .join(mask_df, 'ds', 'left').withColumn('is_masked', F.coalesce('is_masked', F.lit(False)))
          .withColumn('y_obs', F.when(~F.col('is_masked'), F.col('y_raw')))
          .withColumn('y', F.last('y_obs', ignorenulls=True).over(fill))
          .withColumn('y', F.when(F.col('is_masked'), F.lit(None)).otherwise(F.col('y')).cast('double'))
          .withColumn('filled', (F.col('y_obs').isNull() & F.col('y').isNotNull()).cast('int')))
    stage(t, 'E2_l4_grid_fill', lambda: l4.select('meter_id', 'l4_id', 'ds', 'y', 'is_masked', 'filled').write.mode('overwrite')
          .parquet(w + '/l4'))
    return n_slots


# ---- E3: NB18 J1c, unchanged
def e3(spark, J, w, t):
    hh = pd.DataFrame(J['households'])
    l4 = spark.read.parquet(w + '/l4')
    attrs = F.broadcast(spark.createDataFrame(hh[['meter_id', 'tariff', 'acorn_grp', 'feeder_id']]))
    l4.join(attrs, 'meter_id').createOrReplaceTempView('l4_attr')
    agg = spark.sql(
        'SELECT ds, tariff, acorn_grp, feeder_id, GROUPING_ID() AS gid, '
        'SUM(y) AS y, COUNT(y) AS n_meters, COUNT(*) AS n_expected, MAX(CAST(is_masked AS INT)) AS masked '
        'FROM l4_attr GROUP BY ds, ROLLUP(tariff, acorn_grp, feeder_id)')
    level_of_gid = F.when(F.col('gid') == 0, 3).when(F.col('gid') == 1, 2).when(F.col('gid') == 3, 1).when(F.col('gid') == 7, 0)
    agg = (agg.withColumn('level', level_of_gid.cast('tinyint'))
           .withColumn('unique_id', F.when(F.col('level') == 0, F.lit('Total'))
                       .when(F.col('level') == 1, F.concat_ws('/', F.lit('Total'), 'tariff'))
                       .when(F.col('level') == 2, F.concat_ws('/', F.lit('Total'), 'tariff', 'acorn_grp'))
                       .otherwise(F.concat_ws('/', F.lit('Total'), 'feeder_id')))
           .select('unique_id', 'level', 'ds', F.col('y').cast('double').alias('y'), F.col('n_meters').cast('int'),
                   F.col('n_expected').cast('int'), (F.col('masked') == 1).alias('is_masked')))
    bottom = l4.select(F.col('l4_id').alias('unique_id'), F.lit(4).cast('tinyint').alias('level'), 'ds', 'y',
                       F.col('y').isNotNull().cast('int').alias('n_meters'), F.lit(1).alias('n_expected'), 'is_masked')
    series = (agg.unionByName(bottom)
              .withColumn('is_complete', (F.col('n_meters') == F.col('n_expected')) & ~F.col('is_masked'))
              .withColumn('y', F.when(F.col('is_masked'), F.lit(None)).otherwise(F.col('y'))))
    stage(t, 'E3_rollup_write', lambda: series.repartition(J['output_files_per_level'], 'level', 'unique_id')
          .sortWithinPartitions('unique_id', 'ds').write.mode('overwrite').partitionBy('level').option('compression', 'zstd')
          .parquet(w + '/series_all_levels'))


# ---- parity (outside the timed stages)
def fingerprint(df):
    h = F.xxhash64('unique_id', 'ds', 'y', 'n_meters', 'is_masked', 'is_complete').cast('decimal(38,0)')
    rows = df.groupBy('level').agg(F.count('*').alias('rows'), F.sum(h).alias('h'), F.count('y').alias('n_y')).collect()
    return {str(int(r['level'])): {'rows': int(r['rows']), 'hash': str(r['h']), 'n_y': int(r['n_y'])} for r in rows}


def ledger(spark, w):
    s = spark.read.parquet(w + '/silver').agg(F.count('*').alias('n'), F.sum('raw_multiplicity').alias('m')).first()
    qr = spark.read.parquet(w + '/quarantine_rows').groupBy('row_reason').count().collect()
    qk = spark.read.parquet(w + '/quarantine_keys').agg(F.count('*').alias('n'), F.sum('raw_multiplicity').alias('m')).first()
    rejected = sum(int(r['count']) for r in qr)
    conflict_rows = int(qk['m'] or 0)
    return {'raw_rows': rejected + conflict_rows + int(s['m']), 'rejected_rows': rejected, 'conflict_rows': conflict_rows,
            'collapsed_duplicate_rows': int(s['m']) - int(s['n']), 'silver_rows': int(s['n']),
            'rejected_by_reason': {r['row_reason']: int(r['count']) for r in qr}}


def verify(spark, J, w):
    led = ledger(spark, w)
    ok_ledger = all(led[k] == v for k, v in J['expected_ledger'].items())
    ours = spark.read.parquet(w + '/series_all_levels')
    fp = fingerprint(ours.filter(F.col('level') == 4))
    ok_l4 = fp.get('4') == J['expected_fp_l4']
    ref = spark.read.parquet(J['reference_series']).filter(F.col('level') <= 3)
    a = ours.filter(F.col('level') <= 3).select('unique_id', 'ds', *[F.col(c).alias(c + '_a') for c in ('y', 'n_meters', 'n_expected', 'is_masked', 'is_complete')])
    b = ref.select('unique_id', 'ds', *[F.col(c).alias(c + '_b') for c in ('y', 'n_meters', 'n_expected', 'is_masked', 'is_complete')])
    j = a.join(b, ['unique_id', 'ds'], 'full_outer')
    agg = j.agg(F.count('*').alias('rows'),
                F.sum((F.col('y_a').isNull() & F.col('n_meters_a').isNull()).cast('long')).alias('only_ref'),
                F.sum((F.col('y_b').isNull() & F.col('n_meters_b').isNull()).cast('long')).alias('only_ours'),
                F.max(F.abs(F.col('y_a') - F.col('y_b'))).alias('max_abs_dy'),
                F.sum((F.col('y_a').isNull() != F.col('y_b').isNull()).cast('long')).alias('null_mismatch'),
                F.sum(((F.col('n_meters_a') != F.col('n_meters_b')) | (F.col('n_expected_a') != F.col('n_expected_b'))
                       | (F.col('is_masked_a') != F.col('is_masked_b')) | (F.col('is_complete_a') != F.col('is_complete_b'))).cast('long')).alias('int_mismatch')
                ).first().asDict()
    ok_agg = (agg['only_ref'] == 0 and agg['only_ours'] == 0 and agg['null_mismatch'] == 0 and agg['int_mismatch'] == 0
              and (agg['max_abs_dy'] or 0.0) <= J['agg_tol'])
    rows_out = ours.groupBy('level').count().collect()
    return {'ledger': led, 'ledger_ok': ok_ledger, 'fp_l4': fp.get('4'), 'l4_ok': ok_l4, 'agg_compare': agg, 'agg_ok': ok_agg,
            'rows_by_level': {str(int(r['level'])): int(r['count']) for r in rows_out}, 'ok': ok_ledger and ok_l4 and ok_agg}


def dir_bytes(p):
    if '://' in p or not os.path.isdir(p):
        return None
    return sum(os.path.getsize(os.path.join(r, f)) for r, _, fs in os.walk(p) for f in fs)


def run(J):
    C = J['run']
    t, res = {}, {'config': C, 'stages': {}, 'error': None}
    t_start = time.perf_counter()
    b = SparkSession.builder.appName(C['name'])
    if C.get('master'):
        b = b.master(C['master'])
    for k, v in {**J['spark_conf'], **C.get('spark_conf', {})}.items():
        b = b.config(k, v)
    spark = b.getOrCreate()
    spark.sparkContext.setLogLevel('ERROR')
    res['boot_s'] = time.perf_counter() - t_start
    res['default_parallelism'] = spark.sparkContext.defaultParallelism
    try:
        w = C['work']
        e1(spark, J, w, t)
        res['n_slots'] = e2(spark, J, w, t)
        e3(spark, J, w, t)
        res['etl_s'] = sum(t.values())
        tv = time.perf_counter()
        res['verify'] = verify(spark, J, w)
        res['verify_s'] = time.perf_counter() - tv
        res['bytes'] = {d: dir_bytes(w + '/' + d) for d in ('keys', 'silver', 'l4', 'series_all_levels')}
    except Exception:
        res['error'] = traceback.format_exc()[-4000:]
    finally:
        res['stages'] = t
        spark.stop()
    res['total_s'] = time.perf_counter() - t_start
    return res


# =============================================================================== NB30 wrapper (protocol P2, D21)
import argparse, hashlib, platform, shutil, subprocess, tempfile

NB30_META = {'build_commit': 'b59bfee796159fc524b3c555e64e0f3d8b2870ac',
 'nb25_job_sha256': '0508cee72f10be3ab6815fd66bcf1647f0666c9a4c42b5466ce9c63454a08ee6',
 'nb25b_job_sha256': '99aaa08e72ecfd43b1f64c1d92dae6e0910794b9cd04142afce30acafe088f12',
 'nb25b_run': 'V2_25B_ETL_20261112T082157Z',
 'protocol_commit': 'f99663de2b2ca5f741e160486f7bfd7084e35ed4',
 'protocol_tag': 'v2-ext-protocol',
 'protocol_tag_time': '2026-11-13T18:03:06Z'}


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
