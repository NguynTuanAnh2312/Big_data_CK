"""Build 25b_etl_throughput_cpu.ipynb (V2: end-to-end ETL throughput CSV -> Silver -> L4 grid -> hierarchy, deviation D19)."""

import hashlib
import json
import subprocess
from pathlib import Path

HERE = Path(__file__).resolve().parent
TARGET = HERE / '25b_etl_throughput_cpu.ipynb'
PROTOCOL_PATH = HERE / 'protocol_v2.json'
PROTOCOL = json.loads(PROTOCOL_PATH.read_text(encoding='utf-8'))
try:
    PROTOCOL_COMMIT = subprocess.run(['git', 'rev-list', '-n', '1', 'v2-protocol'], cwd=HERE, capture_output=True,
                                     text=True, check=True).stdout.strip()
    BUILD_COMMIT = subprocess.run(['git', 'rev-parse', 'HEAD'], cwd=HERE, capture_output=True, text=True, check=True).stdout.strip()
except (OSError, subprocess.CalledProcessError):
    PROTOCOL_COMMIT = BUILD_COMMIT = 'unknown'
PROTOCOL_SHA256 = hashlib.sha256(PROTOCOL_PATH.read_bytes()).hexdigest()
NB18_DATA_SHA256 = '196a0b014bbbad8b092f115a30100962be8e34028c063bf7d26b3a3d7f958ac5'
MAX_FILL_GAP = int(PROTOCOL['panel']['max_fill_gap_slots'])

# ----------------------------------------------------------------------------- self-contained job (also the cluster job file)
JOB_CODE = r'''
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
'''

RUNNER = r'''

if __name__ == '__main__':
    J = json.loads(Path(sys.argv[1]).read_text(encoding='utf-8'))
    result = run(J)
    text = json.dumps(result, default=str, indent=1)
    if J['run'].get('result'):
        Path(J['run']['result']).write_text(text, encoding='utf-8')
    print('NB25B_RESULT_JSON', text, flush=True)
'''


def md(text):
    return {'cell_type': 'markdown', 'metadata': {}, 'source': text.strip('\n')}


def code(text):
    return {'cell_type': 'code', 'metadata': {}, 'execution_count': None, 'outputs': [], 'source': text.strip('\n')}


CELLS = []
CELLS.append(md(r'''
# NB25b — Thông lượng ETL đầu-cuối: CSV → Silver → lưới L4 → phân cấp (chỉ CPU)

Câu hỏi: **Spark làm gì trong dự án này, và nhanh đến đâu?** Notebook đo đúng phần ETL mà V2 dùng, trên toàn bộ dữ liệu, theo D19 đã đăng ký trước:

| Bước | Việc | Nguồn logic |
|---|---|---|
| E1 | CSV chính thức 8,5 GB, 167,9 triệu dòng → phân loại dòng, gom khóa (hộ, thời điểm), tách trùng/xung đột → Silver Parquet | NB01 |
| E2 | Silver → lưới đầy đủ 4.367 hộ × 29.136 khe, điền tối đa 2 khe, mặt nạ ngày 19/01/2014 | NB18 J1a |
| E3 | L4 → `ROLLUP` lên L0–L3 trong một lần shuffle, ghi 4.467 chuỗi phân vùng theo cấp | NB18 J1c |

Mỗi cấu hình (`local[1]`, `local[2]`, `local[4]`, mỗi cái 2 lần) chạy trong một tiến trình và SparkSession riêng. Sau mỗi lần chạy (ngoài phần đo giờ), kết quả được **đối chiếu**: sổ dòng phải bằng NB01, L4 phải có đúng dấu vân tay của DATA NB18, L0–L3 phải khớp DATA NB18. Nghĩa là mỗi lần đo đều làm lại đúng công việc thật, không phải một phép thử tổng hợp.

Tệp job (`dataproc/nb25b_etl_job.py`) tự chứa, nên có thể chạy nguyên trên một cụm Spark (mục 5).

### Chạy trên Kaggle
Gắn dataset nguồn chính thức (có `CC_LCL-FullData.csv`, 8,5 GB) và `v2-hierarchy-data`. Chỉ cần CPU. Tổng thời gian ước tính 5–7 giờ; notebook tự giới hạn 9 giờ.
'''))

CELLS.append(code(r'''
import importlib.util, subprocess, sys
for package, spec in [('pyspark', 'pyspark==4.0.4'), ('pyarrow', 'pyarrow'), ('pandas', 'pandas'), ('matplotlib', 'matplotlib'),
                      ('IPython', 'IPython')]:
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
    'scratch_root': '/tmp',
    'csv_path': '', 'data_root': '',
    'verify_input_hashes': True,
    'verify_csv_crc': True,
    'expected_csv_bytes': 8542818238,
    'expected_csv_crc32': 2906900970,
    'expected_data_manifest_sha256': %r,
    'expected_ledger': {'raw_rows': 167932474, 'rejected_rows': 5560, 'conflict_rows': 0,
                        'collapsed_duplicate_rows': 115453, 'silver_rows': 167811461},
    'cores': [1, 2, 4],
    'reps': 2,
    'total_budget_h': 9.0,
    'max_fill_gap': %d,
    'e1_shuffle_partitions': 96,
    'silver_files': 96,
    'e23_shuffle_partitions': 64,
    'output_files_per_level': 8,
    'agg_tol': 1e-6,
    'driver_memory': '10g',
    'inherited': [
        {'source': 'NB01 RENEWAL_01_20261104T105259_961086Z', 'what': 'CSV -> Silver incl. SHA256/CRC of 8.5 GB, diagnostics, CSV exports',
         'master': 'local[4]', 'seconds': 2664.33, 'rows': 167932474},
        {'source': 'NB18 V2_18_HIERARCHY_20261109T130633Z', 'what': 'J1a L4 grid + fill (= E2)', 'master': 'local[4]', 'seconds': 472.33,
         'rows': 127236912},
        {'source': 'NB18 V2_18_HIERARCHY_20261109T130633Z', 'what': 'J1c rollup + write (= E3)', 'master': 'local[4]', 'seconds': 304.17,
         'rows': 130150512},
        {'source': 'NB06 06_systems_20261104', 'what': 'Parquet scan + aggregate, 50.3M rows, median of 5', 'master': 'local[1]',
         'seconds': 15.49, 'rows': 50335301},
        {'source': 'NB06 06_systems_20261104', 'what': 'Parquet scan + aggregate, 50.3M rows, median of 5', 'master': 'local[2]',
         'seconds': 10.24, 'rows': 50335301},
        {'source': 'NB06 06_systems_20261104', 'what': 'Parquet scan + aggregate, 50.3M rows, median of 5', 'master': 'local[4]',
         'seconds': 7.03, 'rows': 50335301},
        {'source': 'NB06 06_systems_20261104', 'what': 'CSV scan + aggregate, 10.1M rows, median of 5', 'master': 'local[4]',
         'seconds': 14.40, 'rows': 10086797},
        {'source': 'NB06 06_systems_20261104', 'what': 'Parquet scan + aggregate, 10.1M rows, median of 5', 'master': 'local[4]',
         'seconds': 1.51, 'rows': 10086797}],
    'protocol_tag': 'v2-protocol',
    'protocol_commit': %r,
    'build_commit': %r,
    'protocol_sha256': %r,
}
''' % (NB18_DATA_SHA256, MAX_FILL_GAP, PROTOCOL_COMMIT, BUILD_COMMIT, PROTOCOL_SHA256)))

CELLS.append(md(r'''
## Mã job (dùng chung cho notebook và cụm)
'''))

CELLS.append(code('JOB_CODE = %r\nRUNNER = %r\nexec(JOB_CODE)' % (JOB_CODE, RUNNER)))

CELLS.append(md(r'''
## Khởi tạo, kiểm đầu vào và dấu vân tay tham chiếu

- **CSV:** đúng kích thước và CRC32 của bản chính thức (CRC đọc toàn bộ 8,5 GB một lần, không tính vào phép đo).
- **DATA NB18:** manifest và hash từng tệp; từ đây lấy bảng hộ, các khe bị che (L0 có `is_masked`) và khoảng lịch sử.
- **Dấu vân tay L4** của DATA NB18, tính một lần ở đây, được truyền cho mọi lần chạy.
'''))

CELLS.append(code(r'''
from datetime import datetime, timezone
import csv, hashlib, platform, shutil, subprocess, zipfile, zlib
import numpy as np
import matplotlib
import matplotlib.pyplot as plt
from IPython.display import display, FileLink

run_id = 'V2_25B_ETL_' + datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%SZ')
out = Path(CONFIG['output_root']) / run_id
for d in [out / 'tables', out / 'figures', out / 'logs', out / 'dataproc', out / 'eventlog']:
    d.mkdir(parents=True)
scratch = Path(CONFIG['scratch_root']) / (run_id + '_scratch')
scratch.mkdir(parents=True)
checks, query_seconds = [], {}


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


if CONFIG['csv_path']:
    csv_path = Path(CONFIG['csv_path'])
else:
    hits = sorted(p for p in Path(CONFIG['input_root']).rglob('*') if p.is_file() and p.name.lower() in ('cc_lcl-fulldata.csv', 'lcl-fulldata.csv'))
    require('CSV_FOUND', len(hits) == 1, [str(h) for h in hits])
    csv_path = hits[0]
size = csv_path.stat().st_size
require('CSV_BYTES', size == CONFIG['expected_csv_bytes'], size)
if CONFIG['verify_csv_crc']:
    t0 = time.perf_counter()
    crc = 0
    with open(csv_path, 'rb') as f:
        for block in iter(lambda: f.read(8 << 20), b''):
            crc = zlib.crc32(block, crc)
    query_seconds['CSV_CRC'] = round(time.perf_counter() - t0, 2)
    require('CSV_CRC32', (crc & 0xffffffff) == CONFIG['expected_csv_crc32'], crc & 0xffffffff)
with open(csv_path, encoding='utf-8-sig', newline='') as f:
    header = next(csv.reader(f))
require('CSV_HEADER', len(header) == len(set(header)) and len(header) >= 4, header)

DATA_HASH = CONFIG['expected_data_manifest_sha256']
if CONFIG['data_root']:
    data_root = Path(CONFIG['data_root'])
else:
    hits = [m.parent for m in Path(CONFIG['input_root']).rglob('DATA_MANIFEST.json')
            if (read_json(m) or {}).get('data_files_manifest_sha256') == DATA_HASH and (m.parent / 'series_all_levels').is_dir()]
    require('DATA_FOUND', len(hits) == 1, hits)
    data_root = hits[0]
man = json.loads((data_root / 'DATA_MANIFEST.json').read_text(encoding='utf-8'))
recomputed = hashlib.sha256(json.dumps(man['files'], sort_keys=True).encode()).hexdigest()
require('DATA_MANIFEST_HASH', recomputed == DATA_HASH, recomputed)
if CONFIG['verify_input_hashes']:
    bad = [f['path'] for f in man['files'] if not (data_root / f['path']).is_file() or sha256(data_root / f['path']) != f['sha256']]
    require('DATA_FILES_INTACT', not bad, f"{len(man['files'])} tệp, lệch: {bad[:5]}")
hh = pd.read_parquet(data_root / 'dim_household.parquet')[['meter_id', 'l4_id', 'tariff', 'acorn_grp', 'feeder_id']]
print('CSV :', csv_path, f'{size / 1e9:.2f} GB', '\nDATA:', data_root, '| hộ', len(hh), '| lịch sử', man['history'])


def physical_cores():
    try:
        pairs, phys, core = set(), None, None
        for line in open('/proc/cpuinfo', encoding='utf-8'):
            if line.startswith('physical id'):
                phys = line.split(':')[1].strip()
            elif line.startswith('core id'):
                core = line.split(':')[1].strip()
            elif not line.strip():
                if core is not None:
                    pairs.add((phys, core))
                phys = core = None
        if core is not None:
            pairs.add((phys, core))
        return len(pairs) or None
    except OSError:
        return None


ENV = {'python': sys.version, 'platform': platform.platform(), 'cores_logical': os.cpu_count(), 'cores_physical': physical_cores()}
for mod in ('pyspark', 'pandas', 'pyarrow', 'numpy'):
    ENV[mod] = __import__(mod).__version__
try:
    ENV['cpu_model'] = next(l.split(':', 1)[1].strip() for l in open('/proc/cpuinfo', encoding='utf-8') if l.startswith('model name'))
    ENV['ram_kb'] = next(int(l.split()[1]) for l in open('/proc/meminfo', encoding='utf-8') if l.startswith('MemTotal'))
except (OSError, StopIteration):
    pass
PHYS = ENV['cores_physical']
check('CORES_DETECTED', ENV['cores_logical'] is not None, {'logical': ENV['cores_logical'], 'physical': PHYS})

SPARK_CONF = {'spark.driver.memory': CONFIG['driver_memory'], 'spark.sql.session.timeZone': 'UTC', 'spark.sql.ansi.enabled': 'true',
              'spark.sql.adaptive.enabled': 'true', 'spark.sql.parquet.compression.codec': 'snappy',
              'spark.sql.sources.partitionOverwriteMode': 'static', 'spark.eventLog.enabled': 'true'}
spark = (SparkSession.builder.master('local[4]').appName('NB25b_reference').config('spark.driver.memory', CONFIG['driver_memory'])
         .config('spark.sql.session.timeZone', 'UTC').config('spark.local.dir', str(scratch / 'spark_ref')).getOrCreate())
spark.sparkContext.setLogLevel('ERROR')
t0 = time.perf_counter()
ref_series = spark.read.parquet(str(data_root / 'series_all_levels'))
FP_REF = fingerprint(ref_series)
mask_ds = sorted(r['ds'].strftime('%Y-%m-%d %H:%M:%S') for r in ref_series.filter((F.col('level') == 0) & F.col('is_masked')).select('ds').collect())
query_seconds['REFERENCE_FINGERPRINT'] = round(time.perf_counter() - t0, 2)
spark.stop()
pd.DataFrame([{'level': k, **v} for k, v in sorted(FP_REF.items())]).to_csv(out / 'tables' / 'reference_fingerprint_nb18.csv', index=False)
require('REFERENCE_FINGERPRINT', '4' in FP_REF and sum(v['rows'] for v in FP_REF.values()) == man['rows'], FP_REF)
check('MASK_SLOTS', len(mask_ds) > 0, {'slots': len(mask_ds), 'first': mask_ds[:1]})
J_BASE = {'csv': str(csv_path), 'csv_header': header, 'households': hh.astype(object).to_dict('list'), 'history': man['history'],
          'mask_ds': mask_ds, 'max_fill_gap': CONFIG['max_fill_gap'], 'e1_shuffle_partitions': CONFIG['e1_shuffle_partitions'],
          'silver_files': CONFIG['silver_files'], 'e23_shuffle_partitions': CONFIG['e23_shuffle_partitions'],
          'output_files_per_level': CONFIG['output_files_per_level'], 'expected_ledger': CONFIG['expected_ledger'],
          'expected_fp_l4': FP_REF['4'], 'reference_series': str(data_root / 'series_all_levels'), 'agg_tol': CONFIG['agg_tol'],
          'spark_conf': SPARK_CONF}
'''))

# ---------------------------------------------------------------- 2. measurements
CELLS.append(md(r'''
## 1. Đo (D19b)

Thứ tự 4, 2, 1, 1, 2, 4 để trải đều ảnh hưởng của máy theo thời gian. Mỗi lần chạy: E1 → E2 → E3 (đo giờ), rồi đối chiếu (không đo giờ), rồi xóa thư mục làm việc.
'''))

CELLS.append(code(r'''
script = out / 'dataproc' / 'nb25b_etl_job.py'
script.write_text(JOB_CODE + RUNNER, encoding='utf-8')
K = sorted(CONFIG['cores'])
order = []
for r in range(CONFIG['reps']):
    order += [(k, r + 1) for k in (sorted(K, reverse=True) if r % 2 == 0 else K)]
env = dict(os.environ, PYSPARK_PYTHON=sys.executable, PYSPARK_DRIVER_PYTHON=sys.executable)
results, T_ALL = [], time.perf_counter()
for k, rep in order:
    name = f'ETL_k{k}_r{rep}'
    elapsed_h = (time.perf_counter() - T_ALL) / 3600
    if elapsed_h > CONFIG['total_budget_h']:
        check(f'RUN_{name}', True, f'bỏ: hết ngân sách ({elapsed_h:.2f} h)', skip=True)
        continue
    work = scratch / 'work' / name
    (work / 'tmp').mkdir(parents=True, exist_ok=True)
    (out / 'eventlog' / name).mkdir(parents=True, exist_ok=True)
    C = {'name': name, 'k': k, 'rep': rep, 'master': f'local[{k}]', 'work': str(work / 'data'), 'result': str(out / 'logs' / f'{name}.json'),
         'spark_conf': {'spark.local.dir': str(work / 'tmp'), 'spark.eventLog.dir': (out / 'eventlog' / name).resolve().as_uri()}}
    cfg_path = work / 'config.json'
    cfg_path.write_text(json.dumps(dict(J_BASE, run=C)), encoding='utf-8')
    t0 = time.perf_counter()
    with open(out / 'logs' / f'{name}.log', 'w', encoding='utf-8') as logf:
        proc = subprocess.run([sys.executable, str(script), str(cfg_path)], stdout=logf, stderr=subprocess.STDOUT, env=env)
    r = read_json(C['result']) or {'error': f'no result (exit {proc.returncode})', 'stages': {}}
    r['config'] = C
    results.append(r)
    v = r.get('verify') or {}
    check(f'RUN_{name}', not r.get('error') and bool(v.get('ok')),
          {'etl_s': round(r.get('etl_s') or 0, 1), 'stages': {s: round(x, 1) for s, x in (r.get('stages') or {}).items()},
           'ledger_ok': v.get('ledger_ok'), 'l4_ok': v.get('l4_ok'), 'agg_ok': v.get('agg_ok'),
           'wall_s': round(time.perf_counter() - t0, 1), 'error': (r.get('error') or '')[-300:]})
    shutil.rmtree(work, ignore_errors=True)
query_seconds['MEASUREMENT_TOTAL'] = round(time.perf_counter() - T_ALL, 2)
ok_runs = [r for r in results if not r.get('error') and (r.get('verify') or {}).get('ok')]
require('ALL_RUNS_PARITY', len(ok_runs) == len(results) and len(results) > 0, {'runs': len(results), 'ok': len(ok_runs)})
led = ok_runs[0]['verify']['ledger']
pd.DataFrame([{'quantity': k_, 'nb25b': led[k_], 'nb01': v_} for k_, v_ in CONFIG['expected_ledger'].items()]).to_csv(
    out / 'tables' / 'row_ledger_vs_nb01.csv', index=False)
print('Sổ dòng:', led)
'''))

# ---------------------------------------------------------------- 3. analysis
CELLS.append(md(r'''
## 2. Tổng hợp (D19d)

- Thời gian theo bước và tổng: median, min, max qua các lần lặp (n = 2, không có CI).
- Thông lượng: E1 theo dòng CSV thô/giây và MB CSV/giây; E2 theo dòng L4/giây; E3 theo dòng đầu ra/giây.
- Speedup S(k) = T(1)/T(k) theo median; Karp–Flatt e = (1/S − 1/p)/(1 − 1/p) với p = k và p = min(k, lõi vật lý).
'''))

CELLS.append(code(r'''
STAGES = ['E1a_csv_to_keys', 'E1b_keys_to_silver', 'E1c_quarantine', 'E2_l4_grid_fill', 'E3_rollup_write']
raw = pd.DataFrame([{'k': r['config']['k'], 'rep': r['config']['rep'], **r['stages'], 'etl_s': r['etl_s'], 'boot_s': r.get('boot_s'),
                     'verify_s': r.get('verify_s'), **{f'bytes_{a}': b_ for a, b_ in (r.get('bytes') or {}).items()}} for r in ok_runs])
raw['E1_total'] = raw[['E1a_csv_to_keys', 'E1b_keys_to_silver', 'E1c_quarantine']].sum(axis=1)
raw.to_csv(out / 'tables' / 'etl_runs_raw.csv', index=False)
COLS = ['E1_total'] + STAGES + ['etl_s']
summ = raw.groupby('k')[COLS].agg(['median', 'min', 'max'])
summ.columns = [f'{a}_{b}' for a, b in summ.columns]
summ = summ.reset_index()
rows_l4 = ok_runs[0]['verify']['rows_by_level']['4']
rows_out = sum(ok_runs[0]['verify']['rows_by_level'].values())
summ['raw_rows_per_s_E1'] = led['raw_rows'] / summ['E1_total_median']
summ['csv_MB_per_s_E1'] = size / 1e6 / summ['E1_total_median']
summ['l4_rows_per_s_E2'] = rows_l4 / summ['E2_l4_grid_fill_median']
summ['out_rows_per_s_E3'] = rows_out / summ['E3_rollup_write_median']
summ['raw_rows_per_s_total'] = led['raw_rows'] / summ['etl_s_median']
summ['reps'] = raw.groupby('k').size().values
summ.to_csv(out / 'tables' / 'etl_summary.csv', index=False)
display(summ.round(2).T)

sc = []
if 1 in set(summ['k']):
    t1 = summ.set_index('k')
    for k in summ['k']:
        for s in ['E1_total', 'E2_l4_grid_fill', 'E3_rollup_write', 'etl_s']:
            S = t1.loc[1, f'{s}_median'] / t1.loc[k, f'{s}_median']
            pp = min(k, PHYS) if PHYS else None
            kf = lambda p: (1 / S - 1 / p) / (1 - 1 / p) if p and p > 1 else np.nan
            sc.append({'stage': s, 'k': k, 'median_s': t1.loc[k, f'{s}_median'], 'speedup': S, 'efficiency': S / k,
                       'karp_flatt_logical': kf(k), 'p_physical': pp, 'karp_flatt_physical': kf(pp)})
sc = pd.DataFrame(sc)
sc.to_csv(out / 'tables' / 'etl_scaling.csv', index=False)
display(sc.round(3))
inh = pd.DataFrame(CONFIG['inherited'])
inh['rows_per_s'] = inh['rows'] / inh['seconds']
inh.to_csv(out / 'tables' / 'etl_inherited_measurements.csv', index=False)
display(inh)
check('SCALING_TABLE', len(sc) > 0, {'k': sorted(summ['k'].tolist())})
'''))

# ---------------------------------------------------------------- 4. figures
CELLS.append(md(r'''
## 3. Hình

- **G1:** thời gian từng bước theo số lõi (median).
- **G2:** speedup theo bước, cùng đường tuyến tính và trần lõi vật lý.
'''))

CELLS.append(code(r'''
INK, INK2, GRID = '#1f2328', '#59636e', '#e6e8eb'
PALETTE = ['#2a78d6', '#d4a017', '#2f9e6e', '#c2408a', '#8a5cd1', '#e0662f', '#5c6b7a']
plt.rcParams.update({'axes.spines.top': False, 'axes.spines.right': False, 'axes.edgecolor': INK2,
                     'axes.grid': True, 'grid.color': GRID, 'grid.linewidth': 0.8, 'font.size': 9.5})
LAB = {'E1a_csv_to_keys': 'E1a CSV → khóa', 'E1b_keys_to_silver': 'E1b khóa → Silver', 'E1c_quarantine': 'E1c tách dòng lỗi',
       'E2_l4_grid_fill': 'E2 lưới L4', 'E3_rollup_write': 'E3 ROLLUP L0–L3', 'E1_total': 'E1 (CSV → Silver)', 'etl_s': 'Toàn bộ ETL'}
fig, ax = plt.subplots(figsize=(7.6, 3.4))
left = np.zeros(len(summ))
for i, s in enumerate(STAGES):
    v = summ[f'{s}_median'].to_numpy() / 60
    ax.barh([f'local[{k}]' for k in summ['k']], v, left=left, color=PALETTE[i], height=0.55, edgecolor='white', linewidth=1, label=LAB[s])
    left += v
for y_, tot in enumerate(left):
    ax.text(tot, y_, f'  {tot:.1f} phút', va='center', fontsize=8.5, color=INK2)
ax.set_xlabel('Phút (median theo bước)'); ax.grid(axis='y', visible=False)
ax.legend(frameon=False, fontsize=8, loc='upper left', bbox_to_anchor=(1.01, 1.0))
ax.set_title(f"G1 — ETL đầu-cuối {led['raw_rows'] / 1e6:.1f} triệu dòng CSV theo số lõi", loc='left', fontsize=10)
fig.tight_layout(); fig.savefig(out / 'figures' / 'G1_etl_stages.png', dpi=150, bbox_inches='tight'); plt.show(); plt.close(fig)

if len(sc):
    fig, ax = plt.subplots(figsize=(6.4, 3.8))
    kk = np.array(sorted(summ['k']), float)
    ax.plot(kk, kk, ls='--', color=INK2, lw=1, label='Tuyến tính')
    for i, s in enumerate(['E1_total', 'E2_l4_grid_fill', 'E3_rollup_write', 'etl_s']):
        g = sc[sc['stage'] == s].sort_values('k')
        ax.plot(g['k'], g['speedup'], '-o', color=[PALETTE[0], PALETTE[3], PALETTE[4], INK][i], lw=1.8 if s == 'etl_s' else 1.4, ms=5, label=LAB[s])
    if PHYS:
        ax.axhline(PHYS, color=PALETTE[5], lw=1, ls='-.', label=f'Trần lõi vật lý = {PHYS}')
    ax.set_xticks(kk); ax.set_xlabel('Số lõi logic k (local[k])'); ax.set_ylabel('Speedup T(1)/T(k)')
    ax.legend(frameon=False, fontsize=8, loc='upper left'); ax.set_title('G2 — Strong scaling của ETL theo bước', loc='left', fontsize=10)
    fig.tight_layout(); fig.savefig(out / 'figures' / 'G2_etl_speedup.png', dpi=150, bbox_inches='tight'); plt.show(); plt.close(fig)
'''))

# ---------------------------------------------------------------- 5. cluster
CELLS.append(md(r'''
## 4. Chạy trên cụm (tùy chọn, D19f)

`dataproc/nb25b_etl_job.py` là đúng mã đã đo ở trên; `dataproc/cluster_config.example.json` là cấu hình mẫu. Trên Google Cloud Dataproc (ví dụ cụm 1 master + 2–4 worker `n2-standard-4`):

1. Chép CSV nguồn và thư mục `series_all_levels` của DATA NB18 lên một bucket (`gs://<bucket>/lcl/CC_LCL-FullData.csv`, `gs://<bucket>/nb18/series_all_levels/`).
2. Sửa `csv`, `reference_series` và `run.work` trong tệp cấu hình thành đường dẫn `gs://`; để `run.master` rỗng (YARN do Dataproc cấp).
3. Chạy một lần cho mỗi số executor, ví dụ:
   `gcloud dataproc jobs submit pyspark nb25b_etl_job.py --cluster=<cụm> --region=<vùng> --files=cluster_config.json --properties=spark.executor.instances=4,spark.executor.cores=4,spark.dynamicAllocation.enabled=false -- cluster_config.json`
4. Kết quả JSON nằm trong log của job (dòng `NB25B_RESULT_JSON`), gồm cả phần đối chiếu sổ dòng và dấu vân tay; một lần chạy chỉ được tính khi `verify.ok` là true.
'''))

CELLS.append(code(r'''
example = dict(J_BASE, csv='gs://<bucket>/lcl/CC_LCL-FullData.csv', reference_series='gs://<bucket>/nb18/series_all_levels',
               spark_conf={k: v for k, v in SPARK_CONF.items() if k not in ('spark.driver.memory', 'spark.eventLog.enabled')},
               run={'name': 'ETL_cluster_e4', 'master': '', 'work': 'gs://<bucket>/nb25b_work/e4', 'result': ''})
(out / 'dataproc' / 'cluster_config.example.json').write_text(json.dumps(example, indent=1), encoding='utf-8')
check('CLUSTER_FILES_WRITTEN', script.is_file() and (out / 'dataproc' / 'cluster_config.example.json').is_file(),
      [p.name for p in (out / 'dataproc').iterdir()])
'''))

# ---------------------------------------------------------------- 6. manifest
CELLS.append(md(r'''
## 5. Manifest và gói bằng chứng
'''))

CELLS.append(code(r'''
store = out / 'STORE'
store.mkdir()
runs = pd.DataFrame([{'run_id': run_id, 'git_sha': CONFIG['build_commit'], 'protocol_tag': CONFIG['protocol_tag'], 'job': 'ETL_' + s,
                      'stage': s, 'master': f"local[{r['k']}]", 'cores_logical': ENV['cores_logical'], 'cores_physical': PHYS,
                      'shuffle_partitions': CONFIG['e1_shuffle_partitions'] if s.startswith('E1') else CONFIG['e23_shuffle_partitions'],
                      'input_partitions': None, 'aqe_coalesce': True, 'n_series': None, 'n_origins': None,
                      'n_rows_in': led['raw_rows'] if s.startswith('E1') else None, 'n_rows_out': None, 'rep': int(r['rep']),
                      'cold_warm': 'cold', 'wall_s': round(float(r[s]), 3), 'series_per_s': None, 'forecasts_per_s': None,
                      'start_ts': None, 'env_json': json.dumps(ENV, default=str), 'event_log_path': 'eventlog/'}
                     for _, r in raw.iterrows() for s in STAGES])
runs.to_parquet(store / 'runs.parquet', index=False)
files = [{'path': p.relative_to(store).as_posix(), 'bytes': p.stat().st_size, 'sha256': sha256(p)} for p in sorted(store.rglob('*')) if p.is_file()]
manifest = {'run_id': run_id, 'protocol_tag': CONFIG['protocol_tag'], 'protocol_commit': CONFIG['protocol_commit'],
            'build_commit': CONFIG['build_commit'], 'protocol_sha256': CONFIG['protocol_sha256'], 'input_data_manifest_sha256': DATA_HASH,
            'input_csv': {'bytes': size, 'crc32': CONFIG['expected_csv_crc32']}, 'env': ENV, 'files': files}
manifest['store_files_manifest_sha256'] = hashlib.sha256(json.dumps(files, sort_keys=True).encode()).hexdigest()
(store / 'STORE_MANIFEST.json').write_text(json.dumps(manifest, indent=2, default=str), encoding='utf-8')
summary = {'run_id': run_id, 'notebook': '25b_etl_throughput_cpu.ipynb', 'checks': checks, 'query_seconds': query_seconds, 'env': ENV,
           'ledger': led, 'summary': summ.to_dict('records'), 'scaling': sc.to_dict('records'),
           'store_files_manifest_sha256': manifest['store_files_manifest_sha256']}
(out / 'summary.json').write_text(json.dumps(summary, ensure_ascii=False, indent=2, default=str), encoding='utf-8')
(out / 'config.json').write_text(json.dumps(CONFIG, ensure_ascii=False, indent=2), encoding='utf-8')
pd.DataFrame(checks).to_csv(out / 'checks.csv', index=False)
archive = out.with_name(run_id + '_EVIDENCE.zip')
with zipfile.ZipFile(archive, 'w', zipfile.ZIP_DEFLATED) as bundle:
    for p in sorted(out.rglob('*')):
        if p.is_file():
            bundle.write(p, run_id + '/' + p.relative_to(out).as_posix())
shutil.rmtree(scratch, ignore_errors=True)
print(pd.DataFrame(checks)['status'].value_counts().to_dict(), {k: round(v / 60, 1) for k, v in query_seconds.items()}, 'phút')
display(FileLink(str(archive)))
'''))

notebook = {'cells': CELLS,
            'metadata': {'kernelspec': {'display_name': 'Python 3', 'language': 'python', 'name': 'python3'},
                         'language_info': {'name': 'python'}},
            'nbformat': 4, 'nbformat_minor': 5}
for i, cell in enumerate(notebook['cells']):
    cell['id'] = f'nb25b-{i:02d}'
TARGET.write_text(json.dumps(notebook, ensure_ascii=False, indent=1) + '\n', encoding='utf-8')
print('Wrote', TARGET, '| protocol commit', PROTOCOL_COMMIT, '| build commit', BUILD_COMMIT)
