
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


if __name__ == '__main__':
    J = json.loads(Path(sys.argv[1]).read_text(encoding='utf-8'))
    result = run(J)
    text = json.dumps(result, default=str, indent=1)
    if J['run'].get('result'):
        Path(J['run']['result']).write_text(text, encoding='utf-8')
    print('NB25B_RESULT_JSON', text, flush=True)
