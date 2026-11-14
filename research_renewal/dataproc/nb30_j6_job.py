"""NB30 J6 job (protocol P2, D21): v2_harness.py verbatim + NB25 JOB_CODE (path-join patch only, VERSION_DIFF.md) + NB30 wrapper.

Usage (Dataproc): gcloud dataproc jobs submit pyspark nb30_j6_job.py ... -- --base gs://.../j6_base.json --out gs://.../nb30/<run_id> --name J6_w2 --workers 2
"""
# =============================================================================== v2_harness.py (verbatim)
"""V2 backtest harness, shared by NB19-NB23.

The notebook builders paste this file verbatim into a code cell, so it must stay self-contained
(no imports from the repo). Every function works on Spark DataFrames except the small pandas
helpers at the end (reference implementation, per-series and per-level metrics).

Time contract (protocol_v2.json): ds = ts_end, TIMESTAMP_NTZ read as UTC. A day-ahead origin D is
D 00:00; it may read ts_end <= D 00:00 and forecasts D 00:30 .. D+1 00:00 (h = 1..48).
An intraday origin o is any half hour; it may read ts_end <= o and forecasts o+1 .. o+4 slots.
"""
import re

import numpy as np
import pandas as pd
from pyspark.sql import Window
from pyspark.sql import functions as F

SLOTS_PER_DAY = 48
DA_H = 48
SWA_K = 7
DA_BUCKETS = (('01-12', 1, 12), ('13-24', 13, 24), ('25-36', 25, 36), ('37-48', 37, 48))
QUANTILE_COLUMNS = ((0.025, 'lo95'), (0.1, 'lo80'), (0.5, 'yhat'), (0.9, 'hi80'), (0.975, 'hi95'))
FORECAST_COLUMNS = ['run_id', 'horizon_type', 'model', 'reconciler', 'level', 'unique_id', 'origin', 'ds', 'h', 'yhat',
                    'lo80', 'hi80', 'lo95', 'hi95', 'interval_method', 'status', 'info_max_ds', 'inputs_rescaled',
                    'origin_month']
EVAL_KEYS = ['run_id', 'horizon_type', 'model', 'reconciler', 'level', 'unique_id', 'origin', 'window']
EVAL_SUMS = ['n', 'n_missing_fc', 'n_not_ok', 'sae', 'sse', 'say', 'sy', 'sape', 'n_ape', 'n_int', 'cov80_hits',
             'cov95_hits', 'pinball_sum', 'winkler80_sum']


def ntz(value):
    """TIMESTAMP_NTZ literal built from text (F.lit(datetime) would use the driver's local time zone)."""
    return F.expr(f"TIMESTAMP_NTZ'{pd.Timestamp(value).strftime('%Y-%m-%d %H:%M:%S')}'")


# ----------------------------------------------------------------------------- calendar and test lock
def origin_calendar(origins):
    """Daily origins of SEL and EVAL from protocol_v2.json['origins'] (start, end, expected count)."""
    rows = []
    for window in ('SEL', 'EVAL'):
        start, end, expected = origins[window]
        days = pd.date_range(start, end, freq='D')
        if len(days) != expected:
            raise ValueError(f'{window}: {len(days)} origins, protocol says {expected}')
        rows += [{'origin': d, 'window': window} for d in days]
    cal = pd.DataFrame(rows)
    cal['origin_month'] = cal['origin'].dt.strftime('%Y-%m')
    cal['first_target'] = cal['origin'] + pd.Timedelta(minutes=30)
    cal['last_target'] = cal['origin'] + pd.Timedelta(days=1)
    return cal


def calendar_sdf(spark, cal):
    pdf = cal[['origin', 'window', 'origin_month']].assign(origin=cal['origin'].dt.strftime('%Y-%m-%d %H:%M:%S'))
    return F.broadcast(spark.createDataFrame(pdf).withColumn('origin', F.col('origin').cast('timestamp_ntz')))


def assert_test_lock(windows, protocol_commit, protocol_tag):
    """protocol test_lock: no metric on an EVAL origin unless the protocol tag resolved to a commit at build time."""
    if 'EVAL' in windows and not re.fullmatch(r'[0-9a-f]{40}', str(protocol_commit or '')):
        raise PermissionError(f'EVAL is locked: tag {protocol_tag!r} did not resolve to a commit ({protocol_commit!r})')
    return True


# ----------------------------------------------------------------------------- inputs
def input_value(min_present_share):
    """Value a forecaster may read at a past slot, and whether it was rescaled.

    Complete slot: y. Aggregate slot with >= min_present_share of its households present (only happens before
    the panel window): y * n_expected / n_meters, the D6 per-present-meter estimate (deviation D8). Otherwise null.
    The stored series y is never changed, so coherence is untouched; this only feeds predictors.
    """
    ok = (~F.col('is_masked') & F.col('y').isNotNull() & (F.col('n_meters') > 0)
          & (F.col('n_meters') >= F.ceil(F.col('n_expected') * F.lit(min_present_share))))
    x = F.when(F.col('is_complete'), F.col('y')).when(ok, F.col('y') * F.col('n_expected') / F.col('n_meters'))
    return x, ok & ~F.col('is_complete')


# ----------------------------------------------------------------------------- day-ahead baselines
def dayahead_baselines(series, cal, cal_s, run_id, min_present_share, models=('SN48', 'SN336', 'SWA7')):
    """SN48, SN336 and SWA7 for every series and origin, in the forecast-store schema.

    One window sort per series (lags 48*k for k = 1..7 over a gap-free grid, guaranteed by NB18 FULL_GRID).
    Fallbacks follow selection rule R3: SN48 -> SN336 -> SWA7; SN336 -> SN48 -> SWA7; SWA7 averages the lags it has.
    """
    first, last = cal['origin'].min(), cal['origin'].max() + pd.Timedelta(days=1)
    lo = first - pd.Timedelta(days=SWA_K + 1)
    x, rescaled = input_value(min_present_share)
    w = Window.partitionBy('unique_id').orderBy('ds')
    base = (series.filter((F.col('ds') > ntz(lo)) & (F.col('ds') <= ntz(last)))
            .select('unique_id', 'level', 'ds', x.alias('x'), rescaled.alias('xr')))
    for k in range(1, SWA_K + 1):
        base = (base.withColumn(f'x{k}', F.lag('x', SLOTS_PER_DAY * k).over(w))
                .withColumn(f'r{k}', F.lag('xr', SLOTS_PER_DAY * k).over(w)))
    t = (base.filter(F.col('ds') > ntz(first))
         .withColumn('origin', F.to_date(F.col('ds') - F.expr('INTERVAL 30 MINUTES')).cast('timestamp_ntz'))
         .join(cal_s, 'origin')
         .withColumn('h', (F.expr('timestampdiff(MINUTE, origin, ds)') / 30).cast('smallint')))
    have = [F.col(f'x{k}').isNotNull() for k in range(1, SWA_K + 1)]
    cnt = sum(c.cast('int') for c in have)
    swa = F.when(cnt > 0, sum(F.coalesce(F.col(f'x{k}'), F.lit(0.0)) for k in range(1, SWA_K + 1)) / cnt)
    kmin = F.coalesce(*[F.when(have[k - 1], F.lit(k)) for k in range(1, SWA_K + 1)])
    swa_res = F.coalesce(*[F.when(have[k - 1] & F.col(f'r{k}'), F.lit(True)) for k in range(1, SWA_K + 1)], F.lit(False))
    x1, x7 = F.col('x1'), F.col(f'x{SWA_K}')
    spec = {
        'SN48': (F.coalesce(x1, x7, swa),
                 F.when(x1.isNotNull(), 'ok').when(x7.isNotNull(), 'fallback_sn336').when(cnt > 0, 'fallback_swa7').otherwise('missing'),
                 F.when(x1.isNotNull(), 1).when(x7.isNotNull(), SWA_K).otherwise(kmin),
                 F.when(x1.isNotNull(), F.col('r1')).when(x7.isNotNull(), F.col(f'r{SWA_K}')).otherwise(swa_res)),
        'SN336': (F.coalesce(x7, x1, swa),
                  F.when(x7.isNotNull(), 'ok').when(x1.isNotNull(), 'fallback_sn48').when(cnt > 0, 'fallback_swa7').otherwise('missing'),
                  F.when(x7.isNotNull(), SWA_K).when(x1.isNotNull(), 1).otherwise(kmin),
                  F.when(x7.isNotNull(), F.col(f'r{SWA_K}')).when(x1.isNotNull(), F.col('r1')).otherwise(swa_res)),
        'SWA7': (swa,
                 F.when(cnt == SWA_K, 'ok').when(cnt > 0, F.concat(F.lit('partial_'), cnt.cast('string'), F.lit(f'of{SWA_K}'))).otherwise('missing'),
                 kmin, swa_res),
    }
    arr = F.array(*[F.struct(F.lit(m).alias('model'), spec[m][0].alias('yhat'), spec[m][1].alias('status'),
                             spec[m][2].cast('int').alias('lag_days'), spec[m][3].alias('rescaled')) for m in models])
    out = (t.select('unique_id', 'level', 'origin', 'origin_month', 'ds', 'h', F.explode(arr).alias('m'))
           .select(F.lit(run_id).alias('run_id'), F.lit('dayahead').alias('horizon_type'), F.col('m.model').alias('model'),
                   F.lit('base').alias('reconciler'), F.col('level').cast('tinyint').alias('level'), 'unique_id', 'origin', 'ds', 'h',
                   F.col('m.yhat').cast('float').alias('yhat'),
                   *[F.lit(None).cast('float').alias(c) for c in ('lo80', 'hi80', 'lo95', 'hi95')],
                   F.lit(None).cast('string').alias('interval_method'), F.col('m.status').alias('status'),
                   F.expr('timestampadd(DAY, -m.lag_days, ds)').alias('info_max_ds'),
                   F.coalesce(F.col('m.rescaled'), F.lit(False)).alias('inputs_rescaled'), 'origin_month'))
    return out.select(*FORECAST_COLUMNS)


def write_forecasts(df, path, n_files):
    """Partition horizon_type/model/origin_month (never unique_id); dynamic overwrite keeps reruns idempotent."""
    (df.repartition(n_files, 'model', 'origin_month')
     .sortWithinPartitions('model', 'origin_month', 'unique_id', 'origin', 'ds')
     .write.mode('overwrite').partitionBy('horizon_type', 'model', 'origin_month')
     .option('compression', 'zstd').parquet(str(path)))


# ----------------------------------------------------------------------------- intraday baselines
def intraday_baseline_rows(series, cal, cal_s, run_id, min_present_share, horizon=4):
    """Persistence and SN48 for every half-hour origin of the calendar days, h = 1..horizon.

    Returned rows already carry y, so they go straight to aggregate_eval; the eval `origin` is the origin DAY
    (the 48 half-hour origins of day D are summed into one row per series, day and h).
    """
    first, last = cal['origin'].min(), cal['origin'].max() + pd.Timedelta(days=1) + pd.Timedelta(minutes=30 * horizon)
    lo = first - pd.Timedelta(days=SWA_K + 1)
    x, _ = input_value(min_present_share)
    w = Window.partitionBy('unique_id').orderBy('ds')
    base = (series.filter((F.col('ds') > ntz(lo)) & (F.col('ds') <= ntz(last)))
            .select('unique_id', 'level', 'ds', 'y', x.alias('x')))
    for k in range(1, horizon + 1):
        base = base.withColumn(f'p{k}', F.lag('x', k).over(w))
    base = (base.withColumn('s48', F.lag('x', SLOTS_PER_DAY).over(w))
            .withColumn('s336', F.lag('x', SLOTS_PER_DAY * SWA_K).over(w)))
    hs = F.array(*[F.struct(F.lit(k).alias('h'), F.col(f'p{k}').alias('p')) for k in range(1, horizon + 1)])
    t = (base.filter(F.col('ds') > ntz(first))
         .select('unique_id', 'level', 'ds', 'y', 's48', 's336', F.explode(hs).alias('e'))
         .select('unique_id', 'level', 'ds', 'y', 's48', 's336', F.col('e.h').alias('h'), F.col('e.p').alias('p'))
         .withColumn('origin', F.to_date(F.expr('timestampadd(MINUTE, -30 * h, ds)')).cast('timestamp_ntz'))
         .join(cal_s, 'origin'))
    p, s48, s336 = F.col('p'), F.col('s48'), F.col('s336')
    arr = F.array(
        F.struct(F.lit('Persistence').alias('model'), F.coalesce(p, s48, s336).alias('yhat'),
                 F.when(p.isNotNull(), 'ok').when(s48.isNotNull(), 'fallback_sn48').when(s336.isNotNull(), 'fallback_sn336')
                 .otherwise('missing').alias('status')),
        F.struct(F.lit('SN48').alias('model'), F.coalesce(s48, s336).alias('yhat'),
                 F.when(s48.isNotNull(), 'ok').when(s336.isNotNull(), 'fallback_sn336').otherwise('missing').alias('status')))
    return (t.select('unique_id', 'level', 'origin', 'window', 'ds', 'y', 'h', F.explode(arr).alias('m'))
            .select(F.lit(run_id).alias('run_id'), F.lit('intraday').alias('horizon_type'), F.col('m.model').alias('model'),
                    F.lit('base').alias('reconciler'), F.col('level').cast('tinyint').alias('level'), 'unique_id', 'origin', 'window',
                    'ds', F.col('h').cast('smallint').alias('h'), 'y', F.col('m.yhat').cast('float').alias('yhat'),
                    *[F.lit(None).cast('float').alias(c) for c in ('lo80', 'hi80', 'lo95', 'hi95')], F.col('m.status').alias('status')))


# ----------------------------------------------------------------------------- scoring
def scored_rows(forecasts, series, cal, cal_s, windows):
    """Join a forecast store with actuals by (unique_id, ds): the generic metrics path for every model."""
    use = cal[cal['window'].isin(windows)]
    lo, hi = use['origin'].min(), use['origin'].max() + pd.Timedelta(days=1)
    act = series.filter((F.col('ds') > ntz(lo)) & (F.col('ds') <= ntz(hi))).select('unique_id', 'ds', 'y')
    f = forecasts.join(cal_s.filter(F.col('window').isin(list(windows))).select('origin', 'window'), 'origin')
    return f.join(act, ['unique_id', 'ds'], 'left')


def aggregate_eval(spark, rows, view='eval_rows'):
    """Sufficient statistics per (keys, origin, h_bucket) plus h_bucket 'all', in one GROUPING SETS pass.

    Pooled metrics of any later grouping are exact functions of these sums, so the forecast store is never rescanned.
    """
    y, yhat = F.col('y'), F.col('yhat').cast('double')
    scored = y.isNotNull() & F.col('yhat').isNotNull()
    has_int = scored & F.col('lo80').isNotNull() & F.col('hi80').isNotNull() & F.col('lo95').isNotNull() & F.col('hi95').isNotNull()
    e = y - yhat
    bucket = F.when(F.col('horizon_type') == 'intraday', F.col('h').cast('string'))
    for name, a, b in DA_BUCKETS:
        bucket = bucket.when(F.col('h').between(a, b), F.lit(name))
    pinball = sum(F.greatest(F.lit(tau) * (y - F.col(c)), F.lit(tau - 1.0) * (y - F.col(c))) for tau, c in QUANTILE_COLUMNS)
    lo80, hi80 = F.col('lo80'), F.col('hi80')
    winkler = (hi80 - lo80) + F.when(y < lo80, (lo80 - y) * (2 / 0.2)).otherwise(0.0) + F.when(y > hi80, (y - hi80) * (2 / 0.2)).otherwise(0.0)
    status_ok = F.col('status').isNull() | (F.col('status') == 'ok')
    (rows.select(*EVAL_KEYS, bucket.alias('h_bucket'),
                 scored.cast('int').alias('_n'), (y.isNotNull() & F.col('yhat').isNull()).cast('int').alias('_miss'),
                 (scored & ~status_ok).cast('int').alias('_notok'),
                 F.when(scored, F.abs(e)).alias('_ae'), F.when(scored, e * e).alias('_se'),
                 F.when(scored, F.abs(y)).alias('_ay'), F.when(scored, y).alias('_y'),
                 F.when(scored & (F.abs(y) > 0), F.abs(e) / F.abs(y)).alias('_ape'), (scored & (F.abs(y) > 0)).cast('int').alias('_hasape'),
                 has_int.cast('int').alias('_int'),
                 F.when(has_int, (y >= lo80) & (y <= hi80)).cast('int').alias('_c80'),
                 F.when(has_int, (y >= F.col('lo95')) & (y <= F.col('hi95'))).cast('int').alias('_c95'),
                 F.when(has_int, pinball).alias('_pin'), F.when(has_int, winkler).alias('_wk'))
     .createOrReplaceTempView(view))
    keys = ', '.join(EVAL_KEYS)
    return spark.sql(f"""
        SELECT {keys}, COALESCE(h_bucket, 'all') AS h_bucket,
               CAST(SUM(_n) AS INT) AS n, CAST(SUM(_miss) AS INT) AS n_missing_fc, CAST(SUM(_notok) AS INT) AS n_not_ok,
               SUM(_ae) AS sae, SUM(_se) AS sse, SUM(_ay) AS say, SUM(_y) AS sy,
               SUM(_ape) AS sape, CAST(SUM(_hasape) AS INT) AS n_ape, CAST(SUM(_int) AS INT) AS n_int,
               CAST(SUM(_c80) AS INT) AS cov80_hits, CAST(SUM(_c95) AS INT) AS cov95_hits,
               SUM(_pin) AS pinball_sum, SUM(_wk) AS winkler80_sum
        FROM {view}
        GROUP BY GROUPING SETS (({keys}, h_bucket), ({keys}))""")


def write_eval(df, path, n_files):
    (df.repartition(n_files, 'horizon_type', 'model').sortWithinPartitions('model', 'level', 'unique_id', 'origin', 'h_bucket')
     .write.mode('overwrite').partitionBy('horizon_type', 'model').option('compression', 'zstd').parquet(str(path)))


# ----------------------------------------------------------------------------- metrics (pandas, small)
def series_metrics(eval_df, dims):
    """Per series and window: pooled sums over origins -> MAE, RMSE, nMAE, MASE48, RMSSE48 (D7: only mase_eligible)."""
    per = (eval_df.groupBy('run_id', 'horizon_type', 'model', 'reconciler', 'window', 'h_bucket', 'level', 'unique_id')
           .agg(*[F.sum(c).alias(c) for c in EVAL_SUMS],
                F.countDistinct(F.when(F.col('n') > 0, F.col('origin'))).alias('n_origins'))
           .toPandas())
    per = per.merge(dims[['unique_id', 'n_households', 's48_mae', 's48_mse', 'mase_eligible', 'energy_28d']], on='unique_id', how='left')
    n = per['n'].where(per['n'] > 0)
    per['mae'] = per['sae'] / n
    per['rmse'] = np.sqrt(per['sse'] / n)
    per['nmae'] = per['sae'] / per['say']
    elig = per['mase_eligible'].fillna(False).astype(bool)
    per['mase48'] = (per['mae'] / per['s48_mae']).where(elig)
    per['rmsse48'] = np.sqrt((per['sse'] / n) / per['s48_mse']).where(elig)
    ni = per['n_int'].where(per['n_int'] > 0)
    per['winkler80_s48'] = (per['winkler80_sum'] / ni / per['s48_mae']).where(elig)
    per['pinball_s48'] = (per['pinball_sum'] / (ni * len(QUANTILE_COLUMNS)) / per['s48_mae']).where(elig)
    return per


LEVEL_KEYS = ['run_id', 'horizon_type', 'model', 'reconciler', 'window', 'h_bucket', 'level']


def level_metrics(per):
    """Per level: pooled MAE/RMSE/nMAE/CV(RMSE), equal-weight mean MASE48 (+ median, WMASE), RMSSE48, MAPE (L0-L2), skill vs SN48."""
    rows = []
    for key, g in per.groupby(LEVEL_KEYS, sort=True):
        e = g[g['mase48'].notna()]
        n, w = g['n'].sum(), e['energy_28d']
        r = dict(zip(LEVEL_KEYS, key))
        r.update({'MAE': g['sae'].sum() / n, 'RMSE': np.sqrt(g['sse'].sum() / n), 'nMAE': g['sae'].sum() / g['say'].sum(),
                  'CV_RMSE': np.sqrt(g['sse'].sum() / n) / (g['sy'].sum() / n),
                  'MASE48': e['mase48'].mean(), 'MASE48_median': e['mase48'].median(), 'RMSSE48': e['rmsse48'].mean(),
                  'WMASE48': float((w * e['mase48']).sum() / w.sum()) if w.sum() > 0 else np.nan,
                  'MAPE': g['sape'].sum() / g['n_ape'].sum() if key[-1] <= 2 and g['n_ape'].sum() > 0 else np.nan,
                  'n_series': len(g), 'n_series_mase': len(e), 'n_origins': int(g['n_origins'].max()), 'n': int(n),
                  'n_missing_fc': int(g['n_missing_fc'].sum()), 'n_not_ok': int(g['n_not_ok'].sum()),
                  'Coverage80': g['cov80_hits'].sum() / g['n_int'].sum() if g['n_int'].sum() > 0 else np.nan,
                  'Coverage95': g['cov95_hits'].sum() / g['n_int'].sum() if g['n_int'].sum() > 0 else np.nan,
                  'Winkler80_s48': e['winkler80_s48'].mean(), 'Pinball_s48': e['pinball_s48'].mean()})
        rows.append(r)
    wide = pd.DataFrame(rows)
    ref_keys = [k for k in LEVEL_KEYS if k not in ('model', 'run_id')]
    ref = wide[wide['model'] == 'SN48'][ref_keys + ['MAE', 'MASE48']].rename(columns={'MAE': '_mae_sn48', 'MASE48': '_mase_sn48'})
    wide = wide.merge(ref, on=ref_keys, how='left')
    wide['Skill_MAE_vs_SN48'] = 1 - wide['MAE'] / wide['_mae_sn48']
    wide['Skill_MASE48_vs_SN48'] = 1 - wide['MASE48'] / wide['_mase_sn48']
    return wide.drop(columns=['_mae_sn48', '_mase_sn48'])


METRICS = ['MAE', 'RMSE', 'nMAE', 'CV_RMSE', 'MASE48', 'MASE48_median', 'RMSSE48', 'WMASE48', 'MAPE',
           'Skill_MAE_vs_SN48', 'Skill_MASE48_vs_SN48', 'Coverage80', 'Coverage95', 'Winkler80_s48', 'Pinball_s48']


def to_long(wide):
    """eval_level schema of the design (section 3.7): one row per metric; CI columns are filled by NB23."""
    long = wide.melt(id_vars=LEVEL_KEYS + ['n_series', 'n_origins'], value_vars=METRICS, var_name='metric', value_name='value')
    long = long[long['value'].notna()].assign(ci_lo=np.nan, ci_hi=np.nan)
    return long[['run_id', 'horizon_type', 'model', 'reconciler', 'level', 'h_bucket', 'window', 'metric', 'value',
                 'ci_lo', 'ci_hi', 'n_series', 'n_origins']].reset_index(drop=True)


# ----------------------------------------------------------------------------- numpy input rule (same as input_value)
def input_values_np(df, min_present_share):
    """numpy twin of input_value(): x and the rescaled flag for a pandas frame of one series."""
    complete = df['is_complete'].astype(bool).to_numpy()
    yv, nm, ne = df['y'].to_numpy(float), df['n_meters'].to_numpy(float), df['n_expected'].to_numpy(float)
    ok = (~df['is_masked'].astype(bool).to_numpy()) & ~np.isnan(yv) & (nm > 0) & (nm >= np.ceil(ne * min_present_share))
    with np.errstate(invalid='ignore', divide='ignore'):
        xv = np.where(complete, yv, np.where(ok, yv * ne / nm, np.nan))
    return xv, ok & ~complete


def impute_seasonal(x):
    """Causal fill for models that need a gap-free input (deviation D9): x[t] <- x[t-336], else x[t-48].

    Runs forward in time, so an imputed value only uses earlier slots. Returns the filled copy and the imputed flag.
    """
    x = np.array(x, dtype=float)
    miss = np.isnan(x)
    for i in np.flatnonzero(miss):
        for lag in (SLOTS_PER_DAY * SWA_K, SLOTS_PER_DAY):
            if i >= lag and not np.isnan(x[i - lag]):
                x[i] = x[i - lag]
                break
    return x, miss & ~np.isnan(x)


# ----------------------------------------------------------------------------- local statistical models (NB20)
LOCAL_WINDOW = SLOTS_PER_DAY * 7 * 8          # 8 weeks of half hours


def make_local_model(name):
    from statsforecast.models import AutoETS, AutoTheta, MSTL
    if name == 'AutoETS':          # D10 original spec: selects NON-seasonal models on load data with m = 48; kept for the record
        return AutoETS(season_length=SLOTS_PER_DAY)
    if name == 'AutoETS_ZZA':      # D10: additive season forced, error and trend still chosen by AICc
        return AutoETS(season_length=SLOTS_PER_DAY, model='ZZA')
    if name == 'AutoTheta':
        return AutoTheta(season_length=SLOTS_PER_DAY)
    if name == 'MSTL':
        return MSTL(season_length=[SLOTS_PER_DAY, SLOTS_PER_DAY * 7], trend_forecaster=AutoETS(model='ZZN'))
    raise ValueError(name)


def local_forecasts(pdf, origins, refit_days, models, min_present_share):
    """Weekly-refit local models for ONE series (pandas; runs inside applyInPandas or on the driver).

    pdf: rows of one series (ds as text or datetime) covering 8 weeks before the first origin.
    At a refit day the model is fitted on the 8 weeks ending at that origin; every origin then calls forward()
    on the 8 weeks ending at itself (state updated, parameters kept). Only rows with ds <= origin are read.
    A failed fit/forward or a non-finite forecast falls back to SN48 (rule R3, status 'fallback_sn48').
    """
    import time as _time
    df = pdf.assign(ds=pd.to_datetime(pdf['ds'])).sort_values('ds').reset_index(drop=True)
    x_raw, rescaled = input_values_np(df, min_present_share)
    x, imputed = impute_seasonal(x_raw)
    pos = {d: i for i, d in enumerate(df['ds'])}
    uid, level = df['unique_id'].iloc[0], int(df['level'].iloc[0])
    refit_days = set(pd.Timestamp(r) for r in refit_days)
    fitted, spec, out = {}, {}, []
    steps = pd.to_timedelta(np.arange(1, DA_H + 1) * 30, unit='min')
    for origin in sorted(pd.Timestamp(o) for o in origins):
        i = pos.get(origin)
        if i is None or i + 1 < LOCAL_WINDOW:
            raise ValueError(f'{uid}: no 8-week history before {origin}')
        sl = slice(i + 1 - LOCAL_WINDOW, i + 1)
        win = x[sl]
        flag_res, flag_imp = bool(rescaled[sl].any()), bool(imputed[sl].any())
        ds_out = origin + steps
        for name in models:
            t0 = _time.perf_counter()
            res, status, method = None, 'ok', 'statsforecast_analytic'
            try:
                if np.isnan(win).any():
                    raise ValueError('gap left after imputation')
                if origin in refit_days or name not in fitted:
                    fitted[name] = make_local_model(name).fit(win)
                    m_ = getattr(fitted[name], 'model_', None)
                    spec[name] = str(m_.get('method', '')) if isinstance(m_, dict) else ''
                res = fitted[name].forward(y=win, h=DA_H, level=[80, 95])
                if not np.all(np.isfinite(res['mean'])):
                    raise ValueError('non-finite forecast')
                if flag_imp:
                    status = 'imputed_inputs'
            except Exception as error:
                fitted.pop(name, None)
                res, why = None, f'{type(error).__name__}: {error}'[:120]
            cost = (_time.perf_counter() - t0) / DA_H
            if res is None:
                sn = win[-SLOTS_PER_DAY:]
                nan = np.full(DA_H, np.nan)
                res = {'mean': sn, 'lo-80': nan, 'hi-80': nan, 'lo-95': nan, 'hi-95': nan}
                status = 'fallback_sn48' if np.all(np.isfinite(sn)) else 'missing'
                method = 'error ' + why
            out.append(pd.DataFrame({
                'model': name, 'unique_id': uid, 'level': level, 'origin': origin.strftime('%Y-%m-%d %H:%M:%S'),
                'ds': ds_out.strftime('%Y-%m-%d %H:%M:%S'), 'h': np.arange(1, DA_H + 1), 'yhat': np.asarray(res['mean'], float),
                'lo80': np.asarray(res['lo-80'], float), 'hi80': np.asarray(res['hi-80'], float),
                'lo95': np.asarray(res['lo-95'], float), 'hi95': np.asarray(res['hi-95'], float),
                'interval_method': method,
                'status': status, 'inputs_rescaled': flag_res, 'cost_s': cost,
                'fitted_spec': spec.get(name, '') if res is not None and status != 'fallback_sn48' else ''}))
    res = pd.concat(out, ignore_index=True)
    for c in ('model', 'unique_id', 'origin', 'ds', 'interval_method', 'status', 'fitted_spec'):
        res[c] = res[c].astype(object)          # plain objects: Arrow-backed pandas strings break Spark's Arrow writer
    return res


LOCAL_OUT_SCHEMA = ('model string, unique_id string, level int, origin string, ds string, h int, yhat double, lo80 double, '
                    'hi80 double, lo95 double, hi95 double, interval_method string, status string, inputs_rescaled boolean, cost_s double, '
                    'fitted_spec string')


def to_store(local_sdf, run_id):
    """applyInPandas output -> forecast-store schema (+ cost_s = core-seconds per forecast row)."""
    return local_sdf.select(
        F.lit(run_id).alias('run_id'), F.lit('dayahead').alias('horizon_type'), 'model', F.lit('base').alias('reconciler'),
        F.col('level').cast('tinyint').alias('level'), 'unique_id', F.col('origin').cast('timestamp_ntz').alias('origin'),
        F.col('ds').cast('timestamp_ntz').alias('ds'), F.col('h').cast('smallint').alias('h'),
        *[F.col(c).cast('float').alias(c) for c in ('yhat', 'lo80', 'hi80', 'lo95', 'hi95')],
        'interval_method', 'status', F.col('origin').cast('timestamp_ntz').alias('info_max_ds'), 'inputs_rescaled',
        F.substring('origin', 1, 7).alias('origin_month'), F.col('cost_s').cast('float').alias('cost_s'), 'fitted_spec')


# ----------------------------------------------------------------------------- global GBM: day-ahead features (NB21)
ENGLAND_BANK_HOLIDAYS = ['2012-08-27', '2012-12-25', '2012-12-26', '2013-01-01', '2013-03-29', '2013-04-01', '2013-05-06',
                         '2013-05-27', '2013-08-26', '2013-12-25', '2013-12-26', '2014-01-01']
LAG_FEATURES = [f'lag{k}' for k in range(1, SWA_K + 1)]
GBM_FEATURES = LAG_FEATURES + ['sw_mean', 'sw_std', 'd1_mean', 'd1_max', 'd7_mean', 'slot_local', 'dow_local', 'is_weekend',
                               'is_holiday', 'is_xmas', 'h', 'level', 'log_n_households', 'tariff_code', 'acorn_code', 'mean_rel']
DATA_FEATURES = LAG_FEATURES + ['sw_mean', 'sw_std', 'd1_mean', 'd1_max', 'd7_mean']


def series_static(dims):
    """Per-series static inputs, the normaliser `norm` (series mean load) and the MASE scale (s48).

    Features and target are divided by norm, so every series lives around 1 and one model can share patterns across
    households and aggregates; the training weight norm/scale makes the MAE loss equal |y - yhat| / s48 (MASE48 numerator).
    """
    s = dims[['unique_id', 'level', 'n_households', 's48_mae', 'mean_load_scale', 'tariff', 'acorn_grp']].copy()
    s['scale'] = np.where(s['s48_mae'].fillna(0) > 0, s['s48_mae'], np.maximum(s['mean_load_scale'].fillna(0), 1e-3))
    s['log_n_households'] = np.log(s['n_households'].astype(float))
    s['tariff_code'] = s['tariff'].map({'Std': 0, 'ToU': 1}).fillna(2).astype(int)
    s['acorn_code'] = s['acorn_grp'].map({'Affluent': 0, 'Comfortable': 1, 'Adversity': 2, 'Other-U': 3}).fillna(4).astype(int)
    s['norm'] = np.where(s['mean_load_scale'].fillna(0) > 0, s['mean_load_scale'], s['scale'])
    s['mean_rel'] = s['norm'] / s['scale']
    s['weight'] = s['norm'] / s['scale']
    # D12: squared error on y/norm weighted by norm^2 is squared error in kWh, so household errors add up like the
    # aggregate's; scaled to mean 1 over households so min_child_weight keeps its meaning.
    l4 = s['level'] == 4
    s['weight_kwh'] = s['norm'] ** 2 / float((s.loc[l4, 'norm'] ** 2).mean() if l4.any() else (s['norm'] ** 2).mean())
    return s[['unique_id', 'scale', 'norm', 'weight', 'weight_kwh', 'log_n_households', 'tariff_code', 'acorn_code', 'mean_rel']]


def dayahead_features(spark, series, static_pdf, start, end, min_present_share, holidays=ENGLAND_BANK_HOLIDAYS):
    """One row per (series, target ds) with ds in (start, end]: label y/scale and day-ahead features.

    Origin = D 00:00 of the target's day (D = date(ds - 30 min)); every data feature reads ds <= origin:
    lag k = same slot k days earlier (k = 1..7), sw_* = mean/std of those 7 lags, d1_* = mean/max of day D-1,
    d7_mean = mean of the daily means D-7..D-1. Values are D8 inputs divided by the series mean load (norm), so one
    model serves households and aggregates. Calendar features use Europe/London time of ts_start.
    """
    lo = pd.Timestamp(start) - pd.Timedelta(days=SWA_K + 1)
    x, _ = input_value(min_present_share)
    st = F.broadcast(spark.createDataFrame(static_pdf))
    base = (series.filter((F.col('ds') > ntz(lo)) & (F.col('ds') <= ntz(end)))
            .select('unique_id', 'level', 'ds', 'y', x.alias('x'))
            .join(st, 'unique_id')
            .withColumn('xs', F.col('x') / F.col('norm'))
            .withColumn('day', F.to_date(F.col('ds') - F.expr('INTERVAL 30 MINUTES'))))
    dw = Window.partitionBy('unique_id').orderBy('day')
    daily = (base.groupBy('unique_id', 'day').agg(F.avg('xs').alias('dm'), F.max('xs').alias('dx'))
             .withColumn('d7_mean', F.avg('dm').over(dw.rowsBetween(-(SWA_K - 1), 0)))
             .select('unique_id', F.date_add('day', 1).alias('day'), F.col('dm').alias('d1_mean'), F.col('dx').alias('d1_max'), 'd7_mean'))
    w = Window.partitionBy('unique_id').orderBy('ds')
    for k in range(1, SWA_K + 1):
        base = base.withColumn(f'lag{k}', F.lag('xs', SLOTS_PER_DAY * k).over(w))
    lags = [F.col(c) for c in LAG_FEATURES]
    cnt = sum(c.isNotNull().cast('int') for c in lags)
    s1 = sum(F.coalesce(c, F.lit(0.0)) for c in lags)
    s2 = sum(F.coalesce(c, F.lit(0.0)) ** 2 for c in lags)
    local = F.from_utc_timestamp((F.col('ds') - F.expr('INTERVAL 30 MINUTES')).cast('timestamp'), 'Europe/London')
    ldate = F.to_date(local)
    out = (base.filter(F.col('ds') > ntz(start))
           .join(F.broadcast(daily), ['unique_id', 'day'], 'left')
           .withColumn('origin', F.col('day').cast('timestamp_ntz'))
           .withColumn('h', (F.expr('timestampdiff(MINUTE, origin, ds)') / 30).cast('int'))
           .withColumn('sw_mean', F.when(cnt > 0, s1 / cnt))
           .withColumn('sw_std', F.when(cnt > 1, F.sqrt(F.greatest(F.lit(0.0), (s2 - s1 * s1 / cnt) / (cnt - 1)))))
           .withColumn('slot_local', (F.hour(local) * 2 + F.floor(F.minute(local) / 30)).cast('int'))
           .withColumn('dow_local', F.dayofweek(local))
           .withColumn('is_weekend', F.dayofweek(local).isin(1, 7).cast('int'))
           .withColumn('is_holiday', F.date_format(ldate, 'yyyy-MM-dd').isin(list(holidays)).cast('int'))
           .withColumn('is_xmas', (((F.month(ldate) == 12) & (F.dayofmonth(ldate) >= 24)) | ((F.month(ldate) == 1) & (F.dayofmonth(ldate) == 1))).cast('int'))
           .withColumn('label', F.col('y') / F.col('norm')))
    return out.select('unique_id', F.col('level').cast('int').alias('level'), 'ds', 'origin', 'h', 'y', 'scale', 'norm', 'weight', 'weight_kwh', 'label',
                      *[F.col(c).cast('float').alias(c) for c in GBM_FEATURES if c not in ('h', 'level')])


def reference_features(hist, origin, scale, min_present_share):
    """pandas twin of dayahead_features() for ONE series and ONE origin, given only rows with ds <= origin."""
    if len(hist) and hist['ds'].max() > origin:
        raise ValueError('reference_features received data after the origin')
    h = hist.sort_values('ds').set_index('ds')
    xv, _ = input_values_np(h, min_present_share)
    xs = pd.Series(xv / scale, index=h.index)
    day = (xs.index - pd.Timedelta(minutes=30)).normalize()
    dm = xs.groupby(day).mean()
    dx = xs.groupby(day).max()
    d = origin.normalize()
    prev = [d - pd.Timedelta(days=k) for k in range(1, SWA_K + 1)]
    rows = []
    for step in range(1, DA_H + 1):
        ds = origin + pd.Timedelta(minutes=30 * step)
        lag = [xs.get(ds - pd.Timedelta(days=k), np.nan) for k in range(1, SWA_K + 1)]
        v = np.array(lag, dtype=float)
        ok = ~np.isnan(v)
        r = {'ds': ds, **{f'lag{k}': lag[k - 1] for k in range(1, SWA_K + 1)},
             'sw_mean': v[ok].mean() if ok.any() else np.nan, 'sw_std': v[ok].std(ddof=1) if ok.sum() > 1 else np.nan,
             'd1_mean': dm.get(prev[0], np.nan), 'd1_max': dx.get(prev[0], np.nan),
             'd7_mean': np.nanmean([dm.get(p, np.nan) for p in prev]) if any(not np.isnan(dm.get(p, np.nan)) for p in prev) else np.nan}
        rows.append(r)
    return pd.DataFrame(rows)


def assemble(df, features=GBM_FEATURES):
    from pyspark.ml.feature import VectorAssembler
    return VectorAssembler(inputCols=list(features), outputCol='features', handleInvalid='keep').transform(df)


def protect_jvm_from_oom():
    """Linux: make Spark's Python workers the OOM killer's first victims (oom_score_adj 1000; raising needs no privilege).

    Without this a SparkXGB worker that runs out of memory can get the JVM killed instead (Kaggle NB21 run 1: the whole
    Spark session died, so even the single-node fallback could not run). Forked workers inherit the daemon's value.
    """
    from pathlib import Path
    if not Path('/proc/self/oom_score_adj').exists():
        return {'status': 'not_linux'}
    import psutil
    marked, jvm = [], None
    for p in psutil.process_iter(['pid', 'cmdline']):
        cmd = ' '.join(p.info['cmdline'] or [])
        if 'pyspark.daemon' in cmd or 'pyspark.worker' in cmd:
            try:
                Path(f'/proc/{p.pid}/oom_score_adj').write_text('1000')
                marked.append(p.pid)
            except OSError:
                pass
        elif 'org.apache.spark' in cmd and 'java' in cmd:
            jvm = p.pid
            try:                                   # lowering needs CAP_SYS_RESOURCE; best effort
                Path(f'/proc/{p.pid}/oom_score_adj').write_text('-500')
            except OSError:
                pass
    read = lambda pid: Path(f'/proc/{pid}/oom_score_adj').read_text().strip() if pid else None
    return {'status': 'ok' if marked else 'no_python_daemon', 'workers_marked': len(marked), 'jvm_oom_score_adj': read(jvm)}


def jvm_alive(spark):
    try:
        spark.sparkContext._jvm.java.lang.System.currentTimeMillis()
        return True
    except Exception:
        return False


WORKER_DIED = ('exited unexpectedly', 'crashed', 'MemoryError', 'OutOfMemory', 'Killed', 'SIGKILL', 'killed')


def weight_column(weighted):
    """weighted=True -> 'weight' (D11a, |y - yhat|/s48), a string -> that column (e.g. 'weight_kwh', D12), falsy -> none."""
    return 'weight' if weighted is True else (weighted or None)


def fit_xgb(spark, train_df, params, num_workers, timeout_s, job, weighted=True):
    """SparkXGBRegressor.fit in a thread; a hang past timeout_s cancels the Spark job group (barrier stages can hang)."""
    import threading
    from xgboost.spark import SparkXGBRegressor
    wcol = weight_column(weighted)
    extra = {'weight_col': wcol} if wcol else {}
    est = SparkXGBRegressor(features_col='features', label_col='label', num_workers=num_workers, missing=float('nan'), **extra, **params)
    box = {}

    def run():
        try:
            spark.sparkContext.setJobGroup(job, f'xgboost fit num_workers={num_workers}', interruptOnCancel=True)
            box['model'] = est.fit(train_df)
        except BaseException as error:  # OOM in a Python worker, barrier failure, ...
            box['error'] = f'{type(error).__name__}: {str(error)[:300]}'

    t = threading.Thread(target=run, daemon=True)
    t.start()
    t.join(timeout_s)
    if t.is_alive():
        spark.sparkContext.cancelJobGroup(job)
        t.join(120)
        return None, f'timeout after {timeout_s} s (job group cancelled)'
    return box.get('model'), box.get('error', None if 'model' in box else 'fit thread ended without a result')


class LocalXGBModel:
    """Single-node booster with the same transform()/get_booster()/write() surface as a SparkXGB model.

    Inference stays distributed: the booster is serialised once and every Spark task predicts its partition.
    """

    def __init__(self, booster, features):
        self.booster, self.features = booster, list(features)

    def get_booster(self):
        return self.booster

    def transform(self, df):
        raw, feats = bytes(self.booster.save_raw('ubj')), self.features
        cols = [c for c in df.columns if c != 'features']
        schema = df.select(*cols).schema.add('prediction', 'double')

        def run(batches):
            import xgboost as xgb
            b = xgb.Booster()
            b.load_model(bytearray(raw))
            for pdf in batches:
                pdf['prediction'] = b.inplace_predict(pdf[feats].astype('float32').to_numpy()) if len(pdf) else np.zeros(0)
                yield pdf

        return df.select(*cols).mapInPandas(run, schema)

    def save(self, path):
        Path(str(path)).mkdir(parents=True, exist_ok=True)
        self.booster.save_model(str(Path(str(path)) / 'booster.ubj'))


def save_model(model, path):
    if isinstance(model, LocalXGBModel):
        model.save(path)
    else:
        model.write().overwrite().save(str(path))


def fit_xgb_local(train_df, params, nthread, path, features=GBM_FEATURES, batch_rows=2_000_000, weighted=True):
    """Design fallback (section 9): single-machine XGBoost reading the Spark-written Parquet in batches.

    QuantileDMatrix keeps only binned values (about 1 byte per feature value), so memory stays far below a pandas copy.
    """
    import pyarrow.dataset as pads
    import xgboost as xgb
    wcol = weight_column(weighted)
    cols = list(features) + ['label'] + ([wcol] if wcol else [])
    train_df.select(*cols).write.mode('overwrite').parquet(str(path))
    dset = pads.dataset(str(path), format='parquet')

    class Batches(xgb.DataIter):
        def __init__(self):
            self._it = None
            super().__init__()

        def reset(self):
            self._it = iter(dset.to_batches(columns=cols, batch_size=batch_rows))

        def next(self, input_data):
            if self._it is None:
                self.reset()
            b = next(self._it, None)
            if b is None:
                return 0
            pdf = b.to_pandas()
            input_data(data=pdf[list(features)].astype('float32').to_numpy(), label=pdf['label'].to_numpy(),
                       weight=pdf[wcol].to_numpy() if wcol else None)
            return 1

    dm = xgb.QuantileDMatrix(Batches(), max_bin=params.get('max_bin', 256), missing=np.nan)
    booster_params = {'objective': params['objective'], 'max_depth': params['max_depth'], 'eta': params['learning_rate'],
                      'min_child_weight': params['min_child_weight'], 'subsample': params['subsample'],
                      'colsample_bytree': params['colsample_bytree'], 'max_bin': params.get('max_bin', 256),
                      'lambda': params.get('reg_lambda', 1.0), 'tree_method': 'hist', 'seed': params.get('random_state', 0),
                      'nthread': nthread}
    booster = xgb.train(booster_params, dm, num_boost_round=params['n_estimators'])
    return LocalXGBModel(booster, features), dm.num_row()


# ----------------------------------------------------------------------------- multi-booster prediction (NB21b)
def predict_boosters(df, boosters, features, keep):
    """One pass over df: every booster in {name: model} predicts column `p_<name>` (normalised scale, before * norm).

    Works for SparkXGB models and LocalXGBModel alike (both expose get_booster(); feature order = training order).
    """
    raws = {n: bytes(m.get_booster().save_raw('ubj')) for n, m in boosters.items()}
    feats = list(features)
    sdf = df.select(*keep, *[c for c in feats if c not in keep])
    schema = sdf.select(*keep).schema
    for n in raws:
        schema = schema.add(f'p_{n}', 'double')

    def run(batches):
        import xgboost as xgb
        bs = {}
        for n, raw in raws.items():
            b = xgb.Booster()
            b.load_model(bytearray(raw))
            b.set_param({'nthread': 1})
            bs[n] = b
        for pdf in batches:
            res = pdf[list(keep)].copy()
            X = pdf[feats].astype('float32').to_numpy()
            for n, b in bs.items():
                res[f'p_{n}'] = b.inplace_predict(X, missing=np.nan) if len(pdf) else np.zeros(0)
            yield res

    return sdf.mapInPandas(run, schema)


# ----------------------------------------------------------------------------- intraday GBM features (NB21b)
ID_HORIZON = 4
ID_ORIGIN_FEATURES = ['o_x0', 'o_x1', 'o_x2', 'o_x3', 'o_m4', 'o_m48', 'o_d48', 'o_d48m4']
ID_TARGET_FEATURES = ['t_lag48', 't_lag336', 't_sw_mean', 't_sw_std']
ID_DATA_FEATURES = ID_ORIGIN_FEATURES + ID_TARGET_FEATURES
ID_FEATURES = ID_DATA_FEATURES + ['slot_local', 'dow_local', 'is_weekend', 'is_holiday', 'is_xmas', 'h', 'level',
                                  'log_n_households', 'tariff_code', 'acorn_code', 'mean_rel']
ID_STATIC = ['scale', 'norm', 'weight', 'weight_kwh', 'log_n_households', 'tariff_code', 'acorn_code', 'mean_rel']


def intraday_wide(spark, series, static_pdf, start, end, min_present_share, horizon=ID_HORIZON):
    """One row per (series, intraday origin o) with o in (start, end]: origin features plus, for h = 1..horizon, the
    target slot t = o + h (ds_h, y_h) and its target-side features.

    Origin side (values with ts_end <= o): x(o), x(o-1), x(o-2), x(o-3), mean of the last 4 and 48 slots ending at o,
    and today's offset from yesterday: x(o) - x(o-48) and mean(last 4) - mean(same 4 slots one day earlier) (D12).
    Target side for t = o + h: x(t-48), x(t-336), mean/std of x(t-48k), k = 1..7; all have ts_end <= t-48 <= o.
    x = D8 input value / series mean load (norm). Row offsets are slots because NB18 guarantees a gap-free grid.
    """
    lo = pd.Timestamp(start) - pd.Timedelta(days=SWA_K + 1)
    hi = pd.Timestamp(end) + pd.Timedelta(minutes=30 * horizon)
    x, _ = input_value(min_present_share)
    st = F.broadcast(spark.createDataFrame(static_pdf[['unique_id'] + ID_STATIC]))
    w = Window.partitionBy('unique_id').orderBy('ds')
    base = (series.filter((F.col('ds') > ntz(lo)) & (F.col('ds') <= ntz(hi)))
            .select('unique_id', 'level', 'ds', 'y', x.alias('x'))
            .join(st, 'unique_id')
            .withColumn('xs', F.col('x') / F.col('norm')))
    for k in range(1, SWA_K + 1):
        base = base.withColumn(f'_l{k}', F.lag('xs', SLOTS_PER_DAY * k).over(w))
    lc = [F.col(f'_l{k}') for k in range(1, SWA_K + 1)]
    cnt = sum(c.isNotNull().cast('int') for c in lc)
    s1 = sum(F.coalesce(c, F.lit(0.0)) for c in lc)
    s2 = sum(F.coalesce(c, F.lit(0.0)) ** 2 for c in lc)
    base = (base.withColumn('t_lag48', F.col('_l1')).withColumn('t_lag336', F.col(f'_l{SWA_K}'))
            .withColumn('t_sw_mean', F.when(cnt > 0, s1 / cnt))
            .withColumn('t_sw_std', F.when(cnt > 1, F.sqrt(F.greatest(F.lit(0.0), (s2 - s1 * s1 / cnt) / (cnt - 1)))))
            .drop(*[f'_l{k}' for k in range(1, SWA_K + 1)]))
    base = base.withColumn('_m4', F.avg('xs').over(w.rowsBetween(-3, 0)))
    origin_cols = [F.col('xs').alias('o_x0')] + [F.lag('xs', k).over(w).alias(f'o_x{k}') for k in (1, 2, 3)] + [
        F.col('_m4').alias('o_m4'),
        F.avg('xs').over(w.rowsBetween(-(SLOTS_PER_DAY - 1), 0)).alias('o_m48'),
        (F.col('xs') - F.lag('xs', SLOTS_PER_DAY).over(w)).alias('o_d48'),
        (F.col('_m4') - F.lag('_m4', SLOTS_PER_DAY).over(w)).alias('o_d48m4')]
    target_cols = []
    for k in range(1, horizon + 1):
        target_cols += [F.lead('ds', k).over(w).alias(f'ds_{k}'), F.lead('y', k).over(w).alias(f'y_{k}')]
        target_cols += [F.lead(c, k).over(w).alias(f'{c}_{k}') for c in ID_TARGET_FEATURES]
    wide = base.select('unique_id', 'level', F.col('ds').alias('o'), *ID_STATIC, *origin_cols, *target_cols)
    wide = wide.filter((F.col('o') > ntz(start)) & (F.col('o') <= ntz(end)))
    return wide.select('unique_id', F.col('level').cast('int').alias('level'), 'o', *ID_STATIC,
                       *[F.col(c).cast('float').alias(c) for c in ID_ORIGIN_FEATURES],
                       *[f'ds_{k}' for k in range(1, horizon + 1)], *[f'y_{k}' for k in range(1, horizon + 1)],
                       *[F.col(f'{c}_{k}').cast('float').alias(f'{c}_{k}') for k in range(1, horizon + 1) for c in ID_TARGET_FEATURES])


def intraday_explode(wide, horizon=ID_HORIZON, holidays=ENGLAND_BANK_HOLIDAYS):
    """Wide origin rows -> one row per (series, o, h): target ds, y, label = y/norm, calendar of ds, origin DAY."""
    arr = F.array(*[F.struct(F.lit(k).alias('h'), F.col(f'ds_{k}').alias('ds'), F.col(f'y_{k}').alias('y'),
                             *[F.col(f'{c}_{k}').alias(c) for c in ID_TARGET_FEATURES]) for k in range(1, horizon + 1)])
    keep = ['unique_id', 'level', 'o', *ID_STATIC, *ID_ORIGIN_FEATURES]
    t = wide.select(*keep, F.explode(arr).alias('e')).select(*keep, 'e.*')
    local = F.from_utc_timestamp((F.col('ds') - F.expr('INTERVAL 30 MINUTES')).cast('timestamp'), 'Europe/London')
    ldate = F.to_date(local)
    return (t.withColumn('slot_local', (F.hour(local) * 2 + F.floor(F.minute(local) / 30)).cast('int'))
            .withColumn('dow_local', F.dayofweek(local))
            .withColumn('is_weekend', F.dayofweek(local).isin(1, 7).cast('int'))
            .withColumn('is_holiday', F.date_format(ldate, 'yyyy-MM-dd').isin(list(holidays)).cast('int'))
            .withColumn('is_xmas', (((F.month(ldate) == 12) & (F.dayofmonth(ldate) >= 24))
                                    | ((F.month(ldate) == 1) & (F.dayofmonth(ldate) == 1))).cast('int'))
            .withColumn('origin', F.to_date('o').cast('timestamp_ntz'))       # eval key = origin DAY, as NB19 intraday
            .withColumn('label', F.col('y') / F.col('norm')))


def reference_intraday(hist, o, norm, min_present_share, horizon=ID_HORIZON):
    """pandas twin of the intraday data features for ONE series and ONE origin o, given only rows with ds <= o."""
    if len(hist) and hist['ds'].max() > o:
        raise ValueError('reference_intraday received data after the origin')
    h = hist.sort_values('ds').set_index('ds')
    xv, _ = input_values_np(h, min_present_share)
    xs = pd.Series(xv / norm, index=h.index)
    step = pd.Timedelta(minutes=30)
    get = lambda t: xs.get(t, np.nan)
    last = lambda n: np.array([get(o - step * j) for j in range(n)], dtype=float)
    m4, m48 = last(4), last(SLOTS_PER_DAY)
    day = pd.Timedelta(days=1)
    m4y = np.array([get(o - day - step * j) for j in range(4)], dtype=float)
    mean_ = lambda a: np.nanmean(a) if (~np.isnan(a)).any() else np.nan
    org = {'o_x0': get(o), 'o_x1': get(o - step), 'o_x2': get(o - 2 * step), 'o_x3': get(o - 3 * step),
           'o_m4': mean_(m4), 'o_m48': mean_(m48), 'o_d48': get(o) - get(o - day), 'o_d48m4': mean_(m4) - mean_(m4y)}
    rows = []
    for k in range(1, horizon + 1):
        t = o + step * k
        v = np.array([get(t - pd.Timedelta(days=d)) for d in range(1, SWA_K + 1)], dtype=float)
        ok = ~np.isnan(v)
        rows.append({'ds': t, 'h': k, **org, 't_lag48': v[0], 't_lag336': v[-1],
                     't_sw_mean': v[ok].mean() if ok.any() else np.nan, 't_sw_std': v[ok].std(ddof=1) if ok.sum() > 1 else np.nan})
    return pd.DataFrame(rows)


def intraday_eval_rows(pred, run_id, model_name, cal_s, pcol='yhat'):
    """Intraday prediction rows (unique_id, level, origin day, ds, h, y, pcol) -> input rows of aggregate_eval."""
    return (pred.join(cal_s.select('origin', 'window'), 'origin')
            .select(F.lit(run_id).alias('run_id'), F.lit('intraday').alias('horizon_type'), F.lit(model_name).alias('model'),
                    F.lit('base').alias('reconciler'), F.col('level').cast('tinyint').alias('level'), 'unique_id', 'origin', 'window',
                    'ds', F.col('h').cast('smallint').alias('h'), 'y', F.col(pcol).cast('float').alias('yhat'),
                    *[F.lit(None).cast('float').alias(c) for c in ('lo80', 'hi80', 'lo95', 'hi95')], F.lit('ok').alias('status')))


def gbm_forecasts(model, feat_df, run_id, model_name):
    """Predict on feature rows and map to the forecast-store schema; yhat = max(0, prediction) * norm."""
    pred = model.transform(assemble(feat_df))
    return pred.select(
        F.lit(run_id).alias('run_id'), F.lit('dayahead').alias('horizon_type'), F.lit(model_name).alias('model'),
        F.lit('base').alias('reconciler'), F.col('level').cast('tinyint').alias('level'), 'unique_id', 'origin', 'ds',
        F.col('h').cast('smallint').alias('h'), (F.greatest(F.col('prediction'), F.lit(0.0)) * F.col('norm')).cast('float').alias('yhat'),
        *[F.lit(None).cast('float').alias(c) for c in ('lo80', 'hi80', 'lo95', 'hi95')], F.lit(None).cast('string').alias('interval_method'),
        F.lit('ok').alias('status'), F.col('origin').alias('info_max_ds'), F.lit(False).alias('inputs_rescaled'),
        F.date_format('origin', 'yyyy-MM').alias('origin_month'))


def bottom_up(spark, fc_l4, hh, model_name):
    """Sum household forecasts to every ancestor (L3 feeder, L2, L1, Total): BU of a bottom-level model."""
    m = pd.concat([pd.DataFrame({'unique_id': hh['l4_id'], 'anc': hh[c], 'anc_level': lvl})
                   for c, lvl in (('l3_id', 3), ('l2_id', 2), ('l1_id', 1))] +
                  [pd.DataFrame({'unique_id': hh['l4_id'], 'anc': 'Total', 'anc_level': 0})], ignore_index=True)
    mp = F.broadcast(spark.createDataFrame(m))
    agg = (fc_l4.join(mp, 'unique_id').groupBy('anc', 'anc_level', 'origin', 'ds', 'h', 'origin_month', 'run_id')
           .agg(F.sum('yhat').alias('yhat'), F.count('*').alias('n_children'), F.max('info_max_ds').alias('info_max_ds')))
    return agg.select('run_id', F.lit('dayahead').alias('horizon_type'), F.lit(model_name).alias('model'), F.lit('base').alias('reconciler'),
                      F.col('anc_level').cast('tinyint').alias('level'), F.col('anc').alias('unique_id'), 'origin', 'ds', 'h',
                      F.col('yhat').cast('float').alias('yhat'), *[F.lit(None).cast('float').alias(c) for c in ('lo80', 'hi80', 'lo95', 'hi95')],
                      F.lit(None).cast('string').alias('interval_method'), F.lit('ok').alias('status'), 'info_max_ds',
                      F.lit(False).alias('inputs_rescaled'), 'origin_month', 'n_children')


# ----------------------------------------------------------------------------- reconciliation (NB23, numpy)
RECONCILERS = ('BU', 'TD', 'MinT-ols', 'MinT-wls', 'MinT-wlsvar', 'MinT-shrink')


def hierarchy_arrays(dims, hh):
    """Series order (aggregates by level, then households), aggregation matrix C (n_agg x n_bottom, CSR 0/1),
    parent index of every series (-1 for Total) and the level of every series."""
    import scipy.sparse as sp
    agg = dims[dims['level'] < 4].sort_values(['level', 'unique_id'])['unique_id'].tolist()
    bot = dims[dims['level'] == 4].sort_values('unique_id')['unique_id'].tolist()
    order = agg + bot
    pos = {u: i for i, u in enumerate(order)}
    total = dims.loc[dims['level'] == 0, 'unique_id'].iloc[0]
    rows, cols = [], []
    b = np.array([pos[u] - len(agg) for u in hh['l4_id']])
    for col in ('l3_id', 'l2_id', 'l1_id'):
        rows.append(np.array([pos[u] for u in hh[col]]))
        cols.append(b)
    rows.append(np.full(len(hh), pos[total]))
    cols.append(b)
    C = sp.csr_matrix((np.ones(sum(len(r) for r in rows)), (np.concatenate(rows), np.concatenate(cols))), shape=(len(agg), len(bot)))
    d = dims.set_index('unique_id').loc[order]
    parent = np.array([pos[p] if isinstance(p, str) and p in pos else -1 for p in d['parent_id']])
    return order, C, parent, d['level'].to_numpy()


def mint_general(yhat, C, d, lam=1.0, X=None):
    """MinT on one origin without an n x n matrix.

    yhat (n x H, aggregates first), W = lam*diag(d) + (1-lam)*X'X/T. With U' = [I | -C] (U'S = 0) and J = [0 | I]:
    b = yhat_b - (J W U)(U' W U)^-1 (yhat_a - C yhat_b); returns S b. U'WU is only n_agg x n_agg.
    """
    na = C.shape[0]
    ya, yb = yhat[:na], yhat[na:]
    da, db = d[:na], d[na:]
    CT = C.T.tocsr()
    JWU = -lam * (CT.multiply(db[:, None])).toarray()                       # m x na
    UWU = lam * (np.diag(da) + (C.multiply(db[None, :])).dot(CT).toarray())
    if X is not None and lam < 1.0:
        T = X.shape[0]
        XU = X[:, :na] - (C @ X[:, na:].T).T                                # T x na
        JWU += (1.0 - lam) / T * (X[:, na:].T @ XU)
        UWU += (1.0 - lam) / T * (XU.T @ XU)
    b = yb - JWU @ np.linalg.solve(UWU, ya - C @ yb)
    return np.vstack([C @ b, b])


def shrink_lambda(X):
    """Schafer-Strimmer target-diagonal shrinkage intensity of the uncentred covariance X'X/T (as hts shrink.estim),
    computed from the T x T Gram matrix of the standardised residuals: O(T^2 n), never n x n."""
    T = X.shape[0]
    s = (X * X).mean(axis=0)
    keep = s > 0
    Z = X[:, keep] / np.sqrt(s[keep])
    G = Z @ Z.T                                                            # T x T
    col2 = (Z * Z).sum(axis=0)                                             # = T for every kept column
    frob = float((G * G).sum())
    off_r2 = (frob - float((col2 ** 2).sum())) / T ** 2                    # sum_{i != j} corr_ij^2
    row = (Z * Z).sum(axis=1)
    sum_w2 = float((row ** 2).sum() - (Z ** 4).sum())                      # sum_{i != j} sum_t z_ti^2 z_tj^2
    sum_v = (sum_w2 - (frob - float((col2 ** 2).sum())) / T) / (T * (T - 1))
    lam = sum_v / off_r2 if off_r2 > 0 else 1.0
    return float(min(max(lam, 0.0), 1.0)), s


def top_down_fp(yhat, parent, level):
    """Top-down with forecast proportions, level by level: child = parent_reconciled * yhat_child / sum(yhat_siblings)."""
    rec = np.full_like(yhat, np.nan)
    rec[level == 0] = yhat[level == 0]
    for lvl in range(1, int(level.max()) + 1):
        idx = np.flatnonzero(level == lvl)
        p = parent[idx]
        sums = np.zeros((len(yhat), yhat.shape[1]))
        np.add.at(sums, p, yhat[idx])
        cnt = np.bincount(p, minlength=len(yhat)).astype(float)
        share = np.where(sums[p] > 0, yhat[idx] / np.where(sums[p] > 0, sums[p], 1.0), 1.0 / cnt[p][:, None])
        rec[idx] = rec[p] * share
    return rec


def reconcile_origin(yhat, C, parent, level, n_households, X=None, min_rows=48 * 7):
    """All reconcilers for one origin. X = residual rows (T x n) of the same base model at earlier origins, or None.
    Returns {name: (n x H array, status)}; variance-based methods fall back to MinT-wls when X has < min_rows rows."""
    na = C.shape[0]
    out = {'BU': (np.vstack([C @ yhat[na:], yhat[na:]]), 'ok'), 'TD': (None, 'ok')}
    td = top_down_fp(yhat, parent, level)
    out['TD'] = (np.vstack([C @ td[na:], td[na:]]), 'ok')
    n = len(yhat)
    out['MinT-ols'] = (mint_general(yhat, C, np.ones(n)), 'ok')
    wls = mint_general(yhat, C, n_households.astype(float))
    out['MinT-wls'] = (wls, 'ok')
    if X is None or X.shape[0] < min_rows:
        out['MinT-wlsvar'] = (wls, 'fallback_wls_struct')
        out['MinT-shrink'] = (wls, 'fallback_wls_struct')
        return out, np.nan
    lam, s = shrink_lambda(X)
    floor = max(float(s[s > 0].mean()) * 1e-9, 1e-12) if (s > 0).any() else 1e-12
    s = np.maximum(s, floor)
    out['MinT-wlsvar'] = (mint_general(yhat, C, s), 'ok')
    out['MinT-shrink'] = (mint_general(yhat, C, s, lam=lam, X=X), 'ok')
    return out, lam


# ----------------------------------------------------------------------------- reference implementation (tests)
def reference_dayahead(hist, origin, min_present_share):
    """Plain pandas SN48/SN336/SWA7 for one series and one origin, given ONLY rows with ds <= origin.

    Used by the equivalence test: matching the Spark store proves those forecasts used no value after the origin.
    """
    if len(hist) and hist['ds'].max() > origin:
        raise ValueError('reference_dayahead received data after the origin')
    h = hist.set_index('ds').sort_index()
    xv, _ = input_values_np(h, min_present_share)
    x = pd.Series(xv, index=h.index)
    rows = []
    for step in range(1, DA_H + 1):
        ds = origin + pd.Timedelta(minutes=30 * step)
        lags = [x.get(ds - pd.Timedelta(days=k), np.nan) for k in range(1, SWA_K + 1)]
        have = [not np.isnan(v) for v in lags]
        cnt = sum(have)
        swa = (sum(v if hv else 0.0 for v, hv in zip(lags, have)) / cnt) if cnt else np.nan
        x1, x7 = lags[0], lags[SWA_K - 1]
        sn48 = (x1, 'ok') if have[0] else (x7, 'fallback_sn336') if have[-1] else (swa, 'fallback_swa7') if cnt else (np.nan, 'missing')
        sn336 = (x7, 'ok') if have[-1] else (x1, 'fallback_sn48') if have[0] else (swa, 'fallback_swa7') if cnt else (np.nan, 'missing')
        swa7 = (swa, 'ok' if cnt == SWA_K else f'partial_{cnt}of{SWA_K}' if cnt else 'missing')
        for model, (v, status) in (('SN48', sn48), ('SN336', sn336), ('SWA7', swa7)):
            rows.append({'origin': origin, 'ds': ds, 'h': step, 'model': model, 'yhat_ref': np.float32(v), 'status_ref': status})
    return pd.DataFrame(rows)

# =============================================================================== NB25 JOB_CODE (sha256 0508cee72f10be3ab6815fd66bcf1647f0666c9a4c42b5466ce9c63454a08ee6)
import json, os, sys, time, traceback
from pathlib import Path


def _join(base, name):
    return str(base).rstrip("/") + "/" + name

import json, os, sys, time, traceback
from functools import reduce
from pathlib import Path


def load_booster(path):
    """Saved EVAL-refit model of NB21/NB21b: a SparkXGB model directory, or booster.ubj of the single-node fallback."""
    import xgboost as xgb
    p = Path(path)
    if (p / 'booster.ubj').is_file():
        b = xgb.Booster()
        b.load_model(str(p / 'booster.ubj'))
        return b
    # xgboost.spark saves the booster JSON cut into 4 MiB chunks, one chunk per text line (saveAsTextFile), and its loader
    # joins the lines with ''. Doing the same here needs no SparkContext and rebuilds the identical booster.
    parts = sorted((p / 'model').glob('part-*'))
    text = ''.join(line for x in parts for line in x.read_text(encoding='utf-8').splitlines())
    if not text:
        raise FileNotFoundError(f'no booster under {p}')
    b = xgb.Booster()
    b.load_model(bytearray(text.encode('utf-8')))
    return b


class BoosterRef:
    def __init__(self, booster):
        self._b = booster

    def get_booster(self):
        return self._b


def one_origin_cal(D):
    c = pd.DataFrame({'origin': [pd.Timestamp(D)], 'window': ['EVAL']})
    c['origin_month'] = c['origin'].dt.strftime('%Y-%m')
    return c


def _stage(times, name, action):
    t0 = time.perf_counter()
    r = action()
    times[name] = time.perf_counter() - t0
    return r


def _long(df, models):
    parts = [df.select(F.lit(m).alias('model'), 'unique_id', F.col('level').cast('int').alias('level'), 'origin', 'ds',
                       F.col('h').cast('int').alias('h'), (F.greatest(F.col(f'p_{m}'), F.lit(0.0)) * F.col('norm')).cast('float').alias('yhat'))
             for m in models]
    return reduce(lambda a, b: a.unionByName(b), parts)


KEEP = ['unique_id', 'level', 'origin', 'ds', 'h', 'norm']


def j6_full(spark, J, boosters, work):
    """J6 'tomorrow': features -> GBM scoring -> baselines -> BU + final system -> MinT for one origin, all series."""
    D = pd.Timestamp(J['origin'])
    D1 = D + pd.Timedelta(days=1)
    mps = J['input_min_present_share']
    times = {}
    w = lambda name: _join(work, name)
    series = spark.read.parquet(J['series_path'])
    dims = pd.read_parquet(J['dims_path'])
    hh = pd.read_parquet(J['hh_path'])
    static = series_static(dims)
    feat = dayahead_features(spark, series, static, D, D1, mps)
    _stage(times, 'S1_features', lambda: feat.write.mode('overwrite').parquet(w('feat')))
    feat = spark.read.parquet(w('feat'))
    pa = predict_boosters(feat.filter(F.col('level') < 4), {'GBM_agg': BoosterRef(boosters['GBM_agg'])}, GBM_FEATURES, KEEP)
    pl = predict_boosters(feat.filter(F.col('level') == 4), {m: BoosterRef(boosters[m]) for m in ('GBM_L4', 'GBM_L4_kwh')},
                          GBM_FEATURES, KEEP)
    gbm = _long(pa, ['GBM_agg']).unionByName(_long(pl, ['GBM_L4', 'GBM_L4_kwh']))
    _stage(times, 'S2_gbm_score', lambda: gbm.write.mode('overwrite').parquet(w('gbm')))
    cal1 = one_origin_cal(D)
    bl = (dayahead_baselines(series, cal1, calendar_sdf(spark, cal1), J['run_id'], mps, ('SN48', 'SN336', 'SWA7'))
          .select('model', 'unique_id', F.col('level').cast('int').alias('level'), 'origin', 'ds', F.col('h').cast('int').alias('h'), 'yhat'))
    _stage(times, 'S3_baselines', lambda: bl.write.mode('overwrite').parquet(w('baselines')))

    def s4():
        g = spark.read.parquet(w('gbm'))
        kwh = g.filter(F.col('model') == 'GBM_L4_kwh').select(
            'unique_id', 'origin', 'ds', 'h', 'yhat', F.lit(J['run_id']).alias('run_id'),
            F.date_format('origin', 'yyyy-MM').alias('origin_month'), F.col('origin').alias('info_max_ds'))
        bu = bottom_up(spark, kwh, hh, 'GBM_L4_kwh_BU').select('model', 'unique_id', F.col('level').cast('int').alias('level'), 'origin',
                                                              'ds', F.col('h').cast('int').alias('h'), 'yhat')
        cands = g.unionByName(spark.read.parquet(w('baselines'))).unionByName(bu)
        cands.write.mode('overwrite').parquet(w('cands'))
        c = spark.read.parquet(w('cands'))
        sel = pd.read_parquet(J['selection_path'])[['unique_id', 'chosen_model']].rename(columns={'chosen_model': 'model'}).astype(object)
        c.join(F.broadcast(spark.createDataFrame(sel)), ['unique_id', 'model']).write.mode('overwrite').parquet(w('final'))
        c.filter(((F.col('model') == 'GBM_agg') & (F.col('level') < 4)) | ((F.col('model') == 'GBM_L4_kwh') & (F.col('level') == 4))
                 ).write.mode('overwrite').parquet(w('rb_gbm'))
    _stage(times, 'S4_bu_assemble', s4)

    def s5():
        order, C, parent, level = hierarchy_arrays(dims, hh)
        NS = len(order)
        sid = pd.Series(np.arange(NS), index=order)
        prev = [D - pd.Timedelta(days=k) for k in range(J['resid_origins'], 0, -1)]
        months = sorted({p.strftime('%Y-%m') for p in prev})

        def hist(path, model, cond):
            return (spark.read.parquet(path).filter((F.col('horizon_type') == 'dayahead') & (F.col('model') == model)
                                                    & F.col('origin_month').isin(months) & (F.col('origin') >= ntz(prev[0]))
                                                    & (F.col('origin') <= ntz(prev[-1])) & cond)
                    .select('unique_id', 'origin', 'ds', 'h', 'yhat'))
        hf = (hist(J['store21_forecasts'], 'GBM_agg', F.col('level').cast('int') < 4)
              .unionByName(hist(J['store21b_forecasts'], 'GBM_L4_kwh', F.col('level').cast('int') == 4)))
        act = series.filter((F.col('ds') > ntz(prev[0])) & (F.col('ds') <= ntz(D))).select('unique_id', 'ds', 'y')
        hp = hf.join(act, ['unique_id', 'ds'], 'left').toPandas()
        oi = (pd.to_datetime(hp['origin']) - prev[0]).dt.days.to_numpy()
        si = sid.reindex(hp['unique_id']).to_numpy()
        hi = hp['h'].to_numpy().astype(int) - 1
        Yh = np.full((len(prev), NS, DA_H), np.nan)
        Y = np.full((len(prev), NS, DA_H), np.nan)
        Yh[oi, si, hi] = hp['yhat'].to_numpy(float)
        Y[oi, si, hi] = hp['y'].to_numpy(float)
        R = (Y - Yh).transpose(0, 2, 1).reshape(-1, NS)
        R = R[~np.isnan(R).any(axis=1)]
        X = R if len(R) else None
        today = spark.read.parquet(w('rb_gbm')).select('unique_id', 'h', 'yhat').toPandas()
        yh = np.full((NS, DA_H), np.nan)
        yh[sid.reindex(today['unique_id']).to_numpy(), today['h'].to_numpy().astype(int) - 1] = today['yhat'].to_numpy(float)
        missing = int(np.isnan(yh).sum())
        nhh = dims.set_index('unique_id').loc[order, 'n_households'].to_numpy()
        res, lam = reconcile_origin(np.nan_to_num(yh), C, parent, level, nhh, X=X, min_rows=DA_H * J['resid_min_origins'])
        P, status = res['MinT-shrink']
        pd.DataFrame({'unique_id': np.repeat(np.array(order, dtype=object), DA_H), 'level': np.repeat(level.astype(int), DA_H),
                      'h': np.tile(np.arange(1, DA_H + 1), NS), 'yhat': P.ravel(), 'status': status}).to_parquet(w('mint.parquet'), index=False)
        return {'lam': float(lam), 'resid_rows': 0 if X is None else int(len(X)), 'missing_today': missing, 'status': status}
    info = _stage(times, 'S5_reconcile', s5)
    return {'times': times, 'n_series': int(len(dims)), 'n_forecasts': int(len(dims) * DA_H), **info}


def j6_l4(spark, J, boosters, work, n):
    """Household pipeline for size-up / weak scaling: features + GBM_L4 scoring for the first n households of a fixed order."""
    D = pd.Timestamp(J['origin'])
    times = {}
    w = lambda name: _join(work, name)
    sub = pd.read_parquet(J['subsets_path'])
    ids = sub.loc[sub['n'] == n, 'unique_id'].astype(object)
    keep_ids = F.broadcast(spark.createDataFrame(pd.DataFrame({'unique_id': ids})))
    series = spark.read.parquet(J['series_path']).filter(F.col('level') == 4).join(keep_ids, 'unique_id')
    dims = pd.read_parquet(J['dims_path'])
    static = series_static(dims)
    static = static[static['unique_id'].isin(set(ids))]
    feat = dayahead_features(spark, series, static, D, D + pd.Timedelta(days=1), J['input_min_present_share'])
    _stage(times, 'S1_features', lambda: feat.write.mode('overwrite').parquet(w('feat')))
    feat = spark.read.parquet(w('feat'))
    p = predict_boosters(feat, {'GBM_L4': BoosterRef(boosters['GBM_L4'])}, GBM_FEATURES, KEEP)
    _stage(times, 'S2_gbm_score', lambda: _long(p, ['GBM_L4']).write.mode('overwrite').parquet(w('gbm')))
    return {'times': times, 'n_series': int(len(ids)), 'n_forecasts': int(len(ids) * DA_H)}


def j2_input_pandas(J):
    D = pd.Timestamp(J['origin'])
    try:
        df = pd.read_parquet(J['series_path'], filters=[('level', 'in', [0, 1, 2, 3])])
    except Exception:
        df = pd.read_parquet(J['series_path'], filters=[('level', 'in', ['0', '1', '2', '3'])])
    df['level'] = df['level'].astype(int)
    df['ds'] = pd.to_datetime(df['ds'])
    return df[(df['ds'] > D - pd.Timedelta(days=J['local_history_days'])) & (df['ds'] <= D)]


def j2_local(spark, J, work):
    """J2: AutoETS_ZZA fitted fresh at D on the aggregates, one task per series (applyInPandas)."""
    D = pd.Timestamp(J['origin'])
    lo = D - pd.Timedelta(days=J['local_history_days'])
    mps = J['input_min_present_share']
    times = {}
    s = (spark.read.parquet(J['series_path']).filter((F.col('level').cast('int') <= 3) & (F.col('ds') > ntz(lo)) & (F.col('ds') <= ntz(D)))
         .select('unique_id', F.col('level').cast('int').alias('level'), 'ds', 'y', 'n_meters', 'n_expected', 'is_masked', 'is_complete'))
    fn = lambda pdf: local_forecasts(pdf, [D], [D], tuple(J['local_models']), mps)
    out = s.groupBy('unique_id').applyInPandas(fn, LOCAL_OUT_SCHEMA)
    _stage(times, 'S_local_fit', lambda: out.write.mode('overwrite').parquet(str(Path(work) / 'local')))
    n = int(s.select('unique_id').distinct().count())
    return {'times': times, 'n_series': n, 'n_forecasts': n * DA_H * len(J['local_models'])}


def j2_pandas(J, work):
    """Secondary baseline (Hoefler rule 1): the same fits in a plain pandas loop on the driver, no Spark."""
    D = pd.Timestamp(J['origin'])
    times = {}
    df = j2_input_pandas(J)

    def run():
        outs = [local_forecasts(g, [D], [D], tuple(J['local_models']), J['input_min_present_share'])
                for _, g in df.groupby('unique_id', sort=True)]
        pd.concat(outs, ignore_index=True).to_parquet(str(Path(work) / 'local_pandas.parquet'), index=False)
        return len(outs)
    n = _stage(times, 'S_local_fit', run)
    return {'times': times, 'n_series': int(n), 'n_forecasts': int(n) * DA_H * len(J['local_models'])}


def rank_ci(x):
    """Non-parametric CI95 of the median by ranks (Hoefler & Belli); None when n is too small (lower rank < 1)."""
    x = np.sort(np.asarray(x, float))
    n = len(x)
    lo = int(np.floor((n - 1.96 * np.sqrt(n)) / 2))
    hi = int(np.ceil(1 + (n + 1.96 * np.sqrt(n)) / 2))
    if lo < 1 or hi > n:
        return None
    return float(x[lo - 1]), float(x[hi - 1])


def run_config(J, C):
    """One measurement configuration: own SparkSession, 1 warm-up + repetitions until CI +/-5%, max reps or budget."""
    res = {'config': C, 'reps': [], 'warmup': None, 'error': None}
    t_start = time.perf_counter()
    spark = None
    try:
        if C['job'] == 'J2_pandas':
            once, clear = (lambda: j2_pandas(J, C['work'])), (lambda: None)
        else:
            from pyspark.sql import SparkSession
            spark = (SparkSession.builder.master(C['master']).appName(C['name'])
                     .config('spark.driver.memory', J['driver_memory'])
                     .config('spark.sql.shuffle.partitions', str(C['partitions']))
                     .config('spark.sql.adaptive.coalescePartitions.enabled', 'false')
                     .config('spark.sql.execution.arrow.pyspark.enabled', 'true')
                     .config('spark.python.worker.reuse', 'true')
                     .config('spark.sql.session.timeZone', 'UTC')
                     .config('spark.sql.sources.partitionColumnTypeInference.enabled', 'false')
                     .config('spark.sql.autoBroadcastJoinThreshold', str(64 * 1024 * 1024))
                     .config('spark.eventLog.enabled', 'true')
                     .config('spark.eventLog.dir', C['eventlog_uri'])
                     .config('spark.local.dir', C['local_dir'])
                     .getOrCreate())
            spark.sparkContext.setLogLevel('ERROR')
            res['boot_s'] = time.perf_counter() - t_start
            t0 = time.perf_counter()
            boosters = {m: load_booster(p) for m, p in J['models'].items()} if C['job'] in ('J6', 'J6_L4') else {}
            res['model_load_s'] = time.perf_counter() - t0
            jobs = {'J6': lambda: j6_full(spark, J, boosters, C['work']),
                    'J6_L4': lambda: j6_l4(spark, J, boosters, C['work'], C['n']),
                    'J2': lambda: j2_local(spark, J, C['work'])}
            once, clear = jobs[C['job']], spark.catalog.clearCache
        for i in range(1 + C['max_reps']):
            clear()
            t0 = time.perf_counter()
            info = once()
            rec = {'rep': i, 'wall_s': time.perf_counter() - t0, 'cold': i == 0, 'stages': info.pop('times'), 'info': info}
            if i == 0:
                res['warmup'] = rec
                continue
            res['reps'].append(rec)
            walls = [r['wall_s'] for r in res['reps']]
            if len(walls) >= C['min_reps']:
                ci, med = rank_ci(walls), float(np.median(walls))
                if ci is not None and ci[0] >= 0.95 * med and ci[1] <= 1.05 * med:
                    res['stop'] = 'ci_within_5pct'
                    break
                if time.perf_counter() - t_start > C['budget_s']:
                    res['stop'] = 'budget'
                    break
        res.setdefault('stop', 'max_reps')
    except Exception:
        res['error'] = traceback.format_exc()[-4000:]
    finally:
        if spark is not None:
            spark.stop()
    res['total_s'] = time.perf_counter() - t_start
    return res


# =============================================================================== NB30 wrapper (protocol P2, D21)
import argparse, hashlib, platform, shutil, subprocess, tempfile

NB30_META = {'build_commit': 'fc1cd41140af9eb29925bcd3fa40fd01f9d12e0e',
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
