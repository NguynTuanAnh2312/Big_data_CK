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
