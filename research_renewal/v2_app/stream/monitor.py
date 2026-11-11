"""Streaming monitor (design section 8, optional): replay one simulated day of actuals per file and score it against the
day-ahead forecasts of the serve extract with Spark Structured Streaming.

The file source (readStream.parquet + maxFilesPerTrigger = 1) is fault tolerant through its checkpoint: a restarted query
continues with the files it has not committed. Every micro-batch is scored in foreachBatch:
  monitor/daily_series  one row per (series, origin day): n, sae, say, sse, n_above_p90, n_below_p10
  monitor/alerts        every half hour whose actual exceeds the forecast P90 (hi80)
  monitor/rolling       7-day pooled nMAE per series, as of the day just scored
"""
from pathlib import Path

import pandas as pd
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType, StringType, StructField, StructType, TimestampNTZType

STREAM_SCHEMA = StructType([StructField('unique_id', StringType()), StructField('ds', TimestampNTZType()), StructField('y', DoubleType())])


def write_day(stream_in, day, actuals):
    """Writer side of the replay: the actuals of one day (ds in (day, day + 1]) become one Parquet file."""
    d = pd.Timestamp(day)
    part = actuals[(actuals['ds'] > d) & (actuals['ds'] <= d + pd.Timedelta(days=1))][['unique_id', 'ds', 'y']]
    Path(stream_in).mkdir(parents=True, exist_ok=True)
    tmp = Path(stream_in) / f'.day={d:%Y-%m-%d}.parquet.tmp'
    part.astype({'unique_id': object}).to_parquet(tmp, index=False, coerce_timestamps='us', allow_truncated_timestamps=True)
    tmp.rename(Path(stream_in) / f'day={d:%Y-%m-%d}.parquet')      # atomic publish: the source never sees a half-written file
    return len(part)


def make_scorer(spark, serve, monitor, variant='final', rolling_days=7):
    fc = (spark.read.parquet(str(Path(serve) / 'agg_forecasts.parquet')).filter(F.col('variant') == variant)
          .select('unique_id', 'origin', 'ds', 'yhat', 'lo80', 'hi80').cache())
    monitor = Path(monitor)

    def score(batch, batch_id):
        j = (batch.join(fc, ['unique_id', 'ds'])
             .filter(F.col('y').isNotNull() & F.col('yhat').isNotNull())
             .withColumn('e', F.col('y') - F.col('yhat')))
        daily = (j.groupBy('unique_id', 'origin')
                 .agg(F.count('*').alias('n'), F.sum(F.abs('e')).alias('sae'), F.sum(F.abs('y')).alias('say'), F.sum(F.col('e') ** 2).alias('sse'),
                      F.sum((F.col('y') > F.col('hi80')).cast('int')).alias('n_above_p90'),
                      F.sum((F.col('y') < F.col('lo80')).cast('int')).alias('n_below_p10'))
                 .withColumn('batch_id', F.lit(batch_id)))
        daily.write.mode('append').parquet(str(monitor / 'daily_series'))
        (j.filter(F.col('y') > F.col('hi80')).select('unique_id', 'origin', 'ds', 'y', 'yhat', 'hi80', F.lit(batch_id).alias('batch_id'))
         .write.mode('append').parquet(str(monitor / 'alerts')))
        hist = spark.read.parquet(str(monitor / 'daily_series'))
        last = hist.agg(F.max('origin')).first()[0]
        lo = pd.Timestamp(last) - pd.Timedelta(days=rolling_days - 1)
        (hist.filter(F.col('origin') >= F.lit(lo.to_pydatetime()).cast('timestamp_ntz'))
         .groupBy('unique_id').agg((F.sum('sae') / F.sum('say')).alias('nmae_rolling'), F.countDistinct('origin').alias('days'))
         .withColumn('as_of', F.lit(pd.Timestamp(last).to_pydatetime()).cast('timestamp_ntz')).withColumn('batch_id', F.lit(batch_id))
         .write.mode('append').parquet(str(monitor / 'rolling')))

    return score, fc


def start(spark, serve, stream_in, monitor, checkpoint, trigger='availableNow', variant='final'):
    """trigger: 'availableNow' (reproducible: process every file present, then stop) or e.g. '10 seconds' (live)."""
    score, _ = make_scorer(spark, serve, monitor, variant)
    reader = spark.readStream.schema(STREAM_SCHEMA).option('maxFilesPerTrigger', 1).parquet(str(stream_in))
    writer = reader.writeStream.foreachBatch(score).option('checkpointLocation', str(checkpoint))
    writer = writer.trigger(availableNow=True) if trigger == 'availableNow' else writer.trigger(processingTime=trigger)
    return writer.start()
