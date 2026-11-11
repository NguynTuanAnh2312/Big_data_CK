"""Live replay demo (local): python -m stream.replay --days 7 --every 10   (run from v2_app/, needs pyspark)

A writer thread publishes one simulated day of actuals every --every seconds into stream_in/; the streaming monitor scores each
new file within its 10-second trigger and appends to monitor/. Ctrl+C stops both.
"""
import argparse
import shutil
import threading
import time
from pathlib import Path

import pandas as pd
from pyspark.sql import SparkSession

from stream.monitor import start, write_day

HERE = Path(__file__).resolve().parents[1]


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument('--serve', default=str(HERE / 'serve'))
    ap.add_argument('--work', default=str(HERE / '.stream_work'))
    ap.add_argument('--days', type=int, default=7)
    ap.add_argument('--every', type=float, default=10.0)
    a = ap.parse_args()
    work = Path(a.work)
    shutil.rmtree(work, ignore_errors=True)
    spark = SparkSession.builder.master('local[2]').config('spark.sql.session.timeZone', 'UTC').getOrCreate()
    actuals = pd.read_parquet(Path(a.serve) / 'agg_actuals.parquet')
    days = sorted(pd.read_parquet(Path(a.serve) / 'agg_forecasts.parquet', columns=['origin'])['origin'].unique())[:a.days]
    write_day(work / 'stream_in', days[0], actuals)
    q = start(spark, a.serve, work / 'stream_in', work / 'monitor', work / 'checkpoint', trigger='10 seconds')

    def writer():
        for d in days[1:]:
            time.sleep(a.every)
            print('replay: published', pd.Timestamp(d).date(), flush=True)
            write_day(work / 'stream_in', d, actuals)

    threading.Thread(target=writer, daemon=True).start()
    try:
        while q.isActive:
            time.sleep(5)
            p = q.lastProgress
            if p:
                print('batch', p['batchId'], 'rows', p['numInputRows'], 'ms', p['durationMs'].get('triggerExecution'), flush=True)
    except KeyboardInterrupt:
        q.stop()


if __name__ == '__main__':
    main()
