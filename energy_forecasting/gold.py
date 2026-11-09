"""Rebuild Gold from accepted RAW→Silver output; preserve historical feature code."""
from pathlib import Path
from datetime import datetime,timedelta,timezone
from functools import reduce
import sys,os,time,json,hashlib,zipfile,traceback,platform,threading,shutil,gc,io,math
import numpy as np
import pandas as pd
LIMITS=['Full Silver→Gold rebuild/comparison includes historical TEST dates; no model fitting, forecasts or TEST performance metrics.','Source UTC convention is inherited; original clock/DST semantics remain separate.','Historical build_gold_chunk code is preserved verbatim; physical Parquet layout may differ.','Target/lag/keys/calendar integers checked exactly; rolling moments and sine/cosine use locked atol1e-10,rtol1e-9; maximum differences are saved.','Attrition: first336 observed rows per meter versus later targets lacking contiguous336-step history on the validated half-hour grid.','Build wall includes bounded caching, feature generation, writes and per-chunk quality/ledger. Input fingerprints and canonical comparison are separate. One execution, not repeated ETL benchmark.','03A proof and physical file hashes checked; a fresh03A run can provide its own unchanged-worker proof archive.','Generated Gold is retained outside evidence ZIP; inputs read-only. Cache creation and clean-environment/final release remain separate.']
def require(ok,msg):
 if not ok:raise ValueError(msg)
def sha(p):
 h=hashlib.sha256()
 with Path(p).open('rb') as f:
  for b in iter(lambda:f.read(8*1024*1024),b''):h.update(b)
 return h.hexdigest()
def dump(p,x):Path(p).write_text(json.dumps(x,ensure_ascii=False,indent=2,allow_nan=False),encoding='utf-8')
def utc(value):
 d=datetime.fromisoformat(str(value).replace('Z','+00:00'))
 return d.replace(tzinfo=timezone.utc) if d.tzinfo is None else d.astimezone(timezone.utc)
def boundaries(start,end):
 a=int(utc(start).timestamp());b=int(utc(end).timestamp());return ((a+int((b-a)*.70))//1800)*1800,((a+int((b-a)*(.70+.15)))//1800)*1800

def make_plan(start,end):
 first=utc(start);stop=utc(end)+timedelta(minutes=30);cursor=first;out=[]
 while cursor<stop:
  nxt=min(cursor+timedelta(days=14),stop);out.append({'chunk_id':len(out),'history_start':max(first,cursor-timedelta(days=7)).isoformat(),'target_start':cursor.isoformat(),'target_end':nxt.isoformat()});cursor=nxt
 return out

def ranked_meters(ids):
 ordered=sorted(ids,key=lambda m:(hashlib.sha256(('energy-project-seed-42|'+m).encode()).hexdigest(),m));return [{'meter_id':m,'meter_rank':i,'meter_batch':(i-1)//100} for i,m in enumerate(ordered,1)]
def attrition_rows(source_counts,gold_counts,seen,chunk_id):
 order={'train':0,'validation':1,'test':2};gold={(int(r['meter_rank']),r['split']):int(r['n']) for r in gold_counts};source={(int(r['meter_rank']),r['split']) for r in source_counts};require(set(gold)<=source,'Gold group absent in source targets');out=[]
 for r in sorted(source_counts,key=lambda r:(r['meter_rank'],order[r['split']])):
  rank=int(r['meter_rank']);n=int(r['n']);before=seen.get(rank,0);warm=min(n,max(336-before,0));g=gold.get((rank,r['split']),0);gap=n-warm-g;require(gap>=0,'Gold violates first336 warmup conservation');out.append({'chunk_id':chunk_id,'meter_rank':rank,'split':r['split'],'silver_target_rows':n,'first336_observed_excluded':warm,'noncontiguous336_excluded':gap,'gold_rows':g});seen[rank]=before+n
 return out

def read_proof(path,known):
 path=Path(path);payload={}
 if path.is_file():
  with zipfile.ZipFile(path) as z:
   roots=[n[:-len('summary.json')] for n in z.namelist() if n.endswith('/summary.json')];require(len(roots)==1,'Ambiguous03A evidence archive');prefix=roots[0]
   for f in json.loads(z.read(prefix+'MANIFEST.json'))['files']:
    b=z.read(prefix+f['path']);require(len(b)==f['bytes'] and hashlib.sha256(b).hexdigest()==f['sha256'],'03A payload hash mismatch');payload[f['path']]=b
  source={'path':str(path),'sha256':sha(path)}
 else:
  require((path/'MANIFEST.json').is_file(),'Missing03A evidence MANIFEST')
  for f in json.loads((path/'MANIFEST.json').read_text(encoding='utf-8'))['files']:
   p=(path/f['path']).resolve();require(p.is_relative_to(path.resolve()),'Unsafe03A manifest path');b=p.read_bytes();require(len(b)==f['bytes'] and hashlib.sha256(b).hexdigest()==f['sha256'],'03A extracted payload hash mismatch');payload[f['path']]=b
  source={'path':str(path),'manifest_sha256':sha(path/'MANIFEST.json')}
 s=json.loads(payload['summary.json']);require(s['status']=='PASS_03A_RAW_SILVER_REBUILD' and s['matched_months']==28 and s['logical_value_mismatches']==0,'03A proof not accepted full rebuild');require(hashlib.sha256(payload['raw_silver_worker.py']).hexdigest()==known['worker_sha256'],'Different03A worker; review required')
 profiles=pd.read_csv(io.BytesIO(payload['per_meter_profile.csv'])).to_dict('records');generated=pd.read_csv(io.BytesIO(payload['generated_silver_fingerprints.csv'])).to_dict('records');canonical=pd.read_csv(io.BytesIO(payload['canonical_silver_fingerprints.csv'])).to_dict('records');require(sorted(canonical,key=lambda r:r['path'])==sorted(known['canonical_files'],key=lambda r:r['path']),'03A canonical Silver snapshot changed');require(s['observed']==known['summary']['observed'],'03A logical summary differs');require(len(profiles)==5561 and len({r['meter_id'] for r in profiles})==5561,'03A profile incomplete');require(sum(r['rows'] for r in profiles)==167811461 and sum(r['rows_in_file'] for r in generated)==167811461,'03A counts do not close')
 return {'run_id':Path(s['generated_silver_path']).parents[1].name.removesuffix('_DATA'),'summary':s,'profiles':profiles,'generated_files':generated,'source_evidence':source}
def resolve_silver(config,known):
 if config['silver_root'].strip():candidates=[Path(config['silver_root'])]
 else:
  p=Path(known['summary']['generated_silver_path']);candidates=[p] if p.is_dir() else []
  if not candidates:
   for root in ['/kaggle/working','/kaggle/input']:
    for base,dirs,files in os.walk(root):
     dirs[:]=[d for d in dirs if d not in {'forecast_30m_chunked','cache_v1','halfhourly_dataset','.git'}]
     if '_PIPELINE_SUCCESS.json' in files and Path(base).name=='halfhourly':candidates.append(Path(base))
 require(bool(candidates),'Add Input03A Notebook Output after Save Version with *_DATA/silver/halfhourly. Evidence ZIP alone has no Silver Parquet.')
 require(len(candidates)==1,'Multiple rebuilt Silver copies; set silver_root: '+repr([str(p) for p in candidates]));silver=candidates[0];marker=json.loads((silver/'_PIPELINE_SUCCESS.json').read_text(encoding='utf-8'));require(marker['status']=='ACCEPTED_REBUILD' and marker['canonical_logical_parity'] is True,'Silver marker not accepted')
 if config['silver_evidence'].strip():proof=read_proof(config['silver_evidence'],known)
 elif marker['evidence_run']==known['run_id']:proof={'run_id':known['run_id'],'summary':known['summary'],'profiles':known['profiles'],'generated_files':known['generated_files'],'source_evidence':{'embedded_accepted_zip':known['source_zip'],'sha256':known['source_zip_sha256']}}
 else:
  parent=silver.parents[2];archive=parent/(marker['evidence_run']+'_EVIDENCE.zip');directory=parent/marker['evidence_run'];proof=read_proof(archive if archive.is_file() else directory,known)
 require(marker['evidence_run']==proof['run_id'],'Silver marker/proof run mismatch');return silver,proof

def reference_fixture(times,y):
 seconds=np.asarray(times,dtype='int64');y=np.asarray(y,dtype='float64');p=np.arange(336,len(y));gap=np.r_[0,np.cumsum(np.diff(seconds)!=1800)];p=p[gap[p]==gap[p-336]];h=np.stack([y[i-336:i] for i in p]) if len(p) else np.empty((0,336));last=h[:,-48:];dt=pd.DatetimeIndex(pd.to_datetime(seconds[p],unit='s',utc=True));slot=dt.hour.to_numpy()*2+dt.minute.to_numpy()//30;dow=dt.dayofweek.to_numpy();month=dt.month.to_numpy()-1
 f=np.column_stack([last[:,-1],last[:,-2],last[:,0],h[:,0],last[:,-6:].mean(axis=1),last.mean(axis=1),last.std(axis=1,ddof=1),np.sin(2*np.pi*slot/48),np.cos(2*np.pi*slot/48),np.sin(2*np.pi*dow/7),np.cos(2*np.pi*dow/7),np.sin(2*np.pi*month/12),np.cos(2*np.pi*month/12),(dow>=5).astype(float)])
 return p,f

HALF_HOUR_SECONDS = 1800
THREE_HOURS_SECONDS = 6 * HALF_HOUR_SECONDS
ONE_DAY_SECONDS = 48 * HALF_HOUR_SECONDS
ONE_WEEK_SECONDS = 336 * HALF_HOUR_SECONDS

FEATURE_COLUMNS = [
    "lag_1",
    "lag_2",
    "lag_48",
    "lag_336",
    "rolling_mean_6",
    "rolling_mean_48",
    "rolling_std_48",
    "slot_sin",
    "slot_cos",
    "dow_sin",
    "dow_cos",
    "month_sin",
    "month_cos",
    "is_weekend",
]

def build_gold_chunk(source_df, target_start, target_end):
    # Partition by meter for time-series windows.
    base = (
        source_df
        .repartition("meter_id")
        .withColumn(
            "_ts_epoch",
            F.col("timestamp").cast("long")
        )
    )

    order_window = (
        Window
        .partitionBy("meter_id")
        .orderBy("timestamp")
    )

    range_window_3h = (
        Window
        .partitionBy("meter_id")
        .orderBy("_ts_epoch")
        .rangeBetween(
            -THREE_HOURS_SECONDS,
            -HALF_HOUR_SECONDS
        )
    )

    range_window_24h = (
        Window
        .partitionBy("meter_id")
        .orderBy("_ts_epoch")
        .rangeBetween(
            -ONE_DAY_SECONDS,
            -HALF_HOUR_SECONDS
        )
    )

    x = (
        base
        .withColumn("_v1", F.lag("energy_kwh", 1).over(order_window))
        .withColumn("_t1", F.lag("timestamp", 1).over(order_window))

        .withColumn("_v2", F.lag("energy_kwh", 2).over(order_window))
        .withColumn("_t2", F.lag("timestamp", 2).over(order_window))

        .withColumn("_v48", F.lag("energy_kwh", 48).over(order_window))
        .withColumn("_t48", F.lag("timestamp", 48).over(order_window))

        .withColumn("_v336", F.lag("energy_kwh", 336).over(order_window))
        .withColumn("_t336", F.lag("timestamp", 336).over(order_window))

        .withColumn(
            "lag_1",
            F.when(
                F.col("_ts_epoch") - F.col("_t1").cast("long")
                == HALF_HOUR_SECONDS,
                F.col("_v1")
            )
        )

        .withColumn(
            "lag_2",
            F.when(
                F.col("_ts_epoch") - F.col("_t2").cast("long")
                == 2 * HALF_HOUR_SECONDS,
                F.col("_v2")
            )
        )

        .withColumn(
            "lag_48",
            F.when(
                F.col("_ts_epoch") - F.col("_t48").cast("long")
                == ONE_DAY_SECONDS,
                F.col("_v48")
            )
        )

        .withColumn(
            "lag_336",
            F.when(
                F.col("_ts_epoch") - F.col("_t336").cast("long")
                == ONE_WEEK_SECONDS,
                F.col("_v336")
            )
        )

        .withColumn(
            "rolling_mean_6",
            F.avg("energy_kwh").over(range_window_3h)
        )

        .withColumn(
            "rolling_mean_48",
            F.avg("energy_kwh").over(range_window_24h)
        )

        .withColumn(
            "rolling_std_48",
            F.stddev_samp("energy_kwh").over(range_window_24h)
        )

        .withColumn(
            "slot_30m",
            (
                F.hour("timestamp") * 2
                + F.when(
                    F.minute("timestamp") >= 30,
                    1
                ).otherwise(0)
            ).cast("int")
        )

        .withColumn(
            "day_of_week",
            F.pmod(
                F.dayofweek("timestamp") + F.lit(5),
                F.lit(7)
            ).cast("int")
        )

        .withColumn(
            "is_weekend",
            F.when(
                F.col("day_of_week") >= 5,
                1.0
            ).otherwise(0.0)
        )

        .withColumn(
            "month_feature",
            F.month("timestamp").cast("int")
        )

        .withColumn(
            "slot_sin",
            F.sin(
                2 * math.pi
                * F.col("slot_30m")
                / F.lit(48.0)
            )
        )
        .withColumn(
            "slot_cos",
            F.cos(
                2 * math.pi
                * F.col("slot_30m")
                / F.lit(48.0)
            )
        )

        .withColumn(
            "dow_sin",
            F.sin(
                2 * math.pi
                * F.col("day_of_week")
                / F.lit(7.0)
            )
        )
        .withColumn(
            "dow_cos",
            F.cos(
                2 * math.pi
                * F.col("day_of_week")
                / F.lit(7.0)
            )
        )

        .withColumn(
            "month_sin",
            F.sin(
                2 * math.pi
                * (F.col("month_feature") - 1)
                / F.lit(12.0)
            )
        )
        .withColumn(
            "month_cos",
            F.cos(
                2 * math.pi
                * (F.col("month_feature") - 1)
                / F.lit(12.0)
            )
        )
    )

    # Historical rows exist only for context.
    # Output only target timestamps for this chunk.
    target_only = (
        x
        .filter(
            (F.col("timestamp") >= F.lit(target_start))
            & (F.col("timestamp") < F.lit(target_end))
        )

        .filter(
            F.col("lag_1").isNotNull()
            & F.col("lag_2").isNotNull()
            & F.col("lag_48").isNotNull()
            & F.col("lag_336").isNotNull()
            & F.col("rolling_mean_6").isNotNull()
            & F.col("rolling_mean_48").isNotNull()
            & F.col("rolling_std_48").isNotNull()
        )

        .withColumnRenamed("timestamp", "target_timestamp")
        .withColumnRenamed("energy_kwh", "target")

        .withColumn(
            "split",
            F.when(
                F.col("target_timestamp").cast("long")
                <= train_end_epoch,
                F.lit("train")
            )
            .when(
                F.col("target_timestamp").cast("long")
                <= valid_end_epoch,
                F.lit("validation")
            )
            .otherwise(F.lit("test"))
        )
    )

    return target_only.select(
        "meter_id",
        "meter_rank",
        "meter_batch",
        "target_timestamp",
        "target",

        "lag_1",
        "lag_2",
        "lag_48",
        "lag_336",

        "rolling_mean_6",
        "rolling_mean_48",
        "rolling_std_48",

        "slot_30m",
        "day_of_week",
        "is_weekend",
        "month_feature",

        "slot_sin",
        "slot_cos",
        "dow_sin",
        "dow_cos",
        "month_sin",
        "month_cos",

        "split"
    )

COMPARE_COLUMNS=['meter_id','meter_rank','meter_batch','target_timestamp','target']+FEATURE_COLUMNS+['slot_30m','day_of_week','month_feature','split']
APPROX_COLUMNS=['rolling_mean_6','rolling_mean_48','rolling_std_48','slot_sin','slot_cos','dow_sin','dow_cos','month_sin','month_cos']
def technical_check(spark):
 from pyspark.sql import types as T
 t0=int(utc('2013-01-01T00:00:00Z').timestamp());alltimes=t0+np.arange(1000)*1800;keep=np.arange(1000)!=500;times=alltimes[keep];values=(.25+(np.arange(1000)%17)*.03)[keep];schema=T.StructType([T.StructField('meter_id',T.StringType()),T.StructField('timestamp',T.TimestampType()),T.StructField('energy_kwh',T.DoubleType()),T.StructField('meter_rank',T.LongType()),T.StructField('meter_batch',T.LongType())]);source=spark.createDataFrame([('TECHNICAL',datetime.fromtimestamp(int(t),timezone.utc),float(v),1,0) for t,v in zip(times,values)],schema);expected,features=reference_fixture(times,values)
 def verify(rows):
  rows=sorted(rows,key=lambda r:r['target_timestamp']);got=np.array([int(r['target_timestamp'].timestamp()) for r in rows]);require(np.array_equal(got,times[expected]),'Technical Gold keys mismatch');require(np.allclose(np.array([[r[k] for k in FEATURE_COLUMNS] for r in rows]),features,atol=1e-10,rtol=1e-9),'Technical Gold feature mismatch')
 start=utc('2013-01-01T00:00:00Z');stop=datetime.fromtimestamp(int(times[-1])+1800,timezone.utc);verify(build_gold_chunk(source,start,stop).collect());rows=[]
 for c in make_plan(start.isoformat(),datetime.fromtimestamp(int(times[-1]),timezone.utc).isoformat()):
  a,b,h=utc(c['target_start']),utc(c['target_end']),utc(c['history_start']);part=source.filter((F.col('timestamp')>=F.lit(h))&(F.col('timestamp')<F.lit(b)));rows.extend(build_gold_chunk(part,a,b).collect())
 verify(rows);return {'status':'PASS_TECHNICAL_FIXTURE_ONLY','observations':len(times),'expected_gold_rows':len(expected),'checks':['lag/rolling/calendar match independent NumPy','gap rejection','14-day chunk plus7-day overlap equivalence'],'scope':'Synthetic technical data, not London model metrics'}
def main(config,metadata,out):
 global F,Window,train_end_epoch,valid_end_epoch
 out=Path(out);out.mkdir(parents=True,exist_ok=False);start=time.perf_counter();checks=[];progress=[];ledger=[];parity=[];silver_files=[];gold_files=[];generated_files=[];spark=None;timer=None;active=None;summary={'status':'RUNNING','historical_test_dates_processed':True,'test_model_predictions_computed':False,'limits':LIMITS};data_root=out.parent/(out.name+'_DATA');gold_path=data_root/'gold'/'forecast_30m_chunked'
 def check(name,ok,detail=''):
  checks.append({'check':name,'status':'PASS' if ok else 'FAIL','detail':str(detail)});print(checks[-1],flush=True);require(ok,name+': '+str(detail))
 def budget():require(time.perf_counter()-start<config['wall_limit_seconds']-180,'Build time budget exhausted; partial Gold retained, not complete')
 try:
  import pyarrow,pyarrow.parquet as pq,psutil,pyspark
  from pyspark.sql import SparkSession,functions as SF,Window as SW
  from pyspark import StorageLevel
  F,Window=SF,SW;check('LOCKED_CONFIG',config['cores']==4 and config['chunk_days']==14 and config['history_days']==7 and config['shuffle_partitions']==32 and config['output_partitions']==24 and config['comparison_atol']==1e-10 and config['comparison_rtol']==1e-9 and config['wall_limit_seconds']==36000)
  check('CPU_RAM_JAVA_DISK',os.cpu_count()>=4 and psutil.virtual_memory().total>=12*2**30 and shutil.which('java') is not None and shutil.disk_usage(out.parent).free>=12*2**30,'4CPUs,12GiBRAM,Java,12GiB free')
  dump(out/'config.json',config);dump(out/'source_metadata.json',metadata);(out/'gold_worker.py').write_bytes(Path(__file__).read_bytes());dump(out/'environment.json',{'python':sys.version,'numpy':np.__version__,'pandas':pd.__version__,'pyarrow':pyarrow.__version__,'pyspark':pyspark.__version__,'psutil':psutil.__version__,'platform':platform.platform(),'cpu_logical':os.cpu_count(),'ram_total_bytes':psutil.virtual_memory().total})
  silver,proof=resolve_silver(config,metadata['accepted_03a']);canonical=Path(config['canonical_gold_root']);check('CANONICAL_GOLD_PRESENT',canonical.is_dir(),str(canonical));dump(out/'silver_proof.json',{'run_id':proof['run_id'],'source_evidence':proof['source_evidence'],'observed':proof['summary']['observed']});dump(out/'resolved_inputs.json',{'rebuilt_silver':str(silver),'canonical_gold':str(canonical),'generated_gold':str(gold_path)})
  t=time.perf_counter();actual_silver={p.relative_to(silver).as_posix() for p in silver.rglob('*.parquet')};require(actual_silver=={r['path'] for r in proof['generated_files']},'Silver file set differs from accepted03A proof')
  for r in proof['generated_files']:
   budget();p=silver/r['path'];require(p.resolve().is_relative_to(silver.resolve()) and p.stat().st_size==r['bytes'] and sha(p)==r['sha256'],'Rebuilt Silver physical hash differs from03A');require(pq.ParquetFile(p).metadata.num_rows==r['rows_in_file'],'Silver footer row mismatch');silver_files.append(r)
  expected_gold=metadata['gold_footer_records'];require({p.relative_to(canonical).as_posix() for p in canonical.rglob('*.parquet')}=={r['relative_path'] for r in expected_gold},'Canonical Gold file set changed');pinned={r['relative_path']:r['sha256'] for r in metadata['pinned_development_gold_hashes']}
  for r in expected_gold:
   budget();p=canonical/r['relative_path'];require(p.resolve().is_relative_to(canonical.resolve()) and p.stat().st_size==r['bytes'],'Canonical Gold size/path mismatch');digest=sha(p);require(r['relative_path'] not in pinned or digest==pinned[r['relative_path']],'Development Gold payload changed');require(pq.ParquetFile(p).metadata.num_rows==r['rows'],'Canonical Gold footer rows differ');gold_files.append({**r,'sha256':digest})
  summary['input_fingerprint_seconds']=time.perf_counter()-t;check('INPUT_FINGERPRINTS',sum(r['rows_in_file'] for r in silver_files)==167811461 and sum(r['rows'] for r in gold_files)==158779533,{'silver_files':len(silver_files),'gold_files':len(gold_files)})
  observed=proof['summary']['observed'];train_end_epoch,valid_end_epoch=boundaries(observed['min_timestamp'],observed['max_timestamp']);check('SPLIT_BOUNDARIES',(train_end_epoch,valid_end_epoch)==(int(utc('2013-06-24T17:00:00Z').timestamp()),int(utc('2013-10-26T20:30:00Z').timestamp())))
  plan=make_plan(observed['min_timestamp'],observed['max_timestamp']);check('60_CHUNKS',len(plan)==60);dump(out/'chunk_plan.json',plan);dump(out/'split_config.json',{'train_end_timestamp':datetime.fromtimestamp(train_end_epoch,timezone.utc).isoformat(),'validation_end_timestamp':datetime.fromtimestamp(valid_end_epoch,timezone.utc).isoformat(),'method':'chronological_elapsed_time70/15/15,floor30min'})
  ranks=ranked_meters([r['meter_id'] for r in proof['profiles']]);require(ranks==sorted(metadata['expected_meter_ranks'],key=lambda r:r['meter_rank']),'Meter SHA256 ranking differs from canonical Gold');pd.DataFrame(ranks).to_csv(out/'meter_rank_manifest.csv',index=False)
  t=time.perf_counter();spark=(SparkSession.builder.appName('EnergyForecasting-Silver-Gold').master('local[4]').config('spark.driver.memory','4g').config('spark.sql.shuffle.partitions','32').config('spark.sql.session.timeZone','UTC').config('spark.sql.adaptive.enabled','true').config('spark.sql.adaptive.coalescePartitions.enabled','true').config('spark.sql.parquet.compression.codec','snappy').config('spark.ui.enabled','false').getOrCreate());spark.sparkContext.setLogLevel('ERROR');summary['spark_startup_seconds']=time.perf_counter()-t
  check('SPARK_CONFIG',spark.sparkContext.master=='local[4]' and spark.conf.get('spark.sql.session.timeZone')=='UTC');dump(out/'spark_config.json',{'spark':spark.version,'master':spark.sparkContext.master,'timezone':spark.conf.get('spark.sql.session.timeZone'),'shuffle_partitions':spark.conf.get('spark.sql.shuffle.partitions'),'output_partitions':24,'adaptive':spark.conf.get('spark.sql.adaptive.enabled')})
  t=time.perf_counter();dump(out/'technical_preflight.json',technical_check(spark));summary['technical_fixture_seconds']=time.perf_counter()-t;timer=threading.Timer(max(1,config['wall_limit_seconds']-(time.perf_counter()-start)-60),lambda:spark.sparkContext.cancelAllJobs());timer.daemon=True;timer.start();data_root.mkdir(exist_ok=False)
  mapping=F.broadcast(spark.createDataFrame([(r['meter_id'],r['meter_rank'],r['meter_batch']) for r in ranks],'meter_id string,meter_rank long,meter_batch long'));base=spark.read.parquet(str(silver));seen={};build_start=time.perf_counter()
  for c in plan:
   budget();t=time.perf_counter();a,b,h=utc(c['target_start']),utc(c['target_end']),utc(c['history_start']);pairs=[];cursor=h.replace(day=1,hour=0,minute=0,second=0,microsecond=0)
   while cursor<b:
    pairs.append((cursor.year,cursor.month));cursor=cursor.replace(year=cursor.year+1,month=1) if cursor.month==12 else cursor.replace(month=cursor.month+1)
   part=reduce(lambda x,y:x|y,[(F.col('year')==y)&(F.col('month')==m) for y,m in pairs]);active=base.filter(part).filter((F.col('timestamp')>=F.lit(h))&(F.col('timestamp')<F.lit(b))).join(mapping,'meter_id','inner').persist(StorageLevel.DISK_ONLY)
   targets=active.filter((F.col('timestamp')>=F.lit(a))&(F.col('timestamp')<F.lit(b))).withColumn('split',F.when(F.col('timestamp').cast('long')<=train_end_epoch,'train').when(F.col('timestamp').cast('long')<=valid_end_epoch,'validation').otherwise('test'));source_counts=[{'meter_rank':int(r['meter_rank']),'split':r['split'],'n':int(r['count'])} for r in targets.groupBy('meter_rank','split').count().collect()]
   dest=gold_path/('chunk_id='+str(c['chunk_id']).zfill(3));twrite=time.perf_counter();build_gold_chunk(active,a,b).repartition(24,'split','meter_batch').write.mode('errorifexists').partitionBy('split','meter_batch').parquet(str(dest));write_seconds=time.perf_counter()-twrite
   persisted=spark.read.option('basePath',str(gold_path)).parquet(str(dest));bad=F.lit(False)
   for k in ['target']+FEATURE_COLUMNS:bad=bad|F.col(k).isNull()|F.isnan(k)|(F.abs(F.col(k))==F.lit(float('inf')))
   stats=persisted.groupBy('meter_rank','split').agg(F.count('*').alias('n'),F.sum(F.when(bad,1).otherwise(0)).alias('invalid'),F.min('target_timestamp').cast('long').alias('first_epoch'),F.max('target_timestamp').cast('long').alias('last_epoch')).collect();require(all(r['invalid']==0 and r['first_epoch']>=int(a.timestamp()) and r['last_epoch']<int(b.timestamp()) for r in stats),'Invalid Gold value or target outside chunk')
   gs=[{'meter_rank':int(r['meter_rank']),'split':r['split'],'n':int(r['n'])} for r in stats];ledger.extend(attrition_rows(source_counts,gs,seen,c['chunk_id']));active.unpersist(blocking=True);active=None;progress.append({'chunk_id':c['chunk_id'],'silver_target_rows':sum(r['n'] for r in source_counts),'gold_rows':sum(r['n'] for r in gs),'feature_write_seconds':write_seconds,'chunk_wall_including_qc_seconds':time.perf_counter()-t});pd.DataFrame(progress).to_csv(out/'chunk_progress.csv',index=False);pd.DataFrame(ledger).to_csv(out/'attrition_by_meter_chunk_split.csv',index=False);print('BUILT',c['chunk_id']+1,'/60',progress[-1],flush=True);gc.collect()
  summary['silver_to_gold_wall_seconds_with_quality_and_write']=time.perf_counter()-build_start;by_id={r['meter_id']:int(r['rows']) for r in proof['profiles']};require(all(seen.get(r['meter_rank'],0)==by_id[r['meter_id']] for r in ranks),'Source target coverage differs by meter');ld=pd.DataFrame(ledger);attr=ld.groupby('split')[['silver_target_rows','first336_observed_excluded','noncontiguous336_excluded','gold_rows']].sum().reset_index();attr.to_csv(out/'attrition_summary.csv',index=False);require((ld.silver_target_rows==ld.first336_observed_excluded+ld.noncontiguous336_excluded+ld.gold_rows).all(),'Attrition ledger does not close');require(int(ld.first336_observed_excluded.sum())==sum(min(336,r['rows']) for r in proof['profiles']),'Global warmup count differs from03A profiles');check('BUILD_TOTALS',int(ld.silver_target_rows.sum())==167811461 and int(ld.gold_rows.sum())==158779533 and len(progress)==60)

  t=time.perf_counter()
  for c in plan:
   budget();begin=time.perf_counter();cid=c['chunk_id'];refs=[r for r in gold_files if int(r['chunk_id'])==cid];require(bool(refs),'Canonical Gold chunk missing');left=spark.read.option('basePath',str(canonical)).parquet(*[str(canonical/r['relative_path']) for r in refs]).select(*COMPARE_COLUMNS).withColumn('_canonical',F.lit(1)).alias('s');right=spark.read.option('basePath',str(gold_path)).parquet(str(gold_path/('chunk_id='+str(cid).zfill(3)))).select(*COMPARE_COLUMNS).withColumn('_rebuilt',F.lit(1)).alias('r');join=left.join(right,(F.col('s.meter_id')==F.col('r.meter_id'))&(F.col('s.target_timestamp')==F.col('r.target_timestamp')),'full_outer');same=F.col('s._canonical').isNotNull()&F.col('r._rebuilt').isNotNull()
   for k in COMPARE_COLUMNS:
    x,y=F.col('s.'+k),F.col('r.'+k)
    if k in APPROX_COLUMNS:
     finite=x.isNotNull()&y.isNotNull()&(~F.isnan(x))&(~F.isnan(y))&(F.abs(x)!=F.lit(float('inf')))&(F.abs(y)!=F.lit(float('inf')));condition=finite&(F.abs(x-y)<=F.lit(1e-10)+F.lit(1e-9)*F.abs(x))
    else:condition=x.eqNullSafe(y)
    same=same&condition
   row=join.agg(F.count('*').alias('joined_rows'),F.sum(F.when(~same,1).otherwise(0)).alias('mismatch_rows'),*[F.max(F.abs(F.col('s.'+k)-F.col('r.'+k))).alias('max_abs_'+k) for k in ['target']+FEATURE_COLUMNS]).first().asDict();expected_rows=sum(r['rows'] for r in refs);check('CHUNK_PARITY_'+str(cid),int(row['joined_rows'])==expected_rows and int(row['mismatch_rows'])==0,{'rows':int(row['joined_rows']),'mismatches':int(row['mismatch_rows'])});parity.append({'chunk_id':cid,**row,'comparison_seconds':time.perf_counter()-begin});pd.DataFrame(parity).to_csv(out/'canonical_chunk_parity.csv',index=False)
  summary['canonical_comparison_seconds']=time.perf_counter()-t
  for p in sorted(gold_path.rglob('*.parquet')):
   budget();pf=pq.ParquetFile(p);generated_files.append({'relative_path':p.relative_to(gold_path).as_posix(),'rows':pf.metadata.num_rows,'bytes':p.stat().st_size,'sha256':sha(p)})
  check('ALL60_CHUNKS_PARITY',len(parity)==60 and sum(r['joined_rows'] for r in parity)==158779533 and all(r['mismatch_rows']==0 for r in parity));summary.update(status='PASS_03B_SILVER_GOLD_REBUILD',silver_rows=int(ld.silver_target_rows.sum()),gold_rows=int(ld.gold_rows.sum()),excluded_rows=int((ld.silver_target_rows-ld.gold_rows).sum()),warmup_first336_rows=int(ld.first336_observed_excluded.sum()),noncontiguous336_rows=int(ld.noncontiguous336_excluded.sum()),chunks=60,logical_value_mismatches=0,generated_gold_path=str(gold_path),generated_gold_bytes=sum(r['bytes'] for r in generated_files),generated_parquet_files=len(generated_files),source_03a_run_id=proof['run_id'],max_abs_feature_differences={k:float(max(r['max_abs_'+k] for r in parity)) for k in ['target']+FEATURE_COLUMNS})
  dump(gold_path/'_PIPELINE_SUCCESS.json',{'status':'ACCEPTED_GOLD_REBUILD','evidence_run':out.name,'rows':158779533,'canonical_logical_parity':True,'silver_source_run':proof['run_id'],'feature_cell_sha256':metadata['historical_feature_cell_sha256']})
 except Exception as e:summary.update(status='BLOCKED_03B',error=repr(e),completed_chunks=len(progress));checks.append({'check':'RUN_EXCEPTION','status':'FAIL','detail':repr(e)});(out/'error_traceback.txt').write_text(traceback.format_exc(),encoding='utf-8');print(traceback.format_exc(),flush=True)
 finally:
  if active is not None:
   try:active.unpersist(blocking=True)
   except Exception:pass
  if timer is not None:timer.cancel();timer.join()
  if spark is not None:
   try:spark.stop()
   except Exception:pass
  for name,rows in [('silver_file_fingerprints.csv',silver_files),('canonical_gold_file_fingerprints.csv',gold_files),('generated_gold_file_fingerprints.csv',generated_files),('chunk_progress.csv',progress),('attrition_by_meter_chunk_split.csv',ledger),('canonical_chunk_parity.csv',parity)]:pd.DataFrame(rows).to_csv(out/name,index=False)
  summary['elapsed_before_packaging_seconds']=time.perf_counter()-start;summary['checks']={s:sum(c['status']==s for c in checks) for s in ['PASS','FAIL']};dump(out/'summary.json',summary);pd.DataFrame(checks).to_csv(out/'checklist.csv',index=False);files=sorted(p for p in out.rglob('*') if p.is_file() and p.name!='MANIFEST.json');dump(out/'MANIFEST.json',{'files':[{'path':p.relative_to(out).as_posix(),'bytes':p.stat().st_size,'sha256':sha(p)} for p in files],'self_hash_excluded':True,'generated_gold_excluded':True});zp=out.parent/(out.name+'_EVIDENCE.zip')
  with zipfile.ZipFile(zp,'w',zipfile.ZIP_DEFLATED) as z:
   for p in files+[out/'MANIFEST.json']:z.write(p,out.name+'/'+p.relative_to(out).as_posix())
  print('STATUS:',summary['status'],'\nSEND ZIP:',zp,'\nSHA256:',sha(zp),'\nGENERATED GOLD:',gold_path,flush=True)
 return summary
if __name__=='__main__':
 c=json.loads(Path(sys.argv[1]).read_text(encoding='utf-8'));m=json.loads(Path(sys.argv[2]).read_text(encoding='utf-8'));r=main(c,m,sys.argv[3]);sys.exit(0 if r['status'].startswith('PASS') else 2)
