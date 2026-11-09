"""Controlled Parquet compaction profiling on the previously fixed TRAIN cohort."""
from pathlib import Path
import json,math,os,shutil,subprocess,sys,threading,time,zipfile
import numpy as np
from completion_common import execute,dump,csvout,sha,environment

FEATURES=['lag_1','lag_2','lag_48','lag_336','rolling_mean_6','rolling_mean_48','rolling_std_48','slot_sin','slot_cos','dow_sin','dow_cos','month_sin','month_cos','is_weekend']

def find_gold(config,records):
 if config.get('gold_root'):candidates=[Path(config['gold_root'])]
 else:
  rel=Path(records[0]['relative_path']);candidates=sorted({f.parents[len(rel.parts)-1] for f in Path(config['search_root']).rglob(rel.name)},key=str)
 matches=[r for r in candidates if all((r/item['relative_path']).is_file() and (r/item['relative_path']).stat().st_size==item['bytes'] for item in records)]
 if not matches:raise ValueError('Missing exact GoldTRAIN snapshot used by05B, normallytuananh231/gold-03. A logically equal03B/05C rebuild with different filehashes is not interchangeable for this workload.')
 return matches[0]

def compare_aggregate(rows,reference):
 got={int(r['rank']):(int(r['n']),float(r['sum_kwh']),float(r['mean_kwh'])) for r in rows}
 expected={i:(int(reference['count'][i]),float(reference['total'][i]),float(reference['total'][i]/reference['count'][i])) for i in np.flatnonzero(reference['count'])}
 if set(got)!=set(expected):raise ValueError('Group membership mismatch')
 maxsum=max((abs(got[k][1]-expected[k][1]) for k in got),default=0.)
 for k in got:
  if got[k][0]!=expected[k][0] or not np.allclose(got[k][1:],expected[k][1:],atol=1e-6,rtol=1e-9):raise ValueError('Aggregate mismatch')
 return {'groups':len(got),'rows':sum(r[0] for r in got.values()),'max_abs_sum_vs_arrow':maxsum}

def operation(e):
 import pyarrow as pa,pyarrow.parquet as pq
 import psutil,pyspark
 from pyspark.sql import SparkSession,functions as F
 cfg=e.config;plan=e.plan;records=plan['cohort']['files']
 e.check('LOCKED_CONFIG',cfg['cores']==4 and cfg['repeats']==5 and cfg['seed']==20261031 and cfg['target_file_bytes']==134217728)
 e.check('JAVA_AVAILABLE',shutil.which('java') is not None)
 gold=find_gold(cfg,records);e.check('OUTPUT_SEPARATE',not e.out.resolve().is_relative_to(gold.resolve()))
 dump(e.out/'resolved_inputs.json',{'gold_root':str(gold),'cohort_rows':plan['cohort']['actual_rows'],'selected_files':len(records),'source_lineage_sha256':plan['source_lineage_sha256']})
 # Directory sizes for all TRAIN files; only the selected cohort is read and hash-verified.
 inventory=[{'relative_path':f.relative_to(gold).as_posix(),'bytes':f.stat().st_size,'scope':'TRAIN directory-size inventory;unselected filecontents notverified here'} for f in sorted(gold.rglob('*.parquet')) if 'split=train' in f.relative_to(gold).parts]
 csvout(e.out/'train_file_size_inventory.csv',inventory)
 sizes=np.array([r['bytes'] for r in inventory]);e.check('TRAIN_FILE_INVENTORY',len(sizes)>0)
 dump(e.out/'train_file_size_summary.json',{'files':len(sizes),'bytes':int(sizes.sum()),'median_bytes':float(np.median(sizes)),'P90_bytes':float(np.quantile(sizes,.9)),'min_bytes':int(sizes.min()),'max_bytes':int(sizes.max()),'under1MiB':int((sizes<2**20).sum()),'scope':'physical directory inventory;not a new fullTRAIN row scan'})
 refs={name:{'count':np.zeros(5562,dtype=np.int64),'total':np.zeros(5562,dtype=np.float64)} for name in ['all','month2012_07']};verified=[]
 start=time.perf_counter();low=int(np.datetime64('2012-07-01','ns').astype('int64'));high=int(np.datetime64('2012-08-01','ns').astype('int64'))
 for rec in records:
  e.budget();file=(gold/rec['relative_path']).resolve();e.check('TRAIN_PATH_'+str(len(verified)),file.is_relative_to(gold.resolve()) and 'split=train' in Path(rec['relative_path']).parts)
  e.check('SOURCE_HASH_'+str(len(verified)),sha(file)==rec['sha256'])
  pf=pq.ParquetFile(file);e.check('SOURCE_ROWS_'+str(len(verified)),pf.metadata.num_rows==rec['rows']);seen=0
  for batch in pf.iter_batches(batch_size=262144,columns=['meter_rank','target','target_timestamp']):
   rank=batch.column(0).to_numpy(zero_copy_only=False).astype('int64');y=batch.column(1).to_numpy(zero_copy_only=False).astype('float64');ts=batch.column(2).cast(pa.timestamp('ns')).cast(pa.int64()).to_numpy(zero_copy_only=False)
   if not ((rank>=1).all() and (rank<=5561).all() and np.isfinite(y).all() and (y>=0).all()):raise ValueError('Invalid Arrow source')
   for name,mask in [('all',np.ones(len(y),bool)),('month2012_07',(ts>=low)&(ts<high))]:
    refs[name]['count']+=np.bincount(rank[mask],minlength=5562);refs[name]['total']+=np.bincount(rank[mask],weights=y[mask],minlength=5562)
   seen+=len(y)
  if seen!=rec['rows']:raise ValueError('Arrow row read mismatch')
  verified.append(rec)
 csvout(e.out/'selected_source_fingerprints.csv',verified);preflight=time.perf_counter()-start
 e.check('REFERENCE_COHORT',int(refs['all']['count'].sum())==plan['cohort']['actual_rows'] and int(refs['month2012_07']['count'].sum())>0)
 historic={'status':'NOT_SUPPLIED','note':'New host information is not proof of old05A/05B runtime hardware.'}
 if cfg.get('historical_evidence_zip'):
  f=Path(cfg['historical_evidence_zip']);e.check('HISTORICAL_ZIP_HASH',sha(f)==plan['historical_05a_zip_sha256'])
  with zipfile.ZipFile(f) as z:
   e.check('HISTORICAL_CRC',z.testzip() is None);historic={'status':'RECOVERED_FROM_PINNED05A_EVIDENCE','files':{n:json.loads(z.read(n)) for n in z.namelist() if n.endswith('/environment.json')}}
 dump(e.out/'historical_runtime_metadata.json',historic)
 spark=None;timer=None
 try:
  start=time.perf_counter();spark=(SparkSession.builder.appName('Energy-Parquet-Compaction-Profile').master('local[4]').config('spark.driver.memory','4g').config('spark.sql.shuffle.partitions','8').config('spark.sql.session.timeZone','UTC').config('spark.sql.adaptive.enabled','false').config('spark.sql.files.minPartitionNum','8').config('spark.sql.files.maxPartitionBytes','134217728').config('spark.sql.parquet.aggregatePushdown','false').config('spark.sql.parquet.enableVectorizedReader','true').config('spark.ui.enabled','false').getOrCreate());startup=time.perf_counter()-start;spark.sparkContext.setLogLevel('ERROR')
  e.check('SPARK_MASTER',spark.sparkContext.master=='local[4]');e.check('SPARK_VERSION',spark.version==plan['spark_version'],spark.version)
  timer=threading.Timer(max(1,cfg['wall_limit_seconds']-(time.perf_counter()-e.started)-60),spark.sparkContext.cancelAllJobs);timer.daemon=True;timer.start()
  settings={k:spark.conf.get(k) for k in ['spark.sql.shuffle.partitions','spark.sql.session.timeZone','spark.sql.adaptive.enabled','spark.sql.files.minPartitionNum','spark.sql.files.maxPartitionBytes','spark.sql.parquet.aggregatePushdown','spark.sql.parquet.enableVectorizedReader']}
  dump(e.out/'spark_environment.json',{'host':environment(),'spark':spark.version,'pyspark':pyspark.__version__,'pyarrow':pa.__version__,'java':subprocess.run(['java','-version'],capture_output=True,text=True).stderr,'master':spark.sparkContext.master,'settings':settings,'startup_seconds':startup,'preflight_hash_arrow_seconds':preflight,'original_configuration_source':plan['historical_configuration_source'],'historical_runtime_evidence_recovered':historic['status']!='NOT_SUPPLIED'})
  paths=[str(gold/r['relative_path']) for r in records];data=e.out.parent/(e.run_id+'_DATA');data.mkdir(exist_ok=False);compacted=data/'compacted';parts=max(1,math.ceil(plan['cohort']['input_bytes']/cfg['target_file_bytes']))
  def read(which):
   df=spark.read.option('basePath',str(gold)).parquet(*paths) if which=='original' else spark.read.parquet(str(compacted))
   if which=='original':return df.select(F.col('meter_rank').cast('int').alias('meter_rank'),(F.col('target_timestamp').cast('long')*F.lit(10**9)).cast('long').alias('target_timestamp_ns'),F.col('target').cast('double').alias('target'),*[F.col(k).cast('double').alias(k) for k in FEATURES])
   return df
  source=read('original');start=time.perf_counter();source.repartition(parts).write.mode('errorifexists').option('compression','snappy').parquet(str(compacted));write_seconds=time.perf_counter()-start
  generated=[{'file':f.name,'bytes':f.stat().st_size,'sha256':sha(f)} for f in sorted(compacted.glob('*.parquet'))];csvout(e.out/'compacted_file_fingerprints.csv',generated)
  e.budget();copy=read('compacted').select(*source.columns);parity_start=time.perf_counter()
  e.check('FULL_ROW_MULTISET_PARITY',source.exceptAll(copy).limit(1).count()==0 and copy.exceptAll(source).limit(1).count()==0,'Both directions,all17payloadfields,duplicates preserved;outside query timings')
  parity_seconds=time.perf_counter()-parity_start
  dump(e.out/'compaction_preparation.json',{'requested_output_partitions':parts,'actual_files':len(generated),'actual_bytes':sum(r['bytes'] for r in generated),'write_seconds':write_seconds,'full_row_parity_seconds':parity_seconds,'target_file_bytes':cfg['target_file_bytes'],'data_path':str(data),'interpretation':'Target is an approximate file size;compressedsize and writecost are measured,not assumed. Copies retained outsideEVIDENCE.'})
  start=time.perf_counter();spark.range(10000).groupBy((F.col('id')%100).alias('k')).agg(F.sum('id')).collect();warm=time.perf_counter()-start
  schedule=[];rng=np.random.default_rng(cfg['seed'])
  for repeat in range(1,cfg['repeats']+1):
   jobs=[(f,q) for f in ['original','compacted'] for q in refs]
   for j in rng.permutation(len(jobs)):schedule.append({'repeat':repeat,'format':jobs[int(j)][0],'query':jobs[int(j)][1]})
  dump(e.out/'schedule.json',schedule);trials=[]
  for ordinal,item in enumerate(schedule,1):
   e.budget();spark.catalog.clearCache();start=time.perf_counter();df=read(item['format'])
   if item['query']=='month2012_07':df=df.filter((F.col('target_timestamp_ns')>=F.lit(low))&(F.col('target_timestamp_ns')<F.lit(high)))
   query=df.groupBy(F.col('meter_rank').alias('rank')).agg(F.count('*').alias('n'),F.sum('target').alias('sum_kwh'),F.avg('target').alias('mean_kwh'));rows=query.collect();seconds=time.perf_counter()-start;parity=compare_aggregate(rows,refs[item['query']])
   row={**item,'ordinal':ordinal,'rows':parity['rows'],'query_seconds':seconds,'rows_per_second':parity['rows']/seconds,'input_partitions':df.rdd.getNumPartitions(),'driver_python_rss_snapshot_bytes':psutil.Process().memory_info().rss,'max_abs_sum_vs_arrow':parity['max_abs_sum_vs_arrow']};trials.append(row);csvout(e.out/'query_trials.csv',trials);print('TRIAL',row,flush=True)
   if item['repeat']==1:(e.out/('plan_'+item['format']+'_'+item['query']+'.txt')).write_text(query._jdf.queryExecution().toString(),encoding='utf-8')
  aggregate=[]
  for which in ['original','compacted']:
   for q in refs:
    selected=[r for r in trials if r['format']==which and r['query']==q];v=np.array([r['query_seconds'] for r in selected]);aggregate.append({'format':which,'query':q,'runs':len(v),'mean_seconds':float(v.mean()),'sample_sd_seconds':float(v.std(ddof=1)),'median_seconds':float(np.median(v)),'min_seconds':float(v.min()),'max_seconds':float(v.max())})
  csvout(e.out/'query_summary.csv',aggregate);e.check('TRIAL_COVERAGE',len(trials)==20)
  csvout(e.out/'phase_timing.csv',[{'phase':phase,'seconds':seconds} for phase,seconds in [('source_hash_and_arrow_reference',preflight),('spark_startup',startup),('compaction_write',write_seconds),('full_row_parity',parity_seconds),('synthetic_warmup',warm),('all_query_trials',sum(r['query_seconds'] for r in trials))]])
  e.summary.update(training_performed=False,test_payload_read=False,source_rows=plan['cohort']['actual_rows'],source_files=len(records),new_compacted_files=len(generated),trials=len(trials),synthetic_warmup_seconds=warm,historical_runtime_recovered=historic['status']!='NOT_SUPPLIED')
 finally:
  if timer:timer.cancel()
  if spark is not None:spark.stop()

if __name__=='__main__':
 result=execute('PIPELINE_05D_COMPACTION_PROFILE',json.loads(Path(sys.argv[1]).read_text()),json.loads(Path(sys.argv[2]).read_text()),operation)
 sys.exit(0 if result['status'].startswith('PASS_') else 2)
