"""Rebuild the historical RAW→Silver policy and audit logical equality."""
from pathlib import Path
import sys,os,json,csv,re,time,hashlib,traceback,zipfile,platform,threading,shutil
import numpy as np
import pandas as pd
NULL_TOKENS=['','null','none','na','n/a','nan']
COLUMNS=['meter_id','timestamp','energy_kwh','date','year','month']
LIMITS=['Full RAW/Silver dates include historical TEST dates. Only data engineering/quality is inspected; no forecasting or model selection on TEST is performed.','UTC parsing reproduces the inherited convention; this does not establish the original London clock/DST semantics.','Cleaning policy is inherited. Unexpected corrupt rows, nonfinite accepted energy or off-grid timestamps block rather than introduce new silent cleaning decisions.','RAW block-wise processing avoids a global167M-row dedup shuffle only after checking that valid meters are disjoint across files; otherwise BLOCKED.','Logical equality is checked month by month against the published canonical Silver. New Parquet physical layout/bytes may differ.','RAW→Silver wall includes parsing, quality checks, duplicate/ownership checks and writes; source hashing, technical preflight, canonical comparison and packaging are timed separately.','One measured ETL execution, not a repeated controlled speed benchmark. Does not measure Silver→Gold or model training.','Generated Silver is retained outside the evidence ZIP for the next build stage. No input data is overwritten.']
def require(ok,msg):
 if not ok:raise ValueError(msg)
def sha(p):
 h=hashlib.sha256()
 with Path(p).open('rb') as f:
  for b in iter(lambda:f.read(8*1024*1024),b''):h.update(b)
 return h.hexdigest()
def dump(p,x):Path(p).write_text(json.dumps(x,ensure_ascii=False,indent=2,allow_nan=False),encoding='utf-8')
def detect_columns(header):
 require(len(header)==len(set(header)) and '_corrupt_record' not in header,'Duplicate/reserved CSV header')
 groups=[[c for c in header if c.lower().strip() in {'lclid','meter_id','meterid'}],[c for c in header if c.lower().strip() in {'tstp','timestamp','datetime','date_time','time'}],[c for c in header if 'energy' in c.lower() or 'kwh' in c.lower()]]
 require(all(len(g)==1 for g in groups),'Expected one meter, timestamp and energy column; got '+repr(header))
 return [g[0] for g in groups]
def block_files(root):
 root=Path(root)
 files=sorted(root.glob('block_*.csv'),key=lambda p:int(re.fullmatch(r'block_(\d+)\.csv',p.name).group(1)) if re.fullmatch(r'block_(\d+)\.csv',p.name) else 10**9)
 files=[p for p in files if re.fullmatch(r'block_(\d+)\.csv',p.name)]
 require([int(re.fullmatch(r'block_(\d+)\.csv',p.name).group(1)) for p in files]==list(range(112)),'Expected exactly block_0.csv … block_111.csv in one RAW folder: '+str(root))
 return files
def resolve_raw(preferred):
 p=Path(preferred)
 if p.is_dir():block_files(p);return p
 candidates=[]
 for base,dirs,files in os.walk('/kaggle/input'):
  dirs[:]=[d for d in dirs if d not in {'forecast_30m_chunked','cache_v1','silver','halfhourly','fits'}]
  if all('block_'+str(i)+'.csv' in files for i in range(112)):
   here=Path(base)
   try:
    with (here/'block_0.csv').open(encoding='utf-8-sig',newline='') as f:detect_columns(next(csv.reader(f)))
    candidates.append(here)
   except ValueError:pass
 require(len(candidates)==1,'RAW folder missing/ambiguous. Add jeanmidev/smart-meters-in-london or set raw_root. Candidates: '+repr([str(p) for p in candidates]))
 return candidates[0]
def claim_meters(owners,meters,filename):
 overlap=set(meters)&owners.keys();require(not overlap,'Valid meter occurs in multiple RAW files: '+repr(sorted(overlap)[:10])+'. Block-wise dedup cannot certify global uniqueness.')
 owners.update({m:filename for m in meters})
def parsed_and_classified(df,header,F):
 meter,stamp,energy=detect_columns(header)
 def col(name):return F.col('`'+name.replace('`','``')+'`')
 def quoted(name):return '`'+name.replace('`','``')+'`'
 def parse_sql(name,typ):
  q=quoted(name);return F.expr("CASE WHEN lower(trim("+q+")) IN ('','null','none','na','n/a','nan') THEN NULL ELSE try_cast(trim("+q+") AS "+typ+") END")
 p=df.select(F.when(F.lower(F.trim(col(meter))).isin(NULL_TOKENS),F.lit(None)).otherwise(F.trim(col(meter))).cast('string').alias('meter_id'),parse_sql(stamp,'timestamp').alias('timestamp'),parse_sql(energy,'double').alias('energy_kwh'),F.col('_corrupt_record'))
 return p.withColumn('reject_reason',F.when(F.col('meter_id').isNull()|(F.length(F.trim('meter_id'))==0),'INVALID_METER').when(F.col('timestamp').isNull(),'INVALID_TIMESTAMP').when(F.col('energy_kwh').isNull(),'INVALID_ENERGY').when(F.col('energy_kwh')<0,'NEGATIVE_ENERGY').otherwise(F.lit(None)))
def spark_technical_checks(spark,F,T):
 header=['LCLid','tstp','energy(kWh/hh)'];schema=T.StructType([T.StructField(k,T.StringType(),True) for k in header+['_corrupt_record']]);stamp='2013-01-01 00:00:00'
 rows=[('A',stamp,'0',None),('A',stamp,'0',None),('B',stamp,'1.2',None),('',stamp,'1',None),('C','bad','1',None),('D',stamp,'Null',None),('E',stamp,'-1',None)]
 df=parsed_and_classified(spark.createDataFrame(rows,schema),header,F);actual={r['reject_reason']:r['count'] for r in df.groupBy('reject_reason').count().collect()};require(actual=={None:3,'INVALID_METER':1,'INVALID_TIMESTAMP':1,'INVALID_ENERGY':1,'NEGATIVE_ENERGY':1},'Technical cleaning classification failed');valid=df.filter(F.col('reject_reason').isNull()).select('meter_id','timestamp','energy_kwh');require(valid.dropDuplicates(['meter_id','timestamp','energy_kwh']).count()==2,'Technical exact dedup failed')
 conflicting=parsed_and_classified(spark.createDataFrame([('A',stamp,'0',None),('A',stamp,'1',None)],schema),header,F);require(conflicting.dropDuplicates(['meter_id','timestamp','energy_kwh']).groupBy('meter_id','timestamp').count().filter(F.col('count')>1).count()==1,'Technical conflict detection failed')
 return {'status':'PASS_TECHNICAL_FIXTURE_ONLY','rows':7,'scope':'Synthetic parser/dedup correctness, not London empirical results'}
def main(config,metadata,out):
 out=Path(out);out.mkdir(parents=True,exist_ok=False);start=time.perf_counter();spark=None;timer=None;active=None;checks=[];ledger=[];raw_files=[];profiles=[];monthly=[];canonical_files=[];written_files=[];summary={'status':'RUNNING','scope':'FULL_RAW_TO_SILVER_WITH_CANONICAL_COMPARISON','historical_test_dates_in_raw':True,'test_model_predictions_computed':False,'limits':LIMITS};data_root=out.parent/(out.name+'_DATA');silver_path=data_root/'silver'/'halfhourly'
 def check(name,ok,detail=''):
  checks.append({'check':name,'status':'PASS' if ok else 'FAIL','detail':str(detail)});print(checks[-1],flush=True);require(ok,name+': '+str(detail))
 def budget():require(time.perf_counter()-start<config['wall_limit_seconds']-180,'Session time budget exhausted; partial output is not complete Silver')
 try:
  import psutil,pyarrow,pyarrow.parquet as pq,pyspark
  from pyspark.sql import SparkSession,functions as F,types as T
  from pyspark import StorageLevel
  expected=metadata['expected'];check('LOCKED_CONFIG',config['cores']==4 and config['shuffle_partitions']==32 and config['write_partitions_per_file']==8 and config['wall_limit_seconds']==36000)
  check('CPU_RAM_JAVA_DISK',os.cpu_count()>=4 and psutil.virtual_memory().total>=12*2**30 and shutil.which('java') is not None and shutil.disk_usage(out.parent).free>=10*2**30,'4 logical CPUs,12GiB RAM,Java,10GiB free working')
  dump(out/'config.json',config);dump(out/'source_metadata.json',metadata);(out/'raw_silver_worker.py').write_bytes(Path(__file__).read_bytes());dump(out/'environment.json',{'python':sys.version,'numpy':np.__version__,'pandas':pd.__version__,'pyspark':pyspark.__version__,'pyarrow':pyarrow.__version__,'psutil':psutil.__version__,'cpu_logical':os.cpu_count(),'ram_total_bytes':psutil.virtual_memory().total,'platform':platform.platform()})
  raw=resolve_raw(config['raw_root']);files=block_files(raw);canonical=Path(config['canonical_silver_root']);check('CANONICAL_SILVER_PRESENT',canonical.is_dir(),'Add Input published pyspark-cleaning-silver-parquet dataset')
  t=time.perf_counter();header=None
  for p in files:
   budget()
   with p.open(encoding='utf-8-sig',newline='') as f:h=next(csv.reader(f))
   detect_columns(h)
   if header is None:header=h
   require(h==header,'RAW block headers differ');raw_files.append({'file':p.name,'bytes':p.stat().st_size,'sha256':sha(p)})
  for p in sorted(canonical.rglob('*.parquet')):
   parts=dict(x.split('=',1) for x in p.relative_to(canonical).parts[:-1] if '=' in x);pf=pq.ParquetFile(p);canonical_files.append({'path':p.relative_to(canonical).as_posix(),'year':int(parts['year']),'month':int(parts['month']),'rows_in_file':pf.metadata.num_rows,'bytes':p.stat().st_size,'sha256':sha(p)})
  check('CANONICAL_FULL_FOOTERS',len(canonical_files)==28 and sum(r['rows_in_file'] for r in canonical_files)==expected['silver_rows']);by_path={r['path']:r for r in canonical_files}
  for r in metadata['accepted_development_silver_footer_records']:
   require(r['path'] in by_path and all(by_path[r['path']][k]==r[k] for k in ['rows_in_file','bytes','year','month']),'Canonical Silver differs from accepted development footer inventory')
  summary['input_hash_preflight_seconds']=time.perf_counter()-t;dump(out/'resolved_inputs.json',{'raw_root':str(raw),'canonical_silver_root':str(canonical),'generated_silver_path':str(silver_path)});pd.DataFrame(raw_files).to_csv(out/'raw_file_fingerprints.csv',index=False);pd.DataFrame(canonical_files).to_csv(out/'canonical_silver_fingerprints.csv',index=False)
  t=time.perf_counter();spark=(SparkSession.builder.appName('EnergyForecasting-RAW-Silver').master('local[4]').config('spark.driver.memory','4g').config('spark.sql.shuffle.partitions','32').config('spark.sql.session.timeZone','UTC').config('spark.sql.adaptive.enabled','true').config('spark.sql.adaptive.coalescePartitions.enabled','true').config('spark.sql.parquet.compression.codec','snappy').config('spark.ui.enabled','false').getOrCreate());spark.sparkContext.setLogLevel('ERROR');summary['spark_startup_seconds']=time.perf_counter()-t
  check('SPARK_CONFIG',spark.sparkContext.master=='local[4]' and spark.conf.get('spark.sql.session.timeZone')=='UTC' and spark.conf.get('spark.sql.shuffle.partitions')=='32');dump(out/'spark_config.json',{'spark':spark.version,'master':spark.sparkContext.master,'timezone':spark.conf.get('spark.sql.session.timeZone'),'shuffle_partitions':spark.conf.get('spark.sql.shuffle.partitions'),'adaptive':spark.conf.get('spark.sql.adaptive.enabled'),'write_partitions_per_file':8,'canonical_columns':COLUMNS,'raw_header':header})
  t=time.perf_counter();dump(out/'technical_preflight.json',spark_technical_checks(spark,F,T));summary['technical_fixture_seconds']=time.perf_counter()-t
  timer=threading.Timer(max(1,config['wall_limit_seconds']-(time.perf_counter()-start)-60),lambda:spark.sparkContext.cancelAllJobs());timer.daemon=True;timer.start();data_root.mkdir(exist_ok=False);schema=T.StructType([T.StructField(k,T.StringType(),True) for k in header+['_corrupt_record']]);owners={};etl_start=time.perf_counter()
  for p in files:
   budget();t=time.perf_counter();frame=spark.read.option('header','true').option('mode','PERMISSIVE').schema(schema).csv(str(p));active=parsed_and_classified(frame,header,F).persist(StorageLevel.DISK_ONLY)
   q=active.agg(F.count('*').alias('raw_rows'),*[F.sum(F.when(F.col('reject_reason')==r,1).otherwise(0)).alias(r.lower()) for r in ['INVALID_METER','INVALID_TIMESTAMP','INVALID_ENERGY','NEGATIVE_ENERGY']],F.sum(F.when(F.col('_corrupt_record').isNotNull(),1).otherwise(0)).alias('corrupt_rows'),F.sum(F.when(F.col('reject_reason').isNull()&(F.isnan('energy_kwh')|(F.abs('energy_kwh')==F.lit(float('inf')))),1).otherwise(0)).alias('accepted_nonfinite')).first().asDict();require(q['corrupt_rows']==0 and q['accepted_nonfinite']==0,'Unexpected corrupt/nonfinite RAW data; policy review required')
   valid=active.filter(F.col('reject_reason').isNull()).select('meter_id','timestamp','energy_kwh');exact=valid.dropDuplicates(['meter_id','timestamp','energy_kwh']);conflict=exact.groupBy('meter_id','timestamp').count().filter(F.col('count')>1).limit(1).count();require(conflict==0,'Conflicting logical duplicate key in '+p.name)
   stat=exact.groupBy('meter_id').agg(F.count('*').alias('rows'),F.min('timestamp').alias('first_timestamp'),F.max('timestamp').alias('last_timestamp'),F.sum(F.when(F.col('energy_kwh')==0,1).otherwise(0)).alias('zero_rows'),F.sum('energy_kwh').alias('sum_energy_kwh'),F.sum(F.when(F.col('timestamp').cast('long')%1800!=0,1).otherwise(0)).alias('off_grid')).collect();require(all(r['off_grid']==0 for r in stat),'Off-grid valid timestamp; no new removal policy is inferred');claim_meters(owners,[r['meter_id'] for r in stat],p.name)
   clean_rows=sum(r['rows'] for r in stat);reject_rows=sum(q[k] for k in ['invalid_meter','invalid_timestamp','invalid_energy','negative_energy']);valid_rows=q['raw_rows']-reject_rows;require(valid_rows>=clean_rows,'Invalid dedup ledger');clean=exact.withColumn('date',F.to_date('timestamp')).withColumn('year',F.year('timestamp').cast('int')).withColumn('month',F.month('timestamp').cast('int'))
   clean.repartition(8,'year','month').sortWithinPartitions('meter_id','timestamp').write.mode('append').partitionBy('year','month').parquet(str(silver_path))
   for r in stat:profiles.append({'meter_id':r['meter_id'],'raw_file':p.name,'rows':int(r['rows']),'first_timestamp':str(r['first_timestamp']),'last_timestamp':str(r['last_timestamp']),'zero_rows':int(r['zero_rows']),'sum_energy_kwh':float(r['sum_energy_kwh'])})
   ledger.append({'file':p.name,**{k:int(v) for k,v in q.items()},'valid_rows_before_dedup':int(valid_rows),'exact_duplicates_removed':int(valid_rows-clean_rows),'silver_rows':int(clean_rows),'meters':len(stat),'seconds_with_quality_and_write':time.perf_counter()-t});active.unpersist(blocking=True);active=None;pd.DataFrame(ledger).to_csv(out/'raw_to_silver_file_ledger.csv',index=False);pd.DataFrame(profiles).to_csv(out/'per_meter_profile.csv',index=False);print('BUILT',len(ledger),'/112',ledger[-1],flush=True)
  summary['raw_to_silver_wall_seconds_including_quality_and_write']=time.perf_counter()-etl_start
  for p in sorted(silver_path.rglob('*.parquet')):
   parts=dict(x.split('=',1) for x in p.relative_to(silver_path).parts[:-1] if '=' in x);pf=pq.ParquetFile(p);written_files.append({'path':p.relative_to(silver_path).as_posix(),'year':int(parts['year']),'month':int(parts['month']),'rows_in_file':pf.metadata.num_rows,'bytes':p.stat().st_size,'sha256':sha(p)})
  df=pd.DataFrame(ledger);profile=pd.DataFrame(profiles);require(profile.meter_id.is_unique,'Meter ownership invariant failed')
  observed={k:int(df[k].sum()) for k in ['raw_rows','silver_rows','invalid_meter','invalid_timestamp','invalid_energy','negative_energy','exact_duplicates_removed']};observed.update(meters=len(profile),zero_rows=int(profile.zero_rows.sum()),min_timestamp=str(pd.to_datetime(profile.first_timestamp).min()),max_timestamp=str(pd.to_datetime(profile.last_timestamp).max()))
  check('HISTORICAL_COUNTS_PARITY',all(observed[k]==expected[k] for k in observed),observed);check('ROW_LEDGER_CLOSURE',observed['raw_rows']==observed['silver_rows']+observed['exact_duplicates_removed']+sum(observed[k] for k in ['invalid_meter','invalid_timestamp','invalid_energy','negative_energy']));check('PERSISTED_SILVER_ROWS',sum(r['rows_in_file'] for r in written_files)==observed['silver_rows'])
  compare_start=time.perf_counter();months=sorted({(r['year'],r['month']) for r in canonical_files});require(months==sorted({(r['year'],r['month']) for r in written_files}),'Generated/canonical month sets differ')
  for year,month in months:
   budget();t=time.perf_counter();src=spark.read.option('basePath',str(canonical)).parquet(*[str(canonical/r['path']) for r in canonical_files if r['year']==year and r['month']==month]).select(*COLUMNS).withColumn('_canonical',F.lit(1)).alias('s');rebuilt=spark.read.option('basePath',str(silver_path)).parquet(*[str(silver_path/r['path']) for r in written_files if r['year']==year and r['month']==month]).select(*COLUMNS).withColumn('_rebuilt',F.lit(1)).alias('r');joined=src.join(rebuilt,(F.col('s.meter_id')==F.col('r.meter_id'))&(F.col('s.timestamp')==F.col('r.timestamp')),'full_outer');same=F.col('s._canonical').isNotNull()&F.col('r._rebuilt').isNotNull()
   for k in COLUMNS:same=same&F.col('s.'+k).eqNullSafe(F.col('r.'+k))
   row=joined.agg(F.count('*').alias('joined_rows'),F.sum(F.when(~same,1).otherwise(0)).alias('mismatch_rows')).first();expected_rows=sum(r['rows_in_file'] for r in canonical_files if r['year']==year and r['month']==month);check('MONTH_PARITY_'+str(year)+'_'+str(month),int(row['joined_rows'])==expected_rows and int(row['mismatch_rows'])==0,{'rows':int(row['joined_rows']),'mismatches':int(row['mismatch_rows'])});monthly.append({'year':year,'month':month,'rows':expected_rows,'mismatch_rows':int(row['mismatch_rows']),'comparison_seconds':time.perf_counter()-t});pd.DataFrame(monthly).to_csv(out/'canonical_month_parity.csv',index=False)
  summary['canonical_comparison_seconds']=time.perf_counter()-compare_start;check('ALL28_MONTHS',len(monthly)==28 and sum(r['rows'] for r in monthly)==observed['silver_rows']);summary.update(status='PASS_03A_RAW_SILVER_REBUILD',observed=observed,raw_files=len(files),raw_bytes=sum(r['bytes'] for r in raw_files),generated_silver_path=str(silver_path),generated_silver_bytes=sum(r['bytes'] for r in written_files),generated_parquet_files=len(written_files),canonical_parquet_files=len(canonical_files),matched_months=28,logical_value_mismatches=0,valid_meter_sets_disjoint_across_raw_files=True)
  dump(silver_path/'_PIPELINE_SUCCESS.json',{'status':'ACCEPTED_REBUILD','evidence_run':out.name,'rows':observed['silver_rows'],'canonical_logical_parity':True,'source_policy_notebook_sha256':metadata['historical_notebook_sha256']})
 except Exception as e:summary.update(status='BLOCKED_03A',error=repr(e),completed_raw_files=len(ledger));checks.append({'check':'RUN_EXCEPTION','status':'FAIL','detail':repr(e)});(out/'error_traceback.txt').write_text(traceback.format_exc(),encoding='utf-8');print(traceback.format_exc(),flush=True)
 finally:
  if active is not None:
   try:active.unpersist(blocking=True)
   except Exception:pass
  if timer is not None:timer.cancel();timer.join()
  if spark is not None:
   try:spark.stop()
   except Exception:pass
  for name,rows in [('raw_file_fingerprints.csv',raw_files),('canonical_silver_fingerprints.csv',canonical_files),('generated_silver_fingerprints.csv',written_files),('raw_to_silver_file_ledger.csv',ledger),('per_meter_profile.csv',profiles),('canonical_month_parity.csv',monthly)]:pd.DataFrame(rows).to_csv(out/name,index=False)
  summary['elapsed_before_packaging_seconds']=time.perf_counter()-start;summary['checks']={s:sum(r['status']==s for r in checks) for s in ['PASS','FAIL']};dump(out/'summary.json',summary);pd.DataFrame(checks).to_csv(out/'checklist.csv',index=False);files=sorted(p for p in out.rglob('*') if p.is_file() and p.name!='MANIFEST.json');dump(out/'MANIFEST.json',{'files':[{'path':p.relative_to(out).as_posix(),'bytes':p.stat().st_size,'sha256':sha(p)} for p in files],'self_hash_excluded':True,'generated_data_excluded':True});zp=out.parent/(out.name+'_EVIDENCE.zip')
  with zipfile.ZipFile(zp,'w',zipfile.ZIP_DEFLATED) as z:
   for p in files+[out/'MANIFEST.json']:z.write(p,out.name+'/'+p.relative_to(out).as_posix())
  print('STATUS:',summary['status'],'\nSEND ZIP:',zp,'\nSHA256:',sha(zp),'\nGENERATED SILVER:',silver_path,flush=True)
 return summary
if __name__=='__main__':
 c=json.loads(Path(sys.argv[1]).read_text(encoding='utf-8'));m=json.loads(Path(sys.argv[2]).read_text(encoding='utf-8'));r=main(c,m,sys.argv[3]);sys.exit(0 if r['status'].startswith('PASS') else 2)
