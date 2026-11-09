"""NB04: source-coordinate readiness audit; gated causal feature/index materialization."""
from pathlib import Path
from datetime import datetime,timezone
import csv,hashlib,json,math,os,shutil,sys,time,traceback,zipfile
from time_data_audit import dump,sha,check,csv_frame,rows_csv,resolve,verify_files
from temporal_protocol import intervals

FEATURE_SPEC={
 'version':'CAUSAL_FEATURES_02_OPERATIONAL_SCOPE','target':'energy_kwh at forecast source label t; one-step prediction using only earlier observations',
 'history':'48 or336 observations ending at t-1; current y_t is never an input',
 'eligibility':'Unique half-hour source coordinates plus t-t_L=L*1800seconds for L48/336, with enough prior rows. Under source-grid policy this is coordinate eligibility; physical elapsed-time semantics remain unverified.',
 'missing':'No imputation. Preserve zeros; exclude non-contiguous histories. Report warm-up and gaps as disjoint primary causes.',
 'scale':'max(mean(last48knownvalues),0.0001kWh); floor fixed by protocol, not learned on TEST',
 'rolling':'Mean and population std (ddof0), using rows[t-L,t-1] only for L6/48/336',
 'lags':[1,2,48,336],'rolling_lengths':[6,48,336],
 'calendar':['slot_sin','slot_cos','weekday_sin','weekday_cos','is_weekend'],
 'calendar_scope':'Coordinates of target label; no verified UTC/local-hour interpretation under operational source-grid policy',
 'columns':['lag1','lag2','lag48','lag336','mean6','std6','mean48','std48','mean336','std336','zero_fraction48','history_scale','log_history_scale','slot_sin','slot_cos','weekday_sin','weekday_cos','is_weekend'],
 'mlp_ablation_restriction':'Pool is not the automatic input list. A/B:48history and common calendar only; C:those plus logscale; D:336history plus same calendar/logscale. Do not feed raw lags/rolling/scale into A/B or336summaries into48-step cells.',
 'fitted_scalers':'No global fitted scaler here. Fit on the actual locked fold TRAIN sample after pilot/sampling design in05; validation/test never fit transforms.',
 'storage':'No dense336history array per target. Common feature/index Parquet references immutable Silver; downstream loader reconstructs bounded histories by meter/position.',
 'counterfactual_tests':'Changing y_t or future values must not change features at t; missing/duplicate coordinates and split-boundary history explicitly tested.'}

def reference_features(history,timestamp):
    check(len(history)>=336,'Reference requires336knownvalues');h=[float(x) for x in history[-336:]]
    check(all(math.isfinite(x) and x>=0 for x in h),'Invalid reference history')
    out={'lag1':h[-1],'lag2':h[-2],'lag48':h[-48],'lag336':h[-336]}
    for n in [6,48,336]:
        a=h[-n:];m=sum(a)/n;out['mean'+str(n)]=m;out['std'+str(n)]=math.sqrt(sum((x-m)**2 for x in a)/n)
    out['zero_fraction48']=sum(x==0 for x in h[-48:])/48
    out['history_scale']=max(out['mean48'],1e-4);out['log_history_scale']=math.log1p(out['history_scale'])
    t=datetime.fromisoformat(timestamp);slot=t.hour*2+t.minute//30;weekday=t.weekday()
    out.update(slot_sin=math.sin(2*math.pi*slot/48),slot_cos=math.cos(2*math.pi*slot/48),weekday_sin=math.sin(2*math.pi*weekday/7),weekday_cos=math.cos(2*math.pi*weekday/7),is_weekend=int(weekday>=5))
    return out

def indexed(frame):
    from pyspark.sql import functions as F,Window
    w=Window.partitionBy('meter_id').orderBy('source_timestamp')
    d=frame.withColumn('history_position',F.row_number().over(w).cast('long')-1)
    for n in [1,48,336]:d=d.withColumn('time_lag'+str(n),F.lag('source_timestamp',n).over(w))
    d=d.withColumn('delta1',F.unix_timestamp('source_timestamp')-F.unix_timestamp('time_lag1'))
    for n in [48,336]:
        valid=(F.col('history_position')>=n)&((F.unix_timestamp('source_timestamp')-F.unix_timestamp('time_lag'+str(n)))==n*1800)
        d=d.withColumn('coordinate_eligible'+str(n),F.coalesce(valid,F.lit(False)))
        d=d.withColumn('reason'+str(n),F.when(F.col('history_position')<n,'WARMUP').when(~F.col('coordinate_eligible'+str(n)),'GAP_IN_ACCEPTED_HISTORY').otherwise('ELIGIBLE'))
    return d

def feature_frame(frame):
    from pyspark.sql import functions as F,Window
    d=indexed(frame);w=Window.partitionBy('meter_id').orderBy('source_timestamp')
    for n in [1,2,48,336]:d=d.withColumn('lag'+str(n),F.lag('energy_kwh',n).over(w))
    for n in [6,48,336]:
        prev=w.rowsBetween(-n,-1)
        d=d.withColumn('mean'+str(n),F.avg('energy_kwh').over(prev)).withColumn('std'+str(n),F.stddev_pop('energy_kwh').over(prev))
    d=d.withColumn('zero_fraction48',F.avg(F.when(F.col('energy_kwh')==0,1.).otherwise(0.)).over(w.rowsBetween(-48,-1)))
    d=d.withColumn('history_scale',F.greatest(F.col('mean48'),F.lit(1e-4))).withColumn('log_history_scale',F.log1p('history_scale'))
    slot=F.hour('source_timestamp')*2+F.minute('source_timestamp')/30
    weekday=F.pmod(F.dayofweek('source_timestamp')+5,F.lit(7))
    d=d.withColumn('slot_sin',F.sin(2*math.pi*slot/48)).withColumn('slot_cos',F.cos(2*math.pi*slot/48))
    d=d.withColumn('weekday_sin',F.sin(2*math.pi*weekday/7)).withColumn('weekday_cos',F.cos(2*math.pi*weekday/7)).withColumn('is_weekend',(weekday>=5).cast('int'))
    # Filter AFTER windows; filtering before the lag/rolling stage would change histories.
    return d.filter('coordinate_eligible336').select('meter_id','source_timestamp','history_position',F.col('energy_kwh').alias('target_kwh'),*FEATURE_SPEC['columns'])

def technical_fixture(spark,out):
    """Small, explicitly synthetic tests shown in every real notebook run."""
    from datetime import timedelta
    from pyspark.sql import functions as F
    start=datetime(2013,1,25);rows=[]
    for meter in ['SYNTHETIC_RAMP','SYNTHETIC_ZERO']:
        for i in range(360):rows.append((meter,(start+timedelta(minutes=30*i)).isoformat(),0. if meter.endswith('ZERO') else (i%17)/100))
    raw=spark.createDataFrame(rows,['meter_id','ts','energy_kwh']).withColumn('source_timestamp',F.expr('cast(ts as timestamp_ntz)')).drop('ts')
    target=(start+timedelta(minutes=30*340)).isoformat()
    selected=feature_frame(raw).filter(F.col('source_timestamp')==F.lit(target).cast('timestamp_ntz')).collect()
    table=[];ramp=None
    for row in selected:
        h=[0.]*340 if row.meter_id.endswith('ZERO') else [(i%17)/100 for i in range(340)]
        reference=reference_features(h,target)
        error=max(abs(float(row[k])-v) for k,v in reference.items())
        check(error<1e-9,'Synthetic Spark/reference feature discrepancy')
        table.append({'check':'SPARK_VS_REFERENCE_'+row.meter_id,'status':'PASS','scope':'SYNTHETIC_ONLY','detail':'max_abs_error='+str(error)})
        if row.meter_id.endswith('RAMP'):ramp=row.asDict()
    check(len(table)==2 and ramp is not None,'Synthetic fixture cohort incomplete')
    changed=raw.withColumn('energy_kwh',F.when((F.col('meter_id')=='SYNTHETIC_RAMP')&(F.col('source_timestamp')>=F.lit(target).cast('timestamp_ntz')),F.lit(999.)).otherwise(F.col('energy_kwh')))
    after=feature_frame(changed).filter((F.col('meter_id')=='SYNTHETIC_RAMP')&(F.col('source_timestamp')==F.lit(target).cast('timestamp_ntz'))).first()
    error=max(abs(float(after[k])-float(ramp[k])) for k in FEATURE_SPEC['columns'])
    check(error<1e-9 and after.target_kwh==999.,'Target/future leakage in feature fixture')
    table.append({'check':'TARGET_AND_FUTURE_PERTURBATION','status':'PASS','scope':'SYNTHETIC_ONLY','detail':'feature_max_abs_change='+str(error)})
    rows_csv(out/'synthetic_feature_checks.csv',table,['check','status','scope','detail'])

def authorize(config,pins):
    check(config['mode'] in ['AUDIT_ONLY','BUILD'],'mode must be AUDIT_ONLY or BUILD')
    if config['mode']=='AUDIT_ONLY':return None
    expected=pins.get('accepted_time_policy_sha256')
    check(bool(expected),'BUILD unavailable: no accepted time-policy hash exists for this source. Use the reviewed notebook/configuration, not edited pins.')
    path=Path(config['time_policy_path']);check(path.is_file() and sha(path)==expected,'Time policy missing/hash mismatch')
    policy=json.loads(path.read_text(encoding='utf-8'))
    check(policy.get('source_data_manifest_sha256')==pins['data_files_manifest_sha256'],'Time policy source mismatch')
    check(policy.get('approved_for_windows') is True,'Policy does not authorize windows')
    if policy.get('clock')=='SOURCE_COORDINATE_FIXED_GRID_ASSUMPTION':
        check(policy.get('approval_scope')=='CONDITIONAL_SOURCE_COORDINATE_EXPERIMENT','Incorrect operational scope')
        check(policy.get('source_semantics_verified') is False and policy.get('interval_label')=='UNRESOLVED_SOURCE_LABEL','Operational assumption must not be relabelled verified clock/endpoint')
        check(policy.get('protocol_revision')==4 and policy.get('protocol_canonical_sha256')==pins.get('protocol_canonical_sha256'),'Operational policy/protocol mismatch')
        check(bool(policy.get('assumptions')) and bool(policy.get('limitations')),'Missing declared assumptions/limitations')
    else:
        check(policy.get('clock')=='FIXED_UTC' and policy.get('source_semantics_verified') is True and policy.get('interval_label') in ['START','END'],'Unsupported or unverified clock mapping; no silent local/DST conversion')
    return policy

def quality_audit(spark,root,out,scratch,protocol,pins,buckets=64):
    from pyspark.sql import functions as F
    records=intervals(protocol)
    # Only timestamps and IDs are read in AUDIT_ONLY. No real energy windows or feature samples exported.
    source=spark.read.parquet(str(root/'silver')).select('meter_id','source_timestamp')
    check(source.schema['source_timestamp'].dataType.simpleString()=='timestamp_ntz','Keep source NTZ')
    ix=indexed(source)
    checkpoint=scratch/'coordinate_readiness_index'
    ix.select('meter_id','source_timestamp','history_position','delta1','coordinate_eligible48','coordinate_eligible336','reason48','reason336').write.mode('errorifexists').parquet(str(checkpoint))
    ix=spark.read.parquet(str(checkpoint))
    totals=ix.agg(F.count('*').alias('rows'),F.countDistinct('meter_id').alias('meters'),
        F.sum(F.when(F.col('delta1')<=0,1).otherwise(0)).alias('nonpositive_deltas'),
        F.sum(F.when((F.col('delta1')%1800)!=0,1).otherwise(0)).alias('off_grid_deltas'),
        F.sum(F.when(F.col('coordinate_eligible48'),1).otherwise(0)).alias('coordinate_eligible48'),
        F.sum(F.when(F.col('coordinate_eligible336'),1).otherwise(0)).alias('coordinate_eligible336'),
        F.sum(F.when(F.col('coordinate_eligible336')&~F.col('coordinate_eligible48'),1).otherwise(0)).alias('subset_violations')).first().asDict()
    check(totals['rows']==pins['expected']['rows'] and totals['meters']==pins['expected']['meters'],'Source totals differ')
    check(totals['nonpositive_deltas']==0 and totals['off_grid_deltas']==0 and totals['subset_violations']==0,'Invalid coordinate order/grid/common subset')
    dump(out/'coordinate_readiness_summary.json',totals)
    csv_frame(out/'coordinate_readiness_by_bucket.csv',ix.withColumn('meter_bucket',F.pmod(F.xxhash64('meter_id'),F.lit(buckets))).groupBy('meter_bucket').agg(F.count('*').alias('source_rows'),F.sum(F.when(F.col('coordinate_eligible336'),1).otherwise(0)).alias('eligible336')).orderBy('meter_bucket'))
    bounds=spark.createDataFrame(records).withColumn('start_ts',F.expr('cast(start as timestamp_ntz)')).withColumn('end_ts',F.expr('cast(end as timestamp_ntz)'))
    joined=ix.join(F.broadcast(bounds),(F.col('source_timestamp')>=F.col('start_ts'))&(F.col('source_timestamp')<F.col('end_ts')))
    grouped=joined.groupBy('fold','role','meter_id').agg(F.count('*').alias('source_rows'),
       *[F.sum(F.when(F.col('reason'+str(n))==reason,1).otherwise(0)).alias(reason.lower()+str(n)) for n in [48,336] for reason in ['WARMUP','GAP_IN_ACCEPTED_HISTORY','ELIGIBLE']])
    csv_frame(out/'coordinate_readiness_by_meter_split.csv',grouped.orderBy('fold','role','meter_id'))
    with (out/'coordinate_readiness_by_meter_split.csv').open(encoding='utf-8-sig') as f:rows=list(csv.DictReader(f))
    result=[]
    for r in records:
        cohort=[x for x in rows if x['fold']==r['fold'] and x['role']==r['role']]
        fields=['source_rows']+[reason+str(n) for n in [48,336] for reason in ['warmup','gap_in_accepted_history','eligible']]
        rec={**r,**{k:sum(int(x[k]) for x in cohort) for k in fields}}
        for n in [48,336]:check(rec['source_rows']==rec['warmup'+str(n)]+rec['gap_in_accepted_history'+str(n)]+rec['eligible'+str(n)],'Readiness ledger does not close')
        expected=next(x for x in pins['split_rows'] if x['fold']==r['fold'] and x['role']==r['role'])
        check(rec['source_rows']==int(expected['observed_rows']),'NB03 source split count differs')
        check(rec['eligible336']<=rec['eligible48'],'Common336 not subset of48')
        rec['coordinate_retention336_percent']=100*rec['eligible336']/rec['source_rows'] if rec['source_rows'] else 0.
        result.append(rec)
    rows_csv(out/'coordinate_readiness_by_split.csv',result,list(result[0]))
    return totals

def fingerprint_keys(frame,buckets):
    from pyspark.sql import functions as F
    d=frame.select('meter_id','source_timestamp').withColumn('meter_bucket',F.pmod(F.xxhash64('meter_id'),F.lit(buckets)))
    def part(rows):
        current=None;h=None;n=0
        for r in rows:
            bucket=int(r.meter_bucket)
            if bucket!=current:
                if h is not None:yield {'bucket':current,'rows':n,'sha256':h.hexdigest()}
                current=bucket;h=hashlib.sha256();n=0
            key=json.dumps([r.meter_id,r.source_timestamp.isoformat(timespec='seconds')],ensure_ascii=False,separators=(',',':')).encode()+b'\n'
            h.update(key);n+=1
        if h is not None:yield {'bucket':current,'rows':n,'sha256':h.hexdigest()}
    rows=d.repartition(buckets,'meter_bucket').sortWithinPartitions('meter_bucket','meter_id','source_timestamp').rdd.mapPartitions(part).collect()
    check(len({r['bucket'] for r in rows})==len(rows),'A bucket was split between partitions')
    rows=sorted(rows,key=lambda x:x['bucket']);payload=json.dumps(rows,sort_keys=True,separators=(',',':')).encode()
    return {'encoding':'Per bucket sorted [meter_id,source-naive ISOseconds] JSONlines; SHA256 of sorted bucket summaries; nonempty buckets only','buckets':buckets,'parts':rows,'rows':sum(r['rows'] for r in rows),'key_manifest_sha256':hashlib.sha256(payload).hexdigest()}

def build_monolithic_reference(spark,root,data,out,protocol,pins,config,policy,expected_common):
    from pyspark.sql import functions as F
    check(expected_common>0,'No common336candidate exists')
    check(shutil.disk_usage(data).free>=config['minimum_build_free_gib']*1024**3,'Insufficient free disk for BUILD; use resource pilot, never silently sample')
    frame=feature_frame(spark.read.parquet(str(root/'silver')))
    frame=frame.withColumn('meter_bucket',F.pmod(F.xxhash64('meter_id'),F.lit(config['meter_buckets'])))
    frame.repartition(config['output_partitions'],'meter_bucket').write.mode('errorifexists').partitionBy('meter_bucket').parquet(str(data/'common_features'))
    materialized=spark.read.parquet(str(data/'common_features'))
    bad=None
    for name in FEATURE_SPEC['columns']+['target_kwh']:
        flag=F.col(name).isNull()|F.isnan(name)|(F.abs(name)==float('inf'))
        bad=flag if bad is None else (bad|flag)
    check(materialized.filter(bad).limit(1).count()==0,'Nonfinite feature or target')
    check(materialized.count()==expected_common,'Materialized common count differs from readiness audit')
    csv_frame(out/'built_feature_samples.csv',materialized.orderBy('meter_id','source_timestamp').limit(24))
    (data/'time_policy.json').write_bytes(Path(config['time_policy_path']).read_bytes())
    check(sha(data/'time_policy.json')==pins['accepted_time_policy_sha256'],'Published DATA policy digest differs')
    fingerprints=fingerprint_keys(materialized,config['meter_buckets']);dump(out/'common_key_fingerprints.json',fingerprints)
    per_phase=[]
    for r in intervals(protocol):
        selected=materialized.filter((F.col('source_timestamp')>=F.lit(r['start']).cast('timestamp_ntz'))&(F.col('source_timestamp')<F.lit(r['end']).cast('timestamp_ntz')))
        keys=fingerprint_keys(selected,config['meter_buckets'])
        dump(out/('keys_'+r['fold']+'_'+r['role']+'.json'),keys)
        per_phase.append({**r,'rows':keys['rows'],'key_manifest_sha256':keys['key_manifest_sha256']})
    rows_csv(out/'common_keys_by_split.csv',per_phase,list(per_phase[0]))
    files=[{'path':f.relative_to(data).as_posix(),'bytes':f.stat().st_size,'sha256':sha(f)} for f in sorted(data.rglob('*.parquet'))]
    dump(out/'output_data_files.json',files)
    dump(data/'FEATURE_DATA_MANIFEST.json',{'status':'BUILT_UNDER_PINNED_TIME_POLICY','source_data_manifest_sha256':pins['data_files_manifest_sha256'],
      'time_policy_sha256':pins['accepted_time_policy_sha256'],'interval_label':policy['interval_label'],
      'clock':policy['clock'],'source_semantics_verified':policy.get('source_semantics_verified',False),
      'interpretation_scope':policy.get('approval_scope','VERIFIED_FIXED_CLOCK_MAPPING'),'limitations':policy.get('limitations',[]),
      'key_manifest_sha256':fingerprints['key_manifest_sha256'],'output_files_manifest_sha256':sha(out/'output_data_files.json'),
      'feature_spec_sha256':sha(out/'feature_spec.json'),'rows':fingerprints['rows'],'dense_history_arrays_created':False,
      'fitted_scalers_created':False,'source_silver_required_for_history':True,'input_data_is_read_only':True})
    return fingerprints['rows']

def build(spark,root,data,out,protocol,pins,config,policy,expected_common):
    check(spark is None,'Stop audit Spark before bounded BUILD; no simultaneous global shuffle')
    from bounded_feature_build import build as bounded_build
    return bounded_build(root,data,out,Path(config['owned_scratch']),protocol,pins,config,policy,expected_common)

def run(config,pins,protocol):
    name='RENEWAL_04_'+datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%S_%fZ');base=Path(config['output_root']);base.mkdir(parents=True,exist_ok=True)
    out=base/name;out.mkdir();scratch=base/(name+'_SCRATCH');scratch.mkdir();data=base/(name+'_DATA');started=time.perf_counter();spark=None;rc=0
    dump(out/'config.json',config);dump(out/'input_pins.json',pins);dump(out/'protocol.json',protocol);dump(out/'feature_spec.json',FEATURE_SPEC)
    try:
        canonical=json.dumps(protocol,ensure_ascii=False,sort_keys=True,separators=(',',':')).encode()
        check(hashlib.sha256(canonical).hexdigest()==pins['protocol_canonical_sha256'],'Protocol differs from pinned execution revision')
        policy=authorize(config,pins)
        if policy is not None:dump(out/'time_policy.json',policy)
        root,marker=resolve(config,pins);dump(out/'resolved_input.json',{'root':str(root),'marker':marker});n=verify_files(root,pins,out)
        check(shutil.disk_usage(base).free>=config['minimum_audit_free_gib']*1024**3,'Insufficient scratch disk for full-source audit')
        dump(out/'disk_at_start.json',dict(zip(['total','used','free'],shutil.disk_usage(base))))
        from pyspark.sql import SparkSession
        audit_local=scratch/'audit_spark';audit_local.mkdir();os.environ['SPARK_LOCAL_DIRS']=str(audit_local)
        spark=(SparkSession.builder.master(config['spark_master']).appName('Renewal04CausalReadiness').config('spark.driver.memory','6g')
          .config('spark.sql.session.timeZone','UTC').config('spark.sql.shuffle.partitions',str(config['shuffle_partitions']))
          .config('spark.local.dir',str(audit_local)).config('spark.sql.adaptive.enabled','true').getOrCreate())
        dump(out/'environment.json',{'python':sys.version,'spark':spark.version,'spark_conf':dict(spark.sparkContext.getConf().getAll()),'time_scope':'NTZ source coordinates; no clock inference'})
        technical_fixture(spark,out)
        totals=quality_audit(spark,root,out,scratch,protocol,pins,config['meter_buckets'])
        from causal_features_results import figures
        figures(out)
        spark.stop();spark=None
        from bounded_feature_build import remove_owned
        remove_owned(scratch/'coordinate_readiness_index',scratch)
        remove_owned(audit_local,scratch)
        produced=0
        if config['mode']=='BUILD':
            data.mkdir();config['owned_scratch']=str(scratch)
            produced=build(None,root,data,out,protocol,pins,config,policy,totals['coordinate_eligible336'])
        dump(out/'NEXT_STAGE_CONTRACT.json',{'mode':config['mode'],'source_data_manifest_sha256':pins['data_files_manifest_sha256'],
          'operational_policy_accepted':policy is not None,'source_time_semantics_verified':bool(policy and policy.get('source_semantics_verified')),'model_data_created':config['mode']=='BUILD','training_authorized_by_this_run':False,
          'remaining_gates':'Audit built features/keys and measure actual TRAIN loader/model pilot before locking sampling/scalers/resource budget. Source documentary confirmation is optional under operational revision4; keep its uncertainty disclosed.',
          'coordinate_candidate_counts_are_not_approved_forecast_keys':config['mode']=='AUDIT_ONLY','scaler_fitting_deferred_until_actual_train_sample_locked':True,
          'missing_reason_scope':'Gaps in retained Silver; no fabricated attribution to RAW missing/conflict/DST when unavailable',
          'history_across_boundaries':'Use already observed history from before split boundaries; no arbitrary new burn-in each split',
          'data_path':str(data) if config['mode']=='BUILD' else None})
        result={'status':'COLLECTED_04_COORDINATE_READINESS_TIME_GATE_PENDING' if config['mode']=='AUDIT_ONLY' else 'PASS_04_FEATURE_BUILD_REQUIRES_ACCEPTANCE',
            'mode':config['mode'],'verified_files':n,'coordinate_totals':totals,'model_feature_rows_created':produced,'training_performed':False,'time_policy_accepted':policy is not None,'source_time_semantics_verified':bool(policy and policy.get('source_semantics_verified')),'policy_scope':policy.get('approval_scope') if policy else None}
    except Exception as e:
        rc=2;tr=traceback.format_exc();print(tr,flush=True);(out/'traceback.txt').write_text(tr,encoding='utf-8');result={'status':'BLOCKED_04','error':repr(e),'training_performed':False}
    finally:
        if spark is not None:spark.stop()
    result['elapsed_seconds_before_packaging']=time.perf_counter()-started;dump(out/'summary.json',result)
    for fname in ['causal_features.py','bounded_feature_build.py','causal_features_results.py','time_data_audit.py','temporal_protocol.py']:
        p=Path(__file__).with_name(fname)
        if p.is_file():(out/fname).write_bytes(p.read_bytes())
    dump(out/'MANIFEST.json',{'files':[{'path':p.name,'bytes':p.stat().st_size,'sha256':sha(p)} for p in sorted(out.iterdir()) if p.is_file()],'self_excluded':True})
    archive=base/(name+'_EVIDENCE.zip')
    with zipfile.ZipFile(archive,'w',zipfile.ZIP_DEFLATED) as z:
        for f in out.iterdir():
            if f.is_file():z.write(f,name+'/'+f.name)
    dump(config['result_pointer_path'],{'evidence_directory':str(out),'evidence_zip':str(archive),'status':result['status']})
    print(json.dumps(result,indent=2,default=str),'\nSEND ZIP:',archive,flush=True);return rc
if __name__=='__main__':sys.exit(run(*[json.loads(Path(p).read_text(encoding='utf-8')) for p in sys.argv[1:4]]))
