"""NB03: qualify chronological split rules using source-coordinate coverage only."""
from pathlib import Path
from datetime import datetime,timezone
import csv,json,os,sys,time,traceback,zipfile,hashlib
from time_data_audit import dump,sha,check,csv_frame,rows_csv,resolve,verify_files

def intervals(protocol):
    t=protocol['temporal_design'];start=t['train_start'];records=[]
    for f in t['development_folds']:
        edges=[start,f['train_end'],f['validation_stop_end'],f['validation_end']]
        check(all(datetime.fromisoformat(a)<datetime.fromisoformat(b) for a,b in zip(edges,edges[1:])),'Fold boundaries must increase')
        for role,a,b in zip(['TRAIN','VALIDATION_STOP','VALIDATION_SELECT'],edges,edges[1:]):
            records.append({'fold':f['id'],'role':role,'public_role':'TRAIN' if role=='TRAIN' else 'VALIDATION','start':a,'end':b})
    f=t['final_train_validation_test'];edges=[f['train_start'],f['train_end'],f['validation_end'],f['test_end']]
    check(all(datetime.fromisoformat(a)<datetime.fromisoformat(b) for a,b in zip(edges,edges[1:])),'Final boundaries must increase')
    check(all(datetime.fromisoformat(x['validation_end'])<=datetime.fromisoformat(f['validation_end']) for x in t['development_folds']),'Development overlaps final TEST')
    for role,a,b in zip(['TRAIN','VALIDATION','TEST'],edges,edges[1:]):records.append({'fold':'final','role':role,'public_role':role,'start':a,'end':b})
    check(len({(x['fold'],x['role']) for x in records})==len(records),'Repeated fold/role')
    for r in records:
        for edge in [r['start'],r['end']]:
            dt=datetime.fromisoformat(edge);check(dt.minute in [0,30] and dt.second==0 and dt.microsecond==0 and dt.tzinfo is None,'Source-coordinate bounds must be naive and on half-hour grid')
    return records

def classify_timestamp(ts,records,fold):
    d=datetime.fromisoformat(ts)
    return [r['role'] for r in records if r['fold']==fold and datetime.fromisoformat(r['start'])<=d<datetime.fromisoformat(r['end'])]

def coverage(spark,root,out,protocol,expected_rows,expected_meters):
    from pyspark.sql import functions as F
    records=intervals(protocol);rows_csv(out/'split_intervals.csv',records,['fold','role','public_role','start','end'])
    frame=spark.read.parquet(str(root/'silver')).select('meter_id','source_timestamp')
    check(frame.schema['source_timestamp'].dataType.simpleString()=='timestamp_ntz','Keep source coordinates NTZ')
    glob=frame.agg(F.count('*').alias('rows'),F.countDistinct('meter_id').alias('meters'),F.min('source_timestamp').alias('first'),F.max('source_timestamp').alias('last')).first().asDict()
    check(glob['rows']==expected_rows and glob['meters']==expected_meters,'Source counts changed')
    dump(out/'source_envelope.json',glob)
    meter=frame.groupBy('meter_id').agg(F.min('source_timestamp').alias('meter_first'),F.max('source_timestamp').alias('meter_last'))
    # The broadcast interval table is tiny. Expanding TRAIN windows deliberately share rows.
    bounds=spark.createDataFrame(records).withColumn('start_ts',F.expr('cast(start as timestamp_ntz)')).withColumn('end_ts',F.expr('cast(end as timestamp_ntz)'))
    joined=frame.join(F.broadcast(bounds),(F.col('source_timestamp')>=F.col('start_ts')) & (F.col('source_timestamp')<F.col('end_ts')))
    counted=joined.groupBy('fold','role','meter_id').agg(F.count('*').alias('observed_rows'),F.min('source_timestamp').alias('observed_first'),F.max('source_timestamp').alias('observed_last'))
    # Denominator is intersection with observed meter span, not official enrolment or model eligibility.
    panel=meter.crossJoin(F.broadcast(bounds))
    panel=panel.withColumn('span_start',F.greatest('meter_first','start_ts')).withColumn('span_end',F.least(F.expr('meter_last + INTERVAL 30 MINUTES'),F.col('end_ts')))
    panel=panel.withColumn('in_span_coordinate_slots',F.greatest(F.lit(0),(F.unix_timestamp('span_end')-F.unix_timestamp('span_start'))/1800).cast('long'))
    panel=panel.join(counted,['fold','role','meter_id'],'left').fillna({'observed_rows':0})
    panel=panel.withColumn('missing_in_span_slots',F.col('in_span_coordinate_slots')-F.col('observed_rows'))
    selected=panel.select('fold','role','public_role','meter_id','start','end','observed_rows','in_span_coordinate_slots','missing_in_span_slots','observed_first','observed_last')
    plan=selected._jdf.queryExecution().executedPlan().toString()
    (out/'coverage_query_plan.txt').write_text(plan,encoding='utf-8')
    csv_frame(out/'coverage_by_meter_and_split.csv',selected.orderBy('fold','role','meter_id'))
    with (out/'coverage_by_meter_and_split.csv').open(encoding='utf-8-sig') as f:table=list(csv.DictReader(f))
    check(all(int(r['missing_in_span_slots'])>=0 for r in table),'Count exceeds unique coordinate-span denominator')
    summary=[];sets={}
    for interval in records:
        cohort=[r for r in table if r['fold']==interval['fold'] and r['role']==interval['role']]
        check(len(cohort)==expected_meters,'Incomplete per-meter panel')
        sets[(interval['fold'],interval['role'])]={r['meter_id'] for r in cohort if int(r['observed_rows'])>0}
        n=sum(int(r['observed_rows']) for r in cohort);den=sum(int(r['in_span_coordinate_slots']) for r in cohort)
        check(n>0,'Empty interval: '+str(interval))
        slots=int((datetime.fromisoformat(interval['end'])-datetime.fromisoformat(interval['start'])).total_seconds()/1800)
        populated=[r for r in cohort if int(r['observed_rows'])>0]
        summary.append({**interval,'observed_rows':n,'observed_meters':len(populated),'span_intersecting_meters':sum(int(r['in_span_coordinate_slots'])>0 for r in cohort),
            'in_span_coordinate_slots':den,'missing_in_span_slots':den-n,'in_span_coverage_percent':100*n/den if den else None,
            'full_panel_slots':slots*expected_meters,'full_panel_coverage_percent':100*n/(slots*expected_meters),
            'observed_first':min(r['observed_first'] for r in populated),'observed_last':max(r['observed_last'] for r in populated)})
    rows_csv(out/'split_coverage_summary.csv',summary,list(summary[0]))
    identities=[];novel=[]
    for fold in sorted({r['fold'] for r in records}):
        ss=[x for x in summary if x['fold']==fold];covered=sum(x['observed_rows'] for x in ss)
        check(covered<=glob['rows'],'Within-fold partitions overlap')
        if fold=='final':check(covered==glob['rows'],'Final planned range does not cover the accepted source; review boundaries')
        identities.append({'fold':fold,'rows_in_disjoint_intervals':covered,'rows_outside_fold_range':glob['rows']-covered,'source_rows':glob['rows']})
        train=sets[(fold,'TRAIN')]
        for x in ss:
            if x['role']!='TRAIN':
                unknown=sorted(sets[(fold,x['role'])]-train)
                novel.extend({'fold':fold,'role':x['role'],'meter_id':m} for m in unknown)
                x['meters_without_fold_train_rows']=len(unknown)
    rows_csv(out/'fold_row_conservation.csv',identities,list(identities[0]))
    rows_csv(out/'meters_without_fold_train.csv',novel,['fold','role','meter_id'])
    # Write again to include the TRAIN-exposure count; CSV has a stable union of columns.
    fields=list(dict.fromkeys(k for r in summary for k in r))
    rows_csv(out/'split_coverage_summary.csv',summary,fields)
    samples=[]
    for r in records:
        for edge,expected_role in [(r['start'],r['role']),(r['end'],None)]:
            hit=classify_timestamp(edge,records,r['fold'])
            check((r['role'] in hit)==(expected_role is not None),'Half-open boundary test failed')
            samples.append({'fold':r['fold'],'interval_role':r['role'],'boundary':edge,'kind':'start_included' if expected_role else 'end_excluded','assigned_roles':','.join(hit) or 'OUTSIDE'})
    rows_csv(out/'boundary_rule_checks.csv',samples,list(samples[0]))
    return summary,identities

def run(config,pins,protocol):
    name='RENEWAL_03_'+datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%S_%fZ');base=Path(config['output_root']);base.mkdir(parents=True,exist_ok=True);out=base/name;out.mkdir();started=time.perf_counter();spark=None;rc=0
    dump(out/'config.json',config);dump(out/'accepted_inputs.json',pins);dump(out/'protocol.json',protocol)
    try:
        canonical=json.dumps(protocol,ensure_ascii=False,sort_keys=True,separators=(',',':')).encode()
        check(hashlib.sha256(canonical).hexdigest()==pins['protocol_canonical_sha256'],'Protocol differs from reviewed proposal')
        root,marker=resolve(config,pins);dump(out/'resolved_input.json',{'data_root':str(root),'marker':marker});nfiles=verify_files(root,pins,out)
        from pyspark.sql import SparkSession
        spark=(SparkSession.builder.master(config['spark_master']).appName('Renewal03ChronologicalProtocol')
           .config('spark.driver.memory','6g').config('spark.sql.session.timeZone','UTC').config('spark.sql.shuffle.partitions',str(config['shuffle_partitions'])).config('spark.sql.adaptive.enabled','true').getOrCreate())
        dump(out/'environment.json',{'python':sys.version,'spark':spark.version,'spark_conf':dict(spark.sparkContext.getConf().getAll()),'source_time':'NTZ coordinates; no UTC claim'})
        summaries,identities=coverage(spark,root,out,protocol,pins['expected']['rows'],pins['expected']['meters']);spark.stop();spark=None
        contract={'status':'PROVISIONAL_COORDINATE_SPLIT_SPECIFICATION','intervals':intervals(protocol),'interval_rule':'[start,end) in preserved source-naive coordinates',
          'source_data_manifest_sha256':pins['data_files_manifest_sha256'],'protocol_canonical_sha256':pins['protocol_canonical_sha256'],
          'source_time_review':pins['source_time_review'],'window_creation_authorized':False,'training_authorized':False,
          'evaluation_keys_created':False,'next_gate':'Approve source-time/interval policy; requalify bounds if interpretation changes; NB04 must then construct immutable common eligible forecast keys',
          'coverage_definitions':{'observed_rows':'Accepted source records in each interval, not model windows','in_span_coordinate_slots':'Slots in intersection of interval and each meter observed first/last span','full_panel_slots':'All accepted meters times all nominal coordinate slots; includes pre-entry and post-exit periods'},
          'new_meter_policy':'Retain and report meters absent from fold TRAIN at data stage. Later models must declare support; do not silently discard model-specific rows.',
          'history_policy':'Allow already observed pre-boundary history when constructing one-step windows; no automatic336-step burn-in at every split',
          'selection_policy':protocol['temporal_design']['selection'],'final_fit_recipe':protocol['temporal_design']['final_train_validation_test']['final_fit_recipe'],
          'learned_transforms':'Fit each fold TRAIN only; no feature/scaler/learning happens in03',
          'test_access':'This notebook counts timestamps and meters in proposed TEST; no energy outcomes, model errors or tuning computed',
          'partial_boundary_periods':'Keep published proposed end bounds; report observed last timestamp and coverage, do not invent full-day/month observations'}
        dump(out/'SPLIT_CONTRACT.json',contract)
        from temporal_protocol_results import figures
        figures(out)
        result={'status':'COLLECTED_03_SPLIT_COVERAGE_COMPLETE_TIME_REVIEW_PENDING','verified_files':nfiles,'folds':len(identities),'intervals':len(summaries),
          'windows_created':False,'training_performed':False,'test_model_metrics_read':False,'source_time_gate_passed':False,
          'meaning':'Split proposal executed and coverage measured. Full protocol gate awaits time semantics plus common eligible keys in04.'}
    except Exception as e:
        rc=2;tr=traceback.format_exc();print(tr,flush=True);(out/'traceback.txt').write_text(tr,encoding='utf-8');result={'status':'BLOCKED_03_TECHNICAL_CHECK','error':repr(e),'training_performed':False}
    finally:
        if spark is not None:spark.stop()
    result['elapsed_seconds_before_packaging']=time.perf_counter()-started;dump(out/'summary.json',result)
    for fname in ['temporal_protocol.py','temporal_protocol_results.py','time_data_audit.py']:
        p=Path(__file__).with_name(fname)
        if p.is_file():(out/fname).write_bytes(p.read_bytes())
    dump(out/'MANIFEST.json',{'files':[{'path':f.name,'bytes':f.stat().st_size,'sha256':sha(f)} for f in sorted(out.iterdir()) if f.is_file()],'self_excluded':True})
    archive=base/(name+'_EVIDENCE.zip')
    with zipfile.ZipFile(archive,'w',zipfile.ZIP_DEFLATED) as z:
        for f in out.iterdir():
            if f.is_file():z.write(f,name+'/'+f.name)
    dump(config['result_pointer_path'],{'evidence_directory':str(out),'evidence_zip':str(archive),'status':result['status']})
    print(json.dumps(result,indent=2,default=str),'\nSEND ZIP:',archive,flush=True);return rc
if __name__=='__main__':sys.exit(run(*[json.loads(Path(p).read_text(encoding='utf-8')) for p in sys.argv[1:4]]))
