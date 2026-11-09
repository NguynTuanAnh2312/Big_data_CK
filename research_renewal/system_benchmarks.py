"""NB06: matched TRAIN source workloads, repeated single-machine Spark/format/layout tests."""
from pathlib import Path
from datetime import datetime,timezone
import csv,gc,hashlib,json,math,random,shutil,statistics,sys,time,traceback,zipfile
from time_data_audit import dump,sha,check,csv_frame,rows_csv,resolve,verify_files
from resource_pilot import Memory,hardware

PHYSICAL=['meter_id','source_timestamp','energy_kwh','tariff','raw_multiplicity']
LOGICAL=PHYSICAL+['year_month']
TS_FORMAT='yyyy-MM-dd HH:mm:ss.SSSSSS'

def month(path):
    parts=[x.split('=',1)[1] for x in Path(path).parts if x.startswith('year_month=')]
    check(len(parts)==1,'Source file must have one year_month partition: '+str(path));return parts[0]

def select_files(root,pins,config,out):
    import pyarrow.parquet as pq
    start=pins['winter_train_interval']['start'];end=pins['winter_train_interval']['end']
    check(start.endswith('-01') and end.endswith('-01'),'File selection only supports whole-month TRAIN boundaries')
    inventory=[]
    for rec in pins['data_files']:
        if not rec['path'].startswith('silver/'):continue
        ym=month(rec['path'])
        if not start[:7]<=ym<end[:7]:continue
        p=root/rec['path'];metadata=pq.ParquetFile(p).metadata
        inventory.append({'path':rec['path'],'sha256':rec['sha256'],'bytes':rec['bytes'],'rows':metadata.num_rows,'year_month':ym,
          'selection_priority':hashlib.sha256((str(config['seed'])+'|'+rec['path']).encode()).hexdigest()})
    check(sum(x['rows'] for x in inventory)==pins['winter_train_source_rows'],'Footer TRAIN count differs from accepted03')
    inventory.sort(key=lambda x:(x['selection_priority'],x['path']))
    rows_csv(out/'native_train_file_inventory.csv',inventory,list(inventory[0]))
    selections={}
    for target in sorted(set(config['core_target_rows']+[config['format_target_rows']])):
        chosen=[];count=0
        for rec in inventory:
            chosen.append(rec);count+=rec['rows']
            if count>=target:break
        check(count>=target,'Requested cohort exceeds TRAIN source')
        selections[str(target)]={'target_rows':target,'actual_rows':count,'files':chosen}
    dump(out/'selected_cohorts.json',selections)
    return inventory,selections

def arrow_reference(root,cohort,filter_month=None):
    import pyarrow as pa,pyarrow.parquet as pq
    result={}
    for rec in cohort['files']:
        if filter_month is not None and rec['year_month']!=filter_month:continue
        for batch in pq.ParquetFile(root/rec['path']).iter_batches(batch_size=131072,columns=['meter_id','source_timestamp','energy_kwh']):
            table=pa.Table.from_batches([batch]).group_by('meter_id').aggregate([('energy_kwh','count'),('energy_kwh','sum'),('source_timestamp','min'),('source_timestamp','max')])
            for r in table.to_pylist():
                meter=r['meter_id'];value=result.setdefault(meter,{'meter_id':meter,'n':0,'energy_sum':0.,'first':r['source_timestamp_min'],'last':r['source_timestamp_max']})
                value['n']+=r['energy_kwh_count'];value['energy_sum']+=r['energy_kwh_sum'];value['first']=min(value['first'],r['source_timestamp_min']);value['last']=max(value['last'],r['source_timestamp_max'])
    return [result[k] for k in sorted(result)]

def compare(actual,reference):
    a={r['meter_id']:r for r in actual};b={r['meter_id']:r for r in reference}
    check(len(a)==len(actual) and set(a)==set(b),'Aggregate meter keys differ')
    maximum=0.
    for meter,r in a.items():
        q=b[meter];check(r['n']==q['n'] and str(r['first'])==str(q['first']) and str(r['last'])==str(q['last']),'Count or time bounds differ')
        check(math.isfinite(r['energy_sum']) and math.isfinite(q['energy_sum']),'Nonfinite aggregate sum')
        delta=abs(r['energy_sum']-q['energy_sum']);maximum=max(maximum,delta)
        check(math.isclose(r['energy_sum'],q['energy_sum'],rel_tol=1e-10,abs_tol=1e-8),'Aggregate sum differs beyond declared tolerance')
    return maximum

def session(cores,config,out,label):
    from pyspark.sql import SparkSession
    start=time.perf_counter()
    spark=(SparkSession.builder.master('local['+str(cores)+']').appName('Renewal06_'+label)
       .config('spark.driver.memory','6g').config('spark.sql.shuffle.partitions',str(config['shuffle_partitions']))
       .config('spark.sql.session.timeZone','UTC').config('spark.sql.adaptive.enabled','false')
       .config('spark.sql.parquet.compression.codec','snappy').getOrCreate())
    check(spark.sparkContext.master=='local['+str(cores)+']','Wrong active Spark master')
    startup=time.perf_counter()-start;warm=time.perf_counter();spark.range(1000).selectExpr('id%7 as k').groupBy('k').count().collect()
    dump(out/('session_'+label+'.json'),{'spark':spark.version,'master':spark.sparkContext.master,'startup_seconds':startup,
      'synthetic_warmup_seconds':time.perf_counter()-warm,'spark_conf':dict(spark.sparkContext.getConf().getAll())})
    return spark

def read_source(spark,root,cohort):
    return spark.read.parquet(*[str(root/r['path']) for r in cohort['files']])

def canonical(frame):
    from pyspark.sql import functions as F
    return frame.select(F.col('meter_id').cast('string').alias('meter_id'),F.col('source_timestamp').cast('timestamp_ntz').alias('source_timestamp'),
       F.col('energy_kwh').cast('double').alias('energy_kwh'),F.col('tariff').cast('string').alias('tariff'),F.col('raw_multiplicity').cast('long').alias('raw_multiplicity'))

def aggregate(frame,filter_month=None):
    from pyspark.sql import functions as F
    if filter_month is not None:frame=frame.filter(F.col('year_month')==filter_month)
    return frame.groupBy('meter_id').agg(F.count('*').alias('n'),F.sum('energy_kwh').alias('energy_sum'),F.min('source_timestamp').alias('first'),F.max('source_timestamp').alias('last'))

def trial(loader,reference,out,identifier,meta):
    with Memory() as memory:
        start=time.perf_counter();query=aggregate(loader(),meta.get('filter_month'));actual=[r.asDict() for r in query.collect()];seconds=time.perf_counter()-start
    error=compare(actual,reference)
    actual.sort(key=lambda r:r['meter_id']);rows_csv(out/(identifier+'_aggregates.csv'),actual,['meter_id','n','energy_sum','first','last'])
    (out/(identifier+'_plan.txt')).write_text(query._jdf.queryExecution().executedPlan().toString(),encoding='utf-8')
    rows=sum(r['n'] for r in actual)
    return {**meta,'trial_id':identifier,'actual_rows':rows,'seconds':seconds,'rows_per_second':rows/seconds,
       'sampled_process_tree_rss_bytes':memory.peak,'max_abs_sum_difference_vs_arrow':error,'reference_match':True}

def parity(left,right):
    # Exact multiset parity: includes every logical field and duplicate multiplicity, not just count/sum.
    a=left.select(*LOGICAL);b=right.select(*LOGICAL)
    check(a.schema.simpleString()==b.schema.simpleString(),'Logical schema differs')
    check(a.exceptAll(b).limit(1).count()==0 and b.exceptAll(a).limit(1).count()==0,'Full-row multiset differs')

def read_export(spark,path,fmt):
    if fmt=='parquet':return spark.read.parquet(str(path))
    schema='meter_id STRING,source_timestamp TIMESTAMP_NTZ,energy_kwh DOUBLE,tariff STRING,raw_multiplicity BIGINT'
    return spark.read.schema(schema).option('header',True).option('enforceSchema',False).option('mode','FAILFAST').option('timestampNTZFormat',TS_FORMAT).csv(str(path))

def file_stats(path,fmt):
    files=sorted(Path(path).rglob('*.csv' if fmt=='csv' else '*.parquet'))
    return {'files':len(files),'payload_bytes':sum(p.stat().st_size for p in files),'all_directory_bytes':sum(p.stat().st_size for p in Path(path).rglob('*') if p.is_file())}

def summarize(rows,out):
    groups={}
    for r in rows:groups.setdefault((r['family'],r['condition'],str(r['target_rows']),r['query']),[]).append(r)
    summary=[]
    for key,trials in sorted(groups.items()):
        values=[r['seconds'] for r in trials];n=trials[0]['actual_rows'];check(all(t['actual_rows']==n for t in trials),'Trial cohort changed')
        mean=statistics.mean(values)
        summary.append({'family':key[0],'condition':key[1],'target_rows':key[2],'query':key[3],'actual_rows':n,'repeats':len(values),'mean_seconds':mean,
           'sample_sd_seconds':statistics.stdev(values) if len(values)>1 else None,'median_seconds':statistics.median(values),
           'min_seconds':min(values),'max_seconds':max(values),'rows_per_second_at_mean_seconds':n/mean,
           'max_sampled_process_tree_rss_bytes':max(t['sampled_process_tree_rss_bytes'] for t in trials)})
    rows_csv(out/'timing_summary.csv',summary,list(summary[0]));return summary

def execute(config,pins,out,work):
    from pyspark.sql import functions as F
    check(config['repeats']>=1 and config['format_target_rows']>0,'Invalid configuration')
    root,marker=resolve(config,pins);dump(out/'resolved_input.json',{'data_root':str(root),'marker':marker});verify_files(root,pins,out)
    check(shutil.disk_usage(work).free>=config['minimum_free_gib']*1024**3,'Insufficient scratch disk')
    import pyarrow
    environment=hardware();environment['libraries']['pyarrow']=pyarrow.__version__;dump(out/'hardware.json',environment)
    inventory,cohorts=select_files(root,pins,config,out)
    chosen=cohorts[str(config['format_target_rows'])];filter_month=config['filter_month'] or min(r['year_month'] for r in chosen['files'])
    check(filter_month in {r['year_month'] for r in chosen['files']},'Filter month has no rows in cohort')
    dump(out/'workload_contract.json',{'query':'groupBy meter: count,sum(energy),min/max source timestamp; collect','filter_month':filter_month,
       'source_scope':'Whole accepted files strictly in winter TRAIN months; hashed-priority file cohort, not a representative forecast sample',
       'numeric_tolerance':{'sum_rtol':1e-10,'sum_atol_kwh':1e-8},'full_row_parity':'Bidirectional exceptAll on6logical fields',
       'cache':'Source SHA and Arrow reference scans plus parity warm file/OS caches. No cold-cache claim; no explicit persist of timed workload.',
       'timing':'DataFrame construction+aggregation+collect; excludes startup/warmup/reference/hash/parity/export/plan-save times',
       'memory':'Process-tree RSS sampled100ms; not system peak, may double-count shared memory',
       'single_machine_only':True,'no_time_gate_or_model_training_approval':True})
    references={};started=time.perf_counter()
    for target,cohort in cohorts.items():
        ref=arrow_reference(root,cohort);check(sum(x['n'] for x in ref)==cohort['actual_rows'],'Arrow footer/reference row count differs')
        references[target]=ref;rows_csv(out/('reference_'+target+'_all.csv'),ref,['meter_id','n','energy_sum','first','last'])
    month_ref=arrow_reference(root,chosen,filter_month);check(bool(month_ref),'Empty month query');rows_csv(out/'reference_filtered_month.csv',month_ref,['meter_id','n','energy_sum','first','last'])
    dump(out/'reference_preflight.json',{'seconds':time.perf_counter()-started,'method':'Independent Arrow streaming batch groupby with driver merge; bounded per-meter aggregates'})
    trials=[];rng=random.Random(config['seed']);core_order=list(config['cores']);rng.shuffle(core_order)
    for core in core_order:
        spark=session(core,config,out,'core'+str(core))
        try:
            for repeat in range(1,config['repeats']+1):
                sizes=list(config['core_target_rows']);rng.shuffle(sizes)
                for target in sizes:
                    cohort=cohorts[str(target)];identifier='core_c'+str(core)+'_n'+str(target)+'_r'+str(repeat)
                    print('RUN',identifier,flush=True)
                    trials.append(trial(lambda:read_source(spark,root,cohort),references[str(target)],out,identifier,
                       {'family':'core','condition':'local['+str(core)+']','cores':core,'target_rows':target,'query':'all','filter_month':None,'repeat':repeat}))
                    rows_csv(out/'raw_trials.csv',trials,list(trials[0]))
        finally:spark.stop()
    spark=session(config['export_cores'],config,out,'format_layout');storage=[];parities=[]
    try:
        source=canonical(read_source(spark,root,chosen)).withColumn('year_month',F.date_format('source_timestamp','yyyy-MM'))
        paths={}
        for fmt in ['csv','parquet']:
            path=work/('format_'+fmt);started=time.perf_counter();writer=source.repartition(config['format_partitions']).write.mode('errorifexists').partitionBy('year_month')
            if fmt=='csv':writer.option('header',True).option('timestampNTZFormat',TS_FORMAT).csv(str(path))
            else:writer.parquet(str(path))
            seconds=time.perf_counter()-started;paths[fmt]=path
            stats=file_stats(path,fmt);storage.append({'condition':'format_'+fmt,'write_seconds':seconds,**stats})
            started=time.perf_counter();parity(source,read_export(spark,path,fmt));parities.append({'condition':'format_'+fmt,'exact_multiset_match':True,'seconds':time.perf_counter()-started})
        for repeat in range(1,config['repeats']+1):
            conditions=[(fmt,q) for fmt in ['csv','parquet'] for q in ['all','month']];rng.shuffle(conditions)
            for fmt,q in conditions:
                identifier='format_'+fmt+'_'+q+'_r'+str(repeat);print('RUN',identifier,flush=True)
                trials.append(trial(lambda:read_export(spark,paths[fmt],fmt),references[str(config['format_target_rows'])] if q=='all' else month_ref,out,identifier,
                    {'family':'format','condition':fmt,'cores':config['export_cores'],'target_rows':config['format_target_rows'],'query':q,'filter_month':None if q=='all' else filter_month,'repeat':repeat}))
                rows_csv(out/'raw_trials.csv',trials,list(trials[0]))
        layouts={}
        small=work/'layout_many';started=time.perf_counter();source.repartition(config['many_files']).write.mode('errorifexists').parquet(str(small));seconds=time.perf_counter()-started
        layouts['many_files']=small;storage.append({'condition':'layout_many_files','write_seconds':seconds,**file_stats(small,'parquet')})
        compact=work/'layout_compact';started=time.perf_counter();spark.read.parquet(str(small)).coalesce(config['compact_files']).write.mode('errorifexists').parquet(str(compact));seconds=time.perf_counter()-started
        layouts['compacted']=compact;storage.append({'condition':'layout_compacted','write_seconds':seconds,**file_stats(compact,'parquet')})
        for label,path in layouts.items():
            started=time.perf_counter();parity(source,spark.read.parquet(str(path)));parities.append({'condition':'layout_'+label,'exact_multiset_match':True,'seconds':time.perf_counter()-started})
        for repeat in range(1,config['repeats']+1):
            conditions=[(label,q) for label in layouts for q in ['all','month']];rng.shuffle(conditions)
            for label,q in conditions:
                identifier='layout_'+label+'_'+q+'_r'+str(repeat);print('RUN',identifier,flush=True)
                trials.append(trial(lambda:spark.read.parquet(str(layouts[label])),references[str(config['format_target_rows'])] if q=='all' else month_ref,out,identifier,
                    {'family':'layout','condition':label,'cores':config['export_cores'],'target_rows':config['format_target_rows'],'query':q,'filter_month':None if q=='all' else filter_month,'repeat':repeat}))
                rows_csv(out/'raw_trials.csv',trials,list(trials[0]))
    finally:spark.stop()
    rows_csv(out/'storage_and_preparation.csv',storage,list(storage[0]));rows_csv(out/'full_row_parity.csv',parities,list(parities[0]))
    expected=config['repeats']*(len(config['cores'])*len(config['core_target_rows'])+8);check(len(trials)==expected,'Incomplete trial matrix')
    summaries=summarize(trials,out)
    fingerprints=[{'path':p.relative_to(work).as_posix(),'bytes':p.stat().st_size,'sha256':sha(p)} for p in sorted(work.rglob('*')) if p.is_file() and p.suffix in ['.csv','.parquet']]
    dump(out/'generated_workload_files.json',fingerprints)
    rows_csv(out/'inherited_stage_wall_times.csv',pins['inherited_stage_timings'],list(pins['inherited_stage_timings'][0]))
    dump(out/'interpretation_limits.json',{'native_input_profile':'File metadata from accepted winter TRAIN source; controlled many/compact layouts are generated copies, not a claim that native input is pathological',
      'format':'Practical ParquetSnappy versus uncompressed CSV; same schema/rows/month partitioning, not a codec-isolated comparison',
      'layout':'Both flat Parquet layouts retain same logical fields; row-group clustering/layout may also differ; do not claim file count is the sole causal mechanism',
      'core':'Randomized core-block order and condition order, one hardware allocation; JVM/session effects remain; not independent-machine replicates or multi-node scaling',
      'etl':'One-off export/compaction costs measured here. NB01 source rebuild wall time inherited with its actual scope; separate allocations must not be summed as a new end-to-end measurement',
      'pending':'RAW-to-approved-feature full end-to-end measurement awaits time policy and NB04 production BUILD; no such completion claim in06',
      'performance_not_accuracy':True,'time_policy_approved':False,'final_budget_locked':False})
    return {'completed_trials':len(trials),'summary_rows':len(summaries),'core_block_order':core_order,'source_train_files':len(inventory),'format_cohort_rows':chosen['actual_rows'],'filter_month':filter_month,'all_trial_results_match_arrow':True,'all_four_multiset_checks_pass':True}

def run(config,pins):
    run_id='RENEWAL_06_'+datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%S_%fZ');base=Path(config['output_root']);base.mkdir(parents=True,exist_ok=True);out=base/run_id;out.mkdir();work=base/(run_id+'_WORKLOADS');work.mkdir();start=time.perf_counter();rc=0
    dump(out/'config.json',config);dump(out/'input_pins.json',pins)
    try:
        result=execute(config,pins,out,work)
        from system_benchmark_results import figures
        figures(out)
        result.update(status='PASS_06_MATCHED_TRAIN_SOURCE_BENCHMARKS',time_gate_passed=False,model_training_performed=False,full_raw_to_features_etl_measured=False)
        if not config['keep_generated_workloads']:
            check(work.resolve().parent==base.resolve() and work.name==run_id+'_WORKLOADS','Unsafe generated-workload cleanup path');shutil.rmtree(work)
        result['generated_workloads_retained']=config['keep_generated_workloads']
    except Exception as e:
        rc=2;tr=traceback.format_exc();print(tr,flush=True);(out/'traceback.txt').write_text(tr,encoding='utf-8');result={'status':'BLOCKED_06','error':repr(e),'generated_workloads_retained_for_diagnosis':True}
    result['elapsed_seconds_before_packaging']=time.perf_counter()-start;dump(out/'summary.json',result)
    for source_name in ['system_benchmarks.py','system_benchmark_results.py','time_data_audit.py','resource_pilot.py']:
        p=Path(__file__).with_name(source_name)
        if p.is_file():(out/source_name).write_bytes(p.read_bytes())
    dump(out/'MANIFEST.json',{'files':[{'path':p.name,'bytes':p.stat().st_size,'sha256':sha(p)} for p in sorted(out.iterdir()) if p.is_file()],'self_excluded':True})
    archive=base/(run_id+'_EVIDENCE.zip')
    with zipfile.ZipFile(archive,'w',zipfile.ZIP_DEFLATED) as z:
        for p in out.iterdir():
            if p.is_file():z.write(p,run_id+'/'+p.name)
    dump(config['result_pointer_path'],{'evidence_directory':str(out),'evidence_zip':str(archive),'status':result['status']})
    print(json.dumps(result,indent=2),'\nSEND ZIP:',archive,flush=True);return rc
if __name__=='__main__':sys.exit(run(*[json.loads(Path(p).read_text(encoding='utf-8')) for p in sys.argv[1:3]]))
