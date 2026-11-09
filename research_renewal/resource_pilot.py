"""NB05 resource calibration: real TRAIN-coordinate IO, explicitly synthetic compute kernels."""
from pathlib import Path
from contextlib import contextmanager
import gc,hashlib,json,math,os,platform,statistics,sys,threading,time,traceback,zipfile
from time_data_audit import dump,sha,check,csv_frame,rows_csv,resolve,verify_files

class Memory:
    def __init__(self):self.peak=0;self.stop=threading.Event();self.thread=None
    def sample(self):
        import psutil
        process=psutil.Process()
        while not self.stop.is_set():
            total=0
            for p in [process]+process.children(recursive=True):
                try:total+=p.memory_info().rss
                except (psutil.NoSuchProcess,psutil.AccessDenied):pass
            self.peak=max(self.peak,total);self.stop.wait(.1)
    def __enter__(self):
        import psutil
        self.peak=psutil.Process().memory_info().rss
        self.thread=threading.Thread(target=self.sample,daemon=True);self.thread.start();return self
    def __exit__(self,*args):self.stop.set();self.thread.join()

def hardware():
    import psutil,shutil,importlib.metadata
    d={'python':sys.version,'platform':platform.platform(),'logical_cpus':psutil.cpu_count(),'physical_cpus':psutil.cpu_count(logical=False),
       'ram_bytes':psutil.virtual_memory().total,'free_disk_bytes':shutil.disk_usage(Path.cwd()).free,'libraries':{}}
    for name in ['numpy','pandas','matplotlib','psutil','pyspark','torch','lightgbm']:
        try:d['libraries'][name]=importlib.metadata.version(name)
        except importlib.metadata.PackageNotFoundError:d['libraries'][name]='NOT_INSTALLED'
    try:
        import torch
        d['cuda_available']=torch.cuda.is_available();d['gpus']=[{'index':i,'name':torch.cuda.get_device_name(i),'total_memory_bytes':torch.cuda.get_device_properties(i).total_memory} for i in range(torch.cuda.device_count())]
    except Exception as e:d['cuda_probe_error']=repr(e)
    return d

def train_io(config,pins,out):
    from pyspark.sql import SparkSession,functions as F
    root,marker=resolve(config,pins);dump(out/'resolved_input.json',{'data_root':str(root),'marker':marker});n=verify_files(root,pins,out)
    spark=None;rows=[];start=time.perf_counter()
    try:
        spark=(SparkSession.builder.master(config['spark_master']).appName('Renewal05TrainSourceIO').config('spark.driver.memory','6g')
          .config('spark.sql.session.timeZone','UTC').config('spark.sql.shuffle.partitions',str(config['shuffle_partitions'])).getOrCreate())
        startup=time.perf_counter()-start
        dump(out/'spark_environment.json',{'spark':spark.version,'conf':dict(spark.sparkContext.getConf().getAll()),'startup_seconds':startup})
        bounds=pins['winter_train_interval']
        for repeat in range(config['io_repeats']):
            # IDs and timestamps only; this stage does not assemble histories or read target values for fitting.
            frame=spark.read.parquet(str(root/'silver'))
            if 'year_month' in frame.columns:frame=frame.filter((F.col('year_month')>=bounds['start'][:7])&(F.col('year_month')<=bounds['end'][:7]))
            frame=frame.filter((F.col('source_timestamp')>=F.lit(bounds['start']).cast('timestamp_ntz'))&(F.col('source_timestamp')<F.lit(bounds['end']).cast('timestamp_ntz'))).select('meter_id','source_timestamp')
            query=frame.agg(F.count('*').alias('rows'),F.sum(F.length('meter_id')).alias('meter_id_characters'),F.min('source_timestamp').alias('first'),F.max('source_timestamp').alias('last'))
            if repeat==0:(out/'train_io_query_plan.txt').write_text(query._jdf.queryExecution().executedPlan().toString(),encoding='utf-8')
            with Memory() as mem:
                before=time.perf_counter();actual=query.first().asDict();elapsed=time.perf_counter()-before
            check(actual['rows']==pins['winter_train_source_rows'],'TRAIN source count differs from accepted03')
            rows.append({'repeat':repeat+1,'rows':actual['rows'],'seconds':elapsed,'rows_per_second':actual['rows']/elapsed,
              'sampled_process_tree_rss_bytes':mem.peak,'first':actual['first'],'last':actual['last'],'meter_id_characters':actual['meter_id_characters'],
              'scope':'Real winter TRAIN source-coordinate scan; preflight-warmed; not window-loader or fit throughput'})
        rows_csv(out/'train_io_trials.csv',rows,list(rows[0]))
    finally:
        if spark is not None:spark.stop()
    times=[r['seconds'] for r in rows]
    dump(out/'train_io_summary.json',{'runs':len(rows),'verified_parquet_files':n,'mean_seconds':statistics.mean(times),'sample_sd_seconds':statistics.stdev(times) if len(times)>1 else None,
       'rows':rows[0]['rows'],'scope':'Repeated projected scan in one Spark allocation; startup/hash excluded from query timer; not cold IO, ETL or actual forecasting-window throughput'})

def make_kernel(torch,name,hidden):
    nn=torch.nn
    if name=='LSTM48_reference':
        class LSTM(nn.Module):
            def __init__(self):
                super().__init__();self.recurrent=nn.LSTM(1,hidden,batch_first=True);self.head=nn.Sequential(nn.Linear(hidden+6,32),nn.ReLU(),nn.Linear(32,1))
            def forward(self,x,aux,base):
                _,(h,_)=self.recurrent(x);return base+self.head(torch.cat([h[-1],aux],1)).squeeze(1)
        return LSTM()
    check(name=='MLP_shared_reference','Unknown kernel')
    class MLP(nn.Module):
        def __init__(self):super().__init__();self.head=nn.Sequential(nn.Linear(678,128),nn.ReLU(),nn.Linear(128,64),nn.ReLU(),nn.Linear(64,1))
        def forward(self,x,aux,base):return base+self.head(x).squeeze(1)
    return MLP()

def neural(config,out,environment):
    import torch
    torch.set_num_threads(config['cpu_threads']);torch.manual_seed(config['seed'])
    requested=config['device']
    check(requested in ['auto','cpu','cuda'],'Invalid device')
    check(requested!='cuda' or torch.cuda.is_available(),'CUDA requested but unavailable')
    device='cuda:0' if torch.cuda.is_available() and requested!='cpu' else 'cpu'
    if device.startswith('cuda'):
        torch.backends.cuda.matmul.allow_tf32=False;torch.backends.cudnn.allow_tf32=False;torch.backends.cudnn.benchmark=False
    def sync():
        if device.startswith('cuda'):torch.cuda.synchronize()
    records=[]
    for name in config['neural_kernels']:
        for batch in config['batch_sizes']:
            model=optimizer=x=aux=base=y=None
            try:
                gc.collect()
                if device.startswith('cuda'):torch.cuda.empty_cache()
                model=make_kernel(torch,name,config['lstm_hidden']).to(device)
                x=torch.randn((batch,48,1) if name=='LSTM48_reference' else (batch,678),device=device)
                aux=torch.randn(batch,6,device=device);base=torch.rand(batch,device=device);y=torch.rand(batch,device=device)
                optimizer=torch.optim.Adam(model.parameters(),lr=.001)
                def step():
                    optimizer.zero_grad(set_to_none=True);loss=torch.nn.functional.l1_loss(model(x,aux,base),y);loss.backward();optimizer.step()
                    check(bool(torch.isfinite(loss).item()),'Nonfinite synthetic loss')
                for _ in range(config['warmup_steps']):step()
                sync()
                if device.startswith('cuda'):torch.cuda.reset_peak_memory_stats()
                elapsed=[]
                with Memory() as mem:
                    for repeat in range(config['compute_repeats']):
                        sync();started=time.perf_counter()
                        for _ in range(config['steps_per_repeat']):step()
                        sync();seconds=time.perf_counter()-started;elapsed.append(seconds/config['steps_per_repeat'])
                        records.append({'kernel':name,'device':device,'batch_rows':batch,'repeat':repeat+1,'steps':config['steps_per_repeat'],
                          'seconds_per_step':elapsed[-1],'synthetic_rows_per_second':batch/elapsed[-1],'parameters':sum(p.numel() for p in model.parameters()),
                          'peak_cuda_allocated_bytes':torch.cuda.max_memory_allocated() if device.startswith('cuda') else 0,
                          'peak_cuda_reserved_bytes':torch.cuda.max_memory_reserved() if device.startswith('cuda') else 0,
                          'sampled_process_tree_rss_bytes':mem.peak,'status':'PASS','error':'','data_kind':'SYNTHETIC_REUSED_BATCH;NO_LONDON_TRAINING'})
                # Refresh final RSS peak for all repeat records for this one kernel allocation.
                for r in records:
                    if r['kernel']==name and r['batch_rows']==batch:r['sampled_process_tree_rss_bytes']=mem.peak
            except Exception as e:
                records.append({'kernel':name,'device':device,'batch_rows':batch,'repeat':0,'steps':0,'seconds_per_step':None,'synthetic_rows_per_second':None,
                    'parameters':None,'peak_cuda_allocated_bytes':None,'peak_cuda_reserved_bytes':None,'sampled_process_tree_rss_bytes':None,
                    'status':'FAILED','error':repr(e),'data_kind':'SYNTHETIC_ONLY'})
            finally:
                model=optimizer=x=aux=base=y=None;gc.collect()
                if device.startswith('cuda'):torch.cuda.empty_cache()
    rows_csv(out/'neural_kernel_trials.csv',records,list(records[0]))
    return records

def trees(config,out):
    import numpy as np,lightgbm as lgb
    records=[]
    for count in config['tree_rows']:
        for width in config['tree_features']:
            x=y=model=dataset=None
            try:
                generator=np.random.default_rng(config['seed']);started=time.perf_counter()
                x=generator.normal(size=(count,width)).astype('float32');y=generator.lognormal(-2,1,size=count).astype('float32');prep=time.perf_counter()-started
                with Memory() as mem:
                    started=time.perf_counter();dataset=lgb.Dataset(x,label=y)
                    model=lgb.train({'objective':'regression_l1','verbosity':-1,'num_leaves':31,'num_threads':config['cpu_threads'],'force_col_wise':True,'seed':config['seed']},dataset,num_boost_round=config['tree_rounds'])
                    seconds=time.perf_counter()-started
                records.append({'rows':count,'features':width,'rounds':config['tree_rounds'],'fit_seconds':seconds,'array_generation_seconds':prep,
                    'array_payload_bytes':x.nbytes+y.nbytes,'sampled_process_tree_rss_bytes':mem.peak,'status':'PASS','error':'','data_kind':'SYNTHETIC_ONLY;NO_ACCURACY_METRIC'})
            except Exception as e:records.append({'rows':count,'features':width,'rounds':config['tree_rounds'],'fit_seconds':None,'array_generation_seconds':None,'array_payload_bytes':None,'sampled_process_tree_rss_bytes':None,'status':'FAILED','error':repr(e),'data_kind':'SYNTHETIC_ONLY'})
            finally:x=y=model=dataset=None;gc.collect()
    rows_csv(out/'tree_kernel_trials.csv',records,list(records[0]));return records

def proposals(config,pins,out,neural_records,tree_records):
    storage=[]
    for n in config['planning_rows']:
        storage.append({'planning_rows':n,'within_winter_coordinate_candidates':n<=pins['winter_train_coordinate_candidates'],
          'dense_float32_history48_gib':n*48*4/1024**3,'dense_float32_history336_gib':n*336*4/1024**3,
          'note':'Arithmetic payload only; excludes targets, masks, features, optimizer, loader, copies and framework overhead; not Parquet size'})
    rows_csv(out/'storage_planning.csv',storage,list(storage[0]))
    summaries=[];estimates=[]
    for key in sorted({(r['kernel'],r['device'],r['batch_rows']) for r in neural_records}):
        trials=[r for r in neural_records if (r['kernel'],r['device'],r['batch_rows'])==key]
        if any(r['status']!='PASS' for r in trials):continue
        values=[r['seconds_per_step'] for r in trials];median=statistics.median(values)
        rec={'kernel':key[0],'device':key[1],'batch_rows':key[2],'repeats':len(values),'mean_seconds_per_step':statistics.mean(values),
          'sample_sd_seconds_per_step':statistics.stdev(values) if len(values)>1 else None,'median_seconds_per_step':median,
          'synthetic_rows_per_second_at_median':key[2]/median,'peak_cuda_reserved_bytes':max(r['peak_cuda_reserved_bytes'] for r in trials),
          'sampled_process_tree_rss_bytes':max(r['sampled_process_tree_rss_bytes'] for r in trials)}
        summaries.append(rec)
        for n in config['planning_rows']:
            if n<=pins['winter_train_coordinate_candidates']:
                estimates.append({'kernel':key[0],'device':key[1],'batch_rows':key[2],'planning_rows':n,
                  'synthetic_compute_component_seconds_per_epoch':math.ceil(n/key[2])*median,
                  'scope':'SCENARIO_ARITHMETIC;excludes real loader,validation,checkpointing,different final batch shapes and convergence'})
    rows_csv(out/'neural_kernel_summary.csv',summaries,list(summaries[0]) if summaries else ['kernel','device','batch_rows'])
    rows_csv(out/'compute_component_scenarios.csv',estimates,list(estimates[0]) if estimates else ['kernel','planning_rows'])
    failed=[r for r in neural_records+tree_records if r['status']!='PASS']
    proposal={'status':'RESOURCE_EVIDENCE_COLLECTED;FINAL_BUDGET_NOT_LOCKED','research_model_fit_performed':False,'final_budget_locked':False,
      'source_time_policy_accepted':False,'real_window_loader_profiled':False,'fitted_train_scalers_created':False,
      'successful_neural_operating_points':len(summaries),'failed_trials':failed,
      'remaining':['Approve time policy and materialize/accept true common-key data','Profile actual TRAIN batch loading and real-model stopping/validation cost','Lock actual TRAIN sampling, scaler-fit scope, search trials, epoch/iteration caps and seeds before full comparison'],
      'interpretation':'Synthetic-kernel timing supports hardware feasibility, not model quality or measured full London fit time. Dense payload estimates support storage design, not storage compression claims.',
      'no_default_10m_requirement':True,'no_cpu_to_t4_speed_claim':True,'no_test_or_validation_based_selection':True,
      'representative_kernels':{'LSTM48_reference':'1input,48steps,H64(default),6aux,32head,float32,Adam,L1','MLP_shared_reference':'678input=336history+336mask+scale+5calendar;128/64head,float32,Adam,L1','LightGBM':'Synthetic Gaussian features/lognormal labels, L1,31leaves; not London distributions'},
      'memory_scope':'Sampled RSS of driver and descendants,100ms; may miss peaks/double-count shared pages. Tree sampling begins after array generation and does not capture its temporary peak. CUDA counters are Torch allocation/reservation counters, not full GPU/system peak.'}
    dump(out/'BUDGET_PROPOSAL.json',proposal)
    return len(failed)

def run(config,pins):
    name='RENEWAL_05_'+__import__('datetime').datetime.now(__import__('datetime').timezone.utc).strftime('%Y%m%dT%H%M%S_%fZ');base=Path(config['output_root']);base.mkdir(parents=True,exist_ok=True);out=base/name;out.mkdir();started=time.perf_counter();rc=0
    dump(out/'config.json',config);dump(out/'input_pins.json',pins)
    try:
        check(config['io_repeats']>=1 and config['compute_repeats']>=1 and config['steps_per_repeat']>=1,'Invalid repeats')
        environment=hardware();dump(out/'hardware.json',environment)
        train_io(config,pins,out)
        neural_records=neural(config,out,environment)
        tree_records=trees(config,out)
        failures=proposals(config,pins,out,neural_records,tree_records)
        from resource_pilot_results import figures
        figures(out)
        result={'status':'COLLECTED_05_RESOURCE_PROFILE_TIME_AND_REAL_DATA_PILOT_PENDING' if failures==0 else 'COLLECTED_05_PARTIAL_RESOURCE_PROFILE',
          'failed_compute_trials':failures,'real_london_model_training_performed':False,'successful_synthetic_trial_records':sum(r['status']=='PASS' for r in neural_records+tree_records),
          'final_budget_locked':False,'time_gate_passed':False,'scope':'Real TRAIN-coordinate IO plus synthetic compute calibration; no model accuracy, final fit estimate or accepted cohort claim'}
    except Exception as e:
        rc=2;tr=traceback.format_exc();print(tr,flush=True);(out/'traceback.txt').write_text(tr,encoding='utf-8');result={'status':'BLOCKED_05_TECHNICAL_CHECK','error':repr(e),'real_london_model_training_performed':False}
    result['elapsed_seconds_before_packaging']=time.perf_counter()-started;dump(out/'summary.json',result)
    for source_name in ['resource_pilot.py','resource_pilot_results.py','time_data_audit.py']:
        p=Path(__file__).with_name(source_name)
        if p.is_file():(out/source_name).write_bytes(p.read_bytes())
    dump(out/'MANIFEST.json',{'files':[{'path':p.name,'bytes':p.stat().st_size,'sha256':sha(p)} for p in sorted(out.iterdir()) if p.is_file()],'self_excluded':True})
    archive=base/(name+'_EVIDENCE.zip')
    with zipfile.ZipFile(archive,'w',zipfile.ZIP_DEFLATED) as z:
        for p in out.iterdir():
            if p.is_file():z.write(p,name+'/'+p.name)
    dump(config['result_pointer_path'],{'evidence_directory':str(out),'evidence_zip':str(archive),'status':result['status']})
    print(json.dumps(result,indent=2),'\nSEND ZIP:',archive,flush=True);return rc
if __name__=='__main__':sys.exit(run(*[json.loads(Path(p).read_text(encoding='utf-8')) for p in sys.argv[1:3]]))
