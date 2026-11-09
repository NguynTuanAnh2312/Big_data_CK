"""Real TRAIN-window pilot: resource feasibility and round-trip only; no validation ranking."""
from pathlib import Path
from datetime import datetime,timezone
import gc,hashlib,importlib.metadata,json,math,os,shutil,sys,time,traceback,zipfile
from time_data_audit import check,dump,sha,rows_csv
from pilot_runtime import Memory,hardware,make_kernel
from pilot_feature_reference import FEATURE_SPEC
from real_window_loader import inputs,prepare

def open_cache(path):
    import numpy as np
    return {name:np.load(Path(path)/(name+'.npy'),mmap_mode='r') for name in ['history','features','target','keys','positions']}

def train_scaler(arrays,n):
    import numpy as np
    count=0;mean=0.;m2=0.
    # Merge batch moments in float64; only the48history slots used by this LSTM.
    for lo in range(0,n,8192):
        a=np.asarray(arrays['history'][lo:min(n,lo+8192),-48:],dtype='float64');size=a.size;mu=float(a.mean());var=float(a.var());delta=mu-mean
        m2+=var*size+delta*delta*count*size/(count+size);mean+=delta*size/(count+size);count+=size
    sd=math.sqrt(max(0,m2/count));return {'mu':mean,'sd':max(sd,1e-6),'raw_sd':sd,'history_values':count,'train_windows':n,'scope':'Selected pilot TRAIN windows48historical float32values; no validation/test transforms'}

def numpy_inputs(arrays,ids,kind,scaler):
    import numpy as np
    h=np.array(arrays['history'][ids,-48:] if kind=='LSTM48' else arrays['history'][ids],dtype='float32',copy=True);f=np.asarray(arrays['features'][ids]);base=h[:,-1].copy()
    names=FEATURE_SPEC['columns'];aux=f[:,[names.index(x) for x in ['log_history_scale','slot_sin','slot_cos','weekday_sin','weekday_cos','is_weekend']]].astype('float32')
    if kind=='LSTM48':x=((h[:,-48:]-scaler['mu'])/scaler['sd'])[:,:,None]
    else:
        scale=f[:,names.index('history_scale')].astype('float32')
        x=np.concatenate([h/scale[:,None],np.ones_like(h),aux],axis=1)
    y=np.asarray(arrays['target'][ids],dtype='float32');check(bool(np.isfinite(x).all()) and bool(np.isfinite(aux).all()) and bool(np.isfinite(y).all()),'Nonfinite pilot batch')
    return np.ascontiguousarray(x),aux,base,y

def model_contract(config):
    return {'status':'PILOT_PROTOTYPES_NOT_SELECTED_RESEARCH_MODELS','task':'Predict target interval rawkWh as last known reading+network residual; no target normalization',
      'LSTM48':{'architecture':f'1layer LSTM hidden{config["lstm_hidden"]}; concatenated6aux→32ReLU→1residual','history':48,'input_transform':'Global mean/std fit separately on48history-values of each sampledTRAINsize','auxiliary':['log1p(causal_history_scale)','source_slot_sin','source_slot_cos','source_weekday_sin','source_weekday_cos','source_weekend']},
      'MLP336':{'architecture':'678→128ReLU→64ReLU→1residual','input':'336history divided by causalmean48floor1e-4 +336ones availability mask +6aux','history':336,'variant':'ReferenceD; no ablation contrast or superiority claim in pilot'},
      'LightGBM':{'objective':'regression_l1','input':'336raw history slots plus18causal feature columns','num_leaves':31,'round_cap':config['tree_rounds'],'cpu_only':True},
      'comparability':'Same nested TRAIN keys but input representations/history differ; costs describe these prototypes, not a fair final accuracy ranking.',
      'loss':'Neural unweighted rawkWhL1 before output clipping; gradient norm clipped to1.0; pilot trainingloss only; no early stopping or validation selection.'}

def neural_trials(arrays,config,out,device):
    import numpy as np,torch
    torch.set_num_threads(config['cpu_threads']);torch.backends.cudnn.benchmark=False;torch.backends.cudnn.deterministic=True
    if device.startswith('cuda'):torch.backends.cuda.matmul.allow_tf32=False;torch.backends.cudnn.allow_tf32=False
    sync=lambda:torch.cuda.synchronize() if device.startswith('cuda') else None
    epochs=[];trials=[];loader=[];scalers={}
    for n in config['sample_sizes']:
        scaler=train_scaler(arrays,n);scalers[str(n)]=scaler;dump(out/'pilot_train_scalers.json',scalers)
        for kind in ['LSTM48','MLP336']:
            for batch_size in config['batch_sizes']:
                ident=f'{kind}_N{n}_B{batch_size}';model=optimizer=loaded=tensors=tx=ta=tb=ty=None
                try:
                    torch.manual_seed(config['seed'])
                    if device.startswith('cuda'):torch.cuda.manual_seed_all(config['seed']);torch.cuda.empty_cache();torch.cuda.reset_peak_memory_stats()
                    model=make_kernel(torch,'LSTM48_reference' if kind=='LSTM48' else 'MLP_shared_reference',config['lstm_hidden']).to(device)
                    optimizer=torch.optim.Adam(model.parameters(),lr=.001)
                    # Warm-cache loader/conversion probe; no model updates, all probes areTRAIN.
                    tick=time.perf_counter();probe_rows=0
                    for k in range(min(config['loader_probe_batches'],math.ceil(n/batch_size))):
                        ids=np.arange(k*batch_size,min(n,(k+1)*batch_size));numpy_inputs(arrays,ids,kind,scaler);probe_rows+=len(ids)
                    loader.append({'trial_id':ident,'rows':probe_rows,'seconds':time.perf_counter()-tick,'scope':'NumPy memmap gather+input transforms; after preparation, no CUDA transfers or model steps; warm-cache probe'})
                    start=time.perf_counter()
                    with Memory() as mem:
                        for epoch in range(1,config['pilot_epochs']+1):
                            order=np.random.default_rng(config['seed']+epoch).permutation(n);total=0.;seen=0;sync();tick=time.perf_counter()
                            model.train()
                            for lo in range(0,n,batch_size):
                                ids=order[lo:lo+batch_size];x,aux,base,y=numpy_inputs(arrays,ids,kind,scaler)
                                tx,ta,tb,ty=[torch.from_numpy(a).to(device) for a in [x,aux,base,y]]
                                optimizer.zero_grad(set_to_none=True);prediction=model(tx,ta,tb);loss=torch.nn.functional.l1_loss(prediction,ty)
                                value=float(loss.detach().item());check(math.isfinite(value),'Nonfinite realTRAIN pilotloss');loss.backward();torch.nn.utils.clip_grad_norm_(model.parameters(),1.0,error_if_nonfinite=True);optimizer.step();total+=value*len(ids);seen+=len(ids)
                                if (lo//batch_size+1)%200==0:print('PILOT_STEP',ident,'epoch',epoch,'rows',seen,'/',n,flush=True)
                            sync();elapsed=time.perf_counter()-tick;check(seen==n,'Pilot epoch row coverage incomplete')
                            epochs.append({'trial_id':ident,'model':kind,'train_windows':n,'batch_rows':batch_size,'epoch':epoch,'rows':seen,'seconds':elapsed,'rows_per_second':seen/elapsed,'train_L1_kwh':total/seen,'scope':'TRAIN pilot diagnostic only; not held-out error'})
                            rows_csv(out/'neural_epochs.csv',epochs,list(epochs[0]));print('PILOT_EPOCH',ident,epoch,'seconds',round(elapsed,2),'trainL1',total/seen,flush=True)
                        fit_seconds=time.perf_counter()-start
                        # Save/load exact same prototype and transforms on same device.
                        ids=np.arange(min(n,128));x,aux,base,_=numpy_inputs(arrays,ids,kind,scaler);tensors=[torch.from_numpy(a).to(device) for a in [x,aux,base]];model.eval()
                        with torch.no_grad():before=model(*tensors).detach().cpu().numpy()
                        checkpoint=out/(ident+'.pt');sync();tick=time.perf_counter();torch.save({k:v.detach().cpu() for k,v in model.state_dict().items()},checkpoint);save_seconds=time.perf_counter()-tick
                        tick=time.perf_counter();loaded=make_kernel(torch,'LSTM48_reference' if kind=='LSTM48' else 'MLP_shared_reference',config['lstm_hidden']).to(device);loaded.load_state_dict(torch.load(checkpoint,map_location=device,weights_only=True));loaded.eval();sync();load_seconds=time.perf_counter()-tick
                        with torch.no_grad():after=loaded(*tensors).detach().cpu().numpy()
                        error=float(np.max(np.abs(before-after)));check(bool(np.isfinite(after).all()) and bool(np.allclose(before,after,rtol=1e-6,atol=1e-6)),'Neural save/load prediction parity failed')
                        trials.append({'trial_id':ident,'model':kind,'train_windows':n,'batch_rows':batch_size,'epochs':config['pilot_epochs'],'fit_seconds':fit_seconds,'parameters':sum(p.numel() for p in model.parameters()),'sampled_process_tree_rss_bytes':mem.peak,'peak_cuda_allocated_bytes':torch.cuda.max_memory_allocated() if device.startswith('cuda') else 0,'peak_cuda_reserved_bytes':torch.cuda.max_memory_reserved() if device.startswith('cuda') else 0,'checkpoint_bytes':checkpoint.stat().st_size,'save_seconds':save_seconds,'load_seconds':load_seconds,'roundtrip_max_abs_kwh':error,'status':'PASS','error':''})
                        del loaded,tensors
                except Exception as exc:
                    is_oom=isinstance(exc,torch.OutOfMemoryError) or 'out of memory' in str(exc).lower()
                    trials.append({'trial_id':ident,'model':kind,'train_windows':n,'batch_rows':batch_size,'epochs':config['pilot_epochs'],'fit_seconds':None,'parameters':None,'sampled_process_tree_rss_bytes':None,'peak_cuda_allocated_bytes':None,'peak_cuda_reserved_bytes':None,'checkpoint_bytes':None,'save_seconds':None,'load_seconds':None,'roundtrip_max_abs_kwh':None,'status':'OOM_OBSERVED' if is_oom else 'FAIL','error':repr(exc)})
                    if not is_oom:
                        rows_csv(out/'neural_trials.csv',trials,list(trials[0]));raise
                finally:
                    model=optimizer=loaded=tensors=tx=ta=tb=ty=prediction=loss=None;gc.collect()
                    if device.startswith('cuda'):torch.cuda.empty_cache()
                rows_csv(out/'neural_trials.csv',trials,list(trials[0]));rows_csv(out/'loader_probe.csv',loader,['trial_id','rows','seconds','scope'])
    for kind in ['LSTM48','MLP336']:check(any(r['model']==kind and r['status']=='PASS' for r in trials),'No feasible pilot fit for '+kind)
    return trials

def tree_trials(arrays,config,out):
    import numpy as np,lightgbm as lgb
    trials=[]
    for n in config['sample_sizes']:
        print('TREE_PILOT',n,flush=True);gc.collect();tick=time.perf_counter()
        with Memory() as mem:
            x=np.concatenate([np.asarray(arrays['history'][:n]),np.asarray(arrays['features'][:n],dtype='float32')],axis=1);y=np.asarray(arrays['target'][:n]);preparation=time.perf_counter()-tick
            dataset=lgb.Dataset(x,label=y,free_raw_data=True);evaluation={};tick=time.perf_counter()
            model=lgb.train({'objective':'regression_l1','metric':'l1','num_leaves':31,'learning_rate':.05,'min_data_in_leaf':50,'num_threads':config['cpu_threads'],'seed':config['seed'],'deterministic':True,'force_col_wise':True,'verbosity':-1},dataset,num_boost_round=config['tree_rounds'],valid_sets=[dataset],valid_names=['TRAIN_PILOT'],callbacks=[lgb.record_evaluation(evaluation),lgb.log_evaluation(10)])
            fit=time.perf_counter()-tick;path=out/f'LightGBM_N{n}.txt';tick=time.perf_counter();model.save_model(str(path));save=time.perf_counter()-tick;tick=time.perf_counter();loaded=lgb.Booster(model_file=str(path));load=time.perf_counter()-tick
            first=model.predict(x[:min(n,128)],num_threads=config['cpu_threads']);second=loaded.predict(x[:min(n,128)],num_threads=config['cpu_threads']);err=float(np.max(np.abs(first-second)));check(bool(np.isfinite(second).all()) and bool(np.allclose(first,second,rtol=1e-12,atol=1e-12)),'Tree save/load parity failed')
            trials.append({'model':'LightGBM_L1','train_windows':n,'input_columns':x.shape[1],'rounds':model.current_iteration(),'fit_seconds':fit,'matrix_preparation_seconds':preparation,'sampled_process_tree_rss_bytes':mem.peak,'checkpoint_bytes':path.stat().st_size,'save_seconds':save,'load_seconds':load,'roundtrip_max_abs_kwh':err,'status':'PASS'})
            dump(out/f'tree_N{n}_training_curve.json',evaluation)
            del x,y,model,loaded,dataset
        rows_csv(out/'tree_trials.csv',trials,list(trials[0]))
    return trials

def run(config,pins):
    run_id='RENEWAL_05_REAL_'+datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%S_%fZ');base=Path(config['output_root']);base.mkdir(parents=True,exist_ok=True);out=base/run_id;out.mkdir();data=base/(run_id+'_DATA');data.mkdir();started=time.perf_counter();rc=0
    dump(out/'config.json',config);dump(out/'input_pins.json',pins);dump(out/'pilot_model_contract.json',model_contract(config))
    try:
        import torch
        environment=hardware();environment['libraries']['pyarrow']=importlib.metadata.version('pyarrow');dump(out/'hardware.json',environment)
        check(config['device'] in ['cuda','cpu'],'Device must be explicit cuda or cpu')
        check(config['device']!='cuda' or torch.cuda.is_available(),'Enable GPU T4: CUDA unavailable. Stopped before expensive input verification/loader work.')
        device='cuda:0' if config['device']=='cuda' else 'cpu'
        check(config['sample_sizes']==sorted(set(config['sample_sizes'])) and min(config['sample_sizes'])>0,'Invalid nested sample sizes')
        check(config['pilot_epochs']>=1 and config['tree_rounds']>=1,'Invalid pilot fit caps')
        required=max(config['sample_sizes'])*(336*4+18*8+8+8+8)
        check(shutil.disk_usage(base).free>=required+config['minimum_free_gib']*1024**3,'Insufficient disk for bounded pilot cache plus reserve')
        tick=time.perf_counter();source,feature=inputs(config,pins,out);dump(out/'input_verification_time.json',{'seconds':time.perf_counter()-tick,'scope':'Full pinned source/feature hash verification; excluded from epoch and loader probe timings'})
        with Memory() as mem:cache=prepare(source,feature,pins,config,out,data)
        dump(out/'cache_memory.json',{'sampled_process_tree_rss_bytes':mem.peak,'sampling_seconds':.1,'not_system_peak':True})
        arrays=open_cache(cache);neural=neural_trials(arrays,config,out,device);trees=tree_trials(arrays,config,out)
        proposal={'status':'REAL_PILOT_MEASURED_MAIN_BUDGET_REVIEW_REQUIRED','final_budget_locked':False,'actual_history_loader_profiled':True,'pilot_models_fit_on_real_TRAIN':True,'sample_sizes':config['sample_sizes'],'scope':'Costs for fixed prototypes,2pilotepochs by default; not convergence or main-study accuracy','next':'Review feasible batch/model costs, set main TRAIN size/search/fit caps before07. Any extrapolation excludes unmeasured full-validation/fold costs unless separately included.','test_or_validation_metrics_computed':False,'source_time_semantics_verified':False,'pilot_cache':str(cache),'failed_or_oom_trials_retained':True}
        dump(out/'BUDGET_REVIEW.json',proposal)
        from real_pilot_results import figures
        figures(out)
        result={'status':'PASS_05_REAL_TRAIN_PILOT_BUDGET_REVIEW_REQUIRED','sampled_train_windows':max(config['sample_sizes']),'device':device,'neural_pass_trials':sum(r['status']=='PASS' for r in neural),'oom_trials':sum(r['status']=='OOM_OBSERVED' for r in neural),'tree_fit_trials':len(trees),'pilot_data_path':str(data),'final_budget_locked':False,'test_or_validation_metrics_computed':False,'source_time_semantics_verified':False}
    except Exception as exc:
        rc=2;(out/'traceback.txt').write_text(traceback.format_exc(),encoding='utf-8');print(traceback.format_exc(),flush=True);result={'status':'BLOCKED_05_REAL_PILOT','error':repr(exc),'final_budget_locked':False,'test_or_validation_metrics_computed':False}
    result['elapsed_seconds_before_packaging']=time.perf_counter()-started;dump(out/'summary.json',result)
    for name in ['real_model_pilot.py','real_window_loader.py','real_pilot_results.py','pilot_runtime.py','pilot_feature_reference.py','time_data_audit.py']:
        p=Path(__file__).with_name(name)
        if p.is_file():(out/name).write_bytes(p.read_bytes())
    dump(out/'MANIFEST.json',{'files':[{'path':p.name,'bytes':p.stat().st_size,'sha256':sha(p)} for p in sorted(out.iterdir()) if p.is_file()],'self_excluded':True})
    archive=base/(run_id+'_EVIDENCE.zip')
    with zipfile.ZipFile(archive,'w',zipfile.ZIP_DEFLATED) as z:
        for p in sorted(out.iterdir()):
            if p.is_file():z.write(p,run_id+'/'+p.name)
    dump(config['result_pointer_path'],{'evidence_directory':str(out),'evidence_zip':str(archive),'status':result['status']});print(json.dumps(result,indent=2),'\nSEND ZIP:',archive,flush=True);return rc

if __name__=='__main__':sys.exit(run(*[json.loads(Path(p).read_text(encoding='utf-8')) for p in sys.argv[1:3]]))
