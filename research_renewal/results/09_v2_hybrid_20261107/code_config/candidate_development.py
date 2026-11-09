"""NB08: fixed search spaces, chronological stopping and full matched validation scoring."""
from pathlib import Path
from datetime import datetime,timezone
import gc,hashlib,importlib.metadata,json,math,os,shutil,sys,time,traceback,zipfile
from time_data_audit import check,dump,sha,rows_csv
from real_window_loader import inputs
from study_window_loader import phase_cache,open_cache,close_cache,release_owned
from pilot_runtime import Memory,hardware,make_kernel
from pilot_feature_reference import FEATURE_SPEC

def canonical(x):return hashlib.sha256(json.dumps(x,ensure_ascii=False,sort_keys=True,separators=(',',':'),allow_nan=False).encode()).hexdigest()

def history_scaler(a,batch):
    import numpy as np
    count=0;mu=0.;m2=0.
    for lo in range(0,len(a['keys']),batch):
        h=np.asarray(a['history'][lo:lo+batch,-48:],dtype='float64');k=h.size;delta=float(h.mean())-mu
        m2+=float(h.var())*k+delta*delta*count*k/(count+k);mu+=delta*k/(count+k);count+=k
    raw=math.sqrt(max(m2/count,0));return {'mu':mu,'sd':max(raw,1e-6),'raw_sd':raw,'history_values':count,'train_rows':len(a['keys']),'scope':'Fold TRAIN sampled history48 values only; no target scaling'}

def neural_inputs(a,ids,family,scaler):
    import numpy as np
    h=np.array(a['history'][ids,-48:] if family=='LSTM' else a['history'][ids],dtype='float32',copy=True);f=np.asarray(a['features'][ids]);names=FEATURE_SPEC['columns']
    aux=f[:,[names.index(k) for k in ['log_history_scale','slot_sin','slot_cos','weekday_sin','weekday_cos','is_weekend']]].astype('float32');base=h[:,-1].copy()
    if family=='LSTM':x=((h-scaler['mu'])/scaler['sd'])[:,:,None]
    else:x=np.concatenate([h/f[:,names.index('history_scale')].astype('float32')[:,None],np.ones_like(h),aux],axis=1)
    check(bool(np.isfinite(x).all()) and bool(np.isfinite(aux).all()),'Nonfinite neural input')
    return np.ascontiguousarray(x),np.ascontiguousarray(aux),base

def kernel(torch,family):return make_kernel(torch,'LSTM48_reference' if family=='LSTM' else 'MLP_shared_reference',64)

def neural_predict(model,a,ids,family,scaler,device):
    import torch
    x,aux,base=neural_inputs(a,ids,family,scaler)
    return model(torch.from_numpy(x).to(device),torch.from_numpy(aux).to(device),torch.from_numpy(base).to(device))

def neural_stop(model,a,family,scaler,config,device):
    import numpy as np,torch
    total=0.;model.eval();n=len(a['keys'])
    with torch.no_grad():
        for lo in range(0,n,config['eval_batch_rows']):
            hi=min(n,lo+config['eval_batch_rows']);pred=neural_predict(model,a,slice(lo,hi),family,scaler,device).clamp_min(0).cpu().numpy().astype('float64')
            total+=float(np.abs(pred-np.asarray(a['target'][lo:hi])).sum())
    return total/n

def fit_neural(train,stop,config,search,out,device,deadline):
    import numpy as np,torch
    family=config['family'];n=len(train['keys']);scaler=history_scaler(train,config['eval_batch_rows']);dump(out/'train_scaler.json',scaler)
    models=[];curves=[]
    for lr in search['neural_learning_rates']:
        torch.manual_seed(config['seed']);rng=np.random.default_rng(config['seed']);model=kernel(torch,family).to(device);optimizer=torch.optim.Adam(model.parameters(),lr=lr)
        ident=('ResidualLSTM_H64' if family=='LSTM' else 'ResidualMLP_D_W128')+'_lr'+str(lr);path=out/'models'/(ident+'.pt');best=math.inf;stale=0;best_epoch=0;tick=time.perf_counter();parity=None
        dump(out/'active_trial.json',{'candidate':ident,'family':family,'learning_rate':lr,'status':'RUNNING'})
        if device.startswith('cuda'):torch.cuda.reset_peak_memory_stats()
        with Memory() as mem:
            for epoch in range(1,search['neural_max_epochs']+1):
                check(time.perf_counter()<deadline,'Wall budget reached; preserve failed run and all completed trials')
                order=rng.permutation(n);start=time.perf_counter();loss_sum=0.;model.train()
                for lo in range(0,n,config['batch_rows']):
                    ids=order[lo:lo+config['batch_rows']];optimizer.zero_grad(set_to_none=True)
                    pred=neural_predict(model,train,ids,family,scaler,device);target=torch.from_numpy(np.array(train['target'][ids],dtype='float32',copy=True)).to(device)
                    loss=torch.nn.functional.l1_loss(pred,target);check(bool(torch.isfinite(loss).item()),'Nonfinite neural loss')
                    loss.backward();torch.nn.utils.clip_grad_norm_(model.parameters(),1.0);optimizer.step();loss_sum+=float(loss.item())*len(ids)
                score=neural_stop(model,stop,family,scaler,config,device);check(math.isfinite(score),'Nonfinite neural stopping metric');improved=score<best
                if improved:
                    best=score;best_epoch=epoch;stale=0
                    torch.save({'state_dict':{k:v.detach().cpu() for k,v in model.state_dict().items()},'family':family,'scaler':scaler,'learning_rate':lr,'best_epoch':epoch,'stop_MAE_kwh':score,'seed':config['seed'],'input_history':48 if family=='LSTM' else 336,'output':'last_known_kWh plus raw-kWh network residual'},path)
                    loaded=kernel(torch,family).to(device);loaded.load_state_dict(torch.load(path,map_location='cpu',weights_only=True)['state_dict']);loaded.eval()
                    with torch.no_grad():
                        ids=slice(0,min(n,128));a=neural_predict(model,train,ids,family,scaler,device);b=neural_predict(loaded,train,ids,family,scaler,device);parity=float((a-b).abs().max().item())
                    check(parity<=1e-6,'Live neural checkpoint reload mismatch');del loaded,a,b
                else:stale+=1
                row={'candidate':ident,'step':epoch,'train_L1_kwh':loss_sum/n,'validation_stop_MAE_kwh':score,'seconds_including_stop':time.perf_counter()-start,'new_best':improved}
                curves.append(row);rows_csv(out/'stopping_curves.csv',curves,list(row));print('NEURAL',row,flush=True)
                if stale>=search['neural_patience']:break
        models.append({'id':ident,'family':family,'path':str(path),'learning_rate':lr,'best_step':best_epoch,'stop_MAE_kwh':best,'steps_executed':epoch,'fit_seconds':time.perf_counter()-tick,'parameters':sum(p.numel() for p in model.parameters()),'sampled_process_tree_rss_bytes':mem.peak,'peak_cuda_allocated_bytes':torch.cuda.max_memory_allocated() if device.startswith('cuda') else 0,'peak_cuda_reserved_bytes':torch.cuda.max_memory_reserved() if device.startswith('cuda') else 0,'roundtrip_max_abs_kwh':parity,'status':'PASS'})
        dump(out/'trial_ledger.json',models);dump(out/'active_trial.json',{'candidate':ident,'status':'PASS'});del model,optimizer;gc.collect()
        if device.startswith('cuda'):torch.cuda.empty_cache()
    return models

def raw_design(a,ids):
    import numpy as np
    scalar=isinstance(ids,(int,np.integer))
    if scalar:ids=slice(int(ids),int(ids)+1)
    x=np.ascontiguousarray(np.concatenate([np.asarray(a['history'][ids],dtype='float64'),np.asarray(a['features'][ids],dtype='float64')],axis=1))
    check(bool(np.isfinite(x).all()),'Nonfinite tree input');return x[0] if scalar else x

def fit_trees(train,stop,config,search,out,deadline):
    import numpy as np,lightgbm as lgb
    check(lgb.__version__=='4.6.0','Validated LightGBM version is4.6.0; use the declared setup cell')
    class CacheSequence(lgb.Sequence):
        batch_size=4096
        def __init__(self,a):self.a=a
        def __len__(self):return len(self.a['keys'])
        def __getitem__(self,ids):return raw_design(self.a,ids)
    params={'objective':'regression_l1','metric':'None','learning_rate':.05,'min_data_in_leaf':50,'max_bin':255,'num_threads':config['cpu_threads'],'seed':config['seed'],'data_random_seed':config['seed'],'deterministic':True,'force_col_wise':True,'verbosity':-1}
    tick=time.perf_counter()
    dump(out/'active_trial.json',{'candidate':'SHARED_TREE_DATASET_CONSTRUCTION','family':'LightGBM','status':'RUNNING'})
    with Memory() as mem:
        dataset=lgb.Dataset(CacheSequence(train),label=np.asarray(train['target']),params=params,free_raw_data=True);dataset.construct()
        valid=lgb.Dataset(CacheSequence(stop),label=np.asarray(stop['target']),reference=dataset,params=params,free_raw_data=True);valid.construct()
    preparation={'seconds':time.perf_counter()-tick,'sampled_process_tree_rss_bytes':mem.peak,'rows_train':len(train['keys']),'rows_stop':len(stop['keys']),'columns':354,'access':'LightGBM Sequence float64 batches; native binned Dataset remains inRAM, not distributed training','shared_between_leaf_candidates':True};dump(out/'tree_dataset_preparation.json',preparation)
    models=[];curves=[]
    def feval(pred,data):return 'clipped_MAE_kwh',float(np.abs(np.maximum(pred,0)-np.asarray(stop['target'])).mean()),False
    def wall(env):check(time.perf_counter()<deadline,'Tree wall budget reached; no partial model promoted as a completed candidate')
    wall.order=5
    for leaves in search['tree_num_leaves']:
        check(time.perf_counter()<deadline,'Wall budget reached before tree trial');ident='LightGBM_L1_L'+str(leaves);evaluation={};tick=time.perf_counter()
        dump(out/'active_trial.json',{'candidate':ident,'family':'LightGBM','num_leaves':leaves,'status':'RUNNING'})
        with Memory() as mem:
            model=lgb.train({**params,'num_leaves':leaves},dataset,num_boost_round=search['tree_max_rounds'],valid_sets=[valid],valid_names=['VALIDATION_STOP'],feval=feval,callbacks=[wall,lgb.early_stopping(search['tree_patience'],first_metric_only=True,verbose=False),lgb.record_evaluation(evaluation),lgb.log_evaluation(25)])
        path=out/'models'/(ident+'.txt');model.save_model(str(path),num_iteration=model.best_iteration);loaded=lgb.Booster(model_file=str(path));probe=raw_design(train,slice(0,min(len(train['keys']),128)))
        first=model.predict(probe,num_iteration=model.best_iteration,num_threads=config['cpu_threads']);second=loaded.predict(probe,num_threads=config['cpu_threads']);parity=float(np.abs(first-second).max());check(parity<=1e-12,'Tree live-model reload mismatch')
        curve=evaluation['VALIDATION_STOP']['clipped_MAE_kwh']
        for i,value in enumerate(curve):curves.append({'candidate':ident,'step':i+1,'train_L1_kwh':None,'validation_stop_MAE_kwh':value,'seconds_including_stop':None,'new_best':value<min(curve[:i],default=math.inf)})
        rows_csv(out/'stopping_curves.csv',curves,list(curves[0]));models.append({'id':ident,'family':'LightGBM','path':str(path),'num_leaves':leaves,'best_step':model.best_iteration,'stop_MAE_kwh':float(min(curve)),'steps_executed':len(curve),'fit_seconds':time.perf_counter()-tick,'parameters':None,'sampled_process_tree_rss_bytes':mem.peak,'peak_cuda_allocated_bytes':0,'peak_cuda_reserved_bytes':0,'roundtrip_max_abs_kwh':parity,'status':'PASS'})
        dump(out/'trial_ledger.json',models);dump(out/'active_trial.json',{'candidate':ident,'status':'PASS'});del model,loaded;gc.collect()
    del dataset,valid;gc.collect();return models

def score_cache(source,feature,pins,config,out,data):
    expected=pins['accepted07'][config['fold']]['score_cache_manifest'];choices=[]
    if config['score_cache_root']:choices=[Path(config['score_cache_root'])]
    else:
        for p in Path(config['input_root']).rglob('CACHE_COMPLETE.json'):
            try:
                v=json.loads(p.read_text(encoding='utf-8'))
                if v.get('status')=='COMPLETE_STUDY_WINDOW_CACHE' and v.get('sample_key_sha256')==expected['sample_key_sha256']:choices.append(p.parent)
            except (ValueError,OSError):pass
    check(len(choices)<=1,'Multiple matching NB07score caches; set score_cache_root explicitly')
    path=choices[0] if choices else phase_cache(source,feature,pins,config,'VALIDATION_SELECT',out,data)
    marker=json.loads((path/'CACHE_COMPLETE.json').read_text(encoding='utf-8'))
    for k in ['rows','history','feature_columns','sample_key_sha256','feature_key_manifest_sha256','source_data_manifest_sha256','time_policy_sha256']:check(marker[k]==expected[k],'SCORE cache differs from accepted07: '+k)
    check(marker['source_interval']['role']=='VALIDATION_SELECT' and marker['source_interval']['fold']==config['fold'],'Wrong score role/fold')
    for rec in expected['files']:
        p=path/rec['name'];check(p.stat().st_size==rec['bytes'] and sha(p)==rec['sha256'],'SCORE NPY bytes differ from07: '+rec['name'])
    dump(out/'score_cache_verification.json',{'path':str(path),'reuse_input_cache':bool(choices),'all5NPY_hashes_match_accepted07':True,'rows':expected['rows'],'key_sha256':expected['sample_key_sha256']})
    return path

def evaluate(a,models,config,out,data,train_meters,device):
    import numpy as np,torch
    family=config['family'];learners=[];n=len(a['keys']);names=['Persistence']+[m['id'] for m in models];m=len(names);pdir=data/'predictions';pdir.mkdir()
    for rec in models:
        if family=='LightGBM':
            import lightgbm as lgb
            learners.append((lgb.Booster(model_file=rec['path']),None))
        else:
            payload=torch.load(rec['path'],map_location='cpu',weights_only=True);model=kernel(torch,family).to(device);model.load_state_dict(payload['state_dict']);model.eval();learners.append((model,payload['scaler']))
    for name in ['keys','target']:
        arr=np.lib.format.open_memmap(pdir/(name+'.npy'),mode='w+',dtype=a[name].dtype,shape=(n,))
        for lo in range(0,n,config['eval_batch_rows']):arr[lo:lo+config['eval_batch_rows']]=a[name][lo:lo+config['eval_batch_rows']]
        arr.flush();del arr
    predictions=np.lib.format.open_memmap(pdir/'predictions.npy',mode='w+',dtype='float32',shape=(n,m));codes=np.asarray(a['keys']>>np.uint64(32),dtype='int64');size=int(codes.max())+1
    counts=np.bincount(codes,minlength=size);meter_abs=np.zeros((size,m));ab=np.zeros(m);sq=np.zeros(m);bias=np.zeros(m);negative=np.zeros(m,dtype='int64');target_sum=0.;tick=time.perf_counter()
    with torch.no_grad():
        for lo in range(0,n,config['eval_batch_rows']):
            hi=min(n,lo+config['eval_batch_rows']);ids=slice(lo,hi);columns=[np.asarray(a['history'][ids,-1],dtype='float64')]
            for model,scaler in learners:
                columns.append(model.predict(raw_design(a,ids),num_threads=config['cpu_threads']) if family=='LightGBM' else neural_predict(model,a,ids,family,scaler,device).cpu().numpy())
            raw=np.column_stack(columns);check(bool(np.isfinite(raw).all()),'Nonfinite model prediction; rows cannot be dropped');negative+=(raw<0).sum(0)
            saved=np.maximum(raw,0).astype('float32');check(bool(np.isfinite(saved).all()),'Prediction conversion overflow');predictions[ids]=saved
            y=np.asarray(a['target'][ids]);err=saved.astype('float64')-y[:,None];absolute=np.abs(err);ab+=absolute.sum(0);sq+=(err*err).sum(0);bias+=err.sum(0);target_sum+=float(y.sum())
            for j in range(m):meter_abs[:,j]+=np.bincount(codes[ids],weights=absolute[:,j],minlength=size)
            if lo%(100*config['eval_batch_rows'])==0:print('FULL_VALIDATION_SELECT',hi,'/',n,flush=True)
    predictions.flush();del predictions;present=counts>0;metrics=[];meter_rows=[]
    for j,name in enumerate(names):metrics.append({'candidate':name,'rows':n,'meters':int(present.sum()),'micro_MAE_kwh':float(ab[j]/n),'RMSE_kwh':float(math.sqrt(sq[j]/n)),'WAPE_percent':float(100*ab[j]/target_sum) if target_sum else None,'bias_kwh':float(bias[j]/n),'macro_meter_MAE_kwh':float((meter_abs[present,j]/counts[present]).mean()),'MAE_skill_vs_Persistence':float(1-ab[j]/ab[0]) if ab[0] else None,'negative_before_clipping':int(negative[j])})
    for meter in np.flatnonzero(present):meter_rows.append({'meter_id':'MAC'+str(meter).zfill(6),'rows':int(counts[meter]),'seen_in_selected_TRAIN':int(meter) in train_meters,**{name:float(meter_abs[meter,j]/counts[meter]) for j,name in enumerate(names)}})
    rows_csv(out/'validation_select_metrics.csv',metrics,list(metrics[0]));rows_csv(out/'meter_MAE.csv',meter_rows,list(meter_rows[0]))
    record={'candidate_order':names,'rows':n,'ordered_key_bytes_sha256':hashlib.sha256(np.asarray(a['keys'],dtype='<u8').tobytes()).hexdigest(),'prediction_dtype':'float32','target_dtype':'float64','metrics_from':'Saved clippedfloat32 predictions and originalfloat64targets; accumulationfloat64','files':[{'path':p.name,'bytes':p.stat().st_size,'sha256':sha(p)} for p in sorted(pdir.glob('*.npy'))],'seconds':time.perf_counter()-tick,'unknown_TRAIN_meters':sum(not r['seen_in_selected_TRAIN'] for r in meter_rows),'unknown_TRAIN_rows':sum(r['rows'] for r in meter_rows if not r['seen_in_selected_TRAIN'])}
    dump(out/'prediction_manifest.json',record);dump(pdir/'PREDICTION_MANIFEST.json',record);return metrics,record

def run(config,pins,search):
    base=Path(config['output_root']);base.mkdir(parents=True,exist_ok=True);runid='RENEWAL_08_'+config['family']+'_'+config['fold']+'_'+datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%S_%fZ')
    out=base/runid;out.mkdir();data=base/(runid+'_DATA');data.mkdir();start=time.perf_counter();deadline=start+config['wall_limit_seconds'];rc=0
    dump(out/'config.json',config);dump(out/'input_pins.json',pins);dump(out/'search_contract.json',search)
    try:
        import numpy as np,torch
        from threadpoolctl import threadpool_limits
        pools=threadpool_limits(limits=config['cpu_threads']);torch.set_num_threads(config['cpu_threads']);torch.use_deterministic_algorithms(True)
        check(config['family'] in ['LSTM','MLP','LightGBM'] and config['fold'] in ['winter','summer','autumn'],'Only declared development family/fold allowed')
        check(config['device'] in ['cuda','cpu'],'Device must be explicitly cuda or cpu; no silent fallback')
        check(canonical(search)==pins['search_contract_sha256'],'Search contract digest differs')
        for k in ['train_rows','stop_rows','batch_rows','seed']:check(config[k]==search[k],'Changed locked budget: '+k)
        device='cpu' if config['family']=='LightGBM' else 'cuda:0' if config['device']=='cuda' else 'cpu'
        check(device=='cpu' or torch.cuda.is_available(),'Enable T4 for neural family; stopped before expensive IO')
        environment=hardware();environment.update({'device_used':device,'deterministic_algorithms':True,'CUBLAS_WORKSPACE_CONFIG':os.environ.get('CUBLAS_WORKSPACE_CONFIG')});environment['libraries']['pyarrow']=importlib.metadata.version('pyarrow');dump(out/'hardware.json',environment)
        tick=time.perf_counter();source,feature=inputs(config,pins,out);dump(out/'input_verification_time.json',{'seconds':time.perf_counter()-tick})
        trainpath=phase_cache(source,feature,pins,config,'TRAIN',out,data);train=open_cache(trainpath);stoppath=phase_cache(source,feature,pins,config,'VALIDATION_STOP',out,data);stop=open_cache(stoppath)
        for role,path in [('TRAIN',trainpath),('VALIDATION_STOP',stoppath)]:
            marker=json.loads((path/'CACHE_COMPLETE.json').read_text(encoding='utf-8'));expected=pins['accepted07'][config['fold']]['train_sampling' if role=='TRAIN' else 'stop_sampling']['sample_key_sha256']
            check(marker['sample_key_sha256']==expected,'Training/stopping keys differ from07: '+role)
        train_meters=set(np.unique(train['keys']>>np.uint64(32)).tolist());(out/'models').mkdir();shutil.copyfile(trainpath/'keys.npy',out/'selected_train_keys.npy')
        models=fit_trees(train,stop,config,search,out,deadline) if config['family']=='LightGBM' else fit_neural(train,stop,config,search,out,device,deadline)
        dump(out/'model_freeze.json',{'models':models,'this_run_models_frozen_before_this_run_SELECT_scoring':True,'baseline_outcomes_already_observed':True,'scope':'Other fold/family outcomes may already be observed; fixed search contract remains unchanged. Not a claim of historically unseen labels.','files':[{'path':p.relative_to(out).as_posix(),'bytes':p.stat().st_size,'sha256':sha(p)} for p in sorted((out/'models').iterdir())]})
        close_cache(train);close_cache(stop);release_owned(trainpath,data);release_owned(stoppath,data);dump(out/'scratch_release.json',{'TRAIN_cache_removed':not trainpath.exists(),'STOP_cache_removed':not stoppath.exists()})
        check(time.perf_counter()<deadline,'Wall budget reached before scoring');path=score_cache(source,feature,pins,config,out,data);score=open_cache(path)
        metrics,pred=evaluate(score,models,config,out,data,train_meters,device);close_cache(score)
        ref=pins['accepted07'][config['fold']]['baseline_metrics'][0]
        for col in ['micro_MAE_kwh','RMSE_kwh','WAPE_percent','bias_kwh','macro_meter_MAE_kwh']:check(math.isclose(metrics[0][col],float(ref[col]),rel_tol=1e-10,abs_tol=1e-12),'Persistence replay differs from07: '+col)
        dump(out/'baseline_replay.json',{'Persistence_matches07':True,'scope':'All five metrics, same full keys/target and saved prediction precision'})
        comparison=[{'source':'Accepted NB07',**r} for r in pins['accepted07'][config['fold']]['baseline_metrics']]+[{'source':'This NB08 run',**r} for r in metrics[1:]]
        rows_csv(out/'same_key_comparison.csv',comparison,list(comparison[0]));dump(out/'comparison_provenance.json',{'baseline07_evidence_zip_sha256':pins['accepted07'][config['fold']].get('evidence_zip_sha256','FIXTURE_ONLY'),'same5NPY_cache_bytes':True,'new_candidate_metrics_recomputed_this_run':True,'baseline_metrics_source':'Preserved verified07tables, not refitted or relabelled as new08fits'})
        from candidate_development_results import figures
        figures(out)
        result={'status':'PASS_08_ONE_FAMILY_ONE_FOLD','family':config['family'],'fold':config['fold'],'completed_trials':len(models),'train_rows':len(np.load(out/'selected_train_keys.npy',mmap_mode='r')),'validation_select_rows':pred['rows'],'full_validation_select':True,'test_metrics_computed':False,'overall_method_selected':False,'data_directory':str(data),'score_cache':str(path),'source_semantics_verified':False,'next':'Complete all3families x3folds (9runs), aggregate equal-fold MAE; then09controlled ablation/seed stability. Preserve every trial and DATA.'}
    except Exception as exc:
        rc=2;(out/'traceback.txt').write_text(traceback.format_exc(),encoding='utf-8');print(traceback.format_exc(),flush=True);result={'status':'BLOCKED_08','family':config['family'],'fold':config['fold'],'error':repr(exc),'test_metrics_computed':False}
        active=out/'active_trial.json'
        if active.exists():
            trial=json.loads(active.read_text(encoding='utf-8'))
            if trial.get('status')=='RUNNING':
                trial.update({'status':'FAIL','error':repr(exc)});dump(out/'failed_trial.json',trial)
                ledger=out/'trial_ledger.json';dump(ledger,(json.loads(ledger.read_text(encoding='utf-8')) if ledger.exists() else [])+[trial])
    result['elapsed_seconds_before_packaging']=time.perf_counter()-start;dump(out/'summary.json',result)
    for name in ['candidate_development.py','candidate_development_results.py','study_window_loader.py','real_window_loader.py','pilot_runtime.py','pilot_feature_reference.py','time_data_audit.py']:
        p=Path(__file__).with_name(name)
        if p.is_file():shutil.copyfile(p,out/name)
    dump(out/'MANIFEST.json',{'files':[{'path':p.relative_to(out).as_posix(),'bytes':p.stat().st_size,'sha256':sha(p)} for p in sorted(out.rglob('*')) if p.is_file()],'self_excluded':True})
    archive=base/(runid+'_EVIDENCE.zip')
    with zipfile.ZipFile(archive,'w',zipfile.ZIP_DEFLATED) as z:
        for p in sorted(out.rglob('*')):
            if p.is_file():z.write(p,runid+'/'+p.relative_to(out).as_posix())
    dump(config['result_pointer_path'],{'evidence_directory':str(out),'evidence_zip':str(archive),'status':result['status']});print(json.dumps(result,indent=2),'\nSEND ZIP:',archive,flush=True);return rc

if __name__=='__main__':sys.exit(run(*[json.loads(Path(p).read_text(encoding='utf-8')) for p in sys.argv[1:4]]))
