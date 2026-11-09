"""NB07: streamed matched-cohort baselines, fold TRAIN/VALIDATION only."""
from pathlib import Path
from datetime import datetime,timezone
import gc,hashlib,importlib.metadata,json,math,os,shutil,sys,time,traceback,zipfile
from time_data_audit import check,dump,sha,rows_csv
from pilot_runtime import Memory,hardware
from real_window_loader import inputs
from study_window_loader import phase_cache,open_cache,close_cache,release_owned

NAIVE=['Persistence','SeasonalNaive48','SeasonalNaive336','RollingMean6','RollingMean48','RollingMedian48']

def design(a,ids):
    import numpy as np
    x=np.concatenate([np.asarray(a['history'][ids],dtype='float64'),np.asarray(a['features'][ids],dtype='float64')],axis=1)
    check(bool(np.isfinite(x).all()),'Nonfinite linear input')
    return x

def train_moments(a,batch):
    import numpy as np
    n=len(a['keys']);count=0;mu=np.zeros(354);m2=np.zeros(354)
    for lo in range(0,n,batch):
        x=design(a,slice(lo,min(n,lo+batch)));k=len(x);delta=x.mean(0)-mu
        m2+=x.var(0)*k+delta*delta*count*k/(count+k);mu+=delta*k/(count+k);count+=k
    raw=np.sqrt(np.maximum(m2/count,0));return mu,np.maximum(raw,1e-6),raw

def standardized(a,ids,mu,sd):return (design(a,ids)-mu)/sd

def fit_ridge(a,mu,sd,config,out):
    import numpy as np
    n=len(a['keys']);gram=np.zeros((355,355));rhs=np.zeros(355);tick=time.perf_counter()
    for lo in range(0,n,config['eval_batch_rows']):
        hi=min(n,lo+config['eval_batch_rows']);x=standardized(a,slice(lo,hi),mu,sd);x=np.column_stack([np.ones(len(x)),x])
        y=np.asarray(a['target'][lo:hi]);gram+=x.T@x;rhs+=x.T@y
        if lo%(config['eval_batch_rows']*100)==0:print('RIDGE_GRAM',hi,'/',n,flush=True)
    check(bool(np.isfinite(gram).all()) and bool(np.isfinite(rhs).all()),'Nonfinite normal equations')
    models=[];base=time.perf_counter()-tick
    for lam in config['ridge_lambdas']:
        tick=time.perf_counter();g=gram.copy();diagonal=np.arange(1,355);g[diagonal,diagonal]+=n*lam;coef=np.linalg.solve(g,rhs)
        check(bool(np.isfinite(coef).all()),'Nonfinite Ridge coefficients')
        ident='Ridge_lambda'+str(lam);p=out/'models'/(ident+'.npz');np.savez(p,coef=coef,mean=mu,sd=sd)
        stored=np.load(p);probe=standardized(a,slice(0,min(n,128)),mu,sd)
        before=coef[0]+probe@coef[1:];after=stored['coef'][0]+probe@stored['coef'][1:]
        check(bool(np.array_equal(before,after)),'Ridge roundtrip failed')
        models.append({'id':ident,'family':'Ridge','lambda':lam,'path':str(p),'fit_seconds':base+time.perf_counter()-tick,'shared_gram_seconds':base,'best_epoch':None,'roundtrip_max_abs_kwh':float(np.abs(before-after).max())})
    return models

def linear_model(torch):return torch.nn.Linear(354,1)

def stop_mae(model,a,mu,sd,config,device):
    import numpy as np,torch
    n=len(a['keys']);error=0.;model.eval()
    with torch.no_grad():
        for lo in range(0,n,config['eval_batch_rows']):
            hi=min(n,lo+config['eval_batch_rows']);x=standardized(a,slice(lo,hi),mu,sd).astype('float32')
            pred=model(torch.from_numpy(x).to(device)).squeeze(1).clamp_min(0).cpu().numpy().astype('float64')
            error+=float(np.abs(pred-np.asarray(a['target'][lo:hi])).sum())
    return error/n

def fit_l1(a,stop,mu,sd,config,out,device,deadline):
    import numpy as np,torch
    n=len(a['keys']);models=[];curves=[]
    for lr in config['l1_learning_rates']:
        torch.manual_seed(config['seed']);np.random.seed(config['seed'])
        model=linear_model(torch).to(device)
        with torch.no_grad():model.weight.zero_();model.bias.fill_(float(np.mean(a['target'],dtype='float64')))
        optimizer=torch.optim.Adam(model.parameters(),lr=lr);rng=np.random.default_rng(config['seed'])
        ident='LinearL1_lr'+str(lr);path=out/'models'/(ident+'.pt');best=math.inf;stale=0;best_epoch=0;fit_start=time.perf_counter();difference=None
        for epoch in range(1,config['max_epochs']+1):
            check(time.perf_counter()<deadline,'Wall budget reached; keep failure evidence, do not silently reduce epochs or population')
            order=rng.permutation(n);tick=time.perf_counter();total=0.;model.train()
            for lo in range(0,n,config['batch_rows']):
                ids=order[lo:lo+config['batch_rows']];x=standardized(a,ids,mu,sd).astype('float32');y=np.array(a['target'][ids],dtype='float32',copy=True)
                optimizer.zero_grad(set_to_none=True);pred=model(torch.from_numpy(x).to(device)).squeeze(1)
                loss=torch.nn.functional.l1_loss(pred,torch.from_numpy(y).to(device));check(bool(torch.isfinite(loss).item()),'Nonfinite L1 loss')
                loss.backward();torch.nn.utils.clip_grad_norm_(model.parameters(),1.0);optimizer.step();total+=float(loss.item())*len(ids)
            score=stop_mae(model,stop,mu,sd,config,device)
            check(math.isfinite(score),'Nonfinite stopping score')
            improved=score<best
            if improved:
                best=score;best_epoch=epoch;stale=0
                torch.save({'state_dict':{k:v.detach().cpu() for k,v in model.state_dict().items()},'mean':mu.tolist(),'sd':sd.tolist(),'epoch':epoch,'stop_mae_kwh':score,'lr':lr},path)
                # Compare the live best model against a fresh reload, not two reloads.
                loaded=linear_model(torch).to(device);loaded.load_state_dict(torch.load(path,map_location='cpu',weights_only=True)['state_dict'])
                probe=standardized(a,slice(0,min(128,n)),mu,sd).astype('float32')
                with torch.no_grad():
                    xp=torch.from_numpy(probe).to(device);difference=float((loaded(xp)-model(xp)).abs().max().item())
                check(difference==0,'Linear live-model/save/reload parity failed');del loaded
            else:stale+=1
            row={'candidate':ident,'epoch':epoch,'train_L1_kwh':total/n,'validation_stop_MAE_kwh':score,'seconds_including_stop':time.perf_counter()-tick,'new_best':improved}
            curves.append(row);rows_csv(out/'linear_l1_epochs.csv',curves,list(row));print('LINEAR_L1',row,flush=True)
            if stale>=config['patience']:break
        models.append({'id':ident,'family':'LinearL1','learning_rate':lr,'path':str(path),'fit_seconds':time.perf_counter()-fit_start,'shared_gram_seconds':None,'best_epoch':best_epoch,'stop_MAE_kwh':best,'roundtrip_max_abs_kwh':difference})
        del model,optimizer;gc.collect()
        if device.startswith('cuda'):torch.cuda.empty_cache()
    return models

def score_all(a,models,mu,sd,config,out,data,train_meters,device):
    import numpy as np,torch
    n=len(a['keys']);names=NAIVE+[m['id'] for m in models];pdir=data/'predictions';pdir.mkdir();m=len(names)
    pred=np.lib.format.open_memmap(pdir/'predictions.npy',mode='w+',dtype='float32',shape=(n,m))
    # Copy via memory maps so preserved predictions do not depend on scratch-cache lifetime.
    for name in ['keys','target']:
        arr=np.lib.format.open_memmap(pdir/(name+'.npy'),mode='w+',dtype=a[name].dtype,shape=(n,))
        for lo in range(0,n,config['eval_batch_rows']):arr[lo:lo+config['eval_batch_rows']]=a[name][lo:lo+config['eval_batch_rows']]
        arr.flush();del arr
    learners=[]
    for rec in models:
        if rec['family']=='Ridge':learners.append(np.load(rec['path'])['coef'])
        else:
            net=linear_model(torch).to(device);net.load_state_dict(torch.load(rec['path'],map_location='cpu',weights_only=True)['state_dict']);net.eval();learners.append(net)
    codes=np.asarray(a['keys']>>np.uint64(32),dtype='int64');size=int(codes.max())+1
    counts=np.bincount(codes,minlength=size);meter_error=np.zeros((size,m));sums=np.zeros(m);squares=np.zeros(m);bias=np.zeros(m);negative=np.zeros(m,dtype='int64');target_sum=0.;tick=time.perf_counter()
    with torch.no_grad():
        for lo in range(0,n,config['eval_batch_rows']):
            hi=min(n,lo+config['eval_batch_rows']);h=np.asarray(a['history'][lo:hi],dtype='float64');x=standardized(a,slice(lo,hi),mu,sd)
            columns=[h[:,-1],h[:,-48],h[:,-336],h[:,-6:].mean(1),h[:,-48:].mean(1),np.median(h[:,-48:],axis=1)]
            for rec,model in zip(models,learners):
                columns.append(model[0]+x@model[1:] if rec['family']=='Ridge' else model(torch.from_numpy(x.astype('float32')).to(device)).squeeze(1).cpu().numpy())
            raw=np.column_stack(columns);check(bool(np.isfinite(raw).all()),'Nonfinite prediction; no dropped keys')
            negative+=(raw<0).sum(0);saved=np.maximum(raw,0).astype('float32');check(bool(np.isfinite(saved).all()),'Prediction float32 overflow')
            pred[lo:hi]=saved;y=np.asarray(a['target'][lo:hi]);delta=saved.astype('float64')-y[:,None];ab=np.abs(delta)
            sums+=ab.sum(0);squares+=(delta*delta).sum(0);bias+=delta.sum(0);target_sum+=float(y.sum())
            for j in range(m):meter_error[:,j]+=np.bincount(codes[lo:hi],weights=ab[:,j],minlength=size)
            if lo%(config['eval_batch_rows']*100)==0:print('FULL_VALIDATION_SCORE',hi,'/',n,flush=True)
    pred.flush();del pred;present=counts>0;baseline=sums[0]/n;metrics=[];meter_rows=[]
    for j,name in enumerate(names):
        mae=sums[j]/n;metrics.append({'candidate':name,'rows':n,'meters':int(present.sum()),'micro_MAE_kwh':float(mae),'RMSE_kwh':float(math.sqrt(squares[j]/n)),'WAPE_percent':float(100*sums[j]/target_sum) if target_sum else None,'bias_kwh':float(bias[j]/n),'macro_meter_MAE_kwh':float((meter_error[present,j]/counts[present]).mean()),'MAE_skill_vs_Persistence':float(1-mae/baseline) if baseline else None,'negative_before_clipping':int(negative[j])})
    for meter in np.flatnonzero(present):
        meter_rows.append({'meter_id':'MAC'+str(meter).zfill(6),'rows':int(counts[meter]),'seen_in_selected_TRAIN':int(meter) in train_meters,**{name:float(meter_error[meter,j]/counts[meter]) for j,name in enumerate(names)}})
    rows_csv(out/'validation_select_metrics.csv',metrics,list(metrics[0]));rows_csv(out/'meter_MAE.csv',meter_rows,list(meter_rows[0]))
    digest=hashlib.sha256(np.asarray(a['keys'],dtype='<u8').tobytes()).hexdigest()
    record={'candidate_order':names,'rows':n,'key_encoding':'uint64 numeric_MACsuffix<<32 | source_coordinate_epoch_seconds','ordered_key_bytes_sha256':digest,'target_dtype':'float64','prediction_dtype':'float32','metrics_from':'Saved float32 predictions cast to float64; original float64 targets','files':[{'path':f.name,'bytes':f.stat().st_size,'sha256':sha(f)} for f in sorted(pdir.glob('*.npy'))],'seconds':time.perf_counter()-tick,'unknown_TRAIN_meters':sum(not r['seen_in_selected_TRAIN'] for r in meter_rows),'unknown_TRAIN_rows':sum(r['rows'] for r in meter_rows if not r['seen_in_selected_TRAIN'])}
    dump(out/'prediction_manifest.json',record);dump(pdir/'PREDICTION_MANIFEST.json',record);return metrics,record

def run(config,pins,budget):
    base=Path(config['output_root']);base.mkdir(parents=True,exist_ok=True);runid='RENEWAL_07_'+config['fold']+'_'+datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%S_%fZ')
    out=base/runid;out.mkdir();data=base/(runid+'_DATA');data.mkdir();tick=time.perf_counter();deadline=tick+config['wall_limit_seconds'];rc=0
    dump(out/'config.json',config);dump(out/'input_pins.json',pins);dump(out/'training_budget.json',budget)
    try:
        import numpy as np,torch
        from threadpoolctl import threadpool_limits
        limits=threadpool_limits(limits=config['cpu_threads']);torch.set_num_threads(config['cpu_threads']);torch.use_deterministic_algorithms(True)
        check(config['device'] in ['cpu','cuda'],'Invalid device');device='cuda:0' if config['device']=='cuda' else 'cpu'
        check(config['device']!='cuda' or torch.cuda.is_available(),'Enable GPU T4; stopped before large IO')
        check(config['fold'] in ['winter','summer','autumn'],'Only development folds accepted; TEST is excluded')
        budget_digest=hashlib.sha256(json.dumps(budget,ensure_ascii=False,sort_keys=True,separators=(',',':'),allow_nan=False).encode('utf-8')).hexdigest()
        check(budget_digest==pins['training_budget_sha256'],'Locked training budget hash differs')
        check(config['max_epochs']>=1 and config['patience']>=1,'Invalid stopping caps')
        for key in ['train_rows','stop_rows','batch_rows','max_epochs','patience','ridge_lambdas','l1_learning_rates','seed']:
            check(config[key]==budget['baseline_config'][key],'Config differs from locked budget: '+key)
        environment=hardware()
        for name in ['pyarrow','threadpoolctl']:
            try:environment['libraries'][name]=importlib.metadata.version(name)
            except importlib.metadata.PackageNotFoundError:environment['libraries'][name]=getattr(__import__(name),'__version__','UNKNOWN_METADATA')
        environment['device_used']=device;environment['deterministic_algorithms']=True;environment['CUBLAS_WORKSPACE_CONFIG']=os.environ.get('CUBLAS_WORKSPACE_CONFIG')
        dump(out/'hardware.json',environment);verify_start=time.perf_counter();source,feature=inputs(config,pins,out)
        dump(out/'input_verification_time.json',{'seconds':time.perf_counter()-verify_start,'scope':'Full input hashes and markers, excluded from model fit times'})
        trainpath=phase_cache(source,feature,pins,config,'TRAIN',out,data);train=open_cache(trainpath)
        train_meters=set((np.unique(train['keys']>>np.uint64(32))).tolist())
        (out/'models').mkdir();shutil.copyfile(trainpath/'keys.npy',out/'selected_train_keys.npy')
        stoppath=phase_cache(source,feature,pins,config,'VALIDATION_STOP',out,data);stop=open_cache(stoppath)
        if device.startswith('cuda'):torch.cuda.reset_peak_memory_stats()
        with Memory() as mem:
            mt=time.perf_counter();mu,sd,raw=train_moments(train,config['eval_batch_rows']);np.savez(out/'models'/'train_scaler.npz',mean=mu,sd=sd,raw_sd=raw)
            dump(out/'train_scaler_contract.json',{'rows':len(train['keys']),'columns':354,'scope':'Selected fold TRAIN only; population standard deviation, floor1e-6','seconds':time.perf_counter()-mt,'target_scaling':False})
            models=fit_ridge(train,mu,sd,config,out)+fit_l1(train,stop,mu,sd,config,out,device,deadline)
        dump(out/'fit_resource.json',{'sampled_process_tree_rss_bytes':mem.peak,'sampling_seconds':.1,'scope':'Scaler, streamed Ridge and both LinearL1 fits; includes mapped pages, not system peak','peak_cuda_allocated_bytes':torch.cuda.max_memory_allocated() if device.startswith('cuda') else 0,'peak_cuda_reserved_bytes':torch.cuda.max_memory_reserved() if device.startswith('cuda') else 0})
        # Freeze all learned candidate files before reading VALIDATION_SELECT targets.
        dump(out/'model_freeze.json',{'models':models,'files':[{'path':p.relative_to(out).as_posix(),'sha256':sha(p),'bytes':p.stat().st_size} for p in sorted((out/'models').iterdir())],'no_selection_score_seen_yet':True})
        close_cache(train);close_cache(stop);release_owned(trainpath,data);release_owned(stoppath,data)
        dump(out/'scratch_release.json',{'TRAIN_cache_removed':not trainpath.exists(),'STOP_cache_removed':not stoppath.exists(),'scope':'Only this run-owned generated caches; source inputs read-only; key/manifests/scalers retained'})
        check(time.perf_counter()<deadline,'Wall budget reached before score; preserve frozen models')
        scorepath=phase_cache(source,feature,pins,config,'VALIDATION_SELECT',out,data);score=open_cache(scorepath)
        metrics,predictions=score_all(score,models,mu,sd,config,out,data,train_meters,device);close_cache(score)
        from matched_baseline_results import figures
        figures(out)
        result={'status':'PASS_07_MATCHED_BASELINES_ONE_FOLD','fold':config['fold'],'train_rows':config['train_rows'],'stop_rows':config['stop_rows'],'validation_select_rows':predictions['rows'],'candidates':len(metrics),'full_validation_select':True,'test_metrics_computed':False,'overall_method_selected':False,'data_directory':str(data),'score_cache':str(scorepath),'source_semantics_verified':False,'next':'Complete all3folds; aggregate equal-fold validation MAE, then freeze baseline settings for candidate development. Preserve this DATA/models.'}
    except Exception as exc:
        rc=2;(out/'traceback.txt').write_text(traceback.format_exc(),encoding='utf-8');print(traceback.format_exc(),flush=True);result={'status':'BLOCKED_07','fold':config['fold'],'error':repr(exc),'test_metrics_computed':False}
    result['elapsed_seconds_before_packaging']=time.perf_counter()-tick;dump(out/'summary.json',result)
    for name in ['matched_baselines.py','matched_baseline_results.py','study_window_loader.py','real_window_loader.py','pilot_feature_reference.py','pilot_runtime.py','time_data_audit.py']:
        p=Path(__file__).with_name(name)
        if p.exists():shutil.copyfile(p,out/name)
    dump(out/'MANIFEST.json',{'files':[{'path':p.relative_to(out).as_posix(),'bytes':p.stat().st_size,'sha256':sha(p)} for p in sorted(out.rglob('*')) if p.is_file()],'self_excluded':True})
    archive=base/(runid+'_EVIDENCE.zip')
    with zipfile.ZipFile(archive,'w',zipfile.ZIP_DEFLATED) as z:
        for p in sorted(out.rglob('*')):
            if p.is_file():z.write(p,runid+'/'+p.relative_to(out).as_posix())
    dump(config['result_pointer_path'],{'evidence_directory':str(out),'evidence_zip':str(archive),'status':result['status']});print(json.dumps(result,indent=2),'\nSEND ZIP:',archive,flush=True);return rc

if __name__=='__main__':sys.exit(run(*[json.loads(Path(p).read_text(encoding='utf-8')) for p in sys.argv[1:4]]))
