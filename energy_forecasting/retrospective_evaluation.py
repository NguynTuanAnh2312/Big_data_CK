"""08B: frozen retrospective temporal evaluation, CPU; no fitting or selection."""
from pathlib import Path
from datetime import datetime, timezone
import json,sys,os,time,traceback,zipfile,gc,hashlib
import numpy as np
from inference_benchmark import file_sha,write_json,write_csv,make_model,predict_loaded

def canonical_sha(value):
    return hashlib.sha256(json.dumps(value,ensure_ascii=False,sort_keys=True,separators=(',',':')).encode()).hexdigest()

def metrics(y,p):
    y=np.asarray(y,dtype=np.float64);p=np.asarray(p,dtype=np.float64)
    if y.shape!=p.shape or not len(y) or not np.isfinite(y).all() or not np.isfinite(p).all() or (p<0).any():raise ValueError('Invalid metric inputs')
    e=p-y;den=np.abs(y).sum()
    if den<=0:raise ValueError('Undefined WAPE')
    return {'n':len(y),'MAE':float(np.abs(e).mean()),'RMSE':float(np.sqrt(np.square(e).mean())),'WAPE_percent':float(100*np.abs(e).sum()/den),'bias':float(e.mean())}

def resolve_file(name,preferred,predicate):
    candidates=[Path(preferred)/name] if preferred else [p for p in Path('/kaggle/input').rglob(name) if predicate(p)]
    if len(candidates)!=1 or not candidates[0].is_file():raise ValueError('Expected one '+name+'; set explicit input root. Found '+str(candidates))
    return candidates[0]

def load_model(root,rec):
    import torch,lightgbm as lgb
    scaler=json.loads((root/rec['scaler']).read_text()) if 'scaler' in rec else None
    if rec['family']=='LSTM':
        state=torch.load(root/rec['model'],map_location='cpu',weights_only=True)
        if state['seed']!=rec['seed'] or state['variant']!=rec['variant'] or state['scaler']!=scaler:raise ValueError('Checkpoint identity')
        model=make_model(64);model.load_state_dict(state['model_state'],strict=True);model.eval()
    elif rec['family']=='LightGBM':model=lgb.Booster(model_file=str(root/rec['model']))
    elif rec['family']=='Ridge':
        with np.load(root/rec['model'],allow_pickle=False) as a:model={k:a[k].copy() for k in a.files}
    else:model=None
    return model,scaler

def run(config,metadata):
    started=time.perf_counter();rid='PIPELINE_08B_RETROSPECTIVE_EVALUATION_'+datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%S_%fZ')
    out=Path(config['output_root'])/rid;out.mkdir(parents=True,exist_ok=False)
    checks=[];rows=[];parity=[];cost=[];result={'status':'RUNNING','training_performed':False,'evaluation_label':'Retrospective temporal evaluation; not untouched TEST','historical_test_exposure':True,'source_clock_verified':False,'limits':['Fixed sampled cohort, at most128windows per meter; not population-uniform.','All12frozen learned models and4baselines reported; no ensemble or best-seed selection.','Mean/sampleSD across3seeds is not a confidence interval.','CPU float32 replay tolerance is disclosed; fit hardware differs.','One descriptive inference execution, not a controlled latency benchmark.','SourceUTC clock semantics remain unverified; historicalTEST exposure retained.']}
    def check(name,ok,detail=''):
        checks.append({'check':name,'status':'PASS' if ok else 'FAIL','detail':str(detail)});print(checks[-1],flush=True)
        if not ok:raise ValueError(name+': '+str(detail))
    try:
        import torch,lightgbm as lgb,psutil
        from threadpoolctl import threadpool_limits
        torch.set_num_threads(4);torch.set_num_interop_threads(1);torch.use_deterministic_algorithms(True)
        check('CONFIG',config['threads']==4 and config['batch_rows']==2048)
        write_json(out/'config.json',config);write_json(out/'environment.json',{'python':sys.version,'numpy':np.__version__,'torch':str(torch.__version__),'lightgbm':lgb.__version__,'cpu_logical':os.cpu_count(),'ram_bytes':psutil.virtual_memory().total,'device':'cpu','threads':4})
        mp=resolve_file('INPUT_MANIFEST.json',config.get('models_root',''),lambda p:file_sha(p)==metadata['pack_manifest_sha256'])
        check('MODEL_PACK_MANIFEST',file_sha(mp)==metadata['pack_manifest_sha256']);root=mp.parent;manifest=json.loads(mp.read_text())
        check('POLICY',canonical_sha(manifest['policy'])==metadata['complete']['policy_sha256'])
        records=manifest['models'];check('MODEL_SET',len(records)==16 and len({x['id'] for x in records})==16)
        write_json(out/'input_manifest.json',manifest);write_json(out/'evaluation_policy.json',manifest['policy'])
        for a in manifest['files']:
            q=(root/a['path']).resolve();check('MODEL_FILE_'+a['path'],q.is_relative_to(root.resolve()) and q.is_file() and q.stat().st_size==a['bytes'] and file_sha(q)==a['sha256'])
        cp=resolve_file('COMPLETE.json',config.get('cache_root',''),lambda p:json.loads(p.read_text()).get('key_sha256')==metadata['complete']['key_sha256'])
        complete=json.loads(cp.read_text());check('COHORT_COMPLETE',complete==metadata['complete']);cache=cp.parent
        check('COHORT_POLICY',canonical_sha(json.loads((cache/'evaluation_policy.json').read_text()))==complete['policy_sha256'])
        write_json(out/'cohort_complete.json',complete);write_json(out/'resolved_inputs.json',{'models_root':str(root),'cache_root':str(cache)})
        arrays={}
        for a in complete['arrays']:
            q=cache/a['file'];check('CACHE_HASH_'+a['file'],q.is_file() and q.stat().st_size==a['bytes'] and file_sha(q)==a['sha256'])
            value=np.load(q,mmap_mode='r',allow_pickle=False);check('CACHE_SHAPE_'+a['file'],list(value.shape)==a['shape'] and str(value.dtype)==a['dtype']);arrays[Path(a['file']).stem]=value
        h,f,y,r,t=[arrays[k] for k in ['hist','feat','y','rank','ts']];n=len(y)
        keys=np.empty(n,dtype=[('rank','<i4'),('ts','<i8')]);keys['rank']=r;keys['ts']=t
        check('COHORT_KEYS',hashlib.sha256(keys.tobytes()).hexdigest()==complete['key_sha256'] and len(np.unique(keys))==n and len(np.unique(r))==5198)
        check('COHORT_BOUNDS',n==665196 and (t>np.datetime64('2013-10-26T20:30:00','ns').astype('int64')).all() and (t<=np.datetime64('2014-02-28T00:00:00','ns').astype('int64')).all())
        check('INPUT_VALIDITY',np.isfinite(h).all() and np.isfinite(f).all() and np.isfinite(y).all() and (y>=0).all())
        np.savez_compressed(out/'cohort_keys_actual.npz',rank=r,timestamp_ns=t,actual=y)
        with threadpool_limits(limits=4):
            # Replay every fitted bundle BEFORE computing any new test predictions.
            for rec in records:
                loaded=load_model(root,rec)
                if 'fixture' in rec:
                    with np.load(root/rec['fixture'],allow_pickle=False) as a:
                        p=predict_loaded(rec,loaded,a['history'],a['features'],4);expected=a[rec['fixture_prediction_key']]
                    atol,rtol=(1e-5,1e-4) if rec['family']=='LSTM' else (1e-10,1e-8)
                    parity.append({'model':rec['id'],'rows':len(p),'max_abs_error':float(np.abs(p-expected).max()),'atol':atol,'rtol':rtol})
                    check('REPLAY_'+rec['id'],np.allclose(p,expected,atol=atol,rtol=rtol))
                del loaded;gc.collect()
            for rec in records:
                loaded=load_model(root,rec);start=time.perf_counter();pred=np.empty(n,dtype=np.float64)
                for lo in range(0,n,config['batch_rows']):
                    hi=min(n,lo+config['batch_rows']);pred[lo:hi]=predict_loaded(rec,loaded,h[lo:hi],f[lo:hi],4)
                seconds=time.perf_counter()-start;check('PREDICTIONS_'+rec['id'],np.isfinite(pred).all() and (pred>=0).all())
                row={'model':rec['id'],'group':rec['group'],'seed':rec.get('seed',''),**metrics(y,pred)};rows.append(row)
                cost.append({'model':rec['id'],'seconds_one_execution':seconds,'rows':n,'scope':'transforms+prediction,excludesload/hash/disk;notcontrolledbenchmark'})
                np.savez_compressed(out/(rec['id']+'_predictions.npz'),prediction=pred)
                write_csv(out/'metrics_each_run.csv',rows);print('RESULT',row,flush=True);del loaded,pred;gc.collect()
        aggregate=[]
        for group in dict.fromkeys(x['group'] for x in records):
            selected=[x for x in rows if x['group']==group];row={'group':group,'runs':len(selected),'n':n}
            for k in ['MAE','RMSE','WAPE_percent','bias']:
                a=np.array([x[k] for x in selected]);row[k+'_mean']=float(a.mean());row[k+'_sample_sd']=float(a.std(ddof=1)) if len(a)>1 else None
            aggregate.append(row)
        check('COVERAGE',len(rows)==16 and len(aggregate)==8)
        write_csv(out/'metrics_mean_sample_sd.csv',aggregate)
        result.update(status='PASS_08B_RETROSPECTIVE_EVALUATION',models=16,rows=n,meters=5198,key_sha256=complete['key_sha256'],policy_sha256=complete['policy_sha256'])
    except Exception as error:
        result.update(status='BLOCKED_08B',error=repr(error));(out/'traceback.txt').write_text(traceback.format_exc());print(traceback.format_exc(),flush=True)
    finally:
        write_csv(out/'checklist.csv',checks);write_csv(out/'replay_parity.csv',parity);write_csv(out/'inference_cost_descriptive.csv',cost)
        result['elapsed_seconds_before_packaging']=time.perf_counter()-started;result['checks']={s:sum(x['status']==s for x in checks) for s in ['PASS','FAIL']};write_json(out/'summary.json',result)
        for name in ['retrospective_evaluation.py','inference_benchmark.py']:(out/name).write_bytes((Path(__file__).parent/name).read_bytes())
        write_json(out/'MANIFEST.json',{'files':[{'path':p.name,'bytes':p.stat().st_size,'sha256':file_sha(p)} for p in sorted(out.iterdir()) if p.is_file()],'self_hash_excluded':True})
        archive=out.parent/(rid+'_EVIDENCE.zip')
        with zipfile.ZipFile(archive,'w',zipfile.ZIP_DEFLATED) as z:
            for p in sorted(out.iterdir()):
                if p.is_file():z.write(p,rid+'/'+p.name)
        print('STATUS:',result['status'],'\nSEND ZIP:',archive,'\nSHA256:',file_sha(archive),flush=True)
    return result

if __name__=='__main__':
    result=run(json.loads(Path(sys.argv[1]).read_text()),json.loads(Path(sys.argv[2]).read_text()));sys.exit(0 if result['status'].startswith('PASS') else 2)
