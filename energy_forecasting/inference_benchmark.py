"""07C: native CPU replay and warm inference costs of frozen development bundles.

No fitting, model selection, TEST access or full-cache input. See the notebook
for locked settings. Timing includes input transformations and inverse output,
but excludes history-to-feature construction, disk I/O and model loading.
"""
import csv
import hashlib
import io
import json
import os
import platform
import sys
import time
import traceback
import zipfile
from datetime import datetime, timezone
from pathlib import Path

import numpy as np


def file_sha(path):
    h = hashlib.sha256()
    with Path(path).open('rb') as f:
        for b in iter(lambda: f.read(8*1024*1024), b''):
            h.update(b)
    return h.hexdigest()


def write_json(path, value):
    Path(path).write_text(json.dumps(value, ensure_ascii=False, indent=2, allow_nan=False), encoding='utf-8')


def write_csv(path, values):
    if values:
        with Path(path).open('w', encoding='utf-8-sig', newline='') as f:
            w = csv.DictWriter(f, fieldnames=list(values[0]))
            w.writeheader()
            w.writerows(values)


def resolve_pack(manifest_sha, explicit=''):
    if explicit:
        choices = [Path(explicit)/'INPUT_MANIFEST.json']
    else:
        choices = []
        for root in ['/kaggle/input', '/kaggle/working']:
            if not Path(root).exists():
                continue
            for folder, dirs, files in os.walk(root):
                dirs[:] = [d for d in dirs if d not in ['.git','halfhourly','halfhourly_dataset','forecast_30m_chunked']]
                if 'INPUT_MANIFEST.json' in files:
                    candidate = Path(folder)/'INPUT_MANIFEST.json'
                    if file_sha(candidate) == manifest_sha:
                        choices.append(candidate)
    if len(choices) != 1:
        raise ValueError(f'Expected one extracted 07C input pack, found {len(choices)}. Add the supplied input ZIP as a Kaggle dataset; set input_root if multiple copies exist.')
    manifest = choices[0]
    if not manifest.is_file() or file_sha(manifest) != manifest_sha:
        raise ValueError('Input manifest hash mismatch')
    return manifest.parent, json.loads(manifest.read_text(encoding='utf-8'))


def load_bundle(root, record):
    import numpy as np
    import torch
    import lightgbm as lgb
    family = record['family']
    if family == 'LSTM':
        state = torch.load(root/record['model'], map_location='cpu', weights_only=True)
        model = make_model(64)
        model.load_state_dict(state['model_state'], strict=True)
        model.eval()
        scaler = json.loads((root/record['scaler']).read_text(encoding='utf-8'))
        if state['scaler'] != scaler or state['seed'] != 42 or state['variant'] != record['variant']:
            raise ValueError('Checkpoint identity/scaler mismatch')
        return model, scaler
    if family == 'LightGBM':
        return lgb.Booster(model_file=str(root/record['model'])), json.loads((root/record['scaler']).read_text(encoding='utf-8'))
    if family == 'Ridge':
        with np.load(root/record['model'], allow_pickle=False) as a:
            return {k:a[k].copy() for k in a.files}, None
    return None, None


def predict_loaded(record, loaded, history, features, threads):
    import numpy as np
    model, scaler = loaded
    family = record['family']
    if family == 'LSTM':
        return predict_numpy(model, history, features, scaler, scaler['scaled'], 'cpu', batch=2048)
    if family == 'LightGBM':
        x, scale = tree_transform(history, features, scaler['floor_kwh'], scaler['scaled'])
        return np.maximum(np.asarray(model.predict(x, num_threads=threads), dtype=np.float64), 0)*scale
    if family == 'Ridge':
        x = np.concatenate([history.astype(np.float64), features.astype(np.float64)], axis=1)
        return np.maximum(((x-model['mean'])/model['scale'])@model['coef']+float(model['intercept']), 0)
    col = {'Persistence':0,'SeasonalNaive48':2,'SeasonalNaive336':3}[record['id']]
    return features[:, col].copy()


def run_benchmark(config, expected_manifest_sha, source_file=None):
    start = time.perf_counter()
    run_id = 'PIPELINE_07C_INFERENCE_CPU_'+datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%S_%fZ')
    out = Path(config['output_root'])/run_id
    out.mkdir(parents=True, exist_ok=False)
    checks, parity, raw, loads, aggregate = [], [], [], [], []
    summary = {'status':'RUNNING','stage':'FROZEN_BUNDLE_REPLAY_AND_CPU_INFERENCE',
               'test_or_portugal_read':False,'training_performed':False,
               'limits':[
                   'All model bundles use seed42, chosen uniformly, not the best observed seed. No final model is selected here.',
                   'Replay points are known development validation fixtures; no new forecast-accuracy evaluation.',
                   'Warm resident-model timings on one CPU allocation, randomized blocks; repetitions are not independent machines.',
                   '1024 common validation windows; timing batches use the first1/256/1024 of these same windows.',
                   'Includes per-model transforms and inverse output; excludes disk, loading, raw-history feature creation and network latency.',
                   'Load time is a single descriptive measurement after hashing; not a cold-load benchmark.',
                   'Very fast calls are repeated up to1000 times per timed observation; remaining timer noise is retained.',
                   'Passing replay does not close source-clock audit, final holdout policy or clean-environment release.'
               ]}

    def check(name, ok, detail=''):
        checks.append({'check':name,'status':'PASS' if ok else 'FAIL','detail':str(detail)})
        print(checks[-1], flush=True)
        if not ok:
            raise ValueError(name+': '+str(detail))

    try:
        check('LOCKED_BENCHMARK', config['threads']==4 and config['repeats']==5 and config['batch_sizes']==[1,256,1024]
              and config['order_seed']==20261028 and config['min_observation_seconds']==.05 and config['max_inner_calls']==1000)
        for key in ['OMP_NUM_THREADS','MKL_NUM_THREADS','OPENBLAS_NUM_THREADS','NUMEXPR_NUM_THREADS']:
            os.environ[key]=str(config['threads'])
        import numpy as np
        import torch
        import lightgbm as lgb
        import psutil
        from threadpoolctl import threadpool_limits, threadpool_info
        torch.set_num_threads(config['threads'])
        # Run in a fresh process, so inter-op settings have not been initialized.
        torch.set_num_interop_threads(1)
        torch.use_deterministic_algorithms(True)
        check('CPU_CAPACITY', (os.cpu_count() or 0)>=4, os.cpu_count())
        root, manifest = resolve_pack(expected_manifest_sha, config.get('input_root',''))
        write_json(out/'config.json',config)
        write_json(out/'input_manifest.json',manifest)
        check('INPUT_PROTOCOL',manifest['stage']=='07C_FROZEN_CPU_INPUTS' and len(manifest['models'])==10)
        for row in manifest['files']:
            path=(root/row['path']).resolve()
            check('HASH_'+row['path'], path.is_relative_to(root.resolve()) and path.is_file()
                  and path.stat().st_size==row['bytes'] and file_sha(path)==row['sha256'])
        with np.load(root/'common_windows.npz',allow_pickle=False) as a:
            common={k:a[k].copy() for k in a.files}
        h,f=common['history'],common['features']
        check('COMMON_INPUTS',h.shape==(1024,48) and f.shape==(1024,14) and np.isfinite(h).all()
              and np.isfinite(f).all() and (h>=0).all() and (f[:,:7]>=0).all()
              and np.array_equal(h[:,-1],f[:,0]) and np.array_equal(h[:,-2],f[:,1]) and np.array_equal(h[:,0],f[:,2]))
        records={r['id']:r for r in manifest['models']}
        loaded={}
        with threadpool_limits(limits=config['threads']):
            env={'python':sys.version,'numpy':np.__version__,'torch':str(torch.__version__),
                 'lightgbm':lgb.__version__,'platform':platform.platform(),'processor':platform.processor(),
                 'cpu_logical':os.cpu_count(),'cpu_physical':psutil.cpu_count(logical=False),
                 'ram_bytes':psutil.virtual_memory().total,'threads':config['threads'],'torch_interop_threads':1,
                 'device':'cpu','threadpools':threadpool_info()}
            if Path('/proc/cpuinfo').is_file():
                (out/'cpuinfo.txt').write_text(Path('/proc/cpuinfo').read_text(),encoding='utf-8')
            write_json(out/'environment.json',env)
            for name, record in records.items():
                t=time.perf_counter();loaded[name]=load_bundle(root,record);seconds=time.perf_counter()-t
                loads.append({'model':name,'seconds_once':seconds,'model_bytes':(root/record['model']).stat().st_size if 'model' in record else 0})
                tolerance=(1e-5,1e-4) if record['family']=='LSTM' else (1e-10,1e-8)
                if 'fixture' in record:
                    with np.load(root/record['fixture'],allow_pickle=False) as a:
                        fixture={k:a[k].copy() for k in a.files}
                    p=predict_loaded(record,loaded[name],fixture['history'],fixture['features'],config['threads'])
                    expected=fixture[record['fixture_prediction_key']]
                    ok=np.allclose(p,expected,atol=tolerance[0],rtol=tolerance[1])
                    parity.append({'model':name,'scope':'own_fixture','rows':len(p),'max_abs_error':float(abs(p-expected).max())})
                    check('OWN_FIXTURE_'+name,ok,parity[-1])
                p=predict_loaded(record,loaded[name],h,f,config['threads'])
                expected=common['expected__'+name]
                parity.append({'model':name,'scope':'common_windows','rows':len(p),'max_abs_error':float(abs(p-expected).max())})
                check('COMMON_PARITY_'+name,np.isfinite(p).all() and (p>=0).all() and np.allclose(p,expected,atol=tolerance[0],rtol=tolerance[1]),parity[-1])
                # Reload once, before timings. No model fitting or checkpoint mutation.
                second=load_bundle(root,record)
                p2=predict_loaded(record,second,h,f,config['threads'])
                check('RELOAD_PARITY_'+name,np.array_equal(p,p2))
                del second
            jobs=[(name,batch) for name in records for batch in config['batch_sizes']]
            inner={}
            for name,batch in jobs:
                for _ in range(3):predict_loaded(records[name],loaded[name],h[:batch],f[:batch],config['threads'])
                t=time.perf_counter();predict_loaded(records[name],loaded[name],h[:batch],f[:batch],config['threads']);dt=time.perf_counter()-t
                inner[name,batch]=min(config['max_inner_calls'],max(1,int(np.ceil(config['min_observation_seconds']/max(dt,1e-9)))))
            rng=np.random.default_rng(config['order_seed'])
            for repeat in range(config['repeats']):
                for order,j in enumerate(rng.permutation(len(jobs))):
                    name,batch=jobs[j];count=inner[name,batch]
                    t=time.perf_counter()
                    for _ in range(count):
                        p=predict_loaded(records[name],loaded[name],h[:batch],f[:batch],config['threads'])
                    dt=time.perf_counter()-t
                    check('TIMED_OUTPUT_'+str(repeat)+'_'+name+'_'+str(batch),np.isfinite(p).all() and np.allclose(p,common['expected__'+name][:batch],atol=1e-5,rtol=1e-4))
                    raw.append({'repeat':repeat+1,'order_in_block':order,'model':name,'batch_rows':batch,'inner_calls':count,
                                'observation_seconds':dt,'batch_latency_ms':1000*dt/count,'predictions_per_second':batch*count/dt})
                print(f'Completed timing block {repeat+1}/{config["repeats"]}',flush=True)
            for name,batch in jobs:
                selected=[r for r in raw if r['model']==name and r['batch_rows']==batch]
                row={'model':name,'batch_rows':batch,'repeats':len(selected)}
                for metric in ['batch_latency_ms','predictions_per_second']:
                    values=[r[metric] for r in selected]
                    row[metric+'_mean']=float(np.mean(values));row[metric+'_sample_sd']=float(np.std(values,ddof=1))
                aggregate.append(row)
        check('TIMING_COVERAGE',len(raw)==150 and len(aggregate)==30)
        summary.update(status='PASS_07C_CPU_REPLAY_AND_INFERENCE',model_count=len(records),timing_trials=len(raw),
                       source_manifest_sha256=expected_manifest_sha,rss_bytes_after_benchmark=psutil.Process().memory_info().rss)
    except Exception as error:
        summary.update(status='BLOCKED_07C',error=repr(error))
        (out/'traceback.txt').write_text(traceback.format_exc(),encoding='utf-8')
        print(traceback.format_exc(),flush=True)
    finally:
        summary['elapsed_seconds_before_packaging']=time.perf_counter()-start
        summary['checks']={label:sum(x['status']==label for x in checks) for label in ['PASS','FAIL']}
        for name,values in [('checklist',checks),('replay_parity',parity),('load_cost',loads),('inference_trials',raw),('inference_summary',aggregate)]:
            write_csv(out/(name+'.csv'),values)
        write_json(out/'summary.json',summary)
        if source_file and Path(source_file).is_file():
            (out/'inference_benchmark.py').write_bytes(Path(source_file).read_bytes())
        payload=[{'path':p.name,'bytes':p.stat().st_size,'sha256':file_sha(p)} for p in sorted(out.iterdir()) if p.is_file()]
        write_json(out/'MANIFEST.json',{'files':payload,'self_hash_excluded':True})
        archive=out.parent/(run_id+'_EVIDENCE.zip')
        with zipfile.ZipFile(archive,'w',zipfile.ZIP_DEFLATED) as z:
            for p in sorted(out.iterdir()):
                if p.is_file():z.write(p,run_id+'/'+p.name)
        print('STATUS:',summary['status'],'\nSEND ZIP:',archive,'\nSHA256:',file_sha(archive),flush=True)
    return summary,archive


def prepare_inputs(history,features,scaler,scaled):
    h=np.asarray(history,dtype=np.float32);f=np.asarray(features,dtype=np.float32)
    if h.ndim!=2 or f.ndim!=2 or h.shape[1]!=48 or f.shape[1]!=14 or len(h)!=len(f):raise ValueError('Expected history[N,48] / features[N,14]')
    if not np.isfinite(h).all() or not np.isfinite(f).all() or (h<0).any() or (f[:,:7]<0).any():raise ValueError('Invalid history/features')
    if not (np.allclose(h[:,-1],f[:,0],atol=1e-4,rtol=1e-4) and np.allclose(h[:,-2],f[:,1],atol=1e-4,rtol=1e-4) and np.allclose(h[:,0],f[:,2],atol=1e-4,rtol=1e-4)):raise ValueError('History/lag mismatch')
    if not (scaler['floor_kwh']>0 and scaler['sd']>1e-8):raise ValueError('Invalid scaler')
    sc=np.maximum(h.mean(axis=1,dtype=np.float64),float(scaler['floor_kwh'])).astype(np.float32) if scaled else np.ones(len(h),dtype=np.float32)
    seq=((np.log1p(h/sc[:,None])-scaler['mu'])/scaler['sd']).astype(np.float32)
    aux=f[:,2:].copy()
    if scaled:aux[:,:5]/=sc[:,None]
    else:aux[:,:5]=np.log1p(np.maximum(aux[:,:5],0))
    target_scaled=bool(scaler.get('target_scaled',scaled))
    target_sc=sc if target_scaled==scaled else (np.maximum(h.mean(axis=1,dtype=np.float64),float(scaler['floor_kwh'])).astype(np.float32) if target_scaled else np.ones(len(h),dtype=np.float32))
    base=h[:,-1].copy()/target_sc
    if not np.isfinite(seq).all() or not np.isfinite(aux).all():raise ValueError('Nonfinite normalized input')
    return np.ascontiguousarray(seq[:,:,None]),np.ascontiguousarray(aux),base.astype(np.float32),target_sc


def inverse(prediction,scale):
    return (np.maximum(np.asarray(prediction,dtype=np.float32),0)*np.asarray(scale,dtype=np.float32)).astype(np.float32)


def make_model(hidden_size):
    import torch
    from torch import nn
    class ResidualLSTM(nn.Module):
        def __init__(self):
            super().__init__()
            self.lstm=nn.LSTM(1,hidden_size,batch_first=True,num_layers=1)
            self.head=nn.Sequential(nn.Linear(hidden_size+12,32),nn.ReLU(),nn.Dropout(.10),nn.Linear(32,1))
            nn.init.zeros_(self.head[-1].weight);nn.init.zeros_(self.head[-1].bias)
        def forward(self,seq,aux,base):
            _,(h,_)=self.lstm(seq)
            return base+self.head(torch.cat((h[-1],aux),dim=1)).squeeze(-1)
    return ResidualLSTM()


def predict_numpy(model,history,features,scaler,scaled,device,batch=2048):
    import torch
    model.eval();pred=np.empty(len(history),dtype=np.float32)
    with torch.inference_mode():
        for i in range(0,len(history),batch):
            seq,aux,base,sc=prepare_inputs(history[i:i+batch],features[i:i+batch],scaler,scaled)
            output=model(torch.from_numpy(seq).to(device),torch.from_numpy(aux).to(device),torch.from_numpy(base).to(device)).cpu().numpy()
            pred[i:i+len(sc)]=inverse(output,sc)
    return pred


def tree_transform(history,features,floor,scaled):
    h=np.asarray(history,dtype=np.float32);f=np.asarray(features,dtype=np.float32).copy()
    if h.ndim!=2 or f.ndim!=2 or h.shape[1]!=48 or f.shape[1]!=14 or len(h)!=len(f):raise ValueError('Expected history[N,48], features[N,14]')
    if not np.isfinite(h).all() or not np.isfinite(f).all() or (h<0).any() or (f[:,:7]<0).any():raise ValueError('Invalid input')
    if not (np.allclose(h[:,-1],f[:,0],atol=1e-4,rtol=1e-4) and np.allclose(h[:,-2],f[:,1],atol=1e-4,rtol=1e-4) and np.allclose(h[:,0],f[:,2],atol=1e-4,rtol=1e-4)):raise ValueError('History/lag mismatch')
    if floor<=0 or not np.isfinite(floor):raise ValueError('Invalid floor')
    sc=np.maximum(h.mean(axis=1,dtype=np.float64),float(floor)).astype(np.float32) if scaled else np.ones(len(h),dtype=np.float32)
    if scaled:h=h/sc[:,None];f[:,:7]/=sc[:,None]
    x=np.concatenate([h,f],axis=1).astype(np.float32)
    if not np.isfinite(x).all():raise ValueError('Nonfinite transformed input')
    return x,sc


if __name__ == '__main__':
    import argparse
    parser=argparse.ArgumentParser()
    parser.add_argument('--config',required=True)
    parser.add_argument('--manifest-sha',required=True)
    args=parser.parse_args()
    result,archive=run_benchmark(json.loads(Path(args.config).read_text(encoding='utf-8')),args.manifest_sha,__file__)
    sys.exit(0 if result['status']=='PASS_07C_CPU_REPLAY_AND_INFERENCE' else 2)
