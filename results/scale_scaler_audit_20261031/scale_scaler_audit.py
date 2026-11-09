"""Audit frozen LSTM scaling without fitting, tuning, TEST or Portugal access."""
from pathlib import Path
from datetime import datetime, timezone
import ast, csv, hashlib, importlib.util, json, os, platform, sys, time, traceback, zipfile
import numpy as np

LIMITS = [
 'Targeted audit of four seed42 LSTM checkpoints; not a replay of all seeds or LightGBM.',
 'Historical references are extracted from the delivered training notebooks, with source hashes; checkpoint fixtures provide numerical corroboration, not proof of every historical training event.',
 'All TRAIN and validation history/feature rows are scanned; transform and model replay use frozen1024validation windows and deterministic edge cases.',
 'Scaler floor/mu/sd are re-estimated from pinned10M TRAIN only; validation does not enter estimation.',
 'Float64 refit identity and effective float32 scaler equivalence are reported separately. Small discrepancies are not attributed to a specific CPU/library cause without evidence.',
 'A nearly constant normalized feature is a representation property, not evidence that it causes any accuracy difference.',
 'No fitting, new accuracy evaluation, performance benchmark, TEST or Portugal read, or model selection.',
 'UTC convention and historically exposed TEST policy remain unchanged.'
]

def sha(path):
 h=hashlib.sha256()
 with Path(path).open('rb') as f:
  for b in iter(lambda:f.read(8*1024*1024),b''):h.update(b)
 return h.hexdigest()

def dump(path,value):
 Path(path).write_text(json.dumps(value,ensure_ascii=False,indent=2,allow_nan=False),encoding='utf-8')

def csvout(path,rows):
 if rows:
  with Path(path).open('w',encoding='utf-8-sig',newline='') as f:
   w=csv.DictWriter(f,fieldnames=list(rows[0]));w.writeheader();w.writerows(rows)

def load_module(path,name):
 spec=importlib.util.spec_from_file_location(name,path);m=importlib.util.module_from_spec(spec);spec.loader.exec_module(m);return m

def resolve_cache(config,pin):
 base=Path(config.get('cache_root') or config['search_root'])
 candidates=[base] if (base/'COMPLETE.json').is_file() else sorted({p.parent for p in base.rglob('COMPLETE.json')},key=str)
 candidates=[p for p in candidates if all((p/(n+'.npy')).is_file() and (p/(n+'.npy')).stat().st_size==r['bytes'] for n,r in pin['arrays'].items())]
 if not candidates:raise ValueError('Missing complete cache with12NPY files. Add actual05C/04B cache dataset; EVIDENCE-only ZIP is insufficient.')
 # Identical mounts are allowed; the chosen content is verified against every pinned array hash.
 return candidates[0]

def resolve_pack(config,meta):
 base=Path(config.get('bundle_source') or config['search_root'])
 if base.is_file():candidates=[base]
 else:
  candidates=list(base.rglob('INPUT_MANIFEST.json'))+[p for p in base.rglob('*.zip') if '07C' in p.name.upper()]
 for p in sorted(candidates,key=str):
  if sha(p)==(meta['pack_zip_sha256'] if p.suffix.lower()=='.zip' else meta['pack_manifest_sha256']):return p
 raise ValueError('Missing pinned PIPELINE_07C_INPUTS.zip or extracted INPUT_MANIFEST.json. Do not use07C_EVIDENCE in its place.')

def verified_pack(path,meta,out):
 z=None
 if path.suffix.lower()=='.zip':
  z=zipfile.ZipFile(path)
  if z.testzip() is not None:raise ValueError('Bundle CRC failure')
  choices=[n for n in z.namelist() if n.endswith('/INPUT_MANIFEST.json') or n=='INPUT_MANIFEST.json']
  if len(choices)!=1:raise ValueError('One bundle manifest required')
  raw=z.read(choices[0]);prefix=choices[0][:-len('INPUT_MANIFEST.json')]
  read=lambda n:z.read(prefix+n)
 else:
  raw=path.read_bytes();base=path.parent.resolve()
  def read(n):
   p=(base/n).resolve()
   if not p.is_relative_to(base):raise ValueError('Unsafe bundle member')
   return p.read_bytes()
 if hashlib.sha256(raw).hexdigest()!=meta['pack_manifest_sha256']:raise ValueError('Bundle manifest identity')
 manifest=json.loads(raw);selected=[r for r in manifest['models'] if r['family']=='LSTM']
 needed={'common_windows.npz'}|{r[k] for r in selected for k in ['model','scaler','fixture']}
 target=out/'bundle';target.mkdir()
 for rec in manifest['files']:
  b=read(rec['path'])
  if len(b)!=rec['bytes'] or hashlib.sha256(b).hexdigest()!=rec['sha256']:raise ValueError('Bundle payload:'+rec['path'])
  if rec['path'] in needed:
   dst=(target/rec['path']).resolve()
   if not dst.is_relative_to(target.resolve()):raise ValueError('Unsafe bundle output')
   dst.parent.mkdir(parents=True,exist_ok=True);dst.write_bytes(b)
 if z:z.close()
 return target,selected

def scan(h,f,floor,split):
 stats={'split':split,'rows':len(h),'floor_active_rows':0,'floor_boundary_rows':0,'unfloored_rows':0,'ratio_near_one_unfloored_rows':0,'max_abs_rolling48_vs_history_mean':0.,'max_abs_rolling6_vs_history_mean':0.,'max_abs_rolling_std48_vs_history_std':0.,'ratio_min':float('inf'),'ratio_max':-float('inf')}
 for i in range(0,len(h),70000):
  x=np.asarray(h[i:i+70000],dtype=np.float32);v=np.asarray(f[i:i+70000],dtype=np.float32)
  if not(np.isfinite(x).all() and np.isfinite(v).all() and (x>=0).all() and (v[:,:7]>=0).all()):raise ValueError('Invalid history/features')
  m=x.mean(axis=1,dtype=np.float64);sc=np.maximum(m,floor).astype(np.float32)
  for column,expected,key in [(5,m,'max_abs_rolling48_vs_history_mean'),(4,x[:,-6:].mean(axis=1,dtype=np.float64),'max_abs_rolling6_vs_history_mean'),(6,x.std(axis=1,ddof=1,dtype=np.float64),'max_abs_rolling_std48_vs_history_std')]:
   stats[key]=max(stats[key],float(abs(v[:,column]-expected).max()))
   if not np.allclose(v[:,column],expected,atol=1e-4,rtol=1e-4):raise ValueError('Rolling feature definition mismatch:'+key)
  if not(np.allclose(v[:,0],x[:,-1],atol=1e-4,rtol=1e-4) and np.allclose(v[:,1],x[:,-2],atol=1e-4,rtol=1e-4) and np.allclose(v[:,2],x[:,0],atol=1e-4,rtol=1e-4)):raise ValueError('History/lag mismatch')
  free=m>=floor;ratio=v[:,5]/sc
  stats['floor_active_rows']+=int((m<floor).sum());stats['floor_boundary_rows']+=int((m==floor).sum());stats['unfloored_rows']+=int(free.sum())
  stats['ratio_near_one_unfloored_rows']+=int((np.isclose(ratio,1.,atol=1e-6,rtol=1e-5)&free).sum())
  stats['ratio_min']=min(stats['ratio_min'],float(ratio.min()));stats['ratio_max']=max(stats['ratio_max'],float(ratio.max()))
 stats['floor_active_fraction']=stats['floor_active_rows']/len(h)
 stats['near_one_fraction_among_unfloored']=stats['ratio_near_one_unfloored_rows']/stats['unfloored_rows'] if stats['unfloored_rows'] else None
 return stats

def fit_scalers(hist):
 means=np.empty(len(hist),dtype=np.float64)
 for i in range(0,len(hist),100000):means[i:i+100000]=hist[i:i+100000].mean(axis=1,dtype=np.float64)
 positive=means[means>0]
 if not len(positive):raise ValueError('No positive TRAIN scales')
 floor=max(1e-4,float(.1*np.quantile(positive,.01)));del means,positive
 result={}
 for scaled in [False,True]:
  count=0;sm=0.;ss=0.
  for i in range(0,len(hist),70000):
   h=np.asarray(hist[i:i+70000],dtype=np.float32)
   if scaled:h=h/np.maximum(h.mean(axis=1,dtype=np.float64),floor).astype(np.float32)[:,None]
   u=np.log1p(h).astype(np.float64);count+=u.size;sm+=float(u.sum());ss+=float((u*u).sum())
  mu=sm/count;result[str(scaled)]={'floor_kwh':floor,'mu':mu,'sd':float(np.sqrt(max(ss/count-mu*mu,0))),'history_values':count,'train_rows':len(hist)}
 return result

def edge_cases(floor):
 h=np.stack([np.zeros(48),np.full(48,floor/10),np.full(48,floor),np.full(48,floor*10),np.linspace(0,3,48),np.full(48,1000)]).astype(np.float32)
 f=np.zeros((len(h),14),np.float32);f[:,0]=h[:,-1];f[:,1]=h[:,-2];f[:,2]=h[:,0];f[:,3]=h[:,0]
 f[:,4]=h[:,-6:].mean(axis=1,dtype=np.float64);f[:,5]=h.mean(axis=1,dtype=np.float64);f[:,6]=h.std(axis=1,ddof=1,dtype=np.float64)
 return h,f

def run(config,meta):
 begin=time.perf_counter();rid='PIPELINE_07D_SCALE_SCALER_'+datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%S_%fZ');out=Path(config['output_root'])/rid;out.mkdir(parents=True,exist_ok=False)
 checks=[];summary={'status':'RUNNING','limits':LIMITS,'training_performed':False,'test_or_portugal_read':False}
 def check(name,ok,detail=''):
  checks.append({'check':name,'status':'PASS' if ok else 'FAIL','detail':str(detail)});print(checks[-1],flush=True)
  if not ok:raise ValueError(name+': '+str(detail))
 try:
  check('CONFIG_LOCKED',config['threads']==4)
  for name,digest in meta['source_files'].items():check('SOURCE_'+name,sha(Path(__file__).parent/name)==digest)
  import torch
  torch.set_num_threads(4)
  refs=load_module(Path(__file__).with_name('historical_scale_reference.py'),'historical_scale_reference')
  current=load_module(Path(__file__).with_name('frozen_inference.py'),'frozen_inference')
  dump(out/'environment.json',{'python':sys.version,'platform':platform.platform(),'numpy':np.__version__,'torch':str(torch.__version__),'cuda_visible_devices':os.environ.get('CUDA_VISIBLE_DEVICES'),'threads':torch.get_num_threads()})
  cache=resolve_cache(config,meta['cache_pin']);complete=json.loads((cache/'COMPLETE.json').read_text(encoding='utf-8-sig'));pin=meta['cache_pin']
  check('CACHE_COMPLETE',complete.get('status')=='COMPLETE' and complete.get('protocol_sha256')==pin['protocol_sha256'])
  arrays={};fingerprints=[]
  for name,spec in pin['arrays'].items():
   path=cache/(name+'.npy');check('CACHE_HASH_'+name,sha(path)==spec['sha256'] and path.stat().st_size==spec['bytes'])
   a=np.load(path,mmap_mode='r',allow_pickle=False);check('CACHE_HEADER_'+name,list(a.shape)==spec['shape'] and str(a.dtype)==spec['dtype'] and a.flags.c_contiguous);arrays[name]=a
   fingerprints.append({'name':name,'bytes':path.stat().st_size,'sha256':spec['sha256']})
  csvout(out/'cache_fingerprints.csv',fingerprints)
  bundle,records=verified_pack(resolve_pack(config,meta),meta,out);check('BUNDLE_HASHES',True)
  check('FOUR_FACTORS',set(r['variant'] for r in records)=={'Original','SN','InputOnly','TargetOnly'})
  fitted=fit_scalers(arrays['hist']);dump(out/'recomputed_train_scalers.json',fitted);print('TRAIN scalers recomputed',flush=True)
  floor=fitted['True']['floor_kwh'];statistics=[scan(arrays['hist'],arrays['feat'],floor,'train'),scan(arrays['val_hist'],arrays['val_feat'],floor,'validation')]
  csvout(out/'scale_feature_statistics.csv',statistics);check('FULL_CACHE_FEATURE_CHECKS',True)
  with np.load(bundle/'common_windows.npz',allow_pickle=False) as a:common={k:a[k].copy() for k in a.files}
  ix=common['validation_row'];h=common['history'];f=common['features'];check('FIXTURE_CACHE_PARITY',np.array_equal(h,arrays['val_hist'][ix]) and np.array_equal(f,arrays['val_feat'][ix]) and np.array_equal(common['actual'],arrays['val_y'][ix]) and np.array_equal(common['rank'],arrays['val_rank'][ix]) and np.array_equal(common['timestamp_ns'],arrays['val_ts'][ix]))
  replay=[];scaler_rows=[];strict_mismatches=[]
  for rec in records:
   scaler=json.loads((bundle/rec['scaler']).read_text());fit=fitted[str(scaler['scaled'])]
   strict=all(np.isclose(scaler[k],fit[k],atol=1e-10,rtol=1e-9) for k in ['floor_kwh','mu','sd'])
   if not strict:strict_mismatches.append(rec['id'])
   for key in ['floor_kwh','mu','sd']:
    scaler_rows.append({'model':rec['id'],'parameter':key,'stored_float64':scaler[key],'refit_float64':fit[key],'difference_refit_minus_stored':fit[key]-scaler[key],'float64_exact_equal':scaler[key]==fit[key],'original_isclose_pass':bool(np.isclose(scaler[key],fit[key],atol=1e-10,rtol=1e-9)),'effective_float32_equal':bool(np.float32(scaler[key])==np.float32(fit[key]))})
   csvout(out/'scaler_comparison.csv',scaler_rows)
   check('TRAIN_SCALER_METADATA_'+rec['id'],scaler['train_rows']==10000000 and scaler['history_values']==480000000)
   check('TRAIN_FLOOR_EXACT_'+rec['id'],scaler['floor_kwh']==fit['floor_kwh'],{'stored':scaler['floor_kwh'],'refit':fit['floor_kwh']})
   check('TRAIN_SCALER_EFFECTIVE_FLOAT32_'+rec['id'],all(np.isfinite(fit[k]) and np.float32(scaler[k])==np.float32(fit[k]) for k in ['mu','sd']),{'stored_mu_sd':[scaler['mu'],scaler['sd']],'refit_mu_sd':[fit['mu'],fit['sd']],'original_strict_isclose':strict})
   state=torch.load(bundle/rec['model'],map_location='cpu',weights_only=True)
   check('CHECKPOINT_'+rec['id'],state['scaler']==scaler and state['variant']==rec['variant'] and state['seed']==42 and state['hidden_size']==64)
   historical=refs.original_prepare_inputs if rec['variant'] in ['Original','SN'] else refs.ablation_prepare_inputs
   refitted=scaler.copy();refitted.update({k:fit[k] for k in ['floor_kwh','mu','sd']})
   u=np.log1p(h)
   check('NORMALIZATION_DTYPE_'+rec['id'],((u-scaler['mu'])/scaler['sd']).dtype==np.float32)
   check('STORED_VS_REFIT_TRANSFORM_'+rec['id'],all(np.array_equal(a,b) for a,b in zip(current.prepare_inputs(h,f,scaler,scaler['scaled']),current.prepare_inputs(h,f,refitted,scaler['scaled']))))
   for a,b in zip(historical(h,f,scaler,scaler['scaled']),current.prepare_inputs(h,f,scaler,scaler['scaled'])):check('TRANSFORM_'+rec['id'],np.array_equal(a,b))
   eh,ef=edge_cases(floor)
   check('EDGE_CASE_TRANSFORM_'+rec['id'],all(np.array_equal(a,b) for a,b in zip(historical(eh,ef,scaler,scaler['scaled']),current.prepare_inputs(eh,ef,scaler,scaler['scaled']))))
   check('STORED_VS_REFIT_EDGE_'+rec['id'],all(np.array_equal(a,b) for a,b in zip(current.prepare_inputs(eh,ef,scaler,scaler['scaled']),current.prepare_inputs(eh,ef,refitted,scaler['scaled']))))
   invalid=eh.copy();invalid[0,0]=np.nan;rejected=False
   try:current.prepare_inputs(invalid,ef,scaler,scaler['scaled'])
   except ValueError:rejected=True
   check('NONFINITE_REJECTED_'+rec['id'],rejected)
   old=refs.make_model(64);old.load_state_dict(state['model_state'],strict=True)
   new=current.make_model(64);new.load_state_dict(state['model_state'],strict=True)
   old_pred=(refs.original_predict if rec['variant'] in ['Original','SN'] else refs.ablation_predict)(old,h,f,scaler,scaler['scaled'],'cpu',batch=128)
   new_pred=current.predict_numpy(new,h,f,scaler,scaler['scaled'],'cpu',batch=128)
   refit_pred=current.predict_numpy(new,h,f,refitted,scaler['scaled'],'cpu',batch=128)
   check('STORED_VS_REFIT_PREDICTION_'+rec['id'],np.array_equal(new_pred,refit_pred))
   with np.load(bundle/rec['fixture'],allow_pickle=False) as a:fixture={k:a[k].copy() for k in a.files}
   fixture_pred=current.predict_numpy(new,fixture['history'],fixture['features'],scaler,scaler['scaled'],'cpu',batch=128)
   expected=common['expected__'+rec['id']];ref=fixture[rec['fixture_prediction_key']]
   check('PREDICTION_PARITY_'+rec['id'],np.allclose(old_pred,new_pred,atol=1e-5,rtol=1e-4) and np.allclose(new_pred,expected,atol=1e-5,rtol=1e-4) and np.allclose(fixture_pred,ref,atol=1e-5,rtol=1e-4))
   replay.append({'model':rec['id'],'rows':len(h),'max_abs_training_vs_current':float(abs(old_pred-new_pred).max()),'max_abs_current_vs_saved':float(abs(new_pred-expected).max()),'max_abs_fixture_replay':float(abs(fixture_pred-ref).max())})
  csvout(out/'prediction_parity.csv',replay)
  # Algebraic diagnostic before output clipping; no fitting or accuracy estimate.
  scale=np.maximum(h.mean(axis=1,dtype=np.float64),floor).astype(np.float32);y=common['actual'].astype(np.float64);residual=np.linspace(-.3,.3,len(y));raw=h[:,-1]+scale*residual
  normalized=np.abs((y-h[:,-1])/scale-residual);weighted=np.abs(y-raw)/scale
  check('NORMALIZED_L1_IDENTITY',np.allclose(normalized,weighted,atol=1e-12,rtol=1e-10))
  dump(out/'representation_contract.json',{'auxiliary_original':'log1p on5load columns;7calendar unchanged;no subsequent auxiliary zscore','auxiliary_SN':'divide5load columns by history scale;7calendar unchanged;no subsequent auxiliary zscore','sequence':'log1p then TRAIN scalar mu/sd','rolling48_normalized':'approximately1 when history_mean>=floor; floating-point tolerances apply','normalized_loss':'raw preclip absolute error divided by history scale','scope':'transform parity covers1024frozen validation windows; model parity covers all4seed42LSTM variants','causal_accuracy_claim':False})
  sh,sf=edge_cases(floor);s=np.maximum(sh.mean(axis=1,dtype=np.float64),floor).astype(np.float32)
  diagnostic=[]
  for i in range(len(sh)):
   diagnostic.append({'case':['zero','below_floor','floor_boundary','above_floor','varying_shape','high_constant'][i],'history_mean':float(sh[i].mean(dtype=np.float64)),'scale':float(s[i]),'mean_history_div_scale':float((sh[i]/s[i]).mean()),'mean_log1p_history_div_scale':float(np.log1p(sh[i]/s[i]).mean())})
  csvout(out/'edge_case_representation.csv',diagnostic)
  summary.update(status='PASS_07D_SCALE_SCALER_AUDIT',train_rows=10000000,validation_rows=683726,checkpoint_variants=[r['variant'] for r in records],scale_statistics=statistics,scaler_equality_scope='Effective float32 equality; not asserted float64 refit identity',original_strict_scaler_mismatches=strict_mismatches)
 except Exception as e:
  summary.update(status='BLOCKED_07D',error=repr(e));(out/'traceback.txt').write_text(traceback.format_exc(),encoding='utf-8');print(traceback.format_exc(),flush=True)
 finally:
  dump(out/'analysis_plan.json',meta);dump(out/'config.json',config);csvout(out/'checklist.csv',checks)
  summary.update(elapsed_seconds=time.perf_counter()-begin,checks={s:sum(r['status']==s for r in checks) for s in ['PASS','FAIL']});dump(out/'summary.json',summary)
  for name in ['scale_scaler_audit.py','historical_scale_reference.py','frozen_inference.py']:
   p=Path(__file__).with_name(name)
   if p.is_file():(out/name).write_bytes(p.read_bytes())
  # Large model payloads are already pinned by the source manifest; do not duplicate them in EVIDENCE.
  files=[{'path':p.name,'bytes':p.stat().st_size,'sha256':sha(p)} for p in sorted(out.iterdir()) if p.is_file()]
  dump(out/'MANIFEST.json',{'files':files,'self_hash_excluded':True})
  archive=out.parent/(rid+'_EVIDENCE.zip')
  with zipfile.ZipFile(archive,'w',zipfile.ZIP_DEFLATED) as z:
   for rec in files:z.write(out/rec['path'],rid+'/'+rec['path'])
   z.write(out/'MANIFEST.json',rid+'/MANIFEST.json')
  print('STATUS:',summary['status'],'\nSEND ZIP:',archive,'\nSHA256:',sha(archive),flush=True)
 return summary

if __name__=='__main__':
 result=run(json.loads(Path(sys.argv[1]).read_text()),json.loads(Path(sys.argv[2]).read_text()))
 sys.exit(0 if result['status']=='PASS_07D_SCALE_SCALER_AUDIT' else 2)
