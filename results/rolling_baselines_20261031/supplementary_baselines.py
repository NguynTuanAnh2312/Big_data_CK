"""Fixed rolling baselines on the existing development/retrospective cohorts."""
from pathlib import Path
from datetime import datetime, timezone
import csv,hashlib,json,os,platform,sys,time,traceback,zipfile
import numpy as np

MODELS=['RollingMean6','RollingMean48','RollingMedian48']
LABELS={'LSTM_Original':'Original LSTM','LSTM_SN':'SN-LSTM','LightGBM_Original':'Original LightGBM','LightGBM_ScaleAware':'ScaleAware LightGBM','Ridge_alpha1':'Ridge','Persistence':'Persistence','SeasonalNaive48':'Seasonal Naive 48','SeasonalNaive336':'Seasonal Naive 336','RollingMean6':'Rolling mean 6','RollingMean48':'Rolling mean 48','RollingMedian48':'Rolling median 48'}
LIMITS=[
 'Supplementary baselines specified after retrospective results were observed; not preregistered confirmation.',
 'Same fixed development683726 and retrospective665196 keys/actuals; no resampling, retuning or model selection.',
 'Three deterministic predictions from preceding history only; no fitting or target-dependent baseline weights.',
 'Arithmetic mean over last6/48 intervals; median48 is the arithmetic midpoint of the two middle order statistics. Unit remains kWh per30minute interval, not cumulative energy.',
 'Float64 arithmetic applied to pinned float32 histories; rolling feature parity uses documented tolerance, not bitwise equality of different reductions.',
 'Frozen reference model metrics are carried from accepted source CSVs, not recomputed checkpoint predictions in this step. Seed means/SD are not ensembles or confidence intervals.',
 'No CI for the new baselines is computed here; point differences do not establish statistical or population-wide superiority.',
 'Historically exposed TEST remains retrospective; inherited UTC/source-clock limits and sampled-eligible-cohort limits remain.',
 'No full-population evaluation, GPU, training, new architecture or new data split.'
]

def sha(path):
 h=hashlib.sha256()
 with Path(path).open('rb') as f:
  for b in iter(lambda:f.read(8*1024*1024),b''):h.update(b)
 return h.hexdigest()

def canonical(value):return hashlib.sha256(json.dumps(value,sort_keys=True,separators=(',',':'),ensure_ascii=False).encode()).hexdigest()
def dump(path,value):Path(path).write_text(json.dumps(value,ensure_ascii=False,indent=2,allow_nan=False)+'\n',encoding='utf-8')
def csvout(path,rows):
 if rows:
  with Path(path).open('w',encoding='utf-8-sig',newline='') as f:
   w=csv.DictWriter(f,fieldnames=list(rows[0]));w.writeheader();w.writerows(rows)

def predict(history):
 h=np.asarray(history,dtype=np.float64)
 if h.ndim!=2 or h.shape[1]!=48 or not len(h) or not np.isfinite(h).all() or (h<0).any():raise ValueError('Expected finite nonnegative chronological history[N,48]')
 return {'RollingMean6':h[:,-6:].mean(axis=1),'RollingMean48':h.mean(axis=1),'RollingMedian48':np.median(h,axis=1)}

def metrics(y,p):
 y=np.asarray(y,dtype=np.float64);p=np.asarray(p,dtype=np.float64)
 if y.ndim!=1 or y.shape!=p.shape or not len(y) or not np.isfinite(y).all() or not np.isfinite(p).all() or (y<0).any() or (p<0).any():raise ValueError('Invalid actual/prediction arrays')
 e=p-y;den=float(y.sum())
 return {'MAE':float(np.abs(e).mean()),'RMSE':float(np.sqrt(np.square(e).mean())),'WAPE_percent':float(100*np.abs(e).sum()/den) if den>0 else None,'bias':float(e.mean())}

def resolve_cache(explicit,search,pin):
 base=Path(explicit or search)
 if base.is_file():candidates=[base]
 elif (base/'COMPLETE.json').is_file():candidates=[base/'COMPLETE.json']
 else:candidates=sorted(base.rglob('COMPLETE.json'),key=str)
 matches=[]
 for file in candidates:
  try:
   obj=json.loads(file.read_text(encoding='utf-8-sig'))
   match=(obj==pin['complete']) if pin['kind']=='retrospective' else (obj.get('status')=='COMPLETE' and obj.get('protocol_sha256')==pin['protocol_sha256'])
   if match and all((file.parent/r['file']).is_file() and (file.parent/r['file']).stat().st_size==r['bytes'] for r in pin['arrays']):matches.append(file.parent)
  except (OSError,ValueError,TypeError):continue
 if not matches:raise ValueError('Missing actual '+pin['kind']+' cache. Add05C/04B for validation and08A DATA/test_cache for retrospective; EVIDENCE ZIP does not contain these arrays.')
 # Duplicate identical mounts are harmless; chosen payload is fully hashed below.
 return matches[0]

def validate_arrays(a,pin,batch_rows):
 n=pin['rows']
 if any(len(a[k])!=n for k in ['hist','feat','y','rank','ts']):raise ValueError('Cohort row mismatch')
 keys=np.empty(n,dtype=[('rank','<i4'),('ts','<i8')]);keys['rank']=a['rank'];keys['ts']=a['ts']
 key=hashlib.sha256(keys.tobytes()).hexdigest()
 if key!=pin['key_sha256'] or len(np.unique(keys))!=n:raise ValueError('Cohort key identity/uniqueness mismatch')
 if len(np.unique(a['rank']))!=pin['meters']:raise ValueError('Meter count mismatch')
 maxmean6=0.;maxmean48=0.
 for lo in range(0,n,batch_rows):
  h=np.asarray(a['hist'][lo:lo+batch_rows],dtype=np.float64);f=np.asarray(a['feat'][lo:lo+batch_rows],dtype=np.float64);y=np.asarray(a['y'][lo:lo+batch_rows],dtype=np.float64);ts=a['ts'][lo:lo+batch_rows]
  if h.shape[1]!=48 or f.shape[1]!=14 or not(np.isfinite(h).all() and np.isfinite(f).all() and np.isfinite(y).all()) or (h<0).any() or (y<0).any():raise ValueError('Invalid cache values')
  checks=[(h[:,-1],f[:,0]),(h[:,-2],f[:,1]),(h[:,0],f[:,2]),(h[:,-6:].mean(axis=1),f[:,4]),(h.mean(axis=1),f[:,5])]
  if not all(np.allclose(x,z,atol=1e-4,rtol=1e-4) for x,z in checks):raise ValueError('Chronological history / rolling feature mismatch')
  if not ((ts>pin['after_exclusive_ns']).all() and (ts<=pin['end_inclusive_ns']).all() and (ts%(1800*10**9)==0).all()):raise ValueError('Timestamp split/grid mismatch')
  maxmean6=max(maxmean6,float(abs(checks[3][0]-checks[3][1]).max()));maxmean48=max(maxmean48,float(abs(checks[4][0]-checks[4][1]).max()))
 return {'key_sha256':key,'rows':n,'meters':pin['meters'],'mean6_feature_max_abs':maxmean6,'mean48_feature_max_abs':maxmean48}

def run(config,plan):
 begin=time.perf_counter();rid='PIPELINE_08D_ROLLING_BASELINES_'+datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%S_%fZ');out=Path(config['output_root'])/rid;out.mkdir(parents=True,exist_ok=False)
 checks=[];new=[];comparison=[];skills=[];sources=[];features=[]
 summary={'status':'RUNNING','training_performed':False,'new_learned_model_inference':False,'historical_test_exposure':True,'limits':LIMITS}
 def check(name,ok,detail=''):
  checks.append({'check':name,'status':'PASS' if ok else 'FAIL','detail':str(detail)});print(checks[-1],flush=True)
  if not ok:raise ValueError(name+': '+str(detail))
 try:
  check('CONFIG_LOCKED',config['batch_rows']==32768)
  check('PLAN_MODELS',plan['models']==MODELS and plan['training_performed'] is False)
  dump(out/'environment.json',{'python':sys.version,'platform':platform.platform(),'numpy':np.__version__,'device':'CPU','cuda_visible_devices':os.environ.get('CUDA_VISIBLE_DEVICES')})
  dump(out/'analysis_plan.json',plan);dump(out/'config.json',config)
  for cohort,pin in plan['cohorts'].items():
   root=resolve_cache(config.get(cohort+'_cache_root',''),config['search_root'],pin);sources.append({'cohort':cohort,'root':str(root)})
   a={}
   for rec in pin['arrays']:
    file=root/rec['file'];check(cohort+'_HASH_'+rec['name'],sha(file)==rec['sha256'] and file.stat().st_size==rec['bytes'])
    value=np.load(file,mmap_mode='r',allow_pickle=False);check(cohort+'_HEADER_'+rec['name'],list(value.shape)==rec['shape'] and str(value.dtype)==rec['dtype'] and value.flags.c_contiguous);a[rec['name']]=value
   if pin['kind']=='retrospective':check('FROZEN_EVALUATION_POLICY',canonical(json.loads((root/'evaluation_policy.json').read_text(encoding='utf-8-sig')))==pin['complete']['policy_sha256'])
   detail=validate_arrays(a,pin,config['batch_rows']);features.append({'cohort':cohort,**detail});check(cohort+'_COHORT_AND_FEATURE_PARITY',True,detail)
   y=np.asarray(a['y'],dtype=np.float64);persistence=metrics(y,np.asarray(a['hist'][:,-1],dtype=np.float64));ref=next(r for r in plan['references'][cohort] if r['group']=='Persistence')
   check(cohort+'_PERSISTENCE_REFERENCE',all(abs(persistence[k]-ref[k+'_mean'])<1e-11 for k in ['MAE','RMSE','WAPE_percent']),persistence)
   predictions={name:np.empty(len(y),dtype=np.float64) for name in MODELS}
   for lo in range(0,len(y),config['batch_rows']):
    batch=predict(a['hist'][lo:lo+config['batch_rows']])
    for name,values in batch.items():predictions[name][lo:lo+len(values)]=values
   for name,values in predictions.items():
    m=metrics(y,values);check(cohort+'_FINITE_'+name,all(m[k] is not None and np.isfinite(m[k]) for k in ['MAE','RMSE','WAPE_percent','bias']))
    row={'cohort':cohort,'model':name,'rows':len(y),'meters':pin['meters'],**m};new.append(row)
    skills.append({'cohort':cohort,'model':name,'MAE_skill_vs_Persistence_percent':100*(1-m['MAE']/persistence['MAE']),'RMSE_skill_vs_Persistence_percent':100*(1-m['RMSE']/persistence['RMSE']),'meaning':'Positive means lower error than Persistence; descriptive point comparison'})
   comparison.extend({'cohort':cohort,'origin':'frozen_accepted_reference','group':r['group'],'runs':r['runs'],'rows':pin['rows'],'MAE_mean':r['MAE_mean'],'MAE_sample_sd':r.get('MAE_sample_sd'),'RMSE_mean':r['RMSE_mean'],'RMSE_sample_sd':r.get('RMSE_sample_sd'),'WAPE_percent_mean':r['WAPE_percent_mean'],'WAPE_percent_sample_sd':r.get('WAPE_percent_sample_sd')} for r in plan['references'][cohort])
   comparison.extend({'cohort':cohort,'origin':'new_deterministic_baseline','group':r['model'],'runs':1,'rows':pin['rows'],'MAE_mean':r['MAE'],'MAE_sample_sd':None,'RMSE_mean':r['RMSE'],'RMSE_sample_sd':None,'WAPE_percent_mean':r['WAPE_percent'],'WAPE_percent_sample_sd':None} for r in new if r['cohort']==cohort)
   np.savez_compressed(out/(cohort+'_new_predictions.npz'),rank=a['rank'],timestamp_ns=a['ts'],actual=a['y'],**predictions)
   print('RESULT',cohort,[r for r in new if r['cohort']==cohort],flush=True)
  csvout(out/'baseline_metrics.csv',new);csvout(out/'comparison_all_methods.csv',comparison);csvout(out/'baseline_skill_vs_persistence.csv',skills);csvout(out/'feature_parity.csv',features);dump(out/'resolved_inputs.json',sources)
  check('COVERAGE',len(new)==6 and len(comparison)==22)
  import matplotlib
  matplotlib.use('Agg')
  import matplotlib.pyplot as plt
  fig,axes=plt.subplots(2,2,figsize=(13,9))
  for i,cohort in enumerate(plan['cohorts']):
   rows=[r for r in comparison if r['cohort']==cohort]
   for j,metric in enumerate(['MAE','RMSE']):
    ax=axes[i,j];ax.barh([LABELS[r['group']] for r in rows],[r[metric+'_mean'] for r in rows],color=['#dc8b35' if r['origin']=='new_deterministic_baseline' else '#355c7d' for r in rows]);ax.invert_yaxis();ax.set_xlabel(metric+' (kWh / 30 min)');ax.set_xlim(left=0);ax.set_title(cohort);ax.grid(axis='x',alpha=.2)
  fig.suptitle('Fixed cohorts; seed-mean learned metrics and deterministic baselines; no CI');fig.tight_layout();fig.savefig(out/'matched_baselines.png',dpi=220);fig.savefig(out/'matched_baselines.pdf');plt.close(fig)
  summary.update(status='PASS_08D_MATCHED_ROLLING_BASELINES',models=MODELS,baseline_metric_rows=len(new),comparison_rows=len(comparison),cohorts={c:{'rows':v['rows'],'key_sha256':v['key_sha256']} for c,v in plan['cohorts'].items()})
 except Exception as e:
  summary.update(status='BLOCKED_08D',error=repr(e));(out/'traceback.txt').write_text(traceback.format_exc(),encoding='utf-8');print(traceback.format_exc(),flush=True)
 finally:
  summary.update(elapsed_seconds=time.perf_counter()-begin,checks={s:sum(r['status']==s for r in checks) for s in ['PASS','FAIL']});dump(out/'summary.json',summary);csvout(out/'checklist.csv',checks)
  if Path(__file__).is_file():(out/'supplementary_baselines.py').write_bytes(Path(__file__).read_bytes())
  files=[{'path':f.name,'bytes':f.stat().st_size,'sha256':sha(f)} for f in sorted(out.iterdir()) if f.is_file()]
  dump(out/'MANIFEST.json',{'files':files,'self_hash_excluded':True});archive=out.parent/(rid+'_EVIDENCE.zip')
  with zipfile.ZipFile(archive,'w',zipfile.ZIP_DEFLATED) as z:
   for rec in files:z.write(out/rec['path'],rid+'/'+rec['path'])
   z.write(out/'MANIFEST.json',rid+'/MANIFEST.json')
  print('STATUS:',summary['status'],'\nSEND ZIP:',archive,'\nSHA256:',sha(archive),flush=True)
 return summary

if __name__=='__main__':
 result=run(json.loads(Path(sys.argv[1]).read_text()),json.loads(Path(sys.argv[2]).read_text()))
 sys.exit(0 if result['status']=='PASS_08D_MATCHED_ROLLING_BASELINES' else 2)
