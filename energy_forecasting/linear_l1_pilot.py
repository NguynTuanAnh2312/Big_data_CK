"""TRAIN-only feature statistics and a bounded linear absolute-loss optimizer pilot."""
from pathlib import Path
import json,sys,time
import numpy as np
from completion_common import execute,dump,csvout,verified_cache,sha

def features(h,f):
 h=np.asarray(h,dtype=np.float64);f=np.asarray(f,dtype=np.float64)
 if h.ndim!=2 or h.shape[1]!=48 or f.shape!=(len(h),14) or not np.isfinite(h).all() or not np.isfinite(f).all() or (h<0).any() or (f[:,:7]<0).any():raise ValueError('Invalid62feature input')
 return np.concatenate([h,f],axis=1)

def train_statistics(hist,feat,batch=65536,sample=None):
 count=0;mean=np.zeros(62);M2=np.zeros(62)
 for lo in range(0,len(hist),batch):
  x=features(hist[lo:lo+batch],feat[lo:lo+batch]);b=len(x);bm=x.mean(axis=0);delta=bm-mean;center=x-bm
  M2+=np.square(center).sum(axis=0)+np.square(delta)*(count*b/(count+b));mean+=delta*(b/(count+b));count+=b
  if sample:sample()
 std=np.sqrt(np.maximum(M2/count,0));constant=std<1e-12;std=np.where(constant,1.,std)
 return {'mean':mean,'scale':std,'constant':constant,'rows':count}

def predict_numpy(coeff,bias,h,f,stats,batch=32768,sample=None):
 pred=np.empty(len(h),dtype=np.float64)
 for lo in range(0,len(h),batch):
  x=((features(h[lo:lo+batch],f[lo:lo+batch])-stats['mean'])/stats['scale']).astype(np.float32)
  if sample:sample()
  pred[lo:lo+len(x)]=np.maximum(x@coeff+np.float32(bias),0)
 return pred

def metrics(y,p):
 y=np.asarray(y,dtype=np.float64);p=np.asarray(p,dtype=np.float64)
 if y.shape!=p.shape or not len(y) or not np.isfinite(y).all() or not np.isfinite(p).all() or (y<0).any() or (p<0).any():raise ValueError('Invalid metric arrays')
 err=p-y;den=float(y.sum())
 return {'MAE':float(abs(err).mean()),'RMSE':float(np.sqrt(np.square(err).mean())),'WAPE_percent':float(100*abs(err).sum()/den) if den>0 else None,'bias':float(err.mean())}

def fit_candidate(a,indices,stats,lr,epochs,batch,seed,budget):
 import torch
 torch.manual_seed(seed);torch.use_deterministic_algorithms(True)
 model=torch.nn.Linear(62,1);torch.nn.init.zeros_(model.weight);torch.nn.init.zeros_(model.bias)
 opt=torch.optim.AdamW(model.parameters(),lr=lr,weight_decay=0.)
 logs=[];best=None;best_mae=float('inf')
 for epoch in range(1,epochs+1):
  budget();order=np.random.default_rng(seed+epoch).permutation(indices);begin=time.perf_counter();loss_sum=0.;seen=0
  for lo in range(0,len(order),batch):
   budget()
   ix=order[lo:lo+batch];x=((features(a['hist'][ix],a['feat'][ix])-stats['mean'])/stats['scale']).astype(np.float32);y=np.asarray(a['y'][ix],dtype=np.float32)
   opt.zero_grad(set_to_none=True);raw=model(torch.from_numpy(x)).squeeze(1);loss=torch.abs(raw-torch.from_numpy(y)).mean();loss.backward();opt.step()
   loss_sum+=float(loss.detach())*len(ix);seen+=len(ix)
  train_seconds=time.perf_counter()-begin;coef=model.weight.detach().numpy()[0].copy();bias=float(model.bias.detach().numpy()[0]);begin=time.perf_counter()
  pred=predict_numpy(coef,bias,a['val_hist'],a['val_feat'],stats,sample=budget);m=metrics(a['val_y'],pred);eval_seconds=time.perf_counter()-begin
  log={'learning_rate':lr,'epoch':epoch,'gradient_rows_this_epoch':seen,'training_raw_L1_mean':loss_sum/seen,'validation_MAE':m['MAE'],'validation_RMSE':m['RMSE'],'validation_WAPE_percent':m['WAPE_percent'],'training_seconds':train_seconds,'validation_seconds':eval_seconds,'gradient_rows_per_second':seen/train_seconds};logs.append(log);print('PILOT',log,flush=True)
  if m['MAE']<best_mae:best_mae=m['MAE'];best={'coef':coef,'intercept':bias,'epoch':epoch,'metrics':m,'learning_rate':lr}
 return best,logs

def operation(e):
 import torch,psutil
 cfg=e.config;plan=e.plan;pilot=plan['pilot']
 e.check('LOCKED_PILOT',cfg['threads']==4 and cfg['batch_rows']==8192 and pilot['gradient_rows']==200000 and pilot['epochs']==5 and pilot['learning_rates']==[.001,.003,.01])
 torch.set_num_threads(4)
 e.summary.update(training_performed=True,pilot_only=True,retrospective_read=False,new_main_comparison_results=False)
 names=['hist','feat','y','rank','ts','val_hist','val_feat','val_y','val_rank','val_ts']
 a=verified_cache(e,cfg.get('cache_root',''),cfg['search_root'],plan['cache_pin'],names)
 n=len(a['y']);nv=len(a['val_y']);e.check('COHORT_SIZES',n==10000000 and nv==683726)
 keys=np.empty(nv,dtype=[('rank','<i4'),('ts','<i8')]);keys['rank']=a['val_rank'];keys['ts']=a['val_ts'];import hashlib
 e.check('VALIDATION_KEYS',hashlib.sha256(keys.tobytes()).hexdigest()==plan['validation_key_sha256'])
 e.check('TARGETS',np.isfinite(a['y']).all() and (a['y']>=0).all() and np.isfinite(a['val_y']).all() and (a['val_y']>=0).all())
 e.check('SPLITS',bool((a['ts']<=plan['train_end_ns']).all() and (a['val_ts']>plan['train_end_ns']).all() and (a['val_ts']<=plan['validation_end_ns']).all()))
 resource=[];process=psutil.Process()
 def sample(phase):
  e.budget();resource.append({'elapsed_seconds':time.perf_counter()-e.started,'phase':phase,'process_rss_bytes':process.memory_info().rss})
 begin=time.perf_counter();stats=train_statistics(a['hist'],a['feat'],sample=lambda:sample('TRAIN_scaler_scan'));scaler_seconds=time.perf_counter()-begin
 np.savez_compressed(e.out/'train_feature_scaler.npz',**stats)
 rng=np.random.default_rng(pilot['subset_seed']);indices=np.sort(rng.choice(n,pilot['gradient_rows'],replace=False));np.save(e.out/'pilot_train_indices.npy',indices,allow_pickle=False)
 keys_train=np.empty(len(indices),dtype=[('rank','<i4'),('ts','<i8')]);keys_train['rank']=a['rank'][indices];keys_train['ts']=a['ts'][indices]
 dump(e.out/'pilot_subset.json',{'selection':'uniform_without_replacement_within_the_pinned10M_cache','rows':len(indices),'meters':int(len(np.unique(a['rank'][indices]))),'seed':pilot['subset_seed'],'key_sha256':hashlib.sha256(keys_train.tobytes()).hexdigest(),'scaler_rows':n,'gradient_rows':len(indices),'validation_rows':nv})
 candidates=[];logs=[]
 for lr in pilot['learning_rates']:
  e.budget();best,history=fit_candidate(a,indices,stats,lr,pilot['epochs'],cfg['batch_rows'],pilot['seed'],lambda:sample('candidate_'+str(lr)));logs.extend(history);candidates.append(best)
  np.savez_compressed(e.out/('pilot_lr_'+str(lr)+'.npz'),coef=best['coef'],intercept=np.asarray(best['intercept']),mean=stats['mean'],scale=stats['scale'])
  csvout(e.out/'pilot_epochs.csv',logs)
 chosen=min(candidates,key=lambda r:(r['metrics']['MAE'],r['learning_rate']))
 np.savez_compressed(e.out/'selected_pilot_model.npz',coef=chosen['coef'],intercept=np.asarray(chosen['intercept']),mean=stats['mean'],scale=stats['scale'])
 proposal={'label':'PILOT_CONFIGURATION_FOR_REVIEW_NOT_FINAL_MODEL','learning_rate':chosen['learning_rate'],'pilot_best_epoch':chosen['epoch'],'pilot_gradient_rows':len(indices),'scaler_rows':n,'validation_rows':nv,'validation_metrics':chosen['metrics'],'objective':'mean absolute raw-kWh residual, no regularization; evaluate nonnegative-clipped prediction','optimizer':'AdamW weight_decay0; iterative approximate optimization, no proof of exact LAD optimum','proposed_full_run':{'gradient_rows':10000000,'seeds':[42,142,242],'max_epochs':30,'patience':5,'batch_rows':8192,'selection':'validation MAE only; no retrospective tuning'},'full_run_started':False}
 dump(e.out/'proposed_full_configuration.json',proposal)
 for candidate in candidates:
  e.check('FINITE_LR_'+str(candidate['learning_rate']),np.isfinite(candidate['coef']).all() and all(np.isfinite(candidate['metrics'][k]) for k in ['MAE','RMSE','WAPE_percent']))
 total_train=sum(r['training_seconds'] for r in logs);total_eval=sum(r['validation_seconds'] for r in logs)
 csvout(e.out/'resource_samples.csv',resource)
 dump(e.out/'pilot_cost_scope.json',{'scaler_scan_seconds':scaler_seconds,'candidate_training_seconds':total_train,'full_validation_seconds':total_eval,'rows_seen_by_gradient_per_candidate':len(indices)*pilot['epochs'],'sampled_process_rss_max_bytes':max(r['process_rss_bytes'] for r in resource),'rss_samples':len(resource),'rss_scope':'Samples atscaler/training/validation batchboundaries;includes residentmemmap pages andPython/Torch;not continuouspeak orsystemRAM','interpretation':'Pilot subset and cache locality differ from10M gradient training. These timings do not guarantee a linear full-run ETA. Full training requires design review.'})
 e.summary.update(gradient_rows_per_candidate=len(indices),scaler_rows=n,validation_rows=nv,candidates=len(candidates),completed_epochs=len(logs),selected_learning_rate=chosen['learning_rate'],full_run_requires_pilot_review=True)

if __name__=='__main__':
 result=execute('PIPELINE_06F_LINEAR_L1_PILOT',json.loads(Path(sys.argv[1]).read_text()),json.loads(Path(sys.argv[2]).read_text()),operation)
 sys.exit(0 if result['status'].startswith('PASS_') else 2)
