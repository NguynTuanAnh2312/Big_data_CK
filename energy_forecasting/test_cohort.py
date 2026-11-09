"""08A: build a locked retrospective temporal cohort, before model inference.

Uses exact development eligibility/priority helpers, with test-specific bounds.
No fitting, prediction, or metric-based selection is performed here.
"""
from pathlib import Path
from datetime import datetime,timezone
import sys,json,os,time,hashlib,traceback,zipfile,csv,gc,shutil
import numpy as np
import pandas as pd
from cache import FEATURES,STEP,eligibility,candidate_positions,key_hash,sha,dump,technical_check

def resolve_gold(preferred,first_relative):
    if preferred:return Path(preferred)
    rel=Path(first_relative);choices=set()
    for q in Path('/kaggle/input').rglob(rel.name):
        root=q.parents[len(rel.parts)-1]
        if root/rel==q:choices.add(root)
    if len(choices)!=1:raise ValueError('Add dataset tuananh231/03b-silver-to-gold with actual Gold Parquet; set gold_root if ambiguous. Matched roots: '+str(choices))
    return choices.pop()

def sample_meter(frame,rank,policy):
    frame=frame.sort_values('target_timestamp',kind='mergesort')
    times=pd.to_datetime(frame.target_timestamp,utc=True).astype('datetime64[ns, UTC]').astype('int64').to_numpy()
    y=frame.target.to_numpy(dtype='float32');features=frame[FEATURES].to_numpy(dtype='float32')
    if not ((times>pd.Timestamp(policy['test_after_exclusive']).value).all() and (times<=pd.Timestamp(policy['test_end_inclusive']).value).all() and (times%STEP==0).all()):raise ValueError('Test timestamp bounds/grid')
    eligible=eligibility(times,y,features)
    pick,priority=candidate_positions(rank,times,eligible,policy['max_windows_per_meter'])
    hist=np.lib.stride_tricks.sliding_window_view(y,49)[pick-48,:48].copy() if len(pick) else np.empty((0,48),'float32')
    return {'hist':hist,'feat':features[pick].copy(),'y':y[pick].copy(),'rank':np.full(len(pick),rank,'int16'),'ts':times[pick].copy()},len(y),len(eligible)

def run(config,metadata):
    import pyarrow.parquet as pq
    import pyarrow,psutil
    started=time.perf_counter();rid='PIPELINE_08A_RETROSPECTIVE_TEST_COHORT_'+datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%S_%fZ')
    out=Path(config['output_root'])/rid;out.mkdir(parents=True,exist_ok=False);data_root=out.parent/(rid+'_DATA');stage=data_root/'staging';cache=data_root/'test_cache';checks=[];arrays={};ledger=[];progress=[]
    policy=metadata['policy'];result={'status':'RUNNING','training_performed':False,'model_predictions_computed':False,'historical_test_exposure_disclosed':True,
      'limits':['Historical LondonTEST has been observed during earlier project development; retrospective temporal evaluation only, never an untouched holdout.',
                'At most128windows per meter selected by fixed priorities, not a uniform sample of all test rows.',
                '48precedingGoldrows must be contiguous within the test split, matching the existing validation eligibility restriction.',
                'This stage builds a cohort only; no new forecast accuracy or model selection is computed.',
                'Original timestamp semantics remain unverified; inheritedUTC convention is preserved and disclosed.',
                'Source fingerprints are for the accepted standalone03B snapshot; use the specified dataset, not a different physical rebuild.']}
    def check(name,ok,detail=''):
        r={'check':name,'status':'PASS' if ok else 'FAIL','detail':str(detail)};checks.append(r);print(r,flush=True)
        if not ok:raise ValueError(name+': '+str(detail))
    def budget():
        if time.perf_counter()-started>10800:raise TimeoutError('08A3hourwallbudget')
    try:
        check('LOCKED_POLICY',hashlib.sha256(json.dumps(policy,sort_keys=True,separators=(',',':')).encode()).hexdigest()==metadata['policy_sha256'])
        check('DISK_BUDGET',shutil.disk_usage(out.parent).free>1024**3,'Need at least1GiB writable free space for staging/final arrays')
        check('FROZEN_ELIGIBILITY_SOURCE',sha(Path(__file__).parent/'cache.py')==metadata['cache_worker_sha256'])
        check('ELIGIBILITY_FIXTURES',bool(technical_check()))
        dump(out/'evaluation_policy.json',policy);dump(out/'config.json',config)
        root=resolve_gold(config['gold_root'],metadata['test_files'][0]['relative_path']);dump(out/'resolved_input.json',{'gold_root':str(root)})
        buckets={};verified=[]
        for rec in metadata['test_files']:
            budget();rel=Path(rec['relative_path']);parts=dict(x.split('=',1) for x in rel.parts[:-1]);check('TEST_ONLY_'+str(len(verified)),parts['split']=='test')
            path=(root/rel).resolve();check('FILE_'+str(len(verified)),path.is_relative_to(root.resolve()) and path.is_file() and path.stat().st_size==rec['bytes'] and sha(path)==rec['sha256'])
            pf=pq.ParquetFile(path);check('ROWS_'+str(len(verified)),pf.metadata.num_rows==rec['rows'])
            mb=int(parts['meter_batch']);buckets.setdefault(mb,[]).append(rec);verified.append(rec)
        actual={p.relative_to(root).as_posix() for p in root.rglob('*.parquet') if 'split=test' in p.parts}
        check('FILE_COVERAGE',len(verified)==560 and sum(r['rows'] for r in verified)==28925587 and actual=={r['relative_path'] for r in verified})
        pd.DataFrame(verified).to_csv(out/'test_gold_fingerprints.csv',index=False)
        capacity=5561*128;stage.mkdir(parents=True);cache.mkdir()
        specs={'hist':('float32',(capacity,48)),'feat':('float32',(capacity,14)),'y':('float32',(capacity,)),'rank':('int16',(capacity,)),'ts':('int64',(capacity,))}
        for name,(dtype,shape) in specs.items():arrays[name]=np.lib.format.open_memmap(stage/(name+'.npy'),mode='w+',dtype=dtype,shape=shape)
        cursor=0
        for mb in range(56):
            budget();pieces={};read=0
            for rec in sorted(buckets.get(mb,[]),key=lambda x:x['relative_path']):
                df=pq.ParquetFile(root/rec['relative_path']).read(columns=['meter_rank','target_timestamp','target']+FEATURES).to_pandas();read+=len(df)
                if df.meter_rank.isna().any():raise ValueError('Missingmeter_rank')
                for rank,part in df.groupby('meter_rank',sort=False):
                    if not float(rank).is_integer():raise ValueError('Nonintegralrank')
                    pieces.setdefault(int(rank),[]).append(part)
            check('BUCKET_ROWS_'+str(mb),read==sum(x['rows'] for x in buckets.get(mb,[])))
            for rank in range(mb*100+1,min((mb+1)*100,5561)+1):
                parts=pieces.pop(rank,[])
                if parts:
                    sampled,n,eligible_count=sample_meter(pd.concat(parts,ignore_index=True),rank,policy);nselected=len(sampled['y'])
                    if cursor+nselected>capacity:raise ValueError('Capacity')
                    for name in arrays:arrays[name][cursor:cursor+nselected]=sampled[name]
                    cursor+=nselected
                else:n=eligible_count=nselected=0
                ledger.append({'rank':rank,'gold_rows':n,'eligible_rows':eligible_count,'selected_rows':nselected})
            check('BUCKET_RANKS_'+str(mb),not pieces)
            for arr in arrays.values():arr.flush()
            progress.append({'meter_batch':mb,'rows_read':read,'selected_cumulative':cursor,'elapsed_seconds':time.perf_counter()-started})
            pd.DataFrame(progress).to_csv(out/'bucket_progress.csv',index=False);pd.DataFrame(ledger).to_csv(out/'per_meter_test_ledger.csv',index=False)
            print('BUILT test bucket',mb+1,'/56;selected',cursor,flush=True);gc.collect()
        check('LEDGER_CLOSURE',len(ledger)==5561 and sum(x['gold_rows'] for x in ledger)==28925587 and sum(x['selected_rows'] for x in ledger)==cursor and cursor>0)
        r=arrays['rank'][:cursor];ts=arrays['ts'][:cursor];keys=np.rec.fromarrays([r,ts],names='rank,ts')
        check('UNIQUE_SELECTED_KEYS',len(np.unique(keys))==cursor)
        fingerprints=[]
        for name in arrays:
            final=cache/(name+'.npy');np.save(final,np.asarray(arrays[name][:cursor]),allow_pickle=False)
            fingerprints.append({'file':name+'.npy','shape':list(arrays[name][:cursor].shape),'dtype':str(arrays[name].dtype),'bytes':final.stat().st_size,'sha256':sha(final)})
        identity=key_hash(r,ts)
        complete={'status':'COMPLETE_RETROSPECTIVE_TEST_COHORT','policy_sha256':metadata['policy_sha256'],'rows':cursor,'meters_selected':sum(x['selected_rows']>0 for x in ledger),'gold_test_rows':28925587,'eligible_test_rows':sum(x['eligible_rows'] for x in ledger),'key_sha256':identity,'arrays':fingerprints,'historical_test_exposure':True,'source_clock_verified':False}
        dump(cache/'COMPLETE.json',complete);dump(cache/'evaluation_policy.json',policy)
        dump(out/'cohort_complete.json',complete);result.update(status='PASS_08A_RETROSPECTIVE_TEST_COHORT',**{k:v for k,v in complete.items() if k!='status'},test_cache=str(cache))
        dump(out/'environment.json',{'python':sys.version,'numpy':np.__version__,'pandas':pd.__version__,'pyarrow':pyarrow.__version__,'ram_bytes':psutil.virtual_memory().total})
        # Remove only our own staging files after successful final writes.
        for name,arr in arrays.items():arr._mmap.close();(stage/(name+'.npy')).unlink()
        arrays.clear();stage.rmdir()
    except Exception as error:
        result.update(status='BLOCKED_08A',error=repr(error));(out/'traceback.txt').write_text(traceback.format_exc(),encoding='utf-8');print(traceback.format_exc(),flush=True)
    finally:
        result['elapsed_seconds_before_packaging']=time.perf_counter()-started;result['checks']={s:sum(x['status']==s for x in checks) for s in ['PASS','FAIL']};dump(out/'summary.json',result)
        for name in ['test_cohort.py','cache.py']:(out/name).write_bytes((Path(__file__).parent/name).read_bytes())
        with (out/'checklist.csv').open('w',newline='',encoding='utf-8-sig') as f:
            w=csv.DictWriter(f,fieldnames=['check','status','detail']);w.writeheader();w.writerows(checks)
        payload=[{'path':p.name,'bytes':p.stat().st_size,'sha256':sha(p)} for p in sorted(out.iterdir()) if p.is_file()];dump(out/'MANIFEST.json',{'files':payload,'self_hash_excluded':True})
        archive=out.parent/(rid+'_EVIDENCE.zip')
        with zipfile.ZipFile(archive,'w',zipfile.ZIP_DEFLATED) as z:
            for p in sorted(out.iterdir()):
                if p.is_file():z.write(p,rid+'/'+p.name)
        print('STATUS:',result['status'],'\nSEND ZIP:',archive,'\nSHA256:',sha(archive),'\nKEEP DATA:',data_root,flush=True)
    return result

if __name__=='__main__':
    result=run(json.loads(Path(sys.argv[1]).read_text()),json.loads(Path(sys.argv[2]).read_text()));sys.exit(0 if result['status'].startswith('PASS') else 2)
