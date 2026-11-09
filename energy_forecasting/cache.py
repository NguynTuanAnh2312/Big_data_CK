"""Rebuild development windows from accepted Gold, with exact historical cache parity."""
from pathlib import Path
from datetime import datetime, timezone
import sys, os, time, json, hashlib, zipfile, traceback, platform, shutil, io, gc
import numpy as np
import pandas as pd

FEATURES = ['lag_1','lag_2','lag_48','lag_336','rolling_mean_6','rolling_mean_48',
            'rolling_std_48','slot_sin','slot_cos','dow_sin','dow_cos','month_sin',
            'month_cos','is_weekend']
STEP = 1800 * 10**9
LIMITS = [
    'Only TRAIN and validation Gold payloads are read. No TEST or Portugal model evaluation.',
    '48 preceding Gold target rows must be contiguous inside the same split; history before the split is excluded by the inherited cache protocol.',
    'TRAIN: per-meter lowest2158 priorities, then global lowest10M, nested lowest2M. Validation: lowest128 eligible priorities per meter. This is not equal-probability sampling of all windows.',
    'Source UTC/DST semantics and historical TEST exposure remain unchanged.',
    'Exact12-array SHA parity preserves existing model inputs; it does not re-estimate model performance or establish sample representativeness.',
    'Build timing includes reading, eligibility, sampling, writes and bucket ledgers; input fingerprints, output parity and packaging are separate. One run, not a repeated benchmark or RAW-to-cache end-to-end time.',
    'COMPLETE.json retains the historical protocol and NB01 reference hash for compatibility, but separately identifies the actual rebuilt Gold and its full content fingerprints.',
    'Large cache arrays are outside the EVIDENCE ZIP. COMPLETE is written only after all parity checks pass. Partial outputs must not be used for training.'
]

def require(ok, message):
    if not ok:
        raise ValueError(message)

def sha(path):
    h = hashlib.sha256()
    with Path(path).open('rb') as f:
        for b in iter(lambda: f.read(8*1024*1024), b''):
            h.update(b)
    return h.hexdigest()

def dump(path, value):
    Path(path).write_text(json.dumps(value, ensure_ascii=False, indent=2, allow_nan=False), encoding='utf-8')

def priorities(rank, times):
    x = np.asarray(times, dtype='int64').view('uint64').copy()
    with np.errstate(over='ignore'):
        x ^= np.uint64(rank+42) * np.uint64(0x9e3779b97f4a7c15)
        x = (x ^ (x >> np.uint64(30))) * np.uint64(0xbf58476d1ce4e5b9)
        x = (x ^ (x >> np.uint64(27))) * np.uint64(0x94d049bb133111eb)
        x ^= x >> np.uint64(31)
    return x

def eligibility(times, y, features):
    require(len(times)==len(y)==len(features), 'Unaligned Gold arrays')
    require(np.all(np.diff(times)>0), 'Duplicate/reversed Gold timestamps')
    if len(y)<=48:
        return np.empty(0, dtype='int64')
    gap = np.r_[0, np.cumsum(np.diff(times)!=STEP, dtype='int64')]
    bad = np.r_[0, np.cumsum(~(np.isfinite(y)&(y>=0)), dtype='int64')]
    pos = np.arange(48, len(y), dtype='int64')
    good = (gap[pos]==gap[pos-48]) & (bad[pos]==bad[pos-48])
    good &= np.isfinite(y[pos]) & (y[pos]>=0) & np.isfinite(features[pos]).all(axis=1)
    good &= np.isclose(features[pos,0], y[pos-1], atol=1e-4, rtol=1e-4)
    good &= np.isclose(features[pos,2], y[pos-48], atol=1e-4, rtol=1e-4)
    return pos[good]

def candidate_positions(rank, times, eligible, cap):
    priority = priorities(rank, times[eligible])
    order = np.argsort(priority, kind='stable')
    require(len(order)<2 or np.all(np.diff(priority[order])!=0), 'Within-meter priority collision; inspect historical tie rule')
    return eligible[order[:cap]], priority[order[:cap]]

def global_selection(priority, ntrain, nsmall):
    require(0<nsmall<ntrain<=len(priority), 'Invalid selection sizes')
    order = np.argsort(priority, kind='stable')
    for k in [nsmall, ntrain]:
        if k<len(order):
            require(priority[order[k-1]]!=priority[order[k]], 'Global cutoff priority tie; cannot certify historical argpartition')
    selected = np.sort(order[:ntrain])
    small = np.zeros(len(priority), dtype=bool)
    small[order[:nsmall]] = True
    return selected, small[selected]

def meter_arrays(frame, rank, split):
    frame = frame.sort_values('target_timestamp', kind='mergesort')
    require(not frame.target_timestamp.isna().any(), 'Gold NaT')
    # Explicit ns conversion is required: pandas versions can preserve us resolution.
    times = pd.to_datetime(frame.target_timestamp, utc=True).astype('datetime64[ns, UTC]').astype('int64').to_numpy()
    y = frame.target.to_numpy(dtype='float32')
    features = frame[FEATURES].to_numpy(dtype='float32')
    require((times%STEP==0).all(), 'Off-grid timestamp')
    a = pd.Timestamp('2013-06-24T17:00:00Z').value
    b = pd.Timestamp('2013-10-26T20:30:00Z').value
    require(bool((times<=a).all()) if split=='train' else bool(((times>a)&(times<=b)).all()), 'Gold split boundary differs')
    eligible = eligibility(times, y, features)
    pick, priority = candidate_positions(rank, times, eligible, 2158 if split=='train' else 128)
    history = np.lib.stride_tricks.sliding_window_view(y,49)[pick-48,:48].copy() if len(pick) else np.empty((0,48),'float32')
    return {'hist':history, 'feat':features[pick].copy(), 'y':y[pick].copy(),
            'rank':np.full(len(pick),rank,dtype='int16'), 'ts':times[pick],
            'is2m':np.zeros(len(pick),dtype='uint8'), 'priority':priority}, len(times), len(eligible)

def key_hash(rank, times):
    h = hashlib.sha256()
    for start in range(0,len(rank),100000):
        r = rank[start:start+100000]
        keys = np.empty(len(r), dtype=[('rank','<i4'),('ts','<i8')])
        keys['rank'] = r
        keys['ts'] = times[start:start+len(r)]
        h.update(keys.tobytes())
    return h.hexdigest()

def technical_check():
    times = np.arange(115,dtype='int64')*STEP
    y = (.1+np.arange(115)*.01).astype('float32')
    features = np.zeros((115,14),'float32')
    features[1:,0] = y[:-1]; features[48:,2] = y[:-48]
    pos = eligibility(times,y,features)
    require(np.array_equal(pos,np.arange(48,115)), 'Technical off-by-one')
    gap_times = times.copy(); gap_times[20:] += STEP
    require(np.array_equal(eligibility(gap_times,y,features),np.arange(68,115)), 'Technical gap rule')
    invalid = y.copy(); invalid[60] = np.nan
    require(not np.isin(eligibility(times,invalid,features),np.arange(60,109)).any(), 'Invalid history accepted')
    altered = y.copy(); altered[110:] += 9
    require(np.array_equal(np.lib.stride_tricks.sliding_window_view(y,49)[pos[pos<110]-48,:48],
                           np.lib.stride_tricks.sliding_window_view(altered,49)[pos[pos<110]-48,:48]), 'Future values changed earlier history')
    pick, pri = candidate_positions(5,times,pos,18)
    old_pri = priorities(5,times[pos]); old_take = np.argpartition(old_pri,17)[:18]
    old_pick = pos[old_take[np.argsort(old_pri[old_take],kind='stable')]]
    require(np.array_equal(pick,old_pick), 'Candidate sort/argpartition discrepancy')
    selected, small = global_selection(pri,12,4)
    old_take = np.argpartition(pri,11)[:12]; old_take=old_take[np.lexsort((old_take,pri[old_take]))]
    require(np.array_equal(selected,np.sort(old_take)) and np.array_equal(small,np.isin(selected,old_take[:4])), 'Global selection discrepancy')
    try:
        global_selection(np.array([1,1,2],dtype='uint64'),2,1)
    except ValueError:
        pass
    else:
        raise ValueError('Technical cutoff tie was not rejected')
    return {'status':'PASS_TECHNICAL_ONLY','checks':['off-by-one','gap and invalid history rejection','future-target exclusion','historical sampling equivalence','cutoff tie rejection'], 'scope':'Synthetic technical fixtures; no empirical forecast metrics'}

def read_gold_proof(path, known):
    path = Path(path); payload = {}
    if path.is_file():
        with zipfile.ZipFile(path) as z:
            roots=[n[:-len('summary.json')] for n in z.namelist() if n.endswith('/summary.json')]
            require(len(roots)==1,'Ambiguous03B evidence archive'); root=roots[0]
            for row in json.loads(z.read(root+'MANIFEST.json'))['files']:
                data=z.read(root+row['path'])
                require(len(data)==row['bytes'] and hashlib.sha256(data).hexdigest()==row['sha256'],'03B payload changed')
                payload[row['path']]=data
        identity={'source':str(path),'sha256':sha(path)}
    else:
        require((path/'MANIFEST.json').is_file(),'Missing03B proof; set gold_evidence to ZIP or extracted evidence folder')
        for row in json.loads((path/'MANIFEST.json').read_text(encoding='utf-8'))['files']:
            p=(path/row['path']).resolve(); require(p.is_relative_to(path.resolve()),'Unsafe proof path')
            data=p.read_bytes(); require(len(data)==row['bytes'] and hashlib.sha256(data).hexdigest()==row['sha256'],'03B payload changed')
            payload[row['path']]=data
        identity={'source':str(path),'manifest_sha256':sha(path/'MANIFEST.json')}
    s=json.loads(payload['summary.json'])
    require(s['status']=='PASS_03B_SILVER_GOLD_REBUILD' and s['checks']['FAIL']==0,'03B did not pass')
    require(hashlib.sha256(payload['gold_worker.py']).hexdigest()==known['worker_sha256'],'Different03B worker; review required')
    for key in ['gold_rows','silver_rows','excluded_rows','warmup_first336_rows','noncontiguous336_rows','chunks','logical_value_mismatches']:
        require(s[key]==known['summary'][key], '03B logical summary differs: '+key)
    require(hashlib.sha256(payload['source_metadata.json']).hexdigest()==known['source_metadata_sha256'],'Changed03B source policy metadata; review required')
    meta=json.loads(payload['source_metadata.json'])
    require(meta['historical_feature_cell_sha256']==known['feature_cell_sha256'],'Changed feature source')
    parity=pd.read_csv(io.BytesIO(payload['canonical_chunk_parity.csv']))
    require(list(parity.chunk_id)==list(range(60)) and (parity.mismatch_rows==0).all() and int(parity.joined_rows.sum())==158779533,'03B parity incomplete')
    files=pd.read_csv(io.BytesIO(payload['generated_gold_file_fingerprints.csv']))
    require(not files.relative_path.duplicated().any() and int(files.rows.sum())==158779533,'03B output manifest incomplete')
    run=Path(s['generated_gold_path'].replace('\\','/')).parents[1].name.removesuffix('_DATA')
    return {'run_id':run,'generated_files':files.to_dict('records'),'identity':identity}

def resolve_gold(config, known):
    if config['gold_root'].strip():
        candidates=[Path(config['gold_root'])]
    else:
        p=Path(known['summary']['generated_gold_path']); candidates=[p] if p.is_dir() else []
        if not candidates:
            for root in ['/kaggle/working','/kaggle/input']:
                for base,dirs,files in os.walk(root):
                    dirs[:]=[d for d in dirs if d not in {'cache_v1','halfhourly','halfhourly_dataset','.git'}]
                    if Path(base).name=='forecast_30m_chunked':
                        dirs[:]=[]
                        if '_PIPELINE_SUCCESS.json' in files:
                            candidates.append(Path(base))
    require(bool(candidates),'Add actual03B Gold Parquet data with _PIPELINE_SUCCESS.json. EVIDENCE ZIP alone has no Gold. Dataset or saved Notebook Output is accepted.')
    require(len(candidates)==1,'Multiple rebuilt Gold roots; set gold_root: '+repr([str(p) for p in candidates]))
    gold=candidates[0]; marker=json.loads((gold/'_PIPELINE_SUCCESS.json').read_text(encoding='utf-8'))
    require(marker['status']=='ACCEPTED_GOLD_REBUILD' and marker['canonical_logical_parity'] is True and marker['rows']==158779533,'Gold marker not accepted')
    require(marker['feature_cell_sha256']==known['feature_cell_sha256'],'Marker feature source differs')
    if config['gold_evidence'].strip():
        proof=read_gold_proof(config['gold_evidence'],known)
    elif marker['evidence_run']==known['run_id']:
        proof={'run_id':known['run_id'],'generated_files':known['generated_files'],'identity':{'embedded_accepted_zip':known['source_zip'],'sha256':known['source_zip_sha256']}}
    else:
        parent=gold.parents[2]; archive=parent/(marker['evidence_run']+'_EVIDENCE.zip'); directory=parent/marker['evidence_run']
        proof=read_gold_proof(archive if archive.is_file() else directory,known)
    require(marker['evidence_run']==proof['run_id'],'Gold marker/proof run mismatch')
    return gold,proof

def close_arrays(arrays):
    for a in arrays.values():
        a.flush(); a._mmap.close()
    arrays.clear()

def main(config, metadata, out):
    out=Path(out); out.mkdir(parents=True,exist_ok=False); start=time.perf_counter()
    checks=[]; ledger=[]; progress=[]; fingerprints=[]; outputs=[]; scratch={}; final={}; valid={}
    data_root=out.parent/(out.name+'_DATA'); cache=data_root/'cache_v1'; stage=data_root/'staging_unfinalized'
    summary={'status':'RUNNING','test_payload_read':False,'test_or_portugal_model_evaluation':False,'limits':LIMITS}
    def check(name,ok,detail=''):
        checks.append({'check':name,'status':'PASS' if ok else 'FAIL','detail':str(detail)})
        print(checks[-1],flush=True); require(ok,name+': '+str(detail))
    def budget():
        require(time.perf_counter()-start<config['wall_limit_seconds']-180,'Time budget exhausted; partial cache is not complete')
    try:
        dump(out/'config.json',config); dump(out/'source_metadata.json',metadata)
        (out/'cache_worker.py').write_bytes(Path(__file__).read_bytes())
        import pyarrow, pyarrow.parquet as pq, psutil
        check('LOCKED_CONFIG',config['splits']==['train','validation'] and config['wall_limit_seconds']==36000)
        check('CPU_RAM_DISK',os.cpu_count()>=4 and psutil.virtual_memory().total>=12*2**30 and shutil.disk_usage(out.parent).free>=10*2**30,'CPU4+,RAM12GiB+,free10GiB+')
        dump(out/'environment.json',{'python':sys.version,'numpy':np.__version__,'pandas':pd.__version__,'pyarrow':pyarrow.__version__,'psutil':psutil.__version__,'platform':platform.platform(),'cpu_logical':os.cpu_count(),'ram_total_bytes':psutil.virtual_memory().total})
        dump(out/'technical_preflight.json',technical_check()); check('TECHNICAL_PREFLIGHT',True)
        gold,proof=resolve_gold(config,metadata['accepted_03b'])
        dump(out/'resolved_inputs.json',{'rebuilt_gold':str(gold),'gold_evidence':proof['identity'],'gold_run_id':proof['run_id'],'cache_destination':str(cache)})
        t=time.perf_counter(); buckets={}; declared=set()
        for row in proof['generated_files']:
            rel=row['relative_path']; parts=dict(x.split('=',1) for x in Path(rel).parts[:-1] if '=' in x)
            split=parts['split']; require(split in {'train','validation','test'},'Unexpected Gold split')
            if split=='test':
                continue
            p=(gold/rel).resolve(); require(p.is_relative_to(gold.resolve()),'Unsafe Gold path')
            require(p.is_file() and p.stat().st_size==row['bytes'],'Missing/changed Gold file: '+str(p))
            budget(); digest=sha(p); pf=pq.ParquetFile(p)
            require(digest==row['sha256'] and pf.metadata.num_rows==row['rows'],'Gold fingerprint/footer mismatch: '+str(p))
            mb=int(parts['meter_batch']); require(0<=mb<56,'Invalid meter batch')
            record={**row,'split':split,'meter_batch':mb,'chunk_id':int(parts['chunk_id'])}
            fingerprints.append(record); buckets.setdefault((split,mb),[]).append(record); declared.add(rel)
        actual={p.relative_to(gold).as_posix() for p in gold.rglob('*.parquet') if any(x in p.parts for x in ['split=train','split=validation'])}
        require(actual==declared,'Extra/missing development Gold files')
        for rows in buckets.values():
            rows.sort(key=lambda r:(r['chunk_id'],r['relative_path']))
        source_hash=hashlib.sha256(json.dumps(sorted(fingerprints,key=lambda r:r['relative_path']),sort_keys=True,separators=(',',':')).encode()).hexdigest()
        check('GOLD_CONTENT_FINGERPRINTS',len(fingerprints)==2895 and sum(r['rows'] for r in fingerprints)==129853946,source_hash)
        summary['input_fingerprints_seconds']=time.perf_counter()-t
        pin=metadata['cache_pin']; build=metadata['historical_build']; capacity=build['candidate_pool']
        data_root.mkdir(exist_ok=False); cache.mkdir(); stage.mkdir()
        for key in ['hist','feat','y','rank','ts']:
            spec=pin['arrays'][key]; shape=(capacity,*spec['shape'][1:])
            scratch[key]=np.lib.format.open_memmap(stage/(key+'.npy'),mode='w+',dtype=spec['dtype'],shape=shape)
        scratch['priority']=np.lib.format.open_memmap(stage/'priority.npy',mode='w+',dtype='uint64',shape=(capacity,))
        for key,spec in pin['arrays'].items():
            if key.startswith('val_'):
                valid[key[4:]]=np.lib.format.open_memmap(cache/(key+'.npy'),mode='w+',dtype=spec['dtype'],shape=tuple(spec['shape']))
        cursor=0; val_cursor=0; totals={s:{'gold_rows':0,'eligible_rows':0,'candidate_rows':0} for s in config['splits']}
        build_start=time.perf_counter()
        for split in config['splits']:
            for mb in range(56):
                budget(); began=time.perf_counter(); pieces={}; nread=0
                for row in buckets.get((split,mb),[]):
                    budget(); df=pq.ParquetFile(gold/row['relative_path']).read(columns=['meter_rank','target_timestamp','target']+FEATURES).to_pandas()
                    require(df.meter_rank.notna().all(),'Missing rank'); nread+=len(df)
                    for rank,part in df.groupby('meter_rank',sort=False):
                        require(float(rank).is_integer(),'Noninteger meter rank')
                        pieces.setdefault(int(rank),[]).append(part)
                    del df
                for rank in range(mb*100+1,min((mb+1)*100,5561)+1):
                    frames=pieces.pop(rank,[])
                    if frames:
                        got,n,eligible=meter_arrays(pd.concat(frames,ignore_index=True),rank,split)
                        count=len(got['y'])
                        if split=='train':
                            require(cursor+count<=capacity,'Candidate capacity exceeded')
                            for key in scratch:
                                scratch[key][cursor:cursor+count]=got[key]
                            cursor+=count
                        else:
                            require(val_cursor+count<=build['n_validation'],'Validation capacity exceeded')
                            for key in valid:
                                valid[key][val_cursor:val_cursor+count]=got[key]
                            val_cursor+=count
                        del got
                    else:
                        n=eligible=count=0
                    ledger.append({'split':split,'rank':rank,'gold_rows':n,'eligible_rows':eligible,'candidate_rows':count})
                    for key,value in [('gold_rows',n),('eligible_rows',eligible),('candidate_rows',count)]:
                        totals[split][key]+=value
                    del frames
                require(not pieces,'Rank outside expected bucket')
                require(nread==sum(r['rows'] for r in buckets.get((split,mb),[])),'Bucket count differs')
                for array in (scratch if split=='train' else valid).values():
                    array.flush()
                progress.append({'split':split,'meter_batch':mb,'gold_rows':nread,'train_candidates_written':cursor,'val_windows_written':val_cursor,'seconds':time.perf_counter()-began,'elapsed_build_seconds':time.perf_counter()-build_start,'rss_sample_bytes':psutil.Process().memory_info().rss})
                pd.DataFrame(progress).to_csv(out/'bucket_progress.csv',index=False)
                pd.DataFrame(ledger).to_csv(out/'per_meter_cache_ledger.csv',index=False)
                print('BUILT',split,'bucket',mb+1,'/56','train candidates',cursor,'val windows',val_cursor,flush=True)
                gc.collect()
        check('COUNTS_TRAIN',totals['train']=={'gold_rows':99716823,'eligible_rows':98856376,'candidate_rows':11974512},totals['train'])
        check('COUNTS_VALIDATION',totals['validation']=={'gold_rows':30137123,'eligible_rows':29735962,'candidate_rows':683726},totals['validation'])
        check('STAGING_COUNTS',cursor==capacity and val_cursor==683726)
        budget(); selected,small=global_selection(scratch['priority'],10000000,2000000)
        for key in ['hist','feat','y','rank','ts','is2m']:
            spec=pin['arrays'][key]
            final[key]=np.lib.format.open_memmap(cache/(key+'.npy'),mode='w+',dtype=spec['dtype'],shape=tuple(spec['shape']))
        for first in range(0,len(selected),75000):
            budget(); pos=selected[first:first+75000]
            for key,array in final.items():
                array[first:first+len(pos)]=small[first:first+len(pos)].astype('uint8') if key=='is2m' else scratch[key][pos]
        selected_counts=np.bincount(np.asarray(final['rank'],dtype='int32'),minlength=5562)
        for row in ledger:
            row['cache_rows']=int(selected_counts[row['rank']]) if row['split']=='train' else row['candidate_rows']
            row['coverage_of_eligible']=row['cache_rows']/row['eligible_rows'] if row['eligible_rows'] else None
        require(int(small.sum())==2000000,'Nested2M count mismatch')
        close_arrays(final); close_arrays(valid); close_arrays(scratch)
        del selected,small
        summary['gold_to_cache_wall_seconds_with_ledger_and_write']=time.perf_counter()-build_start
        t=time.perf_counter(); all_ok=True
        for key,spec in pin['arrays'].items():
            budget(); p=cache/(key+'.npy'); digest=sha(p); a=np.load(p,mmap_mode='r',allow_pickle=False)
            ok=(digest==spec['sha256'] and p.stat().st_size==spec['bytes'] and list(a.shape)==spec['shape'] and str(a.dtype)==spec['dtype'])
            outputs.append({'name':key,'bytes':p.stat().st_size,'sha256':digest,'expected_sha256':spec['sha256'],'shape':list(a.shape),'dtype':str(a.dtype),'exact_match':ok})
            checks.append({'check':'EXACT_CACHE_'+key,'status':'PASS' if ok else 'FAIL','detail':digest}); print(checks[-1],flush=True)
            all_ok=all_ok and ok; a._mmap.close(); del a
        dump(out/'cache_fingerprints.json',outputs)
        require(all_ok,'Cache arrays differ from historical pins; preserve outputs and review. No automatic tolerance or replacement.')
        keys={}
        for split,prefix in [('train',''),('validation','val_')]:
            r=np.load(cache/(prefix+'rank.npy'),mmap_mode='r'); ts=np.load(cache/(prefix+'ts.npy'),mmap_mode='r')
            keys[split]=key_hash(r,ts); r._mmap.close(); ts._mmap.close()
        check('TRAIN_VALIDATION_KEYS',keys==metadata['key_sha256'],keys)
        summary['output_hash_and_parity_seconds']=time.perf_counter()-t
        # Only known scratch files inside this newly-created run are removed after success.
        require(stage.resolve().is_relative_to(data_root.resolve()),'Unsafe scratch directory')
        for key in ['hist','feat','y','rank','ts','priority']:
            (stage/(key+'.npy')).unlink()
        stage.rmdir()
        complete={k:build[k] for k in ['candidate_cap_per_meter','candidate_pool','eligible_train_recount','eligible_val_same_split','n_2m_subset','n_train_cache','n_validation','nb01_footer_manifest_sha256','protocol_sha256','total_train_rows_seen','total_val_rows_seen']}
        complete.update(status='COMPLETE',created_utc=datetime.now(timezone.utc).isoformat(),gold_path=str(gold),source_03b_run_id=proof['run_id'],gold_development_content_sha256=source_hash,cache_built_seconds=summary['gold_to_cache_wall_seconds_with_ledger_and_write'],sample_method=build['sample_method'],actual_selection='per-meter top2158 then global top10M; global top2M nested; validation top128 per meter; rank/priority candidate order retained',historical_nb01_reference_only=True,exact_historical_cache_parity=True,cache_file_sha256={r['name']:r['sha256'] for r in outputs},key_sha256=keys,note='NB01 footer hash identifies historical protocol reference, not new physical Gold filenames. Actual Gold content fingerprints are in this run evidence.')
        dump(cache/'COMPLETE.json',complete); dump(out/'cache_complete.json',complete)
        dump(cache/'_PIPELINE_SUCCESS.json',{'status':'ACCEPTED_CACHE_REBUILD','evidence_run':out.name,'source_03b_run_id':proof['run_id'],'exact_historical_cache_parity':True,'key_sha256':keys})
        summary.update(status='PASS_04B_GOLD_CACHE_REBUILD',totals=totals,candidate_pool=cursor,n_train_cache=10000000,n_2m_subset=2000000,n_validation=val_cursor,exact_arrays_matched=len(outputs),key_sha256=keys,source_03b_run_id=proof['run_id'],gold_development_content_sha256=source_hash,generated_cache_path=str(cache),generated_array_bytes=sum(r['bytes'] for r in outputs))
    except Exception as e:
        summary.update(status='BLOCKED_04B',error=repr(e))
        checks.append({'check':'RUN_EXCEPTION','status':'FAIL','detail':repr(e)})
        (out/'error_traceback.txt').write_text(traceback.format_exc(),encoding='utf-8'); print(traceback.format_exc(),flush=True)
    finally:
        for arrays in [scratch,final,valid]:
            try:
                close_arrays(arrays)
            except Exception:
                pass
        for name,rows in [('gold_file_fingerprints.csv',fingerprints),('per_meter_cache_ledger.csv',ledger),('bucket_progress.csv',progress),('checklist.csv',checks)]:
            pd.DataFrame(rows).to_csv(out/name,index=False)
        summary['elapsed_before_packaging_seconds']=time.perf_counter()-start
        summary['checks']={s:sum(c['status']==s for c in checks) for s in ['PASS','FAIL']}
        dump(out/'summary.json',summary)
        files=sorted(p for p in out.rglob('*') if p.is_file() and p.name!='MANIFEST.json')
        dump(out/'MANIFEST.json',{'files':[{'path':p.relative_to(out).as_posix(),'bytes':p.stat().st_size,'sha256':sha(p)} for p in files],'self_hash_excluded':True,'generated_cache_excluded':True})
        zp=out.parent/(out.name+'_EVIDENCE.zip')
        with zipfile.ZipFile(zp,'w',zipfile.ZIP_DEFLATED) as z:
            for p in files+[out/'MANIFEST.json']:
                z.write(p,out.name+'/'+p.relative_to(out).as_posix())
        print('STATUS:',summary['status'],'\nSEND ZIP:',zp,'\nSHA256:',sha(zp),'\nGENERATED CACHE:',cache,flush=True)
    return summary

if __name__=='__main__':
    c=json.loads(Path(sys.argv[1]).read_text(encoding='utf-8'))
    m=json.loads(Path(sys.argv[2]).read_text(encoding='utf-8'))
    result=main(c,m,sys.argv[3]); sys.exit(0 if result['status'].startswith('PASS') else 2)
