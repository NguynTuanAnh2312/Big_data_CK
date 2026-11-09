"""TRAIN-only Arrow scans, deterministic nested key selection and bounded history reconstruction."""
from pathlib import Path
from datetime import datetime,timedelta
import hashlib,json,math,re,time
from time_data_audit import check,dump,sha,rows_csv,resolve,verify_files
from pilot_feature_reference import FEATURE_SPEC,reference_features

def pack_keys(ids,seconds):
    import numpy as np
    encoded=ids.dictionary_encode();labels=encoded.dictionary.to_pylist()
    check(all(re.fullmatch(r'MAC[0-9]{6}',s) for s in labels),'Unexpected meter ID format; key encoding requires MACplus6digits')
    codes=np.array([int(s[3:]) for s in labels],dtype=np.uint64)[encoded.indices.to_numpy()]
    check(bool(((seconds>=0)&(seconds<2**32)).all()),'Source seconds outside key encoding range')
    return (codes<<np.uint64(32)) | seconds.astype(np.uint64)

def priority(keys,seed):
    import numpy as np
    with np.errstate(over='ignore'):
        z=(keys^np.uint64(seed))+np.uint64(0x9E3779B97F4A7C15)
        z=(z^(z>>np.uint64(30)))*np.uint64(0xBF58476D1CE4E5B9)
        z=(z^(z>>np.uint64(27)))*np.uint64(0x94D049BB133111EB)
        return z^(z>>np.uint64(31))

def seconds(array):return array.to_numpy(zero_copy_only=False).astype('datetime64[s]').astype('int64')

def batches(path,columns,interval,batch_rows):
    import pyarrow as pa,pyarrow.dataset as ds
    filt=ds.field('source_timestamp')<pa.scalar(datetime.fromisoformat(interval['end']),type=pa.timestamp('us'))
    if interval.get('start'):filt=filt&(ds.field('source_timestamp')>=pa.scalar(datetime.fromisoformat(interval['start']),type=pa.timestamp('us')))
    yield from ds.dataset(str(path),format='parquet').scanner(columns=columns,filter=filt,batch_size=batch_rows,use_threads=True).to_batches()

def column(batch,name):return batch.column(batch.schema.get_field_index(name))

def inputs(config,pins,out):
    source,marker=resolve({'input_root':config['input_root'],'data_root':config['silver_root']},pins['source01_pins'])
    nsource=verify_files(source,pins['source01_pins'],out)
    choices=[Path(config['feature_root'])] if config['feature_root'] else []
    if not config['feature_root']:
        for p in Path(config['input_root']).rglob('FEATURE_DATA_MANIFEST.json'):
            try:
                if json.loads(p.read_text(encoding='utf-8')).get('key_manifest_sha256')==pins['feature_data_expected_fields']['key_manifest_sha256']:choices.append(p.parent)
            except (ValueError,OSError):pass
    check(len(choices)==1,'Set feature_root to ONE matching complete NB04DATA; found '+str(choices))
    root=choices[0];manifest=json.loads((root/'FEATURE_DATA_MANIFEST.json').read_text(encoding='utf-8'));success=json.loads((root/'_PIPELINE_SUCCESS.json').read_text(encoding='utf-8'))
    check(success.get('status')=='COMPLETE' and success.get('feature_data_manifest_sha256')==sha(root/'FEATURE_DATA_MANIFEST.json'),'NB04completion marker or manifest hash mismatch')
    check(success.get('rows')==manifest.get('rows'),'Completion row count differs')
    for k,v in pins['feature_data_expected_fields'].items():check(manifest.get(k)==v,'Feature manifest differs: '+k)
    check(sha(root/'time_policy.json')==pins['feature_data_expected_fields']['time_policy_sha256'],'Feature time-policy digest differs')
    check(sha(root/'output_data_files.json')==pins['feature_output_file_manifest_sha256'],'Feature output-file manifest digest differs')
    check(json.loads((root/'output_data_files.json').read_text(encoding='utf-8'))==pins['feature_files'],'Feature file manifest differs')
    check({p.relative_to(root).as_posix() for p in root.rglob('*.parquet')}=={r['path'] for r in pins['feature_files']},'Feature Parquet file set differs')
    records=[]
    for i,r in enumerate(pins['feature_files']):
        p=root/r['path'];check(p.resolve().is_relative_to(root.resolve()),'Unsafe feature manifest path')
        ok=p.stat().st_size==r['bytes'] and sha(p)==r['sha256'];check(ok,'Feature payload digest differs: '+r['path'])
        records.append({'path':r['path'],'bytes':r['bytes'],'sha256_match':ok})
        if (i+1)%32==0:print('FEATURE_HASHES',i+1,'/',len(pins['feature_files']),flush=True)
    rows_csv(out/'feature_file_verification.csv',records,['path','bytes','sha256_match'])
    dump(out/'resolved_inputs.json',{'silver_root':str(source),'feature_root':str(root),'source_files_verified':nsource,'feature_files_verified':len(records),'feature_manifest':manifest})
    return source,root

def select_keys(root,pins,config,out):
    import numpy as np
    cap=max(config['sample_sizes']);buffer=[];count=0;cutoff=None;seen=0;start=time.perf_counter()
    for i,f in enumerate(pins['feature_files']):
        for batch in batches(root/f['path'],['meter_id','source_timestamp','history_position'],pins['pilot_interval'],config['arrow_batch_rows']):
            t=seconds(column(batch,'source_timestamp'));k=pack_keys(column(batch,'meter_id'),t);p=priority(k,config['seed']);seen+=len(k)
            mask=np.ones(len(k),dtype=bool) if cutoff is None else p<cutoff
            if mask.any():
                a={'keys':k[mask],'priority':p[mask],'positions':column(batch,'history_position').to_numpy()[mask].astype('int64')};buffer.append(a);count+=len(a['keys'])
            if count>=2*cap:
                merged={key:np.concatenate([x[key] for x in buffer]) for key in ['keys','priority','positions']};take=np.argpartition(merged['priority'],cap-1)[:cap]
                buffer=[{key:arr[take] for key,arr in merged.items()}];count=cap;cutoff=buffer[0]['priority'].max()
        if (i+1)%32==0:print('TRAIN_KEY_SCAN',i+1,'/',len(pins['feature_files']),'eligible',seen,flush=True)
    check(seen==pins['pilot_interval']['eligible_common336_rows'],'Scanned TRAIN eligible key count differs')
    merged={key:np.concatenate([x[key] for x in buffer]) for key in ['keys','priority','positions']}
    check(len(merged['keys'])>=cap,'Too few TRAIN keys for requested pilot sizes')
    take=np.argsort(merged['priority'],kind='stable')[:cap];chosen={k:v[take] for k,v in merged.items()}
    check(len(np.unique(chosen['keys']))==cap and len(np.unique(chosen['priority']))==cap,'Repeated keys or priority collision')
    dump(out/'sampling_contract.json',{'method':'Global smallest SplitMix64(packed_meter_and_source_seconds XOR seed), unique keys; no label magnitudes','seed':config['seed'],'eligible_train_keys':seen,'selected_rows':cap,'nested_sizes':config['sample_sizes'],'key_encoding':'uint64: numeric MACsuffix in upper32bits, nonnegative source-coordinate epoch seconds in lower32bits','sample_key_sha256':hashlib.sha256(chosen['keys'].astype('<u8').tobytes()).hexdigest(),'selection_seconds':time.perf_counter()-start,'no_validation_or_test_selection':True})
    return chosen

def prepare(source,feature,pins,config,out,data):
    import numpy as np
    start=time.perf_counter();chosen=select_keys(feature,pins,config,out);n=len(chosen['keys']);cache=data/'pilot_cache';cache.mkdir(parents=True)
    arrays={k:np.lib.format.open_memmap(cache/(k+'.npy'),mode='w+',dtype=dtype,shape=shape) for k,dtype,shape in [
        ('history','float32',(n,336)),('features','float64',(n,len(FEATURE_SPEC['columns']))),('target','float64',(n,)),('keys','uint64',(n,)),('positions','int64',(n,))]}
    arrays['keys'][:]=chosen['keys'];arrays['positions'][:]=chosen['positions']
    order=np.argsort(chosen['keys']);sorted_keys=chosen['keys'][order];filled=np.zeros(n,dtype=bool)
    for file_index,f in enumerate(pins['feature_files']):
        for batch in batches(feature/f['path'],['meter_id','source_timestamp','target_kwh']+FEATURE_SPEC['columns'],pins['pilot_interval'],config['arrow_batch_rows']):
            k=pack_keys(column(batch,'meter_id'),seconds(column(batch,'source_timestamp')));j=np.searchsorted(sorted_keys,k);hit=(j<n)&(sorted_keys[np.minimum(j,n-1)]==k)
            if not hit.any():continue
            dest=order[j[hit]];check(not bool(filled[dest].any()),'Selected feature key appeared twice');filled[dest]=True
            arrays['features'][dest]=np.column_stack([column(batch,name).to_numpy()[hit] for name in FEATURE_SPEC['columns']]);arrays['target'][dest]=column(batch,'target_kwh').to_numpy()[hit]
        if (file_index+1)%32==0:print('FEATURE_GATHER',file_index+1,'/',len(pins['feature_files']),'filled',int(filled.sum()),flush=True)
    check(bool(filled.all()),'Some selected feature rows were not loaded')
    source_groups={}
    for f in pins['source01_pins']['data_files']:
        if not f['path'].startswith('silver/'):continue
        parts=Path(f['path']).parts;ym=next(x.split('=',1)[1] for x in parts if x.startswith('year_month='))
        if ym>=pins['pilot_interval']['end'][:7]:continue
        bucket=next(x for x in parts if x.startswith('meter_bucket='));source_groups.setdefault(bucket,[]).append(f)
    audit_ids=set(np.linspace(0,n-1,min(config['parity_windows'],n),dtype=int).tolist());parity_rows=[];history_filled=np.zeros(n,dtype=bool);progress=[];max_quantization=0.
    source_interval={'end':pins['pilot_interval']['end']};required_meters=np.unique(chosen['keys']>>np.uint64(32))
    for bucket,files in sorted(source_groups.items()):
        tick=time.perf_counter();pieces=[]
        for f in files:
            for batch in batches(source/f['path'],['meter_id','source_timestamp','energy_kwh'],source_interval,config['arrow_batch_rows']):
                ts=seconds(column(batch,'source_timestamp'));keys=pack_keys(column(batch,'meter_id'),ts);keep=np.isin(keys>>np.uint64(32),required_meters)
                if keep.any():pieces.append((keys[keep],ts[keep],column(batch,'energy_kwh').to_numpy()[keep]))
        if not pieces:continue
        keys=np.concatenate([x[0] for x in pieces]);times=np.concatenate([x[1] for x in pieces]);values=np.concatenate([x[2] for x in pieces]);del pieces
        sort=np.argsort(keys);keys=keys[sort];times=times[sort];values=values[sort];del sort
        check(bool((keys[1:]>keys[:-1]).all()) and bool(np.isfinite(values).all()) and bool((values>=0).all()),'Invalid Silver keys/values')
        meter_codes=keys>>np.uint64(32);present=np.isin(chosen['keys']>>np.uint64(32),np.unique(meter_codes));dest=np.flatnonzero(present)
        if not len(dest):continue
        check(not bool(history_filled[dest].any()),'A selected meter appears in multiple source buckets')
        pos=np.searchsorted(keys,chosen['keys'][dest]);check(bool((pos<len(keys)).all()) and bool((keys[pos]==chosen['keys'][dest]).all()),'Missing selected target in Silver')
        starts=np.r_[0,np.flatnonzero(meter_codes[1:]!=meter_codes[:-1])+1];begin=starts[np.searchsorted(starts,pos,side='right')-1]
        check(bool((pos-begin==chosen['positions'][dest]).all()),'History index differs from full Silver meter position')
        check(bool((pos-begin>=336).all()),'Insufficient per-meter history')
        gap=np.r_[0,np.cumsum((np.diff(times)!=1800)|(meter_codes[1:]!=meter_codes[:-1]))]
        check(bool((gap[pos]-gap[pos-336]==0).all()),'Selected window crosses missing source-coordinate step')
        check(bool(np.isclose(values[pos],arrays['target'][dest],rtol=0,atol=1e-12).all()),'Target differs between Silver and feature DATA')
        for lo in range(0,len(dest),config['history_write_rows']):
            ids=dest[lo:lo+config['history_write_rows']];p=pos[lo:lo+len(ids)]
            h=values[p[:,None]-np.arange(336,0,-1)];cast=h.astype('float32');check(bool(np.isfinite(cast).all()),'History float32 conversion overflow')
            max_quantization=max(max_quantization,float(np.abs(h-cast.astype('float64')).max()));arrays['history'][ids]=cast
            for local,idx in enumerate(ids):
                if int(idx) not in audit_ids:continue
                stamp=datetime(1970,1,1)+timedelta(seconds=int(times[p[local]]));ref=reference_features(h[local].tolist(),stamp.isoformat())
                errors=[abs(ref[name]-float(arrays['features'][idx,k])) for k,name in enumerate(FEATURE_SPEC['columns'])]
                check(all(math.isclose(ref[name],float(arrays['features'][idx,k]),rel_tol=1e-8,abs_tol=1e-9) for k,name in enumerate(FEATURE_SPEC['columns'])),'Independent history/feature parity failed')
                parity_rows.append({'sample_index':int(idx),'meter_id':'MAC'+str(int(chosen['keys'][idx]>>np.uint64(32))).zfill(6),'target_source_label':str(stamp),'max_abs_feature_difference':max(errors),'status':'PASS'})
        history_filled[dest]=True;progress.append({'source_bucket':bucket,'source_rows_read':len(keys),'pilot_windows_written':len(dest),'seconds':time.perf_counter()-tick})
        rows_csv(out/'history_loader_progress.csv',progress,list(progress[0]));print('HISTORY_GROUP',bucket,'windows',len(dest),flush=True)
    check(bool(history_filled.all()) and len(parity_rows)==len(audit_ids),'History reconstruction or parity fixture incomplete')
    for array in arrays.values():array.flush()
    rows_csv(out/'real_feature_parity.csv',sorted(parity_rows,key=lambda x:x['sample_index']),list(parity_rows[0]))
    files=[{'name':p.name,'bytes':p.stat().st_size,'sha256':sha(p)} for p in sorted(cache.glob('*.npy'))]
    dump(cache/'CACHE_COMPLETE.json',{'status':'COMPLETE_PILOT_TRAIN_CACHE','rows':n,'history':336,'feature_columns':FEATURE_SPEC['columns'],'dtype_history':'float32','dtype_target_features':'float64','max_history_float32_quantization_kwh':max_quantization,'source_interval':pins['pilot_interval'],'sample_key_sha256':hashlib.sha256(chosen['keys'].astype('<u8').tobytes()).hexdigest(),'source_data_manifest_sha256':pins['source01_pins']['data_files_manifest_sha256'],'feature_key_manifest_sha256':pins['feature_data_expected_fields']['key_manifest_sha256'],'time_policy_sha256':pins['feature_data_expected_fields']['time_policy_sha256'],'seed':config['seed'],'nested_sizes':config['sample_sizes'],'files':files,'scope':'Selected TRAIN pilot cache only; not full study cache or validation/test cohort'})
    dump(out/'cache_preparation.json',{'seconds':time.perf_counter()-start,'rows':n,'files':files,'cache_path':str(cache),'max_history_float32_quantization_kwh':max_quantization,'history_validation':'All selected target/index/continuity checks; independent feature formulas on deterministic sample','independent_feature_checks':len(parity_rows)})
    return cache
