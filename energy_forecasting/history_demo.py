"""Run09A: real Silver history -> causal features -> frozen CPU models -> CLI.

The 16 requests are fixed before reading Silver. No fitting or test evaluation.
"""
import hashlib,json,os,sys,time,traceback,zipfile,subprocess,shutil
from pathlib import Path
from datetime import datetime,timezone
import numpy as np
import pandas as pd
from inference_benchmark import resolve_pack,load_bundle,predict_loaded,file_sha,write_json,write_csv
from history_features import features_from_history,parse_request


def run(config,metadata):
    begin=time.perf_counter();runid='PIPELINE_09A_HISTORY_DEMO_'+datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%S_%fZ')
    out=Path(config['output_root'])/runid;out.mkdir(parents=True,exist_ok=False)
    checks=[];result={'status':'RUNNING','test_or_portugal_read':False,'training_performed':False,
      'limits':['16 fixed known development windows, not a new accuracy evaluation or final model selection.',
                'SN seed42 is the fixed demonstration configuration. This does not declare an untouched-test winner.',
                'History/calendar use the inherited UTC convention; source timezone/DST audit remains open.',
                'Uses the existing Kaggle environment; not a clean-install release test.',
                'Historical feature parity is checked with float32-aware tolerances; no data are imputed.']}
    def check(name,ok,detail=''):
        row={'check':name,'status':'PASS' if ok else 'FAIL','detail':str(detail)};checks.append(row);print(row,flush=True)
        if not ok:raise ValueError(name+': '+str(detail))
    try:
        import pyarrow.parquet as pq
        import torch,lightgbm,threadpoolctl
        check('CONFIG',config['request_count']==16 and config['threads']==4)
        torch.set_num_threads(4);torch.set_num_interop_threads(1)
        root,manifest=resolve_pack(metadata['input_manifest_sha256'],config.get('input_root',''))
        for rec in manifest['files']:
            path=(root/rec['path']).resolve()
            check('PACK_'+rec['path'],path.is_relative_to(root.resolve()) and path.stat().st_size==rec['bytes'] and file_sha(path)==rec['sha256'])
        with np.load(root/'common_windows.npz',allow_pickle=False) as a:common={k:a[k].copy() for k in a.files}
        write_json(out/'config.json',config)
        write_json(out/'environment.json',{'python':sys.version,'numpy':np.__version__,'pandas':pd.__version__,'torch':str(torch.__version__),'lightgbm':lightgbm.__version__,'threads':4,'device':'cpu'})
        silver=Path(config['silver_root'])
        check('SILVER_ROOT',silver.is_dir(),silver)
        selected=metadata['requests'];check('FIXED_REQUESTS',len(selected)==16)
        histories=[];seconds=[];read_records=[]
        # Read only required year/month files, meter IDs and past intervals.
        partitions={}
        for req in selected:
            target=pd.Timestamp(req['timestamp_ns'],unit='ns',tz='UTC')
            check('DEVELOPMENT_TARGET_'+str(req['timestamp_ns']),pd.Timestamp('2013-06-24T17:00:00Z')<target<=pd.Timestamp('2013-10-26T20:30:00Z'))
            for stamp in pd.date_range(target-pd.Timedelta(minutes=30*336),target-pd.Timedelta(minutes=30),freq='30min'):
                partitions.setdefault((stamp.year,stamp.month),set()).add(req['meter_id'])
        frames=[]
        for (year,month),meters in sorted(partitions.items()):
            rec=next(x for x in metadata['silver_files'] if x['year']==year and x['month']==month)
            path=silver/rec['path'];check('SILVER_HASH_'+str(year)+'_'+str(month),path.is_file() and path.stat().st_size==rec['bytes'] and file_sha(path)==rec['sha256'])
            # This source stores timezone-naive timestamp values, inherited as UTC.
            first=min(pd.Timestamp(r['timestamp_ns'],unit='ns',tz='UTC') for r in selected)-pd.Timedelta(minutes=30*336)
            last=max(pd.Timestamp(r['timestamp_ns'],unit='ns',tz='UTC') for r in selected)-pd.Timedelta(minutes=30)
            t=pq.read_table(path,columns=['meter_id','timestamp','energy_kwh'],filters=[('meter_id','in',sorted(meters)),('timestamp','>=',first.tz_localize(None).to_pydatetime()),('timestamp','<=',last.tz_localize(None).to_pydatetime())])
            frame=t.to_pandas();frame['timestamp']=pd.to_datetime(frame['timestamp'],utc=True)
            frames.append(frame);read_records.append({'path':str(path),'sha256':rec['sha256'],'rows_read':len(frame)})
            print('Read Silver month',year,month,len(frame),flush=True)
        history=pd.concat(frames,ignore_index=True).set_index(['meter_id','timestamp']).sort_index()
        check('UNIQUE_SOURCE_KEYS',not history.index.has_duplicates)
        for i,req in enumerate(selected):
            check('REQUEST_IDENTITY_'+str(i),int(common['rank'][i])==req['meter_rank'] and int(common['timestamp_ns'][i])==req['timestamp_ns'])
            target=pd.Timestamp(req['timestamp_ns'],unit='ns',tz='UTC')
            stamps=pd.date_range(target-pd.Timedelta(minutes=30*336),target-pd.Timedelta(minutes=30),freq='30min')
            keys=pd.MultiIndex.from_arrays([[req['meter_id']]*336,stamps],names=['meter_id','timestamp'])
            values=history.reindex(keys)['energy_kwh'].to_numpy(dtype=np.float64)
            check('CONTIGUOUS_HISTORY_'+str(i),values.shape==(336,) and np.isfinite(values).all() and (values>=0).all())
            histories.append(values);seconds.append(req['timestamp_ns']//10**9)
        h,f=features_from_history(np.asarray(histories),np.asarray(seconds,dtype=np.int64))
        h=h.astype(np.float32);f=f.astype(np.float32)
        check('HISTORY48_EXACT',np.array_equal(h,common['history'][:16]))
        check('FEATURE14_PARITY',np.allclose(f,common['features'][:16],atol=1e-6,rtol=1e-5),float(abs(f-common['features'][:16]).max()))
        write_csv(out/'silver_read_fingerprints.csv',read_records)
        predicted=[]
        with threadpoolctl.threadpool_limits(limits=4):
            for rec in manifest['models']:
                loaded=load_bundle(root,rec);p=predict_loaded(rec,loaded,h,f,4);expected=common['expected__'+rec['id']][:16]
                check('HISTORY_PREDICTION_'+rec['id'],np.isfinite(p).all() and (p>=0).all() and np.allclose(p,expected,atol=1e-5,rtol=1e-4),float(abs(p-expected).max()))
                for i,value in enumerate(p):predicted.append({'model':rec['id'],'meter_id':selected[i]['meter_id'],'target_timestamp':pd.Timestamp(seconds[i],unit='s',tz='UTC').isoformat(),'prediction_kwh_per_30min':float(value)})
        bundle=out/'demo_bundle';bundle.mkdir()
        sn=next(x for x in manifest['models'] if x['id']=='LSTM_SN')
        shutil.copyfile(root/sn['model'],bundle/'model.pt')
        for filename in ['inference_benchmark.py','history_features.py','predict_history.py']:
            shutil.copyfile(Path(__file__).parent/filename,bundle/filename)
        write_json(bundle/'bundle.json',{'model_sha256':file_sha(bundle/'model.pt'),'configuration':'SN_H64_S42_DEVELOPMENT_DEMO','requires_history_steps':336,'source_model':sn})
        req={'history_timestamps':pd.date_range(pd.Timestamp(seconds[0],unit='s',tz='UTC')-pd.Timedelta(minutes=30*336),periods=336,freq='30min').map(lambda x:x.isoformat()).tolist(),'history_kwh':histories[0].tolist(),'target_timestamp':pd.Timestamp(seconds[0],unit='s',tz='UTC').isoformat()}
        write_json(bundle/'request_example.json',req)
        (bundle/'requirements.txt').write_text('numpy==2.1.3\npandas==2.3.3\ntorch==2.11.0\n',encoding='utf-8')
        proc=subprocess.run([sys.executable,str(bundle/'predict_history.py'),'--input',str(bundle/'request_example.json')],capture_output=True,text=True,timeout=120)
        check('CLI_EXIT',proc.returncode==0,proc.stderr[-1000:])
        output=json.loads(proc.stdout);write_json(out/'cli_output.json',output)
        check('CLI_BATCH_PARITY',np.isclose(output['prediction_kwh_per_30_min'],common['expected__LSTM_SN'][0],atol=1e-5,rtol=1e-4))
        invalid=[]
        for name,mutate in [('length',lambda x:x['history_kwh'].pop()),('negative',lambda x:x['history_kwh'].__setitem__(0,-1)),('time_gap',lambda x:x['history_timestamps'].__setitem__(1,x['history_timestamps'][0])),('future_target',lambda x:x.__setitem__('target_timestamp',x['history_timestamps'][-1])),('timezone',lambda x:x.__setitem__('target_timestamp','2013-07-01T00:00:00'))]:
            bad=json.loads(json.dumps(req));mutate(bad);badpath=out/'invalid_request.json';write_json(badpath,bad)
            try:
                vh,vt,_=parse_request(badpath);features_from_history(vh,vt);rejected=False
            except (ValueError,TypeError):rejected=True
            check('REJECT_'+name,rejected);invalid.append({'case':name,'rejected':rejected})
        badpath.unlink()
        write_csv(out/'history_predictions.csv',predicted);write_json(out/'invalid_input_checks.json',invalid)
        np.savez_compressed(out/'history_feature_fixture.npz',history336=np.asarray(histories),target_seconds=np.asarray(seconds),history48=h,features14=f)
        release=out.parent/(runid+'_DEMO_BUNDLE.zip')
        with zipfile.ZipFile(release,'w',zipfile.ZIP_DEFLATED) as z:
            for path in sorted(bundle.iterdir()):
                if path.is_file():z.write(path,'demo_bundle/'+path.name)
        result.update(status='PASS_09A_HISTORY_TO_FORECAST_DEMO',requests=16,models=10,predictions=160,demo_bundle_zip=str(release),demo_bundle_sha256=file_sha(release))
    except Exception as error:
        result.update(status='BLOCKED_09A',error=repr(error));(out/'traceback.txt').write_text(traceback.format_exc(),encoding='utf-8');print(traceback.format_exc(),flush=True)
    finally:
        result['elapsed_seconds_before_packaging']=time.perf_counter()-begin
        result['checks']={s:sum(x['status']==s for x in checks) for s in ['PASS','FAIL']}
        write_csv(out/'checklist.csv',checks);write_json(out/'summary.json',result);write_json(out/'source_metadata.json',metadata)
        for name in ['history_demo.py','predict_history.py','history_features.py','inference_benchmark.py']:shutil.copyfile(Path(__file__).parent/name,out/name)
        files=[{'path':p.relative_to(out).as_posix(),'bytes':p.stat().st_size,'sha256':file_sha(p)} for p in sorted(out.rglob('*')) if p.is_file() and '__pycache__' not in p.parts]
        write_json(out/'MANIFEST.json',{'files':files,'self_hash_excluded':True})
        archive=out.parent/(runid+'_EVIDENCE.zip')
        with zipfile.ZipFile(archive,'w',zipfile.ZIP_DEFLATED) as z:
            for row in files+ [{'path':'MANIFEST.json'}]:z.write(out/row['path'],runid+'/'+row['path'])
        print('STATUS:',result['status'],'\nSEND ZIP:',archive,'\nSHA256:',file_sha(archive),flush=True)
    return result


if __name__=='__main__':
    result=run(json.loads(Path(sys.argv[1]).read_text()),json.loads(Path(sys.argv[2]).read_text()))
    sys.exit(0 if result['status'].startswith('PASS') else 2)
