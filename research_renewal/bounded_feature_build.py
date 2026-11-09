"""Disk-bounded whole-meter BUILD. Separate Spark JVM per bucket; Arrow validation after exit."""
from pathlib import Path
from datetime import datetime,timezone
from bisect import bisect_right
import csv,hashlib,heapq,json,math,os,shutil,subprocess,sys,time,traceback
from time_data_audit import check,dump,sha,rows_csv
from temporal_protocol import intervals

def remove_owned(path,owner):
    p=Path(path).resolve();o=Path(owner).resolve()
    check(p!=o and p.is_relative_to(o),'Unsafe scratch cleanup target: '+str(p))
    if p.exists():shutil.rmtree(p)

def disk_record(base,stage,records,out):
    d=shutil.disk_usage(base);records.append({'stage':stage,'utc':datetime.now(timezone.utc).isoformat(),'total_bytes':d.total,'used_bytes':d.used,'free_bytes':d.free})
    rows_csv(out/'disk_usage.csv',records,list(records[0]));return d.free

def worker(task):
    from pyspark.sql import SparkSession,functions as F
    from causal_features import feature_frame
    root=Path(task['source_root']);target=Path(task['target']);scratch=Path(task['scratch']);scratch.mkdir(parents=True,exist_ok=True)
    config=task['config'];bucket=task['bucket'];os.environ['SPARK_LOCAL_DIRS']=str(scratch)
    spark=None
    try:
        spark=(SparkSession.builder.master(config['spark_master']).appName('Renewal04Bucket'+str(bucket))
           .config('spark.driver.memory','6g').config('spark.local.dir',str(scratch))
           .config('spark.sql.session.timeZone','UTC').config('spark.sql.adaptive.enabled','false')
           .config('spark.sql.shuffle.partitions',str(config['build_shuffle_partitions']))
           .config('spark.sql.parquet.compression.codec',config['feature_compression']).getOrCreate())
        raw=spark.read.parquet(str(root/'silver')).select('meter_id','source_timestamp','energy_kwh')
        # Filter WHOLE meters before windows: no date filtering and no new split burn-in.
        subset=raw.filter(F.pmod(F.xxhash64('meter_id'),F.lit(config['meter_buckets']))==bucket)
        frame=feature_frame(subset).repartition(config['build_output_partitions'],'meter_id').sortWithinPartitions('meter_id','source_timestamp')
        frame.write.mode('errorifexists').option('compression',config['feature_compression']).option('maxRecordsPerFile',1000000).parquet(str(target))
        dump(task['worker_result'],{'bucket':bucket,'spark':spark.version,'master':spark.sparkContext.master,'spark_conf':dict(spark.sparkContext.getConf().getAll()),'status':'WROTE_REQUIRES_ARROW_VALIDATION'})
    finally:
        if spark is not None:spark.stop()

def summarize_parts(parts,buckets):
    parts=sorted([x for x in parts if x['rows']],key=lambda x:x['bucket'])
    check(len({x['bucket'] for x in parts})==len(parts),'Repeated bucket fingerprint')
    payload=json.dumps(parts,sort_keys=True,separators=(',',':')).encode()
    return {'encoding':'Per bucket sorted [meter_id,source-naive ISOseconds] JSONlines; SHA256 of sorted bucket summaries; nonempty buckets only',
            'buckets':buckets,'parts':parts,'rows':sum(x['rows'] for x in parts),'key_manifest_sha256':hashlib.sha256(payload).hexdigest()}

def inspect_bucket(path,bucket,records,feature_columns):
    import numpy as np
    import pyarrow.parquet as pq
    files=sorted(Path(path).glob('*.parquet'));check(bool(files),'Bucket has no Parquet payload')
    edges=sorted({datetime.fromisoformat(r[k]) for r in records for k in ['start','end']})
    memberships=[]
    for edge in edges:memberships.append([i for i,r in enumerate(records) if datetime.fromisoformat(r['start'])<=edge<datetime.fromisoformat(r['end'])])
    hashes=[hashlib.sha256() for _ in records];counts=[0]*len(records);whole=hashlib.sha256();count=0;samples=[];stats={'file_rows':0}
    def file_keys(file):
        last=None
        for batch in pq.ParquetFile(file).iter_batches(batch_size=16384):
            check(set(['meter_id','source_timestamp','history_position','target_kwh']+feature_columns)<=set(batch.schema.names),'Missing feature payload columns')
            for name in feature_columns+['target_kwh','history_position']:
                column=batch.column(batch.schema.get_field_index(name));check(column.null_count==0,'Null feature/index')
                values=column.to_numpy(zero_copy_only=False);check(bool(np.isfinite(values).all()),'Nonfinite feature/index')
                if name in ['target_kwh','history_position']:check(bool((values>=0).all()),'Negative target/index')
            ids=batch.column(batch.schema.get_field_index('meter_id'));times=batch.column(batch.schema.get_field_index('source_timestamp'))
            check(ids.null_count==0 and times.null_count==0,'Null target keys')
            if len(samples)<24:samples.extend(batch.slice(0,min(24-len(samples),batch.num_rows)).to_pylist())
            stats['file_rows']+=batch.num_rows
            for meter,stamp in zip(ids.to_pylist(),times.to_pylist()):
                key=(meter,stamp);check(last is None or last<key,'A Parquet file is not strictly key-sorted');last=key;yield key
    previous=None
    for meter,stamp in heapq.merge(*(file_keys(f) for f in files)):
        key=(meter,stamp);check(previous is None or previous<key,'Duplicate or unordered global bucket key');previous=key
        line=json.dumps([meter,stamp.isoformat(timespec='seconds')],ensure_ascii=False,separators=(',',':')).encode()+b'\n'
        whole.update(line);count+=1;idx=bisect_right(edges,stamp)-1
        if idx>=0:
            for role in memberships[idx]:hashes[role].update(line);counts[role]+=1
    check(count==stats['file_rows'],'Arrow row/key accounting mismatch')
    return {'whole':{'bucket':bucket,'rows':count,'sha256':whole.hexdigest()},
            'splits':[{'bucket':bucket,'rows':n,'sha256':h.hexdigest()} for n,h in zip(counts,hashes)],'samples':samples,
            'files':[{'path':f.name,'bytes':f.stat().st_size,'sha256':sha(f)} for f in files]}

def build(root,data,out,scratch,protocol,pins,config,policy,expected_common):
    from causal_features import FEATURE_SPEC
    check(expected_common>0,'No common eligible keys')
    reserve=int(config['build_reserve_free_gib']*1024**3);disk=[]
    check(disk_record(data,'before_bounded_build',disk,out)>=reserve,'Insufficient minimum free disk before bounded BUILD')
    records=intervals(protocol);parts=[];split_parts=[[] for _ in records];progress=[];all_files=[];samples=[]
    with (out/'coordinate_readiness_by_bucket.csv').open(encoding='utf-8-sig') as f:plan=list(csv.DictReader(f))
    check(sum(int(x['eligible336']) for x in plan)==expected_common,'Bucket plan total differs from audit')
    source_buckets={int(x['meter_bucket']):int(x['eligible336']) for x in plan}
    for bucket in sorted(source_buckets):
        expected=source_buckets[bucket]
        if expected==0:continue
        check(disk_record(data,'before_bucket_'+str(bucket),disk,out)>=reserve,'Free disk below reserve before next bucket')
        target=data/'common_features'/('meter_bucket='+str(bucket));owned=scratch/('bucket_'+str(bucket));task_file=out/('bucket_'+str(bucket)+'_task.json')
        worker_result=out/('bucket_'+str(bucket)+'_runtime.json');task={'source_root':str(root),'target':str(target),'scratch':str(owned),'config':config,'bucket':bucket,'worker_result':str(worker_result)};dump(task_file,task)
        env=os.environ.copy();env['SPARK_LOCAL_DIRS']=str(owned);env.pop('LOCAL_DIRS',None);env.pop('PYSPARK_GATEWAY_PORT',None);env.pop('PYSPARK_GATEWAY_SECRET',None)
        env['PYSPARK_PYTHON']=sys.executable;env['PYSPARK_DRIVER_PYTHON']=sys.executable;env['PYTHONPATH']=os.pathsep.join(str(x) for x in sys.path if x)
        start=time.perf_counter();print('BUILD_BUCKET',bucket,'expected_rows',expected,flush=True)
        with (out/('bucket_'+str(bucket)+'_worker.log')).open('w',encoding='utf-8') as log:
            process=subprocess.Popen([sys.executable,'-u',str(Path(__file__).resolve()),str(task_file)],stdout=log,stderr=subprocess.STDOUT,env=env)
            rc=process.wait()
        remove_owned(owned,scratch)
        check(rc==0,'Bucket '+str(bucket)+' failed; see its worker.log. Completed earlier chunks are retained, root success marker is not created.')
        checked=inspect_bucket(target,bucket,records,FEATURE_SPEC['columns']);check(checked['whole']['rows']==expected,'Bucket output count differs from full-source narrow audit')
        parts.append(checked['whole'])
        for i,p in enumerate(checked['splits']):split_parts[i].append(p)
        if len(samples)<24:samples.extend(checked['samples'][:24-len(samples)])
        for f in checked['files']:all_files.append({**f,'path':'common_features/meter_bucket='+str(bucket)+'/'+f['path']})
        progress.append({'bucket':bucket,'expected_rows':expected,'verified_rows':checked['whole']['rows'],'payload_bytes':sum(f['bytes'] for f in checked['files']),'seconds':time.perf_counter()-start,'status':'VERIFIED'})
        dump(out/('bucket_'+str(bucket)+'_validation.json'),checked|{'samples':checked['samples'][:2]})
        rows_csv(out/'build_progress.csv',progress,list(progress[0]));dump(data/'BUILD_PROGRESS.json',{'status':'INCOMPLETE_UNTIL_ROOT_SUCCESS','completed_buckets':progress,'required_rows':expected_common,'verified_rows':sum(x['verified_rows'] for x in progress)})
        free=disk_record(data,'after_bucket_'+str(bucket),disk,out)
        # A measured storage projection, not a speed or convergence prediction.
        done=sum(x['verified_rows'] for x in progress);written=sum(x['payload_bytes'] for x in progress);estimate=written/done*(expected_common-done)
        dump(out/'remaining_storage_projection.json',{'completed_rows':done,'written_payload_bytes':written,'projected_remaining_payload_bytes':estimate,'free_bytes':free,'reserve_bytes':reserve,'safety_multiplier':1.2,'scope':'Estimate from completed buckets; can differ with meter composition'})
        check(free>=estimate*1.2+reserve,'Measured chunk output projects insufficient remaining disk; stopped early with partial verified chunks retained. No sampling or float downcast performed.')
    fingerprint=summarize_parts(parts,config['meter_buckets']);check(fingerprint['rows']==expected_common,'Final BUILD rows incomplete');dump(out/'common_key_fingerprints.json',fingerprint)
    phases=[]
    with (out/'coordinate_readiness_by_split.csv').open(encoding='utf-8-sig') as f:expected_split={(r['fold'],r['role']):int(r['eligible336']) for r in csv.DictReader(f)}
    for i,r in enumerate(records):
        keys=summarize_parts(split_parts[i],config['meter_buckets']);check(keys['rows']==expected_split[(r['fold'],r['role'])],'Split key count differs from audit')
        dump(out/('keys_'+r['fold']+'_'+r['role']+'.json'),keys);phases.append({**r,'rows':keys['rows'],'key_manifest_sha256':keys['key_manifest_sha256']})
    rows_csv(out/'common_keys_by_split.csv',phases,list(phases[0]));rows_csv(out/'built_feature_samples.csv',samples,list(samples[0]))
    dump(out/'output_data_files.json',sorted(all_files,key=lambda x:x['path']))
    (data/'output_data_files.json').write_bytes((out/'output_data_files.json').read_bytes());(data/'time_policy.json').write_bytes(Path(config['time_policy_path']).read_bytes())
    dump(data/'FEATURE_DATA_MANIFEST.json',{'status':'BUILT_UNDER_PINNED_TIME_POLICY','source_data_manifest_sha256':pins['data_files_manifest_sha256'],
       'time_policy_sha256':pins['accepted_time_policy_sha256'],'interval_label':policy['interval_label'],'clock':policy['clock'],'source_semantics_verified':policy.get('source_semantics_verified',False),'interpretation_scope':policy.get('approval_scope'),'limitations':policy.get('limitations',[]),
       'key_manifest_sha256':fingerprint['key_manifest_sha256'],'output_files_manifest_sha256':sha(out/'output_data_files.json'),'feature_spec_sha256':sha(out/'feature_spec.json'),'rows':fingerprint['rows'],
       'dense_history_arrays_created':False,'fitted_scalers_created':False,'source_silver_required_for_history':True,'input_data_is_read_only':True,'layout':'Serial whole-meter buckets, independent Spark processes, lossless Parquet '+config['feature_compression'],'complete':True})
    dump(data/'BUILD_PROGRESS.json',{'status':'COMPLETE','completed_buckets':progress,'required_rows':expected_common,'verified_rows':fingerprint['rows']})
    dump(data/'_PIPELINE_SUCCESS.json',{'status':'COMPLETE','rows':fingerprint['rows'],'feature_data_manifest_sha256':sha(data/'FEATURE_DATA_MANIFEST.json')})
    return fingerprint['rows']

if __name__=='__main__':
    try:worker(json.loads(Path(sys.argv[1]).read_text(encoding='utf-8')))
    except Exception:traceback.print_exc();sys.exit(2)
