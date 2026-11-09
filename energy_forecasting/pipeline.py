"""Run the three accepted data builders sequentially and measure one verified rebuild."""
from pathlib import Path
from datetime import datetime, timezone
import sys, os, json, time, hashlib, zipfile, traceback, subprocess, threading, queue
import platform, shutil, signal

STAGES = [
    {'id':'03A','prefix':'PIPELINE_03A_RAW_SILVER_','worker':'raw_silver.py','metadata':'raw_silver_sources.json','config':'raw_silver.json','status':'PASS_03A_RAW_SILVER_REBUILD','artifact_worker':'raw_silver_worker.py','output_key':'generated_silver_path','marker':'ACCEPTED_REBUILD','build_time':'raw_to_silver_wall_seconds_including_quality_and_write'},
    {'id':'03B','prefix':'PIPELINE_03B_SILVER_GOLD_','worker':'gold.py','metadata':'silver_gold_sources.json','config':'silver_gold.json','status':'PASS_03B_SILVER_GOLD_REBUILD','artifact_worker':'gold_worker.py','output_key':'generated_gold_path','marker':'ACCEPTED_GOLD_REBUILD','build_time':'silver_to_gold_wall_seconds_with_quality_and_write'},
    {'id':'04B','prefix':'PIPELINE_04B_GOLD_CACHE_','worker':'cache.py','metadata':'gold_cache_sources.json','config':'gold_cache.json','status':'PASS_04B_GOLD_CACHE_REBUILD','artifact_worker':'cache_worker.py','output_key':'generated_cache_path','marker':'ACCEPTED_CACHE_REBUILD','build_time':'gold_to_cache_wall_seconds_with_ledger_and_write'},
]
LIMITS = [
    'One sequential full verified data rebuild in one allocation, not a repeated ETL benchmark, model training run, or complete project release.',
    'Measured verified-chain wall includes stage subprocess startup, source fingerprinting, technical fixtures, quality/ledger checks, writes, canonical parity checks, inter-stage proof checks and stage packaging. Final combined packaging is separate.',
    'Sum of stage build components is reported from this same execution only; it is not the measured end-to-end wall and does not include all validation overhead.',
    'RAW/Silver/Gold engineering includes historical TEST dates. Cache creation reads TRAIN/validation only. No forecasting performance is computed.',
    'Canonical Silver/Gold are reference inputs for validation, not substitutes for generated stages. Each downstream stage receives the newly generated data and its own proof.',
    'All accepted builder bytes and source policy metadata are pinned. No resume, sample reduction or silent tolerance change. Failed partial data is retained and never marked complete.',
    'Source clock/DST, redistribution licenses, final model integration and clean-install validation remain separate work.',
    'The combined EVIDENCE ZIP contains logs, summaries and nested stage evidence archives. Large Silver, Gold and cache data are retained outside it.'
]

def require(ok,message):
    if not ok:
        raise ValueError(message)

def sha(path):
    h=hashlib.sha256()
    with Path(path).open('rb') as f:
        for b in iter(lambda:f.read(8*1024*1024),b''):
            h.update(b)
    return h.hexdigest()

def dump(path,value):
    Path(path).write_text(json.dumps(value,ensure_ascii=False,indent=2,allow_nan=False),encoding='utf-8')

def stage_config(base,stage,overrides,work,prior):
    config=dict(base); config['output_root']=str(work)
    if stage=='03A':
        config['raw_root']=overrides['raw_root']
        config['canonical_silver_root']=overrides['canonical_silver_root']
    elif stage=='03B':
        config['silver_root']=prior['03A']['data_path']
        config['silver_evidence']=prior['03A']['evidence_zip']
        config['canonical_gold_root']=overrides['canonical_gold_root']
    else:
        config['gold_root']=prior['03B']['data_path']
        config['gold_evidence']=prior['03B']['evidence_zip']
    return config

def verify_stage(archive,spec,worker_sha,metadata,expected_directory):
    archive=Path(archive)
    require(archive.is_file(),'Stage evidence ZIP absent: '+str(archive))
    with zipfile.ZipFile(archive) as z:
        roots=[n[:-len('summary.json')] for n in z.namelist() if n.endswith('/summary.json')]
        require(roots==[expected_directory+'/'],'Unexpected/ambiguous stage archive root')
        root=roots[0]; manifest=json.loads(z.read(root+'MANIFEST.json'))
        names=[r['path'] for r in manifest['files']]
        require(len(names)==len(set(names)),'Duplicate stage manifest entries')
        for r in manifest['files']:
            require(not Path(r['path']).is_absolute() and '..' not in Path(r['path']).parts,'Unsafe stage manifest path')
            data=z.read(root+r['path'])
            require(len(data)==r['bytes'] and hashlib.sha256(data).hexdigest()==r['sha256'],'Stage payload hash mismatch: '+r['path'])
        require(hashlib.sha256(z.read(root+spec['artifact_worker'])).hexdigest()==worker_sha,'Stage worker differs from pinned implementation')
        require(json.loads(z.read(root+'source_metadata.json'))==metadata,'Stage metadata differs from pinned source policy')
        summary=json.loads(z.read(root+'summary.json'))
        require(summary['status']==spec['status'] and summary['checks']['FAIL']==0,'Stage not accepted: '+summary['status'])
    return summary,sha(archive),len(manifest['files'])

def stop_group(process):
    # The Linux process group belongs to this child; clean up its Java descendants too.
    try:
        os.killpg(process.pid,signal.SIGTERM)
    except ProcessLookupError:
        pass
    try:
        process.wait(timeout=10)
    except subprocess.TimeoutExpired:
        pass
    try:
        os.killpg(process.pid,signal.SIGKILL)
    except ProcessLookupError:
        pass
    process.wait(timeout=10)


def run_stage(command,env,log_path,stage,deadline):
    """Stream logs while enforcing the global budget, including a silent child."""
    began=time.perf_counter(); messages=queue.Queue()
    process=subprocess.Popen(command,stdout=subprocess.PIPE,stderr=subprocess.STDOUT,text=True,bufsize=1,env=env,start_new_session=True)
    def pump():
        try:
            for line in process.stdout:
                messages.put(line)
        finally:
            messages.put(None)
    reader=threading.Thread(target=pump,daemon=True); reader.start()
    try:
        with Path(log_path).open('w',encoding='utf-8') as log:
            ended=False
            while not ended:
                require(time.perf_counter()<deadline,'Global pipeline time budget exhausted at '+stage)
                try:
                    line=messages.get(timeout=min(10,max(.1,deadline-time.perf_counter())))
                except queue.Empty:
                    print('RUNNING',stage,'subprocess elapsed seconds',round(time.perf_counter()-began,1),flush=True)
                    continue
                if line is None:
                    ended=True
                else:
                    log.write(line); log.flush(); print(line,end='',flush=True)
            code=process.wait(timeout=max(.1,deadline-time.perf_counter()))
        return code,time.perf_counter()-began
    finally:
        stop_group(process); reader.join(timeout=2)
        if process.stdout:
            process.stdout.close()

def main(config,project_root,out):
    root=Path(project_root); out=Path(out); out.mkdir(parents=True,exist_ok=False)
    started=time.perf_counter(); chain_start=None; run_stamp=datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%S_%fZ')
    work=out.parent/(out.name+'_ARTIFACTS'); work.mkdir(exist_ok=False)
    checks=[]; records=[]; prior={}; summary={'status':'RUNNING','limits':LIMITS,'model_training_or_evaluation':False,'historical_test_dates_engineered':True}
    def check(name,ok,detail=''):
        checks.append({'check':name,'status':'PASS' if ok else 'FAIL','detail':str(detail)})
        print(checks[-1],flush=True); require(ok,name+': '+str(detail))
    try:
        import psutil, numpy, pandas, pyarrow, pyspark
        dump(out/'config.json',config); (out/'pipeline_worker.py').write_bytes(Path(__file__).read_bytes())
        check('LOCKED_RUN',config['wall_limit_seconds']==36000 and config['min_free_gib']==16)
        check('LINUX_CPU_RAM_JAVA_DISK',platform.system()=='Linux' and os.cpu_count()>=4 and psutil.virtual_memory().total>=12*2**30 and shutil.which('java') is not None and shutil.disk_usage(work).free>=16*2**30,'Reference Linux CPU4+,RAM12GiB+,Java,free16GiB+. Start a fresh working directory/allocation.')
        for key in ['raw_root','canonical_silver_root','canonical_gold_root']:
            check('INPUT_'+key,Path(config[key]).is_dir(),config[key])
        env_info={'python':sys.version,'numpy':numpy.__version__,'pandas':pandas.__version__,'pyarrow':pyarrow.__version__,'pyspark':pyspark.__version__,'psutil':psutil.__version__,'platform':platform.platform(),'cpu_logical':os.cpu_count(),'ram_total_bytes':psutil.virtual_memory().total,'free_output_bytes_before_chain':shutil.disk_usage(work).free,'single_allocation':True,'separate_child_processes':True,'canonical_comparison_included':True}
        dump(out/'environment.json',env_info)
        lock=json.loads((root/'registry/pipeline_runtime.json').read_text(encoding='utf-8'))
        loaded={}
        for spec in STAGES:
            worker=root/'energy_forecasting'/spec['worker']; meta_path=root/'registry'/spec['metadata']; base_path=root/'configs'/spec['config']
            for p in [worker,meta_path,base_path]:
                rel=p.relative_to(root).as_posix(); require(sha(p)==lock['files'][rel]['sha256'] and p.stat().st_size==lock['files'][rel]['bytes'],'Pinned pipeline input changed: '+rel)
            loaded[spec['id']]={'worker':worker,'metadata':json.loads(meta_path.read_text(encoding='utf-8')),'base':json.loads(base_path.read_text(encoding='utf-8')),'worker_sha':sha(worker)}
        dump(out/'pipeline_runtime.json',lock); check('ACCEPTED_STAGE_SOURCE_PINS',True)
        env=os.environ.copy(); env.update({'CUDA_VISIBLE_DEVICES':'','PYTHONDONTWRITEBYTECODE':'1','OPENBLAS_NUM_THREADS':'1','OMP_NUM_THREADS':'1','SPARK_LOCAL_IP':'127.0.0.1','PYSPARK_PYTHON':sys.executable,'TZ':'UTC'})
        deadline=started+config['wall_limit_seconds']-120
        chain_start=time.perf_counter()
        for spec in STAGES:
            item=loaded[spec['id']]; cfg=stage_config(item['base'],spec['id'],config,work,prior)
            name=spec['prefix']+run_stamp; launch=work/(name+'_LAUNCH'); launch.mkdir(exist_ok=False)
            dump(launch/'config.json',cfg)
            metadata_path=root/'registry'/spec['metadata']
            command=[sys.executable,'-u','-B',str(item['worker']),str(launch/'config.json'),str(metadata_path),str(work/name)]
            print('START_STAGE',spec['id'],'new output',work/name,flush=True)
            code,wall=run_stage(command,env,out/(spec['id']+'_subprocess.log'),spec['id'],deadline)
            evidence=work/(name+'_EVIDENCE.zip')
            if evidence.is_file():
                shutil.copyfile(evidence,out/(spec['id']+'_EVIDENCE.zip'))
            check('PROCESS_'+spec['id'],code==0,{'return_code':code,'subprocess_wall_seconds':wall})
            stage_summary,digest,payload_count=verify_stage(evidence,spec,item['worker_sha'],item['metadata'],name)
            data=Path(stage_summary[spec['output_key']]); require(data.resolve().is_relative_to(work.resolve()),'Stage output escapes current chain')
            require(data.is_dir(),'Generated stage data missing')
            marker=json.loads((data/'_PIPELINE_SUCCESS.json').read_text(encoding='utf-8'))
            require(marker['status']==spec['marker'] and marker['evidence_run']==name,'Stage data marker mismatch')
            if spec['id']=='03B':
                require(stage_summary['source_03a_run_id']==prior['03A']['run_id'],'Gold did not use current03A')
            if spec['id']=='04B':
                require(stage_summary['source_03b_run_id']==prior['03B']['run_id'],'Cache did not use current03B')
                require(stage_summary['exact_arrays_matched']==12,'Missing cache parity')
            prior[spec['id']]={'run_id':name,'data_path':str(data),'evidence_zip':str(evidence)}
            record={'stage':spec['id'],'status':stage_summary['status'],'run_id':name,'source_worker_sha256':item['worker_sha'],'evidence_sha256':digest,'payload_files_verified':payload_count,'subprocess_wall_seconds':wall,'stage_build_component_seconds':stage_summary[spec['build_time']],'data_path':str(data),'summary':stage_summary}
            records.append(record); dump(out/(spec['id']+'_summary.json'),stage_summary); dump(out/'stage_results.json',records)
            check('VERIFIED_'+spec['id'],True,{'run_id':name,'data_path':str(data)})
        chain_wall=time.perf_counter()-chain_start
        components=sum(r['stage_build_component_seconds'] for r in records)
        check('SAME_RUN_CHAIN_COMPLETE',len(records)==3 and components<chain_wall)
        summary.update(status='PASS_05C_VERIFIED_RAW_TO_CACHE_CHAIN',verified_raw_to_cache_wall_seconds=chain_wall,sum_same_run_build_components_seconds=components,other_validation_orchestration_seconds=chain_wall-components,stages_completed=3,stage_data=prior,generated_cache_path=prior['04B']['data_path'],cache_key_sha256=records[-1]['summary']['key_sha256'],cache_arrays_exact=records[-1]['summary']['exact_arrays_matched'],data_artifacts_root=str(work),timing_definition='Wall clock around sequential03A→03B→04B subprocesses plus interstage proof checks and stage ZIP copies. Includes validation/canonical comparison; excludes environment setup/preflight and final combined packaging.')
    except Exception as e:
        summary.update(status='BLOCKED_05C',error=repr(e),stages_completed=len(records),data_artifacts_root=str(work))
        if chain_start is not None:
            summary['partial_chain_elapsed_seconds']=time.perf_counter()-chain_start
        checks.append({'check':'RUN_EXCEPTION','status':'FAIL','detail':repr(e)})
        (out/'error_traceback.txt').write_text(traceback.format_exc(),encoding='utf-8'); print(traceback.format_exc(),flush=True)
    finally:
        dump(out/'stage_results.json',records); dump(out/'checklist.json',checks)
        summary['elapsed_before_combined_packaging_seconds']=time.perf_counter()-started
        summary['checks']={s:sum(c['status']==s for c in checks) for s in ['PASS','FAIL']}
        dump(out/'summary.json',summary)
        files=sorted(p for p in out.rglob('*') if p.is_file() and p.name!='MANIFEST.json')
        dump(out/'MANIFEST.json',{'files':[{'path':p.relative_to(out).as_posix(),'bytes':p.stat().st_size,'sha256':sha(p)} for p in files],'self_hash_excluded':True,'large_data_excluded':True})
        archive=out.parent/(out.name+'_EVIDENCE.zip')
        with zipfile.ZipFile(archive,'w',zipfile.ZIP_DEFLATED) as z:
            for p in files+[out/'MANIFEST.json']:
                z.write(p,out.name+'/'+p.relative_to(out).as_posix())
        print('STATUS:',summary['status'],'\nSEND ZIP:',archive,'\nSHA256:',sha(archive),'\nKEEP LARGE DATA:',work,flush=True)
    return summary

if __name__=='__main__':
    config=json.loads(Path(sys.argv[1]).read_text(encoding='utf-8'))
    result=main(config,sys.argv[2],sys.argv[3]); sys.exit(0 if result['status'].startswith('PASS') else 2)
