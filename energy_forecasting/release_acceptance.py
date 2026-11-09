"""10B: unpack pinned internalCPUcandidate and verify in a fresh subprocess."""
from pathlib import Path
from datetime import datetime,timezone
import os,json,hashlib,zipfile,sys,subprocess,time,traceback

def sha(p):return hashlib.sha256(p.read_bytes()).hexdigest()
def dump(p,v):p.write_text(json.dumps(v,ensure_ascii=False,indent=2),encoding='utf-8')
def run(config,pins):
    rid='PIPELINE_10B_CPU_RELEASE_'+datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%S_%fZ');out=Path(config['output_root'])/rid;out.mkdir(parents=True,exist_ok=False);checks=[];source=None;start=time.perf_counter();result={'status':'RUNNING','training_performed':False,'new_accuracy_evaluation':False,'fresh_dependency_install':False}
    def check(n,ok):
        checks.append({'check':n,'status':'PASS' if ok else 'FAIL'});print(checks[-1],flush=True)
        if not ok:raise ValueError(n)
    try:
        base=Path(config.get('input_root') or '/kaggle/input');candidates=[];seen=set();visible=[]
        if base.is_file():candidates=[base]
        else:
            for folder,dirs,files in os.walk(base,followlinks=True):
                resolved=os.path.realpath(folder)
                if resolved in seen:dirs[:]=[];continue
                seen.add(resolved)
                for name in files:
                    q=Path(folder)/name
                    if len(visible)<100:visible.append(str(q))
                    if name.lower().endswith('.zip') or name=='MANIFEST.json':candidates.append(q)
        matches=[]
        for q in candidates:
            if q.suffix.lower()=='.zip' and sha(q)==pins['sha256']:matches.append(('zip',q))
            elif q.name=='MANIFEST.json' and sha(q)==pins['manifest_sha256']:matches.append(('dir',q))
        dump(out/'source_discovery.json',{'matches':[(k,str(q)) for k,q in matches],'visible_files_first100':visible});check('SOURCE_FOUND',bool(matches));kind,path=sorted(matches,key=lambda x:(x[0]!='dir',str(x[1])))[0]
        if kind=='zip':
            source=zipfile.ZipFile(path);check('SOURCE_CRC',source.testzip() is None);names=[n for n in source.namelist() if n.endswith('/MANIFEST.json')];check('ONE_MANIFEST',len(names)==1);prefix=names[0][:-len('MANIFEST.json')];read=lambda n:source.read(prefix+n)
        else:read=lambda n:(path.parent/n).read_bytes()
        manifest_bytes=read('MANIFEST.json');check('MANIFEST_PIN',hashlib.sha256(manifest_bytes).hexdigest()==pins['manifest_sha256']);manifest=json.loads(manifest_bytes);bundle=out/'demo_bundle';bundle.mkdir()
        for a in manifest['files']:
            check('FLAT_'+a['path'],Path(a['path']).name==a['path']);b=read(a['path']);check('PAYLOAD_'+a['path'],len(b)==a['bytes'] and hashlib.sha256(b).hexdigest()==a['sha256']);(bundle/a['path']).write_bytes(b)
        (bundle/'MANIFEST.json').write_bytes(manifest_bytes)
        env=os.environ.copy();env['CUDA_VISIBLE_DEVICES']='';env['PYTHONUNBUFFERED']='1'
        for key in ['OMP_NUM_THREADS','MKL_NUM_THREADS','OPENBLAS_NUM_THREADS','NUMEXPR_NUM_THREADS']:env[key]='4'
        with (out/'verify_stdout.log').open('w',encoding='utf-8') as stdout,(out/'verify_stderr.log').open('w',encoding='utf-8') as stderr:
            process=subprocess.run([sys.executable,str(bundle/'verify_release.py'),str(out/'release_verification.json')],cwd=bundle,env=env,stdout=stdout,stderr=stderr,timeout=600)
        print((out/'verify_stdout.log').read_text(encoding='utf-8')[-4000:],flush=True);diagnostic=(out/'verify_stderr.log').read_text(encoding='utf-8');print(diagnostic[-2000:],flush=True)
        check('VERIFIER_EXIT',process.returncode==0);verification=json.loads((out/'release_verification.json').read_text());check('VERIFIER_PASS',verification['status']=='PASS_PORTABLE_CPU_CANDIDATE')
        result.update(status='PASS_10B_PORTABLE_CPU_CANDIDATE',bundle_path=str(bundle),verification=verification,source_sha256=pins['sha256'],startup_stderr_present=bool(diagnostic),limits=['Internalcandidate;licenseandpublicrelease notaccepted','Existingpackageenvironment;notfreshvenv/OS','PresentationmachineandWindowsnotverified','No modelretuning;SNfixedfromdevelopment'])
    except Exception as e:result.update(status='BLOCKED_10B',error=repr(e));(out/'traceback.txt').write_text(traceback.format_exc());print(traceback.format_exc(),flush=True)
    finally:
        if source:source.close()
        result['elapsed_seconds']=time.perf_counter()-start;result['checks']={s:sum(x['status']==s for x in checks) for s in ['PASS','FAIL']};dump(out/'checklist.json',checks);dump(out/'summary.json',result);(out/'release_acceptance.py').write_bytes(Path(__file__).read_bytes());dump(out/'source_pins.json',pins)
        dump(out/'MANIFEST.json',{'files':[{'path':q.name,'bytes':q.stat().st_size,'sha256':sha(q)} for q in sorted(out.iterdir()) if q.is_file()],'self_hash_excluded':True});archive=out.parent/(rid+'_EVIDENCE.zip')
        with zipfile.ZipFile(archive,'w',zipfile.ZIP_DEFLATED) as z:
            for q in sorted(out.iterdir()):
                if q.is_file():z.write(q,rid+'/'+q.name)
        print('STATUS:',result['status'],'\nSEND ZIP:',archive,'\nSHA256:',sha(archive),flush=True)
    return result
if __name__=='__main__':
    r=run(json.loads(Path(sys.argv[1]).read_text()),json.loads(Path(sys.argv[2]).read_text()));sys.exit(0 if r['status'].startswith('PASS') else 2)
