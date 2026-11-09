"""Presentation-machine check. Run with Python3.12 or3.13; installs into its own new venv."""
from pathlib import Path
from datetime import datetime,timezone
import sys,os,json,hashlib,subprocess,time,zipfile,traceback,venv,struct,platform

PACK_SHA='9764899799039a3da18e3013a8052fd1db553d9a278645ca53793a93df9e5f16'
def sha(p):return hashlib.sha256(p.read_bytes()).hexdigest()
def run():
    project=Path(__file__).resolve().parents[1];rid='PRESENTATION_CPU_'+datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%S_%fZ');out=project/'.local'/rid;out.mkdir(parents=True,exist_ok=False);result={'status':'RUNNING','training_performed':False,'checks':[]};start=time.perf_counter()
    env=os.environ.copy()
    for key in ['PYTHONPATH','PYTHONHOME','PYTHONUSERBASE','VIRTUAL_ENV']:env.pop(key,None)
    env.update(PYTHONNOUSERSITE='1',CUDA_VISIBLE_DEVICES='',OMP_NUM_THREADS='4',MKL_NUM_THREADS='4',OPENBLAS_NUM_THREADS='4',NUMEXPR_NUM_THREADS='4')
    def check(name,ok):
        result['checks'].append({'check':name,'status':'PASS' if ok else 'FAIL'})
        if not ok:raise ValueError(name)
    def command(name,args,timeout=1800):
        print('RUN',name,flush=True)
        with (out/(name+'.stdout.log')).open('w',encoding='utf-8') as stdout,(out/(name+'.stderr.log')).open('w',encoding='utf-8') as stderr:p=subprocess.run(args,env=env,stdout=stdout,stderr=stderr,timeout=timeout,text=True)
        check(name,p.returncode==0)
    try:
        check('PYTHON312_OR313_64BIT',sys.version_info[:2] in [(3,12),(3,13)] and struct.calcsize('P')==8)
        archive=project/'ENERGY_CPU_DEMO_CANDIDATE.zip';check('CANDIDATE_HASH',archive.is_file() and sha(archive)==PACK_SHA)
        bundle=out/'demo_bundle';bundle.mkdir()
        with zipfile.ZipFile(archive) as z:
            check('ZIP_CRC',z.testzip() is None);prefix='ENERGY_CPU_DEMO_CANDIDATE/';mb=z.read(prefix+'MANIFEST.json');manifest=json.loads(mb)
            for a in manifest['files']:
                check('FLAT_'+a['path'],Path(a['path']).name==a['path']);b=z.read(prefix+a['path']);check('HASH_'+a['path'],hashlib.sha256(b).hexdigest()==a['sha256']);(bundle/a['path']).write_bytes(b)
            (bundle/'MANIFEST.json').write_bytes(mb)
        target=out/'venv';venv.EnvBuilder(with_pip=False,system_site_packages=False).create(target);python=target/('Scripts/python.exe' if os.name=='nt' else 'bin/python')
        command('bootstrap_pip',[sys.executable,'-m','pip','--python',str(python),'install','pip==25.0.1'])
        command('install_numeric',[str(python),'-m','pip','install','numpy==2.1.3','pandas==2.3.3'])
        command('install_torch_cpu',[str(python),'-m','pip','install','torch==2.11.0+cpu','--index-url','https://download.pytorch.org/whl/cpu'])
        command('pip_check',[str(python),'-m','pip','check']);command('pip_freeze',[str(python),'-m','pip','freeze','--all'])
        probe="import sys,site,json,numpy,pandas,torch;from pathlib import Path;p=Path(sys.prefix).resolve();mods=[numpy,pandas,torch];assert sys.prefix!=sys.base_prefix and site.ENABLE_USER_SITE is False;assert all(Path(m.__file__).resolve().is_relative_to(p) for m in mods);assert torch.version.cuda is None;print(json.dumps({'prefix':sys.prefix,'origins':[m.__file__ for m in mods],'versions':[m.__version__ for m in mods]}))"
        command('dependency_isolation',[str(python),'-c',probe]);command('verify_candidate',[str(python),str(bundle/'verify_release.py'),str(out/'release_verification.json')],600)
        verification=json.loads((out/'release_verification.json').read_text());check('VERIFIER_PASS',verification['status']=='PASS_PORTABLE_CPU_CANDIDATE')
        result.update(status='PASS_PRESENTATION_MACHINE_CPU',verification=verification,environment={'python':sys.version,'platform':platform.platform()},limits=['One actual machine and fresh venv;not entireRAW-to-training rebuild','Internet usedfor installation;modelinference isCPU','No new forecastaccuracy or modelselection','Redistributionlicense review remains separate'])
    except Exception as e:result.update(status='BLOCKED_PRESENTATION_MACHINE_CPU',error=repr(e));(out/'traceback.txt').write_text(traceback.format_exc(),encoding='utf-8');print(traceback.format_exc())
    finally:
        result['elapsed_seconds']=time.perf_counter()-start;(out/'summary.json').write_text(json.dumps(result,ensure_ascii=False,indent=2),encoding='utf-8');(out/'presentation_check.py').write_bytes(Path(__file__).read_bytes())
        payload=[{'path':q.name,'bytes':q.stat().st_size,'sha256':sha(q)} for q in sorted(out.iterdir()) if q.is_file()];(out/'MANIFEST.json').write_text(json.dumps({'files':payload},indent=2));archive=out.parent/(rid+'_EVIDENCE.zip')
        with zipfile.ZipFile(archive,'w',zipfile.ZIP_DEFLATED) as z:
            for q in sorted(out.iterdir()):
                if q.is_file():z.write(q,rid+'/'+q.name)
        print('STATUS:',result['status'],'\nSEND ZIP:',archive,'\nThe privatevenv isretainedat:',out/'venv',flush=True)
    return result
if __name__=='__main__':
    result=run();sys.exit(0 if result['status'].startswith('PASS') else 2)
