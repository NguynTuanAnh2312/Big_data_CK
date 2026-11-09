"""09B: isolated CPU dependency installation and replay of accepted09A demo.

Only stdlib is imported in the controller. Native installation runs on Kaggle.
"""
from pathlib import Path
from datetime import datetime,timezone
import csv,hashlib,json,os,sys,subprocess,time,traceback,zipfile

SOURCE_SHA='cc0562ec9ef95c641e92b53f779e16740e8c6a5d8229b6c49ee9346089adf5c7'
SOURCE_NAME='PIPELINE_09A_HISTORY_DEMO_20261028T030951_622445Z_EVIDENCE.zip'
MANIFEST_SHA='9aca4058650c63fdb8a1e415ad16cdf3ff6f11967a9fc0fc5131b89868cf2401'

def sha(path):
    h=hashlib.sha256()
    with Path(path).open('rb') as f:
        for b in iter(lambda:f.read(8*1024*1024),b''):h.update(b)
    return h.hexdigest()

def dump(path,obj):Path(path).write_text(json.dumps(obj,ensure_ascii=False,indent=2,allow_nan=False),encoding='utf-8')

PROBE='''import json,sys,site,csv
from pathlib import Path
import numpy as np,pandas as pd,torch
from history_features import features_from_history,parse_request
from inference_benchmark import make_model,predict_numpy
root=Path(__file__).resolve().parent
prefix=Path(sys.prefix).resolve()
assert sys.prefix!=sys.base_prefix and site.ENABLE_USER_SITE is False
assert np.__version__=='2.1.3' and pd.__version__=='2.3.3' and str(torch.__version__)=='2.11.0+cpu'
assert torch.version.cuda is None
origins={k:str(Path(m.__file__).resolve()) for k,m in [('numpy',np),('pandas',pd),('torch',torch)]}
assert all(Path(x).is_relative_to(prefix) for x in origins.values())
torch.set_num_threads(4);torch.set_num_interop_threads(1)
state=torch.load(root/'model.pt',map_location='cpu',weights_only=True)
assert state['variant']=='SN' and state['seed']==42 and state['hidden_size']==64
model=make_model(64);model.load_state_dict(state['model_state'],strict=True)
with np.load(root/'history_feature_fixture.npz',allow_pickle=False) as f:
 h,features=features_from_history(f['history336'],f['target_seconds'])
 assert np.array_equal(h.astype(np.float32),f['history48']) and np.array_equal(features.astype(np.float32),f['features14'])
p=predict_numpy(model,h,features,state['scaler'],True,'cpu',batch=128)
with (root/'history_predictions.csv').open(encoding='utf-8-sig',newline='') as f:
 expected=np.array([float(r['prediction_kwh_per_30min']) for r in csv.DictReader(f) if r['model']=='LSTM_SN'])
assert len(p)==len(expected)==16 and np.allclose(p,expected,atol=1e-5,rtol=1e-4)
request=json.loads((root/'request_example.json').read_text(encoding='utf-8'))
rejections=[]
for name,mutate in [('length',lambda x:x['history_kwh'].pop()),('negative',lambda x:x['history_kwh'].__setitem__(0,-1)),('time_gap',lambda x:x['history_timestamps'].__setitem__(1,x['history_timestamps'][0])),('future_target',lambda x:x.__setitem__('target_timestamp',x['history_timestamps'][-1])),('timezone',lambda x:x.__setitem__('target_timestamp','2013-07-01T00:00:00'))]:
 bad=json.loads(json.dumps(request));mutate(bad);path=root/'invalid_request.json';path.write_text(json.dumps(bad))
 try:hh,tt,_=parse_request(path);features_from_history(hh,tt);rejected=False
 except (ValueError,TypeError):rejected=True
 assert rejected,name
 rejections.append(name)
path.unlink()
print(json.dumps({'status':'PASS_ISOLATED_CPU_DEMO','prefix':sys.prefix,'base_prefix':sys.base_prefix,'user_site_enabled':site.ENABLE_USER_SITE,'module_origins':origins,'numpy':np.__version__,'pandas':pd.__version__,'torch':str(torch.__version__),'cuda_build':torch.version.cuda,'rows':16,'feature_max_abs_error':0.,'prediction_max_abs_error':float(abs(p-expected).max()),'invalid_cases_rejected':rejections}))
'''


def run(config):
    started=time.perf_counter();rid='PIPELINE_09B_CLEAN_CPU_'+datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%S_%fZ')
    out=Path(config['output_root'])/rid;out.mkdir(parents=True,exist_ok=False)
    checks=[];summary={'status':'RUNNING','controller_revision':'SEPARATE_STDERR_V3','startup_diagnostics':[],'training_performed':False,'test_or_portugal_read':False,
      'limits':['New Python venv with system_site_packages=False on the same Kaggle host/OS; not a new machine or full-project clean rebuild.',
                'Only the SNH64seed42 development demo is in scope. Installation and replay are accepted only after PASS. No final-model or untouched-test claim.',
                'Requires Internet to install packages from PyPI and the official PyTorch CPU index.',
                'Top-level package versions pinned; full installed transitive versions and pip install reports saved for review.',
                'Source clock/DST, original-source coverage, literature audit and final evaluation remain open.']}
    def check(name,ok,detail=''):
        r={'check':name,'status':'PASS' if ok else 'FAIL','detail':str(detail)};checks.append(r);print(r,flush=True)
        if not ok:raise ValueError(name+': '+str(detail))
    env=dict(os.environ)
    for key in ['PYTHONPATH','PYTHONHOME','PYTHONUSERBASE','VIRTUAL_ENV']:env.pop(key,None)
    env.update(PYTHONNOUSERSITE='1',CUDA_VISIBLE_DEVICES='',OMP_NUM_THREADS='4',MKL_NUM_THREADS='4',OPENBLAS_NUM_THREADS='4',NUMEXPR_NUM_THREADS='4',PIP_DISABLE_PIP_VERSION_CHECK='1')
    def command(name,args,cwd=None,timeout=1200):
        print('RUN',name,flush=True);t=time.perf_counter()
        with (out/(name+'.log')).open('w',encoding='utf-8') as log, (out/(name+'.stderr.log')).open('w',encoding='utf-8') as err:
            process=subprocess.run(args,stdout=log,stderr=err,env=env,cwd=cwd,timeout=timeout,text=True)
        value=(out/(name+'.log')).read_text(encoding='utf-8',errors='replace')
        diagnostic=(out/(name+'.stderr.log')).read_text(encoding='utf-8',errors='replace')
        if diagnostic:
            print(diagnostic[-2500:],flush=True)
            if 'Error in sitecustomize' in diagnostic:
                summary['startup_diagnostics'].append({'stage':name,'stderr_file':name+'.stderr.log','detail':'Interpreter sitecustomize exception; retained, not hidden. Model dependency isolation is checked separately.'})
        print(value[-2500:],flush=True)
        check(name,process.returncode==0,{'exit':process.returncode,'seconds':time.perf_counter()-t})
        return value
    try:
        check('CONFIG',config['internet_install'] is True)
        explicit=config.get('source_zip','')
        choices=[Path(explicit)] if explicit else list(Path('/kaggle/input').rglob(SOURCE_NAME))
        if not choices:
            choices=[x.parent for x in Path('/kaggle/input').rglob('MANIFEST.json') if x.is_file() and sha(x)==MANIFEST_SHA]
        check('ONE_SOURCE',len(choices)==1,'Add dataset from09A EVIDENCE; ZIP and extracted directory are supported.')
        source=choices[0]
        bundle=out/'demo_bundle';bundle.mkdir()
        if source.is_file():
            check('SOURCE_SHA',sha(source)==SOURCE_SHA)
            with zipfile.ZipFile(source) as z:
                check('SOURCE_CRC',z.testzip() is None)
                mn=next(n for n in z.namelist() if n.endswith('/MANIFEST.json'));prefix=mn[:-len('MANIFEST.json')]
                mb=z.read(mn);manifest=json.loads(mb)
                verified={r['path']:z.read(prefix+r['path']) for r in manifest['files']}
        else:
            mb=(source/'MANIFEST.json').read_bytes();manifest=json.loads(mb);verified={}
            for record in manifest['files']:
                path=(source/record['path']).resolve();check('SOURCE_PATH_'+record['path'],path.is_relative_to(source.resolve()))
                verified[record['path']]=path.read_bytes()
        check('SOURCE_MANIFEST_SHA',hashlib.sha256(mb).hexdigest()==MANIFEST_SHA)
        for record in manifest['files']:
            b=verified[record['path']];check('PAYLOAD_'+record['path'],len(b)==record['bytes'] and hashlib.sha256(b).hexdigest()==record['sha256'])
        for name,b in verified.items():
            if name.startswith('demo_bundle/'):
                relative=Path(name).relative_to('demo_bundle');check('FLAT_BUNDLE_'+str(relative),len(relative.parts)==1)
                (bundle/relative).write_bytes(b)
        for name in ['history_feature_fixture.npz','history_predictions.csv']:(bundle/name).write_bytes(verified[name])
        (bundle/'probe_isolation.py').write_text(PROBE,encoding='utf-8')
        dump(out/'config.json',config);dump(out/'source.json',{'zip':source.name,'sha256':SOURCE_SHA})
        venv_dir=out/'venv'
        # Kaggle's interpreter may fail while venv invokes ensurepip. Create the
        # isolated interpreter first, then use pip's documented --python bootstrap.
        command('create_venv',[sys.executable,'-m','venv','--without-pip',str(venv_dir)])
        python=venv_dir/('Scripts/python.exe' if os.name=='nt' else 'bin/python')
        cfg=(venv_dir/'pyvenv.cfg').read_text(encoding='utf-8').lower()
        check('NO_SYSTEM_SITE_PACKAGES','include-system-site-packages = false' in cfg)
        isolation=command('empty_venv_probe',[str(python),'-c',
            "import sys,site,json,importlib.util; print(json.dumps({'prefix':sys.prefix,'base_prefix':sys.base_prefix,'user_site':site.ENABLE_USER_SITE,'numpy_present':importlib.util.find_spec('numpy') is not None,'pandas_present':importlib.util.find_spec('pandas') is not None,'torch_present':importlib.util.find_spec('torch') is not None}))"])
        before=json.loads(isolation.strip().splitlines()[-1])
        check('EMPTY_ENV_ISOLATION',before['prefix']!=before['base_prefix'] and before['user_site'] is False
              and not any(before[k] for k in ['numpy_present','pandas_present','torch_present']))
        command('bootstrap_pip',[sys.executable,'-m','pip','--isolated','--python',str(python),
            'install','--no-cache-dir','--index-url','https://pypi.org/simple','--report',str(out/'bootstrap_pip.json'),'pip'])
        pip_probe=command('target_pip_origin',[str(python),'-c',
            "import pip,sys,json; from pathlib import Path; assert Path(pip.__file__).resolve().is_relative_to(Path(sys.prefix).resolve()); print(json.dumps({'version':pip.__version__,'origin':pip.__file__}))"])
        dump(out/'bootstrap_environment.json',{'before_install':before,'target_pip':json.loads(pip_probe.strip().splitlines()[-1]),
             'method':'venv --without-pip; host pip --python target installs pip inside target; later installs use target pip'})
        # Separate indexes avoid installing a CUDA distribution from PyPI.
        command('install_numpy_pandas',[str(python),'-m','pip','--isolated','install','--no-cache-dir','--index-url','https://pypi.org/simple','--report',str(out/'install_numpy_pandas.json'),'numpy==2.1.3','pandas==2.3.3'])
        command('install_torch_cpu',[str(python),'-m','pip','--isolated','install','--no-cache-dir','--index-url','https://download.pytorch.org/whl/cpu','--report',str(out/'install_torch_cpu.json'),'torch==2.11.0+cpu'])
        command('pip_check',[str(python),'-m','pip','check'])
        frozen=command('pip_freeze',[str(python),'-m','pip','freeze','--all'])
        (out/'installed_requirements.txt').write_text(frozen,encoding='utf-8')
        probe=command('isolated_probe',[str(python),str(bundle/'probe_isolation.py')],cwd=bundle,timeout=180)
        result=json.loads(probe.strip().splitlines()[-1]);check('ISOLATED_REPLAY',result['status']=='PASS_ISOLATED_CPU_DEMO')
        dump(out/'isolation_result.json',result)
        cli=command('isolated_cli',[str(python),str(bundle/'predict_history.py'),'--input',str(bundle/'request_example.json')],cwd=bundle,timeout=180)
        predicted=json.loads(cli.strip().splitlines()[-1]);expected=json.loads(verified['cli_output.json'])
        check('CLI_PARITY',abs(predicted['prediction_kwh_per_30_min']-expected['prediction_kwh_per_30_min'])<=1e-5+1e-4*abs(expected['prediction_kwh_per_30_min']))
        dump(out/'cli_output.json',predicted)
        summary.update(status='PASS_09B_ISOLATED_CPU_DEMO',isolation_result=result)
        if summary['startup_diagnostics']:
            summary['status']='PASS_09B_ISOLATED_CPU_DEMO_WITH_STARTUP_WARNING'
    except Exception as error:
        summary.update(status='BLOCKED_09B',error=repr(error));(out/'traceback.txt').write_text(traceback.format_exc(),encoding='utf-8');print(traceback.format_exc(),flush=True)
    finally:
        summary['elapsed_seconds_before_packaging']=time.perf_counter()-started
        summary['checks']={s:sum(x['status']==s for x in checks) for s in ['PASS','FAIL']}
        dump(out/'summary.json',summary);(out/'clean_demo.py').write_bytes(Path(__file__).read_bytes())
        with (out/'checklist.csv').open('w',newline='',encoding='utf-8-sig') as f:
            w=csv.DictWriter(f,fieldnames=['check','status','detail']);w.writeheader();w.writerows(checks)
        # Evidence excludes the installed venv and bytecode; retained locally for inspection.
        files=[{'path':p.relative_to(out).as_posix(),'bytes':p.stat().st_size,'sha256':sha(p)} for p in sorted(out.rglob('*')) if p.is_file() and 'venv' not in p.relative_to(out).parts and '__pycache__' not in p.parts]
        dump(out/'MANIFEST.json',{'files':files,'self_hash_excluded':True,'venv_excluded':True})
        archive=out.parent/(rid+'_EVIDENCE.zip')
        with zipfile.ZipFile(archive,'w',zipfile.ZIP_DEFLATED) as z:
            for row in files+[{'path':'MANIFEST.json'}]:z.write(out/row['path'],rid+'/'+row['path'])
        print('STATUS:',summary['status'],'\nSEND ZIP:',archive,'\nSHA256:',sha(archive),flush=True)
    return summary

if __name__=='__main__':
    result=run(json.loads(Path(sys.argv[1]).read_text(encoding='utf-8')))
    sys.exit(0 if result['status'].startswith('PASS') else 2)
