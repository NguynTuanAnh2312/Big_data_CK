"""Verify portableSNdevelopmentdemo; no fit or forecast-accuracy evaluation."""
from pathlib import Path
import json,hashlib,sys,subprocess,tempfile,os,platform

def digest(p):return hashlib.sha256(p.read_bytes()).hexdigest()
def run(output):
    root=Path(__file__).resolve().parent;checks=[]
    def check(name,ok,detail=''):
        checks.append({'check':name,'status':'PASS' if ok else 'FAIL','detail':str(detail)})
        if not ok:raise ValueError(name+': '+str(detail))
    result={'status':'RUNNING','training_performed':False,'new_accuracy_evaluation':False,'checks':checks}
    try:
        manifest=json.loads((root/'MANIFEST.json').read_text())
        for a in manifest['files']:
            q=(root/a['path']).resolve();check('HASH_'+a['path'],q.is_relative_to(root) and q.is_file() and q.stat().st_size==a['bytes'] and digest(q)==a['sha256'])
        import numpy as np,pandas as pd,torch
        from history_features import parse_request,features_from_history
        from inference_benchmark import make_model,predict_numpy
        torch.set_num_threads(4);torch.set_num_interop_threads(1)
        result['environment']={'python':sys.version,'platform':platform.platform(),'numpy':np.__version__,'pandas':pd.__version__,'torch':str(torch.__version__),'cuda_build':torch.version.cuda,'used_device':'cpu'}
        state=torch.load(root/'model.pt',map_location='cpu',weights_only=True);check('MODEL_IDENTITY',state['variant']=='SN' and state['seed']==42 and state['hidden_size']==64)
        check('SCALER',state['scaler']==json.loads((root/'train_only_scaler.json').read_text()))
        model=make_model(64);model.load_state_dict(state['model_state'],strict=True)
        with np.load(root/'accepted_model_fixture.npz',allow_pickle=False) as a:
            p=predict_numpy(model,a['history'],a['features'],state['scaler'],True,'cpu');expected=a['cpu_prediction']
        check('ACCEPTED1024_REPLAY',np.allclose(p,expected,atol=1e-5,rtol=1e-4),float(abs(p-expected).max()))
        with np.load(root/'history_release_fixture.npz',allow_pickle=False) as a:
            h,f=features_from_history(a['history336'],a['target_seconds']);check('HISTORY48_PARITY',np.array_equal(h.astype('float32'),a['history48']));check('FEATURE14_PARITY',np.array_equal(f.astype('float32'),a['features14']));reference=a['independent_numpy_prediction'].copy()
        p=predict_numpy(model,h,f,state['scaler'],True,'cpu');check('HISTORY64_NUMPY_REFERENCE',len(p)==64 and np.allclose(p,reference,atol=1e-5,rtol=1e-4),float(abs(p-reference).max()))
        history,seconds,stamp=parse_request(root/'request_example.json');rh,rf=features_from_history(history,seconds);check('REQUEST_FIXTURE',np.array_equal(rh,h[:1]) and np.array_equal(rf,f[:1]))
        env=os.environ.copy();env['CUDA_VISIBLE_DEVICES']='';proc=subprocess.run([sys.executable,str(root/'predict_history.py'),'--input',str(root/'request_example.json')],capture_output=True,text=True,env=env,timeout=120)
        result['cli_stdout']=proc.stdout;result['cli_stderr']=proc.stderr;check('CLI_EXIT',proc.returncode==0,proc.returncode);cli=json.loads(proc.stdout.strip());check('CLI_BATCH_PARITY',np.isclose(cli['prediction_kwh_per_30_min'],float(p[0]),atol=1e-5,rtol=1e-4));check('CLI_TARGET',cli['target_timestamp']==stamp)
        req=json.loads((root/'request_example.json').read_text())
        with tempfile.TemporaryDirectory() as td:
            for name,change in [('length',lambda x:x['history_kwh'].pop()),('negative',lambda x:x['history_kwh'].__setitem__(0,-1)),('gap',lambda x:x['history_timestamps'].__setitem__(1,x['history_timestamps'][0])),('target',lambda x:x.__setitem__('target_timestamp',x['history_timestamps'][-1])),('timezone',lambda x:x.__setitem__('target_timestamp','2013-06-24T17:30:00'))]:
                bad=json.loads(json.dumps(req));change(bad);q=Path(td)/'request.json';q.write_text(json.dumps(bad));rejected=False
                try:hh,tt,_=parse_request(q);features_from_history(hh,tt)
                except (ValueError,TypeError):rejected=True
                check('INVALID_'+name,rejected)
        result['status']='PASS_PORTABLE_CPU_CANDIDATE';result['rows_replayed']=1088;result['limits']=['Existing package environment; not a freshvenv/OS installation','1024acceptedfixture plus64historyreference checks; not new accuracy results','CPU executed; installedTorch may includeCUDA libraries','License/publicredistribution and presentationmachine verification remain open']
    except Exception as e:
        import traceback;result.update(status='BLOCKED_PORTABLE_CPU_CANDIDATE',error=repr(e),traceback=traceback.format_exc())
    result['check_counts']={s:sum(x['status']==s for x in checks) for s in ['PASS','FAIL']};Path(output).write_text(json.dumps(result,ensure_ascii=False,indent=2));print(json.dumps(result,ensure_ascii=False,indent=2));return result
if __name__=='__main__':
    r=run(sys.argv[1] if len(sys.argv)>1 else 'release_verification.json');sys.exit(0 if r['status'].startswith('PASS') else 2)
