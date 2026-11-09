"""10A report evidence pack: re-audit08B predictions and export tables/figures.
Historical tables are pinned accepted metadata, not newly executed experiments.
"""
from pathlib import Path
from datetime import datetime,timezone
import json,hashlib,zipfile,io,csv,sys,time,traceback
import numpy as np

def sha(b):return hashlib.sha256(b).hexdigest()
def dump(p,v):p.write_text(json.dumps(v,ensure_ascii=False,indent=2,allow_nan=False),encoding='utf-8')
def csvout(p,rows):
    with p.open('w',encoding='utf-8-sig',newline='') as f:
        w=csv.DictWriter(f,fieldnames=list(rows[0]));w.writeheader();w.writerows(rows)
def canonical(v):return sha(json.dumps(v,ensure_ascii=False,sort_keys=True,separators=(',',':')).encode())
def discover_source(config,meta,diagnostic_path):
    """Find exact pinned bytes through Kaggle mount aliases, renamed ZIPs or extraction."""
    import os
    preferred=config.get('input_root','').strip()
    base=Path(preferred) if preferred else Path(config.get('search_root','/kaggle/input'))
    candidates=[];seen=set();inventory=[];matches=[];errors=[]
    if base.is_file():candidates=[base]
    elif base.is_dir():
        # Kaggle input aliases may be directory symlinks. Resolve once to avoid loops.
        for folder,dirs,files in os.walk(base,followlinks=True):
            real=os.path.realpath(folder)
            if real in seen:dirs[:]=[];continue
            seen.add(real)
            for name in files:
                q=Path(folder)/name
                if len(inventory)<120:inventory.append(str(q))
                if name.lower().endswith('.zip') or ('manifest' in name.lower() and name.lower().endswith('.json')):candidates.append(q)
    for q in sorted(candidates,key=str):
        try:
            digest=sha(q.read_bytes())
            if q.suffix.lower()=='.zip' and digest==meta['source_zip_sha256']:matches.append(('zip',q))
            elif digest==meta['source_manifest_sha256']:matches.append(('dir',q))
        except (OSError,ValueError) as e:errors.append({'path':str(q),'error':repr(e)})
    diagnostic={'revision':'KAGGLE_ALIAS_AND_RENAMED_ZIP_V2','search_root':str(base),'exists':base.exists(),'candidate_files':len(candidates),'matched_sources':[{'kind':k,'path':str(q)} for k,q in matches],'visible_files_first120':inventory,'read_errors':errors}
    dump(diagnostic_path,diagnostic);print('INPUT_DISCOVERY:',json.dumps(diagnostic,ensure_ascii=False),flush=True)
    if not matches:raise ValueError('No exact08B evidence found. Add Input dataset containing original08B ZIP (any filename) or extracted08B files. Set CONFIG[input_root] to ZIP path or folder. See source_discovery.json for mounted paths. Do not use08A/modelpack/10AfailedZIP.')
    # All matches have the same pinned bytes. Prefer a folder, then stable path.
    matches.sort(key=lambda item:(item[0]!='dir',str(item[1])))
    return matches[0]

def run(config,meta):
    start=time.perf_counter();rid='PIPELINE_10A_REPORT_EVIDENCE_'+datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%S_%fZ');out=Path(config['output_root'])/rid;out.mkdir(parents=True,exist_ok=False);checks=[];source=None
    result={'status':'RUNNING','training_performed':False,'new_model_predictions_computed':False,'limits':['08B saved predictions are re-audited; no new inference or model selection.','Historical development/ablation/system tables are inherited from pinned accepted registry metadata, not rerun here.','Historical TEST was observed; retrospective temporal evaluation only.','Mean±sampleSD overseeds is not a confidence interval.','OriginalLSTM ranks lowerMAE on retrospectivecohort;SN chosenonvalidation remains fixeddemo.','No statistical significance claim for retrospective differences.','Sourceclock,license,literature,teamdata andfinalrelease remain separate.']}
    def check(n,ok):
        checks.append({'check':n,'status':'PASS' if ok else 'FAIL'});print(checks[-1],flush=True)
        if not ok:raise ValueError(n)
    try:
        check('PINNED_METADATA',canonical(meta['historical'])==meta['historical_sha256'])
        kind,path=discover_source(config,meta,out/'source_discovery.json')
        check('ONE_PINNED_08B_CONTENT',True)
        if kind=='zip':
            check('08B_ZIP_HASH',sha(path.read_bytes())==meta['source_zip_sha256']);source=zipfile.ZipFile(path);check('08B_CRC',source.testzip() is None)
            manifests=[n for n in source.namelist() if n.rsplit('/',1)[-1]=='MANIFEST.json' and sha(source.read(n))==meta['source_manifest_sha256']]
            check('ZIP_MANIFEST',len(manifests)==1);prefix=manifests[0][:-len('MANIFEST.json')];read=lambda n:source.read(prefix+n)
        else:read=lambda n:path.read_bytes() if n=='MANIFEST.json' else (path.parent/n).read_bytes()
        check('08B_MANIFEST',sha(read('MANIFEST.json'))==meta['source_manifest_sha256']);manifest=json.loads(read('MANIFEST.json'))
        for a in manifest['files']:check('PAYLOAD_'+a['path'],len(read(a['path']))==a['bytes'] and sha(read(a['path']))==a['sha256'])
        summary=json.loads(read('summary.json'));check('08B_PASS',summary['status']=='PASS_08B_RETROSPECTIVE_EVALUATION')
        check('POLICY',canonical(json.loads(read('evaluation_policy.json')))==meta['policy_sha256'])
        with np.load(io.BytesIO(read('cohort_keys_actual.npz')),allow_pickle=False) as a:y=a['actual'].astype('float64');r=a['rank'];t=a['timestamp_ns']
        keys=np.empty(len(y),dtype=[('rank','<i4'),('ts','<i8')]);keys['rank']=r;keys['ts']=t
        check('COHORT',len(y)==665196 and len(np.unique(r))==5198 and len(np.unique(keys))==len(y) and sha(keys.tobytes())==meta['key_sha256'])
        model_manifest=json.loads(read('input_manifest.json'));saved=list(csv.DictReader(io.StringIO(read('metrics_each_run.csv').decode('utf-8-sig'))));rows=[]
        for rec in model_manifest['models']:
            with np.load(io.BytesIO(read(rec['id']+'_predictions.npz')),allow_pickle=False) as a:p=a['prediction'].astype('float64')
            check('PRED_'+rec['id'],p.shape==y.shape and np.isfinite(p).all() and (p>=0).all());e=p-y
            row={'model':rec['id'],'group':rec['group'],'seed':rec.get('seed',''),'n':len(y),'MAE':float(np.abs(e).mean()),'RMSE':float(np.sqrt((e**2).mean())),'WAPE_percent':float(100*np.abs(e).sum()/np.abs(y).sum()),'bias':float(e.mean())};old=next(x for x in saved if x['model']==rec['id']);check('METRIC_'+rec['id'],all(abs(row[k]-float(old[k]))<1e-12 for k in ['MAE','RMSE','WAPE_percent','bias']));rows.append(row)
        csvout(out/'T01_retrospective_each_seed.csv',rows);aggregate=[]
        for group in dict.fromkeys(x['group'] for x in rows):
            selected=[x for x in rows if x['group']==group];a={'group':group,'runs':len(selected),'n':len(y)}
            for k in ['MAE','RMSE','WAPE_percent','bias']:
                v=np.array([x[k] for x in selected]);a[k+'_mean']=float(v.mean());a[k+'_sample_sd']=float(v.std(ddof=1)) if len(v)>1 else None
            aggregate.append(a)
        csvout(out/'T02_retrospective_mean_sampleSD.csv',aggregate)
        hist=meta['historical']
        for name,key in [('T03_development','development'),('T04_factorial_development','ablation'),('T05_spark_trials_summary','spark'),('T06_format_summary','format')]:csvout(out/(name+'.csv'),hist[key])
        csvout(out/'T07_sources.csv',hist['sources']);dump(out/'historical_metadata.json',hist);dump(out/'evaluation_policy.json',json.loads(read('evaluation_policy.json')))
        comparisons=[];dev={x['group']:x for x in hist['development']};test={x['group']:x for x in aggregate}
        for group in ['LSTM_Original','LSTM_SN','LightGBM_Original','LightGBM_ScaleAware']:
            for k in ['MAE','RMSE','WAPE_percent']:comparisons.append({'group':group,'metric':k,'development':dev[group][k+'_mean'],'retrospective':test[group][k+'_mean'],'warning':'Different time/cohort; not causal effect or new model selection'})
        csvout(out/'T08_development_vs_retrospective.csv',comparisons)
        import matplotlib;matplotlib.use('Agg');import matplotlib.pyplot as plt
        plt.rcParams.update({'font.size':10,'figure.dpi':150,'savefig.dpi':300})
        def save(fig,name):
            fig.tight_layout();fig.savefig(out/(name+'.png'),dpi=300,bbox_inches='tight');fig.savefig(out/(name+'.pdf'),bbox_inches='tight');plt.close(fig)
        names=['LSTM_Original','LSTM_SN','LightGBM_Original','LightGBM_ScaleAware'];labels=['LSTM','SN-LSTM','LightGBM','Scale-LGBM'];colors=['#355C7D','#C06C84','#6C8B65','#B58A42']
        fig,axs=plt.subplots(2,3,figsize=(13,7))
        for i,(title,lookup) in enumerate([('Development validation',dev),('Retrospective temporal cohort',test)]):
            for j,k in enumerate(['MAE','RMSE','WAPE_percent']):
                ax=axs[i,j];ax.bar(np.arange(4),[lookup[n][k+'_mean'] for n in names],yerr=[lookup[n][k+'_sample_sd'] or 0 for n in names],capsize=3,color=colors);ax.set_xticks(range(4),labels,rotation=20);ax.set_ylabel(k+(' (%)' if k=='WAPE_percent' else ' (kWh/30 min)'));ax.set_title(title);ax.set_ylim(bottom=0);ax.grid(axis='y',alpha=.2)
        fig.suptitle('Fixed model configurations; error bars: sample SD over 3 seeds',y=1.02);save(fig,'F01_development_and_retrospective')
        fig,axs=plt.subplots(1,2,figsize=(12,4));ordered=list(test)
        for ax,k in zip(axs,['MAE','RMSE']):
            ax.barh(ordered,[test[n][k+'_mean'] for n in ordered]);ax.set_xlabel(k+' (kWh/30 min)');ax.set_title('Retrospective cohort, 665196 windows');ax.invert_yaxis()
        save(fig,'F02_retrospective_all_baselines')
        fig,axs=plt.subplots(1,2,figsize=(9,4));ab=hist['ablation']
        for ax,k in zip(axs,['MAE','RMSE']):ax.bar([x['variant'] for x in ab],[x[k+'_mean'] for x in ab],yerr=[x[k+'_sample_sd'] for x in ab],capsize=3);ax.set_ylabel(k+' (kWh/30 min)');ax.set_title('Development factorial, 3 seeds')
        save(fig,'F03_factorial_development')
        fig,axs=plt.subplots(1,2,figsize=(10,4))
        for cores in [1,2,4]:
            ss=[x for x in hist['spark'] if x['cores']==cores];axs[0].errorbar([x['actual_rows']/1e6 for x in ss],[x['mean_seconds'] for x in ss],yerr=[x['sample_sd_seconds'] for x in ss],marker='o',label='local['+str(cores)+']',capsize=3)
        axs[0].set_xlabel('Input rows (million)');axs[0].set_ylabel('Seconds');axs[0].set_title('5 within-session repetitions');axs[0].legend()
        ff=hist['format'];axs[1].bar(range(len(ff)),[x['mean_seconds'] for x in ff],yerr=[x['sample_sd_seconds'] for x in ff],capsize=3);axs[1].set_xticks(range(len(ff)),[x['format']+' / '+x['query'] for x in ff],rotation=25,ha='right');axs[1].set_ylabel('Seconds');axs[1].set_title('Warm CSV/Parquet workload')
        save(fig,'F04_big_data_workloads')
        check('OUTPUT_COVERAGE',len(rows)==16 and len(aggregate)==8 and len(list(out.glob('F*.png')))==4)
        dump(out/'report_limits.json',{'primary_development_choice':'SN_LSTM_H64, unchanged after retrospective results','finding':'OriginalLSTM has lower retrospective meanMAE thanSN; no superiority significance claim','remaining':['Full literature source verification','Sourceclock/license documentation','Public runnable release and presentation-machine check','Updated Word/report layout and real team records']})
        result.update(status='PASS_10A_REPORT_EVIDENCE_PACK',models=16,rows=len(y),figures=4,retrospective_source_sha256=meta['source_zip_sha256'])
    except Exception as e:result.update(status='BLOCKED_10A',error=repr(e));(out/'traceback.txt').write_text(traceback.format_exc());print(traceback.format_exc(),flush=True)
    finally:
        if source:source.close()
        result['checks']={s:sum(x['status']==s for x in checks) for s in ['PASS','FAIL']};result['elapsed_seconds']=time.perf_counter()-start;dump(out/'summary.json',result);csvout(out/'checklist.csv',checks);(out/'report_pack.py').write_bytes(Path(__file__).read_bytes());dump(out/'metadata.json',meta)
        dump(out/'MANIFEST.json',{'files':[{'path':p.name,'bytes':p.stat().st_size,'sha256':sha(p.read_bytes())} for p in sorted(out.iterdir()) if p.is_file()],'self_hash_excluded':True});archive=out.parent/(rid+'_EVIDENCE.zip')
        with zipfile.ZipFile(archive,'w',zipfile.ZIP_DEFLATED) as z:
            for p in sorted(out.iterdir()):
                if p.is_file():z.write(p,rid+'/'+p.name)
        print('STATUS:',result['status'],'\nSEND ZIP:',archive,'\nSHA256:',sha(archive.read_bytes()),flush=True)
    return result
if __name__=='__main__':
    r=run(json.loads(Path(sys.argv[1]).read_text()),json.loads(Path(sys.argv[2]).read_text()));sys.exit(0 if r['status'].startswith('PASS') else 2)
