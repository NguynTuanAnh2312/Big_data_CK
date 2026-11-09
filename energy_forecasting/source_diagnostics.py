"""02B: source-cohort reconciliation and clock diagnostics, without model fitting.

Observation counts cannot establish the original source timezone. Keep that
question unresolved unless an authoritative timestamp specification is supplied.
"""
from pathlib import Path
from datetime import datetime,timezone
import csv,hashlib,json,sys,time,traceback,zipfile
import numpy as np
import pandas as pd

def sha(path):
    h=hashlib.sha256()
    with Path(path).open('rb') as f:
        for b in iter(lambda:f.read(8*1024*1024),b''):h.update(b)
    return h.hexdigest()

def dump(path,obj):Path(path).write_text(json.dumps(obj,ensure_ascii=False,indent=2,allow_nan=False),encoding='utf-8')

def transition_plan(dates):
    windows=[(date,pd.Timestamp(date)+pd.Timedelta(days=delta)) for date in dates for delta in [-1,0,1]]
    return windows,sorted({(day.year,day.month) for _,day in windows})

def summarize_transition_days(data,windows,probes,loaded_months):
    records=[]
    for date,day in windows:
        if (day.year,day.month) not in loaded_months:
            raise ValueError('Day partition was not loaded: '+str(day.date()))
        end=day+pd.Timedelta(days=1)
        local_start=day.tz_localize('Europe/London');local_end=end.tz_localize('Europe/London')
        expected_local=int((local_end.tz_convert('UTC')-local_start.tz_convert('UTC')).total_seconds()/1800)
        for meter in probes:
            stamps=data.loc[(data['meter_id']==meter)&(data['timestamp']>=day)&(data['timestamp']<end),'timestamp']
            records.append({'transition_date':date,'day':str(day.date()),'meter_id':meter,'source_partition_loaded':True,
                'observed_rows':len(stamps),'unique_timestamp_labels':int(stamps.nunique()),'duplicate_labels':int(stamps.duplicated().sum()),
                'expected_slots_if_UTC_day':48,'expected_slots_if_Europe_London_civil_day':expected_local,
                'first_observed_label':str(stamps.min()) if len(stamps) else '', 'last_observed_label':str(stamps.max()) if len(stamps) else ''})
    return records

def run(config,pin):
    import pyarrow.parquet as pq
    started=time.perf_counter();rid='PIPELINE_02B_SOURCE_CLOCK_'+datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%S_%fZ');out=Path(config['output_root'])/rid;out.mkdir(parents=True,exist_ok=False)
    checks=[];result={'status':'RUNNING','controller_revision':'CROSS_MONTH_PARTITIONS_V2','test_model_evaluation':False,'historical_test_dates_in_engineering_audit':True,
     'source_clock_verified':False,'limits':['Metadata-file membership is not proof of the reason a household is absent from a repackaged data snapshot.',
        'Official source description says5567households; identifiers of all5567were not supplied, so compare counts separately.',
        'Four fixed meters and four transition dates are diagnostics, not a full timezone/DST validation.',
        'Silver timestamps have inherited UTC interpretation. Do not silently relabel or rebuild datasets based on counts.',
        'Historical TEST dates may occur in data-engineering diagnostics; no model or predictive accuracy evaluation occurs.']}
    def check(name,ok,detail=''):
        r={'check':name,'status':'PASS' if ok else 'FAIL','detail':str(detail)};checks.append(r);print(r,flush=True)
        if not ok:raise ValueError(name+': '+str(detail))
    try:
        metadata=Path(config['household_metadata']) if config.get('household_metadata') else None
        if metadata is None:
            choices=[p for p in Path('/kaggle/input').rglob('*.csv') if 'household' in p.name.lower() and 'smart-meters-in-london' in str(p)]
            check('ONE_HOUSEHOLD_METADATA',len(choices)==1,{'found':[str(p) for p in choices],'hint':'Add jeanmidev/smart-meters-in-london; set household_metadata to informations_households.csv if multiple copies.'})
            metadata=choices[0]
        frame=pd.read_csv(metadata,dtype=str)
        keys=[c for c in frame.columns if c.lower().strip() in ['lclid','meter_id','meterid']]
        check('METADATA_ID_COLUMN',len(keys)==1,list(frame.columns))
        ids=frame[keys[0]].dropna().str.strip();ids=ids[ids!=''];original=set(ids)
        observed=set(pin['observed_meter_ids']);check('PINNED_SNAPSHOT_METERS',len(observed)==5561)
        comparison=sorted(original|observed)
        membership=pd.DataFrame([{'meter_id':m,'in_household_metadata':m in original,'in_accepted_RAW_Silver_snapshot':m in observed} for m in comparison])
        membership.to_csv(out/'household_membership.csv',index=False)
        cohort={'metadata_file':str(metadata),'metadata_sha256':sha(metadata),'metadata_rows':len(frame),'metadata_unique_ids':len(original),'duplicate_nonempty_ids':int(ids.duplicated().sum()),'snapshot_unique_ids':len(observed),'metadata_only_ids':sorted(original-observed),'snapshot_only_ids':sorted(observed-original),'official_description_households':5567,'official_count_minus_snapshot':5567-len(observed),'absence_reasons_verified':False}
        dump(out/'cohort_reconciliation.json',cohort)
        frame.loc[frame[keys[0]].fillna('').str.strip().isin(original-observed)].to_csv(out/'metadata_only_household_records.csv',index=False)
        check('METADATA_PROCESSED',True,{'metadata_unique_ids':len(original),'snapshot_unique_ids':len(observed),'metadata_only':len(original-observed),'snapshot_only':len(observed-original)})
        dump(out/'metadata_columns.json',{'columns':list(frame.columns),'null_counts':{c:int(frame[c].isna().sum()) for c in frame.columns}})
        silver=Path(config['silver_root']);check('SILVER_ROOT',silver.is_dir(),silver)
        probes=pin['probe_meters'];dates=['2012-03-25','2012-10-28','2013-03-31','2013-10-27'];fingerprints=[];frames=[]
        windows,months=transition_plan(dates)
        check('CROSS_MONTH_PLAN',(2013,4) in months and len(months)==5,months)
        dump(out/'diagnostic_partition_plan.json',{'months':months,'days':[str(day.date()) for _,day in windows]})
        for year,month in months:
            record=next(x for x in pin['silver_files'] if x['year']==year and x['month']==month);path=silver/record['path']
            check('SILVER_SHA_'+str(year)+'_'+str(month),path.is_file() and path.stat().st_size==record['bytes'] and sha(path)==record['sha256'])
            t=pq.read_table(path,columns=['meter_id','timestamp','energy_kwh'],filters=[('meter_id','in',probes)])
            data=t.to_pandas();data['timestamp']=pd.to_datetime(data['timestamp']);fingerprints.append({'path':str(path),'sha256':record['sha256'],'rows_read':len(data),'arrow_timestamp_type':str(t.schema.field('timestamp').type)})
            frames.append(data)
            print('Audited transition month',year,month,flush=True)
        loaded={(pd.Timestamp(day).year,pd.Timestamp(day).month) for _,day in windows}
        check('ALL_DAY_PARTITIONS_READ',len(fingerprints)==len(months) and loaded==set(months))
        records=summarize_transition_days(pd.concat(frames,ignore_index=True),windows,probes,set(months))
        pd.DataFrame(records).to_csv(out/'dst_transition_diagnostics.csv',index=False);pd.DataFrame(fingerprints).to_csv(out/'silver_read_fingerprints.csv',index=False)
        check('DIAGNOSTIC_COVERAGE',len(records)==48 and len(fingerprints)==5 and all(x['source_partition_loaded'] for x in records))
        result.update(status='PASS_02B_SOURCE_DIAGNOSTICS_CLOCK_UNRESOLVED',cohort=cohort,transition_records=48,probe_meters=probes,source_clock_verified=False)
        dump(out/'source_notes.json',pin['source_notes'])
        dump(out/'environment.json',{'python':sys.version,'numpy':np.__version__,'pandas':pd.__version__,'pyarrow':__import__('pyarrow').__version__})
    except Exception as error:
        result.update(status='BLOCKED_02B',error=repr(error));(out/'traceback.txt').write_text(traceback.format_exc(),encoding='utf-8');print(traceback.format_exc(),flush=True)
    finally:
        result['elapsed_seconds_before_packaging']=time.perf_counter()-started;result['checks']={s:sum(x['status']==s for x in checks) for s in ['PASS','FAIL']}
        dump(out/'summary.json',result);dump(out/'config.json',config);dump(out/'pin.json',pin);(out/'source_diagnostics.py').write_bytes(Path(__file__).read_bytes())
        with (out/'checklist.csv').open('w',newline='',encoding='utf-8-sig') as f:
            w=csv.DictWriter(f,fieldnames=['check','status','detail']);w.writeheader();w.writerows(checks)
        files=[{'path':p.name,'bytes':p.stat().st_size,'sha256':sha(p)} for p in sorted(out.iterdir()) if p.is_file()];dump(out/'MANIFEST.json',{'files':files,'self_hash_excluded':True})
        archive=out.parent/(rid+'_EVIDENCE.zip')
        with zipfile.ZipFile(archive,'w',zipfile.ZIP_DEFLATED) as z:
            for p in sorted(out.iterdir()):
                if p.is_file():z.write(p,rid+'/'+p.name)
        print('STATUS:',result['status'],'\nSEND ZIP:',archive,'\nSHA256:',sha(archive),flush=True)
    return result

if __name__=='__main__':
    result=run(json.loads(Path(sys.argv[1]).read_text()),json.loads(Path(sys.argv[2]).read_text()))
    sys.exit(0 if result['status'].startswith('PASS') else 2)
