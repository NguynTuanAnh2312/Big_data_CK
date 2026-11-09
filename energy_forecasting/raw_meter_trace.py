"""02C: trace five metadata-only meters in their four assigned RAW blocks.

Uses the exact accepted Spark cleaning classifier. Scope is assigned blocks,
not a claim that all112blocks were newly rescanned.
"""
from pathlib import Path
from datetime import datetime,timezone
import csv,json,sys,time,traceback,zipfile,hashlib
import pandas as pd
from raw_silver import resolve_raw,detect_columns,parsed_and_classified,sha,dump

def run(config,pin):
    started=time.perf_counter();rid='PIPELINE_02C_RAW_METER_TRACE_'+datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%S_%fZ');out=Path(config['output_root'])/rid;out.mkdir(parents=True,exist_ok=False)
    checks=[];spark=None;result={'status':'RUNNING','training_performed':False,'test_model_evaluation':False,'historical_test_dates_in_engineering_audit':True,
      'limits':['Only four metadata-assigned RAW blocks are newly inspected. Missing from these blocks does not prove absence from all other108blocks.',
                'Cleaning reasons use the accepted Spark classifier on matched rows; no new cleaning policy is introduced.',
                'No rows in assignedblock supports an upstream metadata/snapshot discrepancy, not a verified historical cause.',
                'This trace does not establish original timezone/DST semantics or alter model results.']}
    def check(name,ok,detail=''):
        row={'check':name,'status':'PASS' if ok else 'FAIL','detail':str(detail)};checks.append(row);print(row,flush=True)
        if not ok:raise ValueError(name+': '+str(detail))
    try:
        check('CLASSIFIER_SOURCE',hashlib.sha256((Path(__file__).parent/'raw_silver.py').read_bytes()).hexdigest()==pin['raw_silver_worker_sha256'])
        root=resolve_raw(config['raw_root']);targets=pin['targets'];ids={x['LCLid'] for x in targets};files=sorted({x['file']+'.csv' for x in targets});check('LOCKED_TARGETS',len(ids)==5 and len(files)==4)
        matched=[];ledger=[]
        for filename in files:
            path=root/filename;source=next(x for x in pin['raw_files'] if x['file']==filename)
            check('RAW_SHA_'+filename,path.stat().st_size==int(source['bytes']) and sha(path)==source['sha256'])
            with path.open(encoding='utf-8-sig',newline='') as f:columns=detect_columns(next(csv.reader(f)))
            scanned=0;found=0
            for chunk in pd.read_csv(path,usecols=columns,dtype=str,keep_default_na=False,chunksize=200000):
                scanned+=len(chunk);part=chunk.loc[chunk[columns[0]].str.strip().isin(ids)]
                for values in part[columns].itertuples(index=False,name=None):matched.append((filename,*values));found+=1
                check_limit=len(matched)<=1000000
                if not check_limit:raise ValueError('Matchedrow safety cap exceeded; no rows silently dropped')
            ledger.append({'file':filename,'bytes':path.stat().st_size,'sha256':source['sha256'],'rows_scanned':scanned,'target_rows_found':found})
            print('SCANNED',filename,scanned,'rows;matched',found,flush=True)
        from pyspark.sql import SparkSession,functions as F,types as T
        spark=SparkSession.builder.master('local[4]').appName('EnergySourceTrace02C').config('spark.sql.session.timeZone','UTC').config('spark.sql.shuffle.partitions','4').getOrCreate()
        schema=T.StructType([T.StructField(x,T.StringType(),True) for x in ['LCLid','tstp','energy(kWh/hh)','_corrupt_record']])
        data=spark.createDataFrame([(meter,ts,energy,None) for _,meter,ts,energy in matched],schema)
        classified=parsed_and_classified(data,['LCLid','tstp','energy(kWh/hh)'],F)
        counts=classified.groupBy('meter_id','reject_reason').count().collect()
        summaries=[]
        for target in targets:
            meter=target['LCLid'];mine=[x for x in matched if x[1].strip()==meter];n=len(mine)
            reasons={r['reject_reason'] if r['reject_reason'] is not None else 'ACCEPTED':int(r['count']) for r in counts if r['meter_id']==meter}
            check('ROW_CLOSURE_'+meter,sum(reasons.values())==n)
            # A valid row here would contradict the accepted snapshot membership;
            # block that discrepancy instead of explaining it away.
            check('NO_VALID_ROWS_FOR_ABSENT_METER_'+meter,reasons.get('ACCEPTED',0)==0,reasons)
            summaries.append({'meter_id':meter,'metadata_assigned_file':target['file']+'.csv','matched_rows_in_four_blocks':n,'found_files':sorted({x[0] for x in mine}),'reason_counts':reasons,'conclusion_scope':'No matching rows in inspected assigned blocks' if n==0 else 'All matched rows rejected by accepted cleaning classifier'})
        pd.DataFrame(ledger).to_csv(out/'raw_scan_ledger.csv',index=False)
        pd.DataFrame(matched,columns=['raw_file','meter_id_raw','timestamp_raw','energy_raw']).to_csv(out/'matched_raw_rows.csv',index=False)
        classified.toPandas().to_csv(out/'matched_classified_rows.csv',index=False)
        dump(out/'meter_trace_summary.json',summaries)
        dump(out/'environment.json',{'python':sys.version,'pandas':pd.__version__,'spark':spark.version,'session_timezone':spark.conf.get('spark.sql.session.timeZone')})
        result.update(status='PASS_02C_ASSIGNED_RAW_BLOCK_TRACE',files_scanned=4,raw_rows_scanned=sum(x['rows_scanned'] for x in ledger),matched_rows=len(matched),meter_traces=summaries)
    except Exception as error:
        result.update(status='BLOCKED_02C',error=repr(error));(out/'traceback.txt').write_text(traceback.format_exc(),encoding='utf-8');print(traceback.format_exc(),flush=True)
    finally:
        if spark is not None:
            try:spark.stop()
            except Exception:pass
        result['elapsed_seconds_before_packaging']=time.perf_counter()-started;result['checks']={s:sum(x['status']==s for x in checks) for s in ['PASS','FAIL']}
        dump(out/'summary.json',result);dump(out/'config.json',config);dump(out/'pin.json',pin)
        for filename in ['raw_meter_trace.py','raw_silver.py']:(out/filename).write_bytes((Path(__file__).parent/filename).read_bytes())
        with (out/'checklist.csv').open('w',newline='',encoding='utf-8-sig') as f:
            w=csv.DictWriter(f,fieldnames=['check','status','detail']);w.writeheader();w.writerows(checks)
        payload=[{'path':p.name,'bytes':p.stat().st_size,'sha256':sha(p)} for p in sorted(out.iterdir()) if p.is_file()];dump(out/'MANIFEST.json',{'files':payload,'self_hash_excluded':True})
        archive=out.parent/(rid+'_EVIDENCE.zip')
        with zipfile.ZipFile(archive,'w',zipfile.ZIP_DEFLATED) as z:
            for p in sorted(out.iterdir()):
                if p.is_file():z.write(p,rid+'/'+p.name)
        print('STATUS:',result['status'],'\nSEND ZIP:',archive,'\nSHA256:',sha(archive),flush=True)
    return result

if __name__=='__main__':
    result=run(json.loads(Path(sys.argv[1]).read_text()),json.loads(Path(sys.argv[2]).read_text()));sys.exit(0 if result['status'].startswith('PASS') else 2)
