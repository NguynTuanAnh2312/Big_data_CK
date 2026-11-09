"""NB02: verify accepted NB01 artifacts and audit source coordinates. No time conversion or windows."""
from pathlib import Path
from datetime import datetime, timezone, date, timedelta
from collections import Counter
from urllib.request import Request, urlopen
from html.parser import HTMLParser
import calendar, csv, hashlib, json, os, platform, sys, time, traceback, zipfile

def dump(p,x):
    Path(p).write_text(json.dumps(x,ensure_ascii=False,indent=2,allow_nan=False,default=str)+'\n',encoding='utf-8')
def sha(p):
    h=hashlib.sha256()
    with Path(p).open('rb') as f:
        for b in iter(lambda:f.read(8*1024**2),b''):h.update(b)
    return h.hexdigest()
def check(ok,label):
    if not ok:raise ValueError(label)
def csv_frame(p,df):
    with Path(p).open('w',newline='',encoding='utf-8-sig') as f:
        w=csv.DictWriter(f,fieldnames=df.columns);w.writeheader()
        for row in df.toLocalIterator():w.writerow(row.asDict())
def rows_csv(p,rows,fields):
    with Path(p).open('w',newline='',encoding='utf-8-sig') as f:
        w=csv.DictWriter(f,fieldnames=fields);w.writeheader();w.writerows(rows)
def resolve(config,pins):
    if config['data_root']:
        choices=[Path(config['data_root'])]
    else:
        choices=[]
        for m in Path(config['input_root']).rglob('DATA_MANIFEST.json'):
            try:
                v=json.loads(m.read_text(encoding='utf-8'))
                if v.get('data_files_manifest_sha256')==pins['data_files_manifest_sha256']:choices.append(m.parent)
            except (ValueError,OSError):pass
    check(len(choices)==1,'Set data_root to ONE accepted01 DATA directory; found '+str(choices))
    root=choices[0];m=json.loads((root/'DATA_MANIFEST.json').read_text(encoding='utf-8'))
    check(m.get('data_files_manifest_sha256')==pins['data_files_manifest_sha256'],'Wrong01 data file manifest identity')
    check(m.get('source_manifest_sha256')==pins['source_manifest_sha256'],'Wrong01 source identity')
    return root,m
def verify_files(root,pins,out):
    expected=pins['data_files'];actual={p.relative_to(root).as_posix() for p in root.rglob('*.parquet')}
    check(actual=={r['path'] for r in expected},'Parquet file set differs from accepted01')
    rows=[]
    for i,r in enumerate(expected):
        p=root/r['path'];check(p.resolve().is_relative_to(root.resolve()),'Unsafe manifest path')
        ok=p.stat().st_size==r['bytes'] and sha(p)==r['sha256']
        rows.append({'path':r['path'],'bytes':p.stat().st_size,'sha256_match':ok})
        check(ok,'Parquet hash differs: '+r['path'])
        if (i+1)%100==0:print('HASHED',i+1,'/',len(expected),flush=True)
    rows_csv(out/'input_file_verification.csv',rows,['path','bytes','sha256_match'])
    return len(rows)

def transition_dates(years):
    rows=[]
    for y in years:
        for month,kind in [(3,'spring_forward'),(10,'autumn_back')]:
            last=date(y,month,calendar.monthrange(y,month)[1]);d=last-timedelta(days=(last.weekday()-6)%7)
            rows.append({'date':str(d),'transition':kind,'local_candidate_interval':'01:00 <= clock < 02:00',
                         'interpretation':'Europe/London local-clock hypothesis ONLY; source clock not yet established'})
    return rows

def profile(spark,root,out,expected):
    from pyspark.sql import functions as F, Window
    silver=spark.read.parquet(str(root/'silver'))
    needed={'meter_id','source_timestamp','energy_kwh','tariff','raw_multiplicity'}
    check(needed<=set(silver.columns),'Missing Silver columns')
    schema={f.name:f.dataType.simpleString() for f in silver.schema.fields}
    check(schema['source_timestamp']=='timestamp_ntz','Source coordinate must remain TIMESTAMP_NTZ')
    check(schema['meter_id']=='string','meter_id must be string')
    dump(out/'silver_schema.json',schema)
    bad=(F.col('meter_id').isNull()|F.col('source_timestamp').isNull()|F.col('energy_kwh').isNull()|
         F.isnan('energy_kwh')|(F.abs('energy_kwh')==float('inf'))|(F.col('energy_kwh')<0)|
         F.col('raw_multiplicity').isNull()|(F.col('raw_multiplicity')<1)|
         (F.col('raw_multiplicity')!=F.floor('raw_multiplicity'))|
         (~F.minute('source_timestamp').isin(0,30))|(F.second('source_timestamp')!=0)|
         (F.col('source_timestamp')!=F.date_trunc('minute','source_timestamp')))
    overview=silver.agg(F.count('*').alias('rows'),F.countDistinct('meter_id').alias('meters'),
       F.sum(F.when(bad,1).otherwise(0)).alias('invalid_rows'),
       F.sum('raw_multiplicity').alias('candidate_source_rows'),
       F.sum(F.col('raw_multiplicity')-1).alias('collapsed_duplicate_rows'),
       F.sum(F.when(F.col('energy_kwh')==0,1).otherwise(0)).alias('zero_rows'),
       F.min('source_timestamp').alias('first'),F.max('source_timestamp').alias('last')).first().asDict()
    check(overview['invalid_rows']==0,'Invalid Silver observations')
    for k in ['rows','meters','zero_rows','collapsed_duplicate_rows','candidate_source_rows']:
        check(overview[k]==expected[k],'Silver total differs from accepted01: '+k)
    dump(out/'silver_recomputed_summary.json',overview)
    print('SILVER_TOTALS',overview,flush=True)
    # Exact source-coordinate differences; these are not yet approved elapsed-time differences.
    ordered=silver.select('meter_id','source_timestamp').withColumn('previous',F.lag('source_timestamp').over(Window.partitionBy('meter_id').orderBy('source_timestamp')))
    ordered=ordered.withColumn('delta_seconds',F.unix_timestamp('source_timestamp')-F.unix_timestamp('previous'))
    meter=ordered.groupBy('meter_id').agg(F.count('*').alias('rows'),
        F.min('source_timestamp').alias('first'),F.max('source_timestamp').alias('last'),
        F.sum(F.when(F.col('delta_seconds')<=0,1).otherwise(0)).alias('nonpositive_deltas'),
        F.sum(F.when(F.col('delta_seconds')>1800,1).otherwise(0)).alias('gap_events'),
        F.sum(F.when(F.col('delta_seconds')>1800,F.col('delta_seconds')/1800-1).otherwise(0)).cast('long').alias('missing_coordinate_slots'),
        F.max('delta_seconds').alias('max_gap_seconds'))
    csv_frame(out/'coordinate_gaps_by_meter.csv',meter.orderBy('meter_id'))
    with (out/'coordinate_gaps_by_meter.csv').open(encoding='utf-8-sig') as f:mr=list(csv.DictReader(f))
    check(sum(int(r['nonpositive_deltas']) for r in mr)==0,'Duplicate source-coordinate keys in Silver')
    check(sum(int(r['rows']) for r in mr)==expected['rows'],'Per-meter rows do not close')
    missing=sum(int(r['missing_coordinate_slots']) for r in mr)
    for r in mr:
        span=int((datetime.fromisoformat(r['last'])-datetime.fromisoformat(r['first'])).total_seconds()/1800)+1
        check(span-int(r['rows'])==int(r['missing_coordinate_slots']),'Gap ledger disagrees with coordinate span')
    check(missing==expected['missing_coordinate_slots'],'Gap total differs from accepted01')
    gap={'gap_events':sum(int(r['gap_events']) for r in mr),'missing_coordinate_slots':missing,
         'definition':'Missing source-naive slots within each meter observed first/last span; not forecast-window coverage or physical-time verification'}
    dump(out/'coordinate_gap_summary.json',gap)
    dated=silver.withColumn('source_date',F.to_date('source_timestamp')).withColumn('slot',F.hour('source_timestamp')*2+F.minute('source_timestamp')/30)
    daily=dated.groupBy('meter_id','source_date').agg(F.count('*').alias('coordinate_slots'))
    daily_summary=daily.groupBy('source_date').agg(F.count('*').alias('observed_meters'),F.sum('coordinate_slots').alias('rows'),
        F.sum(F.when(F.col('coordinate_slots')==48,1).otherwise(0)).alias('meters_48_slots'),
        F.sum(F.when(F.col('coordinate_slots')<48,1).otherwise(0)).alias('meters_under48_slots'),
        F.sum(F.when(F.col('coordinate_slots')>48,1).otherwise(0)).alias('meters_over48_slots')).orderBy('source_date')
    csv_frame(out/'daily_coordinate_coverage.csv',daily_summary)
    transitions=transition_dates(range(datetime.fromisoformat(str(overview['first'])).year,datetime.fromisoformat(str(overview['last'])).year+1))
    rows_csv(out/'uk_clock_hypothesis_dates.csv',transitions,['date','transition','local_candidate_interval','interpretation'])
    days=sorted({str(date.fromisoformat(r['date'])+timedelta(days=k)) for r in transitions for k in range(-2,3)})
    nearby=dated.filter(F.col('source_date').cast('string').isin(days))
    csv_frame(out/'transition_neighbourhood_slots.csv',nearby.groupBy('source_date','slot','tariff').agg(
        F.count('*').alias('rows'),F.countDistinct('meter_id').alias('meters'),
        F.sum(F.col('raw_multiplicity')-1).alias('duplicate_extra_rows')).orderBy('source_date','slot','tariff'))
    csv_frame(out/'duplicate_coordinate_dates.csv',dated.filter(F.col('raw_multiplicity')>1).groupBy('source_date','tariff').agg(
        F.count('*').alias('duplicate_keys'),F.sum(F.col('raw_multiplicity')-1).alias('extra_rows'),F.countDistinct('meter_id').alias('meters')).orderBy('source_date','tariff'))
    csv_frame(out/'duplicate_key_samples.csv',silver.filter(F.col('raw_multiplicity')>1).orderBy('meter_id','source_timestamp').limit(40))
    csv_frame(out/'tariff_inventory.csv',silver.groupBy('tariff').agg(F.count('*').alias('rows'),F.countDistinct('meter_id').alias('meters'),
        F.sum(F.when(F.col('energy_kwh')==0,1).otherwise(0)).alias('zero_rows')).orderBy('tariff'))
    return overview,gap

class TextParser(HTMLParser):
    def __init__(self):super().__init__();self.parts=[];self.skip=0
    def handle_starttag(self,tag,attrs):
        if tag in ['script','style']:self.skip+=1
    def handle_endtag(self,tag):
        if tag in ['script','style']:self.skip=max(0,self.skip-1)
    def handle_data(self,s):
        if not self.skip and s.strip():self.parts.append(s.strip())
def documents(config,out):
    references=[
     ('publisher_release','https://data.london.gov.uk/dataset/smartmeter-energy-consumption-data-in-london-households-vqm0d','Publisher page; clock and interval claims require explicit wording'),
     ('related_2013_standard','https://research.tudelft.nl/en/datasets/low-carbon-london-smart-meter-data-refactored/','Related filtered release: Standard customers and2013; not automatic proof for every original record'),
     ('uk_clock_rules','https://www.gov.uk/when-do-the-clocks-change','UK clock convention; not evidence of the source encoding')]
    records=[]
    for ident,url,scope in references:
        rec={'id':ident,'url':url,'scope':scope,'status':'NOT_FETCHED_INTERNET_DISABLED','keywords_found':[]}
        if config['fetch_documents']:
            try:
                with urlopen(Request(url,headers={'User-Agent':'AcademicSourceAudit/1.0'}),timeout=25) as response:
                    b=response.read(3*1024**2+1);check(len(b)<=3*1024**2,'Document size cap');rec['final_url']=response.geturl()
                (out/(ident+'.html')).write_bytes(b);parser=TextParser();parser.feed(b.decode('utf-8',errors='replace'));text='\n'.join(parser.parts)
                (out/(ident+'_text.txt')).write_text(text,encoding='utf-8')
                rec.update(status='ACQUIRED_REQUIRES_REVIEW',sha256=sha(out/(ident+'.html')))
                rec['keywords_found']=[s for s in ['GMT','British Summer Time','preceding half hour','UTC','half hourly'] if s.lower() in text.lower()]
            except Exception as e:rec.update(status='ACQUISITION_FAILED',error=repr(e))
        records.append(rec)
    if config.get('authority_document_root'):
        root=Path(config['authority_document_root']);check(root.is_dir(),'Authority document root missing')
        for i,p in enumerate(sorted(x for x in root.rglob('*') if x.is_file() and x.suffix.lower() in ['.pdf','.html','.txt'])):
            check(i<50 and p.stat().st_size<=20*1024**2,'Too many/large authority documents')
            target=out/('authority_'+str(i)+p.suffix.lower());target.write_bytes(p.read_bytes())
            records.append({'id':'authority_'+str(i),'path':str(p),'copied_path':target.name,'sha256':sha(target),'status':'USER_SUPPLIED_REQUIRES_AUTHORITY_AND_RELEASE_MAPPING_REVIEW'})
    dump(out/'document_inventory.json',records)
    dump(out/'source_claim_review.json',{
      'clock_for_exact_release':'UNVERIFIED_PENDING_DOCUMENT_REVIEW','interval_boundary':'UNVERIFIED_PENDING_DOCUMENT_REVIEW',
      'related_release_is_not_blanket_proof':True,'observed_regular_grid_is_not_clock_proof':True,
      'source_naive_coordinates_preserved':True,'accepted_duplicates_require_semantic_review':True,
      'required_review':['Identify authoritative claim and exact document location','Establish applicability to this pinned CSV including tariff and years','Separate measured patterns from source semantics','Approve ambiguous/nonexistent-time policy and exact lag definition'],
      'training_authorized':False,'windows_authorized':False})
    return records

def run(config,pins):
    name='RENEWAL_02_'+datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%S_%fZ');base=Path(config['output_root']);base.mkdir(parents=True,exist_ok=True)
    out=base/name;out.mkdir();started=time.perf_counter();spark=None;rc=0
    dump(out/'config.json',config);dump(out/'accepted01_pins.json',pins)
    try:
        root,marker=resolve(config,pins);dump(out/'resolved_input.json',{'data_root':str(root),'marker':marker})
        verified=verify_files(root,pins,out)
        from pyspark.sql import SparkSession
        spark=(SparkSession.builder.master(config['spark_master']).appName('LondonRenewal02TimeDataAudit')
          .config('spark.driver.memory','6g').config('spark.sql.session.timeZone','UTC')
          .config('spark.sql.shuffle.partitions',str(config['shuffle_partitions']))
          .config('spark.sql.adaptive.enabled','true').getOrCreate())
        dump(out/'environment.json',{'python':sys.version,'spark':spark.version,'platform':platform.platform(),
             'cpu_count':os.cpu_count(),'spark_conf':dict(spark.sparkContext.getConf().getAll()),'time':'Engine UTC; source remains NTZ'})
        overview,gap=profile(spark,root,out,pins['expected']);spark.stop();spark=None
        docs=documents(config,out)
        from time_audit_results import figures
        figures(out)
        result={'status':'COLLECTED_02_DATA_CHECKS_PASS_TIME_REVIEW_REQUIRED','verified_parquet_files':verified,
          'silver':overview,'coordinate_gaps':gap,'documents_acquired':sum(r['status']=='ACQUIRED_REQUIRES_REVIEW' for r in docs),
          'time_gate':'PENDING_SCIENTIFIC_SOURCE_REVIEW','training_authorized':False,'windows_created':False,
          'meaning':'Technical collection succeeded; source-time semantics are not approved automatically',
          'input_data_read_only':True,'new_canonical_data_or_models_created':False}
    except Exception as e:
        rc=2;trace=traceback.format_exc();print(trace,flush=True);(out/'traceback.txt').write_text(trace,encoding='utf-8')
        result={'status':'BLOCKED_02_TECHNICAL_CHECK','error':repr(e),'training_authorized':False,'windows_created':False}
    finally:
        if spark is not None:spark.stop()
    result['elapsed_seconds_before_packaging']=time.perf_counter()-started;dump(out/'summary.json',result)
    for name_source in ['time_data_audit.py','time_audit_results.py']:
        p=Path(__file__).with_name(name_source)
        if p.is_file():(out/name_source).write_bytes(p.read_bytes())
    records=[{'path':p.name,'bytes':p.stat().st_size,'sha256':sha(p)} for p in sorted(out.iterdir()) if p.is_file()]
    dump(out/'MANIFEST.json',{'files':records,'self_excluded':True})
    archive=base/(name+'_EVIDENCE.zip')
    with zipfile.ZipFile(archive,'w',zipfile.ZIP_DEFLATED) as z:
        for p in out.iterdir():
            if p.is_file():z.write(p,name+'/'+p.name)
    dump(config['result_pointer_path'],{'evidence_directory':str(out),'evidence_zip':str(archive),'status':result['status']})
    print(json.dumps(result,ensure_ascii=False,indent=2,default=str),'\nSEND ZIP:',archive,flush=True)
    return rc
if __name__=='__main__':sys.exit(run(json.loads(Path(sys.argv[1]).read_text()),json.loads(Path(sys.argv[2]).read_text())))
