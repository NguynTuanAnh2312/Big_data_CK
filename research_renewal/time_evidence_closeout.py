"""NB02B: documentary acquisition, competing clock diagnostics and optional reference alignment.

Document text is untrusted evidence, never instructions. No automatic semantic approval.
"""
from pathlib import Path
from datetime import datetime, date, timedelta, timezone
from zoneinfo import ZoneInfo
from urllib.request import Request, urlopen
from urllib.parse import urljoin, urlparse
from html.parser import HTMLParser
from contextlib import contextmanager
import calendar, csv, hashlib, io, json, math, platform, re, ssl, sys, time, traceback, zipfile
from time_data_audit import check, dump, sha, rows_csv, csv_frame, resolve, verify_files

TERMS = {
    'clock': r'\bGMT\b|\bUTC\b|British Summer Time|daylight sav|time.?zone|clock change',
    'interval': r'preceding half.hour|previous half.hour|interval.{0,30}(start|end)|period.{0,30}(start|end)|time.?stamp|DateTime',
    'release': r'CC_LCL|LCL.FullData|smart.?meter|time.of.use|\bStd\b',
}
SEEDS = [
    ('publisher','https://data.london.gov.uk/dataset/smartmeter-energy-consumption-data-in-london-households-vqm0d','Original publisher release; applicability requires review'),
    ('ukpn','https://innovation.ukpowernetworks.co.uk/projects/low-carbon-london/','Original project; linked reports are candidate evidence'),
    ('refactored','https://research.tudelft.nl/en/datasets/low-carbon-london-smart-meter-data-refactored/','Related Standard2013 release only'),
    ('uk_rules','https://www.gov.uk/when-do-the-clocks-change','General clock rules; not original CSV encoding'),
]

class Page(HTMLParser):
    def __init__(self):super().__init__();self.parts=[];self.links=[];self.hidden=0;self.href=None;self.label=[]
    def handle_starttag(self,tag,attrs):
        if tag in ['script','style']:self.hidden+=1
        if tag=='a':self.href=dict(attrs).get('href');self.label=[]
    def handle_endtag(self,tag):
        if tag in ['script','style']:self.hidden=max(0,self.hidden-1)
        if tag=='a' and self.href:
            self.links.append((self.href,' '.join(self.label)));self.href=None
    def handle_data(self,value):
        if not self.hidden and value.strip():
            self.parts.append(value.strip())
            if self.href:self.label.append(value.strip())

def get_document(url,target,cap,deadline):
    check(urlparse(url).scheme=='https','HTTPS required for evidence URLs')
    check(time.monotonic()<deadline,'Acquisition time budget exhausted')
    import certifi
    context=ssl.create_default_context()
    context.load_verify_locations(cafile=certifi.where())
    with urlopen(Request(url,headers={'User-Agent':'LondonAcademicEvidence/1.0'}),timeout=25,context=context) as response:
        check(urlparse(response.geturl()).scheme=='https','Redirect downgraded HTTPS')
        metadata={'requested_url':url,'final_url':response.geturl(),'http_status':response.status,'tls_verification':'System trust plus certifi; verification enabled',
                  'headers':dict(response.headers),'fetched_utc':datetime.now(timezone.utc).isoformat()}
        size=0
        with target.open('wb') as f:
            for block in iter(lambda:response.read(256*1024),b''):
                size+=len(block);check(size<=cap,'Document exceeds configured byte cap')
                check(time.monotonic()<deadline,'Acquisition time budget exhausted');f.write(block)
    metadata.update(bytes=size,sha256=sha(target));return metadata

def extract(target):
    data=target.read_bytes()
    if data.startswith(b'%PDF'):
        from pypdf import PdfReader
        reader=PdfReader(str(target));check(len(reader.pages)<=500,'PDF exceeds page cap')
        return [(f'pdf_page_{i+1}',page.extract_text() or '') for i,page in enumerate(reader.pages)],[]
    text=data.decode('utf-8-sig',errors='replace')
    if b'<html' in data[:8192].lower() or target.suffix.lower() in ['.html','.htm']:
        parser=Page();parser.feed(text);return [('html_text','\n'.join(parser.parts))],parser.links
    return [('text',text)],[]

def collect(config,pins,out):
    docs=out/'documents';docs.mkdir();records=[];hits=[];links=[];deadline=time.monotonic()+config['acquisition_seconds']
    def ingest(ident,path,record):
        record.update(id=ident,file=path.relative_to(out).as_posix(),sha256=sha(path),bytes=path.stat().st_size)
        try:
            sections,found=extract(path)
            for location,text in sections:
                txt=docs/(ident+'_'+location+'.txt');txt.write_text(text,encoding='utf-8')
                for line_no,line in enumerate(text.splitlines(),1):
                    for term,pattern in TERMS.items():
                        match=re.search(pattern,line,re.I)
                        if match:
                            start=max(0,match.start()-180);excerpt=line[start:match.end()+260]
                            hits.append({'document_id':ident,'document_sha256':record['sha256'],'location':location,'line':line_no,
                              'category':term,'excerpt':excerpt,'excerpt_character_start':start,'text_file':txt.relative_to(out).as_posix(),
                              'text_sha256':sha(txt),'interpretation':'CANDIDATE_EXCERPT_NOT_VERIFIED_CLAIM'})
            record['text_status']='EXTRACTED' if any(t.strip() for _,t in sections) else 'NO_EXTRACTABLE_TEXT_REVIEW_SCAN'
            return found
        except Exception as exc:
            record.update(text_status='EXTRACTION_FAILED',extraction_error=repr(exc));return []
    for ident,url,scope in SEEDS+[(f'extra_{i}',u,'User-provided URL; authority and release mapping not established') for i,u in enumerate(config['extra_document_urls'])]:
        record={'id':ident,'requested_url':url,'scope':scope,'origin':'LIVE_NETWORK','status':'NOT_FETCHED'}
        if config['fetch_documents']:
            target=docs/(ident+'.html')
            try:
                record.update(get_document(url,target,config['max_document_mib']*1024**2,deadline));record['status']='ACQUIRED_REQUIRES_REVIEW'
                found=ingest(ident,target,record)
                for href,label in found:
                    absolute=urljoin(record['final_url'],href)
                    links.append({'parent_id':ident,'parent_sha256':record['sha256'],'url':absolute,'label':label})
            except Exception as exc:
                record.update(status='ACQUISITION_FAILED',error=repr(exc))
                if target.exists():target.rename(target.with_suffix('.partial'))
        records.append(record);print('DOCUMENT',ident,record['status'],flush=True)
    # Trusted as previously collected bytes only; no new authority or semantic conclusion.
    for item in pins['inherited_texts']:
        path=docs/(item['id']+'_inherited.txt');path.write_bytes(item['text'].encode('utf-8'))
        check(sha(path)==item['text_sha256'],'Inherited text snapshot mismatch')
        record={'id':item['id']+'_inherited','origin':'ACCEPTED_NB02_TEXT_SNAPSHOT','url':item['url'],
                'original_html_sha256_not_reacquired':item['html_sha256'],'status':'INHERITED_REQUIRES_REVIEW','scope':item['scope']}
        ingest(record['id'],path,record);records.append(record)
    candidates=[]
    for link in links:
        host=urlparse(link['url']).hostname or ''
        # Only document links discovered on the original publisher/project pages are followed.
        if link['parent_id'] in ['publisher','ukpn'] and link['url'].lower().split('?')[0].endswith('.pdf') and host.endswith(('ukpowernetworks.co.uk','cloudfront.net','london.gov.uk')):
            label=link['label'].lower();priority=sum(x in label for x in ['smart meter','time-of-use','time of use','it architecture','closedown','summary'])
            candidates.append({**link,'priority':priority})
    candidates=sorted({x['url']:x for x in candidates}.values(),key=lambda x:(-x['priority'],x['url']))
    for i,link in enumerate(candidates[:config['max_linked_pdfs']]):
        record={'id':f'linked_{i:02d}','origin':'LINKED_FROM_ORIGINAL_PROJECT','scope':'Report candidate; exact-release applicability requires review',**link}
        target=docs/(record['id']+'.pdf')
        try:
            record.update(get_document(link['url'],target,config['max_document_mib']*1024**2,deadline));record['status']='ACQUIRED_REQUIRES_REVIEW'
            check(target.read_bytes()[:4]==b'%PDF','Linked PDF returned non-PDF body');ingest(record['id'],target,record)
        except Exception as exc:
            record.update(status='ACQUISITION_FAILED',error=repr(exc))
            if target.exists():target.rename(target.with_suffix('.partial'))
        records.append(record);print('REPORT',record['id'],record['status'],flush=True)
    if config['authority_document_root']:
        root=Path(config['authority_document_root']);check(root.is_dir(),'authority_document_root missing')
        supplied=sorted(p for p in root.rglob('*') if p.suffix.lower() in ['.pdf','.html','.htm','.txt','.eml'] and p.is_file())
        check(len(supplied)<=30,'Too many supplied documents')
        for i,src in enumerate(supplied):
            check(src.stat().st_size<=config['max_document_mib']*1024**2,'Supplied document exceeds cap')
            ident=f'supplied_{i:02d}';target=docs/(ident+src.suffix.lower());target.write_bytes(src.read_bytes())
            record={'id':ident,'origin':'USER_SUPPLIED','source_path':str(src),'scope':'Requires authorship and original-release mapping review','status':'SUPPLIED_REQUIRES_REVIEW'}
            ingest(ident,target,record);records.append(record)
    dump(out/'document_inventory.json',records);dump(out/'discovered_links.json',links);dump(out/'linked_pdf_candidates.json',candidates)
    rows_csv(out/'candidate_excerpts.csv',hits,['document_id','document_sha256','location','line','category','excerpt','excerpt_character_start','text_file','text_sha256','interpretation'])
    return records,hits

def valid_instants(value):
    zone=ZoneInfo('Europe/London');instants=set()
    for fold in [0,1]:
        candidate=value.replace(tzinfo=zone,fold=fold).astimezone(timezone.utc)
        if candidate.astimezone(zone).replace(tzinfo=None)==value:instants.add(candidate)
    return sorted(instants)

def clock_fixture_checks():
    rows=[]
    for day,expected in [(date(2013,3,31),46),(date(2013,10,27),50),(date(2013,6,1),48)]:
        count=sum(len(valid_instants(datetime.combine(day,datetime.min.time())+timedelta(minutes=30*k))) for k in range(48))
        check(count==expected,'Europe/London synthetic clock-rule check')
        rows.append({'check':'SYNTHETIC_LOCAL_DAY_'+str(day),'expected':expected,'observed':count,'status':'PASS','scope':'ZoneInfo rule test; does not identify London CSV clock'})
    return rows

def clock_diagnostics(spark,root,pins,out):
    from pyspark.sql import functions as F
    first=datetime.fromisoformat(pins['source_range']['first']).date();last=datetime.fromisoformat(pins['source_range']['last']).date()
    dates=[]
    for year in range(first.year,last.year+1):
        for m in [3,10]:
            d=date(year,m,calendar.monthrange(year,m)[1]);d-=timedelta(days=(d.weekday()-6)%7)
            for offset in range(-2,3):
                q=d+timedelta(days=offset)
                if first<=q<=last:dates.append((q,d,'spring' if m==3 else 'autumn',offset))
    check(bool(dates),'No source dates near UK transitions')
    lookup=[]
    for day,transition,kind,offset in dates:
        expected=sum(len(valid_instants(datetime.combine(day,datetime.min.time())+timedelta(minutes=30*k))) for k in range(48))
        for slot in range(48):
            value=datetime.combine(day,datetime.min.time())+timedelta(minutes=slot*30);n=len(valid_instants(value))
            lookup.append((str(day),str(transition),kind,offset,slot,expected,'NONEXISTENT' if n==0 else 'AMBIGUOUS' if n==2 else 'UNIQUE'))
    lut=spark.createDataFrame(lookup,'source_date STRING,transition_date STRING,transition STRING,day_offset INT,slot INT,expected_local_intervals INT,local_hypothesis_status STRING')
    base=spark.read.parquet(str(root/'silver')).select('meter_id','source_timestamp','tariff','raw_multiplicity')
    base=base.withColumn('source_date',F.to_date('source_timestamp').cast('string')).filter(F.col('source_date').isin(sorted({str(x[0]) for x in dates})))
    base=base.withColumn('slot',(F.hour('source_timestamp')*2+F.minute('source_timestamp')/30).cast('int'))
    joined=base.join(F.broadcast(lut),['source_date','slot'],'inner')
    slots=joined.groupBy('source_date','transition_date','transition','day_offset','slot','expected_local_intervals','local_hypothesis_status','tariff').agg(F.count('*').alias('accepted_rows'),F.countDistinct('meter_id').alias('meters'),F.sum(F.col('raw_multiplicity')-1).alias('collapsed_extra_rows'))
    csv_frame(out/'transition_slot_hypotheses.csv',slots.orderBy('source_date','slot','tariff'))
    daily=joined.groupBy('meter_id','source_date','transition_date','transition','day_offset','expected_local_intervals','tariff').agg(F.count('*').alias('unique_source_slots'),F.sum('raw_multiplicity').alias('raw_multiplicity_rows'),F.sum(F.when(F.col('local_hypothesis_status')=='NONEXISTENT',1).otherwise(0)).alias('rows_at_nonexistent_local_labels'),F.sum(F.when(F.col('local_hypothesis_status')=='AMBIGUOUS',1).otherwise(0)).alias('rows_at_ambiguous_local_labels'))
    csv_frame(out/'transition_meter_days.csv',daily.orderBy('source_date','meter_id'))
    distribution=daily.groupBy('source_date','expected_local_intervals','unique_source_slots','raw_multiplicity_rows','tariff').count().withColumnRenamed('count','meter_days')
    csv_frame(out/'transition_day_distribution.csv',distribution.orderBy('source_date','unique_source_slots'))
    summary=joined.groupBy('local_hypothesis_status','tariff').agg(F.count('*').alias('accepted_rows'),F.sum(F.col('raw_multiplicity')-1).alias('collapsed_extra_rows'))
    csv_frame(out/'clock_hypothesis_summary.csv',summary.orderBy('local_hypothesis_status','tariff'))
    dump(out/'clock_diagnostic_scope.json',{'dates':len(dates),'label_hypothesis':'Point labels interpreted as Europe/London local times versus fixed clock; interval endpoints still unknown',
         'not_a_semantic_certificate':True,'duplicate_warning':'Equal records already collapsed in Silver. Multiplicity preserves count but cannot recover two physical intervals with identical values and identical naive labels.',
         'inference_warning':'Inconsistency with an untreated local clock is not proof of UTC; publishers may have transformed data before release.'})
    return len(dates)

@contextmanager
def reference_stream(path,member):
    if zipfile.is_zipfile(path):
        with zipfile.ZipFile(path) as z:
            names=[x for x in z.namelist() if x.lower().endswith('.csv')]
            check(member in names if member else len(names)==1,'Set reference_zip_member to one CSV member')
            chosen=member or names[0]
            with z.open(chosen) as raw:
                with io.TextIOWrapper(raw,encoding='utf-8-sig',newline='') as stream:yield stream,chosen
    else:
        with Path(path).open(encoding='utf-8-sig',newline='') as stream:yield stream,Path(path).name

def reference_alignment(spark,root,config,out):
    if not config['reference_csv_or_zip']:
        dump(out/'reference_alignment.json',{'status':'NOT_RUN_REFERENCE_NOT_ATTACHED','scope':'Optional related2013Standard comparison; absence does not constitute a technical execution failure','build_authorized':False});return False
    from pyspark.sql import functions as F
    path=Path(config['reference_csv_or_zip']);check(path.is_file(),'Reference file missing')
    target=out/'reference_selected_rows.csv';n=0;nulls=0;time_rows=0;earliest=None;latest=None
    with reference_stream(path,config['reference_zip_member']) as (stream,member):
        reader=csv.reader(stream);header=[x.strip() for x in next(reader)];check(header[0].lower()=='datetime','Expected documented wide reference CSV: DateTime then meter IDs')
        ids=[s.strip() for s in header[1:]];check(len(set(ids))==len(ids) and all(re.fullmatch(r'MAC\d+',s) for s in ids),'Unexpected/duplicate reference household columns')
        ordered=sorted(ids,key=lambda s:hashlib.sha256((str(config['seed'])+'|'+s).encode()).hexdigest());selected=ordered[:config['reference_meter_count']]
        indexes=[(header.index(m),m) for m in selected]
        with target.open('w',encoding='utf-8',newline='') as f:
            writer=csv.writer(f);writer.writerow(['meter_id','reference_timestamp','reference_kwh'])
            for row in reader:
                check(len(row)==len(header),'Malformed reference CSV row');time_rows+=1;check(time_rows<=config['reference_max_time_rows'],'Reference time-row cap exceeded; not silently truncated')
                ts=datetime.fromisoformat(row[0].strip());check(ts.tzinfo is None,'Reference unexpectedly contains offsets')
                check(ts.second==0 and ts.microsecond==0 and ts.minute in [0,30],'Reference timestamp off half-hour grid')
                earliest=ts if earliest is None else min(earliest,ts);latest=ts if latest is None else max(latest,ts)
                for idx,meter in indexes:
                    token=row[idx].strip()
                    if token.lower() in ['','null','nan','na']:nulls+=1;continue
                    value=float(token);check(math.isfinite(value) and value>=0,'Invalid finite/nonnegative reference consumption')
                    writer.writerow([meter,ts.isoformat(sep=' '),repr(value)]);n+=1
    check(n>0,'No finite selected reference readings')
    ref=spark.read.schema('meter_id STRING,reference_timestamp TIMESTAMP_NTZ,reference_kwh DOUBLE').option('header',True).csv(str(target))
    check(ref.count()==n,'Reference staging row count differs')
    check(ref.groupBy('meter_id','reference_timestamp').count().filter('count > 1').limit(1).count()==0,'Reference has duplicate selected keys')
    source=spark.read.parquet(str(root/'silver')).filter(F.col('meter_id').isin(selected)).filter((F.col('source_timestamp')>=F.lit(str(earliest-timedelta(hours=1))).cast('timestamp_ntz'))&(F.col('source_timestamp')<=F.lit(str(latest+timedelta(hours=1))).cast('timestamp_ntz'))).select('meter_id','source_timestamp','energy_kwh','tariff')
    offsets=spark.createDataFrame([(x,) for x in [-60,-30,0,30,60]],'shift_minutes INT')
    probes=ref.crossJoin(F.broadcast(offsets)).withColumn('source_lookup_timestamp',F.expr('reference_timestamp + make_interval(0,0,0,0,0,shift_minutes,0)')).alias('r')
    matched=probes.join(source.alias('s'),(F.col('r.meter_id')==F.col('s.meter_id'))&(F.col('r.source_lookup_timestamp')==F.col('s.source_timestamp')),'left')
    ok=F.abs(F.col('reference_kwh')-F.col('energy_kwh')) <= F.lit(1e-9)+F.lit(1e-9)*F.abs(F.col('reference_kwh'))
    alignment=matched.groupBy('shift_minutes').agg(F.count('*').alias('reference_rows'),F.count('energy_kwh').alias('source_key_matches'),F.sum(F.when(ok,1).otherwise(0)).alias('energy_matches_at_tolerance'),F.max(F.abs(F.col('reference_kwh')-F.col('energy_kwh'))).alias('max_abs_kwh_difference'))
    csv_frame(out/'reference_offset_alignment.csv',alignment.orderBy('shift_minutes'))
    exact=matched.filter(F.col('shift_minutes')==0).groupBy(F.col('r.meter_id').alias('meter_id')).agg(F.count('*').alias('reference_rows'),F.count('energy_kwh').alias('source_key_matches'),F.sum(F.when(ok,1).otherwise(0)).alias('energy_matches_at_tolerance'),F.collect_set('tariff').alias('source_tariffs'))
    csv_frame(out/'reference_zero_shift_by_meter.csv',exact.orderBy('meter_id'))
    dump(out/'reference_alignment.json',{'status':'MEASURED_SELECTED_REFERENCE_ALIGNMENT_NOT_TIME_APPROVAL','reference_path':str(path),'reference_file_sha256':sha(path),'zip_member':member,'header_meter_count':len(ids),'selected_meters':selected,'selection':'SHA256(seed|meter ID) prefix; not chosen by match score','selected_finite_rows':n,'selected_nulls':nulls,'time_rows':time_rows,'first':earliest,'last':latest,'relative_tolerance':1e-9,'absolute_tolerance_kwh':1e-9,'limits':'Related-release selected meters only; equal readings at equal labels support identity but do not prove interval meaning, release-wide clock, or transformation provenance. Zero/constant loads can match multiple offsets.','build_authorized':False})
    return True

def write_decision(out,pins,documents,reference_ran):
    claims=[
        ('clock_original_csv','PENDING_SEMANTIC_REVIEW','Explicit clock statement plus applicability to original file/years/tariffs'),
        ('interval_start_or_end','PENDING_SEMANTIC_REVIEW','Interval endpoint statement applicable to original file'),
        ('duplicate_semantics','PENDING_SEMANTIC_REVIEW','Distinguish duplicated delivery from repeated local-clock physical intervals'),
        ('related_release_mapping','MEASURED_SUBSET_ONLY' if reference_ran else 'NOT_MEASURED','Reference/source transformation and scope; subset alignment alone is insufficient'),
        ('clock_rule_implementation','SYNTHETIC_TESTED','46/48/50 calendar fixtures do not certify source encoding'),
    ]
    rows_csv(out/'claim_evidence_matrix.csv',[{'claim':c,'status':s,'required_to_close':r,'automatic_approval':False} for c,s,r in claims],['claim','status','required_to_close','automatic_approval'])
    dump(out/'TIME_POLICY_CANDIDATE.json',{'status':'DRAFT_REQUIRES_SOURCE_REVIEW','source_data_manifest_sha256':pins['data_files_manifest_sha256'],
      'source_csv_sha256':pins['source_csv_sha256'],'approved_for_windows':False,'clock':None,'interval_label':None,
      'forecast_origin_and_availability':None,'duplicate_policy':None,'ambiguous_nonexistent_time_policy':None,
      'elapsed_lag_definition':None,'calendar_feature_clock':None,
      'warning':'Not accepted by NB04; do not fill FIXED_UTC or change approved_for_windows merely to bypass a gate.'})
    dump(out/'SOURCE_REVIEW_TEMPLATE.json',{'source_data_manifest_sha256':pins['data_files_manifest_sha256'],'reviewer':None,'reviewed_utc':None,
      'claims':[{'claim':c,'document_id':None,'document_sha256':None,'page_or_line':None,'supporting_excerpt':None,'applies_to_original_csv_because':None,'contradictions_and_limits':None,'conclusion':None} for c,_,_ in claims],
      'final_decision':'UNRESOLVED','scope_note':'Review is scientific assessment, not an administrative user permission. Template is not executable approval.'})
    dump(out/'BUILD_READINESS.json',{'status':'EVIDENCE_COLLECTED_REVIEW_REQUIRED','approved_for_windows':False,'automatic_time_policy_sha256':None,
      'reason':'Document acquisition and empirical patterns cannot establish release semantics automatically.',
      'next_actions':['Review candidate excerpts in original documents and establish applicability','Accept source-clock and duplicate policy or log a scientifically justified protocol revision with explicit assumptions','Implement/test accepted mapping then pin policy and regenerate NB04; never edit an immutable pin to force PASS'],
      'cannot_guarantee_all_evidence_exists':True})

def run(config,pins):
    run_id='RENEWAL_02B_'+datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%S_%fZ');base=Path(config['output_root']);base.mkdir(parents=True,exist_ok=True);out=base/run_id;out.mkdir();started=time.perf_counter();spark=None;rc=0
    dump(out/'config.json',config);dump(out/'input_pins.json',pins)
    try:
        root,marker=resolve(config,pins);dump(out/'resolved_input.json',{'data_root':str(root),'marker':marker});verified=verify_files(root,pins,out)
        rows_csv(out/'synthetic_clock_checks.csv',clock_fixture_checks(),['check','expected','observed','status','scope'])
        docs,hits=collect(config,pins,out)
        from pyspark.sql import SparkSession
        spark=(SparkSession.builder.master(config['spark_master']).appName('Renewal02BTimeEvidence').config('spark.driver.memory','6g').config('spark.sql.session.timeZone','UTC').config('spark.sql.shuffle.partitions',str(config['shuffle_partitions'])).getOrCreate())
        dump(out/'environment.json',{'python':sys.version,'platform':platform.platform(),'spark':spark.version,'spark_conf':dict(spark.sparkContext.getConf().getAll()),'source_clock_claim':'NTZ unchanged; engine UTC is not evidence of source UTC'})
        days=clock_diagnostics(spark,root,pins,out);reference=reference_alignment(spark,root,config,out);spark.stop();spark=None
        write_decision(out,pins,docs,reference)
        from time_evidence_results import figures
        figures(out)
        result={'status':'COLLECTED_02B_EVIDENCE_REQUIRES_SEMANTIC_REVIEW','verified_parquet_files':verified,'transition_neighbourhood_days':days,'documents_acquired':sum(x['status']=='ACQUIRED_REQUIRES_REVIEW' for x in docs),'document_acquisition_failures':sum(x['status']=='ACQUISITION_FAILED' for x in docs),'candidate_excerpts':len(hits),'reference_alignment_run':reference,'approved_for_windows':False,'source_modified':False,'training_performed':False}
    except Exception as exc:
        rc=2;(out/'traceback.txt').write_text(traceback.format_exc(),encoding='utf-8');print(traceback.format_exc(),flush=True);result={'status':'BLOCKED_02B_TECHNICAL_FAILURE','error':repr(exc),'approved_for_windows':False}
    finally:
        if spark is not None:spark.stop()
    result['elapsed_seconds_before_packaging']=time.perf_counter()-started;dump(out/'summary.json',result)
    for name in ['time_evidence_closeout.py','time_evidence_results.py','time_data_audit.py']:
        p=Path(__file__).with_name(name)
        if p.is_file():(out/name).write_bytes(p.read_bytes())
    files=[{'path':p.relative_to(out).as_posix(),'bytes':p.stat().st_size,'sha256':sha(p)} for p in sorted(out.rglob('*')) if p.is_file()]
    dump(out/'MANIFEST.json',{'files':files,'self_excluded':True})
    archive=base/(run_id+'_EVIDENCE.zip')
    with zipfile.ZipFile(archive,'w',zipfile.ZIP_DEFLATED) as z:
        for p in sorted(out.rglob('*')):
            if p.is_file():z.write(p,run_id+'/'+p.relative_to(out).as_posix())
    dump(config['result_pointer_path'],{'evidence_directory':str(out),'evidence_zip':str(archive),'status':result['status']})
    print(json.dumps(result,indent=2),'\nSEND ZIP:',archive,flush=True);return rc

if __name__=='__main__':sys.exit(run(*[json.loads(Path(p).read_text(encoding='utf-8')) for p in sys.argv[1:3]]))
