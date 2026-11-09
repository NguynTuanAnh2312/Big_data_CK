"""Rebuild a new London source table. No legacy cache or model is consumed."""
from pathlib import Path
from datetime import datetime, timezone
import csv, hashlib, json, os, platform, shutil, sys, time, traceback, zipfile, zlib
from contextlib import contextmanager
from urllib.request import Request, urlopen
from urllib.parse import urlparse
from zip_stream import decoder, open_member

def dump(path, value):
    Path(path).write_text(json.dumps(value, ensure_ascii=False, indent=2, allow_nan=False, default=str)+'\n', encoding='utf-8')

def csv_rows(path, dataframe):
    with Path(path).open('w',encoding='utf-8-sig',newline='') as f:
        writer=csv.DictWriter(f,fieldnames=dataframe.columns);writer.writeheader()
        for row in dataframe.toLocalIterator():writer.writerow(row.asDict())

def digest(path):
    h=hashlib.sha256(); crc=0; n=0
    with Path(path).open('rb') as f:
        for b in iter(lambda:f.read(8*1024*1024), b''):
            h.update(b); crc=zlib.crc32(b,crc); n+=len(b)
    return {'sha256':h.hexdigest(), 'bytes':n, 'crc32':crc & 0xffffffff}

def locate(config):
    if config.get('source_path'):
        p=Path(config['source_path'])
        if not p.is_file(): raise FileNotFoundError(p)
        return p
    root=Path(config['input_root'])
    choices=sorted(p for p in root.rglob('*') if p.is_file() and p.name.lower() in
                   ('lcl-fulldata.zip','cc_lcl-fulldata.csv','lcl-fulldata.csv'))
    if not choices: raise FileNotFoundError('No full official London source in Input; evidence ZIP is not source data')
    if len(choices)!=1:
        raise ValueError('Set source_path to ONE official full CSV or LCL-FullData.zip. '
                         'EVIDENCE ZIP and old cache are not source data. Found: '+str(choices))
    return choices[0]

def require(ok, message):
    if not ok: raise ValueError(message)

def disk_guard(root, required):
    free=shutil.disk_usage(root).free
    require(free>=required, f'Insufficient scratch disk: free={free}, required={required}')

def materialize(source, scratch, evidence, expected, sevenzip_path):
    record=digest(source)
    if source.suffix.lower()=='.zip':
        require(record['sha256']==expected['archive_sha256'], 'Official archive SHA256 differs; review source version, do not overwrite pin')
        with zipfile.ZipFile(source) as z:
            members=[i for i in z.infolist() if i.filename==expected['member']]
        require(len(members)==1,'Expected one official CSV member')
        info=members[0]
        require(info.file_size==expected['csv_bytes'] and info.CRC==expected['csv_crc32'], 'Official CSV header size/CRC mismatch')
        disk_guard(scratch, info.file_size+6*1024**3)
        exe=None
        if info.compress_type not in [0,8,12,14]: exe=decoder(evidence, sevenzip_path)
        decoded=scratch/'decoded_source.csv'
        with open_member(source,info,evidence,exe) as stream, decoded.open('xb') as dst:
            shutil.copyfileobj(stream,dst,8*1024*1024)
        decoded_record=digest(decoded)
        require(decoded_record['bytes']==info.file_size and decoded_record['crc32']==info.CRC,'Decoded CSV integrity failed')
        record.update(member=info.filename, compression_method=info.compress_type, decoded=decoded_record)
        return decoded,record,True
    require(record['bytes']==expected['csv_bytes'] and record['crc32']==expected['csv_crc32'], 'CSV does not match measured official member size/CRC; SHA256 is additionally recorded')
    return source,record,False

def source_frame(spark, path):
    from pyspark.sql import functions as F, types as T
    with Path(path).open(encoding='utf-8-sig',newline='') as f: header=next(csv.reader(f))
    require(len(header)==len(set(header)),'Duplicate header fields')
    def one(test):
        found=[h for h in header if test(h.strip().lower())]
        require(len(found)==1, 'Missing/ambiguous source column: '+str(header))
        return F.col('`'+found[0].replace('`','``')+'`')
    schema=T.StructType([T.StructField(h,T.StringType(),True) for h in header])
    df=spark.read.option('header',True).option('mode','FAILFAST').option('nullValue','__NO_AUTOMATIC_NULL_TOKEN__').schema(schema).csv(str(path))
    raw=df.select(F.trim(one(lambda s:s=='lclid')).alias('meter_id'),
                  F.trim(one(lambda s:s in ['datetime','tstp'])).alias('timestamp_text'),
                  F.trim(one(lambda s:'kwh' in s)).alias('energy_text'),
                  F.trim(one(lambda s:s=='stdortou')).alias('tariff'))
    parsed=raw.withColumn('source_timestamp',F.expr('try_cast(timestamp_text AS TIMESTAMP_NTZ)')).withColumn('energy_kwh',F.expr('try_cast(energy_text AS DOUBLE)'))
    invalid_energy=F.col('energy_kwh').isNull() | F.isnan('energy_kwh') | (F.abs(F.col('energy_kwh'))==float('inf'))
    fractional=F.regexp_extract('timestamp_text',r'\.(\d+)',1).rlike('[1-9]')
    off_grid=(~F.minute('source_timestamp').isin([0,30])) | (F.second('source_timestamp')!=0) | fractional
    offset=F.col('timestamp_text').rlike(r'(Z|[+-]\d\d:?\d\d)$')
    reason=(F.when(F.col('meter_id').isNull() | (F.col('meter_id')==''),'missing_meter')
        .when(offset,'explicit_offset_requires_review')
        .when(F.col('source_timestamp').isNull(),'invalid_timestamp')
        .when(invalid_energy,'invalid_energy')
        .when(F.col('energy_kwh')<0,'negative_energy')
        .when(off_grid,'off_half_hour_grid').otherwise('candidate'))
    return parsed.withColumn('row_reason',reason)

def canonical_keys(classified):
    from pyspark.sql import functions as F
    keys=classified.filter(F.col('row_reason')=='candidate').groupBy('meter_id','source_timestamp').agg(
        F.count('*').alias('raw_multiplicity'), F.min('energy_kwh').alias('min_energy'),
        F.max('energy_kwh').alias('max_energy'),
        F.countDistinct(F.coalesce('tariff',F.lit('__MISSING__'))).alias('tariff_variants'),
        F.min('tariff').alias('tariff'))
    return keys.withColumn('key_status',F.when((F.col('min_energy')!=F.col('max_energy')) | (F.col('tariff_variants')!=1),'conflict_quarantined').otherwise('accepted'))

def operate(config, protocol, out, data, scratch):
    from pyspark.sql import SparkSession, functions as F
    try:
        source=locate(config)
    except FileNotFoundError:
        if config.get('source_path') or not config.get('download_official_if_missing',False): raise
        disk_guard(scratch,16*1024**3)
        folder=data/'official_source';folder.mkdir()
        source=folder/'LCL-FullData.zip';partial=source.with_suffix('.zip.partial')
        url=protocol['source_pin']['official_url']
        print('DOWNLOADING_OFFICIAL_SOURCE',url,flush=True)
        acquired=0
        with urlopen(Request(url,headers={'User-Agent':'LondonAcademicResearch/1.0'}),timeout=120) as response, partial.open('xb') as dst:
            require(urlparse(response.geturl()).scheme=='https','HTTPS source required')
            final_url=response.geturl()
            for b in iter(lambda:response.read(8*1024*1024),b''):
                acquired+=len(b);require(acquired<=4*1024**3,'Official download exceeds 4GiB safety cap')
                dst.write(b)
                if acquired%(64*1024**2)==0:print('Downloaded MiB',acquired//1024**2,flush=True)
        require(digest(partial)['sha256']==protocol['source_pin']['archive_sha256'],'Downloaded archive SHA differs; source version review required')
        partial.rename(source)
        dump(out/'download_provenance.json',{'requested_url':url,'final_url':final_url,**digest(source)})
    print('SOURCE',source,flush=True)
    path,record,owned=materialize(source,scratch,out,protocol['source_pin'],config.get('sevenzip_path',''))
    dump(out/'source_manifest.json',{'path':str(source),**record,'clock':'source-naive coordinates; no UTC/BST conversion', 'historically_exposed':True})
    disk_guard(scratch,config['minimum_free_gib']*1024**3)
    spark=(SparkSession.builder.master(config['spark_master']).appName('LondonResearchRenewalSource')
        .config('spark.driver.memory',config.get('driver_memory','6g'))
        .config('spark.sql.session.timeZone','UTC')
        .config('spark.sql.ansi.enabled','true')
        .config('spark.sql.shuffle.partitions',str(config['shuffle_partitions']))
        .config('spark.local.dir',str(scratch/'spark'))
        .config('spark.sql.parquet.compression.codec','snappy')
        .config('spark.sql.adaptive.enabled','true').getOrCreate())
    try:
        dump(out/'environment.json',{'python':sys.version,'platform':platform.platform(),'spark':spark.version,
             'cpu_count':os.cpu_count(),'spark_conf':dict(spark.sparkContext.getConf().getAll()),
             'session_timezone':'UTC for engine reproducibility; source_timestamp is NTZ, NOT asserted UTC'})
        classified=source_frame(spark,path)
        reasons={r.row_reason:r['count'] for r in classified.groupBy('row_reason').count().collect()}
        raw_n=sum(reasons.values())
        dump(out/'row_quality.json',reasons)
        require(raw_n==protocol['source_pin']['rows'],'Measured source row count mismatch')
        print('ROW_QUALITY',reasons,flush=True)
        csv_rows(out/'row_quality_by_meter.csv',classified.groupBy('meter_id','row_reason').count().orderBy('meter_id','row_reason'))
        classified.filter(F.col('row_reason')!='candidate').write.mode('errorifexists').parquet(str(data/'quarantine_rows'))
        csv_rows(out/'quarantine_rows_preview.csv',spark.read.parquet(str(data/'quarantine_rows')).orderBy('row_reason','meter_id','timestamp_text','energy_text').limit(20))
        print('GROUPING_KEYS',flush=True)
        canonical_keys(classified).write.mode('errorifexists').parquet(str(scratch/'keys'))
        # All subsequent actions read materialized keys, so decoded temporary CSV can be removed.
        if owned:
            require(path.resolve().parent==scratch.resolve() and path.name=='decoded_source.csv','Unsafe temporary CSV path')
            path.unlink()
        keys=spark.read.parquet(str(scratch/'keys'))
        csv_rows(out/'key_quality_by_meter.csv',keys.groupBy('meter_id','key_status').agg(
            F.count('*').alias('keys'),F.sum('raw_multiplicity').alias('source_rows'),
            F.sum(F.col('raw_multiplicity')-1).alias('extra_rows_within_key')).orderBy('meter_id','key_status'))
        key_summary=keys.groupBy('key_status').agg(F.count('*').alias('keys'),F.sum('raw_multiplicity').alias('rows')).collect()
        ledger={r.key_status:{'keys':r['keys'],'rows':r['rows']} for r in key_summary}
        accepted=ledger.get('accepted',{'keys':0,'rows':0}); conflicts=ledger.get('conflict_quarantined',{'keys':0,'rows':0})
        require(accepted['keys']>0,'No accepted keys')
        rejected=raw_n-reasons.get('candidate',0); collapsed=accepted['rows']-accepted['keys']
        require(raw_n==rejected+conflicts['rows']+collapsed+accepted['keys'],'Row conservation failed')
        keys.filter(F.col('key_status')=='conflict_quarantined').write.mode('errorifexists').parquet(str(data/'quarantine_keys'))
        csv_rows(out/'quarantine_keys_preview.csv',keys.filter(F.col('key_status')=='conflict_quarantined').orderBy('meter_id','source_timestamp').limit(20))
        clean=keys.filter(F.col('key_status')=='accepted').select('meter_id','source_timestamp',F.col('min_energy').alias('energy_kwh'),'tariff','raw_multiplicity')
        clean=(clean.withColumn('year_month',F.date_format('source_timestamp','yyyy-MM'))
             .withColumn('meter_bucket',F.pmod(F.xxhash64('meter_id'),F.lit(16))))
        disk_guard(scratch,2*1024**3)
        print('WRITING_SILVER',flush=True)
        clean.repartition(config['output_partitions'],'year_month','meter_bucket').write.mode('errorifexists').partitionBy('year_month','meter_bucket').parquet(str(data/'silver'))
        silver=spark.read.parquet(str(data/'silver'))
        actual=silver.count(); require(actual==accepted['keys'],'Persisted Silver count mismatch')
        csv_rows(out/'silver_preview.csv',silver.orderBy('meter_id','source_timestamp').limit(20))
        coverage=silver.groupBy('year_month').agg(F.count('*').alias('rows'),F.countDistinct('meter_id').alias('meters'),F.min('source_timestamp').alias('first'),F.max('source_timestamp').alias('last')).orderBy('year_month').collect()
        # No target distribution, errors or future model metrics are used to select dates.
        dump(out/'monthly_coverage.json',[r.asDict() for r in coverage])
        per_meter=silver.groupBy('meter_id').agg(F.count('*').alias('accepted_keys'),
            F.min('source_timestamp').alias('first'),F.max('source_timestamp').alias('last'),
            F.sum(F.when(F.col('energy_kwh')==0,1).otherwise(0)).alias('zero_keys'))
        per_meter=per_meter.withColumn('naive_span_slots',((F.unix_timestamp('last')-F.unix_timestamp('first'))/1800+1).cast('long'))
        per_meter=per_meter.withColumn('naive_missing_slots',F.col('naive_span_slots')-F.col('accepted_keys'))
        csv_rows(out/'source_coordinate_coverage_by_meter.csv',per_meter.orderBy('meter_id'))
        dump(out/'time_gate.json',{'status':'BLOCKED_PENDING_SEMANTIC_TIME_REVIEW',
            'windows_created':False,'training_authorized':False,
            'coverage_definition':'Counts within each meter observed min/max source-naive coordinate span; not physical elapsed-time coverage, not window eligibility; meters with no accepted key remain in row/key quality tables',
            'next_requirements':protocol.get('time_gate',{}).get('required',[])})
        totals=silver.agg(F.countDistinct('meter_id').alias('meters'),F.sum(F.when(F.col('energy_kwh')==0,1).otherwise(0)).alias('zero_rows'),F.min('source_timestamp').alias('first'),F.max('source_timestamp').alias('last')).first().asDict()
        dump(out/'row_ledger.json',{'raw_rows':raw_n,'rejected_rows':rejected,'conflict_rows':conflicts['rows'],'collapsed_duplicate_rows':collapsed,'silver_rows':actual,'key_groups':ledger,**totals})
        files=[]
        for f in sorted(data.rglob('*.parquet')):
            files.append({'path':f.relative_to(data).as_posix(),**digest(f)})
        dump(out/'data_files.json',files)
        marker={'status':'REBUILT_REQUIRES_CLOCK_AND_DUPLICATE_REVIEW','rows':actual,'meters':totals['meters'],
                'source_manifest_sha256':digest(out/'source_manifest.json')['sha256'],
                'data_files_manifest_sha256':digest(out/'data_files.json')['sha256'],
                'training_authorized_by_this_marker':False,'independent_test_created':False,
                'source_time_policy':'NTZ; no timezone assertion; no DST repair',
                'duplicate_policy':'Collapse exactly equal numeric energy and tariff within key, preserve multiplicity; quarantine conflicting keys; semantics still require review'}
        dump(data/'DATA_MANIFEST.json',marker)
        return {'status':'PASS_R01_SOURCE_REBUILD','row_ledger':json.loads((out/'row_ledger.json').read_text()),
                'data_path':str(data),'source_review_required':True,'training_performed':False,'test_metrics_read':False}
    finally:
        spark.stop()

def run(config, protocol):
    name='RENEWAL_01_'+datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%S_%fZ')
    root=Path(config['output_root']);root.mkdir(parents=True,exist_ok=True)
    out=root/name;data=root/(name+'_DATA');scratch=root/(name+'_SCRATCH')
    for folder in (out,data,scratch):folder.mkdir(exist_ok=False)
    dump(out/'config.json',config);dump(out/'protocol.json',protocol)
    started=time.perf_counter();result={};rc=0
    try:
        result=operate(config,protocol,out,data,scratch)
        from notebook_results import export_figures
        export_figures(out)
    except Exception as error:
        rc=2;result={'status':'BLOCKED_R01_SOURCE_REBUILD','error':repr(error),'training_performed':False}
        trace=traceback.format_exc();print(trace,flush=True);(out/'traceback.txt').write_text(trace,encoding='utf-8')
    result['seconds']=time.perf_counter()-started;dump(out/'summary.json',result)
    for source in ['source_rebuild.py','zip_stream.py','notebook_results.py']:
        p=Path(__file__).with_name(source)
        if p.is_file():(out/source).write_bytes(p.read_bytes())
    files=[{'path':f.name,**digest(f)} for f in sorted(out.iterdir()) if f.is_file()]
    dump(out/'MANIFEST.json',{'files':files,'self_hash_excluded':True})
    archive=root/(name+'_EVIDENCE.zip')
    with zipfile.ZipFile(archive,'w',zipfile.ZIP_DEFLATED) as z:
        for f in out.iterdir():
            if f.is_file():z.write(f,name+'/'+f.name)
    print(json.dumps(result,ensure_ascii=False,indent=2),flush=True)
    print('SEND ZIP:',archive,'\nKEEP DATA:',data,flush=True)
    if config.get('result_pointer_path'):
        dump(config['result_pointer_path'],{'evidence_directory':str(out),'evidence_zip':str(archive),'data_directory':str(data),'status':result['status']})
    return rc

if __name__=='__main__':
    sys.exit(run(json.loads(Path(sys.argv[1]).read_text()),json.loads(Path(sys.argv[2]).read_text())))
