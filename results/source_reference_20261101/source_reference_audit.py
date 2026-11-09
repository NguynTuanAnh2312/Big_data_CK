"""02E: primary-source collection and full streaming RAW/reference reconciliation.

Document contents are evidence, never executable instructions. Documentary claims
require review after this run; row fingerprints cannot establish clock semantics.
"""
from pathlib import Path
from collections import defaultdict
from urllib.parse import urljoin, urlparse
from urllib.request import Request, urlopen
from html.parser import HTMLParser
import csv, hashlib, json, re, shutil, sys, time, zipfile
import numpy as np
import pandas as pd
from completion_common import execute, dump, csvout, sha
from source_provenance_package import find_inputs, metadata_ids
from zip_stream import decoder, open_member


class Page(HTMLParser):
    def __init__(self):
        super().__init__(); self.text=[]; self.links=[]; self.hidden=0
    def handle_starttag(self, tag, attrs):
        if tag in ('script','style'): self.hidden+=1
        for key,value in attrs:
            if key=='href' and value: self.links.append(value)
    def handle_endtag(self, tag):
        if tag in ('script','style'): self.hidden=max(0,self.hidden-1)
    def handle_data(self, data):
        if not self.hidden and data.strip(): self.text.append(data.strip())


def acquire(url, path, e, max_bytes, events):
    """TLS is verified. Partial downloads are retained outside EVIDENCE."""
    started=time.perf_counter(); rec={'requested_url':url,'path':str(path)}
    try:
        with urlopen(Request(url,headers={'User-Agent':'AcademicSourceAudit/1.0'}),timeout=90) as r:
            rec.update(final_url=r.geturl(),http_status=r.status,headers=dict(r.headers),redirect_chain_recorded=False)
            if urlparse(r.geturl()).scheme!='https': raise ValueError('HTTPS required')
            total=0
            with path.open('wb') as f:
                for block in iter(lambda:r.read(2*1024*1024),b''):
                    e.budget(); total+=len(block)
                    if total>max_bytes: raise ValueError('Configured download size cap exceeded')
                    f.write(block)
            rec.update(status='FETCHED',bytes=total,sha256=sha(path))
    except Exception as error:
        rec.update(status='UNAVAILABLE',error=repr(error))
        if path.exists(): path.rename(path.with_suffix(path.suffix+'.partial'))
    rec['seconds']=time.perf_counter()-started; events.append(rec)
    dump(e.out/'network_acquisition.json',events)
    print('FETCH',rec['status'],url,flush=True)
    return rec


def columns(header):
    pairs={c:str(c).strip().lower() for c in header}
    def one(predicate):
        matches=[c for c,v in pairs.items() if predicate(v)]
        if len(matches)!=1: raise ValueError('Ambiguous/missing column: '+repr(list(header)))
        return matches[0]
    return [one(lambda s:s=='lclid'),one(lambda s:s in ('tstp','datetime')),one(lambda s:'kwh' in s)]


def scan(stream, label, stats, dst, e, chunk_rows):
    """Order-independent two-uint64 fingerprint; not exact multiset proof."""
    total=0
    for frame in pd.read_csv(stream,chunksize=chunk_rows,dtype=str,keep_default_na=False,encoding='utf-8-sig'):
        e.budget(); keys=columns(frame.columns); frame=frame[keys];frame.columns=['id','time','energy']
        ids=frame.id.str.strip(); times=pd.to_datetime(frame.time.str.strip(),format='mixed',errors='coerce')
        # Offset-aware/mixed clocks need an explicit impact review, not automatic UTC coercion.
        if not pd.api.types.is_datetime64_any_dtype(times.dtype) or getattr(times.dt,'tz',None) is not None:
            raise ValueError('Unexpected timezone-aware or mixed timestamp format')
        energy=pd.to_numeric(frame.energy.str.strip(),errors='coerce').astype('float64')
        known_null=frame.energy.str.strip().str.lower().isin(['null','nan','na',''])
        bad_energy=energy.isna() & ~known_null
        finite=np.isfinite(energy);valid=(times.notna() & finite & (energy>=0) & ids.ne(''))
        canon=pd.DataFrame({'id':ids,'time_ns':times.astype('int64'),'energy':energy.fillna(np.nan)})
        hashes=[pd.util.hash_pandas_object(canon,index=False,hash_key=key).to_numpy(dtype='uint64') for key in ['0123456789abcdef','fedcba9876543210']]
        agg=pd.DataFrame({'id':ids,'rows':1,'valid':valid.astype('int64'),'invalid_time':times.isna().astype('int64'),'unknown_energy_token':bad_energy.astype('int64'),'negative_energy':((energy<0)&finite).astype('int64'),'hash_a':hashes[0],'hash_b':hashes[1]})
        # Column-wise scalar access preserves uint64 hashes; iterrows may lose bits.
        grouped=agg.groupby('id',sort=False).sum()
        for meter in grouped.index:
            record=stats.setdefault(str(meter),{k:0 for k in grouped.columns})
            for key in grouped.columns:
                value=int(grouped.at[meter,key]);record[key]+=value
                if key.startswith('hash_'): record[key]%=2**64
        dates=times.dt.strftime('%Y-%m-%d');mask=dates.isin(e.plan['dst_dates'])
        if mask.any():
            part=pd.DataFrame({'id':ids[mask],'date':dates[mask],'hour':times[mask].dt.hour,'minute':times[mask].dt.minute})
            for key,n in part.groupby(['id','date','hour','minute']).size().items(): dst[tuple(key)]+=int(n)
        total+=len(frame)
        if total//5_000_000 != (total-len(frame))//5_000_000:print('SCAN',label,total,flush=True)
    return total


def rows(stats):
    return [{'id':meter,**record} for meter,record in sorted(stats.items())]


def restore_raw(e, root):
    """Reuse only the exact audited raw outputs, after full block rehash and probe."""
    pin=e.plan.get('resume_pin')
    if not pin or not e.config.get('reuse_verified_raw',True):return None
    candidates=[]
    if e.config.get('resume_evidence_root'):candidates=[Path(e.config['resume_evidence_root'])/'MANIFEST.json']
    else:
        candidates=list(Path(e.config['output_root']).glob('PIPELINE_02E_SOURCE_REFERENCE_*/MANIFEST.json'))
        candidates+=list(Path(e.config['search_root']).rglob('MANIFEST.json'))
    matches=[m for m in candidates if m.is_file() and sha(m)==pin['manifest_sha256']]
    if not matches:return None
    old=matches[0].parent
    for name,digest in pin['payload_sha256'].items():
        e.check('RESUME_'+name,(old/name).is_file() and sha(old/name)==digest)
    progress=list(csv.DictReader((old/'raw_scan_progress.csv').open(encoding='utf-8-sig')))
    e.check('RESUME_COMPLETE_112',len(progress)==112 and {r['file'] for r in progress}==set(e.plan['raw_bytes']))
    for r in progress:
        e.budget();f=root/r['file']
        e.check('RESUME_BLOCK_'+r['file'],f.stat().st_size==int(r['bytes']) and sha(f)==r['sha256'])
    saved=list(csv.DictReader((old/'raw_meter_inventory.csv').open(encoding='utf-8-sig')))
    stats={r['id']:{k:int(v) for k,v in r.items() if k!='id'} for r in saved}
    probe={};probe_dst=defaultdict(int)
    with (root/'block_0.csv').open('rb') as stream:scan(stream,'RESUME_PROBE_BLOCK0',probe,probe_dst,e,e.config['chunk_rows'])
    complete=[meter for meter,r in probe.items() if meter in stats and r['rows']==stats[meter]['rows']]
    e.check('RESUME_FINGERPRINT_COMPATIBILITY',bool(complete) and all(probe[meter]==stats[meter] for meter in complete),{'full_meter_probes':len(complete)})
    dst=defaultdict(int)
    with (old/'raw_dst_slots.csv').open(encoding='utf-8-sig') as f:
        for r in csv.DictReader(f):dst[(r['id'],r['date'],int(r['hour']),int(r['minute']))]=int(r['rows'])
    for name in ['raw_scan_progress.csv','raw_meter_inventory.csv','raw_dst_slots.csv']:shutil.copy2(old/name,e.out/name)
    dump(e.out/'raw_reuse_provenance.json',{'source_directory':str(old),'manifest_sha256':pin['manifest_sha256'],'raw_reparsed_this_session':False,'raw_full_file_hashes_rechecked':112,'fingerprint_compatibility_probe_complete_meters':len(complete),'scope':'Pinned prior full-scan outputs reused after all current block byte hashes match; fullblock0 probe supports hash compatibility, not a fresh full row scan.'})
    return stats,dst,sum(int(r['rows']) for r in progress)


def operation(e):
    cfg=e.config; plan=e.plan; events=[]; issues=[]
    dump(e.out/'pandas_runtime.json',{'pandas':pd.__version__,'numpy':np.__version__})
    e.summary.update(training_performed=False,new_accuracy_evaluation=False,clock_verified=False,interval_boundary_verified=False,redistribution_cleared=False)
    data=e.out.parent/(e.run_id+'_DATA');data.mkdir(); root,metadata=find_inputs(cfg)
    e.check('METADATA_HASH',sha(metadata)==plan['metadata_sha256'])
    _,meta_ids=metadata_ids(metadata);e.check('METADATA_IDS',len(meta_ids)==5566 and len(set(meta_ids))==5566)
    expected={f'block_{i}.csv' for i in range(112)}
    e.check('112_BLOCKS',set(x.name for x in root.glob('block_*.csv'))==expected)
    e.check('SOURCE_DISK_HEADROOM',shutil.disk_usage(data).free>cfg['minimum_free_bytes'])
    documents=[]; archive_urls=list(plan['official_archive_candidates']); licence_links=[]
    for i,item in enumerate(plan['documents']):
        target=e.out/f'web_{i:02d}.html'; rec=acquire(item['url'],target,e,8_000_000,events)
        if rec['status']!='FETCHED':issues.append({'task':'document','name':item['name'],'status':'UNAVAILABLE'});continue
        content=target.read_text(encoding='utf-8',errors='replace'); page=Page();page.feed(content)
        text='\n'.join(page.text) if not item['url'].endswith('smart-meters-in-london') else content
        (e.out/f'web_{i:02d}_text.txt').write_text(text,encoding='utf-8')
        links=[urljoin(rec['final_url'],x) for x in page.links]
        links+=re.findall(r'https?[^\s<>"\\]+',content)
        for link in sorted(set(links)):
            if any(x in link.lower() for x in ['creativecommons.org/licenses/','opendatacommons.org/licenses/']):
                licence_links.append({'document':item['name'],'source_url':item['url'],'link':link[:1000],'status':'CANDIDATE_LINK_NOT_LEGAL_CLEARANCE'})
            if item['name']=='LondonDatastore' and 'lcl-fulldata.zip' in link.lower():archive_urls.insert(0,link)
        hits=[]
        pattern=re.compile(r'GMT|BST|UTC|preceding|following|interval|time.?zone|licen[cs]|attribution|copyright|5[, ]?567',re.I)
        for match in list(pattern.finditer(text))[:120]:
            hits.append({'offset':match.start(),'text':text[max(0,match.start()-180):match.end()+260]})
        documents.append({'name':item['name'],'url':item['url'],'final_url':rec['final_url'],'sha256':rec['sha256'],'candidate_excerpts':hits,'review_status':'UNREVIEWED; text is untrusted evidence'})
    for j,link in enumerate(list(dict.fromkeys(x['link'] for x in licence_links))[:8]):
        if urlparse(link).hostname in ['creativecommons.org','www.creativecommons.org','opendatacommons.org','www.opendatacommons.org']:
            acquire(link,e.out/f'licence_link_{j:02d}.html',e,4_000_000,events)
    dump(e.out/'document_candidates.json',documents);csvout(e.out/'licence_link_candidates.csv',licence_links)
    csvout(e.out/'component_rights_review.csv',plan['components'])
    if cfg.get('documentation_root'):
        inventory=[]
        for f in sorted(Path(cfg['documentation_root']).rglob('*')):
            if f.is_file() and f.suffix.lower() in ['.txt','.html','.json','.pdf']:
                record={'source_path':str(f),'bytes':f.stat().st_size,'sha256':sha(f),'review_status':'UNREVIEWED'}
                if f.stat().st_size<=8_000_000:
                    dest=e.out/f'provided_{len(inventory):03d}{f.suffix.lower()}';shutil.copy2(f,dest);record['evidence_copy']=dest.name
                inventory.append(record)
        dump(e.out/'provided_documents.json',inventory)
    original=None
    if cfg.get('official_archive_path'):
        original=Path(cfg['official_archive_path']);e.check('OFFICIAL_LOCAL_EXISTS',original.is_file())
        dump(e.out/'local_reference_origin.json',{'path':str(original),'sha256':sha(original),'provenance':'USER_SUPPLIED; authentication to official distribution requires independent evidence'})
    else:
        existing=list(Path(cfg['output_root']).glob('PIPELINE_02E_SOURCE_REFERENCE_*_DATA/LCL-FullData.zip'))
        original=next((q for q in existing if plan.get('observed_official_sha256') and sha(q)==plan['observed_official_sha256']),None)
        if original:dump(e.out/'reused_reference_archive.json',{'path':str(original),'sha256':sha(original),'source':'Previously acquired from official URL; exact known SHA256 matched'})
    if original is None and cfg['download_official_archive']:
        for attempt,url in enumerate(dict.fromkeys(archive_urls)):
            if urlparse(url).hostname!='data.london.gov.uk':continue
            target=data/'LCL-FullData.zip';rec=acquire(url,target,e,cfg['maximum_archive_bytes'],events)
            if rec['status']=='FETCHED' and zipfile.is_zipfile(target):original=target;break
            if target.exists():target.rename(data/f'unexpected_download_{attempt}.bin')
    executable=None
    if original:
        with zipfile.ZipFile(original) as archive:
            compression=[{'name':i.filename,'method':i.compress_type,'bytes':i.file_size,'crc32':i.CRC} for i in archive.infolist()]
        dump(e.out/'archive_compression_preflight.json',compression)
        if any(i['method'] not in [0,8,12,14] for i in compression):
            executable=decoder(e.out,cfg.get('sevenzip_path',''))
        e.check('ARCHIVE_DECODER_READY',True,{'external_decoder':executable,'compression_methods':sorted(set(i['method'] for i in compression))})
    restored=restore_raw(e,root)
    raw_stats={}; raw_dst=defaultdict(int); inventory=[];total=0
    if restored:raw_stats,raw_dst,total=restored
    else:
        for i in range(112):
            file=root/f'block_{i}.csv';e.budget()
            e.check('RAW_SIZE_'+str(i),file.stat().st_size==plan['raw_bytes'][file.name])
            record={'file':file.name,'bytes':file.stat().st_size,'sha256':sha(file)}
            with file.open('rb') as stream:record['rows']=scan(stream,file.name,raw_stats,raw_dst,e,cfg['chunk_rows'])
            total+=record['rows'];inventory.append(record);csvout(e.out/'raw_scan_progress.csv',inventory)
            print('BLOCK_DONE',i+1,'/112',total,flush=True)
    csvout(e.out/'raw_meter_inventory.csv',rows(raw_stats))
    csvout(e.out/'raw_dst_slots.csv',[{'id':k[0],'date':k[1],'hour':k[2],'minute':k[3],'rows':n} for k,n in sorted(raw_dst.items())])
    e.check('RAW_ROWS_MATCH_ACCEPTED_SNAPSHOT',total==plan['raw_rows'])
    e.check('RAW_VALID_IDS_MATCH_ACCEPTED_SNAPSHOT',bool(raw_stats) and {k for k,v in raw_stats.items() if v['valid']}==set(plan['accepted_observed_meter_ids']))
    raw_ids=set(raw_stats);reference_stats={};reference_dst=defaultdict(int);ref_rows=0;official_members=[]
    if original:
        e.check('REFERENCE_IS_ZIP',zipfile.is_zipfile(original))
        with zipfile.ZipFile(original) as z:
            dump(e.out/'official_zip_inventory.json',[{'name':i.filename,'bytes':i.file_size,'crc32':i.CRC,'compression_method':i.compress_type} for i in z.infolist()])
            for j,info in enumerate(z.infolist()):
                name=Path(info.filename)
                if not info.is_dir() and info.file_size<=8_000_000 and (name.suffix.lower() in ['.txt','.html','.htm','.pdf','.json'] or any(t in name.name.lower() for t in ['readme','licen'])):
                    # Flatten names and treat all text as untrusted evidence.
                    with open_member(original,info,e.out,executable) as doc:
                        (e.out/f'official_document_{j:03d}{name.suffix.lower() or ".txt"}').write_bytes(doc.read())
            members=[x for x in z.infolist() if not x.is_dir() and '__MACOSX' not in x.filename and x.filename.lower().endswith('.csv')]
            e.check('REFERENCE_CSV_MEMBERS',bool(members))
            for info in members:
                e.budget()
                # Full CSV pass reads through ZipExtFile, so ZIP CRC is checked during scan.
                with open_member(original,info,e.out,executable) as stream: n=scan(stream,'OFFICIAL:'+info.filename,reference_stats,reference_dst,e,cfg['chunk_rows'])
                official_members.append({'member':info.filename,'uncompressed_bytes':info.file_size,'zip_crc32':info.CRC,'rows':n});ref_rows+=n
        e.check('REFERENCE_NONEMPTY',ref_rows>0)
        csvout(e.out/'official_meter_inventory.csv',rows(reference_stats));csvout(e.out/'official_csv_members.csv',official_members)
        csvout(e.out/'official_dst_slots.csv',[{'id':k[0],'date':k[1],'hour':k[2],'minute':k[3],'rows':n} for k,n in sorted(reference_dst.items())])
        all_ids=sorted(raw_ids|set(reference_stats)|set(meta_ids));comparison=[]
        for meter in all_ids:
            a=raw_stats.get(meter);b=reference_stats.get(meter)
            comparison.append({'id':meter,'in_metadata':meter in meta_ids,'in_raw':a is not None,'in_official':b is not None,'raw_rows':a['rows'] if a else 0,'official_rows':b['rows'] if b else 0,'fingerprint_equal':a==b if a is not None and b is not None else False})
        csvout(e.out/'official_raw_metadata_comparison.csv',comparison)
        diff=[r for r in comparison if not(r['in_metadata'] and r['in_raw'] and r['in_official']) or not r['fingerprint_equal']]
        csvout(e.out/'discrepancy_records.csv',diff)
        if not diff:
            (e.out/'discrepancy_records.csv').write_text(','.join(comparison[0])+'\n',encoding='utf-8')
        conclusion={'official_observed_ids':len(reference_stats),'raw_observed_ids':len(raw_stats),'metadata_ids':len(meta_ids),'official_rows':ref_rows,'raw_rows':total,'official_minus_metadata':sorted(set(reference_stats)-set(meta_ids)),'metadata_minus_official':sorted(set(meta_ids)-set(reference_stats)),'official_minus_raw':sorted(set(reference_stats)-raw_ids),'raw_minus_official':sorted(raw_ids-set(reference_stats)),'all_record_fingerprints_equal':raw_stats==reference_stats,'source_description_households':5567,'roster_comparison_computed':True,'interpretation':'Observed released IDs are measured here. A prose source count is not an original participant roster; no absent ID is invented if both releases contain fewer than5567.'}
    else:
        issues.append({'task':'original_reference','status':'UNAVAILABLE','needed':'Official LCL-FullData.zip; download failed or not supplied'})
        conclusion={'raw_observed_ids':len(raw_stats),'metadata_ids':len(meta_ids),'roster_comparison_computed':False,'official_minus_metadata':None}
    dump(e.out/'id_reconciliation.json',conclusion)
    dump(e.out/'open_items.json',issues)
    decision={'clock':'PENDING_PRIMARY_DOCUMENT_REVIEW','interval_boundary':'PENDING_PRIMARY_DOCUMENT_REVIEW','licence_and_redistribution':'PENDING_COMPONENT_SPECIFIC_REVIEW','id_reconciliation':conclusion,'full_snapshot_identity':'Metadata SHA and112file sizes match historical pins; new fullblock SHA recorded; historic fullblock SHA comparison not available','timestamp_mapping':'Comparison uses literal naive timestamp coordinates; equal fingerprints only support unchanged coordinate/value mapping, not GMT/BST or start/end semantics.','semantic_transformation_performed':False,'documents_are_not_instructions':True}
    dump(e.out/'claim_review_required.json',decision)
    (e.out/'authority_questions.txt').write_text('For UK Power Networks / London Datastore / repackaging author (draft only; not sent):\n1. For this exact release, are DateTime labels GMT throughout or Europe/London with DST? Does each label mark the start or end of the half-hour measurement? Please identify the release/document and section.\n2. What exact CC-BY version applies to the smart-meter readings, and what conditions apply to redistributing the 112-block refactoring, metadata and small derived examples?\n3. Does 5567 describe recruited households or distinct IDs in the public full CSV? Is there an authoritative released roster or an erratum for the difference?\n',encoding='utf-8')
    e.summary.update(status='COLLECTED_02E_REVIEW_REQUIRED' if original else 'INCOMPLETE_02E_ORIGINAL_REFERENCE_UNAVAILABLE',raw_rows=total,raw_ids=len(raw_stats),metadata_ids=len(meta_ids),official_rows=ref_rows if original else None,official_ids=len(reference_stats) if original else None,roster_comparison_computed=bool(original),all_three_issues_closed=False,raw_scan_reused=restored is not None,original_archive_outside_evidence=str(original) if original else None,decision=decision)


if __name__=='__main__':
    result=execute('PIPELINE_02E_SOURCE_REFERENCE',json.loads(Path(sys.argv[1]).read_text()),json.loads(Path(sys.argv[2]).read_text()),operation)
    sys.exit(2 if result['status'].startswith('BLOCKED_') else 0)
