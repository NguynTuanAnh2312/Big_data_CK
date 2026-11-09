"""Reconcile repackaged RAW/metadata and record unresolved documentation explicitly."""
from pathlib import Path
import csv,json,sys
from completion_common import execute,dump,csvout,sha

def raw_header(path):
 with Path(path).open('r',encoding='utf-8-sig',newline='') as f:return next(csv.reader(f))

def find_inputs(config):
 search=Path(config['search_root']);explicit=config.get('raw_root','')
 roots=[Path(explicit)] if explicit else sorted({p.parent for p in search.rglob('block_0.csv')},key=str)
 roots=[r for r in roots if (r/'block_0.csv').is_file() and 'tstp' in raw_header(r/'block_0.csv')]
 if len(roots)!=1:raise ValueError('Expected one112block halfhourly folder; set raw_root explicitly')
 metadata=Path(config['metadata_file']) if config.get('metadata_file') else None
 if metadata is None:
  choices=sorted(search.rglob('informations_households.csv'),key=str)
  if len(choices)!=1:raise ValueError('Expected informations_households.csv; set metadata_file explicitly')
  metadata=choices[0]
 return roots[0],metadata

def metadata_ids(path):
 with Path(path).open('r',encoding='utf-8-sig',newline='') as f:
  rows=list(csv.DictReader(f))
 if not rows or 'LCLid' not in rows[0]:raise ValueError('Missing metadataLCLid')
 return rows,[r['LCLid'].strip() for r in rows]

def operation(e):
 cfg=e.config;plan=e.plan;root,metadata=find_inputs(cfg)
 e.summary.update(training_performed=False,new_accuracy_evaluation=False,source_clock_verified=False,source_license_version_verified=False,source_vs_metadata_one_id_resolved=False)
 e.check('METADATA_HASH',sha(metadata)==plan['metadata_sha256'])
 rows,ids=metadata_ids(metadata);e.check('METADATA_KEYS',len(ids)==5566 and len(set(ids))==5566 and all(ids))
 observed=set(plan['accepted_observed_meter_ids']);missing=sorted(set(ids)-observed);extra=sorted(observed-set(ids))
 e.check('ACCEPTED_SNAPSHOT_RECONCILIATION',len(observed)==5561 and missing==plan['metadata_only_ids'] and not extra)
 csvout(e.out/'metadata_only_records.csv',[r for r in rows if r['LCLid'].strip() in missing])
 expected={f'block_{i}.csv' for i in range(112)};actual={f.name for f in root.glob('block_*.csv')}
 e.check('RAW_BLOCK_NAMES',actual==expected,{'expected_count':112,'actual_count':len(actual)})
 records=[]
 for name in sorted(expected,key=lambda s:int(s[6:-4])):
  e.budget();file=root/name;header=raw_header(file)
  e.check('HEADER_'+name,'LCLid' in header and 'tstp' in header and any('kwh' in c.lower() for c in header))
  records.append({'file':name,'bytes':file.stat().st_size,'columns':' | '.join(header),'sha256':sha(file) if cfg['hash_raw_blocks'] else '', 'hash_scope':'new_full_file_hash' if cfg['hash_raw_blocks'] else 'not_rehashed;prior03Afull_source_read remains separate'})
 csvout(e.out/'raw_block_inventory.csv',records)
 docs=[];docroot=Path(cfg['documentation_root']) if cfg.get('documentation_root') else None
 if docroot:
  e.check('DOCUMENT_DIRECTORY',docroot.is_dir())
  for file in sorted(docroot.rglob('*')):
   if file.is_file() and file.suffix.lower() in ['.pdf','.html','.htm','.txt','.json']:
    docs.append({'path':str(file),'bytes':file.stat().st_size,'sha256':sha(file),'review_status':'Inventory only;manual primary-source reading needed before any clock/license conclusion'})
 csvout(e.out/'provided_document_inventory.csv',docs)
 claims=[
  {'claim':'Input units and resolution','status':'SUPPORTED_BY_RECORDED_OFFICIAL_SOURCE','basis':'UKPN/London Datastore: kWh per halfhour','source':plan['official_source_url']},
  {'claim':'Official packaging vs repackaging','status':'DIFFERENT_LAYOUTS_DISCLOSED','basis':'Official full/168file option;actual project112blocks','source':plan['official_source_url']},
  {'claim':'Source clock/timezone/DST/interval boundary','status':'UNRESOLVED','basis':'No authoritative specification matching this exact repackaging verified;counts do not establish timezone','source':plan['official_source_url']},
  {'claim':'Licence exactversion/repackaged redistribution','status':'UNRESOLVED','basis':'Recorded official label CreativeCommonsAttribution;exactversion/repackagedterms not verified','source':plan['repackaged_source_url']},
  {'claim':'5567source vs5566metadata','status':'ONE_ID_UNRESOLVED','basis':'Official source count is a description;list of all5567original IDs not provided','source':plan['official_source_url']},
  {'claim':'5566metadata vs5561valid snapshot','status':'RECONCILED_WITH_ACCEPTED_SNAPSHOT_IDS','basis':'Five metadata-only IDs match prior02B/02C evidence;observed IDs inherited,not re-scanned here','source':plan['accepted_observed_ids_source']}
 ]
 csvout(e.out/'source_claims_register.csv',claims)
 dump(e.out/'provenance_decision.json',{'official_source_url':plan['official_source_url'],'repackaged_source_url':plan['repackaged_source_url'],'actual_raw_root':str(root),'metadata_file':str(metadata),'metadata_rows':len(ids),'accepted_snapshot_meter_ids':len(observed),'metadata_only_ids':missing,'official_households_description':5567,'one_source_id_unresolved':True,'clock_verified':False,'licence_version_verified':False,'raw_data_rows_rescanned':0,'historical_raw_row_count':167817021,'historical_raw_row_count_origin':'Accepted03A rebuild,not a new rowcount','documentation_files_inventoried':len(docs),'decision':'Preserve inheritedUTC and existing artifacts. Restrict calendar/seasonal claims;any authoritative conflicting clock evidence requires an explicit impact assessment. No automatic relabel, rebuild or retraining.'})
 e.summary.update(status='PASS_PIPELINE_02D_PROVENANCE_PACKAGE_WITH_OPEN_SOURCE_QUESTIONS',raw_blocks=len(records),raw_bytes=sum(r['bytes'] for r in records),metadata_rows=len(ids),metadata_only_ids=missing,provided_documents=len(docs),raw_block_hashes_recomputed=cfg['hash_raw_blocks'])

if __name__=='__main__':
 result=execute('PIPELINE_02D_SOURCE_PROVENANCE',json.loads(Path(sys.argv[1]).read_text()),json.loads(Path(sys.argv[2]).read_text()),operation)
 sys.exit(0 if result['status'].startswith('PASS_') else 2)
