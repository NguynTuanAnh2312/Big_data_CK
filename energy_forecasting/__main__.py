import argparse
import hashlib
import json
import sys
import zipfile
from pathlib import Path

ROOT=Path(__file__).resolve().parents[1]
def sha(path):
    h=hashlib.sha256()
    with Path(path).open('rb') as f:
        for b in iter(lambda:f.read(8*1024*1024),b''):h.update(b)
    return h.hexdigest()
def spec():return json.loads((ROOT/'registry/demo_source.json').read_text(encoding='utf-8'))
def verify_files(folder):
    s=spec()
    for name,f in s['files'].items():
        p=Path(folder)/name
        if not p.is_file() or p.stat().st_size!=f['bytes'] or sha(p)!=f['sha256']:raise ValueError('Missing/modified demo artifact: '+str(p))
def main():
    ap=argparse.ArgumentParser(description='Electricity forecasting: evidence-backed development pipeline')
    sub=ap.add_subparsers(dest='command',required=True)
    sub.add_parser('status')
    p=sub.add_parser('prepare-demo');p.add_argument('--evidence',required=True);p.add_argument('--output',default='.local/demo')
    p=sub.add_parser('demo');p.add_argument('--bundle',default='.local/demo')
    p=sub.add_parser('predict');p.add_argument('--bundle',default='.local/demo');p.add_argument('--input',required=True)
    p=sub.add_parser('build-silver');p.add_argument('--config',default=str(ROOT/'configs/raw_silver.json'));p.add_argument('--raw-root');p.add_argument('--canonical-silver-root');p.add_argument('--output-parent',default='.local/pipeline')
    p=sub.add_parser('build-gold');p.add_argument('--config',default=str(ROOT/'configs/silver_gold.json'));p.add_argument('--silver-root');p.add_argument('--silver-evidence');p.add_argument('--canonical-gold-root');p.add_argument('--output-parent',default='.local/pipeline')
    p=sub.add_parser('build-cache');p.add_argument('--config',default=str(ROOT/'configs/gold_cache.json'));p.add_argument('--gold-root');p.add_argument('--gold-evidence');p.add_argument('--output-parent',default='.local/pipeline')
    p=sub.add_parser('build-pipeline');p.add_argument('--config',default=str(ROOT/'configs/pipeline.json'));p.add_argument('--raw-root');p.add_argument('--canonical-silver-root');p.add_argument('--canonical-gold-root');p.add_argument('--output-parent',default='.local/pipeline')
    args=ap.parse_args()
    if args.command=='status':
        d=json.loads((ROOT/'registry/pipeline.json').read_text(encoding='utf-8'))
        for s in d['steps']:print(s['step']+' | '+s['name']+' | '+s['status'])
        print('NEXT: '+d['next_action']);return
    if args.command=='build-silver':
        from datetime import datetime,timezone
        from .raw_silver import main as build_silver
        config=json.loads(Path(args.config).read_text(encoding='utf-8'))
        if args.raw_root:config['raw_root']=args.raw_root
        if args.canonical_silver_root:config['canonical_silver_root']=args.canonical_silver_root
        config['output_root']=str(Path(args.output_parent).resolve())
        work=Path(config['output_root']);work.mkdir(parents=True,exist_ok=True)
        name='PIPELINE_03A_RAW_SILVER_'+datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%S_%fZ')
        metadata=json.loads((ROOT/'registry/raw_silver_sources.json').read_text(encoding='utf-8'))
        result=build_silver(config,metadata,work/name)
        if not result['status'].startswith('PASS'):raise RuntimeError('RAW-to-Silver build blocked; inspect evidence ZIP')
        return
    if args.command=='build-gold':
        from datetime import datetime,timezone
        from .gold import main as build_gold
        config=json.loads(Path(args.config).read_text(encoding='utf-8'))
        if args.silver_root:config['silver_root']=args.silver_root
        if args.silver_evidence:config['silver_evidence']=args.silver_evidence
        if args.canonical_gold_root:config['canonical_gold_root']=args.canonical_gold_root
        config['output_root']=str(Path(args.output_parent).resolve())
        work=Path(config['output_root']);work.mkdir(parents=True,exist_ok=True)
        name='PIPELINE_03B_SILVER_GOLD_'+datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%S_%fZ')
        metadata=json.loads((ROOT/'registry/silver_gold_sources.json').read_text(encoding='utf-8'))
        result=build_gold(config,metadata,work/name)
        if not result['status'].startswith('PASS'):raise RuntimeError('Silver-to-Gold build blocked; inspect evidence ZIP')
        return
    if args.command=='build-cache':
        from datetime import datetime,timezone
        from .cache import main as build_cache
        config=json.loads(Path(args.config).read_text(encoding='utf-8'))
        if args.gold_root:config['gold_root']=args.gold_root
        if args.gold_evidence:config['gold_evidence']=args.gold_evidence
        config['output_root']=str(Path(args.output_parent).resolve())
        work=Path(config['output_root']);work.mkdir(parents=True,exist_ok=True)
        name='PIPELINE_04B_GOLD_CACHE_'+datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%S_%fZ')
        metadata=json.loads((ROOT/'registry/gold_cache_sources.json').read_text(encoding='utf-8'))
        result=build_cache(config,metadata,work/name)
        if not result['status'].startswith('PASS'):raise RuntimeError('Gold-to-cache build blocked; inspect evidence ZIP')
        return
    if args.command=='build-pipeline':
        from datetime import datetime,timezone
        from .pipeline import main as build_pipeline
        config=json.loads(Path(args.config).read_text(encoding='utf-8'))
        for key in ['raw_root','canonical_silver_root','canonical_gold_root']:
            if getattr(args,key):config[key]=getattr(args,key)
        config['output_root']=str(Path(args.output_parent).resolve())
        work=Path(config['output_root']);work.mkdir(parents=True,exist_ok=True)
        name='PIPELINE_05C_RAW_TO_CACHE_'+datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%S_%fZ')
        result=build_pipeline(config,ROOT,work/name)
        if not result['status'].startswith('PASS'):raise RuntimeError('Integrated data pipeline blocked; inspect evidence ZIP')
        return
    if args.command=='prepare-demo':
        s=spec();p=Path(args.evidence)
        if sha(p)!=s['source_zip_sha256']:raise ValueError('Evidence ZIP SHA256 mismatch; use the accepted ECFS02B ZIP')
        out=Path(args.output)
        if out.exists():verify_files(out)
        else:
            payload={}
            with zipfile.ZipFile(p) as z:
                for name,f in s['files'].items():
                    b=z.read(s['archive_root']+f['path'])
                    if len(b)!=f['bytes'] or hashlib.sha256(b).hexdigest()!=f['sha256']:raise ValueError('Artifact hash mismatch: '+name)
                    payload[name]=b
            out.mkdir(parents=True,exist_ok=False)
            for name,b in payload.items():(out/name).write_bytes(b)
            verify_files(out)
        print(json.dumps({'status':'READY','bundle':str(out),'scope':s['scope']},ensure_ascii=False));return
    verify_files(args.bundle)
    from .demo import load_model,parse_request,predict,verify_demo
    if args.command=='demo':print(json.dumps(verify_demo(args.bundle),ensure_ascii=False));return
    h,t,stamp=parse_request(args.input);y=predict(load_model(Path(args.bundle)/'model.npz'),h,t)
    print(json.dumps({'target_timestamp':stamp,'prediction_kwh_per_30_min':float(y[0]),'model':'Ridge mini demo; not final selected model'},ensure_ascii=False))
if __name__=='__main__':
    try:main()
    except Exception as e:
        print(json.dumps({'status':'BLOCKED','error':str(e)},ensure_ascii=False),file=sys.stderr);sys.exit(2)
