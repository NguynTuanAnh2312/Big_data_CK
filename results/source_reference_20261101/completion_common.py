"""Evidence packaging and content checks for the agreed completion notebooks."""
from pathlib import Path
from datetime import datetime,timezone
import csv,hashlib,json,os,platform,sys,time,traceback,zipfile
import numpy as np

def sha(path):
 h=hashlib.sha256()
 with Path(path).open('rb') as f:
  for b in iter(lambda:f.read(8*1024*1024),b''):h.update(b)
 return h.hexdigest()
def canonical(obj):return hashlib.sha256(json.dumps(obj,ensure_ascii=False,sort_keys=True,separators=(',',':')).encode()).hexdigest()
def dump(path,obj):Path(path).write_text(json.dumps(obj,ensure_ascii=False,indent=2,allow_nan=False)+'\n',encoding='utf-8')
def csvout(path,rows):
 if rows:
  with Path(path).open('w',encoding='utf-8-sig',newline='') as f:
   writer=csv.DictWriter(f,fieldnames=list(rows[0]));writer.writeheader();writer.writerows(rows)
def environment():
 result={'python':sys.version,'platform':platform.platform(),'numpy':np.__version__,'cpu_logical_os':os.cpu_count(),'processor':platform.processor()}
 try:
  import psutil
  result.update(cpu_physical_reported=psutil.cpu_count(logical=False),ram_total_bytes=psutil.virtual_memory().total,process_rss_bytes=psutil.Process().memory_info().rss)
 except ImportError:result['psutil']='unavailable'
 if hasattr(os,'sched_getaffinity'):result['cpu_affinity']=sorted(os.sched_getaffinity(0))
 result['cgroup_limits']={}
 for name in ['/sys/fs/cgroup/cpu.max','/sys/fs/cgroup/memory.max']:
  if Path(name).is_file():result['cgroup_limits'][name]=Path(name).read_text().strip()
 return result

class Evidence:
 def __init__(self,stage,config,plan):
  self.started=time.perf_counter();self.stage=stage;self.config=config;self.plan=plan
  self.run_id=stage+'_'+datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%S_%fZ')
  self.out=Path(config['output_root'])/self.run_id;self.out.mkdir(parents=True,exist_ok=False)
  self.checks=[];self.summary={'status':'RUNNING','limits':plan['limits'],'new_main_results_accepted':False}
  dump(self.out/'config.json',config);dump(self.out/'analysis_plan.json',plan);dump(self.out/'environment.json',environment())
 def check(self,name,ok,detail=''):
  row={'check':name,'status':'PASS' if bool(ok) else 'FAIL','detail':str(detail)};self.checks.append(row);print(row,flush=True)
  if not ok:raise ValueError(name+': '+str(detail))
 def budget(self):
  if time.perf_counter()-self.started>self.config.get('wall_limit_seconds',36000):raise TimeoutError('Declared wall budget exhausted; partial outputs retained, not accepted as a complete run')
 def finish(self,error=None):
  if error is not None:
   self.summary.update(status='BLOCKED_'+self.stage,error=repr(error));(self.out/'traceback.txt').write_text(traceback.format_exc(),encoding='utf-8');print(traceback.format_exc(),flush=True)
  if self.summary['status']=='RUNNING':self.summary['status']='PASS_'+self.stage
  self.summary.update(elapsed_seconds=time.perf_counter()-self.started,checks={s:sum(r['status']==s for r in self.checks) for s in ['PASS','FAIL']})
  csvout(self.out/'checklist.csv',self.checks);dump(self.out/'summary.json',self.summary)
  for name in self.plan.get('source_files',{}):
   source=Path(__file__).with_name(name)
   if source.is_file():(self.out/name).write_bytes(source.read_bytes())
  # Only direct evidence payloads; large DATA directories remain outside the ZIP.
  files=[{'path':f.name,'bytes':f.stat().st_size,'sha256':sha(f)} for f in sorted(self.out.iterdir()) if f.is_file() and f.name!='MANIFEST.json']
  dump(self.out/'MANIFEST.json',{'files':files,'self_hash_excluded':True})
  archive=self.out.parent/(self.run_id+'_EVIDENCE.zip')
  with zipfile.ZipFile(archive,'w',zipfile.ZIP_DEFLATED) as z:
   for rec in files:z.write(self.out/rec['path'],self.run_id+'/'+rec['path'])
   z.write(self.out/'MANIFEST.json',self.run_id+'/MANIFEST.json')
  print('STATUS:',self.summary['status'],'\nSEND ZIP:',archive,'\nSHA256:',sha(archive),flush=True)
  return self.summary

def execute(stage,config,plan,operation):
 e=Evidence(stage,config,plan)
 try:
  for name,expected in plan.get('source_files',{}).items():e.check('SOURCE_'+name,sha(Path(__file__).with_name(name))==expected)
  operation(e)
 except Exception as error:return e.finish(error)
 return e.finish()

def verified_cache(e,explicit,search_root,pin,names):
 base=Path(explicit or search_root)
 candidates=[base] if (base/'COMPLETE.json').is_file() else sorted({f.parent for f in base.rglob('COMPLETE.json')},key=str)
 valid=[]
 for root in candidates:
  try:
   meta=json.loads((root/'COMPLETE.json').read_text(encoding='utf-8-sig'))
   if meta.get('status')=='COMPLETE' and meta.get('protocol_sha256')==pin['protocol_sha256'] and all((root/(name+'.npy')).is_file() and (root/(name+'.npy')).stat().st_size==pin['arrays'][name]['bytes'] for name in names):valid.append(root)
  except (ValueError,OSError):pass
 e.check('CACHE_FOUND',bool(valid),'Add actual05C/04B cache, not EVIDENCE ZIP')
 root=valid[0];arrays={}
 for name in names:
  spec=pin['arrays'][name];file=root/(name+'.npy');e.budget();e.check('HASH_'+name,sha(file)==spec['sha256'])
  a=np.load(file,mmap_mode='r',allow_pickle=False);e.check('HEADER_'+name,list(a.shape)==spec['shape'] and str(a.dtype)==spec['dtype'] and a.flags.c_contiguous);arrays[name]=a
 dump(e.out/'resolved_cache.json',{'root':str(root),'arrays_read':names});return arrays
