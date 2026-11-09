"""Role-labelled adapter around the accepted NB05 bounded loader; formulas unchanged."""
from pathlib import Path
import gc,json,shutil
from time_data_audit import check,dump
from real_window_loader import prepare

def phase_cache(source,feature,pins,config,phase,out,data):
    interval=next(x for x in pins['study_intervals'] if x['fold']==config['fold'] and x['role']==phase)
    cap={'TRAIN':config['train_rows'],'VALIDATION_STOP':config['stop_rows']}.get(phase,interval['rows'])
    check(0<cap<=interval['rows'],'Requested rows exceed eligible role population')
    required=cap*1512+4096
    check(shutil.disk_usage(data).free>=required+config['minimum_free_gib']*1024**3,'Insufficient free disk for '+phase+' cache plus reserve; no automatic sample reduction')
    dest=out/phase;dest.mkdir();folder=data/phase;folder.mkdir()
    p=dict(pins);p['pilot_interval']={**interval,'eligible_common336_rows':interval['rows']}
    cfg={**config,'sample_sizes':[cap]}
    print('PHASE',phase,'selected',cap,'eligible',interval['rows'],'[',interval['start'],interval['end'],')',flush=True)
    path=prepare(source,feature,p,cfg,dest,folder)
    sampling=json.loads((dest/'sampling_contract.json').read_text(encoding='utf-8'))
    sampling.pop('no_validation_or_test_selection',None)
    sampling['eligible_role_keys']=sampling.pop('eligible_train_keys')
    sampling.update({'role':phase,'fold':config['fold'],'selection_uses_label_magnitudes':False,'test_rows_selected':False,'full_role_coverage':cap==interval['rows'],'population_logical_key_sha256':interval['key_manifest_sha256']})
    dump(dest/'sampling_contract.json',sampling)
    marker=json.loads((path/'CACHE_COMPLETE.json').read_text(encoding='utf-8'))
    marker.update({'status':'COMPLETE_STUDY_WINDOW_CACHE','scope':phase+' of '+config['fold']+'; not TEST','full_role_coverage':cap==interval['rows']})
    dump(path/'CACHE_COMPLETE.json',marker);dump(dest/'CACHE_COMPLETE.json',marker)
    # Inherited TRAIN_KEY_SCAN is a log token only; authoritative role is in these manifests.
    return path

def open_cache(path):
    import numpy as np
    return {name:np.load(Path(path)/(name+'.npy'),mmap_mode='r') for name in ['history','features','target','keys','positions']}

def close_cache(arrays):
    for a in arrays.values():
        if getattr(a,'_mmap',None) is not None:a._mmap.close()
    arrays.clear();gc.collect()

def release_owned(path,data):
    path=Path(path).resolve();data=Path(data).resolve()
    check(path.is_relative_to(data) and path!=data and path.name=='pilot_cache','Refuse deletion outside owned phase cache')
    shutil.rmtree(path)
