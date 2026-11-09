"""Inference only: the accepted ECFS02B mini Ridge, with strict raw-history input."""
import io
import json
from pathlib import Path
import numpy as np
import pandas as pd

FEATURES=['lag_1','lag_2','lag_48','lag_336','rolling_mean_6','rolling_mean_48','rolling_std_48','slot_sin','slot_cos','dow_sin','dow_cos','month_sin','month_cos','is_weekend']

def load_model(source):
    with np.load(source,allow_pickle=False) as a:
        required={'mean','scale','coef','intercept','alpha'}
        if set(a.files)!=required:raise ValueError('Unexpected Ridge bundle fields')
        m={k:a[k].copy() for k in required}
    for k in ['mean','scale','coef']:
        if m[k].shape!=(62,) or not np.isfinite(m[k]).all():raise ValueError('Invalid '+k)
    if not (m['scale']>0).all() or m['intercept'].shape!=() or not np.isfinite(m['intercept']):raise ValueError('Invalid scaler/intercept')
    return m

def features_from_history(history336,target_seconds):
    h336=np.asarray(history336,dtype=np.float64);ts=np.asarray(target_seconds)
    if h336.ndim!=2 or h336.shape[1]!=336 or ts.shape!=(len(h336),):raise ValueError('Expected histories[N,336] and timestamps[N]')
    if not np.issubdtype(ts.dtype,np.integer):raise ValueError('Expected integer Unix seconds')
    if not np.isfinite(h336).all() or (h336<0).any() or (ts%1800!=0).any():raise ValueError('Invalid history or half-hour timestamp')
    h=h336[:,-48:];dt=pd.DatetimeIndex(pd.to_datetime(ts,unit='s',utc=True))
    slot=dt.hour.to_numpy()*2+dt.minute.to_numpy()//30;dow=dt.dayofweek.to_numpy();month=dt.month.to_numpy()-1
    f=np.column_stack((h[:,-1],h[:,-2],h[:,0],h336[:,0],h[:,-6:].mean(1),h.mean(1),h.std(1,ddof=1),np.sin(2*np.pi*slot/48),np.cos(2*np.pi*slot/48),np.sin(2*np.pi*dow/7),np.cos(2*np.pi*dow/7),np.sin(2*np.pi*month/12),np.cos(2*np.pi*month/12),(dow>=5).astype(float)))
    return h,f

def predict(model,history336,target_seconds):
    h,f=features_from_history(history336,target_seconds);x=np.column_stack((h,f))
    return np.maximum(((x-model['mean'])/model['scale'])@model['coef']+float(model['intercept']),0)

def parse_request(path):
    req=json.loads(Path(path).read_text(encoding='utf-8'))
    if set(req)!={'history_timestamps','history_kwh','target_timestamp'}:raise ValueError('Required fields: history_timestamps, history_kwh, target_timestamp')
    if len(req['history_timestamps'])!=336 or len(req['history_kwh'])!=336:raise ValueError('Exactly 336 half-hour observations required')
    stamps=[pd.Timestamp(x) for x in req['history_timestamps']];target=pd.Timestamp(req['target_timestamp'])
    if any(pd.isna(t) or t.tzinfo is None for t in stamps+[target]):raise ValueError('Every timestamp needs an explicit UTC offset')
    ns=np.array([t.value for t in stamps],dtype=np.int64);step=1800*10**9
    if (ns%step!=0).any() or not (np.diff(ns)==step).all() or target.value!=ns[-1]+step:raise ValueError('History must be ordered, contiguous and end exactly one interval before target')
    h=np.asarray(req['history_kwh'],dtype=np.float64).reshape(1,336)
    return h,np.array([target.value//10**9],dtype=np.int64),target.isoformat()

def verify_demo(root):
    root=Path(root);model=load_model(root/'model.npz')
    with np.load(root/'inference_fixture.npz',allow_pickle=False) as f:
        h=f['history336'];ts=f['target_seconds'];expected=f['prediction'];p=predict(model,h,ts)
    if not np.allclose(p,expected,atol=1e-12,rtol=1e-10):raise ValueError('Prediction mismatch against original accepted fixture')
    b=io.BytesIO();np.savez(b,**model);b.seek(0);p2=predict(load_model(b),h,ts)
    if not np.array_equal(p,p2):raise ValueError('Save/load round-trip changed predictions')
    return {'status':'PASS_MINIMUM_CPU_DEMO','rows':len(p),'max_abs_fixture_difference':float(np.max(np.abs(p-expected))),'save_load_max_abs_difference':float(np.max(np.abs(p-p2))),'numpy':np.__version__,'pandas':pd.__version__,'scope':'Inference fixture replay only; not new forecasting accuracy or final-model deployment'}
