"""Reviewed formula reference extracted from causal_features.py; no Spark dependency."""
from datetime import datetime
import math
from time_data_audit import check

FEATURE_SPEC={
 'version':'CAUSAL_FEATURES_02_OPERATIONAL_SCOPE','target':'energy_kwh at forecast source label t; one-step prediction using only earlier observations',
 'history':'48 or336 observations ending at t-1; current y_t is never an input',
 'eligibility':'Unique half-hour source coordinates plus t-t_L=L*1800seconds for L48/336, with enough prior rows. Under source-grid policy this is coordinate eligibility; physical elapsed-time semantics remain unverified.',
 'missing':'No imputation. Preserve zeros; exclude non-contiguous histories. Report warm-up and gaps as disjoint primary causes.',
 'scale':'max(mean(last48knownvalues),0.0001kWh); floor fixed by protocol, not learned on TEST',
 'rolling':'Mean and population std (ddof0), using rows[t-L,t-1] only for L6/48/336',
 'lags':[1,2,48,336],'rolling_lengths':[6,48,336],
 'calendar':['slot_sin','slot_cos','weekday_sin','weekday_cos','is_weekend'],
 'calendar_scope':'Coordinates of target label; no verified UTC/local-hour interpretation under operational source-grid policy',
 'columns':['lag1','lag2','lag48','lag336','mean6','std6','mean48','std48','mean336','std336','zero_fraction48','history_scale','log_history_scale','slot_sin','slot_cos','weekday_sin','weekday_cos','is_weekend'],
 'mlp_ablation_restriction':'Pool is not the automatic input list. A/B:48history and common calendar only; C:those plus logscale; D:336history plus same calendar/logscale. Do not feed raw lags/rolling/scale into A/B or336summaries into48-step cells.',
 'fitted_scalers':'No global fitted scaler here. Fit on the actual locked fold TRAIN sample after pilot/sampling design in05; validation/test never fit transforms.',
 'storage':'No dense336history array per target. Common feature/index Parquet references immutable Silver; downstream loader reconstructs bounded histories by meter/position.',
 'counterfactual_tests':'Changing y_t or future values must not change features at t; missing/duplicate coordinates and split-boundary history explicitly tested.'}

def reference_features(history,timestamp):
    check(len(history)>=336,'Reference requires336knownvalues');h=[float(x) for x in history[-336:]]
    check(all(math.isfinite(x) and x>=0 for x in h),'Invalid reference history')
    out={'lag1':h[-1],'lag2':h[-2],'lag48':h[-48],'lag336':h[-336]}
    for n in [6,48,336]:
        a=h[-n:];m=sum(a)/n;out['mean'+str(n)]=m;out['std'+str(n)]=math.sqrt(sum((x-m)**2 for x in a)/n)
    out['zero_fraction48']=sum(x==0 for x in h[-48:])/48
    out['history_scale']=max(out['mean48'],1e-4);out['log_history_scale']=math.log1p(out['history_scale'])
    t=datetime.fromisoformat(timestamp);slot=t.hour*2+t.minute//30;weekday=t.weekday()
    out.update(slot_sin=math.sin(2*math.pi*slot/48),slot_cos=math.cos(2*math.pi*slot/48),weekday_sin=math.sin(2*math.pi*weekday/7),weekday_cos=math.cos(2*math.pi*weekday/7),is_weekend=int(weekday>=5))
    return out
