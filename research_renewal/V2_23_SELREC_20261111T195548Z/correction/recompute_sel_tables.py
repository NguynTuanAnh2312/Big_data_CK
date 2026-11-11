"""Post-hoc correction for V2_23_SELREC_20261111T195548Z: SEL_* eval rows kept the source run_id, so series_metrics split a series
across runs (SEL_online) and level_metrics averaged per-run level means (SEL_DA/SEL_ID with mixed sources). Sufficient statistics are
intact; this re-pools eval_series rows per series ignoring run_id and recomputes the level tables for the SEL_* models only."""
import sys
from pathlib import Path
import numpy as np, pandas as pd
root = Path(sys.argv[1]); out = root / 'correction'
e = pd.read_parquet(root / 'STORE' / 'eval_series.parquet')
SUMS = ['n', 'n_missing_fc', 'n_not_ok', 'sae', 'sse', 'say', 'sy', 'sape', 'n_ape']
KEY = ['horizon_type', 'model', 'reconciler', 'window', 'h_bucket', 'level', 'unique_id']
FIX = ['SEL_DA', 'SEL_level_DA', 'SEL_online_DA', 'SEL_ID', 'SEL_level_ID', 'SEL_online_ID']
dims = e.drop_duplicates('unique_id').set_index('unique_id')[['s48_mae', 's48_mse', 'mase_eligible', 'energy_28d']]
def pool(df):
    p = df.groupby(KEY, as_index=False)[SUMS].sum().join(dims, on='unique_id')
    n = p['n'].where(p['n'] > 0); el = p['mase_eligible'].astype(bool)
    p['mae'] = p['sae'] / n
    p['mase48'] = (p['mae'] / p['s48_mae']).where(el)
    p['rmsse48'] = np.sqrt(p['sse'] / n / p['s48_mse']).where(el)
    return p
fixed = pool(e[e['model'].isin(FIX)])
ref = pool(e[e['model'] == 'SN48'])
print('rows per series after pooling (max):', fixed.groupby(KEY).size().max())
def lvl(p):
    g = p[p['h_bucket'] == 'all'].groupby(['horizon_type', 'model', 'window', 'level'])
    return g.apply(lambda d: pd.Series({'MASE48': d['mase48'].mean(), 'MASE48_median': d['mase48'].median(),
                                        'MAE': d['sae'].sum() / d['n'].sum(), 'nMAE': d['sae'].sum() / d['say'].sum(),
                                        'n_series': len(d)}), include_groups=False).reset_index()
L, R = lvl(fixed), lvl(ref)[['horizon_type', 'window', 'level', 'MAE']].rename(columns={'MAE': 'MAE_sn48'})
L = L.merge(R, on=['horizon_type', 'window', 'level']); L['Skill_MAE_vs_SN48'] = 1 - L['MAE'] / L['MAE_sn48']
L.drop(columns='MAE_sn48').to_csv(out / 'sel_models_level_metrics_corrected.csv', index=False)
for ht in ('dayahead', 'intraday'):
    for w in ('SEL', 'EVAL'):
        t = L[(L.horizon_type == ht) & (L.window == w)].pivot_table(index='level', columns='model', values='MASE48').round(4)
        t.to_csv(out / f'{ht}_sel_models_mase48_{w.lower()}_corrected.csv'); print(ht, w); print(t.to_string())
