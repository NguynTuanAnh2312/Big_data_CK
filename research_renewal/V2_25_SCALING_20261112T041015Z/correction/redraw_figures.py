"""Redraw the NB25 figures from this run's own tables with the figure cell of the current builder (no re-measurement).
Run from research_renewal/: python V2_25_SCALING_20261112T041015Z/correction/redraw_figures.py"""
import json, sys
from pathlib import Path
import numpy as np, pandas as pd
import matplotlib; matplotlib.use('Agg'); import matplotlib.pyplot as plt

run = Path(__file__).resolve().parents[1]
nb = json.loads((run.parent / '25_scaling_throughput_cpu.ipynb').read_text(encoding='utf-8'))
src = next(''.join(c['source']) for c in nb['cells'] if c['cell_type'] == 'code' and 'G1_strong_scaling.png' in ''.join(c['source']))
T = run / 'tables'
summ = pd.read_csv(T / 'bench_summary.csv')
cfg = json.loads((run / 'config.json').read_text(encoding='utf-8'))
K = cfg['strong_cores']
work = run / 'correction' / '_fig'; (work / 'figures').mkdir(parents=True, exist_ok=True)
g = dict(np=np, pd=pd, plt=plt, display=print, summ=summ, K=K, P8=cfg['strong_partitions'],
         PHYS=json.loads((run / 'summary.json').read_text(encoding='utf-8'))['env']['cores_physical'],
         strong=pd.read_csv(T / 'scaling_strong_karp_flatt.csv'), weak=pd.read_csv(T / 'scaling_weak.csv'),
         parts=pd.read_csv(T / 'partition_sweep.csv'), sizeup=pd.read_csv(T / 'sizeup_fit.csv').iloc[0].to_dict(),
         su=summ[(summ['job'] == 'J6_L4') & (summ['k'] == max(K))].sort_values('n'), out=work)
plt.show = lambda *a, **k: None
exec(compile(src, 'figure_cell', 'exec'), g)
for name in ('G1_strong_scaling', 'G2_j6_stages'):
    (work / 'figures' / f'{name}.png').replace(run / 'correction' / f'{name}_corrected.png')
for p in (work / 'figures').glob('*'): p.unlink()
(work / 'figures').rmdir(); work.rmdir()
print('ok')
