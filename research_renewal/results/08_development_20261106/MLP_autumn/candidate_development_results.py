"""Same-run candidate comparison, stopping curves, distribution and resource panels."""
from pathlib import Path
import json

def figures(folder):
    import pandas as pd,matplotlib
    matplotlib.use('Agg')
    import matplotlib.pyplot as plt
    p=Path(folder);m=pd.read_csv(p/'validation_select_metrics.csv');e=pd.read_csv(p/'stopping_curves.csv');trials=json.loads((p/'trial_ledger.json').read_text(encoding='utf-8'))
    def save(fig,name):fig.tight_layout();fig.savefig(p/name,dpi=140,bbox_inches='tight');plt.close(fig)
    fig,axes=plt.subplots(1,2,figsize=(12,4))
    for ax,col in zip(axes,['micro_MAE_kwh','RMSE_kwh']):ax.barh(m.candidate,m[col]);ax.set_xlabel(col)
    fig.suptitle('Full matched VALIDATION_SELECT — one family, one development fold');save(fig,'figure_01_validation.png')
    fig,axes=plt.subplots(1,2,figsize=(12,4))
    for name,g in e.groupby('candidate'):
        if g.train_L1_kwh.notna().any():axes[0].plot(g.step,g.train_L1_kwh,label=name)
        axes[1].plot(g.step,g.validation_stop_MAE_kwh,label=name)
    axes[0].set_title('TRAIN raw-kWh L1; not computed each round for trees');axes[1].set_title('STOP clipped MAE, not SELECT score')
    for ax in axes:
        ax.set_xlabel('Epoch / boosting iteration');ax.set_ylabel('kWh')
        if ax.lines:ax.legend(fontsize=7)
    if not axes[0].lines:
        axes[0].axis('off');axes[0].text(.5,.5,'TRAIN metric not recomputed each tree round.\nOnly VALIDATION_STOP is used for stopping.',ha='center',va='center',transform=axes[0].transAxes)
    save(fig,'figure_02_stopping.png')
    meter=pd.read_csv(p/'meter_MAE.csv');fig,ax=plt.subplots(figsize=(10,4));ax.boxplot([meter[name] for name in m.candidate],tick_labels=m.candidate,showfliers=False);ax.set_ylabel('Per-meter MAE kWh');ax.set_title('Meter errors; outliers hidden only in this plot');ax.tick_params(axis='x',rotation=20);save(fig,'figure_03_meter_errors.png')
    fig,axes=plt.subplots(1,2,figsize=(12,4));names=[x['id'] for x in trials]
    axes[0].barh(names,[x['fit_seconds'] for x in trials]);axes[0].set_xlabel('Fit seconds including STOP/checkpoint tests')
    axes[1].barh(names,[x['sampled_process_tree_rss_bytes']/1024**3 for x in trials]);axes[1].set_xlabel('Sampled process-tree RSS GiB; not system peak')
    fig.suptitle('Per-trial costs; shared cache/dataset preparation reported separately');save(fig,'figure_04_cost.png')

def show(folder):
    import pandas as pd
    from IPython.display import display,HTML,Image,FileLink
    p=Path(folder)
    for name in ['summary.json','hardware.json','search_contract.json','train_scaler.json','tree_dataset_preparation.json','score_cache_verification.json','baseline_replay.json','prediction_manifest.json']:
        f=p/name
        if f.exists():display(HTML('<h3>'+name+'</h3>'));display(pd.DataFrame([{'field':k,'value':str(v)} for k,v in json.loads(f.read_text(encoding='utf-8')).items()]));display(FileLink(str(f)))
    f=p/'trial_ledger.json'
    if f.exists():display(HTML('<h3>All completed trials</h3>'));display(pd.DataFrame(json.loads(f.read_text(encoding='utf-8'))))
    for name in ['validation_select_metrics.csv','same_key_comparison.csv','stopping_curves.csv','meter_MAE.csv']:
        f=p/name
        if f.exists():
            df=pd.read_csv(f);display(HTML('<h3>'+name+' — '+str(len(df))+' rows; preview30</h3>'));display(df.head(30));display(FileLink(str(f)))
    for f in sorted(p.glob('figure_*.png')):display(Image(filename=str(f)))
    display(HTML('<p>Development validation only. Keep all candidate outcomes, including adverse ones. No best-fold/best-seed selection and no TEST-based tuning.</p>'))
