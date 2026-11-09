"""Same-run NB07 tables and figures; do not announce a winner from one fold."""
from pathlib import Path
import json

def figures(folder):
    import pandas as pd,matplotlib
    matplotlib.use('Agg')
    import matplotlib.pyplot as plt
    p=Path(folder);m=pd.read_csv(p/'validation_select_metrics.csv');e=pd.read_csv(p/'linear_l1_epochs.csv')
    def save(fig,name):fig.tight_layout();fig.savefig(p/name,dpi=140,bbox_inches='tight');plt.close(fig)
    fig,axes=plt.subplots(1,2,figsize=(13,6))
    for ax,col in zip(axes,['micro_MAE_kwh','RMSE_kwh']):
        ax.barh(m.candidate,m[col]);ax.set_xlabel(col);ax.tick_params(axis='y',labelsize=8)
    fig.suptitle('Matched full VALIDATION_SELECT cohort — one development fold');save(fig,'figure_01_validation_metrics.png')
    fig,axes=plt.subplots(1,2,figsize=(12,4))
    for name,g in e.groupby('candidate'):
        axes[0].plot(g.epoch,g.train_L1_kwh,label=name);axes[1].plot(g.epoch,g.validation_stop_MAE_kwh,label=name)
    for ax in axes:ax.set_xlabel('Epoch');ax.set_ylabel('kWh');ax.legend(fontsize=8)
    axes[0].set_title('TRAIN raw L1');axes[1].set_title('VALIDATION_STOP clipped MAE; not selection score');save(fig,'figure_02_stopping.png')
    meter=pd.read_csv(p/'meter_MAE.csv');fig,ax=plt.subplots(figsize=(12,4))
    ax.boxplot([meter[name].to_numpy() for name in m.candidate],tick_labels=m.candidate,showfliers=False);ax.tick_params(axis='x',rotation=60,labelsize=8);ax.set_ylabel('Per-meter MAE kWh');ax.set_title('Meter-error distribution, outliers hidden only in this plot');save(fig,'figure_03_meter_errors.png')

def show(folder):
    import pandas as pd
    from IPython.display import display,HTML,Image,FileLink
    p=Path(folder)
    for name in ['summary.json','hardware.json','training_budget.json','train_scaler_contract.json','fit_resource.json','scratch_release.json','prediction_manifest.json']:
        f=p/name
        if f.exists():
            display(HTML('<h3>'+name+'</h3>'));display(pd.DataFrame([{'field':k,'value':str(v)} for k,v in json.loads(f.read_text(encoding='utf-8')).items()]));display(FileLink(str(f)))
    for f in sorted(p.glob('*/sampling_contract.json')):
        display(HTML('<h3>'+f.parent.name+' sampling</h3>'));display(pd.DataFrame([json.loads(f.read_text(encoding='utf-8'))]))
    for name in ['validation_select_metrics.csv','linear_l1_epochs.csv','meter_MAE.csv']:
        f=p/name
        if f.exists():
            df=pd.read_csv(f);display(HTML('<h3>'+name+' — '+str(len(df))+' rows, preview30</h3>'));display(df.head(30));display(FileLink(str(f)))
    for f in sorted(p.glob('figure_*.png')):display(Image(filename=str(f)))
    display(HTML('<p>Development validation only. Aggregate all three folds before configuration selection; TEST remains excluded. DATA contains full scored predictions and the reusable score cache.</p>'))
