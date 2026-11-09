"""Real pilot figures: measured resource costs and training diagnostics, no accuracy ranking."""
from pathlib import Path
import json

def figures(folder):
    import pandas as pd,matplotlib
    matplotlib.use('Agg')
    import matplotlib.pyplot as plt
    p=Path(folder);e=pd.read_csv(p/'neural_epochs.csv');t=pd.read_csv(p/'neural_trials.csv');trees=pd.read_csv(p/'tree_trials.csv');loader=pd.read_csv(p/'loader_probe.csv')
    def save(fig,name):fig.tight_layout();fig.savefig(p/name,dpi=140,bbox_inches='tight');plt.close(fig)
    fig,ax=plt.subplots(figsize=(11,5))
    for (model,batch,epoch),g in e.groupby(['model','batch_rows','epoch']):ax.plot(g.train_windows,g.seconds,marker='o',label=f'{model} B{batch} epoch{epoch}')
    ax.set_xlabel('Actual TRAIN pilot windows');ax.set_ylabel('Epoch seconds, includes real batch transforms/transfers');ax.set_title('Real pilot epoch costs; first epoch retained');ax.legend(fontsize=7);save(fig,'figure_01_epoch_cost.png')
    fig,axes=plt.subplots(1,2,figsize=(12,4));ok=t[t.status=='PASS']
    for (model,batch),g in ok.groupby(['model','batch_rows']):
        axes[0].plot(g.train_windows,g.peak_cuda_allocated_bytes/1024**3,marker='o',label=f'{model} B{batch}')
        axes[1].plot(g.train_windows,g.sampled_process_tree_rss_bytes/1024**3,marker='o',label=f'{model} B{batch}')
    axes[0].set_ylabel('Peak CUDA allocated GiB (trial incl. round-trip)');axes[1].set_ylabel('Sampled process-tree RSS GiB')
    for ax in axes:ax.set_xlabel('TRAIN pilot windows');ax.legend(fontsize=7)
    axes[0].set_title('Zero CUDA memory means CPU pilot');axes[1].set_title('RSS sampling100ms; not system peak');save(fig,'figure_02_memory.png')
    fig,ax=plt.subplots(figsize=(11,4));cost=loader.copy();cost['rows_per_second']=cost.rows/cost.seconds
    ax.barh(cost.trial_id,cost.rows_per_second);ax.set_xlabel('Rows/s: cache gather + NumPy transforms, no GPU/model');ax.set_title('Warm-cache loader probes after actual history reconstruction');ax.tick_params(axis='y',labelsize=7);save(fig,'figure_03_loader.png')
    fig,ax=plt.subplots(figsize=(10,4));ax.plot(trees.train_windows,trees.fit_seconds,marker='o',label='NativeCPUfit');ax.plot(trees.train_windows,trees.matrix_preparation_seconds,marker='o',label='Selectedmatrix preparation');ax.set_xlabel('TRAIN pilot windows');ax.set_ylabel('Seconds');ax.set_title('LightGBM fixed-round pilot costs; no convergence claim');ax.legend();save(fig,'figure_04_tree_cost.png')
    fig,ax=plt.subplots(figsize=(11,5))
    for trial,g in e.groupby('trial_id'):ax.plot(g.epoch,g.train_L1_kwh,marker='o',label=trial)
    ax.set_xlabel('Pilot epoch');ax.set_ylabel('TRAIN raw-kWhL1 diagnostic');ax.set_title('Training diagnostics only; not validation/test performance');ax.legend(fontsize=6,ncol=2);save(fig,'figure_05_training_diagnostic.png')

def show(folder):
    import pandas as pd
    from IPython.display import display,HTML,Image,FileLink
    p=Path(folder);display(HTML('<h2>NB05 — Pilot cửa sổ và mô hình thật trên TRAIN</h2>'))
    for name in ['summary.json','hardware.json','sampling_contract.json','cache_preparation.json','cache_memory.json','pilot_model_contract.json','pilot_train_scalers.json','BUDGET_REVIEW.json']:
        f=p/name
        if f.exists():display(HTML('<h3>'+name+'</h3>'));display(pd.DataFrame([{'field':k,'value':str(v)} for k,v in json.loads(f.read_text(encoding='utf-8')).items()]));display(FileLink(str(f)))
    for name in ['feature_file_verification.csv','history_loader_progress.csv','real_feature_parity.csv','loader_probe.csv','neural_epochs.csv','neural_trials.csv','tree_trials.csv']:
        f=p/name
        if f.exists():
            a=pd.read_csv(f);display(HTML('<h3>'+name+' — '+str(len(a))+' dòng, preview24</h3>'));display(a.head(24));display(FileLink(str(f)))
    for f in sorted(p.glob('figure_*.png')):display(Image(filename=str(f)))
    display(HTML('<p><b>Đây là pilot tài nguyên trên dữ liệu thật. TRAINloss không phải độ chính xác tổng quát; chưa chọn mô hình, chưa đánh giá VALIDATION/TEST. Gửi ZIP để đối chiếu và chốt ngân sách trước NB07.</b></p>'))
