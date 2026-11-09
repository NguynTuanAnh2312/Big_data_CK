"""Bounded same-run tables/figures for NB05 resource evidence."""
from pathlib import Path
import json

def figures(folder):
    import pandas as pd
    import matplotlib
    matplotlib.use('Agg')
    import matplotlib.pyplot as plt
    p=Path(folder);io=pd.read_csv(p/'train_io_trials.csv');neural=pd.read_csv(p/'neural_kernel_summary.csv');tree=pd.read_csv(p/'tree_kernel_trials.csv');storage=pd.read_csv(p/'storage_planning.csv')
    def save(fig,name):fig.tight_layout();fig.savefig(p/name,dpi=145,bbox_inches='tight');plt.close(fig)
    fig,ax=plt.subplots(figsize=(9,4));ax.bar(io.repeat.astype(str),io.seconds);ax.set_xlabel('Within-session repeat');ax.set_ylabel('Measured query seconds');ax.set_title('Real winter TRAIN projected scan; not cold IO or window loading');save(fig,'figure_01_train_source_io.png')
    fig,ax=plt.subplots(figsize=(12,6))
    if len(neural):
        labels=neural.kernel+' / '+neural.device+' / batch'+neural.batch_rows.astype(str)
        ax.barh(labels,neural.synthetic_rows_per_second_at_median);ax.invert_yaxis()
    else:ax.text(.5,.5,'No complete successful synthetic neural condition',ha='center',transform=ax.transAxes)
    ax.set_xlabel('Synthetic reused-batch rows/s; not London fit throughput');ax.set_title('Float32 optimizer-step calibration');save(fig,'figure_02_synthetic_neural.png')
    fig,ax=plt.subplots(figsize=(10,5));passed=tree[tree.status=='PASS']
    if len(passed):ax.barh(passed.rows.astype(str)+' rows / '+passed.features.astype(str)+' features',passed.fit_seconds);ax.invert_yaxis()
    else:ax.text(.5,.5,'No successful synthetic tree condition',ha='center',transform=ax.transAxes)
    ax.set_xlabel('Measured native dataset+fit seconds');ax.set_title('LightGBM synthetic kernels; no London accuracy comparison');save(fig,'figure_03_synthetic_tree.png')
    fig,ax=plt.subplots(figsize=(10,5));ax.plot(storage.planning_rows,storage.dense_float32_history48_gib,marker='o',label='48float32history values/target');ax.plot(storage.planning_rows,storage.dense_float32_history336_gib,marker='o',label='336float32history values/target');ax.set_xscale('log');ax.set_yscale('log');ax.set_xlabel('Planning rows');ax.set_ylabel('Arithmetic array payload (GiB)');ax.set_title('Dense history payload only; not measured RAM or compressed storage');ax.legend();save(fig,'figure_04_storage_arithmetic.png')

def show(folder):
    import pandas as pd
    from IPython.display import display,HTML,Image,FileLink
    p=Path(folder);display(HTML('<h2>NB05 — Tài nguyên và kế hoạch ngân sách</h2>'))
    for name in ['summary.json','hardware.json','train_io_summary.json','BUDGET_PROPOSAL.json']:
        f=p/name
        if f.is_file():display(HTML('<h3>'+name+'</h3>'));display(pd.DataFrame([{'field':k,'value':str(v)} for k,v in json.loads(f.read_text(encoding='utf-8')).items()]))
    for name in ['train_io_trials.csv','neural_kernel_trials.csv','neural_kernel_summary.csv','tree_kernel_trials.csv','storage_planning.csv','compute_component_scenarios.csv','input_file_verification.csv']:
        f=p/name
        if f.is_file():
            d=pd.read_csv(f);display(HTML('<h3>'+name+' — '+str(len(d))+' dòng, xem tối đa24</h3>'));display(d.head(24));display(FileLink(str(f)))
    for f in sorted(p.glob('figure_*.png')):display(Image(filename=str(f)))
    display(HTML('<p><b>Workload mô hình là giả lập, không phải kết quả dự báo London. Chưa khóa ngân sách fit: cần time policy, dữ liệu cửa sổ và pilot loader/mô hình thật. Các giới hạn này phải được giữ khi đưa số liệu vào báo cáo.</b></p>'))
