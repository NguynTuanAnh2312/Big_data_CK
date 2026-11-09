"""NB04 presentation, bounded aggregate tables only."""
from pathlib import Path
import json

def figures(folder):
    import matplotlib
    matplotlib.use('Agg')
    import matplotlib.pyplot as plt
    import pandas as pd
    p=Path(folder);d=pd.read_csv(p/'coordinate_readiness_by_split.csv');labels=d.fold+' / '+d.role;y=list(range(len(d)))
    def save(fig,name):fig.tight_layout();fig.savefig(p/name,dpi=145,bbox_inches='tight');plt.close(fig)
    fig,ax=plt.subplots(figsize=(12,7))
    ax.barh([i-.18 for i in y],d.eligible48,height=.35,label='48-history coordinate candidates')
    ax.barh([i+.18 for i in y],d.eligible336,height=.35,label='Common336 coordinate candidates')
    ax.set_yticks(y);ax.set_yticklabels(labels);ax.invert_yaxis();ax.set_xlabel('Source-coordinate eligible keys; physical clock semantics not certified');ax.legend();save(fig,'figure_01_coordinate_candidates.png')
    fig,ax=plt.subplots(figsize=(12,7));total=d.source_rows.replace(0,float('nan'));left=0
    for col,label in [('warmup336','Insufficient retained history'),('gap_in_accepted_history336','Gap in retained history'),('eligible336','Coordinate candidate')]:
        values=(100*d[col]/total).fillna(0);ax.barh(labels,values,left=left,label=label);left=values if isinstance(left,int) else left+values
    ax.invert_yaxis();ax.set_xlim(0,100);ax.set_xlabel('Source rows (%) — mutually exclusive coordinate reasons');ax.legend(loc='lower left');save(fig,'figure_02_coordinate_attrition.png')
    fig,ax=plt.subplots(figsize=(12,6));ax.barh(labels,d.eligible48-d.eligible336);ax.invert_yaxis();ax.set_xlabel('Additional coordinate candidates lost by336versus48requirement');ax.set_title('History-length coverage cost; no model-error comparison');save(fig,'figure_03_history_coverage_cost.png')

def show(folder):
    import pandas as pd
    from IPython.display import display,HTML,Image,FileLink
    p=Path(folder);display(HTML('<h2>NB04 — Đặc trưng nhân quả và độ sẵn sàng lịch sử</h2>'))
    for name in ['summary.json','time_policy.json','coordinate_readiness_summary.json','NEXT_STAGE_CONTRACT.json','feature_spec.json']:
        f=p/name
        if f.exists():display(HTML('<h3>'+name+'</h3>'));display(pd.DataFrame([{'field':k,'value':str(v)} for k,v in json.loads(f.read_text(encoding='utf-8')).items()]))
    for name in ['synthetic_feature_checks.csv','built_feature_samples.csv','build_progress.csv','disk_usage.csv','coordinate_readiness_by_bucket.csv','coordinate_readiness_by_split.csv','coordinate_readiness_by_meter_split.csv','input_file_verification.csv','common_keys_by_split.csv']:
        f=p/name
        if f.exists():
            d=pd.read_csv(f);display(HTML('<h3>'+name+' — '+str(len(d))+' dòng; xem tối đa24</h3>'));display(d.head(24));display(FileLink(str(f)))
    for f in sorted(p.glob('figure_*.png')):display(Image(filename=str(f)))
    display(HTML('<p><b>BUILD theo revision4 tạo dữ liệu cho thí nghiệm theo lưới timestamp nguồn với giả định công bố rõ. Clock/DST và đầu-cuối khoảng đo chưa được xác minh. Giữ cả DATA mới và Silver NB01; gửi ZIP để đối chiếu trước pilot thật.</b></p>'))
