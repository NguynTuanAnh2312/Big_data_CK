"""NB03 aggregate-only presentation. No per-row London data loaded in pandas."""
from pathlib import Path
import json

def figures(folder):
    import matplotlib
    matplotlib.use('Agg')
    import matplotlib.pyplot as plt
    import matplotlib.dates as dates
    import pandas as pd
    p=Path(folder);df=pd.read_csv(p/'split_coverage_summary.csv');labels=df.fold+' / '+df.role
    colors={'TRAIN':'#287c82','VALIDATION_STOP':'#ca9c30','VALIDATION_SELECT':'#bb7139','VALIDATION':'#ca9c30','TEST':'#854899'}
    def save(fig,name):fig.tight_layout();fig.savefig(p/name,dpi=145,bbox_inches='tight');plt.close(fig)
    fig,ax=plt.subplots(figsize=(12,7))
    for i,r in df.iterrows():
        start=dates.date2num(pd.Timestamp(r['start']).to_pydatetime());end=dates.date2num(pd.Timestamp(r['end']).to_pydatetime())
        ax.broken_barh([(start,end-start)],(i-.35,.7),facecolors=colors[r.role])
    ax.set_yticks(range(len(df)));ax.set_yticklabels(labels);ax.xaxis_date();ax.xaxis.set_major_formatter(dates.DateFormatter('%Y-%m'));ax.invert_yaxis();ax.set_title('Proposed chronological splits [start,end); source coordinates, time review pending');ax.tick_params(axis='x',rotation=30);save(fig,'figure_01_split_timeline.png')
    fig,ax=plt.subplots(figsize=(12,6));ax.barh(labels,df.observed_rows,color=[colors[r] for r in df.role]);ax.invert_yaxis();ax.set_xscale('log');ax.set_xlabel('Observed source rows (log); not eligible forecasting windows');ax.set_title('Every-fold source coverage; expanding TRAIN ranges reuse history');save(fig,'figure_02_split_rows.png')
    fig,ax=plt.subplots(figsize=(12,6));y=list(range(len(df)))
    ax.barh([i-.18 for i in y],df.in_span_coverage_percent,height=.35,label='Within observed meter spans')
    ax.barh([i+.18 for i in y],df.full_panel_coverage_percent,height=.35,label='Full meter × interval panel')
    ax.set_yticks(y);ax.set_yticklabels(labels);ax.invert_yaxis();ax.set_xlim(0,102);ax.set_xlabel('Coordinate coverage (%); denominators differ');ax.set_title('Coverage denominators; no physical-time or window-eligibility claim');ax.legend();save(fig,'figure_03_coverage_denominators.png')
    fig,ax=plt.subplots(figsize=(12,5));sub=df[df.role!='TRAIN'];unknown=sub.meters_without_fold_train_rows.fillna(0)
    ax.barh(sub.fold+' / '+sub.role,unknown);ax.invert_yaxis();ax.set_xlabel('Observed meters with no observations in that fold TRAIN');ax.set_title('Meter exposure to fold TRAIN; no automatic model-specific dropping');save(fig,'figure_04_meter_train_exposure.png')

def show(folder):
    import pandas as pd
    from IPython.display import display,HTML,Image,FileLink
    p=Path(folder);display(HTML('<h2>NB03 — Chia TRAIN–VALIDATION–TEST và kiểm độ phủ</h2>'))
    for name in ['summary.json','source_envelope.json']:
        f=p/name
        if f.is_file():display(HTML('<h3>'+name+'</h3>'));display(pd.DataFrame([{'field':k,'value':str(v)} for k,v in json.loads(f.read_text(encoding='utf-8')).items()]))
    for name in ['split_intervals.csv','split_coverage_summary.csv','fold_row_conservation.csv','boundary_rule_checks.csv','meters_without_fold_train.csv','coverage_by_meter_and_split.csv','input_file_verification.csv']:
        f=p/name
        if f.is_file():
            df=pd.read_csv(f);display(HTML('<h3>'+name+' — '+str(len(df))+' dòng</h3>'));display(df.head(24));display(FileLink(str(f)))
    f=p/'SPLIT_CONTRACT.json'
    if f.is_file():
        d=json.loads(f.read_text(encoding='utf-8'));display(HTML('<h3>Phạm vi giao thức và điều kiện chuyển NB04</h3>'))
        display(pd.DataFrame([{'field':k,'value':str(v)} for k,v in d.items() if k!='intervals']));display(FileLink(str(f)))
    for f in sorted(p.glob('figure_*.png')):display(Image(filename=str(f)))
    display(HTML('<p><b>Các số dòng là quan sát nguồn, không phải số cửa sổ mô hình. Giữ Silver NB01. Chỉ tạo cửa sổ sau khi chính sách thời gian được phê duyệt; protocol gate còn cần common target keys ở NB04.</b></p>'))
