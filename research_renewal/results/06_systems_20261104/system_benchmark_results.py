"""NB06 scientific workload figures and same-run bounded previews."""
from pathlib import Path
import json

def figures(folder):
    import pandas as pd
    import matplotlib
    matplotlib.use('Agg')
    import matplotlib.pyplot as plt
    p=Path(folder);s=pd.read_csv(p/'timing_summary.csv');storage=pd.read_csv(p/'storage_and_preparation.csv');native=pd.read_csv(p/'native_train_file_inventory.csv')
    def save(fig,name):fig.tight_layout();fig.savefig(p/name,dpi=145,bbox_inches='tight');plt.close(fig)
    fig,ax=plt.subplots(figsize=(10,5))
    for condition,g in s[s.family=='core'].groupby('condition'):
        g=g.sort_values('actual_rows');ax.errorbar(g.actual_rows,g.mean_seconds,yerr=g.sample_sd_seconds.fillna(0),marker='o',capsize=3,label=condition)
    ax.set_xscale('log');ax.set_xlabel('Actual source rows in nested file cohorts');ax.set_ylabel('Mean query seconds ± sample SD');ax.set_title('Single-machine Spark projected aggregation; preflight-warmed reads');ax.legend();save(fig,'figure_01_core_scaling.png')
    for family,filename,title in [('format','figure_02_csv_parquet.png','Same logical data and month partitions: CSV plain versus ParquetSnappy'),('layout','figure_03_compaction.png','Controlled flat Parquet layouts; same logical records')]:
        g=s[s.family==family];fig,ax=plt.subplots(figsize=(10,5));labels=g.condition+' / '+g['query']
        ax.barh(labels,g.mean_seconds,xerr=g.sample_sd_seconds.fillna(0),capsize=3);ax.invert_yaxis();ax.set_xlabel('Mean query seconds ± sample SD');ax.set_title(title);save(fig,filename)
    fig,ax=plt.subplots(figsize=(10,5));ax.barh(storage.condition,storage.payload_bytes);ax.invert_yaxis();ax.set_xscale('log');ax.set_xlabel('Generated payload bytes (log), excluding CRC/markers');ax.set_title('Measured exported storage profiles; not a codec-isolated comparison');save(fig,'figure_04_storage_profiles.png')
    fig,ax=plt.subplots(figsize=(10,5));ax.hist(native.bytes,bins=30);ax.set_xlabel('Native winter TRAIN Parquet payload bytes per file');ax.set_ylabel('Files');ax.set_title('Native source file-size profile; separate from controlled layout copies');save(fig,'figure_05_native_file_sizes.png')

def show(folder):
    import pandas as pd
    from IPython.display import display,HTML,Image,FileLink
    p=Path(folder);display(HTML('<h2>NB06 — Big Data: Spark, định dạng và bố trí file</h2>'))
    for name in ['summary.json','hardware.json','workload_contract.json','interpretation_limits.json']:
        f=p/name
        if f.is_file():display(HTML('<h3>'+name+'</h3>'));display(pd.DataFrame([{'field':k,'value':str(v)} for k,v in json.loads(f.read_text(encoding='utf-8')).items()]))
    for name in ['timing_summary.csv','storage_and_preparation.csv','full_row_parity.csv','raw_trials.csv','native_train_file_inventory.csv','inherited_stage_wall_times.csv']:
        f=p/name
        if f.is_file():
            d=pd.read_csv(f);display(HTML('<h3>'+name+' — '+str(len(d))+' dòng; xem tối đa24</h3>'));display(d.head(24));display(FileLink(str(f)))
    for f in sorted(p.glob('figure_*.png')):display(Image(filename=str(f)))
    display(HTML('<p><b>Các phép đo là workload source TRAIN trên một máy và dữ liệu được đối chiếu. Không suy ra tốc độ cluster, accuracy mô hình, cold IO hoặc ETL RAW→feature hoàn chỉnh. Các chi phí kế thừa khác phiên không được cộng thành phép đo mới.</b></p>'))
