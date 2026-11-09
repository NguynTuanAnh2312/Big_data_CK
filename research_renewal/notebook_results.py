"""Tables and figures derived from this run's artifacts; no preset London results."""
from pathlib import Path
import json
import pandas as pd

def read_json(root,name):
    return json.loads((Path(root)/name).read_text(encoding='utf-8'))

def ledger_table(root):
    ledger=read_json(root,'row_ledger.json')
    rows=[]
    for key,label in [('rejected_rows','Rejected input rows'),('conflict_rows','Rows in quarantined conflicting keys'),
                      ('collapsed_duplicate_rows','Collapsed equal-value duplicate rows'),('silver_rows','Accepted unique Silver keys')]:
        rows.append({'component':label,'rows':int(ledger[key]),'percent_of_raw':100*ledger[key]/ledger['raw_rows']})
    return pd.DataFrame(rows)

def export_figures(root):
    import matplotlib
    matplotlib.use('Agg')
    import matplotlib.pyplot as plt
    root=Path(root)
    (root/'presentation_environment.json').write_text(json.dumps({'pandas':pd.__version__,'matplotlib':matplotlib.__version__,'figure_source':'Current run artifacts only; no fixed London metrics','preview_rule':'First20 rows in explicit key order; no favorable-case selection'},indent=2),encoding='utf-8')
    plt.rcParams.update({'font.size':10,'axes.spines.top':False,'axes.spines.right':False})
    def save(fig,name):
        fig.tight_layout();fig.savefig(root/name,dpi=150,bbox_inches='tight');plt.close(fig)
    table=ledger_table(root);table.to_csv(root/'row_conservation_table.csv',index=False)
    ledger=read_json(root,'row_ledger.json')
    assert int(table.rows.sum())==int(ledger['raw_rows'])
    fig,ax=plt.subplots(figsize=(10,4))
    ax.barh(table.component,table.rows,color=['#c87849','#ba5050','#b69b45','#277e82'])
    ax.set_xscale('symlog',linthresh=1);ax.set_xlabel('Rows (symlog; zero retained)')
    ax.set_title('Disjoint row accounting: four components sum to RAW')
    for i,n in enumerate(table.rows):ax.text(n,i,f' {n:,}',va='center')
    save(fig,'figure_01_row_accounting.png')
    quality=pd.Series(read_json(root,'row_quality.json'),dtype='int64').sort_values()
    fig,ax=plt.subplots(figsize=(9,4));ax.barh(quality.index,quality.values,color='#427d9b')
    ax.set_xscale('symlog',linthresh=1);ax.set_xlabel('Source rows (symlog)');ax.set_title('Input row classification, before key reconciliation')
    save(fig,'figure_02_input_quality.png')
    monthly=pd.DataFrame(read_json(root,'monthly_coverage.json'))
    fig,axes=plt.subplots(2,1,figsize=(11,6),sharex=True)
    axes[0].plot(monthly.year_month,monthly.rows,marker='o',color='#277e82');axes[0].set_ylabel('Accepted keys')
    axes[1].plot(monthly.year_month,monthly.meters,marker='o',color='#ae6a40');axes[1].set_ylabel('Meters');axes[1].tick_params(axis='x',rotation=60)
    axes[0].set_title('Monthly source-coordinate coverage; boundary months may be partial')
    save(fig,'figure_03_monthly_coverage.png')
    meters=pd.read_csv(root/'source_coordinate_coverage_by_meter.csv')
    meters['missing_fraction_within_observed_span']=meters.naive_missing_slots/meters.naive_span_slots
    meters.to_csv(root/'meter_coverage_with_fraction.csv',index=False)
    fig,axes=plt.subplots(1,2,figsize=(11,4))
    axes[0].hist(meters.accepted_keys,bins=min(30,max(1,len(meters))),color='#427d9b');axes[0].set_xlabel('Accepted keys per meter');axes[0].set_ylabel('Meters')
    axes[1].hist(meters.missing_fraction_within_observed_span*100,bins=min(30,max(1,len(meters))),color='#ae6a40');axes[1].set_xlabel('Missing source-coordinate slots within observed span (%)');axes[1].set_ylabel('Meters')
    fig.suptitle('Meters with at least one accepted key; not forecast-window coverage')
    save(fig,'figure_04_meter_coverage.png')
    keys=pd.read_csv(root/'key_quality_by_meter.csv')
    conflict=keys[keys.key_status=='conflict_quarantined'].sort_values(['source_rows','meter_id'],ascending=[False,True]).head(20)
    fig,ax=plt.subplots(figsize=(10,4))
    if len(conflict):
        ax.bar(conflict.meter_id,conflict.source_rows,color='#ba5050');ax.tick_params(axis='x',rotation=70)
        ax.set_ylabel('Source rows in conflicting keys');ax.set_title('Up to 20 meters with most conflicting source rows')
    else:
        ax.text(.5,.5,'No conflicting keys in this run',ha='center',va='center',transform=ax.transAxes);ax.set_axis_off()
    save(fig,'figure_05_conflicts.png')
    return sorted(root.glob('figure_*.png'))

def show_outputs(root):
    from IPython.display import display, Markdown, Image, FileLink
    root=Path(root)
    def title(text):display(Markdown('### '+text))
    def table_file(name,limit=20):
        path=root/name
        if path.exists():
            df=pd.read_csv(path)
            display(df.head(limit));display(Markdown(f'Bảng đầy đủ: **{len(df):,} dòng**; xem/tải CSV bên dưới.'))
            display(FileLink(str(path)))
    title('Kết quả của lượt chạy hiện tại')
    summary=read_json(root,'summary.json')
    display(pd.DataFrame([{'status':summary['status'],'runtime_seconds':summary.get('seconds'),
                          'training_performed':summary.get('training_performed',False),'evidence_directory':str(root)}]))
    if (root/'source_manifest.json').exists():
        title('Nguồn dữ liệu và xác thực')
        source=read_json(root,'source_manifest.json')
        display(pd.DataFrame([{'field':k,'value':json.dumps(v,ensure_ascii=False) if isinstance(v,dict) else str(v)} for k,v in source.items()]))
    if (root/'row_ledger.json').exists():
        title('Bảo toàn số dòng và tổng quan Silver')
        ledger=read_json(root,'row_ledger.json');display(ledger_table(root))
        display(Markdown(f"**RAW: {ledger['raw_rows']:,} dòng. Tổng bốn thành phần: {int(ledger_table(root).rows.sum()):,}.**"))
        display(pd.DataFrame([{k:ledger[k] for k in ['silver_rows','meters','zero_rows','first','last']}]))
        zero_pct=100*ledger['zero_rows']/ledger['silver_rows']
        display(Markdown(f'Các giá trị 0 được giữ: **{zero_pct:.4f}% số khóa Silver**.'))
    if (root/'row_quality.json').exists():
        title('Phân loại chất lượng dòng nguồn')
        display(pd.Series(read_json(root,'row_quality.json'),name='source_rows').rename_axis('reason').reset_index())
    if (root/'monthly_coverage.json').exists():
        title('Độ phủ theo tháng — hiển thị toàn bộ các tháng')
        monthly=pd.DataFrame(read_json(root,'monthly_coverage.json'));display(monthly)
    title('Chất lượng và độ phủ theo công tơ')
    for filename in ['row_quality_by_meter.csv','key_quality_by_meter.csv','source_coordinate_coverage_by_meter.csv']:
        display(Markdown('**'+filename+'**'));table_file(filename)
    coverage_path=root/'meter_coverage_with_fraction.csv'
    if coverage_path.exists():
        coverage=pd.read_csv(coverage_path)
        display(Markdown('**20 công tơ có tỷ lệ thiếu tọa độ thời gian cao nhất trong khoảng quan sát riêng**'))
        display(coverage.sort_values(['missing_fraction_within_observed_span','meter_id'],ascending=[False,True]).head(20))
    title('Ví dụ bản ghi — chọn theo thứ tự khóa, không chọn theo kết quả đẹp')
    for filename in ['silver_preview.csv','quarantine_rows_preview.csv','quarantine_keys_preview.csv']:
        display(Markdown('**'+filename+'**'));table_file(filename)
    title('Biểu đồ từ dữ liệu của chính lượt chạy')
    for figure in sorted(root.glob('figure_*.png')):display(Image(filename=str(figure)))
    if (root/'time_gate.json').exists():
        title('Điều kiện để chuyển sang tạo cửa sổ')
        gate=read_json(root,'time_gate.json')
        display(pd.DataFrame([{'field':k,'value':str(v)} for k,v in gate.items()]))
        display(Markdown('**Độ phủ trên timestamp nguồn chưa phải độ phủ theo thời gian vật lý hoặc cửa sổ dự báo. PASS dựng dữ liệu không tự nghiệm thu timezone/DST.**'))
    if summary['status'].startswith('BLOCKED'):
        title('Lượt chạy chưa hoàn tất')
        display(Markdown('Chỉ các bảng đã tạo được hiển thị; không xem kết quả một phần là nghiệm thu toàn bộ.'))
        if (root/'traceback.txt').exists():print((root/'traceback.txt').read_text(encoding='utf-8'))
    title('Tệp kết quả đầy đủ')
    files=[{'file':f.name,'bytes':f.stat().st_size} for f in sorted(root.iterdir()) if f.is_file()]
    display(pd.DataFrame(files))
    for name in ['row_conservation_table.csv','meter_coverage_with_fraction.csv']:
        if (root/name).exists():display(FileLink(str(root/name)))
