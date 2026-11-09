"""Same-run NB02 tables and figures. Small aggregate CSVs only; no whole Silver to pandas."""
from pathlib import Path
import json

def figures(folder):
    import matplotlib
    matplotlib.use('Agg')
    import matplotlib.pyplot as plt
    import pandas as pd
    p=Path(folder)
    daily=pd.read_csv(p/'daily_coordinate_coverage.csv',parse_dates=['source_date'])
    # Missing calendar dates remain NaN; never draw a continuous line through absent days.
    daily=daily.set_index('source_date').reindex(pd.date_range(daily.source_date.min(),daily.source_date.max(),freq='D')).rename_axis('source_date').reset_index()
    meter=pd.read_csv(p/'coordinate_gaps_by_meter.csv')
    duplicates=pd.read_csv(p/'duplicate_coordinate_dates.csv')
    slots=pd.read_csv(p/'transition_neighbourhood_slots.csv')
    def save(fig,name):
        fig.tight_layout();fig.savefig(p/name,dpi=145,bbox_inches='tight');plt.close(fig)
    fig,ax=plt.subplots(2,1,figsize=(12,7),sharex=True)
    ax[0].plot(daily.source_date,daily.rows,marker='.',markersize=3);ax[0].set_ylabel('Accepted rows');ax[0].set_title('Daily coverage in source coordinates; missing days are not interpolated')
    ax[1].plot(daily.source_date,daily.observed_meters,marker='.',markersize=3,label='Observed meters')
    ax[1].plot(daily.source_date,daily.meters_48_slots,marker='.',markersize=3,label='Meters with 48 distinct slots');ax[1].legend();ax[1].set_ylabel('Meters');save(fig,'figure_01_daily_coverage.png')
    fig,ax=plt.subplots(figsize=(10,4));ax.hist(meter.missing_coordinate_slots,bins=45);ax.set_yscale('symlog');ax.set_xlabel('Missing source-coordinate slots within meter observed span');ax.set_ylabel('Meters (symlog)');ax.set_title('Coordinate gaps; not physical-time or forecast-window coverage');save(fig,'figure_02_coordinate_gaps.png')
    fig,ax=plt.subplots(figsize=(11,4))
    if len(duplicates):
        agg=duplicates.groupby('source_date').extra_rows.sum().sort_values(ascending=False).head(20)
        agg.plot.bar(ax=ax);ax.tick_params(axis='x',rotation=55)
    else:ax.text(.5,.5,'No duplicate extra rows',ha='center',transform=ax.transAxes)
    ax.set_title('Top20 source dates by collapsed duplicate extra rows');ax.set_ylabel('Extra rows');save(fig,'figure_03_duplicate_dates.png')
    fig,ax=plt.subplots(figsize=(12,6))
    if len(slots):
        grid=slots.groupby(['source_date','slot'])['rows'].sum().unstack('slot',fill_value=0).reindex(columns=range(48),fill_value=0)
        im=ax.imshow(grid.to_numpy(),aspect='auto',interpolation='nearest');fig.colorbar(im,ax=ax,label='Observed rows')
        ax.set_yticks(range(len(grid)));ax.set_yticklabels(grid.index,fontsize=7);ax.set_xticks(range(0,48,4));ax.set_xticklabels([str(k//2).zfill(2)+':00' for k in range(0,48,4)])
    else:ax.text(.5,.5,'No observations near candidate transition dates',ha='center',transform=ax.transAxes)
    ax.set_title('Source slots near UK transition dates; patterns do not prove source clock');ax.set_xlabel('Source-coordinate time');save(fig,'figure_04_transition_slots.png')
    (p/'presentation_environment.json').write_text(json.dumps({'pandas':pd.__version__,'matplotlib':matplotlib.__version__,'scope':'Figures from same-run aggregate CSVs; no model outcomes or timezone inference'},indent=2),encoding='utf-8')

def show(folder):
    import pandas as pd
    from IPython.display import display,HTML,Image,FileLink
    p=Path(folder)
    display(HTML('<h2>NB02 — Kết quả của đúng lần chạy</h2>'))
    for name in ['summary.json','silver_recomputed_summary.json','coordinate_gap_summary.json','source_claim_review.json']:
        f=p/name
        if f.exists():
            display(HTML('<h3>'+name+'</h3>'));v=json.loads(f.read_text(encoding='utf-8'))
            display(pd.DataFrame([{'field':k,'value':str(x)} for k,x in v.items()]))
    for name in ['input_file_verification.csv','tariff_inventory.csv','daily_coordinate_coverage.csv','coordinate_gaps_by_meter.csv','uk_clock_hypothesis_dates.csv','transition_neighbourhood_slots.csv','duplicate_coordinate_dates.csv','duplicate_key_samples.csv']:
        f=p/name
        if f.exists():
            df=pd.read_csv(f);display(HTML('<h3>'+name+' — '+str(len(df))+' dòng; hiển thị tối đa20</h3>'));display(df.head(20));display(FileLink(str(f)))
    f=p/'document_inventory.json'
    if f.exists():display(HTML('<h3>Tài liệu thu thập — cần xét phạm vi áp dụng</h3>'));display(pd.DataFrame(json.loads(f.read_text(encoding='utf-8'))))
    for f in sorted(p.glob('figure_*.png')):display(Image(filename=str(f)))
    display(HTML('<p><b>Hoàn tất kiểm tra kỹ thuật không tự xác nhận timezone/DST. Giữ Silver NB01; gửi ZIP NB02 để đối chiếu và chốt chính sách thời gian trước NB03.</b></p>'))
