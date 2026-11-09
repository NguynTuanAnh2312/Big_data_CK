"""Same-run NB02B evidence tables/plots; plots do not approve source semantics."""
from pathlib import Path
import html
import json

def figures(folder):
    import matplotlib
    matplotlib.use('Agg')
    import matplotlib.pyplot as plt
    import pandas as pd
    p=Path(folder)
    def save(fig,name):
        fig.tight_layout();fig.savefig(p/name,dpi=140,bbox_inches='tight');plt.close(fig)
    records=json.loads((p/'document_inventory.json').read_text(encoding='utf-8'))
    doc=pd.DataFrame(records)
    counts=doc.groupby(['origin','status']).size().unstack(fill_value=0)
    fig,ax=plt.subplots(figsize=(11,5));counts.plot.barh(stacked=True,ax=ax);ax.set_xlabel('Documents');ax.set_title('Document acquisition status; acquisition is not claim verification');ax.legend(fontsize=7);save(fig,'figure_01_document_acquisition.png')
    slots=pd.read_csv(p/'transition_slot_hypotheses.csv')
    grid=slots.groupby(['source_date','slot']).accepted_rows.sum().unstack(fill_value=0).reindex(columns=range(48),fill_value=0)
    fig,ax=plt.subplots(figsize=(12,max(5,len(grid)*.22)))
    im=ax.imshow(grid.to_numpy(),aspect='auto',interpolation='nearest');fig.colorbar(im,ax=ax,label='Accepted source rows')
    ax.set_yticks(range(len(grid)));ax.set_yticklabels(grid.index,fontsize=8);ax.set_xticks(range(0,48,4));ax.set_xticklabels([f'{k//2:02d}:00' for k in range(0,48,4)])
    ax.set_title('Observed source labels near UK transitions; not source-clock proof');ax.set_xlabel('Naive source label');save(fig,'figure_02_transition_labels.png')
    distribution=pd.read_csv(p/'transition_day_distribution.csv')
    d=distribution.groupby(['source_date','unique_source_slots']).meter_days.sum().unstack(fill_value=0).reindex(columns=range(49),fill_value=0)
    # All observed counts included, no restriction to complete meter-days.
    import numpy as np
    from matplotlib.colors import LogNorm
    fig,ax=plt.subplots(figsize=(12,max(5,len(d)*.25)))
    counts=np.ma.masked_equal(d.to_numpy(),0)
    im=ax.imshow(counts,aspect='auto',interpolation='nearest',norm=LogNorm(vmin=1,vmax=max(2,int(d.to_numpy().max()))))
    fig.colorbar(im,ax=ax,label='Observed meter-tariff days (log; empty cells masked)')
    ax.set_yticks(range(len(d)));ax.set_yticklabels(d.index,fontsize=8);ax.set_xticks(range(0,49,4));ax.set_xlabel('Distinct half-hour source slots in observed day');ax.set_title('Source-slot coverage distribution; incomplete days retained');save(fig,'figure_03_meter_day_coverage.png')
    fig,ax=plt.subplots(figsize=(10,4))
    ref=p/'reference_offset_alignment.csv'
    if ref.exists():
        a=pd.read_csv(ref);ax.plot(a.shift_minutes,a.source_key_matches/a.reference_rows,marker='o',label='Source key match fraction');ax.plot(a.shift_minutes,a.energy_matches_at_tolerance/a.reference_rows,marker='o',label='Energy match fraction');ax.set_ylim(-.03,1.03);ax.set_xlabel('Source label minus reference label (minutes)');ax.legend();ax.set_title('Selected related-release alignment; does not establish interval semantics')
    else:
        ax.axis('off');ax.text(.5,.5,'REFERENCE ALIGNMENT NOT RUN\nNo related-release CSV/ZIP attached.\nNo alignment result is inferred.',ha='center',va='center',transform=ax.transAxes,fontsize=12)
    save(fig,'figure_04_reference_alignment.png')

def show(folder):
    import pandas as pd
    from IPython.display import display,HTML,Image,FileLink
    p=Path(folder)
    display(HTML('<h2>NB02B — Hồ sơ bằng chứng của đúng lần chạy</h2>'))
    for name in ['summary.json','BUILD_READINESS.json','TIME_POLICY_CANDIDATE.json','reference_alignment.json','clock_diagnostic_scope.json']:
        f=p/name
        if f.exists():
            display(HTML('<h3>'+html.escape(name)+'</h3>'));display(pd.DataFrame([{'field':k,'value':str(v)} for k,v in json.loads(f.read_text(encoding='utf-8')).items()]));display(FileLink(str(f)))
    f=p/'document_inventory.json'
    if f.exists():
        display(HTML('<h3>Tài liệu: xuất xứ, phạm vi, hash, lỗi tải/trích xuất</h3>'));display(pd.DataFrame(json.loads(f.read_text(encoding='utf-8'))))
    for name in ['synthetic_clock_checks.csv','claim_evidence_matrix.csv','candidate_excerpts.csv','transition_slot_hypotheses.csv','transition_day_distribution.csv','clock_hypothesis_summary.csv','reference_offset_alignment.csv','reference_zero_shift_by_meter.csv']:
        f=p/name
        if f.exists():
            frame=pd.read_csv(f);display(HTML('<h3>'+html.escape(name)+' — '+str(len(frame))+' dòng, preview24</h3>'));display(frame.head(24));display(FileLink(str(f)))
    for name in ['transition_meter_days.csv','input_file_verification.csv']:
        f=p/name
        if f.exists():display(HTML('<p>'+html.escape(name)+' — bảng đầy đủ trong ZIP, preview12</p>'));display(pd.read_csv(f,nrows=12));display(FileLink(str(f)))
    for f in sorted(p.glob('figure_*.png')):display(Image(filename=str(f)))
    display(HTML('<p><b>Thu thập xong không đồng nghĩa đã xác nhận clock. Gửi ZIP để đối chiếu tài liệu gốc và chốt chính sách; không tự sửa hash hoặc approved_for_windows. Giữ DATA NB01.</b></p>'))
