"""NB14: full TEST segmentation, with observed metadata and meter-weighted CDFs."""
from report_diagnostics_common import *


def meter_metadata(e, resources, config):
    import re
    from datetime import datetime
    import pyarrow as pa
    import pyarrow.compute as pc
    import pyarrow.parquet as pq
    root, files = resolve_silver(config, resources)
    row_count, tariffs, train_sum, train_count = 0, {}, {}, {}
    for i, file in enumerate(files):
        for batch in pq.ParquetFile(root / file['path']).iter_batches(batch_size=config['batch_rows'], columns=['meter_id','tariff','source_timestamp','energy_kwh']):
            table = pa.Table.from_batches([batch])
            row_count += table.num_rows
            pairs = table.select(['meter_id', 'tariff']).group_by(['meter_id', 'tariff']).aggregate([])
            for meter, tariff in zip(pairs['meter_id'].to_pylist(), pairs['tariff'].to_pylist()):
                require(re.fullmatch(r'MAC\d{6}', meter) is not None, 'Invalid meter code')
                tariffs.setdefault(int(meter[3:]), set()).add('Unknown' if tariff is None else str(tariff))
            boundary = pa.scalar(datetime(2013, 9, 1), type=table.schema.field('source_timestamp').type)
            train = table.filter(pc.less(table['source_timestamp'], boundary))
            if train.num_rows:
                group = train.group_by('meter_id').aggregate([('energy_kwh', 'sum'), ('energy_kwh', 'count')])
                for meter, total, n in zip(group['meter_id'].to_pylist(), group['energy_kwh_sum'].to_pylist(), group['energy_kwh_count'].to_pylist()):
                    code = int(meter[3:])
                    train_sum[code] = train_sum.get(code, 0.) + total
                    train_count[code] = train_count.get(code, 0) + int(n)
        if (i+1) % 64 == 0:
            print('Silver meter metadata', i+1, '/', len(files), flush=True)
    ledger = read_json(resources/'evidence/source/row_ledger.json')
    e.check('SILVER_METADATA_ROW_COUNT', row_count == ledger['silver_rows'])
    e.check('SILVER_METADATA_METER_COUNT', len(tariffs) == ledger['meters'])
    rows = []
    for meter, values in sorted(tariffs.items()):
        label = next(iter(values)) if len(values) == 1 else 'Mixed'
        if label not in ['Std', 'ToU', 'Mixed']:
            label = 'Unknown'
        n = train_count.get(meter, 0)
        rows.append({'meter_code': meter, 'tariff': label, 'observed_tariff_values': '|'.join(sorted(values)),
                     'train_rows': n, 'train_mean_kwh': train_sum.get(meter, 0)/n if n else np.nan})
    return e.table('01_meter_tariff_and_TRAIN_load', pd.DataFrame(rows))


def binned_median(x, y, bins):
    """Median and IQR of y within quantile bins of x (equal meter counts per bin)."""
    frame = pd.DataFrame({'x': x, 'y': y}).dropna()
    frame = frame[frame.x > 0]
    frame['bin'] = pd.qcut(frame.x, bins, duplicates='drop')
    out = frame.groupby('bin', observed=True).agg(x_median=('x', 'median'), meters=('y', 'size'), y_median=('y', 'median'),
                                                  y_p25=('y', lambda v: v.quantile(.25)), y_p75=('y', lambda v: v.quantile(.75)),
                                                  improved_pct=('y', lambda v: 100*(v > 1e-10).mean()))
    return out.reset_index(drop=True)


def segment_analysis(e, resources, config):
    meta=meter_metadata(e, resources, config)
    manifest=read_json(resources/'evidence/test/test_prediction_manifest.json')
    names=manifest['model_order']; focus=[names.index(n) for n in FOCUS]
    size=int(meta.meter_code.max())+1
    counts=np.zeros(size,dtype='int64'); demand=np.zeros(size); absolute=np.zeros((size,3)); squared=np.zeros((size,3)); signed=np.zeros((size,3))
    tariff_names=['Std','ToU','Mixed','Unknown']
    tariff_codes=np.full(size,3,dtype='int64'); known=np.zeros(size,bool)
    for row in meta.itertuples(index=False):
        tariff_codes[row.meter_code]=tariff_names.index(row.tariff); known[row.meter_code]=True
    groups={name:np.zeros((n,11)) for name,n in [('tariff',4),('day_type',2),('tariff_x_day_type',8)]}
    total=0
    for record in manifest['months']:
        arrays,order,ordered=open_prediction_month(config,resources,record)
        try:
            for lo in range(0,record['rows'],config['batch_rows']):
                keys=arrays['keys'][lo:lo+config['batch_rows']]
                code=(keys>>np.uint64(32)).astype('int64')
                require((code<size).all() and known[code].all(),'Forecast meter absent from Silver metadata')
                y=np.asarray(arrays['target'][lo:lo+config['batch_rows']])
                p=np.asarray(arrays['predictions'][lo:lo+config['batch_rows']][:,focus],dtype='float64')
                require(np.isfinite(p).all() and np.isfinite(y).all(),'Nonfinite forecast or target')
                err=p-y[:,None]; ab=np.abs(err)
                counts+=np.bincount(code,minlength=size); demand+=np.bincount(code,weights=y,minlength=size)
                for j in range(3):
                    absolute[:,j]+=np.bincount(code,weights=ab[:,j],minlength=size)
                    squared[:,j]+=np.bincount(code,weights=err[:,j]**2,minlength=size)
                    signed[:,j]+=np.bincount(code,weights=err[:,j],minlength=size)
                # 1970-01-01 was a Thursday: (days + 3) % 7 gives Monday = 0, ..., Sunday = 6.
                days=((keys&np.uint64(0xffffffff))//86400).astype('int64')
                weekend=((days+3)%7>=5).astype('int64')
                tariff=tariff_codes[code]
                vals=np.column_stack([np.ones(len(y)),y,ab,err**2,err])
                for name,index in [('tariff',tariff),('day_type',weekend),('tariff_x_day_type',2*tariff+weekend)]:
                    for j in range(vals.shape[1]):
                        groups[name][:,j]+=np.bincount(index,weights=vals[:,j],minlength=len(groups[name]))
                total+=len(y)
            print('Segmented',record['month'],flush=True)
        finally:
            close_arrays(arrays)
    valid=np.flatnonzero(counts)
    e.check('TEST_ROW_COVERAGE',total==manifest['rows']==int(counts.sum()))
    e.check('TEST_METER_COVERAGE',len(valid)==manifest['meters'])
    meter=pd.DataFrame({'meter_code':valid,'rows':counts[valid],'TEST_mean_kwh':demand[valid]/counts[valid]})
    for j,name in enumerate(FOCUS):
        meter[name]=absolute[valid,j]/counts[valid]
    meter=meter.merge(meta,on='meter_code',validate='one_to_one')
    meter['gain_vs_LSTM_kwh']=meter[FOCUS[0]]-meter[FOCUS[2]]
    meter['gain_vs_equal_kwh']=meter[FOCUS[1]]-meter[FOCUS[2]]
    meter['relative_gain_vs_LSTM_pct']=np.where(meter[FOCUS[0]]>0,100*meter.gain_vs_LSTM_kwh/meter[FOCUS[0]],np.nan)
    meter['relative_gain_vs_equal_pct']=np.where(meter[FOCUS[1]]>0,100*meter.gain_vs_equal_kwh/meter[FOCUS[1]],np.nan)
    e.table('02_TEST_meter_error_and_gain',meter)
    expected=pd.read_csv(resources/'evidence/test/test_meter_mae.csv').set_index('meter_code')
    for name in FOCUS:
        e.check('PER_METER_MAE_'+name,np.allclose(meter[name],expected.loc[meter.meter_code,name],atol=1e-10,rtol=1e-8))
    rows=[]
    labels={'tariff':tariff_names,'day_type':['Weekday','Weekend'],
            'tariff_x_day_type':[f'{t} / {d}' for t in tariff_names for d in ['Weekday','Weekend']]}
    for grouping,stats in groups.items():
        e.check('GROUP_COUNTS_'+grouping,int(stats[:,0].sum())==total)
        for k,g in enumerate(stats):
            for j,model in enumerate(FOCUS):
                n=int(g[0]); rows.append({'grouping':grouping,'group':labels[grouping][k],'model':model,'rows':n,
                  'MAE_kwh':g[2+j]/n if n else np.nan,'RMSE_kwh':np.sqrt(g[5+j]/n) if n else np.nan,
                  'bias_kwh':g[8+j]/n if n else np.nan,'mean_actual_kwh':g[1]/n if n else np.nan,
                  'WAPE_pct':100*g[2+j]/g[1] if n and g[1] else np.nan})
    segments=pd.DataFrame(rows)
    e.table('03_segment_metrics',segments,36)
    # Report-ready wide view: MAE per method and reduction of the adaptive gate versus each reference.
    wide=segments[segments.rows>0].pivot_table(index=['grouping','group','rows','mean_actual_kwh'],columns='model',values='MAE_kwh').reset_index()
    wide['gate_vs_LSTM_pct']=100*(wide[FOCUS[0]]-wide[FOCUS[2]])/wide[FOCUS[0]]
    wide['gate_vs_equal_pct']=100*(wide[FOCUS[1]]-wide[FOCUS[2]])/wide[FOCUS[1]]
    e.table('03b_segment_MAE_report_view',wide[['grouping','group','rows','mean_actual_kwh',*FOCUS,'gate_vs_LSTM_pct','gate_vs_equal_pct']])
    coverage=meter.groupby('tariff',as_index=False).agg(meters=('meter_code','size'),rows=('rows','sum'),
                        macro_LSTM_MAE=(FOCUS[0],'mean'),macro_equal_MAE=(FOCUS[1],'mean'),macro_gate_MAE=(FOCUS[2],'mean'))
    e.table('04_tariff_coverage_macro_MAE',coverage)
    cdf=[]
    fig,ax=plt.subplots(figsize=(8.5,5),layout='constrained')
    for name in FOCUS:
        x=np.sort(meter[name].to_numpy()); y=np.arange(1,len(x)+1)/len(x)
        ax.step(x,100*y,where='post',color=COLOR[name],lw=1.8,label=f'{SHORT[name]} (trung vị {vn(float(np.median(x)))} kWh)')
        cdf.append(pd.DataFrame({'model':name,'MAE_kwh':x,'empirical_CDF':y}))
    ax.set_xscale('log'); ax.set_ylim(0,100)
    ax.set_xlabel('MAE trên TEST của từng công tơ (kWh, trục log)'); ax.set_ylabel('% số công tơ (mỗi công tơ trọng số bằng nhau)')
    ax.set_title(f'Phân phối tích lũy MAE theo công tơ ({vn(len(meter),0)} công tơ)')
    ax.legend(loc='lower right',fontsize=9); tidy(ax,'both')
    e.table('05_meter_MAE_CDF',pd.concat(cdf,ignore_index=True),5)
    e.figure('figure_01_meter_MAE_CDF',fig)
    fig,axes=plt.subplots(1,2,figsize=(13,4.8),layout='constrained',sharey=True)
    binned=[]
    for ax,xcol,xlabel in zip(axes,['train_mean_kwh','TEST_mean_kwh'],
                              ['Tải TB của công tơ trên TRAIN (kWh, trục log; biết trước)','Tải TB của công tơ trên TEST (kWh, trục log; mô tả sau quan sát)']):
        for ycol,label,color in [('relative_gain_vs_LSTM_pct','So với LSTM gốc',COLOR['LSTM gốc']),
                                 ('relative_gain_vs_equal_pct','So với trung bình đều',COLOR['Trung bình đều'])]:
            ax.scatter(meter[xcol],meter[ycol],s=4,alpha=.18,color=color,linewidths=0)
            b=binned_median(meter[xcol],meter[ycol],10); b.insert(0,'x_variable',xcol); b.insert(1,'comparison',ycol); binned.append(b)
            ax.fill_between(b.x_median,b.y_p25,b.y_p75,color=color,alpha=.18,linewidth=0)
            ax.plot(b.x_median,b.y_median,color=color,marker='o',markersize=4,label=label+' — trung vị theo thập phân vị tải')
        ax.axhline(0,color=INK,lw=.8); ax.set_xscale('log'); ax.set_xlabel(xlabel); tidy(ax,'both')
        lo,hi=np.nanpercentile(meter[['relative_gain_vs_LSTM_pct','relative_gain_vs_equal_pct']].to_numpy(),[1,99])
        ax.set_ylim(min(lo,-1)*1.1,hi*1.1)
    axes[0].set_ylabel('Mức giảm MAE của phối hợp thích nghi (%)\n> 0: công tơ được lợi')
    handles,labels_=axes[0].get_legend_handles_labels()
    fig.legend(handles,labels_,loc='outside lower center',ncol=2,fontsize=9)
    fig.suptitle('Mức cải thiện theo thang tải của công tơ (điểm: từng công tơ; dải: P25–P75; trục tung cắt ở P1–P99)',fontsize=10)
    e.table('06b_gain_by_load_decile',pd.concat(binned,ignore_index=True))
    e.figure('figure_02_gain_by_meter_load',fig)
    summary=[]
    for col in ['gain_vs_LSTM_kwh','gain_vs_equal_kwh']:
        v=meter[col].to_numpy()
        summary.append({'comparison':col,'meters':len(v),'improved_gt_1e_10':int((v>1e-10).sum()),
                        'worse_lt_minus_1e_10':int((v < -1e-10).sum()),'ties_within_1e_10':int((np.abs(v)<=1e-10).sum()),
                        'improved_pct':100*float((v>1e-10).mean()),
                        'mean_meter_gain_kwh':float(v.mean()),'median_meter_gain_kwh':float(np.median(v))})
    e.table('06_meter_gain_summary',pd.DataFrame(summary))
    e.limits.extend(['Tariff is observed across Silver history. Mixed/Unknown meters are retained separately, never forced into Std/ToU.',
        'Tariff associations are descriptive; no causal claim about tariff effects or treatment assignment.',
        'TEST mean load is a posthoc descriptive variable. TRAIN mean load uses only readings before 2013-09-01 and is reported separately.',
        'CDF gives equal weight to each meter; segment micro-MAE gives equal weight to each forecast row.',
        'Gain-by-load panels clip the y-axis to the 1st–99th percentile for readability; all meters are in table 02.',
        'Source-coordinate weekday/weekend, without an independently verified timezone/DST interpretation.'])
