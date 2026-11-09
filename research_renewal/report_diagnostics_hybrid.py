"""NB13: replay only the frozen gate against saved full TEST forecasts."""
from report_diagnostics_common import *


def gate_components(gate, expert, context):
    import torch
    with torch.inference_mode():
        x = torch.from_numpy(np.ascontiguousarray(expert, dtype='float32'))
        c = torch.from_numpy(np.ascontiguousarray(context, dtype='float32'))
        logits = gate.output(gate.hidden(torch.cat((torch.log1p(10*x), c), dim=1)))
        weights = logits[:, :3].softmax(dim=1)
        blend = (weights*x).sum(dim=1)
        mean48 = torch.expm1(c[:, 3])/10
        bound = (.005 + .25*mean48).clamp_max(.25)
        correction = bound*logits[:, 3].tanh()
        raw = blend + correction
        clipped = raw.clamp_min(0)
        return tuple(t.numpy() for t in [weights, blend, correction, clipped, clipped-raw])


def feature_join_batches(root, pins, record, arrays, order, ordered, batch_rows):
    from real_window_loader import batches, column, pack_keys, seconds
    from hybrid_forecast import CONTEXT_NAMES
    end = str(np.datetime64(record['month'], 'M') + 1) + '-01'
    interval = {'start': record['month']+'-01', 'end': end}
    filled = np.zeros(len(ordered), dtype=bool)
    for file in pins['feature_files']:
        for batch in batches(root / file['path'], ['meter_id', 'source_timestamp', 'target_kwh']+list(CONTEXT_NAMES), interval, batch_rows):
            if not len(batch):
                continue
            keys = pack_keys(column(batch, 'meter_id'), seconds(column(batch, 'source_timestamp')))
            pos = np.searchsorted(ordered, keys)
            require((pos < len(ordered)).all(), 'Feature key outside saved TEST cohort')
            require(np.array_equal(ordered[pos], keys), 'Feature/prediction keys differ')
            dest = order[pos]
            require(len(np.unique(dest)) == len(dest) and not filled[dest].any(), 'Duplicate feature key')
            filled[dest] = True
            y = column(batch, 'target_kwh').to_numpy()
            require(np.allclose(arrays['target'][dest], y, rtol=0, atol=1e-12), 'Feature/prediction targets differ')
            raw_context = np.column_stack([column(batch, name).to_numpy() for name in CONTEXT_NAMES])
            require(np.isfinite(raw_context).all() and (raw_context[:, :5] >= 0).all(), 'Invalid gate context')
            context = raw_context.astype('float32')
            context[:, :5] = np.log1p(10*context[:, :5])
            yield dest, keys, y, context, raw_context[:, 3]
    require(filled.all(), f'Incomplete context join: {filled.sum()}/{len(filled)}')


def benefit_table(mae):
    """Two views: step-wise relative change (own denominator) and additive share of LSTM MAE (common denominator)."""
    a, b, c = (float(mae[name]) for name in FOCUS)
    total = a-c
    return pd.DataFrame([
        {'step': 'LSTM gốc → trung bình đều (lợi ích của việc phối hợp)', 'MAE_before': a, 'MAE_after': b, 'absolute_gain_kwh': a-b,
         'relative_gain_pct': 100*(a-b)/a, 'relative_denominator': 'LSTM MAE',
         'additive_pct_of_LSTM_MAE': 100*(a-b)/a, 'share_of_total_absolute_gain_pct': 100*(a-b)/total if total else np.nan},
        {'step': 'Trung bình đều → tầng phối hợp học (lợi ích của trọng số học)', 'MAE_before': b, 'MAE_after': c, 'absolute_gain_kwh': b-c,
         'relative_gain_pct': 100*(b-c)/b, 'relative_denominator': 'Equal-mean MAE',
         'additive_pct_of_LSTM_MAE': 100*(b-c)/a, 'share_of_total_absolute_gain_pct': 100*(b-c)/total if total else np.nan},
        {'step': 'Tổng: LSTM gốc → phối hợp thích nghi', 'MAE_before': a, 'MAE_after': c, 'absolute_gain_kwh': total,
         'relative_gain_pct': 100*total/a, 'relative_denominator': 'LSTM MAE',
         'additive_pct_of_LSTM_MAE': 100*total/a, 'share_of_total_absolute_gain_pct': 100 if total else np.nan}])


def hybrid_analysis(e, resources, config):
    import torch
    attach_runtime(resources)
    from hybrid_forecast import ForecastGate
    from real_window_loader import priority
    torch.set_num_threads(config['cpu_threads'])
    root, pins = resolve_features(config, resources)
    plan = read_json(resources / 'runtime/test_protocol.json')
    payload = torch.load(resources / 'runtime' / plan['model_files']['gate']['path'], map_location='cpu', weights_only=True)
    gate = ForecastGate().eval()
    gate.load_state_dict(payload['state_dict'], strict=True)
    e.check('FROZEN_GATE_276_PARAMETERS', sum(p.numel() for p in gate.parameters()) == 276)
    manifest = read_json(resources / 'evidence/test/test_prediction_manifest.json')
    names = manifest['model_order']
    expert_names = ['LSTM gốc', 'LSTM attention', 'LightGBM']
    expert_cols = [names.index(s) for s in expert_names]
    focus_cols = [names.index(s) for s in FOCUS]
    report_metrics = pd.read_csv(resources / 'evidence/test/test_metrics.csv').set_index('model')
    sums = np.zeros((3, len(names)), dtype='float64')
    errors_sum, errors_cross, absolute_sum, absolute_cross = np.zeros(3), np.zeros((3,3)), np.zeros(3), np.zeros((3,3))
    group_stats = {key: np.zeros((groups, 12), dtype='float64') for key, groups in [('observed_load', 4), ('history_mean48', 4), ('hour', 24)]}
    correction_edges = np.linspace(-.250001, .250001, 102)
    correction_counts = np.zeros(len(correction_edges)-1, dtype='int64')
    correction_totals = np.zeros(5)
    stages_abs = np.zeros(3)
    count, maximum_difference, formula_difference = 0, 0., 0.
    sample, sample_priorities = None, None
    traces = []
    trace_codes = None
    trace_start = int(np.datetime64(config['trace_start'], 's').astype('int64'))
    trace_end = trace_start + 3*86400
    require(str(np.datetime64(config['trace_start'], 's'))[:7] == str(np.datetime64(trace_end-1, 's'))[:7], 'Trace must fit within one month')
    for record in manifest['months']:
        print('Gate replay', record['month'], f"{record['rows']:,} rows", flush=True)
        arrays, order, ordered = open_prediction_month(config, resources, record)
        try:
            if record['month'] == config['trace_start'][:7]:
                ticks = (ordered & np.uint64(0xffffffff)).astype('int64')
                meter, n = np.unique((ordered[(ticks >= trace_start)&(ticks < trace_end)] >> np.uint64(32)), return_counts=True)
                eligible = meter[n == 144]
                require(len(eligible) >= 3, 'Fewer than three meters have all 144 trace timestamps; choose a documented date before inspecting errors')
                trace_codes = eligible[np.argsort(priority(eligible, config['seed']))[:3]]
                save_json(e.out / 'trace_selection.json', {'meter_codes': list(map(int, trace_codes)), 'start': config['trace_start'],
                         'days': 3, 'rule': 'Smallest seeded key hashes among meters with all 144 timestamps; no selection by forecast error'})
            for dest, keys, y, context, history_mean in feature_join_batches(root, pins, record, arrays, order, ordered, config['batch_rows']):
                p = np.array(arrays['predictions'][dest], copy=True)
                require(np.isfinite(p).all() and (p >= 0).all() and np.isfinite(y).all() and (y >= 0).all(), 'Invalid saved forecasts or target')
                experts = np.ascontiguousarray(p[:, expert_cols])
                weights, blend, correction, predicted, clipping = gate_components(gate, experts, context)
                require(np.allclose(weights.sum(axis=1), 1, atol=2e-7) and (weights >= 0).all(), 'Invalid simplex weights')
                reference = gate(torch.from_numpy(experts[:64]), torch.from_numpy(context[:64])).detach().numpy()
                formula_difference = max(formula_difference, float(np.abs(reference-predicted[:64]).max()))
                maximum_difference = max(maximum_difference, float(np.abs(predicted-p[:, focus_cols[-1]]).max()))
                require(np.allclose(predicted, p[:, focus_cols[-1]], rtol=1e-5, atol=1e-5), 'Replayed gate differs from saved TEST prediction')
                require(np.allclose(experts.mean(axis=1), p[:, focus_cols[1]], rtol=0, atol=1e-6), 'Saved equal mean differs')
                err = p.astype('float64')-y[:, None]
                sums += np.stack([np.abs(err).sum(axis=0), (err*err).sum(axis=0), err.sum(axis=0)])
                exerr = err[:, expert_cols]
                errors_sum += exerr.sum(axis=0); errors_cross += exerr.T@exerr
                absolute = np.abs(exerr)
                absolute_sum += absolute.sum(axis=0); absolute_cross += absolute.T@absolute
                hours = ((keys & np.uint64(0xffffffff)) % 86400 // 3600).astype('int64')
                for label, group in [('observed_load', load_bins(y)), ('history_mean48', load_bins(history_mean)), ('hour', hours)]:
                    # count, weights(3), correction, clipping, actual, focus biases(3), focus absolute errors: first/last
                    v = np.column_stack([np.ones(len(y)), weights, correction, clipping, y, err[:, focus_cols],
                                         np.abs(err[:, focus_cols[0]]), np.abs(err[:, focus_cols[-1]])])
                    for j in range(v.shape[1]):
                        group_stats[label][:,j] += np.bincount(group, weights=v[:,j], minlength=len(group_stats[label]))
                correction_counts += np.histogram(correction, correction_edges)[0]
                correction_totals += [correction.sum(dtype='float64'), np.abs(correction).sum(dtype='float64'),
                                      (correction.astype('float64')**2).sum(), np.count_nonzero(np.abs(correction)>1e-7), np.count_nonzero(clipping)]
                stages_abs += [np.abs(blend.astype('float64')-y).sum(), np.abs((blend+correction).astype('float64')-y).sum(), np.abs(predicted.astype('float64')-y).sum()]
                count += len(y)
                score = priority(keys, config['seed'])
                take = np.ones(len(keys), bool) if sample_priorities is None or len(sample_priorities)<config['plot_sample_rows'] else score<sample_priorities.max()
                part = np.column_stack([keys[take].astype('float64'), y[take], p[take][:,focus_cols]])
                if len(part):
                    sample = part if sample is None else np.concatenate([sample, part])
                    sample_priorities = score[take] if sample_priorities is None else np.concatenate([sample_priorities, score[take]])
                    if len(sample)>config['plot_sample_rows']:
                        ix = np.argpartition(sample_priorities, config['plot_sample_rows']-1)[:config['plot_sample_rows']]
                        sample, sample_priorities = sample[ix], sample_priorities[ix]
                ticks = (keys & np.uint64(0xffffffff)).astype('int64')
                if trace_codes is not None:
                    take = np.isin(keys >> np.uint64(32), trace_codes)&(ticks>=trace_start)&(ticks<trace_end)
                    if take.any():
                        frame = pd.DataFrame(p[take][:, focus_cols], columns=FOCUS)
                        frame.insert(0,'actual_kwh',y[take]); frame.insert(0,'timestamp',pd.to_datetime(ticks[take],unit='s'))
                        frame.insert(0,'meter_code',(keys[take]>>np.uint64(32)).astype('int64')); traces.append(frame)
        finally:
            close_arrays(arrays)
    e.check('FULL_TEST_JOIN', count == manifest['rows'])
    e.check('CORRECTION_HISTOGRAM_COVERAGE', int(correction_counts.sum()) == count)
    e.check('FORWARD_COMPONENT_FORMULA', formula_difference <= 1e-6, formula_difference)
    save_json(e.out / 'gate_replay_parity.json', {'rows': count, 'max_abs_saved_prediction_difference_kwh': maximum_difference,
              'component_forward_max_abs_difference_kwh': formula_difference, 'comparison_atol': 1e-5, 'comparison_rtol': 1e-5})
    metrics = pd.DataFrame({'model': names, 'rows': count, 'MAE_kwh': sums[0]/count, 'RMSE_kwh': np.sqrt(sums[1]/count), 'bias_kwh': sums[2]/count})
    for metric in ['MAE_kwh','RMSE_kwh','bias_kwh']:
        e.check('SAVED_TEST_METRIC_'+metric, np.allclose(metrics[metric], report_metrics.loc[names,metric], rtol=1e-8, atol=1e-10))
    e.table('01_recomputed_TEST_metrics', metrics, 14)
    benefit = e.table('02_ensemble_benefit_decomposition', benefit_table(metrics.set_index('model').MAE_kwh))
    fig, ax = plt.subplots(figsize=(8.5, 3.6), layout='constrained')
    parts = benefit.additive_pct_of_LSTM_MAE.to_numpy()
    ax.barh([0], [parts[0]], color=COLOR['Trung bình đều'], height=0.5, label='Phối hợp với trọng số đều')
    ax.barh([0], [parts[1]], left=[parts[0]], color=COLOR['Phối hợp thích nghi LSTM–LightGBM'], height=0.5, label='Tầng phối hợp học (276 tham số)')
    for left, width in [(0, parts[0]), (parts[0], parts[1])]:
        ax.text(left + width / 2, 0, f'{vn(width, 2)}%', ha='center', va='center', color='white', fontweight='bold')
    ax.text(parts[2] + 0.05, 0, f'tổng {vn(parts[2], 2)}%', va='center', color=INK)
    ax.set_yticks([]); ax.set_xlim(0, parts[2] * 1.25)
    ax.set_xlabel('Mức giảm MAE trên TEST, tính theo % MAE của LSTM gốc (cộng được)')
    ax.set_title('Tách lợi ích của mô hình phối hợp so với LSTM gốc')
    ax.legend(loc='upper center', bbox_to_anchor=(0.5, -0.32), ncol=2, fontsize=9)
    tidy(ax, 'x')
    e.figure('figure_benefit_decomposition', fig)
    for label, s, cross in [('signed', errors_sum, errors_cross), ('absolute', absolute_sum, absolute_cross)]:
        cov = cross - np.outer(s,s)/count
        denom = np.sqrt(np.outer(np.diag(cov),np.diag(cov)))
        corr = np.divide(cov,denom,out=np.full_like(cov,np.nan),where=denom>0)
        frame = pd.DataFrame(corr, columns=expert_names); frame.insert(0,'model',expert_names)
        e.table('03_'+label+'_error_correlation', frame)
    for label, stats in group_stats.items():
        valid = stats[:,0]>0
        average = np.divide(stats[:,1:], stats[:,[0]], out=np.full_like(stats[:,1:],np.nan), where=stats[:,[0]]>0)
        frame = pd.DataFrame(average, columns=['w_LSTM','w_attention','w_LightGBM','mean_correction_kwh','mean_clipping_kwh','mean_actual_kwh',
                             'bias_LSTM','bias_equal','bias_gate','MAE_LSTM','MAE_gate'])
        frame.insert(0,'rows',stats[:,0].astype('int64')); frame.insert(0,'group',range(len(stats)) if label=='hour' else LOAD_LABELS)
        e.table('04_gate_by_'+label, frame)
        frame = frame if label == 'hour' else frame[frame.rows > 0].reset_index(drop=True)
        weight_cols = [('w_LSTM', 'LSTM gốc'), ('w_attention', 'LSTM attention'), ('w_LightGBM', 'LightGBM')]
        fig, ax = plt.subplots(figsize=(9, 4), layout='constrained')
        if label == 'hour':
            for col, name in weight_cols:
                ax.plot(frame.group, frame[col], marker='o', markersize=3.5, color=COLOR[name], label=name)
            ax.axhline(1/3, ls=':', color=INK2, lw=1, label='Trọng số đều 1/3')
            ax.set_xticks(range(0, 24, 3), [f'{h:02d}:00' for h in range(0, 24, 3)])
            ax.set_xlabel('Giờ theo nhãn nguồn'); ax.set_title('Trọng số trung bình của tầng phối hợp theo giờ trong ngày')
        else:
            bottom = np.zeros(len(frame))
            for col, name in weight_cols:
                bars = ax.bar(range(len(frame)), frame[col], bottom=bottom, color=COLOR[name], label=name,
                              width=0.6, edgecolor='white', linewidth=1.5)
                ax.bar_label(bars, labels=[vn(v, 2) for v in frame[col]], label_type='center', color='white', fontsize=9)
                bottom += frame[col].to_numpy()
            ax.set_xticks(range(len(frame)), [f'{g}\n{vn(n, 0)} dòng' for g, n in zip(frame.group, frame.rows)])
            ax.set_xlabel('Nhóm tải thực tế tại t (kWh, phân nhóm sau quan sát)' if label == 'observed_load'
                          else 'Nhóm tải trung bình 48 bước trước (kWh, biết trước khi dự báo)')
            ax.set_title('Trọng số trung bình của tầng phối hợp theo nhóm tải')
        ax.set_ylim(0, 1.0 if label != 'hour' else max(0.6, float(frame[[c for c, _ in weight_cols]].max().max()) * 1.15))
        ax.set_ylabel('Trọng số trung bình (theo dòng)')
        ax.legend(loc='upper center', bbox_to_anchor=(0.5, -0.2 if label == 'hour' else -0.27), ncol=4, fontsize=9)
        tidy(ax)
        e.figure('figure_weights_'+label, fig)
        if label=='observed_load':
            fig, ax = plt.subplots(figsize=(9, 4.2), layout='constrained')
            x = np.arange(len(frame)); width = 0.26
            for k, (col, name) in enumerate([('bias_LSTM', 'LSTM gốc'), ('bias_equal', 'Trung bình đều'),
                                             ('bias_gate', 'Phối hợp thích nghi LSTM–LightGBM')]):
                bars = ax.bar(x + (k - 1) * width, frame[col], width=width - 0.03, color=COLOR[name], label=SHORT[name])
                ax.bar_label(bars, labels=[vn(v, 3) for v in frame[col]], padding=2, fontsize=7.5)
            ax.axhline(0, color=INK, lw=.8)
            ax.set_xticks(x, [f'{g}\nTB thực tế {vn(m, 3)}' for g, m in zip(frame.group, frame.mean_actual_kwh)])
            ax.set_ylabel('Độ lệch trung bình: dự báo − thực tế (kWh)')
            ax.set_xlabel('Nhóm tải thực tế (kWh, phân nhóm sau quan sát)')
            ax.set_title('Dự báo cao ở tải thấp, thấp hẳn ở đỉnh tải' if frame.bias_gate.iloc[-1] < 0 < frame.bias_gate.iloc[0]
                         else 'Độ lệch dự báo theo nhóm tải thực tế')
            ax.legend(loc='lower left', fontsize=9)
            tidy(ax)
            e.figure('figure_bias_by_load', fig)
    e.table('05_frozen_component_diagnostics',pd.DataFrame({'component':['Weights only','Weights + correction before clipping','Full frozen output'], 'MAE_kwh':stages_abs/count}))
    e.table('06_correction_statistics',pd.DataFrame([{'rows':count,'mean_kwh':correction_totals[0]/count,
                 'mean_absolute_kwh':correction_totals[1]/count,'RMS_kwh':np.sqrt(correction_totals[2]/count),
                 'abs_gt_1e_7_count':int(correction_totals[3]),'output_clipped_count':int(correction_totals[4])}]))
    hist=pd.DataFrame({'left_kwh':correction_edges[:-1],'right_kwh':correction_edges[1:],'rows':correction_counts})
    e.table('07_correction_histogram',hist)
    centers=(correction_edges[:-1]+correction_edges[1:])/2
    near_zero=int(correction_counts[np.abs(centers)<.0025].sum())
    fig,ax=plt.subplots(figsize=(9,4),layout='constrained')
    ax.stairs(100*correction_counts/count,correction_edges,fill=True,color=COLOR['Phối hợp thích nghi LSTM–LightGBM'],alpha=.85)
    ax.set_yscale('log'); ax.axvline(0,color=INK,lw=.8)
    ax.set_xlabel('Số hạng hiệu chỉnh trước khi cắt về ≥ 0 (kWh); giới hạn ±(0,005 + 0,25·mean48) ≤ ±0,25')
    ax.set_ylabel('% số dòng TEST (trục log)')
    ax.set_title(f'Số hạng hiệu chỉnh: |c| trung bình {vn(correction_totals[1]/count,4)} kWh; '
                 f'{vn(100*near_zero/count,1)}% dòng có |c| < 0,0025 kWh',fontsize=10)
    tidy(ax)
    e.figure('figure_correction_distribution',fig)
    require(bool(traces),'No trace rows')
    trace=pd.concat(traces).sort_values(['meter_code','timestamp'])
    e.check('THREE_COMPLETE_TRACES',len(trace)==432 and len(trace.meter_code.unique())==3)
    e.table('08_three_day_traces',trace)
    fig,axes=plt.subplots(3,1,figsize=(13,9.5),layout='constrained',sharex=True)
    styles={'actual_kwh':('Thực tế',COLOR['Thực tế'],1.6,'-'),'LSTM gốc':('LSTM gốc',COLOR['LSTM gốc'],1.1,'-'),
            'Trung bình đều':('Trung bình đều',COLOR['Trung bình đều'],1.1,'-'),
            'Phối hợp thích nghi LSTM–LightGBM':('Phối hợp thích nghi',COLOR['Phối hợp thích nghi LSTM–LightGBM'],1.3,'--')}
    for ax,(meter,g) in zip(axes,trace.groupby('meter_code')):
        for col,(label,color,lw,ls) in styles.items():
            ax.plot(g.timestamp,g[col],label=label,color=color,lw=lw,ls=ls)
        mae={c:float(np.abs(g[c]-g.actual_kwh).mean()) for c in FOCUS}
        ax.set_title(f'MAC{meter:06d} — MAE 3 ngày: LSTM {vn(mae[FOCUS[0]])}, TB đều {vn(mae[FOCUS[1]])}, '
                     f'phối hợp {vn(mae[FOCUS[2]])} kWh',fontsize=10,loc='left')
        ax.set_ylabel('kWh / nửa giờ'); tidy(ax)
    axes[0].legend(loc='upper center',bbox_to_anchor=(0.5,1.32),ncol=4,fontsize=9)
    axes[-1].set_xlabel('Nhãn thời gian nguồn — dự báo cuốn chiếu 1 bước (30 phút), không phải dự báo trước 3 ngày')
    e.figure('figure_three_day_forecasts',fig)
    sample_frame=pd.DataFrame(sample,columns=['packed_key','actual_kwh']+FOCUS)
    sample_frame['packed_key']=sample_frame.packed_key.astype('uint64')
    e.table('09_hexbin_deterministic_sample',sample_frame,5)
    # Axis limit at the 99.5th percentile so the dense low-load region is readable; share outside is reported.
    limit=float(max(np.quantile(sample[:,1:],.995),.1))
    outside=float(100*np.mean((sample[:,1]>limit)|(sample[:,2:]>limit).any(axis=1)))
    from matplotlib.colors import LinearSegmentedColormap
    blues=LinearSegmentedColormap.from_list('seq_blue',['#cde2fb','#86b6ef','#3987e5','#1c5cab','#0d366b'])
    fig,axes=plt.subplots(1,3,figsize=(15,4.8),layout='constrained',sharey=True)
    for j,ax in enumerate(axes):
        y=sample[:,1]; p=sample[:,j+2]
        plot=ax.hexbin(y,p,gridsize=60,bins='log',mincnt=1,extent=(0,limit,0,limit),cmap=blues,linewidths=0)
        ax.plot([0,limit],[0,limit],'--',color=COLOR['Phối hợp thích nghi LSTM–LightGBM'],lw=1,label='Dự báo = thực tế')
        # Binned mean prediction: below the diagonal at high loads = under-forecast of peaks.
        edges=np.linspace(0,limit,21); idx=np.digitize(y,edges)-1; ok=(idx>=0)&(idx<20)
        mean_pred=np.bincount(idx[ok],weights=p[ok],minlength=20)/np.maximum(np.bincount(idx[ok],minlength=20),1)
        has=np.bincount(idx[ok],minlength=20)>=50
        ax.plot(((edges[:-1]+edges[1:])/2)[has],mean_pred[has],color=INK,lw=1.6,marker='o',markersize=3,label='Dự báo TB theo mức thực tế')
        ax.set_title(SHORT[FOCUS[j]]+f' — MAE {vn(float(np.abs(p-y).mean()))} kWh (mẫu)',fontsize=10)
        ax.set_xlabel('Thực tế (kWh)'); ax.set_xlim(0,limit); ax.set_ylim(0,limit); ax.set_aspect('equal')
        tidy(ax,None)
    axes[0].set_ylabel('Dự báo (kWh)'); axes[0].legend(loc='upper left',fontsize=8.5)
    fig.colorbar(plot,ax=axes,label='Số dòng mỗi ô (thang log)',shrink=.85)
    fig.suptitle(f'Dự báo so với thực tế trên {vn(len(sample),0)} dòng TEST chọn theo hash khóa; '
                 f'trục cắt tại P99,5 = {vn(limit,2)} kWh ({vn(outside,2)}% điểm nằm ngoài)',fontsize=10)
    e.figure('figure_prediction_hexbin',fig)
    e.limits.extend(['Full TEST metrics and gate groups; hexbin is a deterministic key-hash sample, size disclosed in CSV.',
        'TEST already observed. This is posthoc descriptive analysis of frozen models, not a new independent test or retuning.',
        'Observed-load groups condition on the realized target and are not available as forecast inputs. History-mean48 groups are reported separately.',
        'Correlation, mean weights and correction usage do not prove causal complementarity. Frozen component removal is not a retrained ablation.',
        'Relative improvements use different denominators; absolute MAE gains add, percentage reductions do not.',
        'Small numerical CPU/GPU differences allowed only by the stated parity tolerance; all source features and prediction keys are joined exactly.'])
