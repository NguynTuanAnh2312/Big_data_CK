"""NB16: CPU runtime from common in-memory history, with total ensemble costs."""
from report_diagnostics_common import *


def inference_methods(arrays, models, config):
    import torch
    from candidate_development import neural_predict, raw_design
    from hybrid_forecast import context_inputs, expert_predictions
    device='cpu'
    def neural(which, family, scaler, ids):
        return np.maximum(neural_predict(which,arrays,ids,family,scaler,device).numpy(),0).astype('float32')
    methods={
        'LSTM':lambda ids:neural(models['experts'][0][0][0], 'LSTM', models['experts'][0][0][1],ids),
        'LSTM attention':lambda ids:neural(models['experts'][0][1][0],'LSTM',models['experts'][0][1][1],ids),
        'LightGBM':lambda ids:np.maximum(models['experts'][1].predict(raw_design(arrays,ids),num_threads=config['cpu_threads']),0).astype('float32'),
        'MLP':lambda ids:neural(models['mlp'],'MLP',models['mlp_scaler'],ids)}
    def ensemble(ids, gate):
        experts=expert_predictions(arrays,ids,models['experts'],device,config['cpu_threads'])
        if gate:
            return models['gate'](torch.from_numpy(experts),torch.from_numpy(context_inputs(arrays,ids))).numpy()
        return experts.mean(axis=1)
    methods['Equal mean TOTAL']=lambda ids:ensemble(ids,False)
    methods['Adaptive TOTAL']=lambda ids:ensemble(ids,True)
    return methods


def prepare_latency_cache(e, resources, config):
    attach_runtime(resources)
    from real_window_loader import prepare
    from study_window_loader import open_cache
    feature,pins=resolve_features(config,resources)
    silver,records=resolve_silver(config,resources)
    plan=read_json(resources/'runtime/test_protocol.json')
    n=config['sample_rows']
    require(n>0 and n%config['batch_rows']==0, 'Sample size must be a positive multiple of batch_rows')
    require(config['repeats']>=5 and config['warmup_batches']>=3,'Use at least 5 timed repeats and 3 warmup batches')
    data=e.out.with_name(e.out.name+'_DATA'); data.mkdir()
    preparation=e.out/'cache_preparation'; preparation.mkdir()
    interval={**plan['test'],'eligible_common336_rows':plan['test']['rows']}
    cfg={**config,'sample_sizes':[n],'arrow_batch_rows':131072,'history_write_rows':2048,'parity_windows':128}
    cache=prepare(silver,feature,{**pins,'pilot_interval':interval},cfg,preparation,data)
    # Relabel the inherited loader's TRAIN-only log wording; this run samples TEST for cost measurement only.
    contract=read_json(preparation/'sampling_contract.json')
    contract.pop('no_validation_or_test_selection',None)
    contract['eligible_TEST_keys']=contract.pop('eligible_train_keys')
    contract.update(role='TEST_cost_diagnostic',selection_uses_target_or_error=False,training_performed=False)
    save_json(preparation/'sampling_contract.json',contract)
    marker=read_json(cache/'CACHE_COMPLETE.json')
    marker.update(status='COMPLETE_INFERENCE_COST_SAMPLE',scope='TEST key-hash sample for cost measurement only')
    save_json(cache/'CACHE_COMPLETE.json',marker)
    memmap=open_cache(cache)
    # Load once before timing, and touch all pages. Inference timings exclude I/O and cache reconstruction.
    arrays={name:np.array(a,copy=True) for name,a in memmap.items()}
    close_arrays(memmap)
    e.table('01_inference_sample',pd.DataFrame([{'rows':n,'history_steps':336,'batch_rows':config['batch_rows'],
                 'batches_per_repeat':n//config['batch_rows'],'array_bytes':sum(a.nbytes for a in arrays.values()),
                 'cache_preparation_seconds':read_json(preparation/'cache_preparation.json')['seconds'],
                 'sample_key_sha256':contract['sample_key_sha256']}]))
    return arrays,plan


def stored_prediction_parity(e, resources, config, arrays, outputs, manifest, name_map):
    """Check alignment, then measure numeric drift from the archived TEST run."""
    strict_atol, strict_rtol = 1e-5, 1e-5
    # Absolute budget for the accelerator comparison: 0.1 Wh per forecast,
    # with a tighter mean budget (0.01 Wh) to catch systematic drift.
    max_budget_kwh, mean_budget_kwh = 1e-4, 1e-5
    save_json(e.out/'saved_prediction_parity_policy.json', {
        'same_cpu_atol_kwh': 1e-6, 'same_cpu_rtol': 1e-6,
        'original_saved_comparison_atol_kwh': strict_atol,
        'original_saved_comparison_rtol': strict_rtol,
        'lightgbm_saved_comparison': 'Original tolerance; both runs use CPU',
        'accelerator_max_abs_budget_kwh': max_budget_kwh,
        'accelerator_mean_abs_budget_kwh': mean_budget_kwh,
        'scope': 'Per model and month, on the benchmark sample only',
    })
    keys = arrays['keys']
    seconds = (keys & np.uint64(0xffffffff)).astype('datetime64[s]')
    validated = np.zeros(len(keys), dtype=bool)
    rows = []
    for record in manifest['months']:
        month = record['month']
        start = np.datetime64(month, 'M')
        ids = np.flatnonzero((seconds >= start) & (seconds < start + np.timedelta64(1, 'M')))
        if not ids.size:
            continue
        reference, order, ordered = open_prediction_month(config, resources, record)
        try:
            pos = np.searchsorted(ordered, keys[ids])
            e.check('SAMPLE_KEYS_'+month, (pos < len(ordered)).all() and
                    np.array_equal(ordered[pos], keys[ids]))
            dest = order[pos]
            e.check('SAMPLE_TARGETS_'+month, np.allclose(
                reference['target'][dest], arrays['target'][ids], rtol=0, atol=1e-12))
            e.check('SAMPLE_MONTH_DISJOINT_'+month, not validated[ids].any())
            for method, saved in name_map.items():
                expected = reference['predictions'][dest, manifest['model_order'].index(saved)]
                actual = outputs[method][ids]
                e.check('FINITE_SAVED_REPLAY_'+method+'_'+month, np.isfinite(expected).all() and
                        np.isfinite(actual).all())
                drift = np.abs(actual.astype('float64') - expected)
                max_abs = float(drift.max())
                mean_abs = float(drift.mean())
                outside_strict = int(np.count_nonzero(drift > strict_atol + strict_rtol*np.abs(expected)))
                worst = int(drift.argmax())
                same_device = method == 'LightGBM'
                within_budget = outside_strict == 0 if same_device else (
                    max_abs <= max_budget_kwh and mean_abs <= mean_budget_kwh)
                rows.append({
                    'month': month, 'method': method, 'rows': len(ids),
                    'max_abs_kwh': max_abs, 'mean_abs_kwh': mean_abs,
                    'p99_abs_kwh': float(np.quantile(drift, 0.99)),
                    'rows_outside_original_tolerance': outside_strict,
                    'worst_key': str(int(keys[ids[worst]])),
                    'worst_cpu_kwh': float(actual[worst]), 'worst_saved_kwh': float(expected[worst]),
                    'policy': 'strict_cpu' if same_device else 'accelerator_budget',
                    'within_budget': within_budget,
                })
            validated[ids] = True
        finally:
            close_arrays(reference)
    e.check('FULL_BENCHMARK_SAMPLE_PARITY', validated.all())
    e.table('02_CPU_saved_prediction_parity', pd.DataFrame(rows))
    failed = [f"{row['method']} {row['month']}" for row in rows if not row['within_budget']]
    e.check('SAVED_PREDICTION_DRIFT_BUDGET', not failed, failed)


def latency_analysis(e, resources, config):
    import torch
    from threadpoolctl import threadpool_limits, threadpool_info
    arrays,plan=prepare_latency_cache(e,resources,config)
    attach_runtime(resources)
    from final_test import MODEL_NAMES, load_frozen_models, predict_batch
    from hybrid_forecast import context_inputs
    torch.set_num_threads(config['cpu_threads'])
    tick=time.perf_counter()
    models=load_frozen_models(resources/'runtime',plan,'cpu')
    load_seconds=time.perf_counter()-tick
    methods=inference_methods(arrays,models,config)
    n=len(arrays['keys']); batch_rows=config['batch_rows']
    indices=[slice(lo,lo+batch_rows) for lo in range(0,n,batch_rows)]
    outputs={name:np.empty(n,dtype='float32') for name in methods}
    # One untimed CPU pass validates each method and supplies cached expert outputs for incremental measurements.
    with torch.inference_mode(),threadpool_limits(limits=config['cpu_threads']):
        for ids in indices:
            for name,fn in methods.items():
                outputs[name][ids]=fn(ids)
        expert_cache=np.column_stack([outputs['LSTM'],outputs['LSTM attention'],outputs['LightGBM']])
        context_cache=np.empty((n,9),dtype='float32')
        for ids in indices:
            context_cache[ids]=context_inputs(arrays,ids)
        methods['Equal mean ONLY cached experts']=lambda ids:expert_cache[ids].mean(axis=1)
        methods['Gate ONLY cached experts+context']=lambda ids:models['gate'](torch.from_numpy(expert_cache[ids]),torch.from_numpy(context_cache[ids])).numpy()
        outputs['Equal mean ONLY cached experts']=outputs['Equal mean TOTAL']
        outputs['Gate ONLY cached experts+context']=outputs['Adaptive TOTAL']
        for name,fn in methods.items():
            for i in range(config['warmup_batches']):
                fn(indices[i%len(indices)])
    manifest=read_json(resources/'evidence/test/test_prediction_manifest.json')
    name_map={'LSTM':'LSTM gốc','LSTM attention':'LSTM attention','LightGBM':'LightGBM','MLP':'MLP',
              'Equal mean TOTAL':'Trung bình đều','Adaptive TOTAL':FOCUS[2]}
    # Validate the timed methods against the original NB10 path on the same
    # CPU, using identical rows and batches. This pass is outside the timer.
    e.check('SAVED_MODEL_ORDER', tuple(manifest['model_order']) == MODEL_NAMES)
    column_ids = [MODEL_NAMES.index(saved) for saved in name_map.values()]
    with torch.inference_mode(), threadpool_limits(limits=config['cpu_threads']):
        canonical = np.concatenate([
            predict_batch(arrays, ids, models, config, 'cpu')[:, column_ids] for ids in indices
        ])
    cpu_parity = []
    for col, method in enumerate(name_map):
        reference = canonical[:, col]
        observed = outputs[method]
        match = bool(np.allclose(observed, reference, atol=1e-6, rtol=1e-6))
        cpu_parity.append({'method': method, 'rows': n,
                           'max_abs_kwh': float(np.max(np.abs(observed - reference))),
                           'match': match})
    e.table('02a_same_CPU_reference_parity', pd.DataFrame(cpu_parity))
    e.check('SAME_CPU_REFERENCE_PARITY', all(row['match'] for row in cpu_parity))
    stored_prediction_parity(e, resources, config, arrays, outputs, manifest, name_map)
    raw=[]; batch_times=[]; rng=np.random.default_rng(config['seed'])
    with torch.inference_mode(),threadpool_limits(limits=config['cpu_threads']):
        pools=threadpool_info()
        for repeat in range(1,config['repeats']+1):
            order=rng.permutation(list(methods))
            for position,name in enumerate(order):
                fn=methods[name]; durations=[]; predictions=np.empty(n,dtype='float32')
                for batch_id,ids in enumerate(indices):
                    started=time.perf_counter_ns(); values=fn(ids); duration=(time.perf_counter_ns()-started)/1e9
                    predictions[ids]=values; durations.append(duration)
                    batch_times.append({'repeat':repeat,'method':name,'batch':batch_id,'rows':ids.stop-ids.start,'seconds':duration})
                e.check(f'REPEAT_PARITY_{repeat}_{name}',np.allclose(predictions,outputs[name],atol=1e-6,rtol=1e-6))
                seconds=float(sum(durations))
                raw.append({'repeat':repeat,'method':name,'randomized_order':position,'rows':n,'batches':len(indices),
                            'seconds':seconds,'predictions_per_second':n/seconds,'batch_p50_ms':1000*np.median(durations),
                            'batch_p95_ms':1000*np.quantile(durations,.95),'amortized_us_per_prediction':1e6*seconds/n})
                print('CPU benchmark',repeat,name,f'{seconds:.3f}s',flush=True)
    raw=pd.DataFrame(raw)
    e.table('03_timing_repeats',raw,16)
    e.table('04_batch_latencies',pd.DataFrame(batch_times),8)
    summary=raw.groupby('method',sort=False).agg(repeats=('repeat','size'),mean_seconds=('seconds','mean'),sd_seconds=('seconds','std'),
                 mean_batch_p50_ms=('batch_p50_ms','mean'),mean_batch_p95_ms=('batch_p95_ms','mean')).reset_index()
    summary['rows_per_repeat']=n; summary['predictions_per_second_at_mean']=n/summary.mean_seconds
    summary['amortized_us_per_prediction']=1e6*summary.mean_seconds/n
    summary['scope']=np.where(summary.method.str.contains('ONLY'),'Incremental operator on cached inputs','In-memory history → preprocessing → required model(s) → forecast')
    e.table('05_CPU_inference_cost_summary',summary)
    label_vi={'LSTM':'LSTM gốc','LSTM attention':'LSTM attention','LightGBM':'LightGBM','MLP':'MLP',
              'Equal mean TOTAL':'Trung bình đều (gồm 3 mô hình)','Adaptive TOTAL':'Phối hợp thích nghi (gồm 3 mô hình)',
              'Equal mean ONLY cached experts':'Chỉ phép trung bình (đầu vào đã có)','Gate ONLY cached experts+context':'Chỉ tầng phối hợp 276 tham số'}
    plot=summary.copy(); plot['label']=plot.method.map(label_vi)
    plot=plot.sort_values('predictions_per_second_at_mean')
    colors=[COLOR.get(name_map.get(m,''),INK2) if 'ONLY' not in m else '#b4b2a9' for m in plot.method]
    fig,axes=plt.subplots(1,2,figsize=(14,5.2),layout='constrained',sharey=True)
    bars=axes[0].barh(plot.label,plot.predictions_per_second_at_mean,color=colors)
    axes[0].bar_label(bars,labels=[vn(v,0) for v in plot.predictions_per_second_at_mean],padding=3,fontsize=8.5)
    axes[0].set_xscale('log'); axes[0].set_xlabel('Số dự báo mỗi giây (trục log; cao hơn là nhanh hơn)')
    bars=axes[1].barh(plot.label,plot.mean_batch_p50_ms,color=colors,xerr=[plot.mean_batch_p50_ms*0,plot.mean_batch_p95_ms-plot.mean_batch_p50_ms],
                      error_kw={'ecolor':INK2,'capsize':3,'lw':1})
    axes[1].bar_label(bars,labels=[f'{vn(a,1)} / {vn(b,1)}' for a,b in zip(plot.mean_batch_p50_ms,plot.mean_batch_p95_ms)],padding=14,fontsize=8.5)
    axes[1].set_xscale('log'); axes[1].set_xlabel(f'Độ trễ một batch {vn(batch_rows,0)} cửa sổ: trung vị / P95 (ms, trục log)')
    for ax in axes:
        tidy(ax,'x'); ax.set_xlim(right=ax.get_xlim()[1]*4)
    fig.suptitle(f'Chi phí suy luận CPU trên {vn(n,0)} cửa sổ TEST, {config["cpu_threads"]} luồng, trung bình {config["repeats"]} lượt (xám: chi phí tăng thêm khi đã có dự báo thành phần)',fontsize=10)
    e.figure('figure_01_CPU_inference_cost',fig)
    # Accuracy–cost trade-off: TEST MAE from the accepted NB10 table, cost from this run.
    metrics=pd.read_csv(resources/'evidence/test/test_metrics.csv').set_index('model')
    trade=summary[~summary.method.str.contains('ONLY')].copy()
    trade['model']=trade.method.map(name_map)
    trade['TEST_MAE_kwh']=trade.model.map(metrics.MAE_kwh); trade['TEST_RMSE_kwh']=trade.model.map(metrics.RMSE_kwh)
    base=trade.set_index('method').loc['LSTM']
    trade['MAE_reduction_vs_LSTM_pct']=100*(base.TEST_MAE_kwh-trade.TEST_MAE_kwh)/base.TEST_MAE_kwh
    trade['time_ratio_vs_LSTM']=trade.mean_seconds/base.mean_seconds
    equal=trade.set_index('method').loc['Equal mean TOTAL']
    trade['MAE_reduction_vs_equal_pct']=100*(equal.TEST_MAE_kwh-trade.TEST_MAE_kwh)/equal.TEST_MAE_kwh
    trade['time_ratio_vs_equal']=trade.mean_seconds/equal.mean_seconds
    trade['seconds_per_million_forecasts']=1e6*trade.mean_seconds/n
    gate_only=summary.set_index('method').loc['Gate ONLY cached experts+context','mean_seconds']
    e.table('07_accuracy_cost_tradeoff',trade[['method','model','TEST_MAE_kwh','TEST_RMSE_kwh','predictions_per_second_at_mean',
             'seconds_per_million_forecasts','time_ratio_vs_LSTM','MAE_reduction_vs_LSTM_pct','time_ratio_vs_equal','MAE_reduction_vs_equal_pct']])
    print(f"Tầng phối hợp so với trung bình đều: MAE giảm {vn(float(trade.set_index('method').loc['Adaptive TOTAL','MAE_reduction_vs_equal_pct']),2)}%, "
          f"thời gian ×{vn(float(trade.set_index('method').loc['Adaptive TOTAL','time_ratio_vs_equal']),3)}; "
          f"riêng tầng phối hợp tốn {vn(1e6*gate_only/n,2)} µs/dự báo, bằng {vn(100*gate_only/equal.mean_seconds,2)}% thời gian của trung bình đều.")
    fig,ax=plt.subplots(figsize=(9,5),layout='constrained')
    # Point positions depend on the machine, so identity goes in a legend rather than fixed-offset labels.
    for row in trade.sort_values('TEST_MAE_kwh').itertuples():
        ax.plot(row.seconds_per_million_forecasts,row.TEST_MAE_kwh,'o',markersize=10,color=COLOR.get(row.model,INK2),
                markeredgecolor='white',markeredgewidth=1.5,linestyle='none',
                label=f'{label_vi[row.method]}: MAE {vn(row.TEST_MAE_kwh,4)}, {vn(row.seconds_per_million_forecasts,1)} s')
    ax.set_xscale('log'); ax.set_xlabel('Giây CPU cho 1 triệu dự báo (trục log; thấp hơn là rẻ hơn)')
    ax.set_ylabel('MAE trên TEST (kWh; thấp hơn là tốt hơn)')
    ax.set_title('Đánh đổi độ chính xác và chi phí suy luận CPU'); tidy(ax,'both')
    ax.legend(loc='center left',bbox_to_anchor=(1.02,0.5),fontsize=9)
    e.figure('figure_02_accuracy_cost_tradeoff',fig)
    sizes=pd.DataFrame([{'component':name,'checkpoint_bytes':rec['bytes'],'sha256':rec['sha256']} for name,rec in plan['model_files'].items()])
    e.table('06_checkpoint_sizes',sizes)
    save_json(e.out/'timing_scope.json',{'model_load_seconds':load_seconds,'torch_threads':torch.get_num_threads(),
               'threadpools':pools,'device':'cpu','batch_rows':batch_rows,'sample_rows':n,'repeats':config['repeats'],
               'warmup_batches':config['warmup_batches'],'sample_selection':'smallest seeded key hashes over complete TEST',
               'includes':['NumPy slicing/input transformation','required expert forward passes for TOTAL','combiner for TOTAL','conversion to CPU NumPy'],
               'excludes':['dataset scan and reconstruction','model loading','metrics/parity checks','prediction output copy','network service and queue latency'],
               'untimed_cache_path':str(e.out.with_name(e.out.name+'_DATA')/'pilot_cache')})
    e.limits.extend(['CPU in-memory batch inference on this machine. This does not measure an online request SLA or the complete Silver-to-forecast service.',
        'All TOTAL ensembles run all three experts (LSTM, attention LSTM, LightGBM). ONLY rows reuse cached experts and are explicitly incremental.',
        'CPU benchmark methods are checked against the original NB10 path on the same CPU. Archived predictions are compared separately and the discrepancy budget applies only to this sample.',
        'Amortized microseconds per row is not single-request latency; median/P95 are batch latency statistics.',
        'No retraining or test-driven model tuning. The sample is selected by keys without target magnitudes; historical TEST exposure remains.',
        'Raw timings and randomized method order are preserved. Hardware variance limits generalization.'])
