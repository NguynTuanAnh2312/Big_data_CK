"""Score frozen London models on the complete common temporal TEST cohort."""

import hashlib
import json
import math
import shutil
import time

import numpy as np
import pandas as pd
import torch

from candidate_development import neural_predict, raw_design
from hybrid_forecast import ForecastGate, context_inputs, expert_predictions, load_experts
from matched_baselines import linear_model
from pilot_runtime import make_kernel
from real_window_loader import batches, column, prepare, seconds
from study_window_loader import close_cache, open_cache, release_owned
from time_data_audit import check, dump, sha


NAIVE = ('Persistence', 'Seasonal Naïve 48', 'Seasonal Naïve 336',
         'Trung bình trượt 6', 'Trung bình trượt 48', 'Trung vị trượt 48')
MODEL_NAMES = (*NAIVE, 'Ridge', 'Linear L1', 'LightGBM', 'LSTM gốc', 'MLP',
               'LSTM attention', 'Trung bình đều', 'Phối hợp thích nghi LSTM–LightGBM')
LOAD_LABELS = ('0 kWh', '(0; 0,1] kWh', '(0,1; 0,5] kWh', '> 0,5 kWh')


def load_frozen_models(resources, plan, device):
    experts = load_experts(resources, plan['hybrid_plan'], device)
    paths = {name: resources / record['path'] for name, record in plan['model_files'].items()}
    gate_payload = torch.load(paths['gate'], map_location='cpu', weights_only=True)
    check(gate_payload['epoch'] == plan['gate_best_epoch'], 'Unexpected gate epoch')
    gate = ForecastGate().to(device)
    gate.load_state_dict(gate_payload['state_dict'], strict=True)
    gate.eval()
    with np.load(paths['ridge'], allow_pickle=False) as payload:
        ridge = {key: payload[key].copy() for key in ('coef', 'mean', 'sd')}
    check(ridge['coef'].shape == (355,) and ridge['mean'].shape == ridge['sd'].shape == (354,), 'Unexpected Ridge shape')
    check(np.isfinite(ridge['coef']).all() and np.isfinite(ridge['mean']).all()
          and np.isfinite(ridge['sd']).all() and (ridge['sd'] > 0).all(), 'Invalid Ridge coefficients or scaler')
    linear_payload = torch.load(paths['linear'], map_location='cpu', weights_only=True)
    linear = linear_model(torch).to(device)
    linear.load_state_dict(linear_payload['state_dict'], strict=True)
    linear.eval()
    linear_mu = np.asarray(linear_payload['mean'], dtype='float64')
    linear_sd = np.asarray(linear_payload['sd'], dtype='float64')
    check(np.array_equal(linear_mu, ridge['mean']) and np.array_equal(linear_sd, ridge['sd']), 'Linear scalers differ')
    mlp_payload = torch.load(paths['mlp'], map_location='cpu', weights_only=True)
    check(mlp_payload['family'] == 'MLP' and mlp_payload['input_history'] == 336, 'Unexpected MLP input signature')
    mlp = make_kernel(torch, 'MLP_shared_reference', 64).to(device)
    mlp.load_state_dict(mlp_payload['state_dict'], strict=True)
    mlp.eval()
    return {'experts': experts, 'gate': gate, 'ridge': ridge, 'linear': linear,
            'mlp': mlp, 'mlp_scaler': mlp_payload['scaler']}


@torch.no_grad()
def predict_batch(arrays, ids, models, config, device):
    hist = np.asarray(arrays['history'][ids], dtype='float64')
    naive = [hist[:, -1], hist[:, -48], hist[:, -336], hist[:, -6:].mean(axis=1),
             hist[:, -48:].mean(axis=1), np.median(hist[:, -48:], axis=1)]
    ridge = models['ridge']
    standardized = (raw_design(arrays, ids) - ridge['mean']) / ridge['sd']
    ridge_predictions = ridge['coef'][0] + standardized @ ridge['coef'][1:]
    linear_inputs = torch.from_numpy(standardized.astype('float32')).to(device)
    linear_predictions = models['linear'](linear_inputs).squeeze(1).cpu().numpy()
    experts = expert_predictions(arrays, ids, models['experts'], device, config['cpu_threads'])
    mlp = neural_predict(models['mlp'], arrays, ids, 'MLP', models['mlp_scaler'], device).cpu().numpy()
    adaptive = models['gate'](torch.from_numpy(experts).to(device),
                              torch.from_numpy(context_inputs(arrays, ids)).to(device)).cpu().numpy()
    columns = [*naive, ridge_predictions, linear_predictions, experts[:, 2], experts[:, 0],
               mlp, experts[:, 1], experts.mean(axis=1), adaptive]
    predictions = np.maximum(np.column_stack(columns), 0).astype('float32')
    check(predictions.shape[1] == len(MODEL_NAMES) and np.isfinite(predictions).all(), 'Invalid batch predictions')
    return predictions


def month_census(feature, pins, plan, batch_rows):
    edges = np.asarray(plan['month_edges'], dtype='datetime64[s]').astype('int64')
    interval = plan['test']
    counts = np.zeros(len(edges) - 1, dtype='int64')
    for item in pins['feature_files']:
        for batch in batches(feature / item['path'], ['source_timestamp'], interval, batch_rows):
            timestamps = seconds(column(batch, 'source_timestamp'))
            index = np.searchsorted(edges, timestamps, side='right') - 1
            check(((index >= 0) & (index < len(counts))).all(), 'TEST timestamp outside locked interval')
            counts += np.bincount(index, minlength=len(counts))
    check((counts > 0).all() and int(counts.sum()) == interval['rows'], 'TEST census differs from the pinned count')
    return [{'start': start, 'end': end, 'rows': int(count)}
            for start, end, count in zip(plan['month_edges'], plan['month_edges'][1:], counts)]


def prepare_month(source, feature, pins, month, config, evidence, work):
    count = month['rows']
    # 1512 bytes of dense cache and 72 bytes of prediction/key/target per row.
    required = count * (1512 + 4 * len(MODEL_NAMES) + 16) + 4096
    check(shutil.disk_usage(work).free >= required + config['minimum_free_gib'] * 1024**3,
          'Insufficient disk for a complete TEST month and its predictions')
    interval = {**month, 'fold': 'final', 'role': 'TEST', 'public_role': 'TEST', 'eligible_common336_rows': count}
    path = prepare(source, feature, {**pins, 'pilot_interval': interval}, {**config, 'sample_sizes': [count]}, evidence, work)
    sampling_path = evidence / 'sampling_contract.json'
    sampling = json.loads(sampling_path.read_text(encoding='utf-8'))
    sampling.pop('no_validation_or_test_selection', None)
    sampling['eligible_TEST_keys'] = sampling.pop('eligible_train_keys')
    sampling.update(role='TEST', selection='All eligible keys, deterministic order only', test_rows_selected=True, full_role_coverage=True)
    dump(sampling_path, sampling)
    marker = json.loads((path / 'CACHE_COMPLETE.json').read_text(encoding='utf-8'))
    marker.update(status='COMPLETE_TEST_MONTH_CACHE', scope='All eligible common keys for one TEST month')
    dump(path / 'CACHE_COMPLETE.json', marker)
    dump(evidence / 'cache_complete.json', marker)
    return path


def empty_totals(groups=1):
    shape = (groups, len(MODEL_NAMES))
    return {'count': np.zeros(groups, dtype='int64'), 'target': np.zeros(groups),
            'abs': np.zeros(shape), 'sq': np.zeros(shape), 'signed': np.zeros(shape)}


def accumulate(totals, group, labels, errors):
    n = len(totals['count'])
    totals['count'] += np.bincount(group, minlength=n)
    totals['target'] += np.bincount(group, weights=labels, minlength=n)
    for name, values in [('abs', np.abs(errors)), ('sq', errors ** 2), ('signed', errors)]:
        for j in range(len(MODEL_NAMES)):
            totals[name][:, j] += np.bincount(group, weights=values[:, j], minlength=n)


def metric_rows(totals, groups, scope, macro=None):
    rows = []
    for i in np.flatnonzero(totals['count']):
        count = int(totals['count'][i])
        for j, model in enumerate(MODEL_NAMES):
            absolute = float(totals['abs'][i, j])
            rows.append({'scope': scope, 'group': groups[i], 'model': model, 'rows': count,
                         'MAE_kwh': absolute / count, 'RMSE_kwh': math.sqrt(totals['sq'][i, j] / count),
                         'WAPE_pct': 100 * absolute / totals['target'][i] if totals['target'][i] else None,
                         'macro_meter_MAE_kwh': float(macro[j]) if macro is not None else None,
                         'bias_kwh': float(totals['signed'][i, j] / count)})
    return rows


def evaluate_month(arrays, month, models, config, out, data, device, deadline):
    count = len(arrays['keys'])
    check(count == month['rows'], 'Unexpected monthly cache size')
    ticks = (arrays['keys'] & np.uint64(0xffffffff)).astype('int64')
    lo_tick = int(np.datetime64(month['start'], 's').astype('int64'))
    hi_tick = int(np.datetime64(month['end'], 's').astype('int64'))
    check(((ticks >= lo_tick) & (ticks < hi_tick)).all(), 'Unexpected key in monthly cache')
    meters, inverse = np.unique(arrays['keys'] >> np.uint64(32), return_inverse=True)
    meter_count = np.bincount(inverse)
    meter_abs = np.zeros((len(meters), len(MODEL_NAMES)))
    overall, hour, load = empty_totals(), empty_totals(24), empty_totals(4)
    pred_root = data / 'predictions'
    pred_root.mkdir()
    predictions = np.lib.format.open_memmap(pred_root / 'predictions.npy', mode='w+', dtype='float32',
                                            shape=(count, len(MODEL_NAMES)))
    np.save(pred_root / 'keys.npy', arrays['keys'], allow_pickle=False)
    np.save(pred_root / 'target.npy', arrays['target'], allow_pickle=False)
    preview = []
    started = time.perf_counter()
    for lo in range(0, count, config['eval_batch_rows']):
        check(time.perf_counter() < deadline, 'Session time budget reached during TEST scoring')
        ids = slice(lo, min(lo + config['eval_batch_rows'], count))
        predicted = predict_batch(arrays, ids, models, config, device)
        labels = arrays['target'][ids]
        check(np.isfinite(labels).all() and (labels >= 0).all(), 'Invalid TEST labels')
        predictions[ids] = predicted
        errors = predicted.astype('float64') - labels[:, None]
        accumulate(overall, np.zeros(len(labels), dtype='int64'), labels, errors)
        accumulate(hour, (ticks[ids] % 86400) // 3600, labels, errors)
        bins = np.select([labels == 0, labels <= .1, labels <= .5], [0, 1, 2], default=3)
        accumulate(load, bins, labels, errors)
        for j in range(len(MODEL_NAMES)):
            meter_abs[:, j] += np.bincount(inverse[ids], weights=np.abs(errors[:, j]), minlength=len(meters))
        if lo == 0:
            for i in range(min(8, len(labels))):
                key = int(arrays['keys'][i])
                preview.append({'meter': f'MAC{key >> 32:06d}', 'timestamp': str(np.datetime64(int(ticks[i]), 's')),
                                'actual_kwh': float(labels[i]), **dict(zip(MODEL_NAMES, map(float, predicted[i])))})
        if lo % (50 * config['eval_batch_rows']) == 0:
            print(f'TEST {month["start"][:7]} {ids.stop:,}/{count:,}', flush=True)
    predictions.flush()
    del predictions
    elapsed = time.perf_counter() - started
    files = [{'path': p.name, 'bytes': p.stat().st_size, 'sha256': sha(p)} for p in sorted(pred_root.glob('*.npy'))]
    record = {'month': month['start'][:7], 'rows': count, 'meters': len(meters), 'model_order': list(MODEL_NAMES),
              'key_sha256': hashlib.sha256(arrays['keys'].astype('<u8', copy=False).tobytes()).hexdigest(),
              'scoring_seconds_all_models': elapsed, 'files': files}
    dump(pred_root / 'PREDICTION_MANIFEST.json', record)
    dump(out / 'prediction_manifest.json', record)
    pd.DataFrame(preview).to_csv(out / 'prediction_examples.csv', index=False, encoding='utf-8-sig')
    rows = metric_rows(overall, [record['month']], 'month', (meter_abs / meter_count[:, None]).mean(axis=0))
    pd.DataFrame(rows).to_csv(out / 'month_metrics.csv', index=False, encoding='utf-8-sig')
    per_meter = pd.DataFrame(meter_abs, columns=MODEL_NAMES)
    per_meter.insert(0, 'rows', meter_count)
    per_meter.insert(0, 'meter_code', meters)
    return {'overall': overall, 'hour': hour, 'load': load, 'meter': per_meter, 'rows': rows, 'record': record}


def evaluate_test(source, feature, pins, plan, models, config, out, data, device, deadline):
    months = month_census(feature, pins, plan, config['arrow_batch_rows'])
    dump(out / 'test_month_census.json', months)
    prediction_bytes = 4 * len(MODEL_NAMES) + 16
    retained = 0
    peak = 0
    for month in months:
        retained += month['rows'] * prediction_bytes + 4096
        peak = max(peak, retained + month['rows'] * 1512 + 4096)
    free = shutil.disk_usage(data).free
    required = peak + config['minimum_free_gib'] * 1024**3
    dump(out / 'test_storage_plan.json', {'free_bytes': free, 'required_bytes_with_reserve': required,
                                         'retained_prediction_bytes_estimate': retained})
    check(free >= required, 'Insufficient disk for the full TEST; scoring has not started')
    totals, hours, loads = empty_totals(), empty_totals(24), empty_totals(4)
    by_month, by_meter, manifests = [], [], []
    for month in months:
        check(time.perf_counter() < deadline, 'Session time budget reached before next TEST month')
        label = month['start'][:7]
        evidence, work = out / label, data / label
        evidence.mkdir()
        work.mkdir()
        print(f'Đánh giá tháng {label}: {month["rows"]:,} khóa', flush=True)
        cache = prepare_month(source, feature, pins, month, config, evidence, work)
        arrays = open_cache(cache)
        try:
            result = evaluate_month(arrays, month, models, config, evidence, work, device, deadline)
        finally:
            close_cache(arrays)
        cache_key = json.loads((cache / 'CACHE_COMPLETE.json').read_text(encoding='utf-8'))['sample_key_sha256']
        check(result['record']['key_sha256'] == cache_key, 'Prediction keys changed after cache construction')
        release_owned(cache, data)
        for destination, key in [(totals, 'overall'), (hours, 'hour'), (loads, 'load')]:
            for stat, array in destination.items():
                array += result[key][stat]
        by_month.extend(result['rows'])
        by_meter.append(result['meter'])
        manifests.append(result['record'])
    check(int(totals['count'][0]) == plan['test']['rows'], 'Incomplete final TEST')
    check(int(hours['count'].sum()) == int(loads['count'].sum()) == plan['test']['rows'], 'Error-group coverage mismatch')
    meter = pd.concat(by_meter).groupby('meter_code', as_index=False).sum()
    check(int(meter['rows'].sum()) == plan['test']['rows'], 'Meter totals differ from TEST census')
    meter.loc[:, list(MODEL_NAMES)] = meter[list(MODEL_NAMES)].div(meter['rows'], axis=0)
    macro = meter[list(MODEL_NAMES)].mean().to_numpy()
    summary = pd.DataFrame(metric_rows(totals, ['Tất cả'], 'TEST', macro))
    monthly = pd.DataFrame(by_month)
    proposed = summary.iloc[-1]
    comparison = []
    for reference in ['LSTM gốc', 'Trung bình đều']:
        baseline = summary[summary.model == reference].iloc[0]
        row = {'reference': reference, 'proposed': proposed['model']}
        for column in ['MAE_kwh', 'RMSE_kwh']:
            row['delta_' + column] = float(proposed[column] - baseline[column])
            row['reduction_pct_' + column] = float(100 * (1 - proposed[column] / baseline[column])) if baseline[column] else None
        comparison.append(row)
    comparison = pd.DataFrame(comparison)
    for name, frame in [('test_metrics', summary), ('test_metrics_by_month', monthly), ('test_comparison', comparison),
                        ('test_meter_mae', meter), ('test_errors_by_hour', pd.DataFrame(metric_rows(hours, list(range(24)), 'hour'))),
                        ('test_errors_by_observed_load', pd.DataFrame(metric_rows(loads, LOAD_LABELS, 'observed_load')))]:
        frame.to_csv(out / (name + '.csv'), index=False, encoding='utf-8-sig')
    dump(out / 'test_prediction_manifest.json', {'rows': int(totals['count'][0]), 'meters': len(meter), 'months': manifests,
                                                'model_order': list(MODEL_NAMES), 'historical_London_exposure': True})
    return summary, monthly, comparison, len(meter)


def render_results(summary, monthly, out):
    import matplotlib.pyplot as plt

    fig, axes = plt.subplots(1, 2, figsize=(15, 6), layout='constrained')
    for axis, metric, label in zip(axes, ['MAE_kwh', 'RMSE_kwh'], ['MAE (kWh)', 'RMSE (kWh)']):
        axis.barh(summary.model, summary[metric])
        axis.invert_yaxis()
        axis.set_xlabel(label)
    fig.suptitle('Đánh giá cuối trên cùng các khóa TEST')
    fig.savefig(out / 'figure_01_test_mae_rmse.png', dpi=160)
    plt.close(fig)
    fig, axes = plt.subplots(1, 2, figsize=(12, 4.5), layout='constrained')
    for axis, metric, label in zip(axes, ['MAE_kwh', 'RMSE_kwh'], ['MAE (kWh)', 'RMSE (kWh)']):
        for name in ['LSTM gốc', 'Trung bình đều', MODEL_NAMES[-1]]:
            values = monthly[monthly.model == name]
            axis.plot(values.group, values[metric], marker='o', label=name)
        axis.set_ylabel(label)
        axis.set_xlabel('Tháng theo nhãn thời gian nguồn')
        axis.legend()
    fig.suptitle('Độ chính xác dự báo theo tháng trên TEST')
    fig.savefig(out / 'figure_02_test_monthly.png', dpi=160)
    plt.close(fig)
