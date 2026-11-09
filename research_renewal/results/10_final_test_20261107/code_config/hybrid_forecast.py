"""Chronological calibration of a small gate over three frozen autumn models."""

import hashlib
import math
import time

import numpy as np
import torch

from attention_lstm import attention_kernel
from candidate_development import neural_predict, raw_design
from pilot_feature_reference import FEATURE_SPEC
from pilot_runtime import make_kernel
from time_data_audit import check, dump, rows_csv, sha


MODEL_NAMES = ('Persistence', 'LSTM gốc', 'YOUR MODEL NB09', 'LightGBM 127 lá',
               'Trung bình đều', 'YOUR MODEL V2')
CONTEXT_NAMES = ('lag1', 'lag48', 'lag336', 'mean48', 'std48', 'zero_fraction48',
                 'slot_sin', 'slot_cos', 'is_weekend')
CONTEXT_COLUMNS = [FEATURE_SPEC['columns'].index(name) for name in CONTEXT_NAMES]


class ForecastGate(torch.nn.Module):
    def __init__(self):
        super().__init__()
        self.hidden = torch.nn.Sequential(torch.nn.Linear(12, 16), torch.nn.Tanh())
        self.output = torch.nn.Linear(16, 4)
        torch.nn.init.zeros_(self.output.weight)
        torch.nn.init.zeros_(self.output.bias)

    def forward(self, experts, context):
        design = torch.cat((torch.log1p(10 * experts), context), dim=1)
        logits = self.output(self.hidden(design))
        weights = torch.softmax(logits[:, :3], dim=1)
        blend = (weights * experts).sum(dim=1)
        # mean48 is scaled as log1p(10 * mean48) by context_inputs.
        mean48 = torch.expm1(context[:, 3]) / 10
        bound = (0.005 + 0.25 * mean48).clamp_max(0.25)
        correction = bound * logits[:, 3].tanh()
        return (blend + correction).clamp_min(0)


def context_inputs(arrays, ids):
    context = np.array(arrays['features'][ids][:, CONTEXT_COLUMNS], dtype='float32', copy=True)
    check(np.isfinite(context).all() and (context[:, :5] >= 0).all(), 'Invalid history context')
    context[:, :5] = np.log1p(10 * context[:, :5])
    return context


def load_experts(resources, plan, device):
    import lightgbm as lgb

    experts = []
    for kind in ('original', 'attention'):
        path = resources / plan['experts'][kind]
        payload = torch.load(path, map_location='cpu', weights_only=True)
        check(payload['family'] == 'LSTM' and payload['input_history'] == 48, 'Unexpected neural checkpoint')
        model = attention_kernel(torch) if kind == 'attention' else make_kernel(torch, 'LSTM48_reference', 64)
        model.load_state_dict(payload['state_dict'], strict=True)
        experts.append((model.to(device).eval(), payload['scaler']))
    tree = lgb.Booster(model_file=str(resources / plan['experts']['tree']))
    check(tree.num_feature() == 354 and tree.current_iteration() == plan['tree_iterations'], 'Tree shape or iteration mismatch')
    return experts, tree


@torch.no_grad()
def expert_predictions(arrays, ids, experts, device, cpu_threads):
    neural, tree = experts
    columns = [neural_predict(model, arrays, ids, 'LSTM', scaler, device).cpu().numpy()
               for model, scaler in neural]
    columns.append(tree.predict(raw_design(arrays, ids), num_threads=cpu_threads))
    result = np.column_stack(columns).astype('float32')
    check(np.isfinite(result).all(), 'Nonfinite expert forecasts')
    return np.maximum(result, 0)


def calibration_data(arrays, experts, plan, config, device, deadline):
    count = len(arrays['keys'])
    preds = np.empty((count, 3), dtype='float32')
    context = np.empty((count, len(CONTEXT_NAMES)), dtype='float32')
    for lo in range(0, count, config['eval_batch_rows']):
        check(time.perf_counter() < deadline, 'Session time budget reached during calibration inference')
        ids = slice(lo, min(lo + config['eval_batch_rows'], count))
        preds[ids] = expert_predictions(arrays, ids, experts, device, config['cpu_threads'])
        context[ids] = context_inputs(arrays, ids)
        if lo % (32 * config['eval_batch_rows']) == 0:
            print(f'CALIBRATION expert predictions {ids.stop:,}/{count:,}', flush=True)
    ticks = arrays['keys'] & np.uint64(0xffffffff)
    start, boundary, end = (int(np.datetime64(plan[key], 's').astype('int64'))
                            for key in ('calibration_start', 'calibration_boundary', 'calibration_end'))
    check(((ticks >= start) & (ticks < end)).all(), 'Calibration contains unexpected timestamps')
    train = np.flatnonzero(ticks < boundary)
    stop = np.flatnonzero(ticks >= boundary)
    check(len(train) > 0 and len(stop) > 0, 'Calibration time split has an empty side')
    y = np.array(arrays['target'], dtype='float64', copy=True)
    check(np.isfinite(y).all() and (y >= 0).all(), 'Invalid calibration labels')
    return preds, context, y, train, stop


def fit_gate(calibration, plan, out, device, deadline):
    preds, context, y, train, stop = calibration
    torch.manual_seed(plan['seed'])
    generator = np.random.default_rng(plan['seed'])
    gate = ForecastGate().to(device)
    optimizer = torch.optim.Adam(gate.parameters(), lr=plan['learning_rate'], weight_decay=1e-5)
    best_mae, best_epoch = math.inf, None
    curves = []
    checkpoint = out / 'forecast_gate.pt'
    batch_rows = plan['gate_batch_rows']
    fit_started = time.perf_counter()

    def forecast(ids):
        return gate(torch.from_numpy(preds[ids]).to(device), torch.from_numpy(context[ids]).to(device))

    for epoch in range(1, plan['gate_max_epochs'] + 1):
        started = time.perf_counter()
        gate.train()
        order = generator.permutation(train)
        train_absolute = 0.0
        for lo in range(0, len(order), batch_rows):
            check(time.perf_counter() < deadline, 'Session time budget reached while fitting the gate')
            ids = order[lo:lo + batch_rows]
            optimizer.zero_grad(set_to_none=True)
            loss = torch.nn.functional.l1_loss(forecast(ids), torch.from_numpy(y[ids].astype('float32')).to(device))
            check(torch.isfinite(loss).item(), 'Nonfinite gate loss')
            loss.backward()
            optimizer.step()
            train_absolute += float(loss.detach().item()) * len(ids)
        gate.eval()
        with torch.no_grad():
            absolute = sum(float(np.abs(forecast(ids).cpu().numpy().astype('float64') - y[ids]).sum())
                           for ids in (stop[lo:lo + batch_rows] for lo in range(0, len(stop), batch_rows)))
        mae = absolute / len(stop)
        check(math.isfinite(mae), 'Nonfinite calibration stop MAE')
        if mae < best_mae:
            best_mae, best_epoch = mae, epoch
            torch.save({'state_dict': {k: v.detach().cpu() for k, v in gate.state_dict().items()},
                        'epoch': epoch, 'calibration_stop_MAE_kwh': mae}, checkpoint)
        row = {'epoch': epoch, 'calibration_fit_MAE_kwh': train_absolute / len(train),
               'calibration_stop_MAE_kwh': mae, 'seconds': time.perf_counter() - started}
        curves.append(row)
        rows_csv(out / 'gate_learning_curve.csv', curves, list(row))
        print(f'GATE epoch {epoch} | STOP MAE {mae:.8f}', flush=True)
        if epoch - best_epoch >= plan['gate_patience']:
            break
    gate.load_state_dict(torch.load(checkpoint, map_location='cpu', weights_only=True)['state_dict'])
    gate.eval()
    record = {'checkpoint_sha256': sha(checkpoint), 'epoch_selected': best_epoch, 'epochs_executed': len(curves),
              'fit_rows': len(train), 'stop_rows': len(stop), 'gate_parameters': sum(p.numel() for p in gate.parameters()),
              'gate_fit_seconds_including_calibration_stop': time.perf_counter() - fit_started,
              'calibration_stop_MAE_kwh': best_mae, 'frozen_before_select': True,
              'expert_checkpoint_hashes': plan['expert_checkpoint_hashes']}
    dump(out / 'gate_freeze.json', record)
    return gate


@torch.no_grad()
def score_hybrid(arrays, experts, gate, config, out, data, device, deadline):
    n, width = len(arrays['keys']), len(MODEL_NAMES)
    output = data / 'predictions'
    output.mkdir()
    predictions = np.lib.format.open_memmap(output / 'predictions.npy', mode='w+', dtype='float32', shape=(n, width))
    for name in ('keys', 'target'):
        np.save(output / (name + '.npy'), arrays[name], allow_pickle=False)
    keys_hash = hashlib.sha256()
    meter_ids = (arrays['keys'] >> np.uint64(32)).astype('int64')
    meter_counts = np.bincount(meter_ids)
    meter_absolute = np.zeros((len(meter_counts), width))
    absolute, squared, signed = (np.zeros(width) for _ in range(3))
    demand = 0.0
    score_started = time.perf_counter()
    for lo in range(0, n, config['eval_batch_rows']):
        check(time.perf_counter() < deadline, 'Session time budget reached during full validation')
        ids = slice(lo, min(lo + config['eval_batch_rows'], n))
        forecasts = expert_predictions(arrays, ids, experts, device, config['cpu_threads'])
        adaptive = gate(torch.from_numpy(forecasts).to(device),
                        torch.from_numpy(context_inputs(arrays, ids)).to(device)).cpu().numpy()
        batch = np.column_stack((arrays['history'][ids, -1], forecasts, forecasts.mean(axis=1), adaptive))
        check(np.isfinite(batch).all() and (batch >= 0).all(), 'Invalid scored forecast')
        predictions[ids] = batch
        y = arrays['target'][ids]
        demand += float(y.sum())
        err = batch.astype('float64') - y[:, None]
        abserr = np.abs(err)
        absolute += abserr.sum(axis=0)
        squared += (err ** 2).sum(axis=0)
        signed += err.sum(axis=0)
        keys_hash.update(arrays['keys'][ids].astype('<u8', copy=False).tobytes())
        for i in range(width):
            meter_absolute[:, i] += np.bincount(meter_ids[ids], weights=abserr[:, i], minlength=len(meter_counts))
        if lo % (32 * config['eval_batch_rows']) == 0:
            print(f'VALIDATION scored {ids.stop:,}/{n:,}', flush=True)
    predictions.flush()
    del predictions
    present = meter_counts > 0
    per_meter = meter_absolute[present] / meter_counts[present, None]
    rows = []
    for i, name in enumerate(MODEL_NAMES):
        rows.append({'model': name, 'rows': n, 'MAE_kwh': float(absolute[i] / n),
                     'RMSE_kwh': float(math.sqrt(squared[i] / n)),
                     'WAPE_pct': float(100 * absolute[i] / demand) if demand > 0 else None,
                     'macro_meter_MAE_kwh': float(per_meter[:, i].mean()), 'bias_kwh': float(signed[i] / n)})
    rows_csv(out / 'validation_metrics.csv', rows, list(rows[0]))
    meter_rows = [{'meter_id': f'MAC{m:06d}', 'rows': int(meter_counts[m]),
                   **dict(zip(MODEL_NAMES, map(float, per_meter[j])))}
                  for j, m in enumerate(np.flatnonzero(present))]
    rows_csv(out / 'validation_meter_MAE.csv', meter_rows, list(meter_rows[0]))
    manifest = {'models': list(MODEL_NAMES), 'rows': n, 'key_sha256': keys_hash.hexdigest(),
                'scoring_seconds_including_prediction_write_and_metrics': time.perf_counter() - score_started,
                'files': [{'path': p.name, 'bytes': p.stat().st_size, 'sha256': sha(p)} for p in sorted(output.glob('*.npy'))]}
    dump(out / 'prediction_manifest.json', manifest)
    dump(output / 'PREDICTION_MANIFEST.json', manifest)
    return rows, manifest


def compare_validation(rows, manifest, plan, expected):
    check(manifest['key_sha256'] == expected['sample_key_sha256'] and manifest['rows'] == expected['rows'],
          'Validation forecast keys differ from accepted baseline keys')
    for item in manifest['files']:
        if item['path'] in ('keys.npy', 'target.npy'):
            original = next(r for r in expected['files'] if r['name'] == item['path'])
            check(item['sha256'] == original['sha256'], 'Forecast keys or labels changed on validation')
    for actual, original in zip(rows[:4], plan['reference_validation_metrics']):
        check(actual['model'] == original['model'], 'Comparison ordering differs')
        for col in ('MAE_kwh', 'RMSE_kwh'):
            check(abs(actual[col] - original[col]) <= plan['replay_abs_tolerance_kwh'],
                  f'Forecast replay mismatch for {actual["model"]} in {col}')
    reference = min(rows[:-1], key=lambda r: r['MAE_kwh'])
    proposed = rows[-1]
    gain = 100 * (reference['MAE_kwh'] - proposed['MAE_kwh']) / reference['MAE_kwh'] if reference['MAE_kwh'] > 0 else 0.0
    rmse_guard = proposed['RMSE_kwh'] <= rows[1]['RMSE_kwh']
    return {'MAE_comparator': reference['model'], 'relative_MAE_reduction_pct': gain,
            'min_required_reduction_pct': plan['min_relative_MAE_gain_pct'], 'RMSE_at_most_original_LSTM': rmse_guard,
            'eligible_to_freeze_as_candidate': gain >= plan['min_relative_MAE_gain_pct'] and rmse_guard,
            'scope': 'Reused October development validation. Confirmation remains pending.'}


def render_validation(rows, out, interval):
    import matplotlib.pyplot as plt

    figure, axes = plt.subplots(1, 2, figsize=(12, 4.3), layout='constrained')
    for axis, column, label in zip(axes, ['MAE_kwh', 'RMSE_kwh'], ['MAE (kWh)', 'RMSE (kWh)']):
        axis.barh([row['model'] for row in rows], [row[column] for row in rows])
        axis.invert_yaxis()
        axis.set_xlabel(label)
    figure.suptitle(f'Validation [{interval["start"]}, {interval["end"]}) · cùng khóa và nhãn')
    figure.savefig(out / 'figure_validation_mae_rmse.png', dpi=140)
    plt.close(figure)
