def canonical(x):
    return hashlib.sha256(json.dumps(x, ensure_ascii=False, sort_keys=True, separators=(',', ':'), allow_nan=False).encode()).hexdigest()


def make_kernel(torch, name, hidden):
    nn = torch.nn
    if name == 'LSTM48_reference':

        class LSTM(nn.Module):

            def __init__(self):
                super().__init__()
                self.recurrent = nn.LSTM(1, hidden, batch_first=True)
                self.head = nn.Sequential(nn.Linear(hidden + 6, 32), nn.ReLU(), nn.Linear(32, 1))

            def forward(self, x, aux, base):
                _, (h, _) = self.recurrent(x)
                return base + self.head(torch.cat([h[-1], aux], 1)).squeeze(1)
        return LSTM()
    check(name == 'MLP_shared_reference', 'Unknown kernel')

    class MLP(nn.Module):

        def __init__(self):
            super().__init__()
            self.head = nn.Sequential(nn.Linear(678, 128), nn.ReLU(), nn.Linear(128, 64), nn.ReLU(), nn.Linear(64, 1))

        def forward(self, x, aux, base):
            return base + self.head(x).squeeze(1)
    return MLP()


def history_scaler(a, batch):
    import numpy as np
    count = 0
    mu = 0.0
    m2 = 0.0
    for lo in range(0, len(a['keys']), batch):
        h = np.asarray(a['history'][lo:lo + batch, -48:], dtype='float64')
        k = h.size
        delta = float(h.mean()) - mu
        m2 += float(h.var()) * k + delta * delta * count * k / (count + k)
        mu += delta * k / (count + k)
        count += k
    raw = math.sqrt(max(m2 / count, 0))
    return {'mu': mu, 'sd': max(raw, 1e-06), 'raw_sd': raw, 'history_values': count, 'train_rows': len(a['keys']), 'scope': 'Fold TRAIN sampled history48 values only; no target scaling'}


def neural_inputs(a, ids, family, scaler):
    import numpy as np
    h = np.array(a['history'][ids, -48:] if family == 'LSTM' else a['history'][ids], dtype='float32', copy=True)
    f = np.asarray(a['features'][ids])
    names = FEATURE_SPEC['columns']
    aux = f[:, [names.index(k) for k in ['log_history_scale', 'slot_sin', 'slot_cos', 'weekday_sin', 'weekday_cos', 'is_weekend']]].astype('float32')
    base = h[:, -1].copy()
    if family == 'LSTM':
        x = ((h - scaler['mu']) / scaler['sd'])[:, :, None]
    else:
        x = np.concatenate([h / f[:, names.index('history_scale')].astype('float32')[:, None], np.ones_like(h), aux], axis=1)
    check(bool(np.isfinite(x).all()) and bool(np.isfinite(aux).all()), 'Nonfinite neural input')
    return (np.ascontiguousarray(x), np.ascontiguousarray(aux), base)


def neural_predict(model, a, ids, family, scaler, device):
    import torch
    x, aux, base = neural_inputs(a, ids, family, scaler)
    return model(torch.from_numpy(x).to(device), torch.from_numpy(aux).to(device), torch.from_numpy(base).to(device))


def neural_stop(model, a, family, scaler, config, device):
    import numpy as np, torch
    total = 0.0
    model.eval()
    n = len(a['keys'])
    with torch.no_grad():
        for lo in range(0, n, config['eval_batch_rows']):
            hi = min(n, lo + config['eval_batch_rows'])
            pred = neural_predict(model, a, slice(lo, hi), family, scaler, device).clamp_min(0).cpu().numpy().astype('float64')
            total += float(np.abs(pred - np.asarray(a['target'][lo:hi])).sum())
    return total / n


def attention_kernel(torch):
    nn = torch.nn

    class ResidualLSTMAttention(nn.Module):

        def __init__(self):
            super().__init__()
            self.recurrent = nn.LSTM(1, 64, batch_first=True)
            self.head = nn.Sequential(nn.Linear(70, 32), nn.ReLU(), nn.Linear(32, 1))
            self.attention = nn.Sequential(nn.Linear(64, 16), nn.Tanh(), nn.Linear(16, 1))
            self.attention_gate = nn.Parameter(torch.zeros(()))

        def encode(self, x):
            sequence, (hidden, _) = self.recurrent(x)
            weights = torch.softmax(self.attention(sequence).squeeze(-1), dim=1)
            context = (sequence * weights.unsqueeze(-1)).sum(dim=1)
            pooled = hidden[-1] + torch.tanh(self.attention_gate) * context
            return (pooled, weights)

        def forward(self, x, aux, base):
            pooled, _ = self.encode(x)
            return base + self.head(torch.cat([pooled, aux], dim=1)).squeeze(1)
    return ResidualLSTMAttention()


def fit_attention_model(train, stop, config, search, out, device, deadline):
    import numpy as np, torch
    scaler = history_scaler(train, config['eval_batch_rows'])
    dump(out / 'train_scaler.json', scaler)
    n = len(train['keys'])
    lr = search['learning_rate']
    torch.manual_seed(config['seed'])
    model = attention_kernel(torch).to(device)
    rng = np.random.default_rng(config['seed'])
    torch.manual_seed(config['seed'])
    baseline_initial = make_kernel(torch, 'LSTM48_reference', 64).to(device)
    same = all((torch.equal(value, model.state_dict()[name]) for name, value in baseline_initial.state_dict().items()))
    with torch.no_grad():
        ids = slice(0, min(n, 128))
        left = neural_predict(baseline_initial, train, ids, 'LSTM', scaler, device)
        right = neural_predict(model, train, ids, 'LSTM', scaler, device)
        error = float((left - right).abs().max().item())
    check(same and error <= 1e-06, 'Initial identity to same-seed untrained baseline failed')
    dump(out / 'initialization_check.json', {'same_initial_backbone_tensors': same, 'max_abs_prediction_difference_kwh': error, 'baseline_parameters': sum((p.numel() for p in baseline_initial.parameters())), 'your_model_parameters': sum((p.numel() for p in model.parameters())), 'initial_gate': float(model.attention_gate.detach().cpu()), 'scope': 'Same untrained initialization; no warm-start from accepted trained baseline checkpoint'})
    del baseline_initial, left, right
    optimizer = torch.optim.Adam(model.parameters(), lr=lr)
    best = math.inf
    stale = 0
    best_step = 0
    curves = []
    tick = time.perf_counter()
    parity = None
    ident = 'ResidualLSTM_GatedAttention_H64_A16_lr' + str(lr)
    path = out / 'models' / (ident + '.pt')
    dump(out / 'active_trial.json', {'candidate': ident, 'status': 'RUNNING', 'new_architecture': True, 'training_seed': config['seed']})
    if device.startswith('cuda'):
        torch.cuda.reset_peak_memory_stats()
    with Memory() as mem:
        for epoch in range(1, search['max_epochs'] + 1):
            check(time.perf_counter() < deadline, 'Wall budget reached; keep failure evidence, do not promote partial run as complete')
            start = time.perf_counter()
            model.train()
            order = rng.permutation(n)
            total = 0.0
            for lo in range(0, n, config['batch_rows']):
                ids = order[lo:lo + config['batch_rows']]
                optimizer.zero_grad(set_to_none=True)
                predicted = neural_predict(model, train, ids, 'LSTM', scaler, device)
                target = torch.from_numpy(np.array(train['target'][ids], dtype='float32', copy=True)).to(device)
                loss = torch.nn.functional.l1_loss(predicted, target)
                check(bool(torch.isfinite(loss).item()), 'Nonfinite attention-model loss')
                loss.backward()
                torch.nn.utils.clip_grad_norm_(model.parameters(), 1.0)
                optimizer.step()
                total += float(loss.item()) * len(ids)
            score = neural_stop(model, stop, 'LSTM', scaler, config, device)
            check(math.isfinite(score), 'Nonfinite validation stopping score')
            improved = score < best
            if improved:
                best = score
                best_step = epoch
                stale = 0
                torch.save({'state_dict': {k: v.detach().cpu() for k, v in model.state_dict().items()}, 'family': 'LSTM', 'model_type': 'ResidualLSTM_GatedAttention', 'attention_hidden': 16, 'scaler': scaler, 'learning_rate': lr, 'best_epoch': epoch, 'stop_MAE_kwh': score, 'seed': config['seed'], 'input_history': 48, 'output': 'last_known_rawkWh+network_residual', 'initialization': 'from_scratch_shared_baseline_initial_tensors; gate0'}, path)
                loaded = attention_kernel(torch).to(device)
                loaded.load_state_dict(torch.load(path, map_location='cpu', weights_only=True)['state_dict'])
                loaded.eval()
                with torch.no_grad():
                    ids = slice(0, min(n, 128))
                    parity = float((neural_predict(model, train, ids, 'LSTM', scaler, device) - neural_predict(loaded, train, ids, 'LSTM', scaler, device)).abs().max().item())
                check(parity <= 1e-06, 'Attention model checkpoint reload mismatch')
                del loaded
            else:
                stale += 1
            row = {'candidate': ident, 'step': epoch, 'train_L1_kwh': total / n, 'validation_stop_MAE_kwh': score, 'seconds_including_stop': time.perf_counter() - start, 'new_best': improved}
            curves.append(row)
            rows_csv(out / 'stopping_curves.csv', curves, list(row))
            print('YOUR_MODEL', row, flush=True)
            if stale >= search['patience']:
                break
    result = {'id': ident, 'family': 'LSTM', 'model_type': 'ResidualLSTM_GatedAttention', 'path': str(path), 'learning_rate': lr, 'best_step': best_step, 'stop_MAE_kwh': best, 'steps_executed': epoch, 'fit_seconds': time.perf_counter() - tick, 'parameters': sum((p.numel() for p in model.parameters())), 'sampled_process_tree_rss_bytes': mem.peak, 'peak_cuda_allocated_bytes': torch.cuda.max_memory_allocated() if device.startswith('cuda') else 0, 'peak_cuda_reserved_bytes': torch.cuda.max_memory_reserved() if device.startswith('cuda') else 0, 'roundtrip_max_abs_kwh': parity, 'status': 'PASS'}
    dump(out / 'trial_ledger.json', [result])
    dump(out / 'active_trial.json', {'candidate': ident, 'status': 'PASS'})
    return [result]


def score_cache(source, feature, pins, config, out, data):
    expected = pins['accepted07'][config['fold']]['score_cache_manifest']
    choices = []
    if config['score_cache_root']:
        choices = [Path(config['score_cache_root'])]
    else:
        for p in Path(config['input_root']).rglob('CACHE_COMPLETE.json'):
            try:
                v = json.loads(p.read_text(encoding='utf-8'))
                if v.get('status') == 'COMPLETE_STUDY_WINDOW_CACHE' and v.get('sample_key_sha256') == expected['sample_key_sha256']:
                    choices.append(p.parent)
            except (ValueError, OSError):
                pass
    check(len(choices) <= 1, 'Multiple matching NB07score caches; set score_cache_root explicitly')
    path = choices[0] if choices else phase_cache(source, feature, pins, config, 'VALIDATION_SELECT', out, data)
    marker = json.loads((path / 'CACHE_COMPLETE.json').read_text(encoding='utf-8'))
    for k in ['rows', 'history', 'feature_columns', 'sample_key_sha256', 'feature_key_manifest_sha256', 'source_data_manifest_sha256', 'time_policy_sha256']:
        check(marker[k] == expected[k], 'SCORE cache differs from accepted07: ' + k)
    check(marker['source_interval']['role'] == 'VALIDATION_SELECT' and marker['source_interval']['fold'] == config['fold'], 'Wrong score role/fold')
    for rec in expected['files']:
        p = path / rec['name']
        check(p.stat().st_size == rec['bytes'] and sha(p) == rec['sha256'], 'SCORE NPY bytes differ from07: ' + rec['name'])
    dump(out / 'score_cache_verification.json', {'path': str(path), 'reuse_input_cache': bool(choices), 'all5NPY_hashes_match_accepted07': True, 'rows': expected['rows'], 'key_sha256': expected['sample_key_sha256']})
    return path


def evaluate_attention(a, models, config, out, data, train_meters, device):
    import numpy as np, torch
    family = config['family']
    check(family == 'LSTM', 'Attention comparison requires LSTM family')
    learners = []
    n = len(a['keys'])
    names = ['Persistence'] + [m['id'] for m in models]
    m = len(names)
    pdir = data / 'predictions'
    pdir.mkdir()
    for rec in models:
        payload = torch.load(rec['path'], map_location='cpu', weights_only=True)
        model = (attention_kernel(torch) if payload.get('model_type') == 'ResidualLSTM_GatedAttention' else make_kernel(torch, 'LSTM48_reference', 64)).to(device)
        model.load_state_dict(payload['state_dict'])
        model.eval()
        learners.append((model, payload['scaler']))
    for name in ['keys', 'target']:
        arr = np.lib.format.open_memmap(pdir / (name + '.npy'), mode='w+', dtype=a[name].dtype, shape=(n,))
        for lo in range(0, n, config['eval_batch_rows']):
            arr[lo:lo + config['eval_batch_rows']] = a[name][lo:lo + config['eval_batch_rows']]
        arr.flush()
        del arr
    predictions = np.lib.format.open_memmap(pdir / 'predictions.npy', mode='w+', dtype='float32', shape=(n, m))
    codes = np.asarray(a['keys'] >> np.uint64(32), dtype='int64')
    size = int(codes.max()) + 1
    counts = np.bincount(codes, minlength=size)
    meter_abs = np.zeros((size, m))
    ab = np.zeros(m)
    sq = np.zeros(m)
    bias = np.zeros(m)
    negative = np.zeros(m, dtype='int64')
    target_sum = 0.0
    tick = time.perf_counter()
    with torch.no_grad():
        for lo in range(0, n, config['eval_batch_rows']):
            hi = min(n, lo + config['eval_batch_rows'])
            ids = slice(lo, hi)
            columns = [np.asarray(a['history'][ids, -1], dtype='float64')]
            for model, scaler in learners:
                columns.append(neural_predict(model, a, ids, family, scaler, device).cpu().numpy())
            raw = np.column_stack(columns)
            check(bool(np.isfinite(raw).all()), 'Nonfinite model prediction; rows cannot be dropped')
            negative += (raw < 0).sum(0)
            saved = np.maximum(raw, 0).astype('float32')
            check(bool(np.isfinite(saved).all()), 'Prediction conversion overflow')
            predictions[ids] = saved
            y = np.asarray(a['target'][ids])
            err = saved.astype('float64') - y[:, None]
            absolute = np.abs(err)
            ab += absolute.sum(0)
            sq += (err * err).sum(0)
            bias += err.sum(0)
            target_sum += float(y.sum())
            for j in range(m):
                meter_abs[:, j] += np.bincount(codes[ids], weights=absolute[:, j], minlength=size)
            if lo % (100 * config['eval_batch_rows']) == 0:
                print('FULL_VALIDATION_SELECT', hi, '/', n, flush=True)
    predictions.flush()
    del predictions
    present = counts > 0
    metrics = []
    meter_rows = []
    for j, name in enumerate(names):
        metrics.append({'candidate': name, 'rows': n, 'meters': int(present.sum()), 'micro_MAE_kwh': float(ab[j] / n), 'RMSE_kwh': float(math.sqrt(sq[j] / n)), 'WAPE_percent': float(100 * ab[j] / target_sum) if target_sum else None, 'bias_kwh': float(bias[j] / n), 'macro_meter_MAE_kwh': float((meter_abs[present, j] / counts[present]).mean()), 'MAE_skill_vs_Persistence': float(1 - ab[j] / ab[0]) if ab[0] else None, 'negative_before_clipping': int(negative[j])})
    for meter in np.flatnonzero(present):
        meter_rows.append({'meter_id': 'MAC' + str(meter).zfill(6), 'rows': int(counts[meter]), 'seen_in_selected_TRAIN': int(meter) in train_meters, **{name: float(meter_abs[meter, j] / counts[meter]) for j, name in enumerate(names)}})
    rows_csv(out / 'validation_select_metrics.csv', metrics, list(metrics[0]))
    rows_csv(out / 'meter_MAE.csv', meter_rows, list(meter_rows[0]))
    record = {'candidate_order': names, 'rows': n, 'ordered_key_bytes_sha256': hashlib.sha256(np.asarray(a['keys'], dtype='<u8').tobytes()).hexdigest(), 'prediction_dtype': 'float32', 'target_dtype': 'float64', 'metrics_from': 'Saved clippedfloat32 predictions and originalfloat64targets; accumulationfloat64', 'files': [{'path': p.name, 'bytes': p.stat().st_size, 'sha256': sha(p)} for p in sorted(pdir.glob('*.npy'))], 'seconds': time.perf_counter() - tick, 'unknown_TRAIN_meters': sum((not r['seen_in_selected_TRAIN'] for r in meter_rows)), 'unknown_TRAIN_rows': sum((r['rows'] for r in meter_rows if not r['seen_in_selected_TRAIN']))}
    dump(out / 'prediction_manifest.json', record)
    dump(pdir / 'PREDICTION_MANIFEST.json', record)
    return (metrics, record)


def attention_examples(a, model_record, config, out, device):
    import numpy as np, torch
    payload = torch.load(model_record['path'], map_location='cpu', weights_only=True)
    model = attention_kernel(torch).to(device)
    model.load_state_dict(payload['state_dict'])
    model.eval()
    ids = np.linspace(0, len(a['keys']) - 1, min(4, len(a['keys'])), dtype='int64')
    x, aux, base = neural_inputs(a, ids, 'LSTM', payload['scaler'])
    with torch.no_grad():
        _, weights = model.encode(torch.from_numpy(x).to(device))
        values = weights.cpu().numpy()
    check(bool(np.isfinite(values).all()) and bool((values >= 0).all()) and bool(np.allclose(values.sum(1), 1, atol=1e-06)), 'Invalid attention weights')
    rows = []
    for i, index in enumerate(ids):
        for j in range(48):
            rows.append({'sample_index': int(index), 'packed_key': int(a['keys'][index]), 'history_step': j - 48, 'history_kwh': float(a['history'][index, -48 + j]), 'attention_weight': float(values[i, j])})
    rows_csv(out / 'attention_examples.csv', rows, list(rows[0]))
    dump(out / 'attention_readout.json', {'learned_gate_raw': float(model.attention_gate.detach().cpu()), 'learned_gate_tanh': float(torch.tanh(model.attention_gate).detach().cpu()), 'samples': 'Deterministic linspace4overfullvalidation; no cherry-picking', 'interpretation': 'Internal weights only; not causal feature attribution or proof of why errors change'})
    import matplotlib.pyplot as plt
    fig, ax = plt.subplots(figsize=(12, 3))
    im = ax.imshow(values, aspect='auto', extent=[-48, 0, len(ids), 0], cmap='viridis')
    ax.set_xlabel('Observed history steps before forecast target')
    ax.set_ylabel('Deterministic validation example')
    ax.set_title('Internal temporal attention weights; descriptive, not causal importance')
    fig.colorbar(im, ax=ax)
    fig.tight_layout()
    fig.savefig(out / 'figure_05_attention.png', dpi=140, bbox_inches='tight')
    plt.close(fig)
