"""NB18: leakage-free combiner refits on frozen experts, combination baselines and dependence-aware significance.

The three experts (LSTM, LSTM attention, LightGBM) stay frozen. Only combiners are refitted, on data that was not
used to early-stop the experts: October (V2) and, as a rolling origin inside the TEST period, the preceding month.
"""
from report_diagnostics_common import *
import math

EXPERTS = ['LSTM gốc', 'LSTM attention', 'LightGBM']
GATE = 'Phối hợp thích nghi LSTM–LightGBM'
NEEDED = ['Persistence', 'Seasonal Naïve 48', 'LSTM gốc', 'LSTM attention', 'LightGBM', 'MLP', 'Trung bình đều', GATE]
OCTOBER_NAMES = {'Persistence': 'Persistence', 'LSTM gốc': 'LSTM gốc', 'YOUR MODEL NB09': 'LSTM attention',
                 'LightGBM 127 lá': 'LightGBM', 'Trung bình đều': 'Trung bình đều', 'YOUR MODEL V2': GATE}
REF = 'Trung bình đều'
LEAKED = 'Gate gốc (hiệu chỉnh tháng 9, có rò rỉ)'
ORACLE = 'Oracle từng bước (cận trên, không khả thi)'


def context_join(root, pins, month, keys, target, batch_rows):
    """Exact (meter, source label) join of the 9 gate context columns from NB04 common features."""
    from real_window_loader import batches, column, pack_keys, seconds
    from hybrid_forecast import CONTEXT_NAMES
    order = np.argsort(keys)
    ordered = keys[order]
    require((ordered[1:] > ordered[:-1]).all(), 'Duplicate prediction keys')
    context = np.empty((len(keys), len(CONTEXT_NAMES)), dtype='float32')
    filled = np.zeros(len(keys), dtype=bool)
    extra = 0
    interval = {'start': month + '-01', 'end': str(np.datetime64(month, 'M') + 1) + '-01'}
    for file in pins['feature_files']:
        for batch in batches(root / file['path'], ['meter_id', 'source_timestamp', 'target_kwh'] + list(CONTEXT_NAMES), interval, batch_rows):
            if not len(batch):
                continue
            k = pack_keys(column(batch, 'meter_id'), seconds(column(batch, 'source_timestamp')))
            pos = np.minimum(np.searchsorted(ordered, k), len(ordered) - 1)
            hit = ordered[pos] == k
            extra += int((~hit).sum())
            dest = order[pos[hit]]
            require(not filled[dest].any(), 'Duplicate feature key in ' + month)
            filled[dest] = True
            y = column(batch, 'target_kwh').to_numpy()[hit]
            require(np.allclose(target[dest], y, rtol=0, atol=1e-9), 'Feature/prediction targets differ in ' + month)
            raw = np.column_stack([column(batch, name).to_numpy()[hit] for name in CONTEXT_NAMES])
            require(np.isfinite(raw).all() and (raw[:, :5] >= 0).all(), 'Invalid gate context')
            c = raw.astype('float32')
            c[:, :5] = np.log1p(10 * c[:, :5])
            context[dest] = c
    require(filled.all(), f'Incomplete context join for {month}: {int(filled.sum()):,}/{len(filled):,}')
    return context, extra


def load_test(config, resources, root, pins, manifest):
    names = manifest['model_order']
    cols = [names.index(name) for name in NEEDED]
    n = sum(r['rows'] for r in manifest['months'])
    data = {'keys': np.empty(n, dtype=np.uint64), 'y': np.empty(n), 'P': np.empty((n, len(NEEDED)), dtype='float32'),
            'ctx': np.empty((n, 9), dtype='float32'), 'months': {}}
    lo = 0
    for record in manifest['months']:
        print('Nạp TEST', record['month'], f"{record['rows']:,} dòng", flush=True)
        arrays, order, ordered = open_prediction_month(config, resources, record)
        try:
            m = record['rows']
            data['keys'][lo:lo + m] = arrays['keys']
            data['y'][lo:lo + m] = arrays['target']
            for a in range(0, m, 1 << 20):
                b = min(a + (1 << 20), m)
                data['P'][lo + a:lo + b] = np.asarray(arrays['predictions'][a:b])[:, cols]
            ctx, extra = context_join(root, pins, record['month'], data['keys'][lo:lo + m], data['y'][lo:lo + m], config['batch_rows'])
            data['ctx'][lo:lo + m] = ctx
            data['months'][record['month']] = {'start': lo, 'stop': lo + m, 'feature_rows_outside_cohort': extra}
        finally:
            close_arrays(arrays)
        lo += m
    require(np.isfinite(data['P']).all() and (data['P'] >= 0).all() and np.isfinite(data['y']).all() and (data['y'] >= 0).all(), 'Invalid TEST arrays')
    return data


def load_october(config, root, pins):
    """NB09v2 DATA: full October (VALIDATION-SELECT) forecasts of the same frozen experts. Optional input."""
    pin = config['october_predictions']
    search = Path(config.get('october_root') or config['input_root'])
    found = []
    for marker in search.rglob('PREDICTION_MANIFEST.json'):
        try:
            meta = read_json(marker)
        except (ValueError, OSError):
            continue
        if meta.get('key_sha256') == pin['key_sha256'] and meta.get('rows') == pin['rows']:
            found.append(marker.parent)
    if not found:
        return None
    directory = found[0]
    verify_files(directory, pin['files'])
    keys = np.load(directory / 'keys.npy', allow_pickle=False)
    y = np.load(directory / 'target.npy', allow_pickle=False).astype('float64')
    raw = np.load(directory / 'predictions.npy', mmap_mode='r', allow_pickle=False)
    meta = read_json(directory / 'PREDICTION_MANIFEST.json')
    require(meta['models'] == pin['models'] and raw.shape == (pin['rows'], len(pin['models'])), 'Unexpected October prediction layout')
    require(hashlib.sha256(keys.astype('<u8', copy=False).tobytes()).hexdigest() == pin['key_sha256'], 'October key digest differs')
    ticks = (keys & np.uint64(0xffffffff)).astype('datetime64[s]')
    require(((ticks >= np.datetime64('2013-10-01')) & (ticks < np.datetime64('2013-11-01'))).all(), 'October DATA outside October')
    order = [pin['models'].index(source) for source in OCTOBER_NAMES]
    P = np.ascontiguousarray(np.asarray(raw)[:, order], dtype='float32')
    names = list(OCTOBER_NAMES.values())
    ctx, extra = context_join(root, pins, '2013-10', keys, y, config['batch_rows'])
    return {'keys': keys, 'y': y, 'P': P, 'names': names, 'ctx': ctx, 'feature_rows_outside_cohort': extra, 'directory': str(directory)}


def make_gate(correction=True):
    from hybrid_forecast import ForecastGate
    import torch

    class WeightsOnlyGate(ForecastGate):
        """Same 276-parameter network; the bounded correction output is ignored (retrained ablation)."""
        def forward(self, experts, context):
            design = torch.cat((torch.log1p(10 * experts), context), dim=1)
            weights = torch.softmax(self.output(self.hidden(design))[:, :3], dim=1)
            return (weights * experts).sum(dim=1).clamp_min(0)

    return ForecastGate() if correction else WeightsOnlyGate()


def gate_predict(gate, experts, ctx, rows=262144):
    import torch
    out = np.empty(len(experts), dtype='float32')
    gate.eval()
    with torch.inference_mode():
        for lo in range(0, len(experts), rows):
            out[lo:lo + rows] = gate(torch.from_numpy(experts[lo:lo + rows]), torch.from_numpy(ctx[lo:lo + rows])).numpy()
    return out


def calibration_split(keys, month, fit_rows, stop_rows, seed, gap_days, stop_days):
    """Inside one calibration month: fit days | gap | last stop_days days. Hash subsample of fit rows varies with seed."""
    from real_window_loader import priority
    ticks = (keys & np.uint64(0xffffffff)).astype('int64')
    end = int((np.datetime64(month, 'M') + 1).astype('datetime64[s]').astype('int64'))
    stop_start = end - stop_days * 86400
    gap_start = stop_start - gap_days * 86400
    fit = np.flatnonzero(ticks < gap_start)
    stop = np.flatnonzero(ticks >= stop_start)
    require(len(fit) > 0 and len(stop) > 0, 'Empty calibration side in ' + month)
    if len(fit) > fit_rows:
        fit = np.sort(fit[np.argsort(priority(keys[fit], seed), kind='stable')[:fit_rows]])
    if len(stop) > stop_rows:
        stop = np.sort(stop[np.argsort(priority(keys[stop], 42), kind='stable')[:stop_rows]])
    return fit, stop, {'fit_end_exclusive': str(np.datetime64(gap_start, 's')), 'stop_start': str(np.datetime64(stop_start, 's'))}


def train_gate(experts, ctx, y, fit, stop, seed, hp, correction=True):
    import torch
    torch.manual_seed(seed)
    rng = np.random.default_rng(seed)
    gate = make_gate(correction)
    optimizer = torch.optim.Adam(gate.parameters(), lr=hp['learning_rate'], weight_decay=hp['weight_decay'])
    X, C, Y = torch.from_numpy(experts), torch.from_numpy(ctx), torch.from_numpy(y.astype('float32'))
    best_mae, best_epoch, best_state, curve = math.inf, None, None, []
    for epoch in range(1, hp['max_epochs'] + 1):
        started = time.perf_counter()
        gate.train()
        order = rng.permutation(fit)
        total = 0.0
        for lo in range(0, len(order), hp['batch_rows']):
            ids = torch.from_numpy(order[lo:lo + hp['batch_rows']])
            optimizer.zero_grad(set_to_none=True)
            loss = torch.nn.functional.l1_loss(gate(X[ids], C[ids]), Y[ids])
            require(torch.isfinite(loss).item(), 'Nonfinite gate loss')
            loss.backward()
            optimizer.step()
            total += float(loss.detach()) * len(ids)
        mae = float(np.abs(gate_predict(gate, experts[stop], ctx[stop]).astype('float64') - y[stop]).mean())
        curve.append({'epoch': epoch, 'fit_MAE_kwh': total / len(fit), 'stop_MAE_kwh': mae, 'seconds': time.perf_counter() - started})
        if mae < best_mae:
            best_mae, best_epoch = mae, epoch
            best_state = {k: v.detach().clone() for k, v in gate.state_dict().items()}
        if epoch - best_epoch >= hp['patience']:
            break
    gate.load_state_dict(best_state)
    gate.eval()
    return gate, {'best_epoch': best_epoch, 'epochs_run': len(curve), 'hit_epoch_cap': len(curve) == hp['max_epochs'] and best_epoch == hp['max_epochs'],
                  'stop_MAE_kwh': best_mae, 'fit_rows': len(fit), 'stop_rows': len(stop)}, curve


def fit_simple_combiners(experts, y, rows, grid_step, sample_rows):
    """Median needs no fit. Best expert and inverse-MAE use all calibration rows; the L1 simplex stack uses a hash sample."""
    E = experts[rows].astype('float64')
    Y = y[rows]
    mae = np.abs(E - Y[:, None]).mean(axis=0)
    inverse = (1 / mae) / (1 / mae).sum()
    sample = rows[:: max(1, len(rows) // sample_rows)][:sample_rows]
    Es, Ys = experts[sample].astype('float64'), y[sample]
    steps = int(round(1 / grid_step))
    best, best_value = None, math.inf
    for i in range(steps + 1):
        for j in range(steps + 1 - i):
            w = np.array([i, j, steps - i - j]) / steps
            value = float(np.abs(Es @ w - Ys).mean())
            if value < best_value:
                best, best_value = w, value
    interior = bool((best > 0).all())
    return {'calibration_expert_MAE': mae, 'best_expert': int(mae.argmin()), 'inverse_MAE_weights': inverse,
            'stack_weights': best, 'stack_MAE_on_sample': best_value, 'stack_sample_rows': len(sample), 'stack_weights_interior': interior}


def simple_predictions(experts, fitted):
    return {'Trung vị 3 chuyên gia': np.median(experts, axis=1).astype('float32'),
            'Chuyên gia tốt nhất trên dữ liệu hiệu chỉnh': experts[:, fitted['best_expert']].copy(),
            'Trọng số nghịch đảo MAE': (experts @ fitted['inverse_MAE_weights'].astype('float32')).astype('float32'),
            'Stacking L1 trên đơn hình (w ≥ 0, Σw = 1)': (experts @ fitted['stack_weights'].astype('float32')).astype('float32')}


def evaluation_set(keys, y, peak_quantile):
    ticks = (keys & np.uint64(0xffffffff)).astype('int64')
    meters = (keys >> np.uint64(32)).astype('int64')
    meter_values, mi = np.unique(meters, return_inverse=True)
    tick_values, ti = np.unique(ticks, return_inverse=True)
    week_values, wi = np.unique((ticks // 86400 + 3) // 7, return_inverse=True)  # Monday-start weeks in source coordinates
    M, W = len(meter_values), len(week_values)
    order = np.lexsort((y, mi))
    counts = np.bincount(mi, minlength=M)
    starts = np.concatenate([[0], np.cumsum(counts)[:-1]])
    threshold = y[order][starts + np.floor(peak_quantile * (counts - 1)).astype('int64')]
    slot = (ticks % 86400) // 1800
    return {'y': y, 'ti': ti, 'T': len(tick_values), 'tick_values': tick_values, 'n_t': np.bincount(ti),
            'mi': mi, 'M': M, 'meter_values': meter_values, 'W': W, 'week_values': week_values,
            'mw': mi * W + wi, 'n_mw': np.bincount(mi * W + wi, minlength=M * W),
            'peak': (y >= threshold[mi]) & (y > 0), 'evening': (slot >= 34) & (slot < 40), 'demand': float(y.sum())}


def summarize(pred, ev):
    err = pred.astype('float64') - ev['y']
    a = np.abs(err)
    return {'abs': float(a.sum()), 'sq': float((err * err).sum()), 'signed': float(err.sum()), 'n': len(a),
            'ts': np.bincount(ev['ti'], a, ev['T']), 'mw': np.bincount(ev['mw'], a, ev['M'] * ev['W']),
            'peak': float(a[ev['peak']].sum()), 'peak_signed': float(err[ev['peak']].sum()),
            'evening': float(a[ev['evening']].sum())}


def metric_row(name, group, s, ev, ref, persistence, sn48):
    mae = s['abs'] / s['n']
    meter = s['mw'].reshape(ev['M'], ev['W']).sum(axis=1) / np.maximum(ev['n_mw'].reshape(ev['M'], ev['W']).sum(axis=1), 1)
    ref_meter = ref['mw'].reshape(ev['M'], ev['W']).sum(axis=1) / np.maximum(ev['n_mw'].reshape(ev['M'], ev['W']).sum(axis=1), 1)
    return {'method': name, 'group': group, 'rows': s['n'], 'MAE_kwh': mae, 'RMSE_kwh': math.sqrt(s['sq'] / s['n']),
            'bias_kwh': s['signed'] / s['n'], 'WAPE_pct': 100 * s['abs'] / ev['demand'],
            'MAE_reduction_vs_equal_mean_pct': 100 * (ref['abs'] - s['abs']) / ref['abs'],
            'skill_vs_persistence_pct': 100 * (1 - s['abs'] / persistence['abs']),
            'skill_vs_seasonal_naive48_pct': 100 * (1 - s['abs'] / sn48['abs']),
            'peak_top10pct_per_meter_MAE_kwh': s['peak'] / ev['peak'].sum(), 'peak_top10pct_bias_kwh': s['peak_signed'] / ev['peak'].sum(),
            'evening_17_20h_MAE_kwh': s['evening'] / ev['evening'].sum(),
            'meters_better_than_equal_mean_pct': 100 * float((meter < ref_meter - 1e-12).mean()),
            'meters_worse_than_equal_mean_pct': 100 * float((meter > ref_meter + 1e-12).mean())}


def bootstrap_weights(M, W, B, block, seed):
    rng = np.random.default_rng(seed)
    meters = rng.multinomial(M, np.full(M, 1 / M), size=B).astype('float64')
    block = max(1, min(block, W))
    nb = math.ceil(W / block)
    starts = rng.integers(0, W - block + 1, size=(B, nb))
    picked = (starts[:, :, None] + np.arange(block)).reshape(B, -1)[:, :W]
    weeks = np.stack([np.bincount(row, minlength=W) for row in picked]).astype('float64')
    return meters, weeks, block


def resampled_gain(candidate, reference, ev, meters, weeks):
    """Relative MAE reduction (% of reference) under meter weights x week weights."""
    D = (reference['mw'] - candidate['mw']).reshape(ev['M'], ev['W'])
    R = reference['mw'].reshape(ev['M'], ev['W'])
    return 100 * ((meters @ D) * weeks).sum(axis=1) / ((meters @ R) * weeks).sum(axis=1)


def dm_hln(candidate, reference, ev, lags):
    ok = ev['n_t'] > 0
    d = (candidate['ts'][ok] - reference['ts'][ok]) / ev['n_t'][ok]
    T = len(d)
    u = d - d.mean()
    variance = u @ u / T
    for lag in range(1, min(lags, T - 1) + 1):
        variance += 2 * (1 - lag / (lags + 1)) * (u[lag:] @ u[:-lag]) / T
    stat = d.mean() / math.sqrt(max(variance, 1e-300) / T) * math.sqrt((T - 1) / T)
    return {'timestamps': T, 'mean_loss_difference_kwh': float(d.mean()), 'HLN_statistic': float(stat),
            'p_two_sided': float(math.erfc(abs(stat) / math.sqrt(2)))}


def model_confidence_set(losses, names, B, block, seed):
    """Hansen-Lunde-Nason MCS with the T_max statistic and a circular moving-block bootstrap over time."""
    T, K = losses.shape
    rng = np.random.default_rng(seed)
    extended = np.vstack([losses, losses[:block]])
    cumulative = np.vstack([np.zeros((1, K)), np.cumsum(extended, axis=0)])
    block_sums = cumulative[block:block + T] - cumulative[:T]
    nb = math.ceil(T / block)
    boot = np.stack([block_sums[rng.integers(0, T, nb)].sum(axis=0) / (nb * block) for _ in range(B)])
    mean = losses.mean(axis=0)
    alive, pvalues, running, order = list(range(K)), {}, 0.0, []
    while len(alive) > 1:
        dbar = mean[alive] - mean[alive].mean()
        dstar = boot[:, alive] - boot[:, alive].mean(axis=1, keepdims=True)
        scale = np.sqrt(np.maximum(((dstar - dbar) ** 2).mean(axis=0), 1e-30))
        t = dbar / scale
        p = float((((dstar - dbar) / scale).max(axis=1) >= t.max()).mean())
        running = max(running, p)
        worst = alive[int(t.argmax())]
        pvalues[worst] = running
        order.append(worst)
        alive.remove(worst)
    pvalues[alive[0]] = 1.0
    order.append(alive[0])
    return pd.DataFrame([{'method': names[k], 'mean_timestamp_MAE_kwh': float(mean[k]), 'MCS_p_value': pvalues[k],
                          'in_MCS_90': pvalues[k] >= 0.10, 'in_MCS_75': pvalues[k] >= 0.25, 'elimination_order': order.index(k) + 1}
                         for k in range(K)]).sort_values('MCS_p_value', ascending=False)


def figures(e, metrics, significance, seeds, monthly, mcs_table, daily):
    # Figure 1: forest plot of MAE reduction vs equal mean with dependence-aware and naive intervals.
    for period in significance.period.unique():
        sig = significance[(significance.period == period) & (significance.comparison == 'vs ' + REF)].copy()
        # Weak single baselines stay in the tables; plotting them would squash the combiner scale.
        sig = sig[~sig.method.str.contains('· seed') & ~sig.method.isin(['Persistence', 'Seasonal Naïve 48', 'MLP'])].sort_values('gain_pct')
        if sig.empty:
            continue
        fig, ax = plt.subplots(figsize=(10.5, 0.42 * len(sig) + 1.8), layout='constrained')
        y = np.arange(len(sig))
        color = [COLOR[GATE] if 'Gate sạch' in m or 'Gate cuộn' in m else INK2 if m == LEAKED else COLOR['LSTM gốc'] for m in sig.method]
        ax.hlines(y, sig.meter_only_ci_low, sig.meter_only_ci_high, color=GRID, lw=7, label='KTC 95% chỉ lấy mẫu công tơ (quá hẹp)')
        ax.hlines(y, sig.two_way_ci_low, sig.two_way_ci_high, color=color, lw=2.2, label='KTC 95% bootstrap hai chiều công tơ × tuần')
        ax.scatter(sig.gain_pct, y, color=color, s=36, zorder=3, edgecolor='white', linewidth=1)
        dots = seeds[seeds.period == period] if not seeds.empty else seeds
        for _, row in dots.iterrows():
            target = row['design_label']
            if target in list(sig.method):
                ax.scatter(row['gain_vs_equal_mean_pct'], list(sig.method).index(target) + 0.22, marker='|', color=COLOR[GATE], s=60, zorder=4)
        ax.axvline(0, color=INK, lw=1)
        ax.set_yticks(y, sig.method)
        ax.set_xlabel('Mức giảm MAE so với trung bình đều (%) — dương là tốt hơn')
        ax.set_title(f'{period}: lợi ích so với trung bình đều và độ bất định (vạch nhỏ: từng seed)', fontsize=10.5)
        tidy(ax, 'x')
        ax.legend(loc='upper center', bbox_to_anchor=(0.5, -0.12 - 0.6 / len(sig)), ncol=2, fontsize=8.5)
        e.figure('figure_01_gain_vs_equal_mean_' + period[0], fig)
    # Figure 2: 7-day rolling daily gain of gates vs equal mean.
    if not daily.empty:
        fig, ax = plt.subplots(figsize=(11, 4.2), layout='constrained')
        for name, frame in daily.groupby('method', sort=False):
            frame = frame.sort_values('day')
            color = (INK2 if name == LEAKED else '#e87ba4' if 'không số hạng' in name else
                     COLOR['LSTM attention'] if 'tháng 10' in name else COLOR[GATE])
            ax.plot(pd.to_datetime(frame.day), frame.gain_pct.rolling(7, min_periods=3).mean(), color=color, label=name)
        ax.axhline(0, color=INK, lw=1)
        ax.set_ylabel('Giảm MAE so với trung bình đều (%), trung bình trượt 7 ngày')
        ax.set_title('Lợi ích của gate theo ngày trên TEST: biến động theo thời gian (cú sốc chung cho mọi công tơ)', fontsize=10.5)
        tidy(ax)
        ax.legend(loc='upper center', bbox_to_anchor=(0.5, -0.1), ncol=2, fontsize=9)
        e.figure('figure_02_daily_gain_vs_equal_mean', fig)
    # Figure 3: rolling-origin months.
    if not monthly.empty:
        methods = list(dict.fromkeys(monthly.method))
        months = sorted(monthly.month.unique())
        fig, ax = plt.subplots(figsize=(10, 4.4), layout='constrained')
        width = 0.8 / len(methods)
        for i, name in enumerate(methods):
            frame = monthly[monthly.method == name].set_index('month').reindex(months)
            color = (INK2 if name == LEAKED else COLOR[GATE] if 'Gate cuộn' in name else
                     '#e87ba4' if 'không số hạng' in name else COLOR['LSTM attention'])
            bars = ax.bar(np.arange(len(months)) + (i - (len(methods) - 1) / 2) * width, frame.gain_pct, width * 0.92, color=color, label=name)
            ax.bar_label(bars, labels=[vn(v, 2) for v in frame.gain_pct], fontsize=7.5, padding=2)
        ax.axhline(0, color=INK, lw=1)
        ax.set_xticks(np.arange(len(months)), months)
        ax.set_ylabel('Giảm MAE so với trung bình đều (%)')
        ax.set_title('Rolling origin trong giai đoạn TEST: gate học trên tháng trước, chấm tháng sau', fontsize=10.5)
        tidy(ax)
        ax.legend(loc='upper center', bbox_to_anchor=(0.5, -0.1), ncol=2, fontsize=8.5)
        e.figure('figure_03_rolling_origin_by_month', fig)
    # Figure 4: MCS p-values.
    if not mcs_table.empty:
        frame = mcs_table.sort_values('MCS_p_value')
        fig, ax = plt.subplots(figsize=(9.5, 0.38 * len(frame) + 1.6), layout='constrained')
        colors = [COLOR[GATE] if 'Gate' in m and m != LEAKED else INK2 if m == LEAKED else COLOR['LSTM gốc'] for m in frame.method]
        bars = ax.barh(frame.method, frame.MCS_p_value, color=colors)
        ax.bar_label(bars, labels=[vn(v, 3) for v in frame.MCS_p_value], padding=3, fontsize=8)
        for alpha, label in [(0.10, 'MCS 90%'), (0.25, 'MCS 75%')]:
            ax.axvline(alpha, color=INK2, ls='--', lw=1)
            ax.text(alpha, 1.0, ' ' + label, transform=ax.get_xaxis_transform(), fontsize=8, color=INK2, va='bottom')
        ax.set_xlim(0, 1.12)
        ax.set_xlabel('p-value MCS (T_max, bootstrap khối theo thời gian)')
        ax.set_title('Tập mô hình tin cậy trên toàn bộ TEST', fontsize=10.5)
        tidy(ax, 'x')
        e.figure('figure_04_model_confidence_set', fig)


def rigor_analysis(e, resources, config):
    import torch
    attach_runtime(resources)
    torch.set_num_threads(config['cpu_threads'])
    root, pins = resolve_features(config, resources)
    plan = read_json(resources / 'runtime/test_protocol.json')
    manifest = read_json(resources / 'evidence/test/test_prediction_manifest.json')
    hp = config['gate_hyperparameters']
    for kind in ('original', 'attention', 'tree'):
        e.check('SAME_FROZEN_EXPERT_' + kind, plan['model_files'][kind]['sha256'] == config['october_predictions']['expert_checkpoint_hashes'][kind])
    test = load_test(config, resources, root, pins, manifest)
    X_test = np.ascontiguousarray(test['P'][:, [NEEDED.index(n) for n in EXPERTS]])
    e.check('TEST_ROWS', len(test['y']) == plan['test']['rows'], len(test['y']))
    e.check('SAVED_EQUAL_MEAN', np.allclose(X_test.mean(axis=1), test['P'][:, NEEDED.index(REF)], rtol=0, atol=1e-6))
    leaked_gate = make_gate(True)
    leaked_gate.load_state_dict(torch.load(resources / 'runtime' / plan['model_files']['gate']['path'], map_location='cpu', weights_only=True)['state_dict'])
    replay = gate_predict(leaked_gate, X_test, test['ctx'])
    drift = np.abs(replay.astype('float64') - test['P'][:, NEEDED.index(GATE)])
    replay_rows = [{'data': 'TEST', 'rows': len(drift), 'max_abs_kwh': float(drift.max()), 'mean_abs_kwh': float(drift.mean())}]
    e.check('SAVED_GATE_REPLAY_TEST', drift.max() <= 1e-4 and drift.mean() <= 1e-5, replay_rows[0])
    del replay, drift
    print({m: v['stop'] - v['start'] for m, v in test['months'].items()})

    october = load_october(config, root, pins)
    if october is None:
        require(not config['require_october'], 'NB09v2 DATA for October not found. Add it as Input, or set require_october=False to run only the rolling-origin design.')
        print('Không tìm thấy NB09v2 DATA tháng 10: bỏ qua thiết kế A, vẫn chạy thiết kế B (rolling origin).')
        e.limits.append('Design A (October V2) not run: NB09v2 October prediction DATA was not attached.')
        X_oct = None
    else:
        X_oct = np.ascontiguousarray(october['P'][:, [october['names'].index(n) for n in EXPERTS]])
        e.check('OCTOBER_EQUAL_MEAN', np.allclose(X_oct.mean(axis=1), october['P'][:, october['names'].index(REF)], rtol=0, atol=1e-6))
        replay = gate_predict(leaked_gate, X_oct, october['ctx'])
        drift = np.abs(replay.astype('float64') - october['P'][:, october['names'].index(GATE)])
        replay_rows.append({'data': 'October (NB09v2)', 'rows': len(drift), 'max_abs_kwh': float(drift.max()), 'mean_abs_kwh': float(drift.mean())})
        e.check('SAVED_GATE_REPLAY_OCTOBER', drift.max() <= 1e-4 and drift.mean() <= 1e-5, replay_rows[-1])
        oct_mae = {name: float(np.abs(october['P'][:, i].astype('float64') - october['y']).mean()) for i, name in enumerate(october['names'])}
        e.check('OCTOBER_MATCHES_NB09V2_METRICS', all(abs(oct_mae[OCTOBER_NAMES[k]] - v) <= 2e-6 for k, v in config['october_predictions']['reference_MAE_kwh'].items()), oct_mae)
        del replay, drift
    e.table('01_saved_prediction_replay', pd.DataFrame(replay_rows))
    roles = [{'design': 'Gốc (đã báo cáo)', 'expert_early_stopping': 'Tháng 9 (mẫu 1M)', 'combiner_fit': 'Tháng 9, 1–21', 'combiner_stop': 'Tháng 9, 22–30',
              'evaluation': 'TEST 11/2013–02/2014', 'leak': 'Có: cùng tháng 9 vừa dừng chuyên gia vừa học gate'},
             {'design': 'A: V2 tháng 10', 'expert_early_stopping': 'Tháng 9', 'combiner_fit': f"Tháng 10, ngày 1–{31 - config['stop_days'] - config['gap_days']}",
              'combiner_stop': f"Tháng 10, {config['stop_days']} ngày cuối (cách {config['gap_days']} ngày)", 'evaluation': 'TEST 11/2013–02/2014',
              'leak': 'Không rò rỉ dừng sớm; tháng 10 từng dùng chọn siêu tham số (nhẹ hơn)'},
             {'design': 'B: rolling origin', 'expert_early_stopping': 'Tháng 9', 'combiner_fit': 'Tháng trước của tháng chấm',
              'combiner_stop': f"{config['stop_days']} ngày cuối tháng trước", 'evaluation': 'TEST 12/2013–02/2014, từng tháng',
              'leak': 'Không; chỉ dùng dữ liệu quá khứ của tháng chấm'}]
    e.table('02_data_roles_by_design', pd.DataFrame(roles))

    fits = []
    curves = []
    weights_rows = []
    candidates = {'A': {}, 'B': {}}
    seed_preds = {'A': {}, 'A0': {}, 'B': {}}
    calibrations = []
    if X_oct is not None:
        calibrations.append(('A', '2013-10', X_oct, october['ctx'], october['y'], october['keys'], slice(0, len(test['y']))))
    month_list = list(test['months'])
    for previous, current in zip(month_list[:-1], month_list[1:]):
        p, c = test['months'][previous], test['months'][current]
        calibrations.append(('B', previous, X_test[p['start']:p['stop']], test['ctx'][p['start']:p['stop']], test['y'][p['start']:p['stop']],
                             test['keys'][p['start']:p['stop']], slice(c['start'], c['stop'])))
    for design, month, X, C, Y, K, target in calibrations:
        rows_all = np.arange(len(Y))
        fitted = fit_simple_combiners(X, Y, rows_all, config['stack_grid_step'], config['stack_sample_rows'])
        weights_rows.append({'design': design, 'calibration_month': month,
                             **{f'MAE_{n}': v for n, v in zip(EXPERTS, fitted['calibration_expert_MAE'])},
                             'best_expert': EXPERTS[fitted['best_expert']],
                             **{f'inverse_MAE_w_{n}': v for n, v in zip(EXPERTS, fitted['inverse_MAE_weights'])},
                             **{f'stack_w_{n}': v for n, v in zip(EXPERTS, fitted['stack_weights'])},
                             'stack_weights_interior': fitted['stack_weights_interior'], 'stack_sample_rows': fitted['stack_sample_rows']})
        for name, pred in simple_predictions(X_test[target], fitted).items():
            label = name if design == 'A' else name + ' (cuộn)'
            candidates[design].setdefault(label, np.empty(len(test['y']), dtype='float32'))[target] = pred
        variants = [(True, design)] + ([(False, 'A0')] if design == 'A' else [])
        for correction, key in variants:
            for seed in config['gate_seeds']:
                fit, stop, edges = calibration_split(K, month, config['fit_rows'], config['stop_rows'], seed, config['gap_days'], config['stop_days'])
                gate, record, curve = train_gate(X, C, Y, fit, stop, seed, hp, correction)
                fits.append({'design': key, 'calibration_month': month, 'seed': seed, 'correction_term': correction, **edges, **record})
                curves.extend({'design': key, 'calibration_month': month, 'seed': seed, **row} for row in curve)
                seed_preds[key].setdefault(seed, np.empty(len(test['y']), dtype='float32'))[target] = gate_predict(gate, X_test[target], test['ctx'][target])
                print(f"{key} {month} seed {seed}: best epoch {record['best_epoch']}/{record['epochs_run']}, stop MAE {record['stop_MAE_kwh']:.6f}", flush=True)
    fits = pd.DataFrame(fits)
    e.table('03_gate_refits', fits)
    e.table('03b_gate_learning_curves', pd.DataFrame(curves))
    e.table('04_simple_combiner_weights', pd.DataFrame(weights_rows))
    if not fits.empty:
        e.check('GATE_REFITS_COMPLETE', fits.best_epoch.notna().all() and len(fits) == len(config['gate_seeds']) * (len(calibrations) + (X_oct is not None)))

    evals = {}
    if X_oct is not None:
        evals['A — toàn bộ TEST 11/2013–02/2014'] = slice(0, len(test['y']))
    b_start = test['months'][month_list[1]]['start']
    evals['B — TEST 12/2013–02/2014 (rolling origin)'] = slice(b_start, len(test['y']))
    labels = {'A': 'Gate sạch V2 tháng 10', 'A0': 'Gate sạch V2 tháng 10, không số hạng hiệu chỉnh', 'B': 'Gate cuộn theo tháng trước'}
    single = {name: test['P'][:, NEEDED.index(name)] for name in ['Persistence', 'Seasonal Naïve 48', 'LSTM gốc', 'LSTM attention', 'LightGBM', 'MLP']}
    oracle = X_test[np.arange(len(test['y'])), np.abs(X_test - test['y'][:, None].astype('float32')).argmin(axis=1)]
    metrics, seeds, summaries, ev_sets = [], [], {}, {}
    for period, sl in evals.items():
        ev = evaluation_set(test['keys'][sl], test['y'][sl], config['peak_quantile'])
        ev_sets[period] = ev
        S = {}
        for name, pred in single.items():
            S[name] = ('Mô hình đơn', summarize(pred[sl], ev))
        S[REF] = ('Kết hợp cố định', summarize(test['P'][sl, NEEDED.index(REF)], ev))
        S['Trung vị 3 chuyên gia (không fit)'] = ('Kết hợp cố định', summarize(np.median(X_test[sl], axis=1), ev))
        S[LEAKED] = ('Gate', summarize(test['P'][sl, NEEDED.index(GATE)], ev))
        # Rolling (B) combiners exist only from the second TEST month, so they are never scored on period A.
        keys_here = ['A'] if period.startswith('A') else ['B'] + (['A'] if X_oct is not None else [])
        for design in keys_here:
            for name, pred in candidates[design].items():
                if 'Trung vị' not in name:
                    S[name] = ('Kết hợp học trên dữ liệu sạch', summarize(pred[sl], ev))
        for key in (['A', 'A0', 'B'] if period.startswith('A') else ['B', 'A', 'A0']):
            if not seed_preds[key] or (key == 'B' and period.startswith('A')):
                continue
            stacked = np.zeros(sl.stop - sl.start)
            for seed, pred in seed_preds[key].items():
                s = summarize(pred[sl], ev)
                S[f'{labels[key]} · seed {seed}'] = ('Gate từng seed', s)
                stacked += pred[sl]
            S[f'{labels[key]} (TB dự báo {len(seed_preds[key])} seed)'] = ('Gate', summarize((stacked / len(seed_preds[key])).astype('float32'), ev))
        S[ORACLE] = ('Cận trên', summarize(oracle[sl], ev))
        summaries[period] = S
        ref, pers, sn = S[REF][1], S['Persistence'][1], S['Seasonal Naïve 48'][1]
        for name, (group, s) in S.items():
            metrics.append({'period': period, **metric_row(name, group, s, ev, ref, pers, sn)})
        oracle_gap = ref['abs'] - S[ORACLE][1]['abs']
        for name, (group, s) in S.items():
            metrics[-len(S) + list(S).index(name)]['oracle_gap_closed_pct'] = 100 * (ref['abs'] - s['abs']) / oracle_gap if oracle_gap > 0 else np.nan
        for key in seed_preds:
            per_seed = [(seed, S.get(f'{labels[key]} · seed {seed}')) for seed in config['gate_seeds']]
            for seed, item in per_seed:
                if item is not None:
                    gain = 100 * (ref['abs'] - item[1]['abs']) / ref['abs']
                    seeds.append({'period': period, 'design_label': f'{labels[key]} (TB dự báo {len(seed_preds[key])} seed)', 'design': key, 'seed': seed,
                                  'MAE_kwh': item[1]['abs'] / item[1]['n'], 'gain_vs_equal_mean_pct': gain, 'beats_equal_mean': gain > 0})
    metrics = pd.DataFrame(metrics)
    seeds = pd.DataFrame(seeds)
    e.table('05_metrics_all_methods', metrics, 40)
    if not seeds.empty:
        e.table('06_gate_seeds', seeds)
        seed_summary = seeds.groupby(['period', 'design_label'], as_index=False).agg(
            seeds=('seed', 'size'), MAE_mean_kwh=('MAE_kwh', 'mean'), MAE_sd_kwh=('MAE_kwh', 'std'),
            gain_mean_pct=('gain_vs_equal_mean_pct', 'mean'), gain_sd_pct=('gain_vs_equal_mean_pct', 'std'),
            gain_min_pct=('gain_vs_equal_mean_pct', 'min'), gain_max_pct=('gain_vs_equal_mean_pct', 'max'),
            seeds_beating_equal_mean=('beats_equal_mean', 'sum'))
        e.table('06b_gate_seed_summary', seed_summary)

    significance = []
    mcs_tables = []
    for period, S in summaries.items():
        ev = ev_sets[period]
        keep_m = ev['n_mw'].reshape(ev['M'], ev['W']).sum(axis=1) > 0
        meters, weeks, block = bootstrap_weights(ev['M'], ev['W'], config['bootstrap_draws'], config['week_block'], config['seed'])
        meters[:, ~keep_m] = 0
        ones_w, ones_m = np.ones_like(weeks), np.ones_like(meters)
        for comparison, reference in [('vs ' + REF, REF), ('vs LSTM gốc', 'LSTM gốc')]:
            r = S[reference][1]
            for name, (group, s) in S.items():
                if name == reference or name == ORACLE or (reference == 'LSTM gốc' and group not in ('Gate', 'Kết hợp cố định')):
                    continue
                two = resampled_gain(s, r, ev, meters, weeks)
                only_m = resampled_gain(s, r, ev, meters, ones_w)
                only_w = resampled_gain(s, r, ev, ones_m, weeks)
                row = {'period': period, 'comparison': comparison, 'method': name, 'group': group,
                       'gain_pct': 100 * (r['abs'] - s['abs']) / r['abs'],
                       'two_way_ci_low': np.percentile(two, 2.5), 'two_way_ci_high': np.percentile(two, 97.5),
                       'two_way_share_draws_gain_le_0': float((two <= 0).mean()),
                       'meter_only_ci_low': np.percentile(only_m, 2.5), 'meter_only_ci_high': np.percentile(only_m, 97.5),
                       'week_block_only_ci_low': np.percentile(only_w, 2.5), 'week_block_only_ci_high': np.percentile(only_w, 97.5),
                       'week_block_length': block, 'weeks': ev['W'], 'meters': int(keep_m.sum())}
                for lags in config['hac_lags']:
                    dm = dm_hln(s, r, ev, lags)
                    row.update({f'DM_HLN_stat_L{lags}': dm['HLN_statistic'], f'DM_p_L{lags}': dm['p_two_sided']})
                row['mean_timestamp_loss_difference_kwh'] = dm['mean_loss_difference_kwh']
                significance.append(row)
        pool = [n for n, (g, _) in S.items() if g in ('Mô hình đơn', 'Kết hợp cố định', 'Gate', 'Kết hợp học trên dữ liệu sạch')
                and n not in ('Persistence', 'Seasonal Naïve 48')]
        ok = ev['n_t'] > 0
        losses = np.column_stack([S[n][1]['ts'][ok] / ev['n_t'][ok] for n in pool])
        table = model_confidence_set(losses, pool, config['mcs_draws'], config['mcs_block'], config['seed'])
        table.insert(0, 'period', period)
        mcs_tables.append(table)
    significance = pd.DataFrame(significance)
    e.table('07_significance_DM_HLN_and_bootstrap', significance, 40)
    mcs_table = pd.concat(mcs_tables, ignore_index=True)
    e.table('08_model_confidence_set', mcs_table)
    main = significance[(significance.comparison == 'vs ' + REF) & significance.method.str.contains('Gate') & ~significance.method.str.contains('· seed')]
    e.table('07b_headline_gate_vs_equal_mean', main[['period', 'method', 'gain_pct', 'two_way_ci_low', 'two_way_ci_high', 'meter_only_ci_low',
                                                     'meter_only_ci_high', f"DM_p_L{config['hac_lags'][0]}", f"DM_p_L{config['hac_lags'][-1]}"]])

    daily, monthly = [], []
    first_period = list(summaries)[0]
    for period, S in summaries.items():
        ev = ev_sets[period]
        day = (ev['tick_values'] // 86400).astype('datetime64[D]')
        month = day.astype('datetime64[M]').astype(str)
        ref = S[REF][1]
        for name, (group, s) in S.items():
            if group != 'Gate':
                continue
            for unit, values, store in [('day', day, daily), ('month', month, monthly)]:
                if (unit == 'day' and period != first_period) or (unit == 'month' and not period.startswith('B')):
                    continue
                frame = pd.DataFrame({unit: values, 'ref': ref['ts'], 'cand': s['ts']}).groupby(unit, as_index=False).sum()
                store.extend({'period': period, 'method': name, unit: row[unit], 'gain_pct': 100 * (row['ref'] - row['cand']) / row['ref']}
                             for _, row in frame.iterrows())
    daily = pd.DataFrame(daily)
    monthly = pd.DataFrame(monthly)
    e.table('09_daily_gain_vs_equal_mean', daily, 10)
    e.table('10_rolling_origin_monthly_gain', monthly)
    best_period = list(summaries)[0]
    headline = metrics[(metrics.period == best_period)].set_index('method')
    gates = [m for m in headline.index if m.startswith(('Gate sạch V2 tháng 10 (TB', 'Gate cuộn theo tháng trước (TB'))]
    if gates:
        g = gates[0]
        sig = significance[(significance.period == best_period) & (significance.method == g) & (significance.comparison == 'vs ' + REF)].iloc[0]
        print(f"\nKẾT QUẢ CHÍNH ({best_period}): {g} giảm MAE {headline.loc[g, 'MAE_reduction_vs_equal_mean_pct']:.3f}% so với trung bình đều; "
              f"KTC 95% hai chiều [{sig.two_way_ci_low:.3f}; {sig.two_way_ci_high:.3f}]%, chỉ theo công tơ [{sig.meter_only_ci_low:.3f}; {sig.meter_only_ci_high:.3f}]%. "
              f"Gate gốc có rò rỉ: {headline.loc[LEAKED, 'MAE_reduction_vs_equal_mean_pct']:.3f}%. "
              f"Gate đóng {headline.loc[g, 'oracle_gap_closed_pct']:.1f}% khoảng cách trung bình đều → oracle.", flush=True)

    figures(e, metrics, significance, seeds, monthly, mcs_table, daily)

    e.limits.extend([
        'Experts are the frozen autumn checkpoints; only combiners are refitted. Expert seed variation is covered by NB09A, not here.',
        'October (design A) was not used to early-stop experts or the original gate, but it was used for hyperparameter selection in NB08 and for the NB09v2 validation decision; it is cleaner than September, not pristine.',
        'TEST (Nov 2013–Feb 2014) was observed during development. Design B uses only months preceding each scored month, but the period itself is not a new untouched holdout.',
        'Gate hyperparameters (learning rate, batch, epochs, patience, architecture) are copied from NB09v2 and were not tuned here; the fit subsample, initialisation and batch order vary with the seed.',
        'DM/HLN uses the cross-sectional mean loss per timestamp (equal weight per half-hour) with Newey-West HAC; two-way bootstrap resamples meters i.i.d. and weeks in moving blocks. Both are approximations to cross-sectional and temporal dependence.',
        'Peak = observations at or above each meter\'s 90th percentile of observed TEST load (post-hoc evaluation subset, not a forecastable label). Evening = source-clock 17:00-20:00; clock/DST semantics remain unverified.',
        'The per-step oracle uses the realised target and is an unattainable upper bound, reported only to express how much of the combination gap a method closes.',
        'MCS contains the methods that cannot be distinguished at the stated level; it does not rank methods inside the set.'])
