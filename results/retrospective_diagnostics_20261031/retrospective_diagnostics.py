"""Post-observation diagnostics of frozen predictions; no fitting or model selection."""
from pathlib import Path
from datetime import datetime, timezone
import hashlib, io, json, os, sys, time, traceback, zipfile
import numpy as np
import pandas as pd

LIMITS = [
    'Exploratory analysis planned after observing retrospective results; not preregistered confirmation.',
    'Historically exposed TEST remains retrospective. No tuning, seed selection or new inference.',
    'Seed aggregation averages individual-model metrics, never predictions.',
    'Paired percentile intervals condition on these fitted models and sampled cohort; training/selection uncertainty excluded.',
    'Meter clustering and calendar-week clustering are separate sensitivity analyses, not joint two-way correction. Cross-week dependence remains possible.',
    'Intervals are unadjusted across comparisons; no confirmatory p-values or universal superiority claim.',
    'UTC labels are inherited; original clock/interval-end semantics remain unresolved. No causal winter/DST/tariff attribution.',
    'Peak/jump thresholds use actuals in each evaluation cohort for descriptive stratification, not forecast-time features or deployment thresholds.',
    'Load-tail strata describe observed intervals, not TRAIN-defined low/medium/high household groups.',
    'Distribution comparison is between two sampled eligible cohorts; it does not prove population representativeness.',
    'Persistence predictions recover the preceding observation under the frozen nonnegative-input contract; jump analysis does not use adjacent sampled timestamps.',
    'No full-population evaluation, RAW rebuild, new benchmark, or continuous prediction trace is performed.'
]

def digest(b):
    return hashlib.sha256(b).hexdigest()

def file_sha(p):
    h = hashlib.sha256()
    with Path(p).open('rb') as f:
        for b in iter(lambda: f.read(8 * 1024 * 1024), b''):
            h.update(b)
    return h.hexdigest()

def dump(p, value):
    Path(p).write_text(json.dumps(value, ensure_ascii=False, indent=2, allow_nan=False), encoding='utf-8')

def discover(override, search_root, expected_sha, expected_manifest_sha, manifest_name):
    """Content identity, not filenames; aliases and duplicate mounts are deduplicated."""
    base = Path(override or search_root)
    if base.is_file():
        candidates = [base]
    else:
        candidates = []
        seen = set()
        for root, dirs, files in os.walk(base, followlinks=True):
            real = os.path.realpath(root)
            if real in seen:
                dirs[:] = []
                continue
            seen.add(real)
            candidates.extend(Path(root) / n for n in files if n.lower().endswith('.zip') or n == manifest_name)
    matches = [p for p in candidates if file_sha(p) ==
               (expected_sha if p.suffix.lower() == '.zip' else expected_manifest_sha)]
    if not matches:
        raise ValueError(f'Missing pinned ZIP or extracted manifest. ZIP SHA256 {expected_sha}; manifest SHA256 {expected_manifest_sha}. Set explicit source path; do not use 08A or report-only10A instead of08B.')
    return sorted(matches, key=str)[0]

def verified_reader(path, manifest_name, expected_manifest_sha=None):
    if path.suffix.lower() != '.zip':
        raw = path.read_bytes()
        if not expected_manifest_sha or digest(raw) != expected_manifest_sha:
            raise ValueError('Extracted manifest hash mismatch')
        base = path.parent.resolve()
        def read(name):
            p = (base/name).resolve()
            if not p.is_relative_to(base):
                raise ValueError('Unsafe manifest member')
            return p.read_bytes()
        manifest = json.loads(raw)
        for rec in manifest['files']:
            b = read(rec['path'])
            if len(b) != rec['bytes'] or digest(b) != rec['sha256']:
                raise ValueError('Extracted payload hash mismatch: ' + rec['path'])
        class FolderSource:
            filename = str(path)
            def close(self):
                pass
        return FolderSource(), read, manifest
    archive = zipfile.ZipFile(path)
    try:
        if archive.testzip() is not None:
            raise ValueError('ZIP CRC failure')
        choices = [n for n in archive.namelist() if n.rsplit('/', 1)[-1] == manifest_name]
        if len(choices) != 1:
            raise ValueError('Expected exactly one source manifest')
        raw = archive.read(choices[0])
        if expected_manifest_sha and digest(raw) != expected_manifest_sha:
            raise ValueError('Manifest hash mismatch')
        prefix = choices[0][:-len(manifest_name)]
        def read(name):
            return archive.read(prefix + name)
        manifest = json.loads(raw)
        for rec in manifest['files']:
            b = read(rec['path'])
            if len(b) != rec['bytes'] or digest(b) != rec['sha256']:
                raise ValueError('Payload hash mismatch: ' + rec['path'])
        return archive, read, manifest
    except Exception:
        archive.close()
        raise

def metrics(y, p):
    e = np.asarray(p, dtype=np.float64) - y
    denominator = np.abs(y).sum()
    return {'MAE': float(np.abs(e).mean()), 'RMSE': float(np.sqrt(np.square(e).mean())),
            'WAPE_percent': float(100 * np.abs(e).sum() / denominator) if denominator > 0 else None,
            'bias': float(e.mean())}

def validate_cohort(rank, ts, y, preds, expected_n, expected_key):
    n = len(y)
    keys = np.empty(n, dtype=[('rank', '<i4'), ('ts', '<i8')])
    keys['rank'] = rank
    keys['ts'] = ts
    if n != expected_n or rank.shape != y.shape or ts.shape != y.shape:
        raise ValueError('Cohort shape mismatch')
    if digest(keys.tobytes()) != expected_key or len(np.unique(keys)) != n:
        raise ValueError('Cohort key mismatch')
    if not np.isfinite(y).all() or (y < 0).any():
        raise ValueError('Invalid actuals')
    if len(preds) != 16:
        raise ValueError('Expected 12 learned runs and four baselines')
    for name, p in preds.items():
        if p.shape != y.shape or not np.isfinite(p).all() or (p < 0).any():
            raise ValueError('Invalid predictions: ' + name)

def cluster_statistics(labels, y, predictions):
    unique, inverse = np.unique(np.asarray(labels), return_inverse=True)
    n = np.bincount(inverse).astype(np.float64)
    actual_sum = np.bincount(inverse, weights=np.abs(y))
    ae = np.array([np.bincount(inverse, weights=np.abs(p-y)) for p in predictions])
    se = np.array([np.bincount(inverse, weights=np.square(p-y)) for p in predictions])
    return unique, n, actual_sum, ae, se

def family_metrics(n, actual_sum, ae, se, indices, weights):
    denominator = weights @ n
    absolute = (weights @ ae[indices].T) / denominator[:, None]
    squared = np.sqrt((weights @ se[indices].T) / denominator[:, None])
    load = weights @ actual_sum
    wape = np.divide(100 * (weights @ ae[indices].T), load[:, None],
                     out=np.full_like(absolute, np.nan), where=load[:, None] > 0)
    return np.column_stack((absolute.mean(axis=1), squared.mean(axis=1), wape.mean(axis=1)))

def paired_bootstrap(labels, y, preds, groups, comparisons, repeats, seed, unit):
    names = list(preds)
    keys, n, actual_sum, ae, se = cluster_statistics(labels, y, [preds[k] for k in names])
    if len(keys) < 2:
        raise ValueError('Need at least two clusters')
    indices = {g: [names.index(k) for k in members] for g, members in groups.items()}
    point = {g: family_metrics(n, actual_sum, ae, se, ix, np.ones((1, len(keys))))[0]
             for g, ix in indices.items()}
    draws = {g: [] for g in indices}
    rng = np.random.default_rng(seed)
    for lo in range(0, repeats, 64):
        w = rng.multinomial(len(keys), np.full(len(keys), 1 / len(keys)), size=min(64, repeats-lo)).astype(float)
        for g, ix in indices.items():
            draws[g].append(family_metrics(n, actual_sum, ae, se, ix, w))
    draws = {g: np.concatenate(v) for g, v in draws.items()}
    rows = []
    for model, reference in comparisons:
        delta = draws[model] - draws[reference]
        for j, metric in enumerate(['MAE', 'RMSE', 'WAPE_percent']):
            low, high = np.quantile(delta[:, j], [.025, .975])
            rows.append({'cluster_unit': unit, 'clusters': len(keys), 'replicates': repeats,
                         'bootstrap_seed': seed, 'model': model, 'reference': reference, 'metric': metric,
                         'delta_model_minus_reference': float(point[model][j]-point[reference][j]),
                         'ci95_low': float(low), 'ci95_high': float(high),
                         'contains_zero': bool(low <= 0 <= high)})
    return rows

def strata(cohort, rank, ts, y, preds, groups):
    dt = pd.to_datetime(ts, utc=True)
    q = np.quantile(y, [.90, .95, .99])
    jump = np.abs(y - preds['Persistence'])
    jq = np.quantile(jump, [.90, .95, .99])
    tail = np.where(y == 0, 'Zero', np.where(y <= q[0], 'Positive_to_P90',
                   np.where(y <= q[1], 'Above_P90_to_P95', np.where(y <= q[2], 'Above_P95_to_P99', 'Above_P99'))))
    jump_labels = np.where(jump <= jq[0], 'To_P90', np.where(jump <= jq[1], 'Above_P90_to_P95',
                            np.where(jump <= jq[2], 'Above_P95_to_P99', 'Above_P99')))
    dimensions = {'month_utc': dt.strftime('%Y-%m').to_numpy(), 'hour_utc': dt.hour.to_numpy(),
                  'weekday_weekend_utc': np.where(dt.dayofweek < 5, 'weekday', 'weekend'),
                  'observed_target_tail': tail, 'observed_jump_tail': jump_labels}
    rows = []
    for dimension, labels in dimensions.items():
        for label in np.unique(labels):
            mask = labels == label
            for group, members in groups.items():
                individual = [metrics(y[mask], preds[k][mask]) for k in members]
                row = {'cohort': cohort, 'dimension': dimension, 'label': str(label), 'group': group,
                       'rows': int(mask.sum()), 'meters': len(np.unique(rank[mask])), 'runs': len(members)}
                for metric in ['MAE', 'RMSE', 'WAPE_percent', 'bias']:
                    values = [m[metric] for m in individual]
                    row[metric + '_mean'] = float(np.mean(values)) if values[0] is not None else None
                rows.append(row)
    return rows, {'cohort': cohort, 'target_P90_P95_P99': q.tolist(), 'absolute_jump_P90_P95_P99': jq.tolist(),
                  'definition': 'Within-cohort quantile, method linear; > thresholds define upper tails, ties kept. Ex-post diagnostic only.'}

def distribution(cohort, rank, ts, y):
    row = {'cohort': cohort, 'rows': len(y), 'meters': len(np.unique(rank)), 'mean_kwh': float(y.mean()),
           'zero_fraction': float(np.mean(y == 0)), 'start_utc': str(pd.to_datetime(ts.min(), utc=True)),
           'end_utc': str(pd.to_datetime(ts.max(), utc=True))}
    for label, q in [('median', .5), ('P90', .90), ('P95', .95), ('P99', .99)]:
        row[label + '_kwh'] = float(np.quantile(y, q))
    return row

def run(config, meta):
    begin = time.perf_counter()
    rid = 'PIPELINE_08C_RETROSPECTIVE_DIAGNOSTICS_' + datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%S_%fZ')
    out = Path(config['output_root']) / rid
    out.mkdir(parents=True, exist_ok=False)
    checks, sources = [], []
    result = {'status': 'RUNNING', 'limits': LIMITS, 'training_performed': False, 'new_inference': False}
    def check(name, ok):
        checks.append({'check': name, 'status': 'PASS' if ok else 'FAIL'})
        print(checks[-1], flush=True)
        if not ok:
            raise ValueError(name)
    try:
        check('ANALYSIS_PLAN_LOCKED', config['bootstrap_repeats'] == 2000 and config['bootstrap_seed'] == 20261030)
        dump(out/'analysis_plan.json', meta)
        dump(out/'config.json', config)
        datasets = {}
        for tag, manifest_name in [('retrospective', 'MANIFEST.json'), ('development', 'ECFS08_INPUT_MANIFEST.json')]:
            pin = meta[tag]
            path = discover(config.get(tag + '_zip', ''), config.get('search_root', '/kaggle/input'),
                            pin['zip_sha256'], pin['manifest_sha256'], manifest_name)
            archive, read, manifest = verified_reader(path, manifest_name, pin['manifest_sha256'])
            sources.append(archive)
            check(tag + '_PINNED_SOURCE_MANIFEST_ALL_PAYLOAD_HASHES', True)
            if tag == 'retrospective':
                check('SOURCE_08B_PASS', json.loads(read('summary.json'))['status'] == 'PASS_08B_RETROSPECTIVE_EVALUATION')
                with np.load(io.BytesIO(read('cohort_keys_actual.npz')), allow_pickle=False) as a:
                    rank, ts, y = a['rank'].copy(), a['timestamp_ns'].copy(), a['actual'].astype(float)
                records = json.loads(read('input_manifest.json'))['models']
                preds = {}
                for rec in records:
                    with np.load(io.BytesIO(read(rec['id'] + '_predictions.npz')), allow_pickle=False) as a:
                        preds[rec['id']] = a['prediction'].astype(float)
                saved = pd.read_csv(io.BytesIO(read('metrics_each_run.csv'))).to_dict('records')
            else:
                with np.load(io.BytesIO(read('validation_predictions.npz')), allow_pickle=False) as a:
                    rank, ts, y = a['rank'].copy(), a['timestamp_ns'].copy(), a['actual'].astype(float)
                    preds = {k: a[k].astype(float) for k in a.files if k not in ['rank', 'timestamp_ns', 'actual']}
                saved = meta['development_metrics']
            validate_cohort(rank, ts, y, preds, pin['rows'], pin['key_sha256'])
            check(tag + '_KEYS_VALUES', True)
            # Harmonize Ridge naming only; numerical arrays remain untouched.
            if 'Ridge_alpha_1' in preds:
                preds['Ridge_alpha1'] = preds.pop('Ridge_alpha_1')
            for row in saved:
                name = row['model'].replace('Ridge_alpha_1', 'Ridge_alpha1')
                m = metrics(y, preds[name])
                check(tag + '_METRIC_' + name, all(abs(m[k]-float(row[k])) < 1e-11 for k in ['MAE', 'RMSE', 'WAPE_percent']))
            check(tag + '_MODEL_NAMES', set(preds) == set(meta['model_ids']))
            datasets[tag] = (rank, ts, y, preds)
        distributions, error_rows, thresholds = [], [], []
        for tag, (rank, ts, y, preds) in datasets.items():
            distributions.append(distribution(tag, rank, ts, y))
            rows, definition = strata(tag, rank, ts, y, preds, meta['groups'])
            error_rows.extend(rows)
            thresholds.append(definition)
        pd.DataFrame(distributions).to_csv(out/'cohort_distribution.csv', index=False)
        pd.DataFrame(error_rows).to_csv(out/'stratified_errors.csv', index=False)
        dump(out/'descriptive_thresholds.json', thresholds)
        # Same-meter sensitivity keeps the original observations; no matching time/day weighting.
        a, b = datasets['development'], datasets['retrospective']
        common = np.intersect1d(a[0], b[0])
        common_rows = []
        for tag, (rank, ts, y, preds) in datasets.items():
            mask = np.isin(rank, common)
            common_rows.append(distribution(tag+'_common_meter_ids', rank[mask], ts[mask], y[mask]))
        pd.DataFrame(common_rows).to_csv(out/'common_meter_distribution.csv', index=False)
        rank, ts, y, preds = datasets['retrospective']
        dt = pd.to_datetime(ts, utc=True).tz_localize(None)
        week = dt.to_period('W-SUN').astype(str).to_numpy()
        intervals = []
        from threadpoolctl import threadpool_limits
        with threadpool_limits(limits=4):
            for unit, labels in [('meter', rank), ('calendar_week_utc', week)]:
                print('BOOTSTRAP', unit, config['bootstrap_repeats'], flush=True)
                intervals.extend(paired_bootstrap(labels, y, preds, meta['groups'], meta['comparisons'],
                                                  config['bootstrap_repeats'], config['bootstrap_seed'], unit))
        pd.DataFrame(intervals).to_csv(out/'paired_retrospective_intervals.csv', index=False)
        import matplotlib
        matplotlib.use('Agg')
        import matplotlib.pyplot as plt
        errors = pd.DataFrame(error_rows)
        fig, axes = plt.subplots(1, 2, figsize=(11, 4))
        for ax, metric in zip(axes, ['MAE_mean', 'RMSE_mean']):
            for group in ['LSTM_Original', 'LSTM_SN', 'LightGBM_Original', 'Persistence']:
                s = errors[(errors.cohort == 'retrospective') & (errors.dimension == 'month_utc') & (errors.group == group)].sort_values('label')
                ax.plot(s.label, s[metric], marker='o', label=group)
            ax.set_ylabel(metric+' (kWh/30min)')
            ax.tick_params(axis='x', rotation=30)
            ax.grid(alpha=.2)
        axes[0].legend(fontsize=8)
        fig.suptitle('Retrospective sampled cohort; inherited UTC; seed-mean metrics')
        fig.tight_layout()
        fig.savefig(out/'monthly_errors.png', dpi=250)
        fig.savefig(out/'monthly_errors.pdf')
        plt.close(fig)
        check('PAIRED_INTERVALS_FINITE', all(np.isfinite(r[k]) for r in intervals for k in ['delta_model_minus_reference', 'ci95_low', 'ci95_high']))
        check('DIAGNOSTIC_OUTPUTS_WRITTEN', all((out/name).is_file() for name in
              ['cohort_distribution.csv', 'stratified_errors.csv', 'paired_retrospective_intervals.csv']))
        result.update(status='PASS_08C_RETROSPECTIVE_DIAGNOSTICS', retrospective_rows=len(y),
                      common_meter_ids=len(common), bootstrap_repeats=config['bootstrap_repeats'],
                      comparisons=meta['comparisons'], source_paths=[str(a.filename) for a in sources])
    except Exception as exc:
        checks.append({'check': 'RUN_COMPLETE', 'status': 'FAIL'})
        result.update(status='BLOCKED_08C', error=repr(exc))
        (out/'traceback.txt').write_text(traceback.format_exc(), encoding='utf-8')
        print(traceback.format_exc(), flush=True)
    finally:
        for archive in sources:
            archive.close()
        pd.DataFrame(checks).to_csv(out/'checklist.csv', index=False)
        result['elapsed_seconds'] = time.perf_counter()-begin
        result['checks'] = {s: sum(c['status'] == s for c in checks) for s in ['PASS', 'FAIL']}
        dump(out/'summary.json', result)
        (out/'retrospective_diagnostics.py').write_bytes(Path(__file__).read_bytes())
        dump(out/'MANIFEST.json', {'files': [{'path': p.name, 'bytes': p.stat().st_size, 'sha256': file_sha(p)}
                                            for p in sorted(out.iterdir()) if p.is_file()]})
        archive = out.parent/(rid+'_EVIDENCE.zip')
        with zipfile.ZipFile(archive, 'w', zipfile.ZIP_DEFLATED) as z:
            for p in sorted(out.iterdir()):
                if p.is_file():
                    z.write(p, rid+'/'+p.name)
        print('STATUS:', result['status'], '\nSEND ZIP:', archive, '\nSHA256:', file_sha(archive), flush=True)
    return result

if __name__ == '__main__':
    result = run(json.loads(Path(sys.argv[1]).read_text()), json.loads(Path(sys.argv[2]).read_text()))
    sys.exit(0 if result['status'] == 'PASS_08C_RETROSPECTIVE_DIAGNOSTICS' else 2)
