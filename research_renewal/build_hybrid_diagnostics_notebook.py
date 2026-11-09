"""Build a CPU-only replay and paired-diagnostics notebook for the accepted run."""
import ast
import json
from pathlib import Path


ROOT = Path(__file__).resolve().parent
RESULT = ROOT / 'results/09_v2_hybrid_20261107'
manifest = json.loads((RESULT / 'prediction_manifest.json').read_text(encoding='utf-8'))
with (RESULT / 'validation_metrics.csv').open(encoding='utf-8-sig', newline='') as stream:
    import csv
    expected_metrics = list(csv.DictReader(stream))

cells = []


def add(kind, source):
    cell = {'cell_type': kind, 'id': f'paired-{len(cells):02}', 'metadata': {}, 'source': source.strip().splitlines(True)}
    if kind == 'code':
        ast.parse(source)
        cell.update(execution_count=None, outputs=[])
    cells.append(cell)


add('markdown', '''# Phân tích ghép cặp YOUR MODEL V2 trên validation

Notebook này đọc các dự báo đã lưu của đúng lượt V2, tính lại toàn bộ chỉ số và phân tích chênh lệch theo công tơ, ngày, giờ và mức tải thực tế. Chạy CPU. Dữ liệu đầu vào là thư mục `predictions` trong DATA của V2, gồm `predictions.npy`, `keys.npy`, `target.npy`, `PREDICTION_MANIFEST.json`. Có thể upload riêng thư mục này thành một dataset nhỏ.

Các mô hình trong mọi so sánh dùng cùng khóa công tơ–thời điểm và nhãn. Lấy mẫu bootstrap theo công tơ và theo ngày được thực hiện riêng, 2.000 lượt cho mỗi cách. Khoảng percentile 95% mô tả bất định có điều kiện trên các mô hình và cohort hiện tại. Mỗi cách giữ một loại phụ thuộc, nên không thay thế hiệu chỉnh cụm hai chiều. Tháng 10 là development validation đã được quan sát và dùng lặp lại. Ngưỡng tải trong phân tích được đặt trước lượt chạy notebook, dùng để mô tả kết quả, không làm đầu vào dự báo.

Kết quả cần có gồm bảng tính lại chỉ số, chênh lệch ghép cặp, CI, lỗi theo ngày/giờ/nhóm tải, hình và ZIP. Chỉ số TEST được dành cho bước sau khi khóa phương án cuối.
''')
add('code', '''import importlib.util
import subprocess
import sys
for package in ['numpy', 'pandas', 'matplotlib', 'IPython']:
    if importlib.util.find_spec(package) is None:
        subprocess.check_call([sys.executable, '-m', 'pip', 'install', package])
''')
add('code', 'EXPECTED = ' + repr(manifest) + '\nEXPECTED_METRICS = ' + repr(expected_metrics) + '''
CONFIG = {
    'input_root': '/kaggle/input', 'prediction_root': '', 'output_root': '/kaggle/working',
    'batch_rows': 65536, 'bootstrap_replicates': 2000, 'seed': 42,
}
''')
add('code', '''from pathlib import Path
from datetime import datetime, timezone
import hashlib
import inspect
import json
import platform
import traceback
import zipfile
import numpy as np
import pandas as pd
import matplotlib.pyplot as plt
from IPython.display import display, Image, FileLink

out = Path(CONFIG['output_root']) / ('RENEWAL_V2_DIAGNOSTICS_' + datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%S_%fZ'))
out.mkdir(parents=True)

def dump(name, value):
    (out / name).write_text(json.dumps(value, ensure_ascii=False, indent=2, allow_nan=False) + '\\n', encoding='utf-8')

def sha(path):
    digest = hashlib.sha256()
    with path.open('rb') as stream:
        for block in iter(lambda: stream.read(8 * 1024**2), b''):
            digest.update(block)
    return digest.hexdigest()

def verify(condition, message):
    if not condition:
        raise ValueError(message)

def package(status, error=None):
    dump('summary.json', {'status': status, 'error': error, 'test_metrics_computed': False,
        'source_scope': 'October reused development validation', 'rows': EXPECTED['rows'],
        'bootstrap_replicates': CONFIG['bootstrap_replicates']})
    dump('config.json', CONFIG)
    dump('expected_predictions.json', EXPECTED)
    dump('environment.json', {'python': platform.python_version(), 'numpy': np.__version__, 'pandas': pd.__version__})
    sources = [inspect.getsource(globals()[name]) for name in ['verify', 'verify_predictions', 'aggregate_errors', 'paired_bootstrap'] if name in globals()]
    (out / 'executed_core_functions.py').write_text('\\n\\n'.join(sources), encoding='utf-8')
    files = [{'path': p.name, 'bytes': p.stat().st_size, 'sha256': sha(p)} for p in sorted(out.iterdir()) if p.is_file() and p.name != 'MANIFEST.json']
    dump('MANIFEST.json', {'files': files})
    archive = out.with_name(out.name + '_EVIDENCE.zip')
    with zipfile.ZipFile(archive, 'w', zipfile.ZIP_DEFLATED) as bundle:
        for path in out.iterdir():
            if path.is_file():
                bundle.write(path, out.name + '/' + path.name)
    display(FileLink(str(archive)))
    return archive

def stage(name, operation):
    print(name, flush=True)
    try:
        return operation()
    except Exception as error:
        (out / 'traceback.txt').write_text(traceback.format_exc(), encoding='utf-8')
        package('BLOCKED_V2_DIAGNOSTICS', repr(error))
        raise
''')
add('code', '''def verify_predictions():
    if CONFIG['prediction_root']:
        choices = [Path(CONFIG['prediction_root'])]
    else:
        choices = []
        for path in Path(CONFIG['input_root']).rglob('PREDICTION_MANIFEST.json'):
            marker = json.loads(path.read_text(encoding='utf-8'))
            if marker.get('key_sha256') == EXPECTED['key_sha256'] and marker.get('files') == EXPECTED['files']:
                choices.append(path.parent)
    verify(len(choices) == 1, 'Gắn DATA/predictions của đúng V2, hoặc đặt prediction_root nếu nhiều bản giống nhau')
    root = choices[0]
    for record in EXPECTED['files']:
        path = root / record['path']
        verify(path.stat().st_size == record['bytes'] and sha(path) == record['sha256'], 'Prediction file differs ' + path.name)
    prediction = np.load(root / 'predictions.npy', mmap_mode='r')
    keys = np.load(root / 'keys.npy', mmap_mode='r')
    target = np.load(root / 'target.npy', mmap_mode='r')
    verify(prediction.shape == (EXPECTED['rows'], len(EXPECTED['models'])), 'Unexpected prediction shape')
    verify(keys.dtype == np.dtype('uint64') and target.dtype == np.dtype('float64') and prediction.dtype == np.dtype('float32'), 'Unexpected saved dtypes')
    verify(keys.shape == target.shape == (EXPECTED['rows'],), 'Unexpected key or label shape')
    verify(len(np.unique(keys)) == len(keys) and hashlib.sha256(keys.astype('<u8', copy=False).tobytes()).hexdigest() == EXPECTED['key_sha256'], 'Repeated or mismatched keys')
    return prediction, keys, target

prediction, keys, target = stage('Kiểm hash và khóa dự báo', verify_predictions)
display(pd.DataFrame(prediction[:8], columns=EXPECTED['models']))
''')
add('code', '''def aggregate_errors():
    meter_values, meter_codes = np.unique(keys >> np.uint64(32), return_inverse=True)
    ticks = (keys & np.uint64(0xffffffff)).astype('int64')
    days, day_codes = np.unique(ticks // 86400, return_inverse=True)
    width = len(EXPECTED['models'])
    groups = {'meter': (meter_codes, len(meter_values)), 'day': (day_codes, len(days)),
              'hour': ((ticks % 86400) // 3600, 24)}
    totals = {name: {'count': np.bincount(code, minlength=size), 'abs': np.zeros((size, width)),
                     'sq': np.zeros((size, width)), 'signed': np.zeros((size, width))}
              for name, (code, size) in groups.items()}
    load = {'count': np.zeros(4, dtype='int64'), 'abs': np.zeros((4, width)), 'sq': np.zeros((4, width)), 'signed': np.zeros((4, width))}
    target_sum = 0.0
    for lo in range(0, len(keys), CONFIG['batch_rows']):
        ids = slice(lo, min(lo + CONFIG['batch_rows'], len(keys)))
        y = target[ids]
        values = prediction[ids]
        verify(np.isfinite(y).all() and (y >= 0).all() and np.isfinite(values).all() and (values >= 0).all(), 'Invalid saved forecast or label')
        error = values.astype('float64') - y[:, None]
        matrices = {'abs': np.abs(error), 'sq': np.square(error), 'signed': error}
        target_sum += float(y.sum())
        load_code = np.select([y == 0, y <= 0.1, y <= 0.5], [0, 1, 2], default=3)
        load['count'] += np.bincount(load_code, minlength=4)
        for name, (codes, size) in groups.items():
            for stat, matrix in matrices.items():
                for column in range(width):
                    totals[name][stat][:, column] += np.bincount(codes[ids], weights=matrix[:, column], minlength=size)
        for stat, matrix in matrices.items():
            for column in range(width):
                load[stat][:, column] += np.bincount(load_code, weights=matrix[:, column], minlength=4)
    totals['observed_load'] = load
    records = []
    meter = totals['meter']
    for column, name in enumerate(EXPECTED['models']):
        absolute = meter['abs'][:, column].sum()
        records.append({'model': name, 'rows': len(keys), 'MAE_kwh': float(absolute / len(keys)),
            'RMSE_kwh': float(np.sqrt(meter['sq'][:, column].sum() / len(keys))),
            'WAPE_pct': float(100 * absolute / target_sum) if target_sum else None,
            'macro_meter_MAE_kwh': float((meter['abs'][:, column] / meter['count']).mean()),
            'bias_kwh': float(meter['signed'][:, column].sum() / len(keys))})
    labels = {'meter': [f'MAC{code:06d}' for code in meter_values],
              'day': [str(np.datetime64(int(day), 'D')) for day in days], 'hour': list(range(24)),
              'observed_load': ['0 kWh', '(0, 0.1] kWh', '(0.1, 0.5] kWh', '>0.5 kWh']}
    for name, data in totals.items():
        group_rows = []
        for index in np.flatnonzero(data['count']):
            for column, model in enumerate(EXPECTED['models']):
                group_rows.append({'group': labels[name][index], 'model': model, 'rows': int(data['count'][index]),
                    'MAE_kwh': float(data['abs'][index, column] / data['count'][index]),
                    'RMSE_kwh': float(np.sqrt(data['sq'][index, column] / data['count'][index])),
                    'bias_kwh': float(data['signed'][index, column] / data['count'][index])})
        pd.DataFrame(group_rows).to_csv(out / ('errors_by_' + name + '.csv'), index=False)
    return records, totals

metrics, totals = stage('Tính lại chỉ số và phân tích nhóm', aggregate_errors)
for actual, expected in zip(metrics, EXPECTED_METRICS):
    verify(actual['model'] == expected['model'], 'Changed model order')
    for name in ['MAE_kwh', 'RMSE_kwh', 'WAPE_pct', 'macro_meter_MAE_kwh', 'bias_kwh']:
        verify(np.isclose(actual[name], float(expected[name]), rtol=1e-10, atol=1e-12), 'Saved metric differs from row replay ' + name)
pd.DataFrame(metrics).to_csv(out / 'replayed_metrics.csv', index=False)
display(pd.DataFrame(metrics))
''')
add('code', '''def paired_bootstrap():
    verify(CONFIG['bootstrap_replicates'] == 2000 and CONFIG['seed'] == 42, 'Keep prescribed bootstrap settings')
    records = []
    proposed = len(EXPECTED['models']) - 1
    for scope in ['meter', 'day']:
        cluster = totals[scope]
        rng = np.random.default_rng(CONFIG['seed'])
        size = len(cluster['count'])
        verify(size >= 2, 'Too few bootstrap clusters')
        draws = []
        for lo in range(0, CONFIG['bootstrap_replicates'], 64):
            count = min(64, CONFIG['bootstrap_replicates'] - lo)
            weights = rng.multinomial(size, np.full(size, 1 / size), size=count)
            mae = (weights @ cluster['abs']) / (weights @ cluster['count'])[:, None]
            draws.append(mae)
        draws = np.concatenate(draws)
        for reference in [1, 3, 4]:
            delta = draws[:, proposed] - draws[:, reference]
            gain = 100 * (1 - draws[:, proposed] / draws[:, reference])
            lo, hi = np.quantile(delta, [0.025, 0.975])
            gain_lo, gain_hi = np.quantile(gain, [0.025, 0.975])
            better = cluster['abs'][:, proposed] < cluster['abs'][:, reference]
            records.append({'cluster': scope, 'clusters': size, 'reference': EXPECTED['models'][reference],
                'delta_MAE_kwh': metrics[proposed]['MAE_kwh'] - metrics[reference]['MAE_kwh'],
                'CI95_delta_lower_kwh': float(lo), 'CI95_delta_upper_kwh': float(hi),
                'relative_gain_pct': 100 * (1 - metrics[proposed]['MAE_kwh'] / metrics[reference]['MAE_kwh']),
                'CI95_gain_lower_pct': float(gain_lo), 'CI95_gain_upper_pct': float(gain_hi),
                'fraction_clusters_improved_pct': float(100 * better.mean())})
    return pd.DataFrame(records)

intervals = stage('Bootstrap ghép cặp theo công tơ và ngày', paired_bootstrap)
intervals.to_csv(out / 'paired_intervals.csv', index=False)
dump('interpretation_limits.json', {
    'conditional': 'Fixed fitted models and this October validation cohort. Training, architecture search and selection uncertainty excluded.',
    'dependence': 'Meter clusters and source-calendar day clusters are separate sensitivity analyses; neither is a joint two-way correction.',
    'multiple_comparisons': 'Percentile intervals are unadjusted. No confirmatory p-values.',
    'time': 'Hour/day labels follow inherited source-coordinate timestamps; timezone and interval endpoints remain conditional.',
    'load_strata': 'Defined by observed targets for error description only. Not deployment-routing covariates.'})
display(intervals)
''')
add('code', '''fig, axes = plt.subplots(1, 2, figsize=(13, 4.5), layout='constrained')
for axis, cluster in zip(axes, ['meter', 'day']):
    frame = intervals[intervals.cluster == cluster].reset_index(drop=True)
    for i, row in frame.iterrows():
        axis.plot([row.CI95_delta_lower_kwh, row.CI95_delta_upper_kwh], [i, i], color='steelblue', linewidth=3)
        axis.scatter([row.delta_MAE_kwh], [i], color='black', zorder=3)
    axis.axvline(0, color='grey', linestyle='--')
    axis.set_yticks(range(len(frame)), frame.reference)
    axis.set_xlabel('MAE(V2) − MAE(đối chứng), kWh')
    axis.set_title('Bootstrap theo ' + ('công tơ' if cluster == 'meter' else 'ngày'))
fig.suptitle('Khoảng ghép cặp 95% có điều kiện trên validation phát triển')
fig.savefig(out / 'figure_01_paired_intervals.png', dpi=140)
plt.close(fig)

fig, axes = plt.subplots(1, 2, figsize=(13, 4.5), layout='constrained')
for axis, group in zip(axes, ['day', 'hour']):
    frame = pd.read_csv(out / ('errors_by_' + group + '.csv'))
    for model in ['LSTM gốc', 'Trung bình đều', 'YOUR MODEL V2']:
        subset = frame[frame.model == model]
        axis.plot(range(len(subset)), subset.MAE_kwh, label=model)
    axis.set_xlabel('Ngày theo thứ tự nguồn' if group == 'day' else 'Giờ theo nhãn nguồn')
    axis.set_ylabel('MAE (kWh)')
    axis.legend()
fig.savefig(out / 'figure_02_time_errors.png', dpi=140)
plt.close(fig)
for path in sorted(out.glob('figure_*.png')):
    display(Image(filename=str(path)))
display(pd.read_csv(out / 'errors_by_observed_load.csv'))
RESULT_ZIP = package('PASS_V2_DIAGNOSTICS')
''')

notebook = {'cells': cells, 'nbformat': 4, 'nbformat_minor': 5,
            'metadata': {'kernelspec': {'display_name': 'Python 3', 'language': 'python', 'name': 'python3'},
                         'language_info': {'name': 'python'}, 'stage': 'CONDITIONAL_DEVELOPMENT_DIAGNOSTICS'}}
path = ROOT / '09_your_model_v2_paired_diagnostics_cpu.ipynb'
path.write_text(json.dumps(notebook, ensure_ascii=False, indent=2) + '\n', encoding='utf-8')
print(path, path.stat().st_size)
