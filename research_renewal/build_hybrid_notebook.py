"""Build the native Kaggle notebook and its pinned three-expert bundle."""

import ast
import csv
import hashlib
import json
import zipfile
from pathlib import Path


ROOT = Path(__file__).resolve().parent
NB09 = ROOT / 'results/09_your_model_20261107'
TREE = ROOT / 'results/08_development_20261106/LightGBM_autumn'


def read(path):
    return json.loads(path.read_text(encoding='utf-8'))


def digest(data):
    return hashlib.sha256(data).hexdigest()


def serialized(data):
    return (json.dumps(data, ensure_ascii=False, indent=2, allow_nan=False) + '\n').encode()


def metric_rows(path):
    with path.open(encoding='utf-8-sig', newline='') as stream:
        return {row['candidate']: row for row in csv.DictReader(stream)}


def reference(label, row):
    return {'model': label, 'MAE_kwh': float(row['micro_MAE_kwh']), 'RMSE_kwh': float(row['RMSE_kwh'])}


def main():
    freeze = read(NB09 / 'model_freeze.json')
    selected_tree = next(row for row in read(TREE / 'trial_ledger.json') if row['num_leaves'] == 127)
    model_paths = {'original': NB09 / 'models/Baseline_autumn_LSTM.pt',
                   'attention': NB09 / 'models/ResidualLSTM_GatedAttention_H64_A16_lr0.001.pt',
                   'tree': TREE / 'models/LightGBM_L1_L127.txt'}
    expected = {r['path']: r['sha256'] for r in freeze['files']}
    expected.update({f"models/{model_paths['tree'].name}": next(r['sha256'] for r in read(TREE / 'model_freeze.json')['files']
                                                              if r['path'] == f"models/{model_paths['tree'].name}")})
    expert_files = {kind: f'experts/{path.name}' for kind, path in model_paths.items()}
    payload = {expert_files[kind]: path.read_bytes() for kind, path in model_paths.items()}
    expert_hashes = {kind: digest(payload[name]) for kind, name in expert_files.items()}
    assert all(expert_hashes[kind] == expected[f'models/{path.name}'] for kind, path in model_paths.items())
    nb09_rows = metric_rows(NB09 / 'validation_select_metrics.csv')
    tree_rows = metric_rows(TREE / 'validation_select_metrics.csv')
    plan = {
        'id': 'RENEWAL_YOUR_MODEL_V2_ADAPTIVE_ENSEMBLE', 'fold': 'autumn',
        'experts': expert_files, 'expert_checkpoint_hashes': expert_hashes,
        'tree_iterations': selected_tree['best_step'], 'seed': 42, 'stop_rows': 1000000,
        'calibration_start': '2013-09-01', 'calibration_boundary': '2013-09-22', 'calibration_end': '2013-10-01',
        'gate_batch_rows': 4096, 'gate_max_epochs': 20, 'gate_patience': 4, 'learning_rate': 0.003,
        'min_relative_MAE_gain_pct': 1.0, 'replay_abs_tolerance_kwh': 0.000002,
        'reference_validation_metrics': [reference('Persistence', nb09_rows['Persistence']),
                                         reference('LSTM gốc', nb09_rows['ResidualLSTM_H64_lr0.001']),
                                         reference('YOUR MODEL NB09', nb09_rows['ResidualLSTM_GatedAttention_H64_A16_lr0.001']),
                                         reference('LightGBM 127 lá', tree_rows['LightGBM_L1_L127'])],
        'calibration_cache': read(NB09 / 'VALIDATION_STOP/CACHE_COMPLETE.json'),
        'goal': 'At least 1% lower MAE than the lowest-MAE same-row comparator including the equal blend; RMSE no higher than original LSTM.',
        'scope': 'Development iteration designed after NB09. Experts selected using previously observed validation, including September early stopping. The gate fits first 21 days and stops on the remainder of September; October is reused development validation and is scored after gate freeze. No TEST metrics.',
        'inference_cost': 'Uses three frozen experts; fit cost of the gate is incremental only.',
    }
    helpers = ['attention_lstm.py', 'candidate_development.py', 'pilot_runtime.py', 'pilot_feature_reference.py',
               'real_window_loader.py', 'study_window_loader.py', 'time_data_audit.py']
    for name in helpers:
        payload[name] = (ROOT / name).read_bytes()
    payload['09v2_input_contract.json'] = (ROOT / '08_input_contract.json').read_bytes()
    payload['09v2_plan.json'] = serialized(plan)
    manifest_name = '09v2_resource_manifest.json'
    manifest = {'id': plan['id'], 'files': [{'path': name, 'bytes': len(data), 'sha256': digest(data)}
                                          for name, data in sorted(payload.items())]}
    payload[manifest_name] = serialized(manifest)
    resource_hash = digest(payload[manifest_name])
    archive_name = 'RENEWAL_YOUR_MODEL_V2_CODE_CONFIG.zip'
    with zipfile.ZipFile(ROOT / archive_name, 'w', zipfile.ZIP_DEFLATED) as archive:
        for name, data in sorted(payload.items()):
            archive.writestr('your_model_v2_resources/' + name, data)

    old = read(ROOT / '09_your_model_attention_lstm.ipynb')
    old_code = lambda index: ''.join(old['cells'][index]['source'])
    cells = []

    def add(kind, source):
        cell = {'cell_type': kind, 'id': f'hybrid-{len(cells):02}', 'metadata': {}, 'source': source.strip().splitlines(True)}
        if kind == 'code':
            ast.parse(source)
            cell.update(execution_count=None, outputs=[])
        cells.append(cell)

    add('markdown', '''# NB09 V2 — Phối hợp thích nghi LSTM và LightGBM

LSTM gốc có MAE thấp nhất trong ba mô hình thành phần trên validation autumn. LightGBM 127 lá có RMSE thấp hơn hai LSTM. Mô hình V2 kiểm tra liệu dự báo của các thành phần có bổ sung cho nhau khi trọng số thay đổi theo tải gần đây, độ biến động và giờ dự báo. Trung bình đều của ba dự báo là đối chứng trực tiếp.

Tầng phối hợp nhận ba dự báo, chín biến bối cảnh có sẵn tại thời điểm dự báo, rồi học trọng số softmax và một hiệu chỉnh kWh có giới hạn. Đầu ra khởi tạo bằng trung bình đều. Ba checkpoint đã huấn luyện được nạp từ gói mã và giữ cố định.

| Pha | Dữ liệu và vai trò |
|---|---|
| Fit tầng phối hợp | Các khóa đã lấy mẫu tháng 9/2013, ngày 01–21 |
| Chọn epoch | Các khóa cùng mẫu, ngày 22–30/09 |
| So sánh | Toàn bộ 7.380.990 khóa tháng 10/2013, cùng các mô hình đối chứng |

Các mô hình thành phần đã dùng tháng 9 để dừng sớm. Tháng 10 là validation phát triển được sử dụng lại sau NB09. Chỉ số TEST được dành cho giai đoạn sau khi khóa phương án cuối.

**Mốc phát triển**. Giảm MAE ít nhất 1% so với đối chứng có MAE thấp nhất trong bảng, kể cả trung bình đều. RMSE đồng thời phải bằng hoặc thấp hơn LSTM gốc. Đây là ngưỡng thực hành của dự án. Kết quả trên tháng 10 sẽ được ghi đầy đủ dù có đạt ngưỡng hay không.

**Chạy trên Kaggle**. Bật T4, gắn NB01 DATA Silver, NB04 DATA common_features và dataset tạo từ `RENEWAL_YOUR_MODEL_V2_CODE_CONFIG.zip`. Checkpoint NB08/NB09 đã có trong gói. Cache SELECT đúng hash từ lần trước là tùy chọn. Giữ thư mục DATA và gửi ZIP EVIDENCE sau lượt chạy.
''')
    add('code', old_code(2))
    add('code', '''RESOURCE_ROOT = ""
CONFIG = {
    "fold": "autumn", "family": "HYBRID", "device": "cuda",
    "input_root": "/kaggle/input", "output_root": "/kaggle/working",
    "silver_root": "", "feature_root": "", "score_cache_root": "",
    "train_rows": 0, "stop_rows": 1000000, "seed": 42,
    "cpu_threads": 4, "eval_batch_rows": 8192, "arrow_batch_rows": 65536,
    "history_write_rows": 2048, "parity_windows": 1024, "minimum_free_gib": 8,
    "wall_limit_seconds": 32400,
}
''')
    bootstrap = old_code(5).split('PINS = json.loads')[0]
    bootstrap = '\n'.join(f'EXPECTED_RESOURCE_MANIFEST_SHA256 = {resource_hash!r}' if line.startswith('EXPECTED_RESOURCE_MANIFEST_SHA256 =') else line
                          for line in bootstrap.splitlines())
    bootstrap = bootstrap.replace('09_your_model_resource_manifest.json', manifest_name).replace('RENEWAL_YOUR_MODEL_CODE_CONFIG.zip', archive_name)
    bootstrap = bootstrap.replace('your_model_resources/', 'your_model_v2_resources/').replace('your_model_code_config', 'your_model_v2_code_config')
    bootstrap = bootstrap.replace('from candidate_development_results import figures, show', 'from candidate_development import score_cache')
    add('code', bootstrap + '''
PINS = json.loads((resource_root / "09v2_input_contract.json").read_text(encoding="utf-8"))
SEARCH = json.loads((resource_root / "09v2_plan.json").read_text(encoding="utf-8"))
os.environ["CUBLAS_WORKSPACE_CONFIG"] = ":4096:8"
import numpy as np
import pandas as pd
import torch
from threadpoolctl import threadpool_limits
from IPython.display import display, FileLink, Image
''')
    definitions = (ROOT / 'hybrid_forecast.py').read_text(encoding='utf-8')
    parts = definitions.split('\n\nclass ForecastGate', 1)
    add('code', parts[0])
    add('markdown', '## Tầng phối hợp và cách tính dự báo')
    add('code', 'class ForecastGate' + parts[1])
    lifecycle = old_code(8).split('def check_configuration():')[0]
    lifecycle = lifecycle.replace('global PACKAGED, RESULT', 'global PACKAGED, RESULT\n    import textwrap')
    lifecycle = lifecycle.replace('snapshots.append(inspect.getsource(globals()[name]))', 'snapshots.append(textwrap.dedent(inspect.getsource(globals()[name])))')
    lifecycle = lifecycle.replace('RENEWAL_YOUR_MODEL_', 'RENEWAL_YOUR_MODEL_V2_').replace('09_your_model_resource_manifest.json', manifest_name)
    lifecycle = lifecycle.replace('your_model_latest_result.json', 'your_model_v2_latest_result.json')
    lifecycle = '\n'.join('CORE_FUNCTION_NAMES = ["gate_init", "gate_forward", "context_inputs", "load_experts", "expert_predictions", "calibration_data", "fit_gate", "score_hybrid", "compare_validation", "render_validation"]'
                          if line.startswith('CORE_FUNCTION_NAMES =') else line for line in lifecycle.splitlines())
    lifecycle = 'gate_init = ForecastGate.__init__\ngate_forward = ForecastGate.forward\n' + lifecycle
    add('code', lifecycle + '''
def configure():
    check(CONFIG['fold'] == SEARCH['fold'] and CONFIG['seed'] == SEARCH['seed'], 'Fold or seed differs from plan')
    check(CONFIG['stop_rows'] == SEARCH['stop_rows'], 'Calibration sample size differs from plan')
    check(CONFIG['device'] in ('cpu', 'cuda'), 'Unsupported inference device')
    device = 'cuda:0' if CONFIG['device'] == 'cuda' else 'cpu'
    check(device == 'cpu' or torch.cuda.is_available(), 'Bật GPU T4 trong Kaggle')
    torch.set_num_threads(CONFIG['cpu_threads'])
    torch.use_deterministic_algorithms(True)
    environment = hardware()
    environment['device_used'] = device
    dump(out / 'hardware.json', environment)
    return device

thread_limits = threadpool_limits(limits=CONFIG['cpu_threads'])
device = stage('configuration', configure)
display(pd.DataFrame(SEARCH['reference_validation_metrics']))
''')
    add('markdown', '## Kiểm đầu vào, dự báo tháng 9 và học tầng phối hợp')
    add('code', '''def prepare_calibration():
    path = phase_cache(source, feature, PINS, CONFIG, 'VALIDATION_STOP', out, data)
    marker = json.loads((path / 'CACHE_COMPLETE.json').read_text(encoding='utf-8'))
    expected = SEARCH['calibration_cache']
    for field in ('rows', 'sample_key_sha256', 'source_interval'):
        check(marker[field] == expected[field], f'Calibration cache differs in {field}')
    for item in expected['files']:
        file = path / item['name']
        check(file.stat().st_size == item['bytes'] and sha(file) == item['sha256'], 'Calibration array hash differs')
    return path

source, feature = stage('verify_silver_and_features', lambda: inputs(CONFIG, PINS, out))
experts = stage('load_frozen_experts', lambda: load_experts(resource_root, SEARCH, device))
calibration_path = stage('build_matched_september_cache', prepare_calibration)
calibration_arrays = stage('open_september_cache', lambda: open_cache(calibration_path))
calibration = stage('predict_september', lambda: calibration_data(calibration_arrays, experts, SEARCH, CONFIG, device, deadline))
close_cache(calibration_arrays)
stage('release_owned_september_cache', lambda: release_owned(calibration_path, data))
gate = stage('fit_gate_and_freeze', lambda: fit_gate(calibration, SEARCH, out, device, deadline))
del calibration
display(pd.read_csv(out / 'gate_learning_curve.csv'))
display(pd.DataFrame([json.loads((out / 'gate_freeze.json').read_text(encoding='utf-8'))]).drop(columns='expert_checkpoint_hashes'))
''')
    add('markdown', '## Đánh giá tháng 10 và xuất bằng chứng')
    add('code', '''select_path = stage('prepare_matched_october', lambda: score_cache(source, feature, PINS, CONFIG, out, data))
select_arrays = stage('open_october_cache', lambda: open_cache(select_path))
rows, prediction_manifest = stage('score_october', lambda: score_hybrid(select_arrays, experts, gate, CONFIG, out, data, device, deadline))
close_cache(select_arrays)
expected_select = PINS['accepted07'][CONFIG['fold']]['score_cache_manifest']
comparison = stage('validate_replay_and_compare', lambda: compare_validation(rows, prediction_manifest, SEARCH, expected_select))
dump(out / 'validation_decision.json', comparison)
stage('render_validation_chart', lambda: render_validation(rows, out, expected_select['source_interval']))
display(pd.DataFrame(rows))
display(pd.DataFrame([comparison]))
preview = np.load(data / 'predictions' / 'predictions.npy', mmap_mode='r')[:8].copy()
display(pd.DataFrame(preview, columns=MODEL_NAMES))
display(Image(filename=str(out / 'figure_validation_mae_rmse.png')))
RESULT = save_evidence({'status': 'PASS_09V2_VALIDATION', 'rows': prediction_manifest['rows'],
    'gate_frozen_before_select': True, 'test_metrics_computed': False, 'decision': comparison,
    'data_directory': str(data)})
''')
    notebook = {**old, 'cells': cells}
    notebook['metadata'].update(stage='YOUR_MODEL_V2_DEVELOPMENT', method_scope=plan['scope'])
    output = ROOT / '09_your_model_v2_hybrid.ipynb'
    output.write_bytes(serialized(notebook))
    assert output.stat().st_size < 1_000_000
    print(output, output.stat().st_size, (ROOT / archive_name).stat().st_size)


if __name__ == '__main__':
    main()
