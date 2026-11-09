"""Package the fixed model roster and build the final native Kaggle notebook."""

import ast
import csv
import io
import zipfile

from build_hybrid_notebook import ROOT, digest, read, serialized


RESULTS = ROOT / 'results'
BASELINES = RESULTS / '07_baselines_20261106'
DEVELOPMENT = RESULTS / '08_development_20261106'
ATTENTION = RESULTS / '09_your_model_20261107'
HYBRID = RESULTS / '09_v2_hybrid_20261107'
FEATURES = RESULTS / '04_features_20261105'
ARCHIVE = 'RENEWAL_FINAL_TEST_CODE_CONFIG.zip'
RESOURCE_MANIFEST = '10_resource_manifest.json'


def package_inputs():
    plan_hybrid = read(HYBRID / 'search_contract.json')
    gate_freeze = read(HYBRID / 'gate_freeze.json')
    baseline_selection = read(BASELINES / 'baseline_selection.json')
    candidate_selection = read(DEVELOPMENT / 'candidate_selection.json')['selected']
    ridge = baseline_selection['selected_Ridge']['candidate']
    linear = baseline_selection['selected_LinearL1']['candidate']
    mlp = candidate_selection['MLP']['candidate']
    lstm = candidate_selection['LSTM']['candidate']
    tree = candidate_selection['LightGBM']['candidate']

    def artifact(directory, filename):
        name = 'models/' + filename
        record = next(row for row in read(directory / 'model_freeze.json')['files'] if row['path'] == name)
        return directory / name, record['sha256']

    sources = {name: (HYBRID / 'code_config' / path, gate_freeze['expert_checkpoint_hashes'][name])
               for name, path in plan_hybrid['experts'].items()}
    sources.update(gate=(HYBRID / 'forecast_gate.pt', gate_freeze['checkpoint_sha256']),
                   ridge=artifact(BASELINES / 'autumn', ridge + '.npz'),
                   linear=artifact(BASELINES / 'autumn', linear + '.pt'),
                   mlp=artifact(DEVELOPMENT / 'MLP_autumn', mlp + '.pt'))
    # Confirm that the three packaged experts are the accepted selected checkpoints.
    assert sources['original'][1] == artifact(DEVELOPMENT / 'LSTM_autumn', lstm + '.pt')[1]
    assert sources['tree'][1] == artifact(DEVELOPMENT / 'LightGBM_autumn', tree + '.txt')[1]
    assert sources['attention'][1] == artifact(ATTENTION, 'ResidualLSTM_GatedAttention_H64_A16_lr0.001.pt')[1]
    payload, files = {}, {}
    for name, (source, expected) in sources.items():
        path = 'checkpoints/' + source.name
        value = source.read_bytes()
        assert digest(value) == expected, name
        payload[path] = value
        files[name] = {'path': path, 'sha256': expected, 'bytes': len(value)}
    hybrid_load_plan = {'experts': {name: files[name]['path'] for name in ('original', 'attention', 'tree')},
                        'tree_iterations': plan_hybrid['tree_iterations']}

    with (FEATURES / 'common_keys_by_split.csv').open(encoding='utf-8-sig', newline='') as stream:
        split_rows = list(csv.DictReader(stream))
    test = next(row for row in split_rows if row['fold'] == 'final' and row['role'] == 'TEST')
    key_manifest = read(FEATURES / 'keys_final_TEST.json')
    assert int(test['rows']) == key_manifest['rows'] == 27697598
    assert test['key_manifest_sha256'] == key_manifest['key_manifest_sha256']
    pins = read(ROOT / '08_input_contract.json')

    final_source = (ROOT / 'final_test.py').read_text(encoding='utf-8')
    model_names = {}
    for node in ast.parse(final_source).body:
        if isinstance(node, ast.Assign) and node.targets[0].id in ('NAIVE', 'MODEL_NAMES'):
            exec(compile(ast.Module(body=[node], type_ignores=[]), 'model_roster', 'exec'), model_names)

    plan = {'id': 'RENEWAL_FINAL_TEMPORAL_TEST', 'prepared_before_test_scoring': True,
            'primary_metric': 'micro MAE kWh', 'additional_metrics': ['RMSE kWh', 'WAPE percent', 'macro meter MAE kWh', 'bias kWh'],
            'primary_pairs': [['Phối hợp thích nghi LSTM–LightGBM', 'LSTM gốc'],
                              ['Phối hợp thích nghi LSTM–LightGBM', 'Trung bình đều']],
            'model_order': list(model_names['MODEL_NAMES']), 'model_files': files,
            'test': {'start': test['start'], 'end': test['end'], 'rows': int(test['rows']),
                     'NB04_key_manifest_sha256': test['key_manifest_sha256']},
            'month_edges': ['2013-11-01', '2013-12-01', '2014-01-01', '2014-02-01', '2014-03-01'],
            'cohort': 'Full NB04 common336 eligible keys, 27,697,598 rows; no downsampling.',
            'actual_base_train': {'exclusive_end': '2013-09-01', 'sampled_windows_per_fitted_model': 5000000, 'seed': 42},
            'actual_base_validation_stop': {'start': '2013-09-01', 'end': '2013-10-01', 'sampled_windows': 1000000},
            'validation_select': {'start': '2013-10-01', 'end': '2013-11-01', 'windows': 7380990},
            'gate_calibration': {'fit_start': '2013-09-01', 'fit_end': '2013-09-22', 'fit_rows': gate_freeze['fit_rows'],
                                 'stop_end': '2013-10-01', 'stop_rows': gate_freeze['stop_rows'],
                                 'scope': 'September was also used to stop base model fits.'},
            'gate_best_epoch': gate_freeze['epoch_selected'], 'hybrid_plan': hybrid_load_plan,
            'prediction_definition': 'One-step rolling forecast at source-coordinate t; t-1 and earlier observed readings available.',
            'prediction_dtype': 'clipped nonnegative float32, scored against float64 actual values',
            'historical_London_exposure': True, 'source_clock_semantics_verified': False,
            'interpretation': 'Final temporal evaluation of the fixed renewal configurations; London was historically observed.',
            'source_protocol_sha256': digest((ROOT / 'protocol.json').read_bytes()),
            'feature_key_manifest_sha256': pins['feature_data_expected_fields']['key_manifest_sha256'],
            'test_score_selection_permitted': False,
            'validation_decision': read(HYBRID / 'validation_decision.json'),
            'observed_load_groups_kwh': ['zero', '(0, 0.1]', '(0.1, 0.5]', '>0.5'],
            'scoring_policy': 'All roster members, all common eligible keys, report all adverse results.'}
    for name in ['attention_lstm.py', 'candidate_development.py', 'hybrid_forecast.py', 'matched_baselines.py',
                 'pilot_runtime.py', 'pilot_feature_reference.py', 'real_window_loader.py', 'study_window_loader.py', 'time_data_audit.py']:
        payload[name] = (ROOT / name).read_bytes()
    payload['10_input_contract.json'] = serialized(pins)
    payload['test_protocol.json'] = serialized(plan)
    (ROOT / 'test_protocol.json').write_bytes(payload['test_protocol.json'])
    refs = {'data_ledger.json': RESULTS / '01_source_20261104/row_ledger.json',
            'key_coverage.csv': FEATURES / 'common_keys_by_split.csv',
            'test_key_index.json': FEATURES / 'keys_final_TEST.json',
            'big_data_timing_summary.csv': RESULTS / '06_systems_20261104/timing_summary.csv',
            'big_data_scope.json': RESULTS / '06_systems_20261104/independent_acceptance.json',
            'baseline_selection.json': BASELINES / 'baseline_selection.json',
            'candidate_selection.json': DEVELOPMENT / 'candidate_selection.json',
            'validation_three_fold_summary.csv': DEVELOPMENT / 'equal_fold_summary.csv',
            'validation_baselines_autumn.csv': BASELINES / 'autumn/validation_select_metrics.csv',
            'validation_proposed_autumn.csv': HYBRID / 'validation_metrics.csv'}
    for name, source in refs.items():
        payload['report_inputs/' + name] = source.read_bytes()

    selected = []
    for label, candidate, directory in [('Ridge', ridge, BASELINES / 'autumn'), ('Linear L1', linear, BASELINES / 'autumn'),
                                         ('LightGBM', tree, DEVELOPMENT / 'LightGBM_autumn'),
                                         ('LSTM gốc', lstm, DEVELOPMENT / 'LSTM_autumn'), ('MLP', mlp, DEVELOPMENT / 'MLP_autumn'),
                                         ('LSTM attention', 'ResidualLSTM_GatedAttention_H64_A16_lr0.001', ATTENTION)]:
        ledger = directory / 'trial_ledger.json'
        entries = read(ledger) if ledger.is_file() else read(directory / 'model_freeze.json')['models']
        entry = next(row for row in entries if row['id'] == candidate)
        steps_executed = entry.get('steps_executed')
        if label == 'Linear L1':
            with (directory / 'linear_l1_epochs.csv').open(encoding='utf-8-sig', newline='') as source:
                steps_executed = sum(row['candidate'] == candidate for row in csv.DictReader(source))
        selected.append({'model': label, 'configuration': candidate,
                         'best_step': entry.get('best_step', entry.get('best_epoch')),
                         'steps_executed': steps_executed, 'fit_seconds': entry['fit_seconds'],
                         'fit_rows': 5000000, 'fit_seconds_scope': 'Original autumn fit as recorded'})
    selected.append({'model': plan['model_order'][-1], 'configuration': '276 gate parameters, three frozen experts',
                     'best_step': gate_freeze['epoch_selected'], 'steps_executed': gate_freeze['epochs_executed'],
                     'fit_seconds': gate_freeze['gate_fit_seconds_including_calibration_stop'],
                     'fit_rows': gate_freeze['fit_rows'], 'fit_seconds_scope': 'Incremental gate fit only'})
    stream = io.StringIO(newline='')
    writer = csv.DictWriter(stream, fieldnames=list(selected[0]))
    writer.writeheader()
    writer.writerows(selected)
    payload['report_inputs/model_configurations.csv'] = stream.getvalue().encode('utf-8-sig')

    resource = {'id': plan['id'], 'files': [{'path': name, 'bytes': len(value), 'sha256': digest(value)}
                                           for name, value in sorted(payload.items())]}
    payload[RESOURCE_MANIFEST] = serialized(resource)
    with zipfile.ZipFile(ROOT / ARCHIVE, 'w', zipfile.ZIP_DEFLATED) as z:
        for name, value in sorted(payload.items()):
            z.writestr('final_test_resources/' + name, value)
    return digest(payload[RESOURCE_MANIFEST]), final_source


def main():
    manifest_hash, final_source = package_inputs()
    old = read(ROOT / '09_your_model_attention_lstm.ipynb')
    cells = []

    def add(kind, source):
        cell = {'cell_type': kind, 'id': f'final-{len(cells):02}', 'metadata': {}, 'source': source.strip().splitlines(True)}
        if kind == 'code':
            ast.parse(source)
            cell.update(execution_count=None, outputs=[])
        cells.append(cell)

    add('markdown', '''# NB10 — Đánh giá TEST và bảng kết quả cuối

Notebook nạp các mô hình autumn đã huấn luyện, ghi hồ sơ khóa rồi dự báo trên **27.697.598 khóa TEST hợp lệ**, từ 01/11/2013 đến trước 01/03/2014. Tập TRAIN thực dùng kết thúc trước 01/09/2013. Các mô hình thành phần dùng tháng 9 để dừng sớm, tầng phối hợp học trên một phần tháng 9 và chọn epoch trên phần còn lại. Tháng 10 là validation so sánh. London đã được khảo sát ở các phiên bản trước. Kết quả này là đánh giá cuối theo thời gian của giao thức nhánh làm mới.

### Chạy trên Kaggle

Gắn **NB01 DATA Silver**, **NB04 DATA common_features** và dataset tạo từ **RENEWAL_FINAL_TEST_CODE_CONFIG.zip**. Gói đã có bảy checkpoint/tệp tham số cần thiết và các bảng validation. Bật **GPU T4** để tăng tốc các mô hình neural. LightGBM chạy CPU. Có thể chọn CPU bằng `device='cpu'` với thời gian suy luận dài hơn.

Lượt chạy xử lý từng tháng, giữ dự báo, khóa và nhãn trong thư mục DATA, rồi giải phóng cache tạm của tháng đó. Dùng toàn bộ khóa đã xác định. Nếu hết tài nguyên, lưu thông tin lượt dở dang và giữ phạm vi đã khóa khi chạy lại.

Kết quả gồm bảng MAE/RMSE chung, sai số theo tháng/giờ/mức tải, hai hình, bảng chênh lệch so với LSTM gốc và trung bình đều, các bảng nguồn để viết báo cáo. Gửi ZIP EVIDENCE và giữ DATA của lượt hoàn tất.
''')
    add('code', ''.join(old['cells'][2]['source']))
    add('code', '''RESOURCE_ROOT = ""
CONFIG = {
    'input_root': '/kaggle/input', 'output_root': '/kaggle/working',
    'silver_root': '', 'feature_root': '', 'device': 'cuda',
    'seed': 42, 'cpu_threads': 4, 'arrow_batch_rows': 65536, 'eval_batch_rows': 8192,
    'history_write_rows': 2048, 'parity_windows': 1024, 'minimum_free_gib': 4,
    'wall_limit_seconds': 32400,
}
''')
    bootstrap = ''.join(old['cells'][5]['source']).split('PINS = json.loads')[0]
    bootstrap = '\n'.join(f'EXPECTED_RESOURCE_MANIFEST_SHA256 = {manifest_hash!r}' if line.startswith('EXPECTED_RESOURCE_MANIFEST_SHA256 =') else line
                          for line in bootstrap.splitlines())
    bootstrap = bootstrap.replace('09_your_model_resource_manifest.json', RESOURCE_MANIFEST).replace('RENEWAL_YOUR_MODEL_CODE_CONFIG.zip', ARCHIVE)
    bootstrap = bootstrap.replace('your_model_resources/', 'final_test_resources/').replace('your_model_code_config', 'final_test_code_config')
    bootstrap = bootstrap.replace('from candidate_development_results import figures, show', '')
    add('code', bootstrap + '''
PINS = json.loads((resource_root / '10_input_contract.json').read_text(encoding='utf-8'))
PLAN = json.loads((resource_root / 'test_protocol.json').read_text(encoding='utf-8'))
os.environ['CUBLAS_WORKSPACE_CONFIG'] = ':4096:8'
from threadpoolctl import threadpool_limits
from IPython.display import display, FileLink, Image
''')

    add('markdown', '## Nạp mô hình đã chọn và sinh dự báo cùng khóa')
    definitions, processing = final_source.split('\ndef month_census(', 1)
    add('code', definitions)
    add('markdown', '## Xử lý theo tháng và tổng hợp sai số')
    add('code', 'def month_census(' + processing)

    add('markdown', '## Ghi cấu hình rồi thực thi đánh giá')
    add('code', '''run_id = 'RENEWAL_FINAL_TEST_' + datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%S_%fZ')
out = Path(CONFIG['output_root']) / run_id
data = out.with_name(run_id + '_DATA')
out.mkdir(parents=True)
data.mkdir()
started = time.perf_counter()
deadline = started + CONFIG['wall_limit_seconds']

def package(summary):
    import textwrap
    summary['elapsed_seconds_before_packaging'] = time.perf_counter() - started
    summary['data_directory'] = str(data)
    dump(out / 'summary.json', summary)
    dump(out / 'config.json', CONFIG)
    functions = [load_frozen_models, predict_batch, month_census, prepare_month, empty_totals, accumulate,
                 metric_rows, evaluate_month, evaluate_test, render_results]
    source = '\\n\\n'.join(textwrap.dedent(inspect.getsource(fn)) for fn in functions)
    (out / 'executed_core_functions.py').write_text(source, encoding='utf-8')
    for record in resource_manifest['files']:
        target = out / 'code_config' / record['path']
        target.parent.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(resource_root / record['path'], target)
    shutil.copyfile(resource_root / '10_resource_manifest.json', out / 'code_config/10_resource_manifest.json')
    files = [{'path': path.relative_to(out).as_posix(), 'bytes': path.stat().st_size, 'sha256': sha(path)}
             for path in sorted(out.rglob('*')) if path.is_file() and path.name != 'MANIFEST.json']
    dump(out / 'MANIFEST.json', {'files': files})
    archive = out.with_name(run_id + '_EVIDENCE.zip')
    with zipfile.ZipFile(archive, 'w', zipfile.ZIP_DEFLATED) as z:
        for path in sorted(out.rglob('*')):
            if path.is_file():
                z.write(path, run_id + '/' + path.relative_to(out).as_posix())
    display(FileLink(str(archive)))
    return archive

stage_name = 'configure and freeze'
try:
    check(CONFIG['device'] in ('cpu', 'cuda'), 'Choose cpu or cuda')
    device = 'cuda:0' if CONFIG['device'] == 'cuda' else 'cpu'
    check(device == 'cpu' or torch.cuda.is_available(), 'Bật GPU T4 hoặc đặt device=cpu')
    torch.set_num_threads(CONFIG['cpu_threads'])
    torch.use_deterministic_algorithms(True)
    thread_limits = threadpool_limits(limits=CONFIG['cpu_threads'])
    check(list(MODEL_NAMES) == PLAN['model_order'], 'Changed frozen comparison roster')
    check(PLAN['feature_key_manifest_sha256'] == PINS['feature_data_expected_fields']['key_manifest_sha256'], 'Feature pin differs')
    check(PLAN['month_edges'][0] == PLAN['test']['start'] and PLAN['month_edges'][-1] == PLAN['test']['end'], 'TEST month edges differ')
    for rec in PLAN['model_files'].values():
        check(sha(resource_root / rec['path']) == rec['sha256'], 'Checkpoint hash differs')
    models = load_frozen_models(resource_root, PLAN, device)
    dump(out / 'pre_test_freeze.json', {'state': 'FROZEN_BEFORE_TEST', 'utc': datetime.now(timezone.utc).isoformat(),
         'plan': PLAN, 'resource_manifest_sha256': EXPECTED_RESOURCE_MANIFEST_SHA256,
         'locked_protocol_file_sha256': sha(resource_root / 'test_protocol.json'), 'device': device})
    environment = hardware()
    environment['device_used'] = device
    dump(out / 'hardware.json', environment)
    display(pd.read_csv(resource_root / 'report_inputs/model_configurations.csv'))
    stage_name = 'verify Silver and common features'
    source, feature = inputs(CONFIG, PINS, out)
    stage_name = 'score the complete frozen TEST cohort'
    summary, monthly, comparison, meters = evaluate_test(source, feature, PINS, PLAN, models, CONFIG, out, data, device, deadline)
    stage_name = 'render final results'
    render_results(summary, monthly, out)
except Exception as error:
    (out / 'traceback.txt').write_text(traceback.format_exc(), encoding='utf-8')
    package({'status': 'BLOCKED_FINAL_TEST', 'stage': stage_name, 'error': repr(error), 'complete_test': False})
    raise

display(summary)
display(comparison)
for figure in sorted(out.glob('figure_*.png')):
    display(Image(filename=str(figure)))
RESULT_ZIP = package({'status': 'PASS_FINAL_TEMPORAL_TEST', 'complete_test': True,
                      'rows': PLAN['test']['rows'], 'meters': meters, 'models': len(MODEL_NAMES),
                      'test_metrics_computed': True, 'training_performed': False,
                      'frozen_protocol_sha256': sha(resource_root / 'test_protocol.json'),
                      'historical_London_exposure': True})
print('Giữ DATA và gửi ZIP EVIDENCE', RESULT_ZIP)
''')
    notebook = {'cells': cells, 'nbformat': 4, 'nbformat_minor': 5,
                'metadata': {'kernelspec': {'display_name': 'Python 3', 'language': 'python', 'name': 'python3'},
                             'language_info': {'name': 'python'}, 'stage': 'FROZEN_FINAL_TEST_AND_REPORT_RESULTS'}}
    path = ROOT / '10_final_test_and_report_results.ipynb'
    path.write_bytes(serialized(notebook))
    assert path.stat().st_size < 1_000_000
    print(path, path.stat().st_size, (ROOT / ARCHIVE).stat().st_size)


if __name__ == '__main__':
    main()
