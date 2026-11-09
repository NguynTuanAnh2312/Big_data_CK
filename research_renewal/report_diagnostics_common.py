"""Bounded, hash-checked readers and visible outputs for renewal NB12--16."""
from pathlib import Path
from datetime import datetime, timezone
import hashlib
import importlib.metadata
import json
import os
import platform
import sys
import time
import traceback
import zipfile
from contextlib import contextmanager

import numpy as np
import pandas as pd
import matplotlib.pyplot as plt
from IPython.display import display, Image, FileLink


def digest(path):
    h = hashlib.sha256()
    with Path(path).open('rb') as stream:
        for block in iter(lambda: stream.read(8 * 1024**2), b''):
            h.update(block)
    return h.hexdigest()


def read_json(path):
    return json.loads(Path(path).read_text(encoding='utf-8-sig'))


def save_json(path, value):
    Path(path).write_text(json.dumps(value, ensure_ascii=False, indent=2, allow_nan=False), encoding='utf-8')


def require(condition, message):
    if not bool(condition):
        raise ValueError(message)


def safe_file(root, name):
    root = Path(root).resolve()
    path = (root / name).resolve()
    require(path.is_relative_to(root) and path != root, 'Unsafe relative path: ' + name)
    return path


def verify_files(root, records):
    for i, record in enumerate(records):
        path = safe_file(root, record['path'])
        require(path.is_file(), 'Missing payload: ' + str(path))
        require(path.stat().st_size == record['bytes'] and digest(path) == record['sha256'], 'Payload changed: ' + str(path))
        if (i + 1) % 64 == 0:
            print('Verified files', i + 1, '/', len(records), flush=True)


def find_one(root, filename, override='', predicate=None):
    paths = [Path(override) / filename] if override else list(Path(root).rglob(filename))
    choices = []
    for path in paths:
        if path.is_file() and (predicate is None or predicate(read_json(path))):
            choices.append(path.parent)
    require(len(choices) == 1, f'Need one {filename}; found {len(choices)}. Set explicit root. Candidates: {choices}')
    return choices[0]


def load_resources(config):
    expected = config['resource_manifest_sha256']
    candidates = []
    roots = [Path(config['resource_root'])] if config.get('resource_root') else [Path(config['input_root']), Path.cwd()]
    for root in roots:
        if root.exists():
            candidates.extend(p.parent for p in root.rglob('ANALYSIS_MANIFEST.json') if digest(p) == expected)
    candidates = sorted(set(p.resolve() for p in candidates))
    if not candidates:
        archives = sorted(set(p.resolve() for root in roots if root.exists()
                              for p in root.rglob('RENEWAL_12_16_ANALYSIS_INPUTS.zip')))
        for archive in archives:
            with zipfile.ZipFile(archive) as z:
                manifest = z.read('analysis_inputs/ANALYSIS_MANIFEST.json')
                if hashlib.sha256(manifest).hexdigest() != expected:
                    continue
                dest = Path(config['output_root']) / ('analysis_resources_' + expected[:12])
                dest.mkdir(parents=True, exist_ok=True)
                for member in z.infolist():
                    path = safe_file(dest, member.filename)
                    if member.is_dir():
                        path.mkdir(parents=True, exist_ok=True)
                    else:
                        path.parent.mkdir(parents=True, exist_ok=True)
                        with z.open(member) as src, path.open('wb') as dst:
                            import shutil
                            shutil.copyfileobj(src, dst)
                candidates.append(dest / 'analysis_inputs')
                break
    require(bool(candidates), 'Add RENEWAL_12_16_ANALYSIS_INPUTS.zip as Input (ZIP or extracted files).')
    # Multiple identical copies are equivalent because every member is pinned below.
    root = candidates[0]
    require(digest(root / 'ANALYSIS_MANIFEST.json') == expected, 'Resource manifest differs')
    manifest = read_json(root / 'ANALYSIS_MANIFEST.json')
    verify_files(root, manifest['files'])
    return root


class Evidence:
    def __init__(self, number, config):
        self.number, self.config = number, dict(config)
        stamp = datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%S_%fZ')
        self.out = Path(config['output_root']) / f'RENEWAL_{number}_{stamp}'
        self.out.mkdir(parents=True)
        self.started = time.perf_counter()
        self.limits = []
        self.checks = []
        self.completed_stages = []
        self.required_stages = []
        self.stage_times = []
        save_json(self.out / 'config.json', self.config)
        versions = {}
        for name in ['numpy', 'pandas', 'matplotlib', 'pyarrow', 'torch', 'lightgbm', 'threadpoolctl']:
            try:
                versions[name] = importlib.metadata.version(name)
            except importlib.metadata.PackageNotFoundError:
                versions[name] = 'not installed'
        save_json(self.out / 'environment.json', {'python': sys.version, 'platform': platform.platform(),
                  'cpu': platform.processor(), 'logical_cpus': os.cpu_count(), 'libraries': versions})
        try:
            import psutil
            save_json(self.out / 'hardware_memory.json', {'ram_bytes': psutil.virtual_memory().total,
                      'physical_cpus': psutil.cpu_count(logical=False), 'process_affinity': psutil.Process().cpu_affinity()})
        except (ImportError, AttributeError, OSError):
            pass

    def check(self, label, condition, detail=''):
        self.checks.append({'check': label, 'status': 'PASS' if bool(condition) else 'FAIL', 'detail': str(detail)})
        require(condition, label + ': ' + str(detail))

    def table(self, name, frame, preview=12):
        path = self.out / (name + '.csv')
        frame.to_csv(path, index=False, encoding='utf-8-sig')
        print(name, f'({len(frame):,} rows)')
        with pd.option_context('display.max_columns', None, 'display.max_rows', 60, 'display.max_colwidth', 100):
            display(frame if len(frame) <= 60 else frame.head(preview))
        if len(frame) > 60:
            print(f'Preview {preview} rows; complete table:')
        display(FileLink(str(path)))
        return frame

    def figure(self, name, figure):
        path = self.out / (name + '.png')
        figure.savefig(path, dpi=200, bbox_inches='tight', facecolor='white')
        plt.close(figure)
        display(Image(filename=str(path)))


def finish_evidence(e, error=None):
    missing = [x for x in e.required_stages if x not in e.completed_stages]
    if error is None and missing:
        error = 'Required notebook cells have not completed: ' + ', '.join(missing)
    status = ('BLOCKED_' if error else 'PASS_') + e.number
    if error:
        (e.out / 'error.txt').write_text(error, encoding='utf-8')
    pd.DataFrame(e.checks).to_csv(e.out / 'checks.csv', index=False)
    pd.DataFrame(e.stage_times).to_csv(e.out / 'cell_stage_timings.csv', index=False)
    result = {'status': status, 'elapsed_seconds': time.perf_counter() - e.started,
              'limitations': e.limits, 'failure': error, 'output': str(e.out),
              'completed_stages': e.completed_stages, 'missing_required_stages': missing}
    save_json(e.out / 'summary.json', result)
    records = [{'path': p.relative_to(e.out).as_posix(), 'bytes': p.stat().st_size, 'sha256': digest(p)}
               for p in sorted(e.out.rglob('*')) if p.is_file() and p.name != 'MANIFEST.json']
    save_json(e.out / 'MANIFEST.json', {'files': records})
    archive = e.out.with_name(e.out.name + '_EVIDENCE.zip')
    with zipfile.ZipFile(archive, 'w', zipfile.ZIP_DEFLATED) as z:
        for p in sorted(e.out.rglob('*')):
            if p.is_file():
                z.write(p, e.out.name + '/' + p.relative_to(e.out).as_posix())
    print(status, '\nZIP:', archive, '\nSHA256:', digest(archive))
    display(FileLink(str(archive)))
    if error:
        raise RuntimeError(status + ': see error.txt in the evidence ZIP; keep failed evidence.')
    return result, str(archive)


@contextmanager
def analysis_stage(e, title):
    print(title, flush=True)
    started = time.perf_counter()
    try:
        yield
        elapsed = time.perf_counter()-started
        e.completed_stages.append(title)
        e.stage_times.append({'stage': title, 'seconds': elapsed})
        print(f'Completed: {title} | {elapsed:.2f} seconds', flush=True)
    except Exception:
        error = traceback.format_exc()
        print(error)
        finish_evidence(e, error)


def start_analysis(number, config):
    e = Evidence(number, config)
    with analysis_stage(e, 'Verify immutable analysis inputs'):
        resources = load_resources(config)
        save_json(e.out / 'provenance.json', {'analysis_manifest_sha256': digest(resources / 'ANALYSIS_MANIFEST.json'),
                  'resources': str(resources), 'posthoc_descriptive_analysis': True,
                  'refit_or_selection_on_TEST': False, 'source_clock_semantics_verified': False})
        print('Resources:', resources, '\nOutput:', e.out)
    return e, resources


def execute(number, config, operation):
    e, resources = start_analysis(number, config)
    with analysis_stage(e, 'Run analysis'):
        operation(e, resources, config)
    return finish_evidence(e)


def open_prediction_month(config, resources, record):
    candidates = []
    root = Path(config.get('prediction_root') or config['input_root'])
    for marker in root.rglob('PREDICTION_MANIFEST.json'):
        meta = read_json(marker)
        if meta.get('month') == record['month'] and meta.get('key_sha256') == record['key_sha256']:
            candidates.append(marker.parent)
    require(len(candidates) == 1, f"Need NB10 DATA prediction arrays for {record['month']}, found {len(candidates)}. EVIDENCE ZIP alone is insufficient.")
    directory = candidates[0]
    verify_files(directory, record['files'])
    arrays = {name: np.load(directory / (name + '.npy'), mmap_mode='r', allow_pickle=False)
              for name in ['keys', 'target', 'predictions']}
    require(arrays['keys'].dtype == np.dtype('uint64') and arrays['keys'].shape == (record['rows'],), 'Unexpected key header')
    require(arrays['predictions'].shape == (record['rows'], len(record['model_order'])), 'Unexpected prediction shape')
    require(arrays['target'].shape == (record['rows'],), 'Unexpected target shape')
    order = np.argsort(arrays['keys'])
    ordered = arrays['keys'][order]
    require((ordered[1:] > ordered[:-1]).all(), 'Duplicate prediction keys')
    h = hashlib.sha256()
    for lo in range(0, len(ordered), 131072):
        h.update(arrays['keys'][lo:lo+131072].astype('<u8', copy=False).tobytes())
    require(h.hexdigest() == record['key_sha256'], 'Logical prediction-key digest differs')
    ticks = ordered & np.uint64(0xffffffff)
    lo = np.datetime64(record['month'], 'M').astype('datetime64[s]').astype('int64')
    hi = (np.datetime64(record['month'], 'M') + 1).astype('datetime64[s]').astype('int64')
    require(((ticks >= lo) & (ticks < hi)).all(), 'Prediction timestamp outside month')
    return arrays, order, ordered


def close_arrays(arrays):
    for a in arrays.values():
        if getattr(a, '_mmap', None) is not None:
            a._mmap.close()


def attach_runtime(resources):
    path = str(resources / 'runtime')
    if path not in sys.path:
        sys.path.insert(0, path)


def resolve_features(config, resources):
    pins = read_json(resources / 'runtime/10_input_contract.json')
    expected = pins['feature_data_expected_fields']
    root = find_one(config['input_root'], 'FEATURE_DATA_MANIFEST.json', config.get('feature_root', ''),
                    lambda x: all(x.get(k) == v for k, v in expected.items()))
    success = read_json(root / '_PIPELINE_SUCCESS.json')
    require(success.get('status') == 'COMPLETE' and success.get('feature_data_manifest_sha256') == digest(root / 'FEATURE_DATA_MANIFEST.json'), 'Incomplete NB04 DATA')
    verify_files(root, pins['feature_files'])
    return root, pins


def resolve_silver(config, resources):
    pins = read_json(resources / 'runtime/10_input_contract.json')['source01_pins']
    attach_runtime(resources)
    from time_data_audit import resolve
    root, marker = resolve({'input_root': config['input_root'], 'data_root': config.get('silver_root', '')}, pins)
    records = [x for x in pins['data_files'] if x['path'].startswith('silver/')]
    verify_files(root, records)
    return root, records


def load_bins(y):
    return np.select([y == 0, y <= .1, y <= .5], [0, 1, 2], default=3)


LOAD_LABELS = ['0', '(0; 0,1]', '(0,1; 0,5]', '> 0,5']
FOCUS = ['LSTM gốc', 'Trung bình đều', 'Phối hợp thích nghi LSTM–LightGBM']

# Report figures: Vietnamese labels, fixed colour per entity (never by rank), recessive axes.
INK, INK2, GRID = '#0b0b0b', '#52514e', '#e4e3df'
COLOR = {'LSTM gốc': '#2a78d6', 'LSTM attention': '#1baf7a', 'LightGBM': '#eb6834', 'MLP': '#6250d6',
         'Trung bình đều': '#eda100', 'Phối hợp thích nghi LSTM–LightGBM': '#e34948', 'Thực tế': '#0b0b0b'}
SERIES = ['#2a78d6', '#eb6834', '#1baf7a', '#eda100', '#e87ba4', '#008300', '#6250d6', '#e34948']
SHORT = {'LSTM gốc': 'LSTM gốc', 'Trung bình đều': 'Trung bình đều',
         'Phối hợp thích nghi LSTM–LightGBM': 'Phối hợp thích nghi'}
plt.rcParams.update({'font.size': 10, 'axes.edgecolor': INK2, 'axes.labelcolor': INK, 'xtick.color': INK2,
                     'ytick.color': INK2, 'axes.titleweight': 'bold', 'axes.titlesize': 11, 'legend.frameon': False,
                     'lines.linewidth': 2, 'axes.prop_cycle': plt.cycler(color=SERIES)})


def tidy(ax, grid='y'):
    ax.spines[['top', 'right']].set_visible(False)
    if grid:
        ax.grid(axis=grid, color=GRID, linewidth=0.8)
    ax.set_axisbelow(True)
    return ax


def vn(value, digits=3):
    """Vietnamese number text: thousands '.', decimal ','."""
    text = f'{value:,.{digits}f}'
    return text.replace(',', '_').replace('.', ',').replace('_', '.')
