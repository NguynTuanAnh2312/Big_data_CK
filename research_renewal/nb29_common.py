"""NB29 (fold 2, decision D20) helpers shared by 29a and 29b; the builders paste this file verbatim after v2_harness.py.

Conventions (protocol_ext/00_README_QUY_UOC_CHUNG.md, section 1):
- checks.json: list of {name, status (PASS/FAIL/SKIP), value, rule}; checks.csv mirrors it for build_evidence_index.py.
- runs.parquet: run_id, notebook, protocol_tag, git commit, start/end, wall time, config JSON and the environment.
- The notebook raises when the protocol tag did not resolve to a commit when it was built, or when an attached copy of
  protocol_ext/TAG_TIME.txt names another commit.
"""
import hashlib
import json
import os
import platform
import re
import subprocess
import sys
from datetime import datetime, timezone
from pathlib import Path

import numpy as np
import pandas as pd

ENV_KEYS = ['python', 'pyspark', 'xgboost', 'pandas', 'numpy', 'scipy', 'java', 'cpu_model', 'cores_logical', 'cores_physical', 'ram_kb']


def utc_now():
    return datetime.now(timezone.utc).isoformat(timespec='microseconds')


def sha256_file(path):
    h = hashlib.sha256()
    with open(path, 'rb') as f:
        for block in iter(lambda: f.read(1 << 20), b''):
            h.update(block)
    return h.hexdigest()


def _plain_keys(v):
    if isinstance(v, dict):
        out = {}
        for k, x in v.items():
            k = k.item() if hasattr(k, 'item') else k
            if isinstance(k, tuple):
                k = '/'.join(map(str, k))
            elif not (k is None or isinstance(k, (str, int, float, bool))):
                k = str(k)
            out[k] = _plain_keys(x)
        return out
    if isinstance(v, (list, tuple)):
        return [_plain_keys(x) for x in v]
    return v


def jsonable(value):
    """Round-trip through JSON so numpy scalars, timestamps, tuples and tuple keys become plain values."""
    return json.loads(json.dumps(_plain_keys(value), default=lambda v: v.item() if hasattr(v, 'item') else str(v), ensure_ascii=False))


class Checks:
    """Check register. blocking=False marks a check that reports HOW something ran (or a documented deviation);
    it never stops the run and the next notebook does not treat it as a failed input."""

    def __init__(self, out):
        self.out, self.rows = Path(out), []

    def add(self, name, ok, value='', rule='', skip=False, blocking=True):
        status = 'SKIP' if skip else ('PASS' if ok else 'FAIL')
        self.rows.append({'name': name, 'status': status, 'value': jsonable(value), 'rule': rule, 'blocking': bool(blocking)})
        print(f'{status:4} {name} | {str(value)[:400]}')
        self.flush()
        return bool(ok)

    def require(self, name, ok, value='', rule=''):
        if not self.add(name, ok, value, rule):
            raise ValueError(f'{name}: {value}')

    def flush(self):
        self.out.mkdir(parents=True, exist_ok=True)
        (self.out / 'checks.json').write_text(json.dumps(self.rows, ensure_ascii=False, indent=2), encoding='utf-8')
        pd.DataFrame([{'check': r['name'], 'status': r['status'],
                       'detail': r['value'] if isinstance(r['value'], str) else json.dumps(r['value'], ensure_ascii=False)}
                      for r in self.rows], columns=['check', 'status', 'detail']).to_csv(self.out / 'checks.csv', index=False)

    def table(self):
        t = pd.DataFrame(self.rows, columns=['name', 'status', 'value', 'rule', 'blocking'])
        t['value'] = t['value'].map(lambda v: v if isinstance(v, str) else json.dumps(v, ensure_ascii=False))
        return t

    def blocking_failures(self):
        return [r['name'] for r in self.rows if r['status'] == 'FAIL' and r['blocking']]


def env_info():
    import importlib
    v = {'python': sys.version.split()[0]}
    for m in ('pyspark', 'xgboost', 'pandas', 'numpy', 'scipy', 'statsforecast', 'pyarrow'):
        try:
            v[m] = importlib.import_module(m).__version__
        except Exception:
            v[m] = None
    try:
        r = subprocess.run(['java', '-version'], capture_output=True, text=True, timeout=60)
        v['java'] = (r.stderr or r.stdout).strip().splitlines()[0]
    except Exception as error:
        v['java'] = f'unavailable ({type(error).__name__})'
    cpu = platform.processor() or None
    try:
        for line in Path('/proc/cpuinfo').read_text().splitlines():
            if line.startswith('model name'):
                cpu = line.split(':', 1)[1].strip()
                break
    except OSError:
        pass
    v['cpu_model'] = cpu
    v['cores_logical'] = os.cpu_count()
    try:
        import psutil
        v['cores_physical'] = psutil.cpu_count(logical=False)
        v['ram_kb'] = int(psutil.virtual_memory().total // 1024)
    except Exception:
        v['cores_physical'], v['ram_kb'] = None, None
    v['platform'] = platform.platform()
    return v


def assert_protocol_tag(cfg, input_root):
    """Stop unless the protocol tag resolved to a commit at build time; an attached TAG_TIME.txt must agree."""
    commit = str(cfg.get('protocol_commit') or '')
    if not re.fullmatch(r'[0-9a-f]{40}', commit):
        raise PermissionError(f"Tag {cfg['protocol_tag']!r} không có trong repo lúc dựng notebook (commit = {commit!r}); dừng.")
    attached = []
    for f in sorted(Path(input_root).rglob('TAG_TIME.txt')) if Path(input_root).exists() else []:
        text = f.read_text(encoding='utf-8', errors='replace')
        if cfg['protocol_tag'] in text:
            m = re.search(r'commit\s+([0-9a-f]{40})', text)
            attached.append({'path': str(f), 'commit': m.group(1) if m else None})
    bad = [a for a in attached if a['commit'] != commit]
    if bad:
        raise PermissionError(f'TAG_TIME.txt đính kèm trỏ tới commit khác {commit}: {bad}')
    return {'protocol_tag': cfg['protocol_tag'], 'protocol_commit': commit, 'tag_time_utc': cfg.get('protocol_tag_time'),
            'protocol_files_sha256': cfg.get('protocol_files_sha256'), 'attached_tag_time_files': attached}


def read_json(path):
    try:
        return json.loads(Path(path).read_text(encoding='utf-8-sig'))
    except (ValueError, OSError):
        return None


def find_manifests(input_root, name, accept, must_have):
    found = []
    for manifest in Path(input_root).rglob(name):
        value = read_json(manifest)
        if value is not None and accept(value) and (manifest.parent / must_have).exists():
            found.append(manifest.parent)
    return sorted(found, key=lambda p: str((read_json(p / name) or {}).get('run_id', '')))


def verify_manifest(root, manifest_name, key, expected=None, deep=True):
    """Recompute the manifest hash over its file list; with deep=True also hash every listed file."""
    manifest = json.loads((Path(root) / manifest_name).read_text(encoding='utf-8'))
    recomputed = hashlib.sha256(json.dumps(manifest['files'], sort_keys=True).encode()).hexdigest()
    ok_hash = recomputed == (expected or manifest[key])
    bad = []
    if deep:
        bad = [f['path'] for f in manifest['files'] if not (Path(root) / f['path']).is_file() or sha256_file(Path(root) / f['path']) != f['sha256']]
    return manifest, {'manifest_sha256': recomputed, 'hash_ok': ok_hash, 'files': len(manifest['files']), 'files_bad': bad[:5],
                      'files_ok': deep and not bad, 'deep': deep}


def write_manifest(root, manifest_name, key, extra):
    """Manifest in the NB18/NB19 format: files with sha256 and the hash of the sorted file list."""
    files = []
    for p in sorted(Path(root).rglob('*')):
        if p.is_file() and not p.name.startswith(('.', '_')) and p.name != manifest_name:
            files.append({'path': p.relative_to(root).as_posix(), 'bytes': p.stat().st_size, 'sha256': sha256_file(p)})
    manifest = {**extra, 'files': files}
    manifest[key] = hashlib.sha256(json.dumps(files, sort_keys=True).encode()).hexdigest()
    (Path(root) / manifest_name).write_text(json.dumps(manifest, indent=2, ensure_ascii=False, default=str), encoding='utf-8')
    return manifest


def run_row(run_id, notebook, job, cfg, env, start_utc, end_utc, wall_s, extra=None):
    row = {'run_id': run_id, 'notebook': notebook, 'job': job, 'protocol_tag': cfg['protocol_tag'],
           'protocol_commit': cfg['protocol_commit'], 'git_commit': cfg['build_commit'], 'start_utc': start_utc, 'end_utc': end_utc,
           'wall_s': float(wall_s), 'config_json': json.dumps(jsonable(cfg), ensure_ascii=False)}
    for k in ENV_KEYS:
        row[k] = None if env.get(k) is None else str(env.get(k))
    row['extra_json'] = json.dumps(jsonable(extra or {}), ensure_ascii=False)
    return row


def config_deviations(cfg, frozen):
    """Keys whose value differs from the protocol values frozen into the notebook at build time."""
    return {k: {'protocol': v, 'config': cfg.get(k)} for k, v in frozen.items() if jsonable(cfg.get(k)) != jsonable(v)}


def figure_style(plt):
    """Report figures: white background, black text, light grid, no figure titles (the report sets them)."""
    plt.rcParams.update({'figure.facecolor': 'white', 'axes.facecolor': 'white', 'savefig.facecolor': 'white',
                         'text.color': 'black', 'axes.labelcolor': 'black', 'xtick.color': 'black', 'ytick.color': 'black',
                         'axes.edgecolor': 'black', 'axes.spines.top': False, 'axes.spines.right': False, 'axes.grid': True,
                         'grid.color': '#d9d9d9', 'grid.linewidth': 0.7, 'font.size': 9.5, 'legend.frameon': False})
