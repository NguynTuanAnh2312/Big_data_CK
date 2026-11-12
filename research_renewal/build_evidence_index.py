"""Build V2_EVIDENCE_INDEX.csv / .md from the committed V2 run folders (V2_*).

For every run: notebook, run id, build commit, check counts and the names of non-PASS checks, wall time, the hash of the
store or DATA it produced, the hashes of the inputs it verified, whether a later run consumed it (or it is the latest of
its notebook), and its CORRECTION.md. Hashes consumed by a run but not present locally (Kaggle-only reruns) are listed too.
Run from research_renewal/: python build_evidence_index.py
"""
import glob
import sys
import json
from pathlib import Path

import pandas as pd

HERE = Path(__file__).resolve().parent
sys.stdout.reconfigure(encoding="utf-8")
NOTE = {  # why a run is not the one used downstream (protocol deviations)
    'V2_18_HIERARCHY_20261109T111452Z': 'thay bởi run 2 (D6: mẫu số s48 của chuỗi tổng hợp)',
    'V2_19_BACKTEST_20261110T143019Z': 'thay bởi run 154501Z trên Kaggle (cùng DATA, đầu ra dùng cho NB20 trở đi)',
    'V2_20_LOCAL_20261110T170212Z': 'giữ trong hồ sơ; AutoETS chọn mô hình không mùa vụ, thay bằng AutoETS_ZZA (D10)',
    'V2_17_AUDIT_PANEL_20261109T103746Z': 'FAIL đã xử lý theo protocol: panel 4.367 < 4.500 hộ (D1, báo cáo chứ không sửa); tệp ngày lễ đọc sai định dạng, chuyển sang gói holidays (D4)',
    'V2_18_HIERARCHY_20261109T130633Z': 'cùng nội dung với run 141121Z trên Kaggle (DATA 196a0b01), là DATA mà NB19 trở đi dùng',
    'V2_26_SERVE_20261112T090846Z': 'thay bởi run 094224Z: cùng dữ liệu serve, app nhúng trang Cảnh báo đã sửa (bổ sung D17d)',
    'V2_22_V1ID_20261111T185419Z': 'SKIP: store NB21b được build trước khi lưu GBM_ID h=1 cấp hộ, nên phép so cặp h=1 với GBM_ID bị bỏ',
}
SUPERSEDED = {'V2_18_HIERARCHY_20261109T111452Z', 'V2_19_BACKTEST_20261110T143019Z', 'V2_20_LOCAL_20261110T170212Z',
              'V2_26_SERVE_20261112T090846Z'}


def read(p):
    try:
        return json.loads(Path(p).read_text(encoding='utf-8-sig'))
    except (OSError, ValueError):
        return {}


def store_info(d):
    for name in ('STORE/STORE_MANIFEST.json', 'DATA/DATA_MANIFEST.json', 'STORE_MANIFEST.json', 'MANIFEST.json'):
        m = read(d / name)
        if m:
            own = m.get('store_files_manifest_sha256') or m.get('data_files_manifest_sha256') or ''
            inputs = {k.replace('input_', '').replace('_manifest_sha256', ''): v for k, v in m.items()
                      if k.startswith('input_') and k.endswith('_manifest_sha256')}
            return own, inputs, m.get('env') or {}
    return '', {}, {}


def wall_minutes(d, summary):
    runs = sorted(glob.glob(str(d / 'STORE' / 'runs.parquet')) + glob.glob(str(d / 'DATA' / 'runs.parquet')))
    if runs:
        r = pd.read_parquet(runs[0])
        if 'wall_s' in r and r['wall_s'].notna().any():
            return round(float(r['wall_s'].sum()) / 60, 1), 'runs.parquet'
    qs = summary.get('query_seconds') or {}
    vals = [v for v in qs.values() if isinstance(v, (int, float))]
    if vals:
        return round(sum(vals) / 60, 1), 'query_seconds'
    if isinstance(summary.get('seconds'), (int, float)):
        return round(summary['seconds'] / 60, 1), 'summary.seconds'
    return None, ''


rows = []
for d in sorted(p for p in HERE.glob('V2_*') if p.is_dir() and p.name.startswith('V2_') and (p / 'summary.json').is_file()):
    s, c = read(d / 'summary.json'), read(d / 'config.json')
    checks = pd.read_csv(d / 'checks.csv') if (d / 'checks.csv').is_file() else pd.DataFrame(columns=['check', 'status'])
    counts = checks['status'].value_counts().to_dict()
    own, inputs, env = store_info(d)
    minutes, source = wall_minutes(d, s)
    corr = d / 'CORRECTION.md'
    rows.append({'run_id': d.name, 'notebook': s.get('notebook', ''), 'build_commit': (c.get('build_commit') or '')[:8],
                 'PASS': counts.get('PASS', 0), 'FAIL': counts.get('FAIL', 0), 'SKIP': counts.get('SKIP', 0),
                 'non_pass': ', '.join(checks.loc[checks['status'] != 'PASS', 'check'].astype(str)),
                 'minutes': minutes, 'minutes_source': source, 'output_sha256': own[:12], 'inputs': json.dumps({k: v[:12] for k, v in inputs.items()}),
                 'correction': corr.name if corr.is_file() else '',
                 'correction_title': corr.read_text(encoding='utf-8').splitlines()[0].lstrip('# ') if corr.is_file() else '',
                 'pyspark': env.get('pyspark', ''), 'python': (env.get('python') or '').split(' ')[0], '_own': own, '_inputs': inputs})
idx = pd.DataFrame(rows)
consumed = {h for ins in idx['_inputs'] for h in ins.values()}
latest = idx.groupby('notebook')['run_id'].transform('max') == idx['run_id']
idx['used_downstream'] = idx['_own'].isin(consumed)
idx['status'] = ['dùng' if u else ('thay thế' if r in SUPERSEDED else ('dùng' if l else 'thay thế'))
                 for u, l, r in zip(idx['used_downstream'], latest, idx['run_id'])]
idx['note'] = idx['run_id'].map(NOTE).fillna('')
local = set(idx['_own'])
missing = sorted({(k, h) for ins in idx['_inputs'] for k, h in ins.items() if h not in local})
idx = idx.drop(columns=['_own', '_inputs'])
idx.to_csv(HERE / 'V2_EVIDENCE_INDEX.csv', index=False)

lines = ['# Chỉ mục bằng chứng V2', '',
         'Tệp này do `build_evidence_index.py` sinh ra từ các thư mục `V2_*` đã commit; không sửa tay. Chạy lại script sau mỗi run mới.', '',
         '| Notebook | Run | PASS | FAIL | SKIP | Check không PASS | Phút | Trạng thái | Hiệu chỉnh | Ghi chú |',
         '|---|---|---:|---:|---:|---|---:|---|---|---|']
for _, r in idx.iterrows():
    lines.append(f"| {r['notebook'].replace('.ipynb', '')} | `{r['run_id']}` | {r['PASS']} | {r['FAIL']} | {r['SKIP']} | {r['non_pass'] or '—'} | "
                 f"{'' if r['minutes'] is None else r['minutes']} | {r['status']} | {r['correction'] or '—'} | {r['note'] or ''} |")
lines += ['', f"Tổng: {len(idx)} run, {int(idx['PASS'].sum())} check PASS, {int(idx['FAIL'].sum())} FAIL, {int(idx['SKIP'].sum())} SKIP.", '',
          '## Input được dùng nhưng không có thư mục run trên máy', '',
          'Các hash dưới đây được một run kiểm khi đọc input, nhưng thư mục của run sinh ra chúng chỉ có trên Kaggle (ví dụ run lại cùng nội dung).', '',
          '| Loại input | Hash (12 ký tự đầu) |', '|---|---|']
lines += [f'| {k} | `{h[:12]}` |' for k, h in missing] or ['| — | — |']
lines += ['', '## Các tệp hiệu chỉnh', '']
for _, r in idx[idx['correction'] != ''].iterrows():
    lines.append(f"- [`{r['run_id']}/CORRECTION.md`]({r['run_id']}/CORRECTION.md): {r['correction_title']}")
proto = read(HERE / 'protocol_v2.json')
lines += ['', '## Các deviation đã đăng ký (protocol_v2.json)', '',
          'Phần lớn deviation được ghi trước run mà nó điều chỉnh; những cái có sau khi đã thấy kết quả (D3, D10, D18) tự ghi rõ điều đó. Cột nội dung là câu đầu tiên, chi tiết ở `PROTOCOL_V2.md`.', '',
          '| ID | Ngày | Nội dung (câu đầu) |', '|---|---|---|']
for dv in proto.get('deviations', []):
    first = dv['what'].split('. ')[0].replace('|', '/')
    lines.append(f"| {dv['id']} | {dv.get('date', '')} | {first[:220]}{'…' if len(first) > 220 else ''} |")
(HERE / 'V2_EVIDENCE_INDEX.md').write_text('\n'.join(lines) + '\n', encoding='utf-8')
print(idx[['notebook', 'run_id', 'PASS', 'FAIL', 'SKIP', 'minutes', 'status', 'correction']].to_string(index=False))
print('missing inputs:', missing)
