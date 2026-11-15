"""Build 28b_report_pack_ext.ipynb: the evidence pack of the V2-EXT notebooks (NB29, NB31-NB36) for the report writer.

The notebook only reads and copies run outputs (no experiment is re-run, no metric is recomputed). Protocol texts, the tag and
the git history of protocol_ext/ are embedded here at build time, so the notebook also runs where the repo has no .git.
"""

import hashlib
import json
import pprint
import re
import subprocess
from pathlib import Path

HERE = Path(__file__).resolve().parent
TARGET = HERE / '28b_report_pack_ext.ipynb'
PE = HERE / 'protocol_ext'
TAG = 'v2-ext-protocol'


def git(*args):
    return subprocess.run(['git', *args], cwd=HERE, capture_output=True, check=True).stdout.decode('utf-8')


TAG_COMMIT = git('rev-list', '-n', '1', TAG).strip()
BUILD_COMMIT = git('rev-parse', 'HEAD').strip()
TAG_TIME_TXT = (PE / 'TAG_TIME.txt').read_text(encoding='utf-8')
AMEND_TXT = (PE / 'AMENDMENTS.md').read_text(encoding='utf-8')
README_TXT = (PE / '00_README_QUY_UOC_CHUNG.md').read_text(encoding='utf-8')
PROTO = {'NB29': 'P1_NB29_fold2_mua_dong_2012.md', 'NB30': 'P2_NB30_dataproc_nhieu_nut.md', 'NB31': 'P3_NB31_duong_cong_du_lieu_nhieu_seed.md',
         'NB32': 'P4_NB32_h1_bootstrap_phu_thuoc.md', 'NB33': 'P5_NB33_sieu_phan_luong.md', 'NB34': 'P6_NB34_co_lo_gia_lap.md',
         'NB35': 'P7_NB35_thoi_tiet.md', 'NB36': 'P8_NB36_ho_bi_loai.md'}
CACH = {'NB29': 'P1_NB29_CACH_HIEU.md', 'NB30': 'P2_NB30_CACH_HIEU.md', 'NB31': 'P3_NB31_CACH_HIEU.md', 'NB32': 'P4_NB32_CACH_HIEU.md',
        'NB33': 'P5_NB33_CACH_HIEU.md', 'NB34': 'P6_NB34_CACH_HIEU.md', 'NB35': 'P7_NB35_CACH_HIEU.md', 'NB36': 'P8_NB36_CACH_HIEU.md'}
DECISION = {'NB29': 'D20', 'NB30': 'D21', 'NB31': 'D22', 'NB32': 'D23', 'NB33': 'D24', 'NB34': 'D25', 'NB35': 'D26', 'NB36': 'D27'}
PTEXT = {nb: (PE / f).read_text(encoding='utf-8') for nb, f in PROTO.items()}


def section(text, word):
    m = re.search(r'^## \d+\. [^\n]*' + word + r'[^\n]*\n(.*?)(?=^## |\Z)', text, flags=re.S | re.M)
    return m.group(1) if m else ''


OUTPUTS = {nb: sorted(set(re.findall(r'(NB\d\d_[A-Za-z0-9_\-]+\.(?:csv|png|parquet))', section(t, 'Đầu ra'))))
           for nb, t in PTEXT.items() if nb != 'NB30'}
QUESTION = {}
for line in README_TXT.splitlines():
    m = re.match(r'\| (P\d_NB\d\d_[^|]+\.md) \| (NB\d\d) \| (D\d\d) \| ([^|]+) \|', line)
    if m:
        QUESTION[m.group(2)] = m.group(4).strip()
assert set(QUESTION) == set(PROTO), QUESTION

# Fixed conclusion sentences, copied from section 7 (or 6) of each protocol; each must occur verbatim there.
TEMPL = {
    'NB29': {'yes': 'Trên fold độc lập mùa đông 2012–2013, với quy tắc chốt trước, hệ thống hai sản phẩm có MASE48 trung bình năm cấp thấp hơn hệ thống do D14g chọn (chênh lệch …, khoảng tin cậy 95% […; …]). D18 được nâng từ kết quả khám phá thành kết quả xác nhận.',
             'no': 'Trên fold mùa đông 2012–2013, lợi thế của hệ thống hai sản phẩm không được xác nhận (chênh lệch …, khoảng tin cậy 95% chứa 0). D18 giữ vai trò kết quả khám phá; kết luận chính của đồ án dựa trên D14g.'},
    'NB31': {'yes': "Qua ba hạt giống, MASE48 cấp hộ khi huấn luyện trên 10% dữ liệu chỉ chênh tối đa … so với 100% dữ liệu, trong khi thời gian huấn luyện thấp hơn khoảng … lần. Kết luận '10% dữ liệu đã đủ cho cấu hình này' vững qua các hạt giống.",
             'no': 'Với hạt giống …, huấn luyện trên 10% dữ liệu kém hơn 100% dữ liệu …; do đó lượng dữ liệu cần thiết phụ thuộc vào mẫu được rút, và kết luận ở NB21 chỉ là một trường hợp.'},
    'NB32': {'yes': 'Khi tính phụ thuộc theo thời gian (bootstrap khối tuần) và loại bỏ chồng lấn giữa các nhóm, khoảng tin cậy của p là […] và […], đều dưới 1; sàn √α₁ là […] và […], đều lớn hơn 0. Kết luận H1 vững với các nguồn phụ thuộc này.',
             'no': 'Với thiết kế …, cận trên của p là … ≥ 1 (hoặc cận dưới của sàn ≤ 0); vì vậy kết luận H1 phụ thuộc vào giả định độc lập giữa các nhóm/ngày, và được báo cáo với mức chắc chắn thấp hơn.'},
    'NB33': {'yes': 'Khi ghim tiến trình, hai luồng trên cùng một lõi vật lý tăng tốc tải nặng vào ra … lần nhưng chỉ … lần với tải tính toán, trong khi hai lõi vật lý riêng tăng tốc … lần. Kết quả ủng hộ giải thích rằng tăng tốc vượt số lõi vật lý của ETL đến từ siêu phân luồng.',
             'no': 'Phép ghim CPU không ủng hộ giải thích siêu phân luồng (…); nguyên nhân của tăng tốc vượt số lõi vật lý vẫn chưa được xác định.'},
    'NB34': {'yes': 'Với lộ giả lập 25, 50 và 100 hộ và ba cách chia ngẫu nhiên, MinT-wls đều cải thiện cấp L3 có ý nghĩa (cận trên khoảng tin cậy từ … đến …, đều dưới 0). Kết luận H3 không phụ thuộc vào cỡ hay cách chia lộ giả lập.',
             'no': 'Ở biến thể …, khoảng tin cậy chứa 0; vì vậy lợi ích của điều hòa ở cấp lộ phụ thuộc vào cỡ lộ …'},
    'NB35_EW1': {'one': 'Thêm thời tiết đã biết tại thời điểm phát hành (A1) thay đổi MASE48 ở cấp tổng …%; với thời tiết quan trắc làm cận trên (A2), mức thay đổi là …%.'},
    'NB35_EW2': {'yes': 'Sàn sai số giảm từ 4,1% xuống …% (A1) và …% (A2), xác nhận một phần sàn của mô hình chỉ dùng lịch sử tải đến từ các tác động chung của thời tiết.',
                 'no': 'Thời tiết không làm giảm sàn sai số một cách có ý nghĩa; phần sàn còn lại đến từ các yếu tố khác hoặc từ giới hạn của cấu hình mô hình.'},
    'NB36': {'yes': 'Trên … hộ bị loại khỏi tập hộ cố định, GBM toàn cục vẫn tốt hơn SN48 ở …% số hộ (chênh lệch MASE48 …, khoảng tin cậy 95% […]). Trung vị MASE48 của nhóm này cao hơn tập cố định …, cho thấy mức độ lạc quan của kết quả cấp hộ do thiên lệch sống sót.',
             'no': 'Trên các hộ bị loại, lợi thế của GBM toàn cục không được xác nhận (…); kết luận H2 chỉ áp dụng cho các hộ có dữ liệu gần đầy đủ.'},
}
for k, d in TEMPL.items():
    for b, t in d.items():
        assert t in PTEXT[k[:4]], (k, b)


def first_commit(path):
    out = git('log', '--diff-filter=A', '--format=%H %cI', '--', path).strip().splitlines()
    return out[-1].split() if out else [None, None]


GITLOG = {
    'tag_commit': TAG_COMMIT,
    'cach_hieu': {nb: {'file': f, 'first_commit': first_commit(f'protocol_ext/{f}')[0], 'first_commit_time': first_commit(f'protocol_ext/{f}')[1],
                       'commits': [l.split(' ', 2) for l in git('log', '--format=%h %cI %s', '--', f'protocol_ext/{f}').strip().splitlines()]}
                  for nb, f in CACH.items()},
    'amendments_commits': [l.split(' ', 2) for l in git('log', '--format=%h %cI %s', '--', 'protocol_ext/AMENDMENTS.md').strip().splitlines()],
}
EMBED = {'tag': TAG, 'tag_time_txt': TAG_TIME_TXT, 'amendments_md': AMEND_TXT, 'outputs': OUTPUTS, 'question': QUESTION, 'templates': TEMPL,
         'decision': DECISION, 'protocol_files': PROTO, 'protocol_sha256': {nb: hashlib.sha256((PE / f).read_bytes()).hexdigest() for nb, f in PROTO.items()},
         'gitlog': GITLOG, 'build_commit': BUILD_COMMIT}


def md(text):
    return {'cell_type': 'markdown', 'metadata': {}, 'source': text.strip('\n')}


def code(text):
    return {'cell_type': 'code', 'metadata': {}, 'execution_count': None, 'outputs': [], 'source': text.strip('\n')}


CELLS = []
CELLS.append(md(r'''
# NB28b — Gói bằng chứng mở rộng V2-EXT (NB29, NB31–NB36)

Notebook này **chỉ đọc và chép** đầu ra đã có của các notebook mở rộng thành gói `REPORT_PACK_EXT_<YYYYMMDD>.zip` cho người viết báo cáo. Nó không chạy lại thực nghiệm, không huấn luyện, không chấm lại, không tính lại chỉ số.

- **Số liệu:** lấy nguyên văn. Ô CSV được đọc dưới dạng chuỗi; mỗi số kèm vị trí nguồn.
- **Câu kết luận:** nhánh được chọn bằng mã theo tiêu chí của giao thức, rồi điền số nguyên văn vào các chỗ "…".
- **Văn bản giao thức, tag và lịch sử git của `protocol_ext/`:** được nhúng lúc dựng notebook (`EMBED`).
- **Ngoại lệ duy nhất là mục 6 (tùy chọn):** đọc kho dự báo NB23b để vẽ hình ngày tốt/kém. Không có kho thì mục này là SKIP.

### Cách chạy

- **Trên Kaggle:** gắn các dataset đầu ra (NB29a/b, NB31…NB36), gói `REPORT_PACK_20261112`, và nếu có thì kho NB23b, DATA NB18, STORE NB23. Sửa `SOURCES` nếu cần, rồi *Run All*.
- **Trên máy:** chạy từ thư mục `research_renewal`. Notebook tự tìm các thư mục `V2_*` ở đó.
'''))

CELLS.append(code(r'''
import hashlib, io, json, os, re, shutil, zipfile
from datetime import datetime, timezone
from pathlib import Path
import numpy as np
import pandas as pd

# Trống = tự tìm thư mục run theo tiền tố dưới SEARCH_ROOTS (thư mục có summary.json, fixture = false).
SOURCES = {
    'NB29a': '', 'NB29b': '', 'NB31': '', 'NB32': '', 'NB33': '', 'NB34': '', 'NB35': '', 'NB36': '',
    'REPORT_PACK': '',          # REPORT_PACK_20261112 (thư mục có 03_NUMBERS.json)
    'NB23_STORE': '',           # STORE của NB23 (eval_series.parquet), cho dữ liệu hình ECDF của NB36
    'NB23b_STORE': '',          # STORE của NB23b có thư mục forecasts/ (mục 6, tùy chọn)
    'DATA': '',                 # DATA NB18 có series_all_levels/ (mục 6, tùy chọn)
}
SEARCH_ROOTS = ['/kaggle/input', '.']
OUTPUT_ROOT = '/kaggle/working' if Path('/kaggle/working').is_dir() else '.'
PACK_DATE = datetime.now(timezone.utc).strftime('%Y%m%d')
PARQUET_MAX_BYTES = 20 * 1024 * 1024
PREFIX = {'NB29a': 'V2_29_FOLD2_A_', 'NB29b': 'V2_29_FOLD2_B_', 'NB31': 'V2_31_DATACURVE_', 'NB32': 'V2_32_H1DEP_', 'NB33': 'V2_33_HTPIN_',
          'NB34': 'V2_34_FEEDERSIZE_', 'NB35': 'V2_35_WEATHER_', 'NB36': 'V2_36_EXCLUDED_'}
NB_SESSIONS = {'NB29': ['NB29a', 'NB29b'], 'NB30': [], 'NB31': ['NB31'], 'NB32': ['NB32'], 'NB33': ['NB33'], 'NB34': ['NB34'], 'NB35': ['NB35'],
               'NB36': ['NB36']}
'''))

CELLS.append(md(r'''
## Giao thức nhúng lúc dựng

`EMBED` gồm:

- `TAG_TIME.txt`;
- nguyên văn `AMENDMENTS.md`;
- danh sách tệp ở mục "Đầu ra" của từng giao thức;
- câu hỏi của từng giao thức (bảng trong `00_README_QUY_UOC_CHUNG.md`);
- các câu kết luận đã chốt;
- sha256 của các tệp giao thức;
- lịch sử commit của các tệp cách hiểu và `AMENDMENTS.md`.
'''))
CELLS.append(code('EMBED = ' + pprint.pformat(EMBED, width=140, sort_dicts=False)))

# ---------------------------------------------------------------- locate + copy
CELLS.append(md(r'''
## 1. Tìm các phiên và chép tệp

Thư mục của mỗi phiên được tìm theo tiền tố `run_id`, và phải có `summary.json` với `fixture = false`.

- Nhiều thư mục cùng tiền tố thì lấy run mới nhất; các run còn lại được ghi vào `04_OPEN_ISSUES_EXT.md`.
- Không tìm thấy thì phiên đó là `NOT_FOUND`, và notebook chạy tiếp.
'''))

CELLS.append(code(r'''
SKIP_DIRS = {'silver', 'series_all_levels', 'forecasts', 'eventlog', 'eval', 'stages', 'logs', '.git', 'node_modules', 'spark', 'l4', 'keys'}


def walk_dirs(root, max_depth=6):
    root = Path(root)
    if not root.is_dir():
        return
    stack = [(root, 0)]
    while stack:
        d, k = stack.pop()
        yield d
        if k >= max_depth:
            continue
        try:
            for c in d.iterdir():
                if c.is_dir() and c.name not in SKIP_DIRS and not c.name.startswith('.'):
                    stack.append((c, k + 1))
        except OSError:
            pass


ALL_DIRS = []
for r in SEARCH_ROOTS:
    ALL_DIRS += list(walk_dirs(r))
ISSUES, MAN_ROWS = [], {}
SESS, SUMMARY, CANDIDATES = {}, {}, {}
for s, pre in PREFIX.items():
    if SOURCES[s]:
        cands = [Path(SOURCES[s])]
    else:
        cands = []
        for d in ALL_DIRS:
            if d.name.startswith(pre) and (d / 'summary.json').is_file():
                try:
                    if not json.loads((d / 'summary.json').read_text(encoding='utf-8')).get('fixture', False):
                        cands.append(d.resolve())
                except ValueError:
                    pass
    cands = sorted(set(cands), key=lambda p: p.name)
    CANDIDATES[s] = [str(c) for c in cands]
    if not cands or not (cands[-1] / 'summary.json').is_file():
        SESS[s] = None
        ISSUES.append(('MISSING', s, f'Không tìm thấy thư mục run {pre}* (NOT_FOUND)'))
        continue
    SESS[s] = cands[-1]
    SUMMARY[s] = json.loads((cands[-1] / 'summary.json').read_text(encoding='utf-8'))
    if len({c.name for c in cands}) > 1:
        ISSUES.append(('RUN', s, f'Nhiều run cùng tiền tố; dùng {cands[-1].name}; bỏ qua {[c.name for c in cands[:-1]]}'))
print({s: (p.name if p else 'NOT_FOUND') for s, p in SESS.items()})


def find_by_marker(key, marker):
    if SOURCES[key]:
        return Path(SOURCES[key]) if Path(SOURCES[key]).exists() else None
    for d in ALL_DIRS:
        if (d / marker).exists():
            return d
    return None


REPORT_PACK = find_by_marker('REPORT_PACK', '03_NUMBERS.json')
NB23_STORE = Path(SOURCES['NB23_STORE']) if SOURCES['NB23_STORE'] else next((d / 'STORE' for d in ALL_DIRS if d.name.startswith('V2_23_SELREC_')
                                                                          and (d / 'STORE' / 'eval_series.parquet').is_file()), None)
print('REPORT_PACK:', REPORT_PACK, '| NB23 STORE:', NB23_STORE)

PACK_NAME = f'REPORT_PACK_EXT_{PACK_DATE}'
PACK = Path(OUTPUT_ROOT) / PACK_NAME
shutil.rmtree(PACK, ignore_errors=True)
for d in ('tables', 'figures', 'plotdata', 'summaries', 'env'):
    (PACK / d).mkdir(parents=True)


def sha(p):
    h = hashlib.sha256()
    with open(p, 'rb') as f:
        for b in iter(lambda: f.read(1 << 20), b''):
            h.update(b)
    return h.hexdigest()


def register(rel, nb, run_id):
    MAN_ROWS[rel] = {'source_nb': nb, 'source_run_id': run_id}


def copy_in(src, rel, nb, run_id):
    dst = PACK / rel
    dst.parent.mkdir(parents=True, exist_ok=True)
    shutil.copy2(src, dst)
    register(rel, nb, run_id)


COPIED, EXTRA_TABLES = {}, {
    'NB29': ['NB29_eval_level_wide.csv', 'NB29_all_pairs_by_level.csv', 'NB29_rmsse48_by_level.csv', 'NB29_selection_share_by_level.csv'],
    'NB31': ['NB31_hdc_test.csv', 'NB31_train_time_fit.csv', 'NB31_data_curve_runs_detail.csv'],
    'NB32': ['NB32_bootstrap_B1.csv', 'NB32_bootstrap_B2.csv', 'NB32_bootstrap_B2_Nle500.csv'],
    'NB33': ['NB33_lscpu.txt', 'NB33_hht_conditions.csv'],
    'NB34': ['NB34_s50_vs_nb23.csv', 'NB34_reconcile_diag.csv', 'NB34_series_sums_L0_L3.csv'],
    'NB35': [], 'NB36': []}
for nb, sessions in NB_SESSIONS.items():
    for s in sessions:
        if SESS.get(s) is None:
            continue
        rid = SUMMARY[s]['run_id']
        copy_in(SESS[s] / 'summary.json', f'summaries/{s}_summary.json', nb, rid)
        for f in sorted(SESS[s].glob('tables/*')) + sorted(SESS[s].glob('figures/*')):
            if not f.is_file():
                continue
            listed = f.name in EMBED['outputs'].get(nb, []) or f.name in EXTRA_TABLES.get(nb, [])
            if not listed:
                continue
            if f.suffix == '.parquet' and f.stat().st_size > PARQUET_MAX_BYTES:
                ISSUES.append(('SIZE', s, f'{f.name} {f.stat().st_size} byte > 20 MB: không chép'))
                continue
            sub = 'figures' if f.suffix == '.png' else 'tables'
            copy_in(f, f'{sub}/{f.name}', nb, rid)
            COPIED[f.name] = (s, rid)
print('đã chép', len(COPIED), 'tệp bảng/hình')
'''))

# ---------------------------------------------------------------- env + checks
CELLS.append(md(r'''
## 2. Môi trường (`env/`) và bảng check (`05_CHECKS.csv`)

Môi trường lấy từ dòng `total` của `runs.parquet`, gồm các cột môi trường và `config_json`. Check lấy nguyên văn từ `checks.json` của mỗi phiên.
'''))

CELLS.append(code(r'''
ENV = {}
for s, d in SESS.items():
    if d is None:
        continue
    env = {}
    rp = d / 'runs.parquet'
    if rp.is_file():
        r = pd.read_parquet(rp)
        t = r[r['job'] == 'total'] if 'job' in r.columns else r.tail(1)
        t = t if len(t) else r.tail(1)
        row = t.iloc[0].to_dict()
        cfg = json.loads(row.get('config_json') or '{}')
        for k in ('cpu_model', 'cores_logical', 'cores_physical', 'ram_kb', 'python', 'pyspark', 'xgboost', 'pandas', 'numpy', 'scipy', 'java',
                  'git_commit', 'protocol_tag', 'protocol_commit', 'start_utc', 'end_utc', 'wall_s'):
            env[k] = row.get(k)
        env['spark_master'] = cfg.get('spark_master')
        env['driver_memory'] = cfg.get('driver_memory')
    summ_env = SUMMARY[s].get('env') or {}
    env['statsforecast'] = summ_env.get('statsforecast')
    ENV[s] = env
    lines = [f'{k}: {v if v not in (None, "") else "không có trong bằng chứng"}' for k, v in env.items()]
    (PACK / 'env' / f'{s}_env.txt').write_text(f'run_id: {SUMMARY[s]["run_id"]}\nnguồn: runs.parquet (dòng total), config_json\n' + '\n'.join(lines) + '\n',
                                               encoding='utf-8')
    register(f'env/{s}_env.txt', s[:4], SUMMARY[s]['run_id'])

CHK = []
for s, d in SESS.items():
    if d is None or not (d / 'checks.json').is_file():
        continue
    for c in json.loads((d / 'checks.json').read_text(encoding='utf-8')):
        CHK.append({'nb': s[:4], 'session': s, 'check_name': c['name'], 'status': c['status'],
                    'value': c['value'] if isinstance(c['value'], str) else json.dumps(c['value'], ensure_ascii=False),
                    'threshold': c.get('rule', ''), 'detail': 'blocking' if c.get('blocking', True) else 'non-blocking'})
checks = pd.DataFrame(CHK, columns=['nb', 'session', 'check_name', 'status', 'value', 'threshold', 'detail'])
checks.to_csv(PACK / '05_CHECKS.csv', index=False)
register('05_CHECKS.csv', 'ALL', 'ALL')
print(checks.groupby(['session', 'status']).size().unstack(fill_value=0))
'''))

# ---------------------------------------------------------------- numbers
CELLS.append(md(r'''
## 3. `03_NUMBERS_EXT.json`

Mỗi số có dạng `{"value": …, "source": "<tệp trong gói>:<vị trí>"}`.

- Giá trị ô CSV giữ nguyên chuỗi ký tự của tệp.
- Giá trị JSON giữ nguyên kiểu của `summary.json`.
- Không có nguồn thì `value = "MISSING"`, và mục đó được ghi vào `04_OPEN_ISSUES_EXT.md`.
'''))

CELLS.append(code(r'''
NUM = {}
_csv_cache = {}


def put(nb, key, value, source):
    NUM.setdefault(nb, {})[key] = {'value': value, 'source': source}
    if value == 'MISSING':
        ISSUES.append(('MISSING', nb, f'{key}: {source}'))


def table(name):
    if name not in _csv_cache:
        p = PACK / 'tables' / name
        _csv_cache[name] = pd.read_csv(p, dtype=str, keep_default_na=False) if p.is_file() else None
    return _csv_cache[name]


def cell(nb, key, name, where, col):
    t = table(name)
    if t is None:
        return put(nb, key, 'MISSING', f'tables/{name} không có trong gói')
    m = np.ones(len(t), bool)
    for k, v in where.items():
        m &= (t[k].astype(str) == str(v)).to_numpy()
    idx = np.flatnonzero(m)
    if len(idx) != 1 or col not in t.columns:
        return put(nb, key, 'MISSING', f'tables/{name}: {where} -> {len(idx)} dòng, cột {col}')
    put(nb, key, t[col].iloc[idx[0]], f'tables/{name}:row={idx[0]},col={col}')


def rows(name, where=None):
    t = table(name)
    if t is None:
        return []
    m = np.ones(len(t), bool)
    for k, v in (where or {}).items():
        m &= (t[k].astype(str) == str(v)).to_numpy()
    return [(int(i), t.iloc[i]) for i in np.flatnonzero(m)]


def jget(s, path):
    v = SUMMARY.get(s)
    for p in path.split('.'):
        if isinstance(v, list):
            v = v[int(p)] if p.isdigit() and int(p) < len(v) else None
        elif isinstance(v, dict):
            v = v.get(p)
        else:
            v = None
        if v is None:
            return None
    return v


def js(nb, key, s, path):
    v = jget(s, path)
    put(nb, key, 'MISSING' if v is None else v, f'summaries/{s}_summary.json:{path}')


def chk(nb, key, s, name):
    i = checks.index[(checks['session'] == s) & (checks['check_name'] == name)]
    if len(i) != 1:
        return put(nb, key, 'MISSING', f'05_CHECKS.csv: {s}/{name} không có')
    put(nb, key, checks.loc[i[0], 'status'], f'05_CHECKS.csv:row={i[0]},col=status')


LV = range(5)
# ---------------- NB29
js('NB29', 'panel_households', 'NB29b', 'panel_households')
js('NB29', 'panel_step', 'NB29b', 'panel_step')
js('NB29', 'input_nb29a_run_id', 'NB29b', 'input_nb29a_run_id')
for l in LV:
    cell('NB29', f'series_per_level.L{l}', 'NB29_eval_level_wide.csv', {'model': 'SN48', 'reconciler': 'base', 'window': 'EVAL', 'h_bucket': 'all', 'level': l}, 'n_series')
for c in ('model', 'reconciler', 'mean_level_MASE48_SEL2'):
    cell('NB29', f'd14g2_choice.{c}', 'NB29_d14g2_choice.csv', {'chosen': 'True'}, c)
js('NB29', 'special_case_d14g2_equals_D18', 'NB29b', 'special_case_d14g2_equals_A')
js('NB29', 'd18_mean_level_MASE48_SEL2', 'NB29b', 'd18_mean_level_MASE48_SEL2')
for w in ('SEL2', 'EVAL2'):
    for sysname in ('SN48', 'GBM_agg/GBM_L4', 'RB_GBM/base', 'RB_GBM/MinT-shrink', 'D14g2', 'D18'):
        for l in list(LV) + ['mean_L0_L4']:
            cell('NB29', f'mase48.{w}.{sysname}.L{l}', 'NB29_mase48_by_level.csv', {'level': l, 'window': w}, sysname)
    for sysname in ('D14g2', 'D18'):
        for l in (0, 3, 4):
            cell('NB29', f'nmae.{w}.{sysname}.L{l}', 'NB29_nmae_by_level.csv', {'level': l, 'window': w}, sysname)
for w in ('SEL', 'EVAL'):
    for m in ('SWA7', 'AutoETS_ZZA', 'AutoTheta'):
        for l in LV:
            cell('NB29', f'mase48.{w}2.{m}.L{l}', 'NB29_eval_level_wide.csv', {'model': m, 'reconciler': 'base', 'window': w, 'h_bucket': 'all', 'level': l}, 'MASE48')
for c in ('D18', 'D14g2', 'diff', 'ci95_lo', 'ci95_hi', 'B', 'seed', 'blocks', 'eval2_origins_scored', 'supported', 'special_case_d14g2_equals_A'):
    cell('NB29', f'hf2.{c}', 'NB29_hf2_test.csv', {'hypothesis': 'H-F2'}, c)
for i, r in rows('NB29_secondary_tests.csv'):
    tag = r['test'].split(')')[0].strip('(')
    sub = r['unique_id'] or f"L{r['level']}"
    for c in ('n_days', 'mean_diff', 'dm_hln', 'p', 'p_holm', 'series', 'a_better', 'a_worse', 'boot_lo', 'boot_hi', 'week_lo', 'week_hi', 'supported'):
        if c in r and r[c] != '':
            put('NB29', f'secondary.{tag}.{sub}.{c}', r[c], f'tables/NB29_secondary_tests.csv:row={i},col={c}')
for i, r in rows('NB29_fold_comparison.csv'):
    for c in ('fold1_EVAL_2013_14', 'fold2_EVAL2_2012_13', 'fold2_note'):
        if r[c] != '':
            put('NB29', f"fold_comparison.{r['item']}.{r['system']}.{r['level']}.{c}", r[c], f'tables/NB29_fold_comparison.csv:row={i},col={c}')
js('NB29', 'h2_fold2_supported', 'NB29b', 'h2_fold2_supported')
js('NB29', 'h3_fold2_supported', 'NB29b', 'h3_fold2_supported')
# ---------------- NB31
for i, r in rows('NB31_data_curve_seeds.csv'):
    for c in ('n_rows', 'train_seconds', 'mase48_L4_sel', 'nmae_L4_sel'):
        put('NB31', f"curve.seed{r['seed']}.f{r['fraction']}.{c}", r[c], f'tables/NB31_data_curve_seeds.csv:row={i},col={c}')
for i, r in rows('NB31_hdc_test.csv'):
    for c in ('mase48_10', 'mase48_100', 'diff_10_minus_100', 'margin', 'pass'):
        put('NB31', f"hdc.seed{r['seed']}.{c}", r[c], f'tables/NB31_hdc_test.csv:row={i},col={c}')
js('NB31', 'hdc_supported', 'NB31', 'hdc_supported')
js('NB31', 'max_diff_10_minus_100', 'NB31', 'max_diff_10_minus_100')
js('NB31', 'train_time_ratio_100_over_10', 'NB31', 'train_time_ratio_100_over_10')
for i, r in rows('NB31_data_curve_summary.csv'):
    for c in ('mase48_L4_sel_mean', 'mase48_L4_sel_std', 'nmae_L4_sel_mean', 'nmae_L4_sel_std', 'train_seconds_mean', 'train_seconds_std'):
        put('NB31', f"summary.f{r['fraction']}.{c}", r[c], f'tables/NB31_data_curve_summary.csv:row={i},col={c}')
for c in ('a_seconds', 'b_seconds_per_million_rows', 'a_ci95_lo', 'a_ci95_hi', 'b_ci95_lo_per_million', 'b_ci95_hi_per_million', 'r2', 'train_path'):
    cell('NB31', f'time_fit.{c}', 'NB31_train_time_fit.csv', {}, c)
chk('NB31', 'REPRO_NB21_SEED.status', 'NB31', 'REPRO_NB21_SEED')
js('NB31', 'REPRO_NB21_SEED.values', 'NB31', 'repro_nb21.values')
# ---------------- NB32
for i, r in rows('NB32_h1_fits.csv'):
    for c in ('groups', 'p', 'p_lo', 'p_hi', 'sqrt_alpha1', 'sqrt_alpha1_lo', 'sqrt_alpha1_hi', 'W_star', 'W_star_lo', 'W_star_hi', 'W_star_kwh_per_h',
              'h1_supported', 'in_criterion'):
        put('NB32', f"fits.{r['design']}.{c}", r[c], f'tables/NB32_h1_fits.csv:row={i},col={c}')
for i, r in rows('NB32_b2_groups_per_N.csv'):
    put('NB32', f"b2.R_N.N{r['N']}", r['R_N'], f'tables/NB32_b2_groups_per_N.csv:row={i},col=R_N')
js('NB32', 'REPRO_NB24_POINT', 'NB32', 'repro_nb24_point')
chk('NB32', 'REPRO_NB24_POINT.status', 'NB32', 'REPRO_NB24_POINT')
js('NB32', 'h1_status', 'NB32', 'h1_status')
# ---------------- NB33
put('NB33', 'cpu_model', ENV.get('NB33', {}).get('cpu_model', 'MISSING') or 'MISSING', 'env/NB33_env.txt:cpu_model')
for i, r in rows('NB33_topology.csv'):
    put('NB33', f"topology.cpu{r['cpu']}.thread_siblings", r['thread_siblings'], f'tables/NB33_topology.csv:row={i},col=thread_siblings')
for i, r in rows('NB33_speedups.csv'):
    for c in ('cpus', 'T_median_s', 'T_min_s', 'T_max_s', 'speedup_vs_A', 'freq_mhz_mean', 'iowait_mean', 'karp_flatt_logical', 'karp_flatt_physical'):
        put('NB33', f"{r['workload']}.{r['config']}.{c}", r[c] if r[c] != '' else 'NaN (không đọc được)', f'tables/NB33_speedups.csv:row={i},col={c}')
for i, r in rows('NB33_hht_conditions.csv'):
    put('NB33', f"hht.{r['condition']}.ok", r['ok'], f'tables/NB33_hht_conditions.csv:row={i},col=ok')
js('NB33', 'hht_supported', 'NB33', 'hht_supported')
js('NB33', 'perf_ok', 'NB33', 'perf.ok')
chk('NB33', 'AFFINITY_VERIFIED.status', 'NB33', 'AFFINITY_VERIFIED')
js('NB33', 'frequency_readable_W1', 'NB33', 'frequency.W1.readable')
# ---------------- NB34
for i, r in rows('NB34_feeder_counts.csv'):
    for c in ('n_feeders', 'size_min', 'size_median', 'size_max', 'whole_small_cells'):
        put('NB34', f"feeders.{r['variant']}.{c}", r[c], f'tables/NB34_feeder_counts.csv:row={i},col={c}')
js('NB34', 'base_path', 'NB34', 'base_path')
for i, r in rows('NB34_h3_tests.csv'):
    for c in ('delta_pct', 'delta_pct_lo', 'delta_pct_hi', 'a_better', 'series', 'sign_p', 'sign_p_holm', 'mean_diff', 'boot_lo', 'boot_hi'):
        put('NB34', f"L3.{r['variant']}.{r['method']}.{c}", r[c], f'tables/NB34_h3_tests.csv:row={i},col={c}')
for i, r in rows('NB34_s50_vs_nb23.csv'):
    for c in ('max_rel', 'n_equal'):
        put('NB34', f"s50_vs_nb23.{r['reconciler']}.{c}", r[c], f'tables/NB34_s50_vs_nb23.csv:row={i},col={c}')
chk('NB34', 'S50_VS_NB23.status', 'NB34', 'S50_VS_NB23')
js('NB34', 'h3_robust', 'NB34', 'h3_robust')
js('NB34', 'shrink_ordering_as_predicted', 'NB34', 'shrink_ordering_as_predicted')
# ---------------- NB35
for i, r in rows('NB35_weather_coverage.csv'):
    for c in [c for c in r.index if c.startswith('nan_share') or c in ('status', 'raw_rows')]:
        put('NB35', f"weather.{r['variable']}.{c}", r[c], f'tables/NB35_weather_coverage.csv:row={i},col={c}')
for i, r in rows('NB35_mase48_by_level.csv'):
    for c in ('MASE48', 'nMAE', 'delta_mase48_pct', 'delta_nmae_pct', 'MASE48_nb21_ref'):
        put('NB35', f"level.{r['family']}.{r['variant']}.{r['window']}.L{r['level']}.{c}", r[c], f'tables/NB35_mase48_by_level.csv:row={i},col={c}')
for i, r in rows('NB35_dm_tests.csv', {'level': 0}):
    for c in ('mean_diff', 'dm_hln', 'p', 'p_holm', 'a_better_significant'):
        put('NB35', f"dm.L0.{r['variant']}.{c}", r[c], f'tables/NB35_dm_tests.csv:row={i},col={c}')
js('NB35', 'a1_helps', 'NB35', 'a1_helps')
js('NB35', 'floor_lower.A1', 'NB35', 'floor_lower.A1')
js('NB35', 'floor_lower.A2', 'NB35', 'floor_lower.A2')
for i, r in rows('NB35_h1_floor.csv'):
    for c in ('p', 'p_lo', 'p_hi', 'sqrt_alpha1', 'sqrt_alpha1_lo', 'sqrt_alpha1_hi', 'W_star_kwh_per_h', 'W_star_kwh_per_h_lo', 'W_star_kwh_per_h_hi',
              'bootstrap_seed', 'criterion_bound', 'floor_lower_than_base'):
        put('NB35', f"floor.{r['variant']}.{c}", r[c], f'tables/NB35_h1_floor.csv:row={i},col={c}')
for i, r in rows('NB35_cold_days.csv'):
    for c in ('MASE48', 'delta_mase48_pct', 'days'):
        put('NB35', f"cold.{r['stratum']}.{r['family']}.{r['variant']}.L{r['level']}.{c}", r[c], f'tables/NB35_cold_days.csv:row={i},col={c}')
for i, r in rows('NB35_cost.csv'):
    for c in ('train_seconds', 'train_time_ratio', 'train_time_increase_pct', 'train_path'):
        put('NB35', f"cost.{r['family']}.{r['variant']}.{r['tag']}.{c}", r[c], f'tables/NB35_cost.csv:row={i},col={c}')
chk('NB35', 'BASE_REPRO.status', 'NB35', 'BASE_REPRO')
js('NB35', 'BASE_REPRO.got', 'NB35', 'base_repro.got')
# ---------------- NB36
for k in ('excluded_households', 'excluded_with_scale', 'excluded_eligible', 'by_reason', 'survivorship_median_delta', 'h2ext_supported'):
    js('NB36', k, 'NB36', k)
for c in ('series', 'a_better', 'a_worse', 'share_a_better', 'sign_p', 'mean_diff', 'boot_lo', 'boot_hi', 'median_a', 'median_b', 'supported'):
    cell('NB36', f'h2ext.{c}', 'NB36_h2ext_test.csv', {'test': 'H2-ext'}, c)
for i, r in rows('NB36_metrics_by_group.csv'):
    for c in ('n_households', 'n_eligible', 'gbm_mase48_median', 'sn48_mase48_median', 'gbm_nmae_pooled', 'sn48_nmae_pooled', 'share_gbm_better',
              'gbm_median_minus_panel'):
        put('NB36', f"group.{r['group']}.{c}", r[c], f'tables/NB36_metrics_by_group.csv:row={i},col={c}')
print({nb: len(v) for nb, v in NUM.items()})
'''))

# ---------------------------------------------------------------- conclusions
CELLS.append(md(r'''
## 4. Câu kết luận đã chốt

Nhánh được chọn bằng mã theo tiêu chí của giao thức, dùng số trong gói. Số được điền nguyên văn vào các chỗ "…".

- Nếu nhánh tính được khác cờ mà chính run đã ghi trong `summary.json`, cả hai nhánh được ghi lại và gắn cờ `AMBIGUOUS`.
- Câu kết luận mà run đã tự in ra cũng được chép kèm.
'''))

CELLS.append(code(r'''
def V(nb, key):
    return NUM.get(nb, {}).get(key, {}).get('value', 'MISSING')


def fill(t, vals):
    if t.count('…') != len(vals):
        raise ValueError((t, vals))
    for v in vals:
        t = t.replace('…', str(v), 1)
    return t


def is_true(x):
    return str(x).strip().lower() in ('true', '1', '1.0')


CONC = {}


def conclude(nb, name, branch, criterion, vals, run_flag, run_sentence=None):
    T = EMBED['templates'][name]
    if branch is None:
        CONC[name] = {'nb': nb, 'branch': 'AMBIGUOUS', 'criterion': criterion, 'sentences': T, 'run_sentence': run_sentence}
        ISSUES.append(('AMBIGUOUS', nb, f'{name}: không xác định được nhánh ({criterion})'))
        return
    if run_flag is not None and bool(run_flag) != (branch == 'yes'):
        CONC[name] = {'nb': nb, 'branch': 'AMBIGUOUS', 'criterion': criterion, 'sentences': T, 'run_sentence': run_sentence,
                      'note': f'nhánh tính lại ({branch}) khác cờ của run ({run_flag})'}
        ISSUES.append(('AMBIGUOUS', nb, f'{name}: nhánh tính lại {branch} khác cờ của run {run_flag}'))
        return
    key = 'one' if 'one' in T else branch
    CONC[name] = {'nb': nb, 'branch': key, 'criterion': criterion, 'sentence': fill(T[key], vals), 'run_sentence': run_sentence}


try:
    hi = float(V('NB29', 'hf2.ci95_hi'))
    b = 'yes' if hi < 0 else 'no'
    vals = [V('NB29', 'hf2.diff'), V('NB29', 'hf2.ci95_lo'), V('NB29', 'hf2.ci95_hi')] if b == 'yes' else [V('NB29', 'hf2.diff')]
    conclude('NB29', 'NB29', b, f'H-F2: ci95_hi = {V("NB29", "hf2.ci95_hi")} < 0 ?', vals, jget('NB29b', 'hf2_supported'), jget('NB29b', 'conclusion'))
except ValueError:
    conclude('NB29', 'NB29', None, 'hf2.ci95_hi MISSING', [], None)
try:
    hd = [(r['seed'], float(r['diff_10_minus_100'])) for _, r in rows('NB31_hdc_test.csv')]
    ok = len(hd) == 3 and all(d <= float(V('NB31', f'hdc.seed{s}.margin')) for s, d in hd)
    worst = [s for s, d in hd if d > 0.005]
    vals = [V('NB31', 'max_diff_10_minus_100'), V('NB31', 'train_time_ratio_100_over_10')] if ok else \
        [', '.join(worst), ', '.join(V('NB31', f'hdc.seed{s}.diff_10_minus_100') for s in worst)]
    conclude('NB31', 'NB31', 'yes' if ok else 'no', 'H-DC: với mọi seed, MASE48(10%) − MASE48(100%) ≤ 0,005', vals, jget('NB31', 'hdc_supported'),
             jget('NB31', 'conclusion'))
except (ValueError, KeyError):
    conclude('NB31', 'NB31', None, 'NB31_hdc_test MISSING', [], None)
try:
    sup = {d: is_true(V('NB32', f'fits.{d}.h1_supported')) for d in ('B1', 'B2')}
    if all(sup.values()):
        vals = [f"{V('NB32', 'fits.B1.p_lo')}; {V('NB32', 'fits.B1.p_hi')}", f"{V('NB32', 'fits.B2.p_lo')}; {V('NB32', 'fits.B2.p_hi')}",
                f"{V('NB32', 'fits.B1.sqrt_alpha1_lo')}; {V('NB32', 'fits.B1.sqrt_alpha1_hi')}", f"{V('NB32', 'fits.B2.sqrt_alpha1_lo')}; {V('NB32', 'fits.B2.sqrt_alpha1_hi')}"]
        b = 'yes'
    else:
        bad = [d for d, v in sup.items() if not v]
        vals = [', '.join(bad), ', '.join(V('NB32', f'fits.{d}.p_hi') for d in bad)]
        b = 'no'
    conclude('NB32', 'NB32', b, 'H1 thỏa ở cả B1 và B2 (p_hi < 1 và sqrt_alpha1_lo > 0)', vals, jget('NB32', 'h1_robust'), jget('NB32', 'conclusion'))
except (ValueError, KeyError):
    conclude('NB32', 'NB32', None, 'NB32_h1_fits MISSING', [], None)
try:
    cond = {r['condition']: (i, r) for i, r in rows('NB33_hht_conditions.csv')}
    ok = len(cond) == 3 and all(is_true(r['ok']) for _, r in cond.values())
    if ok:
        vals = [V('NB33', 'W1.C.speedup_vs_A'), V('NB33', 'W2.C.speedup_vs_A'), V('NB33', 'W2.B.speedup_vs_A')]
    else:
        vals = ['; '.join(f"{k}: value={r['value'] or '-'}, threshold={r['threshold'] or '-'}, S_B={r['S_B'] or '-'}, S_C={r['S_C'] or '-'}, "
                          f"S_D={r['S_D'] or '-'}, ok={r['ok']}" for k, (i, r) in cond.items() if not is_true(r['ok']))]
    conclude('NB33', 'NB33', 'yes' if ok else 'no', 'H-HT: cả ba điều kiện của P5 mục 4 đúng', vals, jget('NB33', 'hht_supported'), jget('NB33', 'conclusion'))
except (ValueError, KeyError):
    conclude('NB33', 'NB33', None, 'NB33_hht_conditions MISSING', [], None)
try:
    w = [(r['variant'], r['boot_hi']) for _, r in rows('NB34_h3_tests.csv', {'method': 'MinT-wls'})]
    ok = len(w) == 5 and all(float(x) < 0 for _, x in w)
    if ok:
        lo_, hi_ = min(w, key=lambda t: float(t[1]))[1], max(w, key=lambda t: float(t[1]))[1]
        vals = [lo_, hi_]
    else:
        bad = [v for v, x in w if float(x) >= 0]
        what = [x for x, cond in (('cỡ lộ', any(v in ('S25', 'S100') for v in bad)), ('cách chia lộ', any(v.startswith('S50') for v in bad))) if cond]
        vals = [', '.join(bad), '(' + ' và '.join(what) + ')']
    conclude('NB34', 'NB34', 'yes' if ok else 'no', 'H3 vững: boot_hi (MinT-wls − base, L3) < 0 ở cả năm biến thể', vals, jget('NB34', 'h3_robust'),
             jget('NB34', 'conclusion'))
except (ValueError, KeyError):
    conclude('NB34', 'NB34', None, 'NB34_h3_tests MISSING', [], None)
try:
    conclude('NB35', 'NB35_EW1', 'yes', 'E-W1 có một câu (không phân nhánh): ΔMASE48 L0 EVAL của GBM_agg+A1 và +A2',
             [V('NB35', 'level.GBM_agg.A1.EVAL.L0.delta_mase48_pct'), V('NB35', 'level.GBM_agg.A2.EVAL.L0.delta_mase48_pct')], None, jget('NB35', 'conclusion_ew1'))
    fl = {v: is_true(V('NB35', f'floor.{v}.floor_lower_than_base')) for v in ('A1', 'A2')}
    b = 'yes' if any(fl.values()) else 'no'
    vals = [V('NB35', 'floor.A1.sqrt_alpha1'), V('NB35', 'floor.A2.sqrt_alpha1')] if b == 'yes' else []
    conclude('NB35', 'NB35_EW2', b, f"Sàn giảm: sqrt_alpha1_hi (A1 hoặc A2) < {V('NB35', 'floor.A1.criterion_bound')}", vals,
             any(bool(x) for x in (jget('NB35', 'floor_lower') or {}).values()), jget('NB35', 'conclusion_ew2'))
except (ValueError, KeyError):
    conclude('NB35', 'NB35_EW2', None, 'NB35 tables MISSING', [], None)
try:
    p_, ab, aw, bh = (float(V('NB36', 'h2ext.sign_p')), int(V('NB36', 'h2ext.a_better')), int(V('NB36', 'h2ext.a_worse')), float(V('NB36', 'h2ext.boot_hi')))
    ok = p_ < 0.05 and ab > aw and bh < 0
    if ok:
        vals = [V('NB36', 'h2ext.series'), f"share_a_better = {V('NB36', 'h2ext.share_a_better')}", V('NB36', 'h2ext.mean_diff'),
                f"{V('NB36', 'h2ext.boot_lo')}; {V('NB36', 'h2ext.boot_hi')}", V('NB36', 'survivorship_median_delta')]
    else:
        vals = [f"a_better = {V('NB36', 'h2ext.a_better')}/{V('NB36', 'h2ext.series')}, sign_p = {V('NB36', 'h2ext.sign_p')}, mean_diff = "
                f"{V('NB36', 'h2ext.mean_diff')}, CI95 [{V('NB36', 'h2ext.boot_lo')}; {V('NB36', 'h2ext.boot_hi')}]"]
    conclude('NB36', 'NB36', 'yes' if ok else 'no', 'H2-ext: sign p < 0,05, đa số hộ GBM tốt hơn, và boot_hi < 0', vals, jget('NB36', 'h2ext_supported'),
             jget('NB36', 'conclusion'))
except (ValueError, KeyError):
    conclude('NB36', 'NB36', None, 'NB36_h2ext_test MISSING', [], None)
for k, c in CONC.items():
    print(k, c['branch'], '|', c.get('sentence', '(hai nhánh)'))
'''))

# ---------------------------------------------------------------- plotdata
CELLS.append(md(r'''
## 5. `plotdata/`: dữ liệu đúng như đã vẽ

Mỗi hình có một CSV, chép từ chính bảng mà notebook gốc dùng để vẽ. Hai trường hợp có thêm phép biến đổi:

- **`NB29_reconciliation_delta`:** ΔMASE48 (%) = 100·(m − base)/base, tính từ cột MASE48 nguyên văn của `NB29_eval_level_wide.csv`, đúng công thức của NB29b.
- **`NB35_floor_comparison`:** W (kWh/h) = 2·sy/n và CV = √(sse/n)/(sy/n), tính từ tổng đủ theo nhóm trong `stages/*_floor.parquet` của run NB35, đúng công thức đã vẽ.
'''))

CELLS.append(code(r'''
PLOT = {}


def save_plot(name, df, nb, note):
    df.to_csv(PACK / 'plotdata' / f'{name}.csv', index=False)
    register(f'plotdata/{name}.csv', nb, SUMMARY.get(NB_SESSIONS[nb][-1], {}).get('run_id', ''))
    PLOT[name] = note


if table('NB29_fold_comparison.csv') is not None:
    t = table('NB29_fold_comparison.csv')
    save_plot('NB29_fold_comparison_mase', t[(t['item'] == 'MASE48_EVAL') & (t['level'] != 'mean_L0_L4')], 'NB29',
              'Các dòng MASE48_EVAL (L0–L4) của NB29_fold_comparison.csv: cột fold1 = panel trái, fold2 = panel phải.')
if table('NB29_eval_level_wide.csv') is not None:
    t = table('NB29_eval_level_wide.csv')
    t = t[(t['window'] == 'EVAL') & (t['h_bucket'] == 'all') & t['model'].isin(['RB_GBM', 'RB_SEL'])][['model', 'reconciler', 'level', 'MASE48']].copy()
    base = t[t['reconciler'] == 'base'].set_index(['model', 'level'])['MASE48']
    t['MASE48_base'] = [base.get((m, l), '') for m, l in zip(t['model'], t['level'])]
    t['delta_pct_as_plotted'] = [100 * (float(a) - float(b)) / float(b) if b != '' else np.nan for a, b in zip(t['MASE48'], t['MASE48_base'])]
    save_plot('NB29_reconciliation_delta', t[t['reconciler'] != 'base'], 'NB29',
              'MASE48 EVAL₂ nguyên văn (NB29_eval_level_wide.csv) và Δ% = 100·(m − base)/base như NB29b đã vẽ (màu cắt ở ±20%).')
if table('NB31_data_curve_seeds.csv') is not None:
    save_plot('NB31_data_curve_seeds', table('NB31_data_curve_seeds.csv'), 'NB31',
              'Trái: mase48_L4_sel theo fraction cho từng seed (đường đậm là trung bình trong NB31_data_curve_summary.csv). Phải: train_seconds theo n_rows; '
              'đường nét đứt T = a + b·n lấy từ NB31_train_time_fit.csv.')
if table('NB32_h1_fits.csv') is not None:
    save_plot('NB32_ci_comparison', table('NB32_h1_fits.csv')[['design', 'p', 'p_lo', 'p_hi', 'sqrt_alpha1', 'sqrt_alpha1_lo', 'sqrt_alpha1_hi']], 'NB32',
              'Khoảng tin cậy của p và √α₁ theo bốn thiết kế (cột *_lo/_hi); điểm là ước lượng.')
if table('NB33_speedups.csv') is not None:
    save_plot('NB33_ht_speedups', table('NB33_speedups.csv')[['workload', 'config', 'speedup_vs_A', 'speedup_lo', 'speedup_hi']], 'NB33',
              'Cột tăng tốc của B, C, D so với A (median), thanh sai số = speedup_lo/hi (min/max).')
if table('NB34_h3_tests.csv') is not None:
    save_plot('NB34_l3_gain_by_variant', table('NB34_h3_tests.csv')[['variant', 'method', 'delta_pct', 'delta_pct_lo', 'delta_pct_hi']], 'NB34',
              'ΔMASE48 (%) ở L3 so với base theo biến thể, kèm khoảng tin cậy bootstrap 95%.')
if table('NB35_mase48_by_level.csv') is not None:
    t = table('NB35_mase48_by_level.csv')
    t = t[(((t['family'] == 'GBM_agg') & (t['level'] != '4')) | ((t['family'] == 'GBM_L4_kwh') & (t['level'] == '4'))) & t['variant'].isin(['A1', 'A2'])]
    save_plot('NB35_gain_by_level', t[['window', 'level', 'family', 'variant', 'variant_label', 'delta_mase48_pct', 'oracle_note']], 'NB35',
              'ΔMASE48 (%) so với gốc theo cấp, SEL và EVAL; L0–L3 từ GBM_agg, L4 từ GBM_L4_kwh. A2 là oracle.')
if SESS.get('NB35') is not None and table('NB35_h1_floor.csv') is not None:
    fr = []
    for v in ('base', 'A1', 'A2'):
        p = SESS['NB35'] / 'stages' / f'kwh_{v}_eval_floor.parquet'
        if p.is_file():
            g = pd.read_parquet(p)
            with np.errstate(divide='ignore', invalid='ignore'):
                W = g['sy'] / g['n']
                cv = np.sqrt(g['sse'] / g['n']) / W
            fr.append(pd.DataFrame({'variant': v, 'group': g['unique_id'], 'N': g['N'], 'n': g['n'], 'sse': g['sse'], 'sy': g['sy'],
                                    'W_kwh_per_h_as_plotted': 2 * W, 'cv_rmse_as_plotted': cv}))
        else:
            ISSUES.append(('MISSING', 'NB35', f'stages/kwh_{v}_eval_floor.parquet không có: dữ liệu điểm của NB35_floor_comparison thiếu'))
    if fr:
        save_plot('NB35_floor_comparison', pd.concat(fr, ignore_index=True), 'NB35',
                  'Điểm: một nhóm NB24 (W = 2·sy/n kWh/h, CV = √(sse/n)/(sy/n)); đường cong và đường chấm √α₁ dùng tham số trong NB35_h1_floor.csv '
                  '(a0 không có trong bảng: đường cong chỉ dựng lại được từ p, √α₁ và W*; xem summaries/NB35_summary.json).')
if table('NB36_excluded_households.csv') is not None:
    t = table('NB36_excluded_households.csv')
    ex = t[(t['eligible'] == 'True') & (t['mase48_gbm_l4'] != '')][['household_hash', 'mase48_gbm_l4']].assign(population='ho_bi_loai_du_dieu_kien')
    parts = [ex]
    if NB23_STORE is not None:
        e = pd.read_parquet(NB23_STORE / 'eval_series.parquet')
        e = e[(e['model'] == 'GBM_L4') & (e['horizon_type'] == 'dayahead') & (e['reconciler'] == 'base') & (e['window'] == 'EVAL')
              & (e['h_bucket'] == 'all') & (e['level'] == 4)]
        parts.append(pd.DataFrame({'household_hash': '', 'mase48_gbm_l4': e['mase48'].dropna().astype(str).to_numpy(), 'population': 'tap_co_dinh'}))
    else:
        ISSUES.append(('MISSING', 'NB36', 'STORE NB23 không gắn: plotdata của NB36_mase_ecdf chỉ có đường của hộ bị loại'))
    save_plot('NB36_mase_ecdf', pd.concat(parts, ignore_index=True), 'NB36',
              'MASE48 GBM_L4 theo hộ: hộ bị loại đủ điều kiện (mã băm) và tập cố định (từ eval_series của STORE23, không mã hộ). ECDF = thứ hạng/n.')
print(sorted(PLOT))
'''))

# ---------------------------------------------------------------- optional section 6
CELLS.append(md(r'''
## 6. (Tùy chọn) Hình "ngày dự báo tốt và kém" của hệ thống cuối D18, sản phẩm A

Nguồn là kho dự báo **đã có** của NB23b (`model = FINAL`, L0–L3 là sản phẩm A) và giá trị thực trong DATA NB18. Quy tắc chọn đã cố định trước:

- **L0:** nMAE theo ngày (48 khe) trên các origin EVAL, bỏ ngày 19/01/2014; chọn ngày nhỏ nhất và lớn nhất (hòa thì lấy ngày sớm hơn).
- **L3:** lộ có MASE48 EVAL bằng trung vị của 89 lộ (số chẵn thì lấy lộ thấp hơn); với lộ đó chọn ngày tốt và kém theo cùng quy tắc.
- Không vẽ cấp hộ.

Không có kho dự báo NB23b hoặc DATA thì mục này là SKIP.
'''))

CELLS.append(code(r'''
import matplotlib
matplotlib.use('Agg')
import matplotlib.pyplot as plt
GOODBAD = None
store_b = Path(SOURCES['NB23b_STORE']) if SOURCES['NB23b_STORE'] else next((d / 'STORE' for d in ALL_DIRS if d.name.startswith('V2_23B_FINAL_')
                                                                         and (d / 'STORE' / 'forecasts').is_dir()), None)
def _data_hash(d):
    try:
        return json.loads((d / 'DATA_MANIFEST.json').read_text(encoding='utf-8')).get('data_files_manifest_sha256')
    except (OSError, ValueError):
        return None


want_data = None
if store_b is not None and (store_b / 'STORE_MANIFEST.json').is_file():
    want_data = json.loads((store_b / 'STORE_MANIFEST.json').read_text(encoding='utf-8')).get('input_data_manifest_sha256')
# DATA NB18 is chosen by the hash the NB23b store was built from (NB29a's fold-2 DATA has the same layout but other dates)
data_d = Path(SOURCES['DATA']) if SOURCES['DATA'] else next((d for d in ALL_DIRS if (d / 'series_all_levels').is_dir() and want_data
                                                            and _data_hash(d) == want_data), None)
print('mục 6: STORE NB23b =', store_b, '| DATA =', data_d, '| hash DATA cần =', want_data)
if store_b is None or data_d is None:
    ISSUES.append(('SKIP', 'NB28b', f"Mục 6 (ngày tốt/kém) SKIP: kho dự báo NB23b {'không có' if store_b is None else 'có'}; DATA NB18 "
                                    f"{'không có' if data_d is None else 'có'} trong các input"))
else:
  try:
      import pyarrow.dataset as pads
      E0, E1, MASK = pd.Timestamp('2013-11-01'), pd.Timestamp('2014-02-27'), pd.Timestamp('2014-01-19')
      es = pd.read_parquet(store_b / 'eval_series.parquet')
      es3 = es[(es['model'] == 'FINAL') & (es['window'] == 'EVAL') & (es['h_bucket'] == 'all') & (es['level'] == 3)].sort_values(['mase48', 'unique_id'])
      k = (len(es3) - 1) // 2
      feeder, feeder_mase = es3['unique_id'].iloc[k], es3['mase48'].iloc[k]
      ids = ['Total', feeder]
      fc = pads.dataset(str(store_b / 'forecasts'), format='parquet', partitioning='hive').to_table(
          filter=(pads.field('model') == 'FINAL') & pads.field('unique_id').isin(ids), columns=['unique_id', 'origin', 'ds', 'h', 'yhat', 'lo80', 'hi80']).to_pandas()
      fc['origin'] = pd.to_datetime(fc['origin'])
      fc = fc[(fc['origin'] >= E0) & (fc['origin'] <= E1) & (fc['origin'] != MASK)]
      act = pads.dataset(str(data_d / 'series_all_levels'), format='parquet', partitioning='hive').to_table(
          filter=pads.field('unique_id').isin(ids), columns=['unique_id', 'ds', 'y']).to_pandas()
      def naive(x):
          x = pd.to_datetime(x)
          return x.dt.tz_convert('UTC').dt.tz_localize(None) if getattr(x.dt, 'tz', None) is not None else x
      for df_ in (fc, act):
          df_['ds'] = naive(df_['ds']).astype('datetime64[us]')
          df_['unique_id'] = df_['unique_id'].astype(str)
      fc['origin'] = naive(fc['origin'])
      j = fc.merge(act, on=['unique_id', 'ds'], how='left')
      j['ae'], j['ay'] = (j['y'] - j['yhat']).abs(), j['y'].abs()
      day = j.dropna(subset=['y', 'yhat']).groupby(['unique_id', 'origin']).agg(sae=('ae', 'sum'), say=('ay', 'sum')).reset_index()
      day['nmae_day'] = day['sae'] / day['say']
      DIAG6 = {'data_dir': str(data_d), 'forecast_ds_range': [str(fc['ds'].min()), str(fc['ds'].max())], 'actual_ds_range': [str(act['ds'].min()), str(act['ds'].max())]}
      DIAG6.update({u: {'forecast_rows': int((fc['unique_id'] == u).sum()), 'actual_rows': int((act['unique_id'] == u).sum()),
                   'joined_with_y': int(((j['unique_id'] == u) & j['y'].notna()).sum()), 'days': int((day['unique_id'] == u).sum())} for u in ids})
      DIAG6['forecast_models_seen'] = sorted(pads.dataset(str(store_b / 'forecasts'), format='parquet', partitioning='hive').to_table(columns=['model'])
                                             .column('model').unique().to_pylist()) if fc.empty else 'FINAL'
      print('Chẩn đoán mục 6:', DIAG6)
      if any(DIAG6[u]['days'] == 0 for u in ids):
          raise LookupError(f'không có ngày nào ghép được dự báo với giá trị thực: {DIAG6}')
      sel, rows_ = {}, []
      for u, lab in (('Total', 'L0'), (feeder, 'L3')):
          d = day[day['unique_id'] == u].sort_values(['nmae_day', 'origin'])
          good = d.iloc[0]
          bad = d.sort_values(['nmae_day', 'origin'], ascending=[False, True]).iloc[0]
          sel[lab] = {'unique_id': u, 'good_day': str(good['origin'].date()), 'good_nmae': float(good['nmae_day']), 'bad_day': str(bad['origin'].date()),
                      'bad_nmae': float(bad['nmae_day']), 'median_daily_nmae': float(d['nmae_day'].median())}
          for kind, r in (('tốt', good), ('kém', bad)):
              g = j[(j['unique_id'] == u) & (j['origin'] == r['origin'])].sort_values('h')
              rows_.append(g.assign(level=lab, kind=kind, nmae_day=r['nmae_day'])[['level', 'kind', 'unique_id', 'origin', 'ds', 'h', 'y', 'yhat', 'lo80', 'hi80', 'nmae_day']])
      pdd = pd.concat(rows_, ignore_index=True)
      fig, axes = plt.subplots(2, 2, figsize=(10, 6))
      for ax, ((lab, kind), g) in zip(axes.ravel(), pdd.groupby(['level', 'kind'], sort=False)):
          ax.fill_between(g['h'], g['lo80'], g['hi80'], color='#2a78d6', alpha=0.2, lw=0, label='khoảng 80% (R28)')
          ax.plot(g['h'], g['y'], color='black', lw=1.6, label='tải thực')
          ax.plot(g['h'], g['yhat'], color='#2a78d6', lw=1.6, label='dự báo A')
          o = pd.Timestamp(g['origin'].iloc[0])
          ax.set_title(f"{lab} — ngày {kind}: {o.date()} ({['T2', 'T3', 'T4', 'T5', 'T6', 'T7', 'CN'][o.dayofweek]}), nMAE = {g['nmae_day'].iloc[0]}", fontsize=8.5)
          ax.set_xlabel('bước h (nửa giờ)'); ax.set_ylabel('kWh / nửa giờ')
      axes[0, 0].legend(fontsize=7.5)
      fig.tight_layout()
      fig.savefig(PACK / 'figures' / 'NB28b_good_bad_days.png', dpi=200, bbox_inches='tight', facecolor='white'); plt.close(fig)
      register('figures/NB28b_good_bad_days.png', 'NB28b', 'V2_23B (kho dự báo)')
      pdd.to_csv(PACK / 'plotdata' / 'NB28b_good_bad_days.csv', index=False)
      register('plotdata/NB28b_good_bad_days.csv', 'NB28b', 'V2_23B (kho dự báo)')
      PLOT['NB28b_good_bad_days'] = 'Ngày "kém" là ngày có sai số lớn nhất trong EVAL, không phải ngày điển hình.'
      GOODBAD = {'L3_feeder': feeder, 'L3_feeder_mase48_EVAL': float(feeder_mase), **{f'{k}.{kk}': vv for k, v in sel.items() for kk, vv in v.items()}}
      put('NB28b', 'good_bad_days', GOODBAD, 'plotdata/NB28b_good_bad_days.csv; eval_series.parquet của NB23b (FINAL, EVAL, L3)')
  except (LookupError, KeyError, ValueError, IndexError) as err:
    GOODBAD = None
    ISSUES.append(('SKIP', 'NB28b', f'Mục 6 SKIP: {type(err).__name__}: {str(err)[:600]}'))
print('mục 6:', 'xong' if GOODBAD else 'SKIP')
'''))

# ---------------------------------------------------------------- documents
CELLS.append(md(r'''
## 7. Các tệp văn bản

Gồm `00_INDEX.md`, `01_PROTOCOL_EXT.md`, `02_DECISIONS.md`, `04_OPEN_ISSUES_EXT.md` và các `README.md`.
'''))

CELLS.append(code(r'''
TAG_COMMIT = re.search(r'commit\s+([0-9a-f]{40})', EMBED['tag_time_txt']).group(1)
TAG_UTC = pd.Timestamp(re.search(r'tagged_utc\s+(\S+)', EMBED['tag_time_txt']).group(1))
nbs = ['NB29', 'NB30', 'NB31', 'NB32', 'NB33', 'NB34', 'NB35', 'NB36']
ts = lambda x: pd.Timestamp(x).tz_convert('UTC') if pd.Timestamp(x).tzinfo else pd.Timestamp(x).tz_localize('UTC')

# deviations / reruns recorded in the evidence
for s, sm in SUMMARY.items():
    res = [st for st in (sm.get('stages') or []) if isinstance(st, dict) and st.get('resumed_from')]
    if res:
        ISSUES.append(('RESUME', s, f"{len(res)} bước dùng lại từ run {sorted({st['resumed_from'] for st in res})}"))
    fails = checks[(checks['session'] == s) & (checks['status'] != 'PASS')]
    for _, c in fails.iterrows():
        ISSUES.append((c['status'], s, f"{c['check_name']} ({c['detail']}): {str(c['value'])[:300]}"))
    if s == 'NB34' and sm.get('base_path') == 'eval_only':
        ISSUES.append(('DEVIATION', s, 'base_path = eval_only: NB21 chỉ lưu booster EVAL-refit; chỉ chấm 119 origin EVAL (P6_NB34_CACH_HIEU điểm 2)'))
    if s == 'NB35':
        ISSUES.append(('DEVIATION', s, f"Cột thời tiết bỏ vì không có trong tệp DarkSky theo giờ: {sm.get('weather_vars_dropped')} (P7 mục 2 cho phép)"))
        ISSUES.append(('DEVIATION', s, 'Bootstrap sàn dùng seed 2024 như P7 viết; NB24 đã dùng seed 24 (P7_NB35_CACH_HIEU điểm 10). Mốc so sánh là số cố định 0,040412.'))
ISSUES.append(('NOT_RUN', 'NB30', 'NB30 (Dataproc, D21) không chạy: sửa đổi A3 (ngân sách). Mã 30a/30b/dataproc giữ trong repo.'))

L = ['# 00_INDEX — Gói bằng chứng mở rộng V2-EXT', '',
     f'Sinh bởi 28b_report_pack_ext.ipynb lúc {datetime.now(timezone.utc).isoformat(timespec="seconds")} (builder commit {EMBED["build_commit"]}). '
     'Mọi số là giá trị nguyên văn từ tệp nguồn; vị trí ở 03_NUMBERS_EXT.json.', '',
     '| Tệp | Nội dung |', '|---|---|',
     '| 01_PROTOCOL_EXT.md | Tag giao thức, giờ tag so với giờ chạy, AMENDMENTS nguyên văn |',
     '| 02_DECISIONS.md | Bảng quyết định D20–D27 và các sửa đổi (phụ lục B) |',
     '| 03_NUMBERS_EXT.json | Số dùng trong báo cáo, kèm nguồn |', '| 04_OPEN_ISSUES_EXT.md | MISSING, FAIL/SKIP, sai lệch, chạy tiếp, NOT_RUN |',
     '| 05_CHECKS.csv | Mọi check của mọi phiên |', '| MANIFEST.csv | Mọi tệp, sha256, notebook và run nguồn |',
     '| tables/, figures/, plotdata/, summaries/, env/ | Bảng, hình, dữ liệu hình, summary.json gốc, môi trường |', '']
for nb in nbs:
    L.append(f'## {nb} — {EMBED["protocol_files"][nb]} ({EMBED["decision"][nb]})')
    L.append('')
    L.append(f'- **Mục đích:** {EMBED["question"][nb]}')
    if not NB_SESSIONS[nb]:
        L += ['- **Trạng thái:** NOT_RUN (sửa đổi A3: không chạy vì ngân sách; D21 để mở).', '']
        continue
    found = [s for s in NB_SESSIONS[nb] if SESS.get(s) is not None]
    status = 'DONE' if len(found) == len(NB_SESSIONS[nb]) else ('PARTIAL' if found else 'NOT_FOUND')
    L.append(f'- **Trạng thái:** {status}' + ('' if status == 'DONE' else f" (thiếu bằng chứng của: {[s for s in NB_SESSIONS[nb] if s not in found]})"))
    for s in NB_SESSIONS[nb]:
        if SESS.get(s) is None:
            extra = f" — run {SUMMARY['NB29b'].get('input_nb29a_run_id')} (theo inputs của NB29b)" if s == 'NB29a' and 'NB29b' in SUMMARY else ''
            L.append(f'- **Phiên {s}:** NOT_FOUND trong các input của gói{extra}')
            continue
        sm, e = SUMMARY[s], ENV.get(s, {})
        g = lambda k: e.get(k) if e.get(k) not in (None, '') else 'không có trong bằng chứng'
        c = checks[checks['session'] == s]['status'].value_counts().to_dict()
        bad = checks[(checks['session'] == s) & (checks['status'] != 'PASS')]['check_name'].tolist()
        L += [f'- **Phiên {s} — run chính thức:** `{sm["run_id"]}`; bắt đầu {sm.get("start_utc")}, kết thúc {sm.get("end_utc")} (UTC); '
              f'commit mã `{sm.get("build_commit")}`; tag đọc được `{sm.get("protocol_tag")}` = `{sm.get("protocol_commit")}`',
              f'  - **Môi trường:** CPU {g("cpu_model")}; lõi logic {g("cores_logical")}; lõi vật lý {g("cores_physical")}; RAM {g("ram_kb")} kB; '
              f'spark_master {g("spark_master")}; driver_memory {g("driver_memory")}; Python {g("python")}; Spark {g("pyspark")}; XGBoost {g("xgboost")}; '
              f'pandas {g("pandas")}; statsforecast {g("statsforecast")}',
              f'  - **Thời gian chạy:** {sm.get("wall_s")} s = {float(sm["wall_s"]) / 60 if sm.get("wall_s") is not None else "?"} phút (wall_s trong summary.json)',
              f'  - **Check:** PASS {c.get("PASS", 0)} / FAIL {c.get("FAIL", 0)} / SKIP {c.get("SKIP", 0)}' + (f'; không PASS: {", ".join(bad)}' if bad else '')]
    for name, cc in CONC.items():
        if cc['nb'] != nb:
            continue
        if cc['branch'] == 'AMBIGUOUS':
            L.append(f'- **Câu kết luận ({name}) — AMBIGUOUS:** {cc.get("note", "")}; tiêu chí: {cc["criterion"]}')
            for b, t in cc['sentences'].items():
                L.append(f'  - nhánh "{b}": {t}')
        else:
            L.append(f'- **Câu kết luận đã chốt ({name}), nhánh "{ {"yes": "nếu ủng hộ", "no": "nếu không", "one": "một câu"}[cc["branch"]] }":** {cc["sentence"]}')
            L.append(f'  - Tiêu chí đã kiểm: {cc["criterion"]}')
        if cc.get('run_sentence'):
            L.append(f'  - Câu run đã in (summary.json, số làm tròn để hiển thị): {cc["run_sentence"]}')
    files = sorted(r for r, m in MAN_ROWS.items() if m['source_nb'] == nb or m['source_nb'] in NB_SESSIONS[nb])
    L.append('- **Tệp trong gói:** ' + ', '.join(f'`{f}`' for f in files))
    L.append('')
(PACK / '00_INDEX.md').write_text('\n'.join(L) + '\n', encoding='utf-8')

P = ['# 01_PROTOCOL_EXT — Khóa giao thức V2-EXT', '', f'- **Tag:** `{EMBED["tag"]}` → commit `{TAG_COMMIT}`',
     f'- **Giờ tag (TAG_TIME.txt):** {TAG_UTC.isoformat()}', '', '```', EMBED['tag_time_txt'].strip(), '```', '',
     '## Giờ tag so với giờ bắt đầu của từng phiên', '', '| Phiên | run_id | Bắt đầu (UTC) | Sau giờ tag? |', '|---|---|---|---|']
for s in PREFIX:
    if SESS.get(s) is None:
        P.append(f'| {s} | NOT_FOUND | – | – |')
        continue
    st = ts(SUMMARY[s]['start_utc'])
    after = st > ts(TAG_UTC)
    P.append(f'| {s} | `{SUMMARY[s]["run_id"]}` | {st.isoformat()} | {"có" if after else "**KHÔNG — bắt đầu trước giờ tag**"} |')
    if not after:
        ISSUES.append(('DEVIATION', s, 'Phiên bắt đầu trước giờ tag v2-ext-protocol'))
P += ['', '## Các sửa đổi (bảng)', '', '| Mã | Ngày trong tiêu đề | Commit (giờ commit) | Notebook | Đã thấy kết quả của notebook đó chưa |', '|---|---|---|---|---|']
AM = []
for m in re.finditer(r'^## (A\d+) — (NB\d\d)[^\n]*?\((\d\d/\d\d/\d{4})[^\n]*$', EMBED['amendments_md'], flags=re.M):
    code_, nbx, paren = m.group(1), m.group(2), m.group(3)
    block = EMBED['amendments_md'][m.end():].split('\n## ')[0]
    seen = re.search(r'Đã thấy kết quả[^:]*:\*\*\s*([^\n]+)', block)
    com = [c for c in EMBED['gitlog']['amendments_commits'] if f'{code_}' in c[2]]
    AM.append({'code': code_, 'nb': nbx.split()[0], 'date': paren.split(',')[0], 'commit': f'{com[-1][0]} ({com[-1][1]})' if com else 'không rõ',
               'seen': seen.group(1).strip() if seen else 'không ghi'})
    P.append(f"| {code_} | {paren.split(',')[0]} | {AM[-1]['commit']} | {AM[-1]['nb']} | {AM[-1]['seen']} |")
P += ['', '## AMENDMENTS.md (nguyên văn)', '', EMBED['amendments_md']]
(PACK / '01_PROTOCOL_EXT.md').write_text('\n'.join(P) + '\n', encoding='utf-8')

D = ['# 02_DECISIONS — Quyết định và sửa đổi của V2-EXT (phụ lục B)', '',
     '| Mã | Thời điểm (UTC) | Nội dung quyết định | Chốt trước khi chạy? | Đã thấy kết quả khi quyết định? | Ghi chú |', '|---|---|---|---|---|---|']
for nb in nbs:
    sessions = [s for s in NB_SESSIONS[nb] if SESS.get(s) is not None]
    first = min((ts(SUMMARY[s]['start_utc']) for s in sessions), default=None)
    pre = 'NOT_RUN' if not NB_SESSIONS[nb] else ('có' if first is not None and ts(TAG_UTC) < first else ('không rõ' if first is None else 'KHÔNG'))
    ch = EMBED['gitlog']['cach_hieu'][nb]
    note = f"Cách hiểu {ch['file']} commit lần đầu {ch['first_commit_time']}"
    if first is not None and ch['first_commit_time']:
        note += f" ({'trước' if ts(ch['first_commit_time']) < first else 'SAU'} phiên đầu {first.isoformat()})"
        later = [c for c in ch['commits'] if ts(c[1]) >= first]
        if later:
            note += f"; có {len(later)} commit cách hiểu sau giờ bắt đầu phiên đầu: {[c[0] for c in later]}"
    D.append(f"| {EMBED['decision'][nb]} ({nb}) | {TAG_UTC.isoformat()} (tag) | {EMBED['question'][nb]} — giao thức {EMBED['protocol_files'][nb]} | {pre} | "
             f"{'không (giao thức gắn tag trước mọi phiên)' if pre == 'có' else pre} | {'NOT_RUN — sửa đổi A3' if nb == 'NB30' else note} |")
for a in AM:
    D.append(f"| {a['code']} ({a['nb']}) | {a['commit']} | xem 01_PROTOCOL_EXT.md, AMENDMENTS.md mục {a['code']} | có (ghi trong sửa đổi) | {a['seen']} | |")
(PACK / '02_DECISIONS.md').write_text('\n'.join(D) + '\n', encoding='utf-8')
'''))

# ---------------------------------------------------------------- final
CELLS.append(md(r'''
## 8. Đối chiếu với `REPORT_PACK_20261112`, README, `03_NUMBERS_EXT.json`, `04_OPEN_ISSUES_EXT.md`, `MANIFEST.csv`, kiểm tra cuối và nén
'''))

CELLS.append(code(r'''
# cross-check with the earlier pack (H1 of NB24, as reused by NB32 and NB35)
if REPORT_PACK is not None:
    old = json.loads((REPORT_PACK / '03_NUMBERS.json').read_text(encoding='utf-8'))
    old_n = {x['key']: x['value'] for x in old.get('numbers', [])}
    pairs = [('h1.p', 'NB32', 'fits.NB24.p'), ('h1.p_lo', 'NB32', 'fits.NB24.p_lo'), ('h1.p_hi', 'NB32', 'fits.NB24.p_hi'), ('h1.sqrt_a1', 'NB32', 'fits.NB24.sqrt_alpha1'),
             ('h1.sqrt_a1', 'NB35', 'floor.NB24.sqrt_alpha1'), ('h1.sqrt_a1_lo', 'NB35', 'floor.NB24.sqrt_alpha1_lo')]
    for ok_key, nb, k in pairs:
        a, b = old_n.get(ok_key), V(nb, k)
        put('CROSSCHECK', f'{ok_key}=={nb}.{k}', {'report_pack_20261112': a, 'ext': b, 'equal': a == b},
            f'REPORT_PACK_20261112/03_NUMBERS.json:{ok_key}; {NUM.get(nb, {}).get(k, {}).get("source")}')
        if a != b:
            ISSUES.append(('CROSSCHECK', nb, f'{ok_key}: gói cũ {a} ≠ {b}'))
else:
    ISSUES.append(('MISSING', 'NB28b', 'REPORT_PACK_20261112 không gắn: bỏ đối chiếu với gói cũ'))

for sub, desc in (('tables', 'Bảng chép nguyên văn từ thư mục run (mục "Đầu ra" của giao thức; tệp phụ dùng làm nguồn số có đánh dấu).'),
                  ('figures', 'Hình PNG gốc (300 dpi); NB28b_good_bad_days.png do mục 6 vẽ (nếu có).'),
                  ('plotdata', 'Dữ liệu đúng như đã vẽ, mỗi hình một CSV.')):
    R = [f'# {sub}/', '', desc, '', '| Tệp | Mô tả | run_id nguồn |', '|---|---|---|']
    for f in sorted((PACK / sub).iterdir()):
        if f.name == 'README.md':
            continue
        m = MAN_ROWS.get(f'{sub}/{f.name}', {})
        nbk = re.match(r'(NB\d\db?)', f.name)
        d_ = PLOT.get(f.stem, '') if sub == 'plotdata' else ('phụ: nguồn số của 03_NUMBERS_EXT.json' if nbk and f.name in EXTRA_TABLES.get(nbk.group(1)[:4], [])
                                                              else f'đầu ra theo giao thức {EMBED["protocol_files"].get(nbk.group(1)[:4], "") if nbk else ""}')
        if sub == 'figures' and f.name == 'NB28b_good_bad_days.png':
            d_ = PLOT.get('NB28b_good_bad_days', '')
        R.append(f'| {f.name} | {d_} | {m.get("source_run_id", "")} |')
    (PACK / sub / 'README.md').write_text('\n'.join(R) + '\n', encoding='utf-8')
    register(f'{sub}/README.md', 'NB28b', '')

numbers = {'generated_by': '28b_report_pack_ext.ipynb', 'rule': 'value = giá trị nguyên văn (ô CSV đọc dạng chuỗi; JSON giữ kiểu); source = tệp trong gói:vị trí',
           'conclusions': CONC, **NUM}
(PACK / '03_NUMBERS_EXT.json').write_text(json.dumps(numbers, ensure_ascii=False, indent=1, default=str), encoding='utf-8')
register('03_NUMBERS_EXT.json', 'ALL', 'ALL')

# check 1: protocol outputs present
miss_out = []
for nb, files in EMBED['outputs'].items():
    if not any(SESS.get(s) is not None for s in NB_SESSIONS[nb]):
        continue
    for f in files:
        sub = 'figures' if f.endswith('.png') else 'tables'
        if not (PACK / sub / f).is_file():
            miss_out.append({'nb': nb, 'file': f})
            ISSUES.append(('MISSING', nb, f'Tệp đầu ra theo giao thức không có trong gói: {f}'))
print('Tệp đầu ra theo giao thức bị thiếu:'); print(pd.DataFrame(miss_out) if miss_out else 'không thiếu')

O = ['# 04_OPEN_ISSUES_EXT — Việc mở, số thiếu, sai lệch', '']
for kind in ('NOT_RUN', 'MISSING', 'FAIL', 'SKIP', 'DEVIATION', 'RESUME', 'RUN', 'AMBIGUOUS', 'CROSSCHECK', 'SIZE'):
    items = [i for i in ISSUES if i[0] == kind]
    if items:
        O += [f'## {kind}', ''] + [f'- **{nb}:** {txt}' for _, nb, txt in items] + ['']
(PACK / '04_OPEN_ISSUES_EXT.md').write_text('\n'.join(O) + '\n', encoding='utf-8')
register('04_OPEN_ISSUES_EXT.md', 'ALL', 'ALL')
for f in ('00_INDEX.md', '01_PROTOCOL_EXT.md', '02_DECISIONS.md'):
    register(f, 'ALL', 'ALL')

# check 2: privacy scan
pat = re.compile(r'MAC\d{6}')
viol = [str(f.relative_to(PACK)) for f in PACK.rglob('*') if f.is_file() and f.suffix in ('.md', '.csv', '.json', '.txt')
        and pat.search(f.read_text(encoding='utf-8', errors='ignore'))]
if viol:
    raise RuntimeError(f'Mã hộ gốc (MAC + 6 số) xuất hiện trong: {viol}')
print('Quét MAC\\d{6}: không có')

# check 3: every source points into the pack
bad_src = []
for nb, d in NUM.items():
    for k, v in d.items():
        src = str(v['source']).split(':')[0].split(';')[0].strip()
        if v['value'] != 'MISSING' and not (PACK / src).exists() and not src.startswith('REPORT_PACK_20261112') and nb != 'NB28b':
            bad_src.append((nb, k, src))
print('Khóa có nguồn không nằm trong gói:', bad_src[:20] if bad_src else 'không có')
if bad_src:
    ISSUES.append(('MISSING', 'NB28b', f'{len(bad_src)} khóa có nguồn ngoài gói: {bad_src[:10]}'))
    (PACK / '04_OPEN_ISSUES_EXT.md').write_text('\n'.join(O + ['## SOURCE', ''] + [f'- {x}' for x in bad_src]) + '\n', encoding='utf-8')

man = [{'path': str(f.relative_to(PACK)).replace('\\', '/'), 'bytes': f.stat().st_size, 'sha256': sha(f),
        **MAN_ROWS.get(str(f.relative_to(PACK)).replace('\\', '/'), {'source_nb': '', 'source_run_id': ''})}
       for f in sorted(PACK.rglob('*')) if f.is_file()]
pd.DataFrame(man, columns=['path', 'bytes', 'sha256', 'source_nb', 'source_run_id']).to_csv(PACK / 'MANIFEST.csv', index=False)

zpath = Path(OUTPUT_ROOT) / f'{PACK_NAME}.zip'
with zipfile.ZipFile(zpath, 'w', zipfile.ZIP_DEFLATED) as z:
    for f in sorted(PACK.rglob('*')):
        if f.is_file():
            z.write(f, f'{PACK_NAME}/{f.relative_to(PACK).as_posix()}')
for f in sorted(PACK.rglob('*')):
    print(('  ' * (len(f.relative_to(PACK).parts) - 1)) + f.name + ('/' if f.is_dir() else f'  ({f.stat().st_size} B)'))
total = sum(f.stat().st_size for f in PACK.rglob('*') if f.is_file())
print(f'Tổng gói: {total / 1e6:.2f} MB | zip: {zpath.resolve()} ({zpath.stat().st_size / 1e6:.2f} MB)')
print('Mục mở:', len(ISSUES))
'''))

notebook = {'cells': CELLS,
            'metadata': {'kernelspec': {'display_name': 'Python 3', 'language': 'python', 'name': 'python3'}, 'language_info': {'name': 'python'}},
            'nbformat': 4, 'nbformat_minor': 5}
for i, cell in enumerate(notebook['cells']):
    cell['id'] = f'nb28b-{i:02d}'
TARGET.write_text(json.dumps(notebook, ensure_ascii=False, indent=1) + '\n', encoding='utf-8')
print('Wrote', TARGET, '| tag', TAG_COMMIT, '| build', BUILD_COMMIT, '| outputs', {k: len(v) for k, v in OUTPUTS.items()})
