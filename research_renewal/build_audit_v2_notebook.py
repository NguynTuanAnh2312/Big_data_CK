"""Build 17_audit_panel_protocol_cpu.ipynb (V2 forecast factory, phase 0: clock, IDs, panel, exogenous sources)."""

import json
import pprint
from pathlib import Path

HERE = Path(__file__).resolve().parent
TARGET = HERE / '17_audit_panel_protocol_cpu.ipynb'
PROTOCOL = json.loads((HERE / 'protocol_v2.json').read_text(encoding='utf-8'))


def md(text):
    return {'cell_type': 'markdown', 'metadata': {}, 'source': text.strip('\n')}


def code(text):
    return {'cell_type': 'code', 'metadata': {}, 'execution_count': None, 'outputs': [], 'source': text.strip('\n')}


CELLS = []
CELLS.append(md(r'''
# NB17 — Kiểm toán dữ liệu, panel cố định và giao thức V2 (chỉ CPU)

Đây là notebook **Pha 0** của nhà máy dự báo V2 (`Thiết kế hệ thống dự báo.md`, mục 9). Notebook trả lời mọi câu hỏi dữ liệu còn mở và dựng **panel cố định** theo quy tắc trong `protocol_v2.json`. Quy tắc này được viết ra trước khi đếm. Notebook chỉ đọc dữ liệu, không huấn luyện mô hình và không đọc bất kỳ dự báo nào.

| Mã | Câu hỏi | Cách trả lời |
|---|---|---|
| A1 | Nhãn giờ là GMT cố định hay giờ địa phương London? | Đếm số nửa giờ mỗi công tơ trong 4 ngày đổi giờ. Nếu là giờ địa phương thì phải có ngày 46 hoặc 50 dòng |
| A2 | Như A1, kiểm bằng hành vi | So hồ sơ tải buổi sáng của tuần trước và tuần sau mỗi lần đổi giờ. Với nhãn GMT, hồ sơ phải dịch khoảng **+2 bước vào mùa xuân và −2 bước vào mùa thu**. Với nhãn giờ địa phương thì không dịch. Có thêm cặp tuần đối chứng không đổi giờ |
| A3 | Nhãn đánh dấu đầu hay cuối khoảng? | Xem các nhãn của ngày cuối cùng 28/02/2014 |
| B | Lưới nửa giờ và bản ghi trùng trên Silver | Đếm |
| C | Đối soát ID: `informations_households` so với Silver; ACORN và stdorToU | So sánh tập hợp, bảng chéo; xuất `household_dims.csv` cho Gold-V2 |
| D | **Panel cố định**: hộ có độ phủ ≥95% trên cửa sổ 01/09/2013–27/02/2014 và mọi khoảng trống ≤2 khe | Spark window; xuất `panel.parquet`; đếm số hộ bị loại **chỉ vì cửa sổ EVAL** (thiên lệch sống sót) |
| E | Ngày lễ England, đối chiếu với gói `holidays` | Xuất `calendar_holidays.csv` |
| F | Thời tiết DarkSky: phạm vi, giờ thiếu hoặc trùng quanh ngày đổi giờ, giá trị null | Quyết định múi giờ của cột `time` |
| G | Tariffs.xlsx: cột, số dòng năm 2013 (kỳ vọng 17.520) và múi giờ của sự kiện giá | Phản ứng tải của hộ ToU quanh mốc High, tách mùa BST và GMT |

### Đầu vào trên Kaggle

1. **NB01 DATA** (bắt buộc): `DATA_MANIFEST.json` và thư mục `silver`. Notebook tự nhận diện bằng hash manifest.
2. **Smart meters in London** của `jeanmidev` (khuyến nghị). Cần các tệp `informations_households.csv`, `uk_bank_holidays.csv` và `weather_hourly_darksky.csv`. Thiếu tệp nào thì mục tương ứng ghi `SKIPPED`.
3. **Tariffs.xlsx** từ London Datastore (tùy chọn). Đây là mục G.

Không cần GPU. Thời gian dự kiến 15–30 phút trên CPU Kaggle 4 lõi. Mục B đếm bản ghi trùng trên toàn bộ 167,8 triệu dòng, nên là bước tốn nhất.

Các câu hỏi đã có câu trả lời từ bằng chứng V1, gồm 5.560 dòng `Null`, 0 timestamp lệch lưới, 0 header lặp và 115.453 dòng trùng đã gộp, được ghi trong `PROTOCOL_V2.md` và không chạy lại ở đây.
'''))

CELLS.append(code(r'''
import importlib.util, subprocess, sys
for package, spec in [('pyspark', 'pyspark==4.0.4'), ('pyarrow', 'pyarrow'), ('pandas', 'pandas'),
                      ('matplotlib', 'matplotlib'), ('openpyxl', 'openpyxl'), ('holidays', 'holidays'), ('IPython', 'IPython')]:
    if importlib.util.find_spec(package) is None:
        subprocess.check_call([sys.executable, '-m', 'pip', 'install', '-q', spec])
print('Python', sys.version)
'''))

CELLS.append(md(r'''
## Cấu hình

`PANEL` và `TRANSITIONS` được chép nguyên từ `protocol_v2.json`. Cửa sổ panel tính theo `ts_end`: từ 01/09/2013 00:30 đến 28/02/2014 00:00, tức đúng 8.640 khe, cùng quy ước nhãn cuối khoảng của hợp đồng thời gian.
'''))

CELLS.append(code('''
CONFIG = {
    'input_root': '/kaggle/input',
    'output_root': '/kaggle/working',
    'silver_root': '',                     # để trống: tự tìm DATA NB01 theo hash manifest
    'expected_silver_rows': 167811461,     # đặt None khi chạy dữ liệu kiểm thử
    'spark_master': 'local[4]',
    'driver_memory': '12g',
    'shuffle_partitions': 64,
    'check_duplicates': True,              # groupBy (công tơ, nhãn) trên toàn Silver, vài phút
    'panel_min_households': 4500,          # dưới ngưỡng này: giao thức cho phép nới độ phủ xuống 90%%
}
NB01_DATA_FILES_MANIFEST_SHA256 = '25bf7c8dc55a1b85e25f7a4098afb3d24c277141a5e05bfdce13433fb68d3566'
TRANSITIONS = %s
PANEL = %s
''' % (json.dumps(PROTOCOL['clock_transitions'], ensure_ascii=False),
       pprint.pformat(PROTOCOL['panel'], width=110, sort_dicts=False))))

CELLS.append(md(r'''
## Khởi tạo Spark, đọc Silver, tìm các tệp phụ
'''))

CELLS.append(code(r'''
from datetime import datetime, timezone, timedelta
from pathlib import Path
import hashlib, json, platform, shutil, time, zipfile
import numpy as np
import pandas as pd
import matplotlib
import matplotlib.pyplot as plt
from IPython.display import display, FileLink
from pyspark.sql import SparkSession, functions as F, Window
import pyspark


def locate_silver():
    if CONFIG['silver_root']:
        root = Path(CONFIG['silver_root'])
        return root / 'silver' if (root / 'silver').is_dir() else root
    found = []
    for manifest in Path(CONFIG['input_root']).rglob('DATA_MANIFEST.json'):
        try:
            value = json.loads(manifest.read_text(encoding='utf-8'))
        except (ValueError, OSError):
            continue
        if value.get('data_files_manifest_sha256') == NB01_DATA_FILES_MANIFEST_SHA256 and (manifest.parent / 'silver').is_dir():
            found.append(manifest.parent / 'silver')
    if len(found) != 1:
        raise ValueError('Cần đúng một DATA NB01 đã nghiệm thu; tìm thấy: ' + str(found))
    return found[0]


def find_input(*names):
    wanted = {n.lower() for n in names}
    hits = sorted(p for p in Path(CONFIG['input_root']).rglob('*') if p.is_file() and p.name.lower() in wanted)
    if len(hits) > 1:
        print('Nhiều tệp khớp, dùng tệp đầu:', [str(h) for h in hits])
    return hits[0] if hits else None


run_id = 'V2_17_AUDIT_PANEL_' + datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%SZ')
out = Path(CONFIG['output_root']) / run_id
(out / 'tables').mkdir(parents=True)
(out / 'figures').mkdir()
scratch = Path(CONFIG['output_root']) / (run_id + '_spark_scratch')
scratch.mkdir()

silver_path = locate_silver()
inputs = {'households': find_input('informations_households.csv'),
          'holidays': find_input('uk_bank_holidays.csv'),
          'weather': find_input('weather_hourly_darksky.csv'),
          'tariffs': find_input('Tariffs.xlsx', 'tariffs.xlsx', 'Tariffs.csv', 'tariffs.csv')}
print('Silver:', silver_path)
for k, v in inputs.items():
    print(f'{k:>10}:', v if v else 'KHÔNG CÓ -> mục tương ứng SKIPPED')

spark = (SparkSession.builder.master(CONFIG['spark_master']).appName('NB17_audit_v2')
         .config('spark.driver.memory', CONFIG['driver_memory'])
         .config('spark.sql.shuffle.partitions', str(CONFIG['shuffle_partitions']))
         .config('spark.sql.session.timeZone', 'UTC')
         .config('spark.local.dir', str(scratch))
         .getOrCreate())
spark.sparkContext.setLogLevel('ERROR')
print('Spark', spark.version)

query_seconds, verdicts, checks = {}, {}, []


def timed(name, action):
    start = time.perf_counter()
    result = action()
    query_seconds[name] = round(time.perf_counter() - start, 2)
    print(f'[{name}] {query_seconds[name]} s')
    return result


def check(label, ok, detail=''):
    checks.append({'check': label, 'status': 'PASS' if ok else 'FAIL', 'detail': str(detail)})
    print(('PASS ' if ok else 'FAIL ') + label, detail)


def save_table(frame, name):
    frame.to_csv(out / 'tables' / (name + '.csv'), index=False, encoding='utf-8')


def save_figure(fig, name):
    fig.savefig(out / 'figures' / (name + '.png'), dpi=150, bbox_inches='tight')
    plt.show()
    plt.close(fig)


def ntz(text):
    return F.expr(f"TIMESTAMP_NTZ'{text}'")


PRIVACY_K = 5
INK, INK2, GRID = '#1f2328', '#59636e', '#e6e8eb'
BLUE, ORANGE, GREEN, PURPLE = '#2a78d6', '#eb6834', '#2f9e6e', '#8a5cd1'
plt.rcParams.update({'axes.spines.top': False, 'axes.spines.right': False, 'axes.edgecolor': INK2,
                     'axes.grid': True, 'grid.color': GRID, 'grid.linewidth': 0.8, 'font.size': 9.5})

silver = spark.read.parquet(str(silver_path)).select('meter_id', F.col('source_timestamp').alias('ts'),
                                                     F.col('energy_kwh').alias('kwh'), 'tariff')
base = timed('B_rows', lambda: silver.agg(F.count('*').alias('rows'), F.countDistinct('meter_id').alias('meters'),
                                         F.min('ts').alias('first'), F.max('ts').alias('last')).first().asDict())
print(base)
if CONFIG['expected_silver_rows'] is not None:
    check('SILVER_ROWS', base['rows'] == CONFIG['expected_silver_rows'], base['rows'])
'''))

# ------------------------------------------------------------------ A1
CELLS.append(md(r'''
## A1 — Số nửa giờ mỗi công tơ trong ngày đổi giờ

Nếu nhãn là giờ địa phương thì ngày sang BST chỉ có 46 nửa giờ và ngày về GMT có 50. Nếu nhãn là GMT cố định thì mọi ngày đều có tối đa 48. Bảng so sánh ngày đổi giờ với ngày liền trước và liền sau.
'''))

CELLS.append(code(r'''
days = sorted({(pd.Timestamp(t['date']) + pd.Timedelta(days=k)).strftime('%Y-%m-%d') for t in TRANSITIONS for k in (-1, 0, 1)})
per_day = (silver.withColumn('d', F.date_format('ts', 'yyyy-MM-dd')).filter(F.col('d').isin(days))
           .groupBy('meter_id', 'd').count().groupBy('d', 'count').agg(F.count('*').alias('meter_days')))
a1 = timed('A1_transition_days', lambda: per_day.toPandas())
kind = {t['date']: t['kind'] for t in TRANSITIONS}
rows = []
for d, g in a1.groupby('d'):
    n = dict(zip(g['count'], g['meter_days']))
    total = sum(n.values())
    rows.append({'date': d, 'role': kind.get(d, 'ngày lân cận'), 'meter_days': total,
                 'n48': n.get(48, 0), 'n46': n.get(46, 0), 'n50': n.get(50, 0),
                 'over48': sum(v for c, v in n.items() if c > 48),
                 'under48_not46': sum(v for c, v in n.items() if c < 48 and c != 46)})
a1t = pd.DataFrame(rows).sort_values('date')
save_table(a1t, 'A1_transition_day_counts')
display(a1t)
on_t = a1t[a1t['role'] != 'ngày lân cận']
local_signature = int(on_t['n46'].sum() + on_t['n50'].sum() + on_t['over48'].sum())
neigh = a1t[a1t['role'] == 'ngày lân cận']
verdicts['A1_meter_days_with_46_or_50_or_over48_on_transition_days'] = local_signature
verdicts['A1_share_48_on_transition_days'] = float(on_t['n48'].sum() / max(on_t['meter_days'].sum(), 1))
verdicts['A1_share_48_on_neighbour_days'] = float(neigh['n48'].sum() / max(neigh['meter_days'].sum(), 1))
print('Dấu hiệu giờ địa phương (46/50/>48) trong ngày đổi giờ:', local_signature)
'''))

# ------------------------------------------------------------------ A2
CELLS.append(md(r'''
## A2 — Hồ sơ tải dịch theo đồng hồ sinh hoạt

Người dân sinh hoạt theo đồng hồ treo tường. Nếu nhãn là GMT, sau khi sang BST giờ thức dậy (ví dụ 07:00 BST) rơi vào 06:00 trên nhãn. Khi đó hồ sơ sau phải khớp với hồ sơ trước dịch **+2 bước**, tức `sau[k] ≈ trước[k+2]`, và mùa thu dịch **−2**. Nếu nhãn là giờ địa phương thì độ dịch bằng 0.

Notebook chỉ dùng ngày thường (thứ Hai–thứ Sáu), 7 ngày trước và 7 ngày sau, bỏ chính ngày đổi giờ. Công tơ phải có đủ 48 nửa giờ trong cả hai tuần. Hồ sơ mỗi công tơ được chia cho mức trung bình của chính nó trước khi lấy trung bình. Độ dịch được ước lượng trên cửa sổ đường dốc buổi sáng 04:00–11:00 theo nhãn, có nội suy parabol để lấy giá trị lẻ. Có thêm một **đối chứng** so hai tuần liền nhau cách ngày đổi giờ 3 tuần, khi đó độ dịch phải gần 0.
'''))

CELLS.append(code(r'''
RAMP = list(range(8, 23))    # 04:00..11:00 theo nhãn nguồn
SHIFTS = list(range(-4, 5))


def week_profiles(before_start, after_start):
    b0, a0 = pd.Timestamp(before_start), pd.Timestamp(after_start)
    lo, hi = b0, a0 + pd.Timedelta(days=7)
    tag = (F.when((F.col('ts') >= ntz(str(b0))) & (F.col('ts') < ntz(str(b0 + pd.Timedelta(days=7)))), 'before')
            .when((F.col('ts') >= ntz(str(a0))) & (F.col('ts') < ntz(str(a0 + pd.Timedelta(days=7)))), 'after'))
    q = (silver.filter((F.col('ts') >= ntz(str(lo))) & (F.col('ts') < ntz(str(hi))))
         .filter(F.dayofweek('ts').between(2, 6)).withColumn('tag', tag).filter(F.col('tag').isNotNull())
         .withColumn('slot', F.hour('ts') * 2 + (F.minute('ts') / 30).cast('int'))
         .groupBy('meter_id', 'tag', 'slot').agg(F.avg('kwh').alias('kwh')))
    p = q.toPandas()
    wide = p.pivot_table(index=['meter_id', 'tag'], columns='slot', values='kwh')
    wide = wide.dropna()
    both = wide.reset_index().groupby('meter_id')['tag'].nunique()
    keep = both[both == 2].index
    wide = wide.loc[wide.index.get_level_values(0).isin(keep)]
    level = wide.mean(axis=1)
    wide = wide[level > 0].div(level[level > 0], axis=0)
    prof = wide.groupby(level='tag').mean()
    return prof.loc['before'].to_numpy(), prof.loc['after'].to_numpy(), len(keep)


def estimate_shift(before, after, slots=RAMP):
    err = []
    for s in SHIFTS:
        err.append(float(np.mean([(after[k] - before[(k + s) % 48]) ** 2 for k in slots])))
    i = int(np.argmin(err))
    frac = 0.0
    if 0 < i < len(err) - 1:
        denom = err[i - 1] - 2 * err[i] + err[i + 1]
        frac = 0.5 * (err[i - 1] - err[i + 1]) / denom if denom > 0 else 0.0
    return SHIFTS[i] + frac, err


rows, curves = [], {}
for t in TRANSITIONS:
    d = pd.Timestamp(t['date'])
    for design, b, a in [('đổi giờ', d - pd.Timedelta(days=7), d + pd.Timedelta(days=1)),
                         ('đối chứng', d - pd.Timedelta(days=28), d - pd.Timedelta(days=21))]:
        before, after, n = timed(f"A2_{t['date']}_{design}", lambda b=b, a=a: week_profiles(b, a))
        s, err = estimate_shift(before, after)
        s_full, _ = estimate_shift(before, after, range(48))
        expected_gmt = 2 if t['kind'] == 'spring_forward' else -2
        rows.append({'transition': t['date'], 'kind': t['kind'], 'design': design, 'meters': n,
                     'shift_ramp_steps': round(s, 2), 'shift_full_day_steps': round(s_full, 2),
                     'expected_if_GMT': expected_gmt if design == 'đổi giờ' else 0, 'expected_if_local': 0})
        curves[(t['date'], design)] = (before, after)
a2 = pd.DataFrame(rows)
save_table(a2, 'A2_behavioural_shift')
display(a2)

tr = a2[a2['design'] == 'đổi giờ']
ctrl = a2[a2['design'] == 'đối chứng']
gmt_like = all(np.sign(r.shift_ramp_steps) == np.sign(r.expected_if_GMT) and abs(r.shift_ramp_steps) >= 1.0 for r in tr.itertuples())
local_like = all(abs(r.shift_ramp_steps) <= 0.75 for r in tr.itertuples())
controls_flat = all(abs(r.shift_ramp_steps) <= 0.75 for r in ctrl.itertuples())
verdicts['A2_transition_shifts'] = dict(zip(tr['transition'], tr['shift_ramp_steps']))
verdicts['A2_control_shifts'] = dict(zip(ctrl['transition'], ctrl['shift_ramp_steps']))
verdicts['A2_controls_flat'] = bool(controls_flat)

fig, axes = plt.subplots(1, len(TRANSITIONS), figsize=(3.2 * len(TRANSITIONS), 3.4), sharey=True)
hours = np.arange(48) / 2
for ax, t in zip(np.atleast_1d(axes), TRANSITIONS):
    before, after = curves[(t['date'], 'đổi giờ')]
    ax.plot(hours, before, color=BLUE, lw=1.8, label='7 ngày thường trước')
    ax.plot(hours, after, color=ORANGE, lw=1.8, label='7 ngày thường sau')
    ax.axvspan(4, 11, color=GRID, alpha=0.6, lw=0)
    s = a2[(a2.transition == t['date']) & (a2.design == 'đổi giờ')]['shift_ramp_steps'].iloc[0]
    ax.set_title(f"{t['date']} ({'sang BST' if t['kind'] == 'spring_forward' else 'về GMT'})\nđộ dịch ước lượng {s:+.2f} bước".replace('.', ','), fontsize=9)
    ax.set_xticks([0, 6, 12, 18, 24])
    ax.set_xlabel('Giờ theo nhãn nguồn')
np.atleast_1d(axes)[0].set_ylabel('Tải / trung bình của công tơ')
np.atleast_1d(axes)[0].legend(loc='upper left', frameon=False, fontsize=8)
fig.suptitle('A2 — Hồ sơ ngày thường trước và sau đổi giờ (vùng xám: cửa sổ ước lượng 04:00–11:00)', fontsize=10.5)
fig.tight_layout()
save_figure(fig, 'A2_transition_profiles')
'''))

# ------------------------------------------------------------------ A3/B
CELLS.append(md(r'''
## A3 và B — Nhãn của ngày cuối, lưới nửa giờ, bản ghi trùng

Theo tài liệu 4TU, mỗi giá trị là kWh của nửa giờ **trước** nhãn. Nếu đúng như vậy, ngày 28/02/2014 chỉ có nhãn 00:00, ứng với khoảng 23:30–24:00 của ngày 27. Đây là bằng chứng *phù hợp* với quy ước nhãn cuối khoảng, không phải bằng chứng chứng minh.
'''))

CELLS.append(code(r'''
last_day = timed('A3_last_day', lambda: silver.filter(F.col('ts') >= ntz('2014-02-27 22:00:00'))
                 .groupBy(F.date_format('ts', 'yyyy-MM-dd HH:mm').alias('label'))
                 .agg(F.count('*').alias('rows'), F.countDistinct('meter_id').alias('meters')).orderBy('label').toPandas())
display(last_day)
save_table(last_day, 'A3_last_labels')
labels_on_last_day = last_day[last_day['label'].str.startswith('2014-02-28')]['label'].tolist()
verdicts['A3_labels_on_2014_02_28'] = labels_on_last_day

grid = timed('B_grid', lambda: silver.agg(
    F.sum(((~F.minute('ts').isin(0, 30)) | (F.second('ts') != 0)).cast('long')).alias('off_grid'),
    F.sum((F.col('kwh') < 0).cast('long')).alias('negative'),
    F.sum(F.col('kwh').isNull().cast('long')).alias('null_kwh')).first().asDict())
print(grid)
check('B_OFF_GRID_ZERO', grid['off_grid'] == 0, grid)
check('B_NO_NEGATIVE_OR_NULL', grid['negative'] == 0 and grid['null_kwh'] == 0, grid)
if CONFIG['check_duplicates']:
    dups = timed('B_duplicates', lambda: silver.groupBy('meter_id', 'ts').count().filter('count > 1').count())
    check('B_UNIQUE_METER_LABEL', dups == 0, dups)
    verdicts['B_duplicate_keys'] = int(dups)
verdicts['B_grid'] = grid
'''))

# ------------------------------------------------------------------ C
CELLS.append(md(r'''
## C — Đối soát ID, ACORN và stdorToU

Nhóm ACORN được gom theo quy ước của CACI. A–E là **Affluent**, F–J là **Comfortable**, K–Q là **Adversity**. Mọi nhãn khác, gồm `ACORN-U`, `ACORN-` và giá trị trống, thành nhóm **Unknown** riêng, không gộp vào nhóm khác. Bảng `household_dims.csv` là đầu vào biến tĩnh cho Gold-V2.
'''))

CELLS.append(code(r'''
meters = timed('C_meter_summary', lambda: silver.groupBy('meter_id').agg(
    F.count('*').alias('rows'), F.min('ts').alias('first'), F.max('ts').alias('last'),
    F.countDistinct('tariff').alias('tariff_variants'), F.min('tariff').alias('silver_tariff')).toPandas())
print('Công tơ trong Silver:', len(meters))


def acorn_group(code_text):
    letter = str(code_text).replace('ACORN-', '').strip().upper()
    if len(letter) == 1 and 'A' <= letter <= 'E':
        return 'Affluent'
    if len(letter) == 1 and 'F' <= letter <= 'J':
        return 'Comfortable'
    if len(letter) == 1 and 'K' <= letter <= 'Q':
        return 'Adversity'
    return 'Unknown'


if inputs['households']:
    info = pd.read_csv(inputs['households'])
    print('Cột:', list(info.columns))
    info.columns = [c.strip() for c in info.columns]
    ids_info, ids_silver = set(info['LCLid']), set(meters['meter_id'])
    only_info = sorted(ids_info - ids_silver)
    only_silver = sorted(ids_silver - ids_info)
    print(f'informations_households: {len(info)} dòng, {len(ids_info)} ID; Silver: {len(ids_silver)} ID')
    print('Chỉ có trong households:', only_info)
    print('Chỉ có trong Silver:', only_silver)
    dims = meters.merge(info, left_on='meter_id', right_on='LCLid', how='left')
    dims['acorn_group_v2'] = dims['Acorn'].map(acorn_group)
    dims['tariff_agrees'] = dims['silver_tariff'] == dims['stdorToU']
    cross = pd.crosstab(dims['acorn_group_v2'], dims['Acorn_grouped'].fillna('(trống)'))
    display(cross)
    save_table(cross.reset_index(), 'C_acorn_crosstab')
    acorn_counts = dims['Acorn'].fillna('(trống)').value_counts().rename_axis('Acorn').reset_index(name='meters')
    save_table(acorn_counts, 'C_acorn_counts')
    display(acorn_counts.head(25))
    out_dims = dims[['meter_id', 'silver_tariff', 'stdorToU', 'Acorn', 'Acorn_grouped', 'acorn_group_v2', 'rows', 'first', 'last']]
    save_table(out_dims, 'household_dims')
    save_table(pd.DataFrame({'meter_id': only_info}), 'C_ids_only_in_households')
    verdicts['C_ids'] = {'households_rows': int(len(info)), 'households_ids': len(ids_info), 'silver_ids': len(ids_silver),
                         'only_in_households': only_info, 'only_in_silver': only_silver,
                         'tariff_disagreements': int((~dims['tariff_agrees'] & dims['stdorToU'].notna()).sum()),
                         'acorn_group_v2_counts': dims['acorn_group_v2'].value_counts().to_dict(),
                         'acorn_U_meters': int(dims['Acorn'].astype(str).str.upper().eq('ACORN-U').sum())}
    check('C_EVERY_SILVER_METER_HAS_HOUSEHOLD_ROW', not only_silver, only_silver[:10])
else:
    verdicts['C_ids'] = 'SKIPPED_NO_HOUSEHOLDS_FILE'
    save_table(meters, 'household_dims')
verdicts['C_tariff_switch_meters'] = int((meters['tariff_variants'] > 1).sum())
'''))

# ------------------------------------------------------------------ D
CELLS.append(md(r"""
## D — Panel cố định

Quy tắc (đã cố định trong `protocol_v2.json` trước khi đếm):

- Cửa sổ: `ts_end` ∈ (01/09/2013 00:00, 28/02/2014 00:00], đánh số khe `idx` = 1…8.640.
- **Độ phủ** = số khe có số đo / 8.640 ≥ 95%.
- **Khoảng trống**: lưới đầy đủ chỉ được forward-fill tối đa 2 khe. Vì vậy mọi đoạn thiếu liên tiếp phải dài ≤ 2 khe và phải có một số đo đứng trước. Số đo đứng trước được phép nằm tối đa 2 khe trước cửa sổ (`idx` = −1, 0). Đoạn thiếu ở cuối cửa sổ cũng phải ≤ 2 khe.
- **Thang dự phòng** (đăng ký trước, áp theo thứ tự nếu panel < 4.500 hộ):
  - **F0** là quy tắc chính ở trên.
  - **F1**: những khe mà ≥10% số hộ có dữ liệu phủ cửa sổ cùng thiếu được coi là *khe sự cố toàn hệ thống*. Các khe này bị bỏ khỏi **mọi** chuỗi (một mặt nạ chung, nên tổng các cấp vẫn khớp), rồi chấm lại F0 trên phần lưới còn lại.
  - **F2**: như F1 nhưng hạ độ phủ xuống 90%.

  Notebook luôn tính và báo cả ba bậc, kể cả khi F0 đã đủ.

Quy tắc được chấm hai lần. Lần một trên toàn cửa sổ. Lần hai chỉ trên phần SEL (01/09–31/10/2013, 2.928 khe). Hộ **đạt trên SEL nhưng trượt trên toàn cửa sổ** là hộ bị loại *chỉ vì* dữ liệu của cửa sổ EVAL. Số hộ này đo độ lớn của thiên lệch sống sót mà thiết kế yêu cầu khai báo.

Notebook cũng đếm số pseudo-feeder dự kiến cho từng ô L2 (Tariff × ACORN), theo quy tắc chia nhóm 50 hộ và gộp nhóm cuối nếu nhóm đó dưới 25 hộ. Notebook còn liệt kê các ô L2 có dưới 5 hộ, vì những ô này phải gộp theo quy tắc riêng tư.
"""))

CELLS.append(code(r"""
W0 = pd.Timestamp('2013-09-01 00:00')
N_ALL, N_SEL = PANEL['window_slots'], PANEL['sel_part_slots']
G = PANEL['max_fill_gap_slots']


def window_rows():
    lo, hi = W0 - pd.Timedelta(minutes=30 * G), pd.Timestamp(PANEL['window_ts_end'][1])
    return (silver.filter((F.col('ts') > ntz(str(lo))) & (F.col('ts') <= ntz(str(hi))))
            .select('meter_id', ((F.col('ts').cast('timestamp').cast('long') - int(W0.timestamp())) / 1800).cast('int').alias('idx')))


def panel_query(mapping=None):
    # mapping: small (idx, cidx) table of the slots kept after the system-gap mask; masked slots drop out and
    # the remaining slots are renumbered contiguously, so gaps are measured on the common reduced grid.
    d = window_rows()
    if mapping is not None:
        d = d.join(F.broadcast(mapping), 'idx').drop('idx').withColumnRenamed('cidx', 'idx')
    w = Window.partitionBy('meter_id').orderBy('idx')
    d = d.withColumn('prev', F.lag('idx').over(w)).withColumn('gap', F.col('idx') - F.col('prev') - 1)
    in_all, in_sel = F.col('idx') >= 1, F.col('idx').between(1, N_SEL)
    return d.groupBy('meter_id').agg(
        F.sum(in_all.cast('int')).alias('n_all'), F.sum(in_sel.cast('int')).alias('n_sel'),
        F.min('idx').alias('first_idx'), F.max('idx').alias('last_idx'),
        F.max(F.when(in_sel, F.col('idx'))).alias('last_sel_idx'),
        F.max(F.when(in_all, F.col('gap'))).alias('max_gap_all'),
        F.max(F.when(in_sel, F.col('gap'))).alias('max_gap_sel'))


def load(mapping=None, name='D_panel'):
    frame = timed(name, lambda: panel_query(mapping).toPandas())
    frame = meters[['meter_id']].merge(frame, on='meter_id', how='left')
    frame[['n_all', 'n_sel']] = frame[['n_all', 'n_sel']].fillna(0).astype(int)
    return frame


pm = load()

# Per-slot presence among households whose data spans the window: finds system-wide outages.
spanning = pm.loc[(pm['first_idx'] <= 1) & (pm['last_idx'] >= N_ALL - G), 'meter_id']
slot_counts = timed('D_slot_presence', lambda: window_rows().filter(F.col('idx') >= 1)
                    .join(F.broadcast(spark.createDataFrame(pd.DataFrame({'meter_id': spanning}))), 'meter_id')
                    .groupBy('idx').count().toPandas())
presence = pd.Series(0, index=range(1, N_ALL + 1)).add(slot_counts.set_index('idx')['count'], fill_value=0)
missing_share = 1 - presence / max(len(spanning), 1)
masked = missing_share[missing_share >= PANEL['system_gap_share']].index.to_numpy()
mask_table = pd.DataFrame({'idx': masked, 'ts_end': [str(W0 + pd.Timedelta(minutes=30 * int(i))) for i in masked],
                           'missing_share': missing_share.loc[masked].to_numpy()})
save_table(mask_table, 'D_system_gap_slots')
print(f'Khe sự cố toàn hệ thống (≥{PANEL["system_gap_share"]:.0%} hộ thiếu): {len(masked)}')
fig, ax = plt.subplots(figsize=(10, 2.8))
ax.plot([W0 + pd.Timedelta(minutes=30 * i) for i in presence.index], 100 * missing_share.to_numpy(), color=BLUE, lw=0.8)
ax.axhline(100 * PANEL['system_gap_share'], color=ORANGE, lw=1.2, ls='--')
ax.set_ylabel('% hộ thiếu số đo')
ax.set_title(f'D — Tỉ lệ hộ thiếu ở từng khe của cửa sổ panel ({len(spanning):,} hộ có dữ liệu phủ cửa sổ)'.replace(',', '.'), loc='left', fontsize=10)
save_figure(fig, 'D_missing_share_by_slot')
masked_set = set(masked.tolist())
keep = [i for i in range(-G + 1, N_ALL + 1) if i not in masked_set]
kept_window = [i for i in keep if i >= 1]
rank = {i: k + 1 for k, i in enumerate(kept_window)}
mapping = spark.createDataFrame(pd.DataFrame({'idx': keep, 'cidx': [i if i <= 0 else rank[i] for i in keep]}))
N_ALL_M, N_SEL_M = len(kept_window), sum(1 for i in kept_window if i <= N_SEL)
pm_masked = load(mapping, 'D_panel_masked') if len(masked) else pm.copy()


def passes(cov, max_gap, first_idx, last_idx, n_slots, min_cov):
    lead_ok = first_idx.notna() & (first_idx <= 1)
    tail_ok = last_idx.notna() & ((n_slots - last_idx) <= G)
    return (cov >= min_cov) & lead_ok & tail_ok & (max_gap.fillna(0) <= G)


def evaluate(frame, min_cov, n_all, n_sel):
    full = passes(frame['n_all'] / n_all, frame['max_gap_all'], frame['first_idx'], frame['last_idx'], n_all, min_cov)
    sel = passes(frame['n_sel'] / n_sel, frame['max_gap_sel'], frame['first_idx'], frame['last_sel_idx'], n_sel, min_cov)
    return full, sel


def feeders_in_cell(n, size=50, minimum=25):
    if n < size:
        return 1
    return n // size + (1 if n % size >= minimum else 0)


ladder = []
for step, frame, min_cov, n_all, n_sel in [('F0', pm, PANEL['min_coverage'], N_ALL, N_SEL),
                                           ('F1', pm_masked, PANEL['min_coverage'], N_ALL_M, N_SEL_M),
                                           ('F2', pm_masked, 0.90, N_ALL_M, N_SEL_M)]:
    full, sel = evaluate(frame, min_cov, n_all, n_sel)
    ladder.append({'step': step, 'masked_slots': 0 if step == 'F0' else int(len(masked)), 'min_coverage': min_cov,
                   'households': int(full.sum()), 'excluded_only_by_eval': int((sel & ~full).sum())})
ladder = pd.DataFrame(ladder)
display(ladder)
save_table(ladder, 'D_panel_ladder')
chosen = next((r for r in ladder.itertuples() if r.households >= CONFIG['panel_min_households']), ladder.iloc[-1])
deviation = None if chosen.step == 'F0' else f'Panel F0 = {int(ladder.households[0])} < {CONFIG["panel_min_households"]}: dùng {chosen.step} theo giao thức'
if deviation:
    print('ĐỘ LỆCH GIAO THỨC:', deviation)
if chosen.step != 'F0':
    pm, N_ALL = pm_masked, N_ALL_M
min_cov = chosen.min_coverage
in_panel, pass_sel = evaluate(pm, min_cov, N_ALL, N_SEL if chosen.step == 'F0' else N_SEL_M)
pm['coverage'] = pm['n_all'] / N_ALL
pm['in_panel'] = in_panel
pm['pass_sel_only_rule'] = pass_sel
pm['excluded_only_by_eval'] = pass_sel & ~in_panel
pm['reason'] = np.select(
    [in_panel, pm['n_all'] == 0, pm['first_idx'].isna() | (pm['first_idx'] > 1), pm['coverage'] < min_cov,
     pm['max_gap_all'].fillna(0) > G, (N_ALL - pm['last_idx']) > G],
    ['IN_PANEL', 'NO_DATA_IN_WINDOW', 'STARTS_AFTER_WINDOW_START', 'COVERAGE_BELOW_MIN', 'GAP_LONGER_THAN_FILL', 'ENDS_BEFORE_WINDOW_END'],
    'OTHER')
reasons = pm['reason'].value_counts().rename_axis('reason').reset_index(name='households')
display(reasons)
save_table(reasons, 'D_panel_exclusion_reasons')

panel_ids = pm.loc[pm['in_panel'], 'meter_id']
filled_slots = int((N_ALL - pm.loc[pm['in_panel'], 'n_all']).sum())
panel_summary = {
    'households_in_silver': int(len(pm)), 'households_with_data_in_window': int((pm['n_all'] > 0).sum()),
    'panel_households': int(pm['in_panel'].sum()), 'panel_rule_step': chosen.step, 'min_coverage_used': min_cov,
    'deviation': deviation, 'system_gap_slots': int(len(masked)), 'ladder': ladder.to_dict('records'),
    'excluded_only_because_of_eval': int(pm['excluded_only_by_eval'].sum()),
    'panel_slots_forward_filled': filled_slots,
    'panel_forward_filled_pct': 100 * filled_slots / max(len(panel_ids) * N_ALL, 1),
    'grid_rows_L4': int(len(panel_ids) * N_ALL)}
if isinstance(verdicts.get('C_ids'), dict):
    dims_panel = dims[dims['meter_id'].isin(panel_ids)]
    cells = dims_panel.groupby(['silver_tariff', 'acorn_group_v2']).size()
    panel_summary['panel_by_tariff'] = dims_panel['silver_tariff'].value_counts().to_dict()
    panel_summary['panel_by_L2_cell'] = {f'{a}/{b}': int(v) for (a, b), v in cells.items()}
    panel_summary['L2_cells_below_privacy_k'] = [k for k, v in panel_summary['panel_by_L2_cell'].items() if v < PRIVACY_K]
    panel_summary['expected_pseudo_feeders'] = int(sum(feeders_in_cell(int(v)) for v in cells if v >= PRIVACY_K))
    panel_summary['expected_series_all_levels'] = (1 + dims_panel['silver_tariff'].nunique() + int((cells >= PRIVACY_K).sum())
                                                   + panel_summary['expected_pseudo_feeders'] + int(len(panel_ids)))
for k, v in panel_summary.items():
    print(f'{k}: {v}')
verdicts['D_panel'] = panel_summary
check('D_PANEL_AT_LEAST_MIN', panel_summary['panel_households'] >= CONFIG['panel_min_households'], panel_summary['panel_households'])

pm.to_csv(out / 'tables' / 'D_panel_by_household.csv', index=False)
pm.loc[pm['in_panel'], ['meter_id', 'coverage', 'n_all']].to_parquet(out / 'panel.parquet', index=False)

fig, axes = plt.subplots(1, 2, figsize=(10.5, 3.6))
cov = pm.loc[pm['n_all'] > 0, 'coverage'] * 100
axes[0].hist(cov.clip(lower=80), bins=np.linspace(80, 100, 41), color=BLUE, edgecolor='white')
axes[0].axvline(min_cov * 100, color=ORANGE, lw=1.5, ls='--')
axes[0].set_xlabel('Độ phủ trên cửa sổ panel (%; dưới 80% dồn vào cột đầu)')
axes[0].set_ylabel('Số hộ')
axes[0].set_title(f"Ngưỡng {min_cov:.0%}", loc='left', fontsize=10)
order = reasons.sort_values('households')
axes[1].barh(order['reason'], order['households'], color=[GREEN if r == 'IN_PANEL' else INK2 for r in order['reason']])
for y, v in enumerate(order['households']):
    axes[1].text(v, y, f' {v:,}'.replace(',', '.'), va='center', fontsize=8.5, color=INK)
axes[1].set_xlabel('Số hộ')
axes[1].set_title('Lý do loại khỏi panel', loc='left', fontsize=10)
fig.suptitle(f"D — Panel cố định: {panel_summary['panel_households']:,} hộ; ".replace(',', '.')
             + f"{panel_summary['excluded_only_because_of_eval']} hộ bị loại chỉ vì cửa sổ EVAL", fontsize=10.5)
fig.tight_layout()
save_figure(fig, 'D_panel')
"""))

# ------------------------------------------------------------------ E
CELLS.append(md(r'''
## E — Ngày lễ UK

Ngày lễ là thông tin biết trước, nên được phép dùng cho chính khoảng mục tiêu. Bảng xuất ra là đầu vào lịch của Gold-V2. Kỳ Giáng sinh 24/12–01/01 được đánh dấu riêng.
'''))

CELLS.append(code(r'''
if inputs['holidays']:
    hol = pd.read_csv(inputs['holidays'])
    print('Cột:', list(hol.columns))
    hol.columns = ['date', 'name'] + list(hol.columns[2:])
    hol['date'] = pd.to_datetime(hol['date'], dayfirst=True, errors='coerce')  # tệp ghi dd/mm/yyyy
    hol = hol.dropna(subset=['date']).sort_values('date')
    in_range = hol[(hol['date'] >= '2011-11-01') & (hol['date'] < '2014-03-01')]
    display(in_range)
    save_table(in_range[['date', 'name']].assign(date=lambda x: x['date'].dt.strftime('%Y-%m-%d')), 'calendar_holidays')
    verdicts['E_holidays_in_range'] = int(len(in_range))
    try:
        import holidays as hol_pkg
        ref = pd.to_datetime(sorted(d for d, _ in hol_pkg.country_holidays('GB', subdiv='ENG', years=[2011, 2012, 2013, 2014]).items()))
        # The package also lists the nominal date of a holiday that falls on a weekend; bank-holiday files list the weekday off.
        ref = ref[(ref >= '2011-11-01') & (ref < '2014-03-01') & (ref.dayofweek < 5)]
        mine = pd.DatetimeIndex(in_range['date'])
        verdicts['E_vs_holidays_package'] = {'only_in_file': [str(d.date()) for d in mine.difference(ref)],
                                             'only_in_package': [str(d.date()) for d in ref.difference(mine)]}
        # The file starts in 2012, so package-only dates before its first entry are a coverage gap, not a mismatch.
        inside = [d for d in verdicts['E_vs_holidays_package']['only_in_package'] if d >= str(hol['date'].min().date())]
        check('E_FILE_MATCHES_HOLIDAYS_PACKAGE', not inside and not verdicts['E_vs_holidays_package']['only_in_file'], verdicts['E_vs_holidays_package'])
        calendar = pd.DataFrame({'date': [d.strftime('%Y-%m-%d') for d in ref]})
        calendar['name'] = [hol_pkg.country_holidays('GB', subdiv='ENG', years=[d.year]).get(d) for d in ref]
        save_table(calendar, 'calendar_holidays')  # V2 calendar source: package (covers 2011), file only cross-checked
    except ImportError:
        verdicts['E_vs_holidays_package'] = 'SKIPPED_NO_PACKAGE'
    verdicts['E_holiday_file_span'] = [str(hol['date'].min().date()), str(hol['date'].max().date())]
    verdicts['E_file_covers_2011'] = bool(hol['date'].min() <= pd.Timestamp('2011-12-26'))
else:
    verdicts['E_holidays_in_range'] = 'SKIPPED_NO_FILE'
'''))

# ------------------------------------------------------------------ F
CELLS.append(md(r'''
## F — Thời tiết DarkSky: phạm vi và múi giờ của cột `time`

Nếu `time` là giờ địa phương London thì sẽ có hai dấu hiệu. Giờ 01:00 của ngày sang BST sẽ **thiếu**, và giờ 01:00 của ngày về GMT sẽ **trùng**. Nếu `time` là UTC thì cả hai dấu hiệu đều không có. Ngoài ra notebook đếm các giờ thiếu, giá trị null theo cột và ngày cuối có dữ liệu. Ngày cuối này quyết định 13 ngày cuối TEST W13 có thời tiết hay không.
'''))

CELLS.append(code(r'''
if inputs['weather']:
    wx = pd.read_csv(inputs['weather'])
    print('Cột:', list(wx.columns), 'dòng:', len(wx))
    wx['time'] = pd.to_datetime(wx['time'], errors='coerce')
    times = wx['time'].dropna()
    span = pd.date_range(times.min().floor('h'), times.max().floor('h'), freq='h')
    present = pd.Series(times.dt.floor('h').value_counts())
    missing = span.difference(present.index)
    dup_hours = present[present > 1].sort_index()
    off_hour = int((times != times.dt.floor('h')).sum())
    trans = pd.to_datetime([t['date'] for t in TRANSITIONS])
    miss_at_spring = [str(m) for m in missing if m.normalize() in trans and m.hour == 1]
    dup_at_autumn = [str(m) for m in dup_hours.index if m.normalize() in trans and m.hour == 1]
    print('Phạm vi:', times.min(), '→', times.max(), '| giờ thiếu:', len(missing), '| giờ trùng:', len(dup_hours), '| lệch giờ tròn:', off_hour)
    save_table(pd.DataFrame({'missing_hour': missing.astype(str)}), 'F_weather_missing_hours')
    save_table(dup_hours.rename_axis('hour').reset_index(name='rows'), 'F_weather_duplicate_hours')
    nulls = wx.isna().sum().rename_axis('column').reset_index(name='nulls')
    save_table(nulls, 'F_weather_nulls')
    display(nulls)
    if miss_at_spring or dup_at_autumn:
        wx_clock = 'LOCAL_EUROPE_LONDON_SUPPORTED'
    elif len(missing) == 0 or not any(m.normalize() in trans for m in missing):
        wx_clock = 'UTC_OR_FIXED_OFFSET_SUPPORTED'
    else:
        wx_clock = 'INCONCLUSIVE'
    verdicts['F_weather'] = {'first': str(times.min()), 'last': str(times.max()), 'rows': int(len(wx)),
                             'missing_hours': int(len(missing)), 'duplicate_hours': int(len(dup_hours)),
                             'off_hour_rows': off_hour, 'missing_at_spring_0100': miss_at_spring,
                             'duplicate_at_autumn_0100': dup_at_autumn, 'clock_verdict': wx_clock,
                             'covers_until_2014_02_28': bool(times.max() >= pd.Timestamp('2014-02-27 23:00'))}
    print(verdicts['F_weather'])
else:
    verdicts['F_weather'] = 'SKIPPED_NO_FILE'
'''))

# ------------------------------------------------------------------ G
CELLS.append(md(r'''
## G — Tariffs.xlsx: múi giờ của sự kiện giá (tùy chọn)

Notebook đọc tệp, đoán cột thời gian và cột mức giá, rồi tìm các mốc bắt đầu của khối giá High. Với mỗi mốc, nó lấy tỉ số tải trung bình ToU/Std tại các bước −6…+6 so với mốc, trừ đi mức nền là trung vị tỉ số cùng khe giờ trong tháng tại các thời điểm giá Normal.

Notebook so **mép đầu** của phản ứng giữa hai mùa, tức bước đầu tiên có z < −4 so với sai số chuẩn giữa các mốc. Notebook không dùng bước giảm sâu nhất, vì khối High kéo dài nhiều nửa giờ nên đáy phản ứng là một đoạn phẳng. Với nhãn cuối khoảng và cùng đồng hồ, mép đầu là +1 ở cả hai mùa. Nếu tệp giá và Silver dùng **cùng đồng hồ**, bước này giống nhau ở mùa BST và mùa GMT. Nếu tệp giá ghi giờ địa phương còn Silver ghi GMT, thì trong mùa BST phản ứng xuất hiện **sớm hơn khoảng 2 bước**.
'''))

CELLS.append(code(r'''
def read_tariffs(path):
    frame = pd.read_excel(path) if path.suffix.lower() == '.xlsx' else pd.read_csv(path)
    print('Cột Tariffs:', list(frame.columns))
    display(frame.head())
    tcol = next(c for c in frame.columns if pd.to_datetime(frame[c], errors='coerce').notna().mean() > 0.95)
    lcol = next(c for c in frame.columns if c != tcol and frame[c].astype(str).str.lower().isin(['high', 'low', 'normal']).mean() > 0.95)
    return pd.DataFrame({'t': pd.to_datetime(frame[tcol]), 'level': frame[lcol].astype(str).str.capitalize()}), tcol, lcol


if inputs['tariffs']:
    tariff, tcol, lcol = read_tariffs(inputs['tariffs'])
    tariff = tariff.sort_values('t').reset_index(drop=True)
    step = tariff['t'].diff().dropna().mode().iloc[0]
    print('Phạm vi:', tariff['t'].min(), '→', tariff['t'].max(), '| bước:', step, '|', tariff['level'].value_counts().to_dict())
    rows_2013 = int((tariff['t'].dt.year == 2013).sum())
    check('G_TARIFF_2013_HAS_17520_HALF_HOURS', rows_2013 == 17520, rows_2013)
    lo, hi = tariff['t'].min() - pd.Timedelta(days=1), tariff['t'].max() + pd.Timedelta(days=1)
    agg = timed('G_tou_std_means', lambda: silver.filter((F.col('ts') >= ntz(str(lo))) & (F.col('ts') < ntz(str(hi))))
                .groupBy('ts', 'tariff').agg(F.avg('kwh').alias('kwh')).toPandas())
    piv = agg.pivot(index='ts', columns='tariff', values='kwh').sort_index()
    ratio = (piv['ToU'] / piv['Std']).rename('r').to_frame()
    ratio.index = pd.to_datetime(ratio.index)
    level_at = tariff.set_index('t')['level'].reindex(ratio.index, method='ffill')
    ratio['level'] = level_at
    ratio['slot'] = ratio.index.hour * 2 + ratio.index.minute // 30
    ratio['ym'] = ratio.index.strftime('%Y-%m')
    base_r = ratio[ratio['level'] == 'Normal'].groupby(['ym', 'slot'])['r'].median()
    ratio['excess'] = ratio['r'] - pd.Series(list(zip(ratio['ym'], ratio['slot'])), index=ratio.index).map(base_r)
    onsets = tariff[(tariff['level'] == 'High') & (tariff['level'].shift() != 'High')]['t']
    bst = lambda t: (t.month > 3 and t.month < 10) or (t.month == 3 and t.day >= 31) or (t.month == 10 and t.day < 27)
    rows = []
    for t0 in onsets:
        for k in range(-6, 7):
            tk = t0 + k * pd.Timedelta(minutes=30)
            if tk in ratio.index:
                rows.append({'onset': t0, 'season': 'BST' if bst(t0) else 'GMT', 'k': k, 'excess': ratio.at[tk, 'excess']})
    resp = pd.DataFrame(rows).groupby(['season', 'k'])['excess'].agg(['mean', 'std', 'count']).reset_index()
    resp['se'] = resp['std'] / np.sqrt(resp['count'])
    resp['z'] = resp['mean'] / resp['se']
    save_table(resp, 'G_tariff_response')
    display(resp.pivot(index='k', columns='season', values='z').round(1))
    # Leading edge: first step with a clear drop (z < -4). A High block lasts several slots, so the deepest
    # point sits anywhere on a plateau; the onset is the stable statistic. Same clock + end labels -> +1.
    best = {}
    for season, part in resp[resp['k'].between(-4, 4)].sort_values('k').groupby('season'):
        clear = part[part['z'] < -4]
        if len(clear):
            best[season] = int(clear['k'].iloc[0])
    print('Mép đầu của phản ứng (bước đầu tiên có z < -4):', best)
    gap = best.get('BST', np.nan) - best.get('GMT', np.nan)
    verdicts['G_tariffs'] = {'time_column': tcol, 'level_column': lcol, 'first': str(tariff['t'].min()), 'last': str(tariff['t'].max()),
                             'step': str(step), 'levels': tariff['level'].value_counts().to_dict(), 'high_onsets': int(len(onsets)), 'rows_2013': rows_2013,
                             'response_onset_step': best, 'bst_minus_gmt_steps': None if pd.isna(gap) else float(gap),
                             'reading': ('Tệp giá dùng cùng đồng hồ với Silver' if abs(gap) < 1 else
                                         'Tệp giá ghi giờ địa phương, Silver ghi GMT' if gap <= -1.5 else 'Chưa kết luận')
                             if not pd.isna(gap) else 'Không thấy phản ứng rõ ở ít nhất một mùa: chưa kết luận'}
    print(verdicts['G_tariffs'])
    fig, ax = plt.subplots(figsize=(7.5, 3.6))
    for season, color in [('GMT', BLUE), ('BST', ORANGE)]:
        part = resp[resp['season'] == season]
        if len(part):
            ax.plot(part['k'], part['mean'], marker='o', color=color, lw=1.8, ms=5, label=f'Mốc High trong mùa {season}')
    ax.axvline(0, color=INK2, lw=0.8, ls='--')
    ax.set_xlabel('Bước nửa giờ so với mốc High trong tệp giá')
    ax.set_ylabel('Tỉ số ToU/Std trừ mức nền')
    ax.set_title('G — Phản ứng tải của hộ ToU quanh mốc giá High', loc='left', fontsize=10.5)
    ax.legend(frameon=False)
    save_figure(fig, 'G_tariff_response')
else:
    verdicts['G_tariffs'] = 'SKIPPED_NO_FILE'
'''))

# ------------------------------------------------------------------ verdict
CELLS.append(md(r'''
## Kết luận tự động và đóng gói

Quy tắc kết luận về đồng hồ đã được viết sẵn trước khi chạy:

- **GMT cố định** khi đồng thời có ba điều:
  - trong ngày đổi giờ, dưới 1% số ngày-công tơ có 46 hoặc 50 khe;
  - A2 cho độ dịch đúng dấu (dương ở mùa xuân, âm ở mùa thu) và có độ lớn ≥ 1 bước ở cả 4 lần đổi giờ;
  - các cặp đối chứng dịch trong ±0,75 bước.
- **Giờ địa phương** khi trên 50% số ngày-công tơ trong ngày đổi giờ có 46 hoặc 50 khe, hoặc A2 dịch trong ±0,75 bước ở cả 4 lần.

*Lịch sử sửa quy tắc:* bản 1 dùng ngưỡng "có bất kỳ ngày 46/50 nào" và đòi độ dịch nằm trong ±0,75 quanh ±2. Lần chạy Kaggle ngày 09/11/2026 cho thấy ngưỡng đó sai: một ngày-công tơ 46 khe xuất hiện ngay trong ngày *về* GMT, ngày mà giờ địa phương phải sinh ra 50 khe; ngày lân cận cũng có 1–7 ngày 46 khe. Lần chạy đó cũng có độ dịch +1,27 ở tuần lễ Phục sinh 2013. Thay đổi này được ghi là độ lệch giao thức.
- **Chưa kết luận** trong mọi trường hợp còn lại.
'''))

CELLS.append(code(r'''
share_46_50 = float((on_t['n46'].sum() + on_t['n50'].sum()) / max(on_t['meter_days'].sum(), 1))
verdicts['A1_share_46_or_50_on_transition_days'] = share_46_50
if share_46_50 < 0.01 and gmt_like and controls_flat:
    clock = 'GMT_FIXED_OFFSET_SUPPORTED'
elif share_46_50 > 0.5 or local_like:
    clock = 'LOCAL_CLOCK_SUPPORTED'
else:
    clock = 'INCONCLUSIVE'
verdicts['clock_verdict'] = clock
check('CLOCK_VERDICT_NOT_INCONCLUSIVE', clock != 'INCONCLUSIVE', clock)
print('KẾT LUẬN ĐỒNG HỒ:', clock)
print(json.dumps(verdicts, ensure_ascii=False, indent=1, default=str))

summary = {'run_id': run_id, 'notebook': '17_audit_panel_protocol_cpu.ipynb', 'phase': 'V2 phase 0',
           'silver_path': str(silver_path), 'inputs': {k: str(v) if v else None for k, v in inputs.items()},
           'base': {k: str(v) for k, v in base.items()}, 'verdicts': verdicts, 'checks': checks,
           'query_seconds': query_seconds, 'panel_rule': PANEL,
           'environment': {'python': sys.version, 'spark': spark.version, 'pandas': pd.__version__,
                           'numpy': np.__version__, 'matplotlib': matplotlib.__version__, 'platform': platform.platform()}}
(out / 'summary.json').write_text(json.dumps(summary, ensure_ascii=False, indent=2, default=str), encoding='utf-8')
(out / 'config.json').write_text(json.dumps(CONFIG, ensure_ascii=False, indent=2), encoding='utf-8')
pd.DataFrame(checks).to_csv(out / 'checks.csv', index=False)
files = [{'path': p.relative_to(out).as_posix(), 'bytes': p.stat().st_size, 'sha256': hashlib.sha256(p.read_bytes()).hexdigest()}
         for p in sorted(out.rglob('*')) if p.is_file()]
(out / 'MANIFEST.json').write_text(json.dumps({'files': files}, indent=2), encoding='utf-8')
archive = out.with_name(run_id + '_EVIDENCE.zip')
with zipfile.ZipFile(archive, 'w', zipfile.ZIP_DEFLATED) as bundle:
    for p in sorted(out.rglob('*')):
        if p.is_file():
            bundle.write(p, run_id + '/' + p.relative_to(out).as_posix())
spark.stop()
shutil.rmtree(scratch, ignore_errors=True)
print(pd.DataFrame(checks)['status'].value_counts().to_dict())
display(FileLink(str(archive)))
'''))

notebook = {'cells': CELLS,
            'metadata': {'kernelspec': {'display_name': 'Python 3', 'language': 'python', 'name': 'python3'},
                         'language_info': {'name': 'python'}},
            'nbformat': 4, 'nbformat_minor': 5}
for i, cell in enumerate(notebook['cells']):
    cell['id'] = f'nb17-{i:02d}'
TARGET.write_text(json.dumps(notebook, ensure_ascii=False, indent=1) + '\n', encoding='utf-8')
print('Wrote', TARGET)
