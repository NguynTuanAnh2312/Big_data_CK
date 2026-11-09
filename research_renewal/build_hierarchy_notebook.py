"""Build 18_hierarchy_build_cpu.ipynb (V2 forecast factory, phase 1: series layer)."""

import json
import pprint
import subprocess
from pathlib import Path

HERE = Path(__file__).resolve().parent
TARGET = HERE / '18_hierarchy_build_cpu.ipynb'
PROTOCOL = json.loads((HERE / 'protocol_v2.json').read_text(encoding='utf-8'))
try:
    PROTOCOL_COMMIT = subprocess.run(['git', 'rev-list', '-n', '1', 'v2-protocol'], cwd=HERE, capture_output=True,
                                     text=True, check=True).stdout.strip()
except (OSError, subprocess.CalledProcessError):
    PROTOCOL_COMMIT = 'unknown'


def md(text):
    return {'cell_type': 'markdown', 'metadata': {}, 'source': text.strip('\n')}


def code(text):
    return {'cell_type': 'code', 'metadata': {}, 'execution_count': None, 'outputs': [], 'source': text.strip('\n')}


H = PROTOCOL['hierarchy']
CELLS = []
CELLS.append(md(r'''
# NB18 — Dựng tầng chuỗi phân cấp (chỉ CPU)

Notebook **Pha 1** của nhà máy dự báo V2 (`Thiết kế hệ thống dự báo.md`, mục 3.3 và 4). Đầu vào là Silver của NB01 và panel 4.367 hộ đã chốt ở NB17. Notebook sinh ra sáu sản phẩm sau, đều là đầu vào chung cho mọi mô hình ở NB19–NB24.

| Sản phẩm | Nội dung |
|---|---|
| `dim_household.parquet` | Hộ trong panel → tariff, nhóm ACORN, ô L2, pseudo-feeder theo seed chính 20131101 và 2 seed độ vững |
| `series_all_levels/` | Bảng dài `(unique_id, level, ds, y, n_meters, n_expected, is_complete, is_masked)` cho L0–L4, phân vùng theo `level` |
| `series_L3_robustness/` | Chuỗi L3 dựng theo 2 seed phụ, phục vụ kiểm tra độ vững của pseudo-feeder |
| `dim_series.parquet` | Mỗi chuỗi một dòng: cha, số hộ, thang s48/q48 trên cửa sổ thang đo, năng lượng 28 ngày, cờ công khai (k = 5) |
| `S.npz`, `series_order.json`, `tags.json` | Ma trận tổng hợp S dạng thưa (CSR), thứ tự hàng và cột, nhãn cấp |
| `runs.parquet` | Một dòng đo cho job J1, kèm Spark event log |

### Quy tắc áp dụng (từ `protocol_v2.json`, tag `v2-protocol`)

- **Thời gian:** `ds` là nhãn nguồn `ts_end` (GMT, mốc cuối khoảng). Lưới nửa giờ đều, chạy từ `history_start` đến 28/02/2014 00:00.
- **L4:** lưới đầy đủ cho mỗi hộ trong panel, left join với Silver, rồi forward-fill **tối đa 2 khe**. Khoảng trống dài hơn vẫn là null.
- **Mặt nạ:** 48 khe của ngày 19/01/2014 (độ lệch giao thức D1/D2) bị đặt null ở **mọi** chuỗi, kèm `is_masked = true`.
- **Tổng hợp:** chỉ dùng một `rollup(tariff, acorn_grp, feeder_id)` trên L4, kèm `broadcast` bảng hộ. `y` là tổng các giá trị có mặt, `n_meters` là số hộ có giá trị, `n_expected` là số hộ của nút. **Không co giãn ngầm**: `is_complete = (n_meters = n_expected)`.
- **Pseudo-feeder:**
  - `rn = row_number() over (partition by tariff, acorn_grp order by xxhash64(LCLid, seed))`, `feeder = floor((rn−1)/50)`.
  - Feeder cuối dưới 25 hộ được gộp vào feeder trước. Ô L2 dưới 50 hộ thành đúng một feeder.
  - Ô L2 dưới 5 hộ được gộp vào ô Other/U của cùng tariff.
  - L3 luôn mang nhãn **proxy, không phải feeder thật**.
- **Kiểu dữ liệu:** `y` lưu bằng **float64**, không dùng float32 như dự kiến trong bản thiết kế. Ở L0, tổng khoảng 4.000 hộ cho giá trị cỡ 10³ kWh. float32 làm tròn tới cỡ 10⁻⁴, nên không thể qua test nhất quán < 10⁻⁶. Dự báo vẫn lưu float32 như bản thiết kế.

### Chạy trên Kaggle

Gắn hai dataset:

1. **NB01 DATA**: Silver, tự nhận diện bằng hash manifest.
2. **Output NB17** (`V2_17_AUDIT_PANEL_20261109T103746Z`): cần 3 bảng `D_panel_by_household.csv`, `household_dims.csv`, `D_system_gap_slots.csv`. Hash của 3 bảng này được chốt trong cấu hình.

Chỉ cần CPU. Thời gian dự kiến 25–50 phút với `history_start = 2012-07-01`, khoảng 127 triệu dòng L4. Nếu thiếu thời gian, đặt `history_start = '2013-03-01 00:30'`, khoảng 76 triệu dòng; mức này vẫn đủ cho cửa sổ thang đo, SEL và EVAL, nhưng GBM-agg sẽ có ít lịch sử hơn.
'''))

CELLS.append(code(r'''
import importlib.util, subprocess, sys
for package, spec in [('pyspark', 'pyspark==4.0.4'), ('pyarrow', 'pyarrow'), ('pandas', 'pandas'), ('scipy', 'scipy'),
                      ('matplotlib', 'matplotlib'), ('IPython', 'IPython')]:
    if importlib.util.find_spec(package) is None:
        subprocess.check_call([sys.executable, '-m', 'pip', 'install', '-q', spec])
print('Python', sys.version)
'''))

CELLS.append(md(r'''
## Cấu hình

`HIERARCHY`, `PANEL` và các mốc được chép nguyên từ `protocol_v2.json` ở tag `v2-protocol`. `expected_*` là các con số NB17 đã đo; notebook dừng nếu kết quả khác.
'''))

CELLS.append(code('''
CONFIG = {
    'input_root': '/kaggle/input',
    'output_root': '/kaggle/working',
    'silver_root': '',                          # để trống: tự tìm DATA NB01 theo hash manifest
    'nb17_tables_root': '',                     # để trống: tự tìm thư mục chứa D_panel_by_household.csv
    'verify_nb17_hashes': True,
    'history_start': '2012-07-01 00:30',        # ds đầu tiên (ts_end); '2013-03-01 00:30' nếu cần nhanh
    'history_end': '2014-02-28 00:00',
    'spark_master': 'local[4]',
    'driver_memory': '12g',
    'shuffle_partitions': 64,
    'output_files_per_level': 8,
    'expected_panel_households': 4367,
    'expected_masked_slots': 48,
    'expected_feeders_main_seed': 89,
    'coherence_tolerance': 1e-6,
    'scale_min_present_share': 0.95,           # khe đủ điều kiện cho mẫu số s48 của chuỗi tổng hợp
    'protocol_tag': 'v2-protocol',
    'protocol_commit': %r,
}
NB01_DATA_FILES_MANIFEST_SHA256 = '25bf7c8dc55a1b85e25f7a4098afb3d24c277141a5e05bfdce13433fb68d3566'
NB17_TABLE_SHA256 = {
    'D_panel_by_household.csv': '78da5d3b261ba4b295c34b932b5660f876e5a7eae5d04e77895df542281ffe61',
    'household_dims.csv': '57f221752a49ee79c811562850894d34824da2d9ea25bd454b636356e34d18ed',
    'D_system_gap_slots.csv': '078f6da7a67b8802262a766bc5ee839cbf37d130f03f8b0faf1813907fbcd41a',
}
HIERARCHY = %s
SCALE_WINDOW_TS_END = %r
PANEL_WINDOW_TS_END = %r
MAX_FILL_GAP = %d
''' % (PROTOCOL_COMMIT, pprint.pformat(H, width=110, sort_dicts=False),
       PROTOCOL['scale_window_ts_end'], PROTOCOL['panel']['window_ts_end'], PROTOCOL['panel']['max_fill_gap_slots'])))

CELLS.append(md(r'''
## Khởi tạo Spark, kiểm đầu vào
'''))

CELLS.append(code(r'''
from datetime import datetime, timezone
from pathlib import Path
import hashlib, json, os, platform, shutil, time, zipfile
import numpy as np
import pandas as pd
import scipy.sparse as sp
import matplotlib
import matplotlib.pyplot as plt
from IPython.display import display, FileLink
from pyspark.sql import SparkSession, functions as F, Window, types as T
import pyspark

run_id = 'V2_18_HIERARCHY_' + datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%SZ')
out = Path(CONFIG['output_root']) / run_id
data = out / 'DATA'
for d in [out / 'tables', out / 'figures', data, out / 'eventlog']:
    d.mkdir(parents=True)
scratch = Path(CONFIG['output_root']) / (run_id + '_spark_scratch')
scratch.mkdir()
checks, query_seconds = [], {}


def check(label, ok, detail=''):
    checks.append({'check': label, 'status': 'PASS' if ok else 'FAIL', 'detail': str(detail)})
    print(('PASS ' if ok else 'FAIL ') + label, detail)
    return ok


def require(label, ok, detail=''):
    if not check(label, ok, detail):
        raise ValueError(f'{label}: {detail}')


def ntz(value):
    # Literal built from text: F.lit(datetime) would be read in the driver's local time zone.
    return F.expr(f"TIMESTAMP_NTZ'{pd.Timestamp(value).strftime('%Y-%m-%d %H:%M:%S')}'")


def timed(name, action):
    start = time.perf_counter()
    result = action()
    query_seconds[name] = round(time.perf_counter() - start, 2)
    print(f'[{name}] {query_seconds[name]} s')
    return result


def sha256(path):
    h = hashlib.sha256()
    with open(path, 'rb') as f:
        for block in iter(lambda: f.read(1 << 20), b''):
            h.update(block)
    return h.hexdigest()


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


def locate_nb17():
    if CONFIG['nb17_tables_root']:
        return Path(CONFIG['nb17_tables_root'])
    hits = sorted({p.parent for p in Path(CONFIG['input_root']).rglob('D_panel_by_household.csv')})
    if len(hits) != 1:
        raise ValueError('Cần đúng một thư mục bảng NB17; tìm thấy: ' + str(hits))
    return hits[0]


silver_path, nb17 = locate_silver(), locate_nb17()
print('Silver:', silver_path, '\nNB17  :', nb17)
for name, expected in NB17_TABLE_SHA256.items():
    actual = sha256(nb17 / name)
    if CONFIG['verify_nb17_hashes']:
        require('NB17_HASH_' + name, actual == expected, actual)

spark = (SparkSession.builder.master(CONFIG['spark_master']).appName('NB18_hierarchy_build')
         .config('spark.driver.memory', CONFIG['driver_memory'])
         .config('spark.sql.shuffle.partitions', str(CONFIG['shuffle_partitions']))
         .config('spark.sql.session.timeZone', 'UTC')
         .config('spark.sql.sources.partitionOverwriteMode', 'dynamic')
         .config('spark.eventLog.enabled', 'true')
         .config('spark.eventLog.dir', (out / 'eventlog').resolve().as_uri())
         .config('spark.local.dir', str(scratch))
         .getOrCreate())
spark.sparkContext.setLogLevel('ERROR')
print('Spark', spark.version, CONFIG['spark_master'])
J1_START = time.perf_counter()
J1_START_TS = datetime.now(timezone.utc).isoformat()

INK, INK2, GRID = '#1f2328', '#59636e', '#e6e8eb'
LEVEL_COLORS = ['#2a78d6', '#eb6834', '#2f9e6e', '#8a5cd1', '#59636e']
plt.rcParams.update({'axes.spines.top': False, 'axes.spines.right': False, 'axes.edgecolor': INK2,
                     'axes.grid': True, 'grid.color': GRID, 'grid.linewidth': 0.8, 'font.size': 9.5})
'''))

# ---------------------------------------------------------------- dims
CELLS.append(md(r'''
## 1. `dim_household`: ô L2 và pseudo-feeder

Bảng hộ chỉ có 4.367 dòng, nên được tính bằng Spark, đúng công thức `xxhash64(LCLid, seed)` của thiết kế, rồi đưa về driver. Đây là một trong hai bảng duy nhất được phép `collect()`. Feeder được gán cho seed chính và 2 seed độ vững.

Test hợp đồng của bước này:

- mỗi feeder nằm trọn trong một ô L2;
- mỗi feeder có 25–74 hộ, trừ trường hợp feeder chính là cả một ô L2 dưới 50 hộ;
- mọi ô L2 có ít nhất 5 hộ sau khi gộp.
'''))

CELLS.append(code(r'''
panel_table = pd.read_csv(nb17 / 'D_panel_by_household.csv')
dims_table = pd.read_csv(nb17 / 'household_dims.csv')
panel_ids = panel_table.loc[panel_table['in_panel'].astype(bool), 'meter_id']
require('PANEL_SIZE', len(panel_ids) == CONFIG['expected_panel_households'], len(panel_ids))
hh = dims_table[dims_table['meter_id'].isin(panel_ids)][['meter_id', 'silver_tariff', 'acorn_group_v2']].copy()
hh.columns = ['meter_id', 'tariff', 'acorn_grp']
hh['acorn_grp'] = hh['acorn_grp'].replace({'Unknown': 'Other-U'})
require('PANEL_HAS_DIMS', len(hh) == len(panel_ids) and hh['tariff'].notna().all(), len(hh))

# Privacy merge: an L2 cell below k joins Other-U of the same tariff.
k = HIERARCHY['privacy_k']
cell_n = hh.groupby(['tariff', 'acorn_grp'])['meter_id'].transform('size')
merged_cells = sorted(set(map(tuple, hh.loc[cell_n < k, ['tariff', 'acorn_grp']].values.tolist())))
hh.loc[cell_n < k, 'acorn_grp'] = 'Other-U'
print('Ô L2 bị gộp vì < k:', merged_cells or 'không có')

size, minimum = HIERARCHY['feeder_size'], HIERARCHY['feeder_min']
seeds = [HIERARCHY['feeder_seed']] + [HIERARCHY['feeder_seed'] + i for i in range(1, HIERARCHY['robustness_seeds'] + 1)]
sdf = spark.createDataFrame(hh)
cell = Window.partitionBy('tariff', 'acorn_grp')
for j, seed in enumerate(seeds):
    col = 'feeder_idx' if j == 0 else f'feeder_idx_s{j}'
    rn = F.row_number().over(cell.orderBy(F.xxhash64('meter_id', F.lit(seed)), 'meter_id'))
    n = F.count('*').over(cell)
    full = F.floor(n / size)
    raw = F.floor((rn - 1) / size)
    # Last partial feeder (< minimum) merges into the previous one; a cell below `size` is one feeder.
    last_ok = F.when(n % size >= minimum, full).otherwise(full - 1)
    sdf = sdf.withColumn(col, F.when(n < size, F.lit(0)).otherwise(F.least(raw, last_ok)).cast('int'))
hh = sdf.toPandas().sort_values('meter_id').reset_index(drop=True)


def feeder_id(row, col):
    return f"{row['tariff']}/{row['acorn_grp']}/F{int(row[col]):03d}"


hh['feeder_id'] = hh.apply(feeder_id, axis=1, col='feeder_idx')
for j in range(1, len(seeds)):
    hh[f'feeder_id_s{j}'] = hh.apply(feeder_id, axis=1, col=f'feeder_idx_s{j}')
hh['l1_id'] = 'Total/' + hh['tariff']
hh['l2_id'] = hh['l1_id'] + '/' + hh['acorn_grp']
hh['l3_id'] = 'Total/' + hh['feeder_id']
hh['l4_id'] = hh['l3_id'] + '/' + hh['meter_id']

fsz = hh.groupby(['tariff', 'acorn_grp', 'feeder_id']).size().rename('households').reset_index()
cells = hh.groupby(['tariff', 'acorn_grp']).size().rename('cell_households')
fsz = fsz.join(cells, on=['tariff', 'acorn_grp'])
fsz['whole_cell'] = fsz['households'] == fsz['cell_households']
check('FEEDER_SIZE_RULE', ((fsz['households'].between(minimum, size + minimum - 1)) | fsz['whole_cell']).all(),
      fsz['households'].describe().round(1).to_dict())
check('FEEDER_IN_ONE_L2', hh.groupby('feeder_id')['l2_id'].nunique().max() == 1)
check('L2_CELLS_AT_LEAST_K', (cells >= k).all(), cells.to_dict())
check('FEEDER_COUNT_MAIN_SEED', fsz['feeder_id'].nunique() == CONFIG['expected_feeders_main_seed'], fsz['feeder_id'].nunique())
for j in range(1, len(seeds)):
    sj = hh.groupby(f'feeder_id_s{j}').size()
    check(f'FEEDER_SIZE_RULE_SEED{j}', ((sj.between(minimum, size + minimum - 1)) |
                                        sj.index.map(lambda f: sj[f] == cells[tuple(f.split('/')[:2])])).all(), sj.describe().round(1).to_dict())
display(fsz.groupby(['tariff', 'acorn_grp']).agg(feeders=('feeder_id', 'nunique'), min_hh=('households', 'min'),
                                                 max_hh=('households', 'max'), cell_households=('cell_households', 'first')))
fsz.to_csv(out / 'tables' / 'feeder_sizes_main_seed.csv', index=False)
hh['seed_main'] = seeds[0]
hh.to_parquet(data / 'dim_household.parquet', index=False)
'''))

# ---------------------------------------------------------------- L4 grid
CELLS.append(md(r'''
## 2. L4: lưới đầy đủ, điền khoảng trống ngắn, mặt nạ

- **Lưới:** `spark.range(số khe)` cross join với bảng hộ đã `broadcast`, rồi left join Silver theo `(meter_id, ds)`. Phép join này gây một shuffle theo `meter_id`.
- **Điền:** `F.last(y, ignorenulls=True)` trên `rowsBetween(-2, 0)`. Đây là một phép sort theo `(meter_id, ds)` trong mỗi partition, tái dùng đúng phân vùng của join nên không thêm shuffle.
- **Mặt nạ:** các khe của ngày 19/01/2014 (theo bảng NB17) được đặt null **sau khi điền**, và giá trị trong ngày đó không được dùng để điền khe khác.
'''))

CELLS.append(code(r'''
mask_ts = pd.to_datetime(pd.read_csv(nb17 / 'D_system_gap_slots.csv')['ts_end'])
require('MASK_SLOTS', len(mask_ts) == CONFIG['expected_masked_slots'], len(mask_ts))
h0, h1 = pd.Timestamp(CONFIG['history_start']), pd.Timestamp(CONFIG['history_end'])
n_slots = int((h1 - h0) / pd.Timedelta(minutes=30)) + 1
print(f'Lưới: {h0} → {h1}, {n_slots:,} khe × {len(hh):,} hộ = {n_slots * len(hh):,} dòng L4'.replace(',', '.'))

slots = (spark.range(n_slots).select((F.lit(int(h0.timestamp())) + F.col('id') * 1800).cast('timestamp').cast('timestamp_ntz').alias('ds')))
house = F.broadcast(spark.createDataFrame(hh[['meter_id', 'l4_id']]))
grid = slots.crossJoin(house)
silver = (spark.read.parquet(str(silver_path))
          .select('meter_id', F.col('source_timestamp').alias('ds'), F.col('energy_kwh').alias('y_raw'))
          .filter((F.col('ds') >= ntz(h0)) & (F.col('ds') <= ntz(h1)))
          .join(F.broadcast(spark.createDataFrame(hh[['meter_id']])), 'meter_id'))
mask_df = F.broadcast(spark.createDataFrame(pd.DataFrame({'ds': mask_ts.dt.strftime('%Y-%m-%d %H:%M:%S'), 'is_masked': True}))
                      .withColumn('ds', F.col('ds').cast('timestamp_ntz')))
fill = Window.partitionBy('meter_id').orderBy('ds').rowsBetween(-MAX_FILL_GAP, 0)
l4 = (grid.join(silver, ['meter_id', 'ds'], 'left')
      .join(mask_df, 'ds', 'left').withColumn('is_masked', F.coalesce('is_masked', F.lit(False)))
      .withColumn('y_obs', F.when(~F.col('is_masked'), F.col('y_raw')))       # masked values never seed a fill
      .withColumn('y', F.last('y_obs', ignorenulls=True).over(fill))
      .withColumn('y', F.when(F.col('is_masked'), F.lit(None)).otherwise(F.col('y')).cast('double'))
      .withColumn('filled', (F.col('y_obs').isNull() & F.col('y').isNotNull()).cast('int')))
l4_path = str(scratch / 'l4_stage.parquet')
timed('J1a_L4_grid_fill', lambda: l4.select('meter_id', 'l4_id', 'ds', 'y', 'is_masked', 'filled').write.mode('overwrite').parquet(l4_path))
l4 = spark.read.parquet(l4_path)

in_window = (F.col('ds') >= ntz(PANEL_WINDOW_TS_END[0])) & \
            (F.col('ds') <= ntz(PANEL_WINDOW_TS_END[1]))
stats = timed('J1b_L4_checks', lambda: l4.agg(
    F.count('*').alias('rows'), F.sum('filled').alias('filled'),
    F.sum(F.col('y').isNull().cast('long')).alias('null_all'),
    F.sum((in_window & F.col('y').isNull() & ~F.col('is_masked')).cast('long')).alias('null_window_unmasked'),
    F.sum((in_window & F.col('filled').cast('boolean')).cast('long')).alias('filled_window'),
    F.sum(F.col('is_masked').cast('long')).alias('masked_rows')).first().asDict())
print(stats)
require('L4_ROWS', stats['rows'] == n_slots * len(hh), stats['rows'])
require('MASKED_ROWS', stats['masked_rows'] == len(mask_ts) * len(hh), stats['masked_rows'])
# Panel rule guarantees a complete window except the masked day; a fill cannot cross the mask, so a handful of
# slots right after it may stay null. Report rather than hide.
check('L4_WINDOW_COMPLETE_EXCEPT_MASK', stats['null_window_unmasked'] <= len(hh), stats['null_window_unmasked'])
'''))

# ---------------------------------------------------------------- rollup
CELLS.append(md(r'''
## 3. L0–L3 bằng một `rollup`

`rollup(tariff, acorn_grp, feeder_id)` cùng nhóm theo `ds` sinh ra các tập nhóm L3, L2, L1 và L0 trong **một** shuffle. `grouping_id()` cho biết cấp của từng dòng. Bảng hộ được `broadcast`, nên không phải shuffle 127 triệu dòng để gắn thuộc tính. Kết quả được union với L4, rồi ghi ra thư mục `partitionBy('level')`, sắp xếp theo `unique_id, ds`. Notebook không bao giờ phân vùng theo `unique_id`.
'''))

CELLS.append(code(r"""
attrs = F.broadcast(spark.createDataFrame(hh[['meter_id', 'tariff', 'acorn_grp', 'feeder_id']]))
l4.join(attrs, 'meter_id').createOrReplaceTempView('l4_attr')
# GROUP BY ds, ROLLUP(...) yields (ds,t,a,f) = L3, (ds,t,a) = L2, (ds,t) = L1 and (ds) = L0 in one aggregation.
agg = spark.sql(
    'SELECT ds, tariff, acorn_grp, feeder_id, GROUPING_ID() AS gid, '
    'SUM(y) AS y, COUNT(y) AS n_meters, COUNT(*) AS n_expected, MAX(CAST(is_masked AS INT)) AS masked '
    'FROM l4_attr GROUP BY ds, ROLLUP(tariff, acorn_grp, feeder_id)')
# GROUPING_ID() spans (ds, tariff, acorn_grp, feeder_id); ds is always grouped, so 0/1/3/7 = L3/L2/L1/L0.
level_of_gid = F.when(F.col('gid') == 0, 3).when(F.col('gid') == 1, 2).when(F.col('gid') == 3, 1).when(F.col('gid') == 7, 0)
agg = (agg.withColumn('level', level_of_gid.cast('tinyint'))
       .withColumn('unique_id', F.when(F.col('level') == 0, F.lit('Total'))
                   .when(F.col('level') == 1, F.concat_ws('/', F.lit('Total'), 'tariff'))
                   .when(F.col('level') == 2, F.concat_ws('/', F.lit('Total'), 'tariff', 'acorn_grp'))
                   .otherwise(F.concat_ws('/', F.lit('Total'), 'feeder_id')))
       .select('unique_id', 'level', 'ds', F.col('y').cast('double').alias('y'), F.col('n_meters').cast('int'),
               F.col('n_expected').cast('int'), (F.col('masked') == 1).alias('is_masked')))
bottom = l4.select(F.col('l4_id').alias('unique_id'), F.lit(4).cast('tinyint').alias('level'), 'ds', 'y',
                   F.col('y').isNotNull().cast('int').alias('n_meters'), F.lit(1).alias('n_expected'), 'is_masked')
series = (agg.unionByName(bottom)
          .withColumn('is_complete', (F.col('n_meters') == F.col('n_expected')) & ~F.col('is_masked'))
          .withColumn('y', F.when(F.col('is_masked'), F.lit(None)).otherwise(F.col('y'))))
series_path = data / 'series_all_levels'
timed('J1c_rollup_write', lambda: series.repartition(CONFIG['output_files_per_level'], 'level', 'unique_id')
      .sortWithinPartitions('unique_id', 'ds')
      .write.mode('overwrite').partitionBy('level').option('compression', 'zstd').parquet(str(series_path)))
series = spark.read.parquet(str(series_path))
"""))

# ---------------------------------------------------------------- robustness L3
CELLS.append(md(r'''
## 4. L3 theo 2 seed độ vững

Thiết kế mục 4 chỉ chấm SN48, BU(GBM-L4) và AutoETS trên L3 của các seed phụ. Vì vậy notebook chỉ dựng L3 cho hai seed này, mỗi seed khoảng 89 chuỗi, lưu vào `series_L3_robustness/`.
'''))

CELLS.append(code(r'''
rob = []
for j in range(1, len(seeds)):
    a = F.broadcast(spark.createDataFrame(hh[['meter_id', f'feeder_id_s{j}']].rename(columns={f'feeder_id_s{j}': 'feeder_id'})))
    rob.append(l4.join(a, 'meter_id').groupBy('feeder_id', 'ds')
               .agg(F.sum('y').alias('y'), F.count('y').alias('n_meters'), F.count('*').alias('n_expected'),
                    F.max(F.col('is_masked').cast('int')).alias('masked'))
               .select(F.lit(seeds[j]).alias('seed'), F.concat_ws('/', F.lit('Total'), 'feeder_id').alias('unique_id'), 'ds',
                       F.when(F.col('masked') == 1, F.lit(None)).otherwise(F.col('y')).cast('double').alias('y'),
                       F.col('n_meters').cast('int'), F.col('n_expected').cast('int'),
                       (F.col('masked') == 1).alias('is_masked')))
robust = rob[0]
for r in rob[1:]:
    robust = robust.unionByName(r)
timed('J1d_robustness_L3', lambda: robust.repartition(2, 'seed').sortWithinPartitions('unique_id', 'ds')
      .write.mode('overwrite').partitionBy('seed').option('compression', 'zstd').parquet(str(data / 'series_L3_robustness')))
'''))

# ---------------------------------------------------------------- tests
CELLS.append(md(r'''
## 5. Test hợp đồng

1. **Khóa duy nhất:** `(unique_id, ds)` không trùng.
2. **Lưới đầy đủ:** mọi chuỗi có đúng `số khe` dòng.
3. **Nhất quán:** với mọi chuỗi cha và mọi khe, |y_cha − Σ y_con| < 10⁻⁶, và n_meters của cha bằng tổng n_meters của các con. Test này chạy bằng Spark trên **toàn bộ** bảng, không lấy mẫu.
4. **Cửa sổ panel:** trong cửa sổ SEL+EVAL, ngoài mặt nạ, mọi chuỗi tổng hợp đều `is_complete`.
5. **Mặt nạ:** ở các khe bị che, mọi chuỗi đều có `y` null.
'''))

CELLS.append(code(r'''
n_series_expected = 1 + hh['tariff'].nunique() + hh['l2_id'].nunique() + hh['feeder_id'].nunique() + len(hh)
per_series = timed('T_counts', lambda: series.groupBy('level').agg(F.countDistinct('unique_id').alias('series'), F.count('*').alias('rows')).toPandas().sort_values('level'))
display(per_series)
require('SERIES_COUNT', int(per_series['series'].sum()) == n_series_expected, (int(per_series['series'].sum()), n_series_expected))
require('FULL_GRID', (per_series['rows'] == per_series['series'] * n_slots).all(), per_series.to_dict('records'))
dups = timed('T_unique', lambda: series.groupBy('unique_id', 'ds').count().filter('count > 1').count())
require('UNIQUE_KEY', dups == 0, dups)

parent_of = pd.concat([
    pd.DataFrame({'unique_id': hh['l4_id'], 'parent_id': hh['l3_id']}),
    hh[['l3_id', 'l2_id']].drop_duplicates().rename(columns={'l3_id': 'unique_id', 'l2_id': 'parent_id'}),
    hh[['l2_id', 'l1_id']].drop_duplicates().rename(columns={'l2_id': 'unique_id', 'l1_id': 'parent_id'}),
    hh[['l1_id']].drop_duplicates().rename(columns={'l1_id': 'unique_id'}).assign(parent_id='Total')])
edges = F.broadcast(spark.createDataFrame(parent_of))
children = (series.join(edges, 'unique_id').groupBy('parent_id', 'ds')
            .agg(F.sum('y').alias('y_children'), F.sum('n_meters').alias('n_children')))
parents = series.select(F.col('unique_id').alias('parent_id'), 'ds', 'y', 'n_meters')
coh = timed('T_coherence', lambda: parents.join(children, ['parent_id', 'ds']).agg(
    F.max(F.abs(F.col('y') - F.col('y_children'))).alias('max_abs_err'),
    F.sum((F.col('n_meters') != F.col('n_children')).cast('long')).alias('n_mismatch'),
    F.sum((F.col('y').isNull() != F.col('y_children').isNull()).cast('long')).alias('null_mismatch'),
    F.count('*').alias('pairs')).first().asDict())
print(coh)
require('COHERENCE', (coh['max_abs_err'] or 0.0) < CONFIG['coherence_tolerance'] and coh['n_mismatch'] == 0 and coh['null_mismatch'] == 0, coh)

win = timed('T_window', lambda: series.filter(in_window & (F.col('level') < 4) & ~F.col('is_masked')).agg(
    F.sum((~F.col('is_complete')).cast('long')).alias('incomplete'), F.count('*').alias('rows')).first().asDict())
check('AGGREGATES_COMPLETE_IN_WINDOW', win['incomplete'] <= stats['null_window_unmasked'] * 4, win)
mask_ok = timed('T_mask', lambda: series.filter(F.col('is_masked')).agg(F.sum(F.col('y').isNotNull().cast('long'))).first()[0])
require('MASK_NULL_EVERYWHERE', mask_ok == 0, mask_ok)
'''))

# ---------------------------------------------------------------- dim_series + S
CELLS.append(md(r'''
## 6. `dim_series` và ma trận S

**Thang đo.** `s48` là MAE của seasonal naive lag 48, `q48` là MSE tương ứng. Cả hai tính trên cửa sổ thang đo, `ts_end` từ 01/03/2013 00:30 đến 01/09/2013 00:00. Đây là mẫu số của MASE48 và RMSSE48 cho mọi mô hình về sau.

Panel chỉ bảo đảm dữ liệu đầy đủ từ 09/2013. Trước mốc đó, chuỗi tổng hợp của hàng nghìn hộ gần như khe nào cũng thiếu vài hộ: trong lượt chạy đầu, Total chỉ đầy đủ ở 7% số khe. Nếu chỉ dùng các cặp khe đầy đủ, thang đo sẽ được ước lượng trên một mẫu nhỏ và lệch; khi đó Total/Std ra s48 lớn hơn cả Total.

Vì vậy, với mỗi khe có `n_meters ≥ 95% n_expected` (gọi là khe *đủ điều kiện*), notebook tính **trung bình mỗi hộ có mặt** `ȳ = y / n_meters`. Sau đó:

- `s48 = n_expected · mean|ȳ_t − ȳ_{t−48}|` trên các cặp khe cùng đủ điều kiện;
- `q48`, tải trung bình và năng lượng 28 ngày tính theo cùng cách.

Phép quy đổi này **chỉ dùng cho mẫu số**, chuỗi `y` giữ nguyên, nên tính nhất quán giữa các cấp không đổi. Ở L4, `n_expected = 1`, nên công thức trùng với định nghĩa gốc.

Hộ có `s48 = 0` (tải bằng 0 suốt cửa sổ thang đo) không có MASE48. Các hộ này có `mase_eligible = false`: bị loại khỏi trung bình MASE48 cấp L4, nhưng vẫn nằm trong nMAE gộp và trong mọi chuỗi tổng hợp. Danh sách được ghi lại trong bằng chứng.

**Năng lượng 28 ngày** (`energy_28d`) là tổng kWh của 28 ngày cuối trước mốc thang đo; nó là trọng số WMASE.

**Cờ công khai:** `is_public = level ≤ 3 AND n_households ≥ 5`.

**Ma trận S** có kích thước (số chuỗi × số hộ), dạng CSR, sắp xếp L0 → L4. Notebook kiểm tra S·b khớp với bảng trên 200 khe ngẫu nhiên.
'''))

CELLS.append(code(r'''
s0, s1 = [pd.Timestamp(x) for x in SCALE_WINDOW_TS_END]
SCALE_MIN_PRESENT = CONFIG['scale_min_present_share']
lag = Window.partitionBy('unique_id').orderBy('ds')
scale = (series.filter((F.col('ds') >= ntz(s0 - pd.Timedelta(days=1))) &
                       (F.col('ds') <= ntz(s1)))
         .withColumn('ok', ~F.col('is_masked') & (F.col('n_meters') >= F.ceil(F.col('n_expected') * SCALE_MIN_PRESENT)) & (F.col('n_meters') > 0))
         .withColumn('ybar', F.when(F.col('ok'), F.col('y') / F.col('n_meters')))
         .withColumn('ybar48', F.lag('ybar', 48).over(lag))
         .filter(F.col('ds') >= ntz(s0)))
pair = F.col('ybar').isNotNull() & F.col('ybar48').isNotNull()
d28 = s1 - pd.Timedelta(days=28)
scale_stats = timed('J1e_scale', lambda: scale.groupBy('unique_id').agg(
    (F.first('n_expected') * F.avg(F.when(pair, F.abs(F.col('ybar') - F.col('ybar48'))))).alias('s48_mae'),
    (F.first('n_expected') ** 2 * F.avg(F.when(pair, (F.col('ybar') - F.col('ybar48')) ** 2))).alias('s48_mse'),
    F.sum(pair.cast('int')).alias('s48_pairs'),
    (F.first('n_expected') * F.avg('ybar')).alias('mean_load_scale'),
    (F.first('n_expected') * F.avg(F.when(F.col('ds') > ntz(d28), F.col('ybar'))) * 28 * 48).alias('energy_28d'),
    F.avg(F.col('is_complete').cast('double')).alias('complete_share_scale'),
    F.avg(F.col('ok').cast('double')).alias('eligible_share_scale')).toPandas())

ds_rows = []
ds_rows.append({'unique_id': 'Total', 'level': 0, 'parent_id': None, 'tariff': None, 'acorn_grp': None, 'feeder_id': None,
                'n_households': len(hh)})
for t, g in hh.groupby('tariff'):
    ds_rows.append({'unique_id': f'Total/{t}', 'level': 1, 'parent_id': 'Total', 'tariff': t, 'acorn_grp': None, 'feeder_id': None, 'n_households': len(g)})
for (t, a), g in hh.groupby(['tariff', 'acorn_grp']):
    ds_rows.append({'unique_id': f'Total/{t}/{a}', 'level': 2, 'parent_id': f'Total/{t}', 'tariff': t, 'acorn_grp': a, 'feeder_id': None, 'n_households': len(g)})
for (t, a, f), g in hh.groupby(['tariff', 'acorn_grp', 'feeder_id']):
    ds_rows.append({'unique_id': f'Total/{f}', 'level': 3, 'parent_id': f'Total/{t}/{a}', 'tariff': t, 'acorn_grp': a, 'feeder_id': f, 'n_households': len(g)})
l4_dim = hh.assign(unique_id=hh['l4_id'], level=4, parent_id=hh['l3_id'], n_households=1)[
    ['unique_id', 'level', 'parent_id', 'tariff', 'acorn_grp', 'feeder_id', 'n_households']]
dim_series = pd.concat([pd.DataFrame(ds_rows), l4_dim], ignore_index=True)
dim_series = dim_series.merge(scale_stats, on='unique_id', how='left')
dim_series['is_public'] = (dim_series['level'] <= 3) & (dim_series['n_households'] >= HIERARCHY['privacy_k'])
dim_series['is_proxy_feeder'] = dim_series['level'] == 3
dim_series = dim_series.sort_values(['level', 'unique_id']).reset_index(drop=True)
dim_series.to_parquet(data / 'dim_series.parquet', index=False)
check('SCALE_DEFINED_ALL_AGGREGATES', dim_series.loc[dim_series['level'] < 4, 's48_mae'].gt(0).all(),
      dim_series.loc[dim_series['level'] < 4, 's48_mae'].describe().to_dict())
dim_series['mase_eligible'] = dim_series['s48_mae'].gt(0)
no_scale = dim_series.loc[~dim_series['mase_eligible'], ['unique_id', 'level', 's48_mae', 'mean_load_scale', 's48_pairs']]
no_scale.to_csv(out / 'tables' / 'series_without_mase_scale.csv', index=False)
check('SCALE_UNDEFINED_ONLY_FEW_L4', (no_scale['level'] == 4).all() and len(no_scale) <= 0.001 * len(hh),
      f"{len(no_scale)} chuỗi không có s48 > 0 (mase_eligible = false): {no_scale['unique_id'].tolist()}")
check('SCALE_PAIRS_AGGREGATES', dim_series.loc[dim_series['level'] < 4, 's48_pairs'].min() >= 0.5 * 48 * (s1 - s0).days,
      dim_series.loc[dim_series['level'] < 4, ['unique_id', 's48_pairs', 'eligible_share_scale']].to_dict('records')[:11])
dim_series.to_parquet(data / 'dim_series.parquet', index=False)
agg_scale = dim_series[dim_series['level'] <= 2][['unique_id', 'n_households', 's48_mae', 'mean_load_scale', 's48_pairs', 'complete_share_scale', 'eligible_share_scale']]
agg_scale = agg_scale.assign(s48_per_household=agg_scale['s48_mae'] / agg_scale['n_households'], s48_over_mean=agg_scale['s48_mae'] / agg_scale['mean_load_scale'])
display(agg_scale)
agg_scale.to_csv(out / 'tables' / 'scale_L0_L2.csv', index=False)
display(dim_series.groupby('level').agg(series=('unique_id', 'size'), households_min=('n_households', 'min'),
                                        households_max=('n_households', 'max'), public=('is_public', 'sum'),
                                        s48_median=('s48_mae', 'median')))

order = dim_series['unique_id'].tolist()
bottom_ids = dim_series.loc[dim_series['level'] == 4, 'unique_id'].tolist()
col_of = {u: i for i, u in enumerate(bottom_ids)}
anc = hh.set_index('l4_id')[['l3_id', 'l2_id', 'l1_id']]
rows_idx, cols_idx = [], []
row_of = {u: i for i, u in enumerate(order)}
for b in bottom_ids:
    j = col_of[b]
    for u in ['Total', anc.at[b, 'l1_id'], anc.at[b, 'l2_id'], anc.at[b, 'l3_id'], b]:
        rows_idx.append(row_of[u]); cols_idx.append(j)
S = sp.csr_matrix((np.ones(len(rows_idx), dtype=np.float64), (rows_idx, cols_idx)), shape=(len(order), len(bottom_ids)))
require('S_SHAPE', S.shape == (n_series_expected, len(hh)) and S.nnz == 5 * len(hh), (S.shape, S.nnz))
sp.save_npz(data / 'S.npz', S)
(data / 'series_order.json').write_text(json.dumps({'rows': order, 'columns': bottom_ids}), encoding='utf-8')
tags = {f'L{l}': dim_series.loc[dim_series['level'] == l, 'unique_id'].tolist() for l in range(5)}
(data / 'tags.json').write_text(json.dumps(tags), encoding='utf-8')

rng = np.random.default_rng(20131101)
all_ds = pd.date_range(h0, h1, freq='30min')
sample_ds = sorted(set(all_ds[rng.choice(len(all_ds), 200, replace=False)]) | {mask_ts.iloc[0]})
sdf_ds = F.broadcast(spark.createDataFrame(pd.DataFrame({'ds': [d.strftime('%Y-%m-%d %H:%M:%S') for d in sample_ds]})).withColumn('ds', F.col('ds').cast('timestamp_ntz')))
sample = timed('T_S_sample', lambda: series.join(sdf_ds, 'ds').select('unique_id', 'ds', 'y').toPandas())
wide = sample.pivot(index='unique_id', columns='ds', values='y').reindex(order)
b = wide.loc[bottom_ids].to_numpy()
complete_cols = ~np.isnan(b).any(axis=0)
err = np.nanmax(np.abs(S @ b[:, complete_cols] - wide.to_numpy()[:, complete_cols])) if complete_cols.any() else np.nan
require('S_TIMES_BOTTOM_MATCHES_TABLE', complete_cols.sum() > 0 and err < CONFIG['coherence_tolerance'], f'{err:.3e} trên {int(complete_cols.sum())} khe đầy đủ')
'''))

# ---------------------------------------------------------------- figures
CELLS.append(md(r'''
## 7. Hình

- **H1:** số chuỗi và số dòng theo cấp.
- **H2:** phân bố cỡ pseudo-feeder theo ô L2.
- **H3:** chuỗi L0 và hai chuỗi L1 trong cửa sổ SEL+EVAL, tính theo trung bình mỗi hộ để hai chuỗi L1 có cùng thang đo; vùng tô là ngày bị che.
'''))

CELLS.append(code(r'''
fig, axes = plt.subplots(1, 2, figsize=(10.5, 3.4))
lv = per_series.set_index('level')
names = ['L0 Tổng', 'L1 Tariff', 'L2 Tariff×ACORN', 'L3 Pseudo-feeder', 'L4 Hộ']
axes[0].barh(names[::-1], lv['series'].to_numpy()[::-1], color=LEVEL_COLORS[::-1])
axes[0].set_xscale('log')
for y, v in enumerate(lv['series'].to_numpy()[::-1]):
    axes[0].text(v, y, f' {int(v):,}'.replace(',', '.'), va='center', fontsize=8.5, color=INK)
axes[0].set_xlabel('Số chuỗi (trục log)')
axes[0].set_title('H1 — Chuỗi theo cấp', loc='left', fontsize=10)
groups = list(fsz.groupby(['tariff', 'acorn_grp']))
axes[1].boxplot([g['households'].to_numpy() for _, g in groups], vert=False, widths=0.6,
                medianprops={'color': LEVEL_COLORS[3]}, flierprops={'markersize': 3})
axes[1].set_yticks(range(1, len(groups) + 1), [f'{t}/{a} ({g["feeder_id"].nunique()})' for (t, a), g in groups])
axes[1].axvline(size, color=INK2, lw=0.8, ls='--')
axes[1].set_xlabel('Số hộ mỗi pseudo-feeder (số feeder trong ngoặc)')
axes[1].set_title('H2 — Cỡ pseudo-feeder (proxy)', loc='left', fontsize=10)
fig.tight_layout()
fig.savefig(out / 'figures' / 'H1_H2_hierarchy.png', dpi=150, bbox_inches='tight'); plt.show(); plt.close(fig)

w0, w1 = [pd.Timestamp(x) for x in PANEL_WINDOW_TS_END]
top = timed('F_top_levels', lambda: series.filter((F.col('level') <= 1) & in_window)
            # Day of the reading = date(ts_start) = date(ds - 30 min) (time contract); only complete 48-slot days plotted.
            .groupBy('unique_id', F.to_date(F.col('ds') - F.expr('INTERVAL 30 MINUTES')).alias('day'))
            .agg(F.avg('y').alias('y'), F.count('y').alias('slots'), F.avg('n_expected').alias('n')).toPandas())
top['day'] = pd.to_datetime(top['day'])
top['per_household'] = np.where(top['slots'] == 48, top['y'] / top['n'], np.nan)
fig, ax = plt.subplots(figsize=(10.5, 3.4))
for (uid, g), color in zip(top.sort_values('day').groupby('unique_id'), LEVEL_COLORS):
    ax.plot(g['day'], g['per_household'], color=color, lw=1.6, label=uid)
ax.axvspan(pd.Timestamp('2014-01-19'), pd.Timestamp('2014-01-20'), color=GRID, lw=0)
ax.axvline(pd.Timestamp('2013-11-01'), color=INK2, lw=0.8, ls='--')
ax.annotate('EVAL →', (pd.Timestamp('2013-11-01'), 1.0), xycoords=('data', 'axes fraction'), xytext=(4, -2), textcoords='offset points', fontsize=8.5, color=INK2, va='top')
ax.set_ylabel('kWh / nửa giờ / hộ (trung bình ngày)')
ax.set_title('H3 — Chuỗi L0 và L1 trong cửa sổ SEL + EVAL, theo ngày của ts_start (vùng xám: ngày bị che)', loc='left', fontsize=10)
ax.legend(frameon=False, ncol=3, loc='lower left')
fig.savefig(out / 'figures' / 'H3_top_levels.png', dpi=150, bbox_inches='tight'); plt.show(); plt.close(fig)
'''))

# ---------------------------------------------------------------- runs + package
CELLS.append(md(r'''
## 8. Bảng `runs`, manifest và ZIP

Dòng J1 ghi thời gian tổng của toàn bộ job dựng tầng chuỗi, số dòng vào/ra và cấu hình Spark. Thời gian từng bước con nằm trong `query_seconds`. Spark event log được lưu trong `eventlog/`, phục vụ NB25.

Thư mục `DATA/` là dataset đầu vào cho NB19 trở đi. Bạn tải lên Kaggle **nguyên thư mục này**, gồm cả `DATA_MANIFEST.json`.
'''))

CELLS.append(code(r'''
J1_WALL = time.perf_counter() - J1_START
rows_out = int(per_series['rows'].sum())
runs = pd.DataFrame([{
    'run_id': run_id, 'git_sha': CONFIG['protocol_commit'], 'protocol_tag': CONFIG['protocol_tag'], 'job': 'J1_hierarchy_build',
    'stage': 'all', 'master': CONFIG['spark_master'], 'cores_logical': os.cpu_count(), 'cores_physical': None,
    'shuffle_partitions': CONFIG['shuffle_partitions'], 'input_partitions': None, 'aqe_coalesce': spark.conf.get('spark.sql.adaptive.coalescePartitions.enabled', 'true') == 'true',
    'n_series': int(per_series['series'].sum()), 'n_origins': None, 'n_rows_in': int(stats['rows']), 'n_rows_out': rows_out,
    'rep': 1, 'cold_warm': 'cold', 'wall_s': round(J1_WALL, 2), 'series_per_s': per_series['series'].sum() / J1_WALL,
    'forecasts_per_s': None, 'start_ts': J1_START_TS,
    'env_json': json.dumps({'python': sys.version, 'spark': spark.version, 'pandas': pd.__version__, 'platform': platform.platform(),
                            'query_seconds': query_seconds}),
    'event_log_path': 'eventlog/'}])
runs.to_parquet(data / 'runs.parquet', index=False)
display(runs[['job', 'wall_s', 'n_series', 'n_rows_in', 'n_rows_out']])

files = []
for p in sorted(data.rglob('*')):
    if p.is_file() and not p.name.startswith(('.', '_')):
        files.append({'path': p.relative_to(data).as_posix(), 'bytes': p.stat().st_size, 'sha256': sha256(p)})
manifest = {'run_id': run_id, 'protocol_tag': CONFIG['protocol_tag'], 'protocol_commit': CONFIG['protocol_commit'],
            'history': [CONFIG['history_start'], CONFIG['history_end']], 'n_slots': n_slots,
            'n_series': int(per_series['series'].sum()), 'rows': rows_out, 'households': len(hh),
            'feeders_main_seed': int(fsz['feeder_id'].nunique()), 'files': files}
manifest['data_files_manifest_sha256'] = hashlib.sha256(json.dumps(files, sort_keys=True).encode()).hexdigest()
(data / 'DATA_MANIFEST.json').write_text(json.dumps(manifest, indent=2), encoding='utf-8')
summary = {'run_id': run_id, 'notebook': '18_hierarchy_build_cpu.ipynb', 'checks': checks, 'query_seconds': query_seconds,
           'J1_wall_s': J1_WALL, 'per_level': per_series.to_dict('records'), 'coherence': coh, 'L4_stats': stats,
           'merged_L2_cells': merged_cells, 'data_files_manifest_sha256': manifest['data_files_manifest_sha256'],
           'data_bytes': sum(f['bytes'] for f in files)}
(out / 'summary.json').write_text(json.dumps(summary, ensure_ascii=False, indent=2, default=str), encoding='utf-8')
(out / 'config.json').write_text(json.dumps(CONFIG, ensure_ascii=False, indent=2), encoding='utf-8')
pd.DataFrame(checks).to_csv(out / 'checks.csv', index=False)
archive = out.with_name(run_id + '_EVIDENCE.zip')
with zipfile.ZipFile(archive, 'w', zipfile.ZIP_DEFLATED) as bundle:   # evidence only; DATA/ stays a folder
    for p in sorted(out.rglob('*')):
        if p.is_file() and 'DATA' not in p.relative_to(out).parts:
            bundle.write(p, run_id + '/' + p.relative_to(out).as_posix())
    bundle.write(data / 'DATA_MANIFEST.json', run_id + '/DATA/DATA_MANIFEST.json')
    bundle.write(data / 'dim_series.parquet', run_id + '/DATA/dim_series.parquet')
    bundle.write(data / 'dim_household.parquet', run_id + '/DATA/dim_household.parquet')
spark.stop()
shutil.rmtree(scratch, ignore_errors=True)
print(pd.DataFrame(checks)['status'].value_counts().to_dict(), '| DATA:', round(summary['data_bytes'] / 1e9, 2), 'GB | J1', round(J1_WALL / 60, 1), 'phút')
display(FileLink(str(archive)))
'''))

notebook = {'cells': CELLS,
            'metadata': {'kernelspec': {'display_name': 'Python 3', 'language': 'python', 'name': 'python3'},
                         'language_info': {'name': 'python'}},
            'nbformat': 4, 'nbformat_minor': 5}
for i, cell in enumerate(notebook['cells']):
    cell['id'] = f'nb18-{i:02d}'
TARGET.write_text(json.dumps(notebook, ensure_ascii=False, indent=1) + '\n', encoding='utf-8')
print('Wrote', TARGET, '| protocol commit', PROTOCOL_COMMIT)
