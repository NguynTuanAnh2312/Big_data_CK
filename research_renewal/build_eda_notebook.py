"""Build 11_exploratory_data_analysis.ipynb (NB11, report section 1.4.1)."""

import json
from pathlib import Path

HERE = Path(__file__).resolve().parent
TARGET = HERE / '11_exploratory_data_analysis.ipynb'


def md(text):
    return {'cell_type': 'markdown', 'metadata': {}, 'source': text.strip('\n')}


def code(text):
    return {'cell_type': 'code', 'metadata': {}, 'execution_count': None, 'outputs': [],
            'source': text.strip('\n')}


CELLS = []

CELLS.append(md(r'''
# NB11 — Khám phá dữ liệu London trên tầng Silver

Notebook bổ sung số liệu và hình cho **mục 1.4.1 Dữ liệu**. Spark đọc Silver của NB01 (**167.811.461 dòng, 5.561 công tơ**) và chỉ thực hiện các phép tổng hợp nhẹ. Notebook không tạo cửa sổ, không huấn luyện và không đọc kết quả dự báo.

### Chạy trên Kaggle

Gắn dataset **NB01 DATA** gồm `DATA_MANIFEST.json` và thư mục `silver`. Để `silver_root=''` thì notebook tự tìm đúng thư mục theo định danh manifest đã nghiệm thu. Chỉ cần CPU, không cần GPU. Silver khoảng 0,53 GB nên một phiên CPU Kaggle 4 core là đủ.

### Ranh giới tập dùng trong notebook

Các mốc trùng với mô hình thực dùng ở NB10, theo nhãn thời gian nguồn và khoảng nửa mở `[đầu, cuối)`:

| Tập | Khoảng | Vai trò |
|---|---|---|
| TRAIN | 23/11/2011 → trước 01/09/2013 | Huấn luyện các mô hình thành phần |
| VALIDATION | 01/09/2013 → trước 01/11/2013 | Tháng 9 là `STOP` để dừng sớm, tháng 10 là `SELECT` để so sánh |
| TEST | 01/11/2013 → trước 01/03/2014 | Đánh giá cuối |

Thống kê ở đây tính trên **mọi dòng Silver** trong từng khoảng. Tập TEST của NB10 chỉ gồm 27.697.598 khóa đủ lịch sử 336 bước, nên trung bình ở đây có thể lệch nhẹ so với con số trên khóa TEST trong mục 1.5.

### Sản phẩm

| Mã | Sản phẩm | Dùng trong báo cáo |
|---|---|---|
| T1 | Thống kê kWh theo TRAIN / VALIDATION / TEST | Mô tả dữ liệu, so sánh mức tải giữa các tập |
| T2 | Thống kê trên nhóm công tơ có mặt ở cả ba tập | Tách ảnh hưởng mùa khỏi thay đổi thành phần công tơ |
| T3 | Số công tơ và tải theo nhóm Std / ToU | Mô tả trường biểu giá |
| H1 | Histogram kWh với trục log | Phân phối lệch phải, cơ sở giải thích L1 → trung vị |
| H2 | Tải trung bình theo nửa giờ, ngày thường và cuối tuần | Biện minh biến lịch và cờ cuối tuần |
| H3 | Heatmap nửa giờ × thứ trong tuần | Chu kỳ ngày và tuần |
| H4 | Tải trung bình theo tháng | Tính mùa vụ, giải thích sai số TEST |
| H5 | ACF đến lag 336 trên mẫu công tơ | Biện minh lag 1, 48, 336 |
| H6 | Phân phối tải trung bình của từng công tơ | Khác biệt thang tải giữa công tơ |

Kết quả nằm trong `/kaggle/working/RENEWAL_11_EDA_<thời điểm>/` và tệp ZIP cùng tên.
'''))

CELLS.append(code(r'''
import importlib.util
import subprocess
import sys

for package, spec in [('pyspark', 'pyspark==4.0.4'), ('pyarrow', 'pyarrow'), ('pandas', 'pandas'),
                      ('matplotlib', 'matplotlib'), ('IPython', 'IPython')]:
    if importlib.util.find_spec(package) is None:
        subprocess.check_call([sys.executable, '-m', 'pip', 'install', spec])
print('Python', sys.version)
'''))

CELLS.append(md(r'''
## Cấu hình

`acf_window` nằm hoàn toàn trong TRAIN, vì vậy lựa chọn lag được biện minh mà không cần nhìn dữ liệu VALIDATION hoặc TEST. Mẫu ACF lấy theo thứ tự băm `SHA256(seed|meter_id)` trong các công tơ có độ phủ đạt ngưỡng.
'''))

CELLS.append(code(r'''
CONFIG = {
    'input_root': '/kaggle/input',
    'output_root': '/kaggle/working',
    'silver_root': '',                 # để trống: tự tìm DATA NB01 theo định danh manifest
    'expected_silver_rows': 167811461, # đặt None khi chạy dữ liệu kiểm thử
    'spark_master': 'local[4]',
    'driver_memory': '12g',
    'shuffle_partitions': 64,
    'percentile_accuracy': 100000,     # sai số hạng tương đối của percentile_approx ≈ 1/accuracy
    'hist_min_kwh': 0.001,
    'hist_bins_per_decade': 20,
    'acf_window': ['2013-01-01', '2013-09-01'],
    'acf_min_coverage': 0.95,
    'acf_meters': 100,
    'acf_max_lag': 336,
    'seed': 42,
}

NB01_DATA_FILES_MANIFEST_SHA256 = '25bf7c8dc55a1b85e25f7a4098afb3d24c277141a5e05bfdce13433fb68d3566'

SPLITS = [  # (tên chi tiết, tập công bố, bắt đầu, kết thúc)
    ('TRAIN', 'TRAIN', '2011-11-01', '2013-09-01'),
    ('VALIDATION_STOP', 'VALIDATION', '2013-09-01', '2013-10-01'),
    ('VALIDATION_SELECT', 'VALIDATION', '2013-10-01', '2013-11-01'),
    ('TEST', 'TEST', '2013-11-01', '2014-03-01'),
]
PUBLIC = ['TRAIN', 'VALIDATION', 'TEST']
'''))

CELLS.append(md(r'''
## Khởi tạo Spark và đọc Silver

Ô này kiểm tra số dòng, lưới nửa giờ và việc mọi dòng rơi vào đúng một tập. Thời gian chạy của từng truy vấn được ghi lại trong `query_seconds`.
'''))

CELLS.append(code(r'''
from datetime import datetime, timezone
from pathlib import Path
import hashlib
import json
import math
import platform
import shutil
import time
import zipfile

import numpy as np
import pandas as pd
import matplotlib
import matplotlib.pyplot as plt
from IPython.display import display, Image, FileLink
from pyspark.sql import SparkSession, functions as F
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
        if (value.get('data_files_manifest_sha256') == NB01_DATA_FILES_MANIFEST_SHA256
                and (manifest.parent / 'silver').is_dir()):
            found.append(manifest.parent / 'silver')
    if len(found) != 1:
        raise ValueError('Cần đúng một DATA NB01 đã nghiệm thu; tìm thấy: ' + str(found)
                         + '. Gắn dataset hoặc đặt CONFIG["silver_root"].')
    return found[0]


run_id = 'RENEWAL_11_EDA_' + datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%SZ')
out = Path(CONFIG['output_root']) / run_id
(out / 'tables').mkdir(parents=True)
(out / 'figures').mkdir()
scratch = Path(CONFIG['output_root']) / (run_id + '_spark_scratch')
scratch.mkdir()

silver_path = locate_silver()
print('Silver:', silver_path)

spark = (SparkSession.builder.master(CONFIG['spark_master']).appName('NB11_EDA')
         .config('spark.driver.memory', CONFIG['driver_memory'])
         .config('spark.sql.shuffle.partitions', str(CONFIG['shuffle_partitions']))
         .config('spark.sql.session.timeZone', 'UTC')
         .config('spark.sql.execution.arrow.pyspark.enabled', 'true')
         .config('spark.local.dir', str(scratch))
         .getOrCreate())
spark.sparkContext.setLogLevel('ERROR')
print('Spark', spark.version, CONFIG['spark_master'])

query_seconds = {}


def timed(name, action):
    start = time.perf_counter()
    result = action()
    query_seconds[name] = round(time.perf_counter() - start, 2)
    print(f'{name}: {query_seconds[name]} s')
    return result


def ntz(day):
    return F.expr(f"TIMESTAMP_NTZ'{day} 00:00:00'")


silver = spark.read.parquet(str(silver_path))
print(silver.schema.simpleString())

split_expr = F.lit(None).cast('string')
public_expr = F.lit(None).cast('string')
for name, public, start, end in reversed(SPLITS):
    inside = (F.col('ts') >= ntz(start)) & (F.col('ts') < ntz(end))
    split_expr = F.when(inside, F.lit(name)).otherwise(split_expr)
    public_expr = F.when(inside, F.lit(public)).otherwise(public_expr)

df = (silver.select('meter_id', F.col('source_timestamp').alias('ts'), F.col('energy_kwh').alias('kwh'),
                    F.coalesce(F.col('tariff'), F.lit('Không rõ')).alias('tariff'), 'year_month')
      .withColumn('split', split_expr)
      .withColumn('public_split', public_expr)
      .withColumn('slot', F.hour('ts') * 2 + (F.minute('ts') >= 30).cast('int'))
      .withColumn('dow', (F.dayofweek('ts') + 5) % 7))          # 0 = Thứ Hai, ..., 6 = Chủ nhật

checks = timed('Q0 kiểm tra Silver', lambda: df.agg(
    F.count('*').alias('rows'),
    F.countDistinct('meter_id').alias('meters'),
    F.sum(F.col('split').isNull().cast('long')).alias('rows_outside_splits'),
    F.sum(((F.minute('ts') % 30 != 0) | (F.second('ts') != 0)).cast('long')).alias('off_grid_rows'),
    F.sum((F.col('kwh').isNull() | (F.col('kwh') < 0) | F.isnan('kwh')).cast('long')).alias('invalid_kwh'),
    F.min('ts').alias('first_ts'), F.max('ts').alias('last_ts')).first().asDict())
display(pd.DataFrame([checks]))
if CONFIG['expected_silver_rows'] is not None and checks['rows'] != CONFIG['expected_silver_rows']:
    raise ValueError('Số dòng Silver khác bản NB01 đã nghiệm thu')
if checks['rows_outside_splits'] or checks['off_grid_rows'] or checks['invalid_kwh']:
    raise ValueError('Silver có dòng ngoài tập, lệch lưới hoặc kWh không hợp lệ')


def save_table(frame, name):
    frame.to_csv(out / 'tables' / f'{name}.csv', index=False, encoding='utf-8')


def save_figure(fig, name):
    path = out / 'figures' / f'{name}.png'
    fig.savefig(path, dpi=200, bbox_inches='tight', facecolor='white')
    plt.close(fig)
    display(Image(filename=str(path)))


# Bảng màu: thứ tự cố định, màu theo thực thể (TRAIN/VALIDATION/TEST; Std/ToU; ngày thường/cuối tuần).
COLORS = {'TRAIN': '#2a78d6', 'VALIDATION': '#eb6834', 'TEST': '#1baf7a',
          'Std': '#2a78d6', 'ToU': '#eb6834', 'weekday': '#2a78d6', 'weekend': '#eb6834'}
INK, INK2, GRID = '#0b0b0b', '#52514e', '#e4e3df'
plt.rcParams.update({'font.size': 10, 'axes.edgecolor': INK2, 'axes.labelcolor': INK, 'xtick.color': INK2,
                     'ytick.color': INK2, 'axes.titleweight': 'bold', 'axes.titlesize': 11,
                     'legend.frameon': False, 'lines.linewidth': 2})


def tidy(ax):
    ax.spines[['top', 'right']].set_visible(False)
    ax.grid(axis='y', color=GRID, linewidth=0.8)
    ax.set_axisbelow(True)


def ref_lines(ax, items, headroom=1.3):
    """Vertical reference lines; labels staggered in a reserved band above the data."""
    ax.set_ylim(top=ax.get_ylim()[1] * headroom)
    for i, (value, text, style) in enumerate(items):
        ax.axvline(value, color=INK2, linestyle=style, linewidth=1.1)
        ax.text(value, 0.985 - 0.085 * (i % 2), f' {text}: {value:.3f}', transform=ax.get_xaxis_transform(),
                fontsize=8, color=INK2, va='top', ha='left')


def legend_below(ax, ncol=3):
    ax.legend(loc='upper center', bbox_to_anchor=(0.5, -0.17), ncol=ncol, fontsize=8.5)


SPLIT_LABEL = {'ALL': 'Toàn bộ Silver', 'TRAIN': 'TRAIN', 'VALIDATION': 'VALIDATION',
               'VALIDATION_STOP': '  VALIDATION – STOP (tháng 9)',
               'VALIDATION_SELECT': '  VALIDATION – SELECT (tháng 10)', 'TEST': 'TEST'}
ORDER = ['TRAIN', 'VALIDATION', 'VALIDATION_STOP', 'VALIDATION_SELECT', 'TEST', 'ALL']
'''))

# ---------------------------------------------------------------- T1
CELLS.append(md(r'''
## T1 — Thống kê kWh theo TRAIN / VALIDATION / TEST

Một lượt Spark: mỗi dòng được gắn đồng thời nhãn tập chi tiết, tập công bố và nhãn toàn bộ, rồi tổng hợp theo nhãn. Trung bình, max, độ lệch chuẩn và tỷ lệ 0 là chính xác. Trung vị, P90, P99 dùng `percentile_approx` với độ chính xác 100.000. Giá trị kWh nguồn có ba chữ số thập phân, nên sai số xấp xỉ không làm đổi kết luận.
'''))

CELLS.append(code(r'''
labelled = df.withColumn('label', F.explode(F.array_distinct(F.array(F.lit('ALL'), F.col('public_split'), F.col('split')))))
quantiles = [0.5, 0.9, 0.99]
t1_raw = timed('Q1 thống kê theo tập', lambda: labelled.groupBy('label').agg(
    F.count('*').alias('rows'), F.countDistinct('meter_id').alias('meters'),
    F.mean('kwh').alias('mean'), F.stddev_pop('kwh').alias('std'),
    F.percentile_approx('kwh', quantiles, CONFIG['percentile_accuracy']).alias('q'),
    F.max('kwh').alias('max'), F.sum((F.col('kwh') == 0).cast('long')).alias('zero_rows'),
    F.min('ts').alias('first_ts'), F.max('ts').alias('last_ts')).toPandas())

t1 = t1_raw.copy()
t1[['median', 'p90', 'p99']] = pd.DataFrame(t1['q'].tolist(), index=t1.index)
t1['zero_pct'] = 100 * t1['zero_rows'] / t1['rows']
t1['mean_over_median'] = t1['mean'] / t1['median']
t1['label'] = pd.Categorical(t1['label'], ORDER, ordered=True)
t1 = t1.sort_values('label').drop(columns='q')
t1.insert(0, 'tap', t1['label'].map(SPLIT_LABEL))
t1 = t1[['tap', 'label', 'first_ts', 'last_ts', 'rows', 'meters', 'mean', 'median', 'p90', 'p99', 'max', 'std',
         'zero_rows', 'zero_pct', 'mean_over_median']]
save_table(t1, 'T1_kwh_by_split')

train_mean = float(t1.loc[t1['label'] == 'TRAIN', 'mean'].iloc[0])
t1_view = t1.drop(columns=['label']).rename(columns={
    'tap': 'Tập', 'first_ts': 'Từ', 'last_ts': 'Đến', 'rows': 'Số dòng', 'meters': 'Số công tơ',
    'mean': 'Trung bình', 'median': 'Trung vị', 'p90': 'P90', 'p99': 'P99', 'max': 'Max', 'std': 'Độ lệch chuẩn',
    'zero_rows': 'Số dòng 0', 'zero_pct': '% số 0', 'mean_over_median': 'TB / trung vị'})
t1_view['TB so với TRAIN'] = (t1['mean'].to_numpy() / train_mean - 1) * 100
pd.set_option('display.float_format', lambda v: f'{v:,.4f}')
pd.set_option('display.width', 250)
display(t1_view)
'''))

CELLS.append(md(r'''
## Thống kê theo công tơ (dùng cho T2, T3, H5, H6)

Một lượt Spark tạo bảng 5.561 dòng: số dòng, tổng kWh, số giá trị 0 theo từng tập, nhóm biểu giá và số dòng trong cửa sổ ACF.
'''))

CELLS.append(code(r'''
acf_start, acf_end = CONFIG['acf_window']
in_acf = (F.col('ts') >= ntz(acf_start)) & (F.col('ts') < ntz(acf_end))
aggs = [F.count('*').alias('rows'), F.sum('kwh').alias('kwh_sum'),
        F.sum((F.col('kwh') == 0).cast('long')).alias('zero_rows'),
        F.min('tariff').alias('tariff_min'), F.max('tariff').alias('tariff_max'),
        F.min('ts').alias('first_ts'), F.max('ts').alias('last_ts'),
        F.sum(in_acf.cast('long')).alias('acf_window_rows')]
for name in PUBLIC:
    hit = F.col('public_split') == name
    aggs += [F.sum(hit.cast('long')).alias(f'rows_{name}'),
             F.sum(F.when(hit, F.col('kwh')).otherwise(F.lit(0.0))).alias(f'kwh_{name}')]
meters = timed('Q2 bảng theo công tơ', lambda: df.groupBy('meter_id').agg(*aggs).toPandas())
meters['mean_kwh'] = meters['kwh_sum'] / meters['rows']
meters['tariff_group'] = np.where(meters['tariff_min'] == meters['tariff_max'], meters['tariff_min'], 'Đổi nhóm')
meters['in_all_splits'] = (meters[[f'rows_{n}' for n in PUBLIC]] > 0).all(axis=1)
save_table(meters.sort_values('meter_id'), 'meter_level_summary')
print('Số công tơ:', len(meters), '| có mặt ở cả ba tập:', int(meters['in_all_splits'].sum()),
      '| đổi nhóm biểu giá:', int((meters['tariff_group'] == 'Đổi nhóm').sum()))
'''))

# ---------------------------------------------------------------- T2
CELLS.append(md(r'''
## T2 — Cùng một nhóm công tơ qua ba tập

Số công tơ tham gia thay đổi theo thời gian, nên chênh lệch trung bình giữa các tập có thể đến từ mùa hoặc từ thành phần công tơ. Bảng này chỉ dùng các công tơ có dữ liệu ở cả TRAIN, VALIDATION và TEST. Trung bình theo dòng cho mỗi bản ghi trọng số bằng nhau. Trung bình theo công tơ lấy trung bình tải của từng công tơ rồi tính trung bình đều.
'''))

CELLS.append(code(r'''
cohort = meters[meters['in_all_splits']]
rows = []
for name in PUBLIC:
    per_meter = cohort[f'kwh_{name}'] / cohort[f'rows_{name}']
    rows.append({'tap': name, 'meters': len(cohort), 'rows': int(cohort[f'rows_{name}'].sum()),
                 'row_weighted_mean': cohort[f'kwh_{name}'].sum() / cohort[f'rows_{name}'].sum(),
                 'meter_equal_mean': per_meter.mean(), 'meter_median_of_means': per_meter.median()})
t2 = pd.DataFrame(rows)
base = t2.loc[t2['tap'] == 'TRAIN', 'row_weighted_mean'].iloc[0]
t2['vs_TRAIN_pct'] = (t2['row_weighted_mean'] / base - 1) * 100
save_table(t2, 'T2_common_meter_cohort')
display(t2.rename(columns={'tap': 'Tập', 'meters': 'Số công tơ', 'rows': 'Số dòng',
                           'row_weighted_mean': 'TB theo dòng', 'meter_equal_mean': 'TB đều theo công tơ',
                           'meter_median_of_means': 'Trung vị TB công tơ', 'vs_TRAIN_pct': '% so với TRAIN'}))
'''))

# ---------------------------------------------------------------- grid aggregate
CELLS.append(md(r'''
## Bảng tổng hợp mịn theo tháng × tập × biểu giá × thứ × nửa giờ

Một lượt Spark cho bảng nhỏ (vài chục nghìn dòng). T3, H2, H3 và H4 đều suy ra từ bảng này bằng tổng `count` và `sum`, nên các trung bình là chính xác.
'''))

CELLS.append(code(r'''
grid = timed('Q3 bảng tổng hợp mịn', lambda: df.groupBy('year_month', 'split', 'public_split', 'tariff', 'dow', 'slot').agg(
    F.count('*').alias('rows'), F.sum('kwh').alias('kwh_sum'),
    F.sum((F.col('kwh') == 0).cast('long')).alias('zero_rows')).toPandas())
if int(grid['rows'].sum()) != checks['rows']:
    raise ValueError('Bảng tổng hợp mịn không bảo toàn số dòng')
save_table(grid.sort_values(['year_month', 'split', 'tariff', 'dow', 'slot']), 'grid_month_split_tariff_dow_slot')
print('Số ô:', len(grid))
'''))

# ---------------------------------------------------------------- T3
CELLS.append(md(r'''
## T3 — Nhóm biểu giá Std / ToU

Std là biểu giá cố định. ToU là nhóm nhận biểu giá thay đổi theo thời gian trong thử nghiệm Low Carbon London. Nhãn được lấy theo từng dòng nguồn. Bảng báo cả số công tơ đổi nhóm, nếu có.
'''))

CELLS.append(code(r'''
t3_rows = []
for group, part in meters.groupby('tariff_group'):
    row = {'nhom': group, 'meters': len(part), 'meter_share_pct': 100 * len(part) / len(meters),
           'rows': int(part['rows'].sum()), 'row_share_pct': 100 * part['rows'].sum() / meters['rows'].sum(),
           'row_weighted_mean': part['kwh_sum'].sum() / part['rows'].sum(),
           'median_meter_mean': part['mean_kwh'].median(),
           'zero_pct': 100 * part['zero_rows'].sum() / part['rows'].sum()}
    for name in PUBLIC:
        row[f'meters_{name}'] = int((part[f'rows_{name}'] > 0).sum())
        row[f'mean_{name}'] = part[f'kwh_{name}'].sum() / max(part[f'rows_{name}'].sum(), 1)
    t3_rows.append(row)
t3 = pd.DataFrame(t3_rows).sort_values('meters', ascending=False)
save_table(t3, 'T3_tariff_groups')
display(t3.rename(columns={'nhom': 'Nhóm', 'meters': 'Số công tơ', 'meter_share_pct': '% công tơ', 'rows': 'Số dòng',
                           'row_share_pct': '% dòng', 'row_weighted_mean': 'TB kWh', 'median_meter_mean': 'Trung vị TB công tơ',
                           'zero_pct': '% số 0', 'meters_TRAIN': 'CT TRAIN', 'meters_VALIDATION': 'CT VAL',
                           'meters_TEST': 'CT TEST', 'mean_TRAIN': 'TB TRAIN', 'mean_VALIDATION': 'TB VAL',
                           'mean_TEST': 'TB TEST'}))
'''))

# ---------------------------------------------------------------- H1
CELLS.append(md(r'''
## H1 — Histogram kWh với trục log

Giá trị dương được chia thành 20 bin mỗi bậc thập phân, bắt đầu từ 0,001 kWh. Giá trị 0 không đặt được trên trục log, nên tỷ lệ số 0 được ghi riêng trong chú thích. Trục tung là tỷ lệ phần trăm số dòng dương của từng tập, giúp so sánh hình dạng giữa các tập có quy mô khác nhau.
'''))

CELLS.append(code(r'''
bpd, lo = CONFIG['hist_bins_per_decade'], CONFIG['hist_min_kwh']
bin_expr = F.when(F.col('kwh') == 0, F.lit(-1)).otherwise(
    F.greatest(F.lit(0), F.floor((F.log10('kwh') - math.log10(lo)) * bpd + 1e-9).cast('int')))
hist = timed('Q4 histogram log', lambda: df.groupBy('public_split', bin_expr.alias('bin')).count().toPandas())
hist['left_kwh'] = np.where(hist['bin'] >= 0, lo * 10 ** (hist['bin'] / bpd), 0.0)
hist['right_kwh'] = np.where(hist['bin'] >= 0, lo * 10 ** ((hist['bin'] + 1) / bpd), 0.0)
save_table(hist.sort_values(['public_split', 'bin']), 'H1_histogram_log_bins')

fig, ax = plt.subplots(figsize=(8.5, 4.6))
for name in PUBLIC:
    part = hist[(hist['public_split'] == name) & (hist['bin'] >= 0)].sort_values('bin')
    edges = lo * 10 ** (np.arange(part['bin'].min(), part['bin'].max() + 2) / bpd)
    counts = part.set_index('bin')['count'].reindex(range(part['bin'].min(), part['bin'].max() + 1), fill_value=0)
    share = 100 * counts.to_numpy() / counts.sum()
    zero = 100 * hist.loc[(hist['public_split'] == name) & (hist['bin'] == -1), 'count'].sum() / \
        hist.loc[hist['public_split'] == name, 'count'].sum()
    ax.stairs(share, edges, color=COLORS[name], linewidth=2, label=f'{name} (số 0: {zero:.2f}%)')
overall = t1.set_index('label').loc['ALL']
ax.set_xscale('log')
ref_lines(ax, [(overall['median'], 'trung vị', ':'), (overall['mean'], 'trung bình', '--'), (overall['p99'], 'P99', '-.')])
ax.set_xlabel('Điện năng nửa giờ (kWh, trục log)')
ax.set_ylabel('% số dòng dương của tập')
ax.set_title('Phân phối điện năng nửa giờ lệch phải mạnh')
legend_below(ax)
tidy(ax)
save_figure(fig, 'H1_kwh_histogram_log')
'''))

# ---------------------------------------------------------------- H2
CELLS.append(md(r'''
## H2 — Tải trung bình theo nửa giờ: ngày thường và cuối tuần

Trung bình theo dòng trên toàn bộ Silver. Cuối tuần là Thứ Bảy và Chủ nhật theo nhãn ngày nguồn. Ngày lễ chưa được tách riêng. Nhãn giờ là nhãn nguồn, chưa xác nhận là UTC hay giờ địa phương.
'''))

CELLS.append(code(r'''
grid['weekend'] = grid['dow'] >= 5
profile = grid.groupby(['weekend', 'slot'], as_index=False)[['rows', 'kwh_sum']].sum()
profile['mean_kwh'] = profile['kwh_sum'] / profile['rows']
profile['time'] = profile['slot'].map(lambda s: f'{s // 2:02d}:{30 * (s % 2):02d}')
save_table(profile, 'H2_profile_weekday_weekend')

fig, ax = plt.subplots(figsize=(8.5, 4.4))
for weekend, key, label in [(False, 'weekday', 'Ngày thường (T2–T6)'), (True, 'weekend', 'Cuối tuần (T7–CN)')]:
    part = profile[profile['weekend'] == weekend].sort_values('slot')
    peak = part.loc[part['mean_kwh'].idxmax()]
    ax.plot(part['slot'] / 2, part['mean_kwh'], color=COLORS[key],
            label=f"{label} — đỉnh {peak['time']}: {peak['mean_kwh']:.3f} kWh")
    ax.plot(peak['slot'] / 2, peak['mean_kwh'], 'o', color=COLORS[key], markersize=7,
            markeredgecolor='white', markeredgewidth=1.5)
ax.set_xticks(range(0, 25, 3))
ax.set_xticklabels([f'{h:02d}:00' for h in range(0, 25, 3)])
ax.set_xlim(0, 23.5)
ax.set_xlabel('Thời điểm trong ngày (nhãn nguồn)')
ax.set_ylabel('kWh trung bình mỗi nửa giờ')
ax.set_title('Chu kỳ ngày rõ, cuối tuần lệch hình so với ngày thường')
ax.legend(loc='upper left')
tidy(ax)
save_figure(fig, 'H2_profile_weekday_weekend')

wide = profile.pivot(index='slot', columns='weekend', values='mean_kwh')
print('Chênh lệch tuyệt đối trung bình giữa hai đường (kWh):', round(float((wide[True] - wide[False]).abs().mean()), 4))
print('Khung 08:00–12:00, cuối tuần / ngày thường:',
      round(float(wide.loc[16:23, True].mean() / wide.loc[16:23, False].mean()), 3))
'''))

# ---------------------------------------------------------------- H3
CELLS.append(md(r'''
## H3 — Heatmap nửa giờ × thứ trong tuần

Thang màu tuần tự một sắc. Mỗi ô là trung bình theo dòng trên toàn bộ Silver.
'''))

CELLS.append(code(r'''
heat = grid.groupby(['dow', 'slot'], as_index=False)[['rows', 'kwh_sum']].sum()
heat['mean_kwh'] = heat['kwh_sum'] / heat['rows']
save_table(heat, 'H3_heatmap_dow_slot')
matrix = heat.pivot(index='dow', columns='slot', values='mean_kwh').reindex(index=range(7), columns=range(48))
from matplotlib.colors import LinearSegmentedColormap
blues = LinearSegmentedColormap.from_list('seq_blue', ['#f3f8fe', '#9ec5f4', '#3987e5', '#1c5cab', '#0d366b'])

fig, ax = plt.subplots(figsize=(10, 3.6))
image = ax.imshow(matrix.to_numpy(), aspect='auto', cmap=blues, interpolation='nearest')
ax.set_yticks(range(7))
ax.set_yticklabels(['Thứ Hai', 'Thứ Ba', 'Thứ Tư', 'Thứ Năm', 'Thứ Sáu', 'Thứ Bảy', 'Chủ nhật'])
ax.set_xticks(range(0, 48, 4))
ax.set_xticklabels([f'{h:02d}:00' for h in range(0, 24, 2)])
ax.set_xlabel('Thời điểm trong ngày (nhãn nguồn)')
ax.set_title('Tải trung bình theo nửa giờ và thứ trong tuần')
for side in ax.spines.values():
    side.set_visible(False)
bar = fig.colorbar(image, ax=ax, pad=0.015)
bar.set_label('kWh / nửa giờ')
bar.outline.set_visible(False)
save_figure(fig, 'H3_heatmap_dow_slot')
'''))

# ---------------------------------------------------------------- H4
CELLS.append(md(r'''
## H4 — Tải trung bình theo tháng

Hai đường: toàn bộ công tơ có dữ liệu trong tháng, và nhóm cố định gồm các công tơ có mặt ở cả ba tập (một lượt Spark lọc theo danh sách công tơ). Đường nhóm cố định loại bớt ảnh hưởng của việc công tơ gia nhập dần trong năm 2012. Nền màu đánh dấu ba tập.
'''))

CELLS.append(code(r'''
monthly = grid.groupby('year_month', as_index=False)[['rows', 'kwh_sum', 'zero_rows']].sum()
monthly['mean_kwh'] = monthly['kwh_sum'] / monthly['rows']
cohort_ids = cohort['meter_id'].astype(str).tolist()
cohort_month = timed('Q5 theo tháng, nhóm công tơ cố định', lambda: df.filter(F.col('meter_id').isin(cohort_ids))
                     .groupBy('year_month').agg(F.count('*').alias('cohort_rows'), F.sum('kwh').alias('cohort_kwh'),
                                                F.countDistinct('meter_id').alias('cohort_meters')).toPandas())
month_meters = timed('Q6 số công tơ theo tháng', lambda: df.groupBy('year_month')
                     .agg(F.countDistinct('meter_id').alias('meters')).toPandas())
monthly = monthly.merge(month_meters, on='year_month').merge(cohort_month, on='year_month', how='left')
monthly['cohort_mean_kwh'] = monthly['cohort_kwh'] / monthly['cohort_rows']
monthly = monthly.sort_values('year_month').reset_index(drop=True)
save_table(monthly, 'H4_monthly_mean')
display(monthly[['year_month', 'meters', 'rows', 'mean_kwh', 'cohort_meters', 'cohort_mean_kwh']])

x = pd.to_datetime(monthly['year_month'] + '-15')
fig, ax = plt.subplots(figsize=(9.5, 4.4))
spans = [('TRAIN', '2011-11-01', '2013-09-01'), ('VALIDATION', '2013-09-01', '2013-11-01'), ('TEST', '2013-11-01', '2014-03-01')]
for name, start, end in spans:
    ax.axvspan(pd.Timestamp(start), pd.Timestamp(end), color=COLORS[name], alpha=0.08, linewidth=0)
    ax.text(pd.Timestamp(start) + (pd.Timestamp(end) - pd.Timestamp(start)) / 2, 1.0, name,
            transform=ax.get_xaxis_transform(), ha='center', va='bottom', fontsize=8.5, color=COLORS[name], fontweight='bold')
ax.plot(x, monthly['mean_kwh'], color='#2a78d6', marker='o', markersize=4, label='Mọi công tơ trong tháng')
ax.plot(x, monthly['cohort_mean_kwh'], color='#eb6834', linestyle='--', marker='o', markersize=3.5, zorder=3,
        label=f'Nhóm cố định {len(cohort):,} công tơ có mặt ở cả ba tập'.replace(',', '.'))
ax.set_ylim(bottom=0)
ax.set_xlim(pd.Timestamp('2011-11-01'), pd.Timestamp('2014-03-01'))
ax.set_ylabel('kWh trung bình mỗi nửa giờ')
ax.set_xlabel('Tháng (nhãn nguồn)')
ax.set_title('Tính mùa vụ: tải mùa đông cao hơn rõ rệt', pad=16)
ax.legend(loc='lower left', fontsize=8.5)
tidy(ax)
save_figure(fig, 'H4_monthly_mean')
'''))

# ---------------------------------------------------------------- H5
CELLS.append(md(r'''
## H5 — Tự tương quan (ACF) đến lag 336

Mẫu: `acf_meters` công tơ có độ phủ tối thiểu `acf_min_coverage` trong `acf_window` (nằm trong TRAIN), chọn theo thứ tự băm có seed. Mỗi chuỗi được đặt trên lưới nửa giờ đầy đủ. Ô thiếu không được nội suy; ACF dùng mặt nạ, nên mỗi lag chỉ tính trên các cặp đều quan sát được. Đường là trung vị qua các công tơ, dải là khoảng P25–P75.
'''))

CELLS.append(code(r'''
window_start, window_end = pd.Timestamp(acf_start), pd.Timestamp(acf_end)
window_slots = int((window_end - window_start) / pd.Timedelta(minutes=30))
eligible = meters[meters['acf_window_rows'] >= CONFIG['acf_min_coverage'] * window_slots].copy()
eligible['order'] = eligible['meter_id'].map(lambda m: hashlib.sha256(f"{CONFIG['seed']}|{m}".encode()).hexdigest())
sample_ids = eligible.sort_values('order')['meter_id'].head(CONFIG['acf_meters']).tolist()
print(f'Công tơ đủ độ phủ: {len(eligible)} | lấy mẫu: {len(sample_ids)} | số ô mỗi chuỗi: {window_slots}')
if not sample_ids:
    raise ValueError('Không có công tơ đạt ngưỡng độ phủ ACF')

series = timed('Q7 chuỗi mẫu ACF', lambda: df.filter(F.col('meter_id').isin(sample_ids) & in_acf)
               .select('meter_id', 'ts', 'kwh').toPandas())
series['index'] = ((pd.to_datetime(series['ts']) - window_start) // pd.Timedelta(minutes=30)).astype('int64')


def masked_acf(values, mask, max_lag):
    centered = np.where(mask, values - values[mask].mean(), 0.0)
    weight = mask.astype('float64')
    size = 1 << int(np.ceil(np.log2(2 * len(values))))
    fx, fm = np.fft.rfft(centered, size), np.fft.rfft(weight, size)
    numerator = np.fft.irfft(fx * np.conj(fx), size)[:max_lag + 1]
    pairs = np.rint(np.fft.irfft(fm * np.conj(fm), size)[:max_lag + 1])
    variance = (centered ** 2).sum() / weight.sum()
    return numerator / pairs / variance


max_lag = CONFIG['acf_max_lag']
curves = []
for meter_id, part in series.groupby('meter_id'):
    values = np.zeros(window_slots)
    mask = np.zeros(window_slots, dtype=bool)
    values[part['index'].to_numpy()] = part['kwh'].to_numpy()
    mask[part['index'].to_numpy()] = True
    if values[mask].std() > 0:
        curves.append(masked_acf(values, mask, max_lag))
curves = np.vstack(curves)
lags = np.arange(max_lag + 1)
acf = pd.DataFrame({'lag': lags, 'median': np.median(curves, axis=0),
                    'p25': np.percentile(curves, 25, axis=0), 'p75': np.percentile(curves, 75, axis=0)})
save_table(acf, 'H5_acf_lag0_336')
save_table(pd.DataFrame({'meter_id': sample_ids}), 'H5_acf_sample_meters')
key_lags = [k for k in [1, 2, 24, 47, 48, 49, 96, 168, 335, 336] if k <= max_lag]
t_acf = acf.set_index('lag').loc[key_lags].reset_index()
save_table(t_acf, 'H5_acf_key_lags')
display(t_acf)

fig, ax = plt.subplots(figsize=(9.5, 4.4))
ax.fill_between(lags[1:], acf['p25'][1:], acf['p75'][1:], color='#2a78d6', alpha=0.18, linewidth=0, label='P25–P75 giữa các công tơ')
ax.plot(lags[1:], acf['median'][1:], color='#2a78d6', linewidth=1.6, label=f'Trung vị ({len(curves)} công tơ)')
for lag, text, offset, align in [(1, 'lag 1 (30 phút)', (10, 0), 'left'), (48, 'lag 48 (1 ngày)', (0, 12), 'center'),
                                  (336, 'lag 336 (1 tuần)', (-10, 0), 'right')]:
    if lag > max_lag:
        continue
    value = acf.loc[lag, 'median']
    ax.plot(lag, value, 'o', color='#eb6834', markersize=7, markeredgecolor='white', markeredgewidth=1.5, zorder=5)
    ax.annotate(f'{text}: ρ = {value:.2f}', (lag, value), textcoords='offset points', xytext=offset,
                ha=align, va='center' if offset[1] == 0 else 'bottom', fontsize=8.5, color=INK,
                bbox={'boxstyle': 'round,pad=0.2', 'facecolor': 'white', 'edgecolor': 'none', 'alpha': 0.85})
ax.set_ylim(min(0.0, float(acf['p25'][1:].min())) - 0.02, float(acf['p75'][1:].max()) * 1.18 + 0.02)
ax.axhline(0, color=INK2, linewidth=0.8)
ax.set_xticks(range(0, 337, 48))
ax.set_xticklabels([f'{k}\n({k // 48} ngày)' if k else '0' for k in range(0, 337, 48)])
ax.set_xlim(0, 340)
ax.set_xlabel('Độ trễ (số bước nửa giờ)')
ax.set_ylabel('Hệ số tự tương quan')
ax.set_title('Tự tương quan cao ở lag 1, đỉnh lặp lại theo ngày và theo tuần')
legend_below(ax, ncol=2)
tidy(ax)
save_figure(fig, 'H5_acf_lag336')
'''))

# ---------------------------------------------------------------- H6
CELLS.append(md(r'''
## H6 — Phân phối tải trung bình của từng công tơ

Mỗi công tơ một giá trị: kWh trung bình trên toàn bộ dòng Silver của công tơ đó. Trục hoành dùng thang log vì thang tải trải nhiều bậc. Hai đường bậc tách nhóm Std và ToU.
'''))

CELLS.append(code(r'''
positive = meters[meters['mean_kwh'] > 0]
qs = [0.01, 0.05, 0.25, 0.5, 0.75, 0.95, 0.99]
t6 = pd.DataFrame({'quantile': [f'P{int(q * 100)}' for q in qs], 'meter_mean_kwh': positive['mean_kwh'].quantile(qs).to_numpy()})
ratio_95_5 = float(positive['mean_kwh'].quantile(0.95) / positive['mean_kwh'].quantile(0.05))
t6 = pd.concat([t6, pd.DataFrame([{'quantile': 'P95/P5', 'meter_mean_kwh': ratio_95_5},
                                  {'quantile': 'Số công tơ', 'meter_mean_kwh': len(positive)},
                                  {'quantile': 'Công tơ có TB = 0', 'meter_mean_kwh': int((meters['mean_kwh'] == 0).sum())}])])
save_table(t6, 'H6_meter_mean_quantiles')
display(t6)

edges = np.logspace(np.log10(positive['mean_kwh'].min() * 0.95), np.log10(positive['mean_kwh'].max() * 1.05), 50)
fig, ax = plt.subplots(figsize=(8.5, 4.4))
for group in ['Std', 'ToU']:
    values = positive.loc[positive['tariff_group'] == group, 'mean_kwh']
    if len(values):
        counts, _ = np.histogram(values, edges)
        ax.stairs(counts, edges, color=COLORS[group], linewidth=2, label=f'{group} ({len(values):,} công tơ)'.replace(',', '.'))
others = positive[~positive['tariff_group'].isin(['Std', 'ToU'])]
if len(others):
    counts, _ = np.histogram(others['mean_kwh'], edges)
    ax.stairs(counts, edges, color=INK2, linewidth=1.5, label=f'Khác ({len(others)} công tơ)')
ax.set_xscale('log')
ref_lines(ax, [(positive['mean_kwh'].quantile(q), f'P{int(q * 100)}', style)
               for q, style in [(0.05, ':'), (0.5, '--'), (0.95, ':')]])
ax.set_xlabel('kWh trung bình mỗi nửa giờ của công tơ (trục log)')
ax.set_ylabel('Số công tơ')
ax.set_title(f'Thang tải giữa các công tơ chênh nhau khoảng {ratio_95_5:.1f} lần (P95/P5)'.replace('.', ','))
legend_below(ax)
tidy(ax)
save_figure(fig, 'H6_meter_mean_distribution')
'''))

# ---------------------------------------------------------------- summary
CELLS.append(md(r'''
## Các con số chính cho mục 1.4.1

Ô này gom các giá trị dùng trực tiếp khi viết báo cáo, ghi vào `summary.json`, rồi đóng gói ZIP.
'''))

CELLS.append(code(r'''
s1 = t1.set_index('label')
key = {
    'silver_rows': int(checks['rows']), 'meters': int(checks['meters']),
    'first_ts': str(checks['first_ts']), 'last_ts': str(checks['last_ts']),
    'mean_kwh': {k: float(s1.loc[k, 'mean']) for k in ['TRAIN', 'VALIDATION', 'TEST', 'ALL']},
    'median_kwh': {k: float(s1.loc[k, 'median']) for k in ['TRAIN', 'VALIDATION', 'TEST', 'ALL']},
    'p99_kwh': {k: float(s1.loc[k, 'p99']) for k in ['TRAIN', 'VALIDATION', 'TEST', 'ALL']},
    'zero_pct': {k: float(s1.loc[k, 'zero_pct']) for k in ['TRAIN', 'VALIDATION', 'TEST', 'ALL']},
    'test_vs_train_mean_pct': float((s1.loc['TEST', 'mean'] / s1.loc['TRAIN', 'mean'] - 1) * 100),
    'test_vs_validation_mean_pct': float((s1.loc['TEST', 'mean'] / s1.loc['VALIDATION', 'mean'] - 1) * 100),
    'common_cohort_meters': int(len(cohort)),
    'common_cohort_test_vs_train_pct': float(t2.set_index('tap').loc['TEST', 'vs_TRAIN_pct']),
    'mean_over_median_all': float(s1.loc['ALL', 'mean_over_median']),
    'tariff_meters': dict(zip(t3['nhom'], t3['meters'].astype(int))),
    'tariff_switch_meters': int((meters['tariff_group'] == 'Đổi nhóm').sum()),
    'peak_weekday': profile[~profile['weekend']].nlargest(1, 'mean_kwh')[['time', 'mean_kwh']].to_dict('records')[0],
    'peak_weekend': profile[profile['weekend']].nlargest(1, 'mean_kwh')[['time', 'mean_kwh']].to_dict('records')[0],
    'monthly_max': monthly.nlargest(1, 'mean_kwh')[['year_month', 'mean_kwh']].to_dict('records')[0],
    'monthly_min': monthly.nsmallest(1, 'mean_kwh')[['year_month', 'mean_kwh']].to_dict('records')[0],
    'acf_median': {int(k): float(acf.loc[k, 'median']) for k in [1, 2, 48, 336]},
    'acf_sample_meters': len(curves), 'acf_window': CONFIG['acf_window'],
    'meter_mean_quantiles_kwh': {r['quantile']: float(r['meter_mean_kwh']) for _, r in t6.iterrows()},
}
for k, v in key.items():
    print(f'{k}: {v}')

summary = {'run_id': run_id, 'notebook': '11_exploratory_data_analysis.ipynb', 'report_section': '1.4.1',
           'silver_path': str(silver_path), 'splits': SPLITS, 'checks': {k: str(v) for k, v in checks.items()},
           'query_seconds': query_seconds, 'key_numbers': key,
           'scope': ('Thống kê trên mọi dòng Silver theo nhãn thời gian nguồn; không phải tập khóa đủ lịch sử 336 bước. '
                     'Nhãn giờ chưa xác nhận UTC/BST. Trung vị, P90, P99 dùng percentile_approx.'),
           'environment': {'python': sys.version, 'spark': spark.version, 'pyspark': pyspark.__version__,
                           'pandas': pd.__version__, 'numpy': np.__version__, 'matplotlib': matplotlib.__version__,
                           'platform': platform.platform()}}
(out / 'summary.json').write_text(json.dumps(summary, ensure_ascii=False, indent=2, default=str), encoding='utf-8')
(out / 'config.json').write_text(json.dumps(CONFIG, ensure_ascii=False, indent=2), encoding='utf-8')

files = [{'path': p.relative_to(out).as_posix(), 'bytes': p.stat().st_size,
          'sha256': hashlib.sha256(p.read_bytes()).hexdigest()} for p in sorted(out.rglob('*')) if p.is_file()]
(out / 'MANIFEST.json').write_text(json.dumps({'files': files}, indent=2), encoding='utf-8')
archive = out.with_name(run_id + '_EVIDENCE.zip')
with zipfile.ZipFile(archive, 'w', zipfile.ZIP_DEFLATED) as bundle:
    for p in sorted(out.rglob('*')):
        if p.is_file():
            bundle.write(p, run_id + '/' + p.relative_to(out).as_posix())
spark.stop()
shutil.rmtree(scratch, ignore_errors=True)
print('Tổng thời gian truy vấn Spark (s):', round(sum(query_seconds.values()), 1))
display(FileLink(str(archive)))
'''))

notebook = {
    'cells': CELLS,
    'metadata': {'kernelspec': {'display_name': 'Python 3', 'language': 'python', 'name': 'python3'},
                 'language_info': {'name': 'python'}},
    'nbformat': 4, 'nbformat_minor': 5,
}
for i, cell in enumerate(notebook['cells']):
    cell['id'] = f'nb11-{i:02d}'
TARGET.write_text(json.dumps(notebook, ensure_ascii=False, indent=1) + '\n', encoding='utf-8')
print('Wrote', TARGET)
