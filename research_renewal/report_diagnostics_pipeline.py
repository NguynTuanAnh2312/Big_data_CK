"""NB12: reconstruct system figures from accepted measured evidence."""
from report_diagnostics_common import *


def pipeline_analysis(e, resources, config):
    r = resources / 'evidence'
    ledger = read_json(r / 'source/row_ledger.json')
    source = read_json(r / 'source/source_manifest.json')
    source_summary = read_json(r / 'source/summary.json')
    feature_summary = read_json(r / 'features/summary.json')
    split = pd.read_csv(r / 'features/coordinate_readiness_by_split.csv')
    # Nonoverlapping intervals cover the entire accepted Silver timeline once.
    cohort = split[((split.fold == 'autumn') & split.role.isin(['TRAIN', 'VALIDATION_STOP', 'VALIDATION_SELECT'])) |
                   ((split.fold == 'final') & (split.role == 'TEST'))].copy()
    sums = cohort[['source_rows', 'warmup336', 'gap_in_accepted_history336', 'eligible336']].sum()
    gold = int(sums.eligible336)
    e.check('RAW_TO_SILVER_CONSERVATION', ledger['raw_rows'] == sum(ledger[k] for k in
             ['rejected_rows', 'conflict_rows', 'collapsed_duplicate_rows', 'silver_rows']))
    e.check('NONOVERLAPPING_INTERVAL_COVERAGE', int(sums.source_rows) == ledger['silver_rows'])
    e.check('SILVER_TO_GOLD_CONSERVATION', int(sums.source_rows) == int(sums.warmup336 + sums.gap_in_accepted_history336 + sums.eligible336))
    e.check('BUILT_GOLD_COUNT', gold == feature_summary['model_feature_rows_created'])
    remaining = ledger['raw_rows']
    raw_cleaning = [{'operation': 'RAW input', 'removed_rows': 0, 'remaining_rows': remaining}]
    for key, label in [('rejected_rows', 'Invalid rows'), ('conflict_rows', 'Conflicting keys'),
                       ('collapsed_duplicate_rows', 'Repeated identical records collapsed')]:
        remaining -= ledger[key]
        raw_cleaning.append({'operation': label, 'removed_rows': ledger[key], 'remaining_rows': remaining})
    e.table('00_RAW_cleaning_ledger', pd.DataFrame(raw_cleaning))
    test = int(cohort.loc[cohort.role == 'TEST', 'eligible336'].iloc[0])
    e.check('TEST_COUNT', test == read_json(r / 'test/test_prediction_manifest.json')['rows'])
    meter = pd.read_csv(r / 'features/coordinate_readiness_by_meter_split.csv')
    meter = meter.merge(cohort[['fold', 'role']], on=['fold', 'role'], validate='many_to_one')
    for col in sums.index:
        e.check('METER_RECONCILIATION_' + col, int(meter[col].sum()) == int(sums[col]))
    loss = pd.DataFrame({'cause': ['Thiếu lịch sử đầu chuỗi (< 336 bước)', 'Khoảng trống trong lịch sử 336 bước'],
                         'rows': [int(sums.warmup336), int(sums.gap_in_accepted_history336)]})
    loss['percent_of_Silver'] = 100 * loss.rows / ledger['silver_rows']
    e.table('01_attrition_disjoint_causes', loss)
    e.table('02_coverage_nonoverlapping_intervals', cohort)
    per_meter = meter.groupby('meter_id', as_index=False)[list(sums.index)].sum()
    e.table('03_attrition_by_meter', per_meter)
    # Concentration: how many meters account for most of the gap-driven exclusions.
    gaps = np.sort(per_meter.gap_in_accepted_history336.to_numpy())[::-1]
    share = np.cumsum(gaps) / max(gaps.sum(), 1)
    e.table('03b_gap_concentration', pd.DataFrame([{
        'meters_with_any_gap_exclusion': int((gaps > 0).sum()), 'meters_total': len(gaps),
        'meters_for_50pct_of_gap_rows': int(np.searchsorted(share, .5) + 1),
        'meters_for_90pct_of_gap_rows': int(np.searchsorted(share, .9) + 1)}]))
    fig, axes = plt.subplots(1, 2, figsize=(12, 4.4), layout='constrained', gridspec_kw={'width_ratios': [1, 1.25]})
    bars = axes[0].bar(range(len(loss)), loss.rows / 1e6, color=[SERIES[0], SERIES[1]], width=0.55)
    axes[0].bar_label(bars, labels=[f'{vn(v, 0)}\n({vn(p, 2)}% Silver)' for v, p in zip(loss.rows, loss.percent_of_Silver)], padding=3, fontsize=9)
    axes[0].set_xticks(range(len(loss)), ['Thiếu lịch sử\nđầu chuỗi', 'Khoảng trống\ntrong lịch sử'])
    axes[0].set_ylabel('Triệu dòng không đủ điều kiện'); axes[0].set_ylim(0, loss.rows.max() / 1e6 * 1.3)
    axes[0].set_title(f"{vn(int(loss.rows.sum()), 0)} dòng Silver không thành cửa sổ 336 bước", fontsize=10)
    tidy(axes[0])
    axes[1].plot(np.arange(1, len(gaps) + 1), 100 * share, color=SERIES[1])
    for q in [.5, .9]:
        k = int(np.searchsorted(share, q) + 1)
        axes[1].plot(k, 100 * q, 'o', color=SERIES[1], markeredgecolor='white', markeredgewidth=1.5)
        axes[1].annotate(f'{vn(k, 0)} công tơ → {int(100 * q)}%', (k, 100 * q), textcoords='offset points', xytext=(8, -12), fontsize=9)
    axes[1].set_xscale('log'); axes[1].set_ylim(0, 102)
    axes[1].set_xlabel('Số công tơ (sắp theo số dòng bị loại do khoảng trống, trục log)')
    axes[1].set_ylabel('% tích lũy dòng bị loại do khoảng trống')
    k50 = int(np.searchsorted(share, .5) + 1)
    axes[1].set_title(f'{vn(k50, 0)}/{vn(len(gaps), 0)} công tơ ({vn(100 * k50 / len(gaps), 0)}%) chiếm một nửa số dòng bị loại do khoảng trống', fontsize=10)
    tidy(axes[1], 'both')
    e.figure('figure_02_history_attrition', fig)

    stages = pd.DataFrame({'stage': ['RAW', 'Silver', 'Gold common336', 'TEST common336'],
                'rows': [ledger['raw_rows'], ledger['silver_rows'], gold, test],
                'meaning': ['Source records', 'Clean unique accepted records', 'Eligible windows, all dates', 'Temporal subset of Gold; not a cleaning loss']})
    e.table('04_pipeline_counts', stages)
    steps = [('CSV nguồn', ledger['raw_rows'], None),
             ('Loại dòng lỗi', -ledger['rejected_rows'], 'loss'),
             ('Gộp dòng trùng', -ledger['collapsed_duplicate_rows'], 'loss'),
             ('Silver', ledger['silver_rows'], None),
             ('Thiếu lịch sử đầu chuỗi', -int(sums.warmup336), 'loss'),
             ('Khoảng trống lịch sử', -int(sums.gap_in_accepted_history336), 'loss'),
             ('Gold (cửa sổ 336 bước)', gold, None),
             ('TEST 11/2013–02/2014', test, 'subset')]
    fig, ax = plt.subplots(figsize=(10.5, 5.2), layout='constrained')
    level = 0
    for i, (label, value, kind) in enumerate(steps):
        if kind == 'loss':
            left, width, color = level + value, -value, '#e34948'
            level += value
            text = f'−{vn(-value, 0)}'
        else:
            left, width, color = 0, value, SERIES[2] if kind == 'subset' else SERIES[0]
            level = value if kind is None else level
            text = vn(value, 0)
        ax.barh(i, width / 1e6, left=left / 1e6, color=color, height=0.62)
        ax.text((left + width) / 1e6 + 1.5, i, text, va='center', fontsize=9, color=INK)
    ax.set_yticks(range(len(steps)), [s[0] for s in steps]); ax.invert_yaxis()
    ax.set_xlim(0, ledger['raw_rows'] / 1e6 * 1.2)
    ax.set_xlabel('Triệu dòng / cửa sổ dự báo')
    ax.set_title('Luồng dữ liệu: làm sạch (đỏ là phần bị loại) và TEST là tập con theo thời gian của Gold')
    tidy(ax, 'x')
    e.figure('figure_01_data_flow', fig)

    silver_bytes = sum(x['bytes'] for x in read_json(r / 'source/data_files.json') if x['path'].startswith('silver/'))
    gold_bytes = sum(x['bytes'] for x in read_json(r / 'features/output_data_files.json') if x['path'].endswith('.parquet'))
    storage = pd.read_csv(r / 'systems/storage_and_preparation.csv')
    pipeline = pd.DataFrame([
        {'stage': 'Source', 'input': 'Publisher CSV', 'operation': 'Immutable source snapshot', 'output': 'RAW CSV', 'rows': ledger['raw_rows'], 'payload_bytes': source['bytes'], 'seconds': np.nan, 'timing_scope': 'Not measured'},
        {'stage': 'Silver', 'input': 'RAW CSV', 'operation': 'Spark parse, validate, quarantine conflicts, collapse duplicates, partition', 'output': 'Silver Parquet', 'rows': ledger['silver_rows'], 'payload_bytes': silver_bytes, 'seconds': source_summary['seconds'], 'timing_scope': 'Full NB01 including checks/hashes/figures; not pure ETL'},
        {'stage': 'Gold', 'input': 'Silver Parquet', 'operation': 'Spark meter-bucket causal features; continuous 336-step history', 'output': 'Feature/index Parquet', 'rows': gold, 'payload_bytes': gold_bytes, 'seconds': feature_summary['elapsed_seconds_before_packaging'], 'timing_scope': 'Actual NB04 BUILD including checks; different session from NB01'},
        {'stage': 'TEST', 'input': 'Gold', 'operation': 'Filter source coordinates [2013-11-01, 2014-03-01)', 'output': 'Common forecast keys', 'rows': test, 'payload_bytes': np.nan, 'seconds': np.nan, 'timing_scope': 'Not a separately materialized Gold table'}])
    pipeline['bytes_per_row'] = pipeline.payload_bytes / pipeline.rows
    pipeline['rows_per_second'] = pipeline.rows / pipeline.seconds
    e.table('05_pipeline_operations', pipeline)
    storage['bytes_per_row'] = storage.payload_bytes / 10086797
    e.table('06_format_storage_and_write_time', storage)
    matched = storage.set_index('condition').loc[['format_csv', 'format_parquet']]
    ratio = matched.payload_bytes.iloc[0] / matched.payload_bytes.iloc[1]
    fig, axes = plt.subplots(1, 2, figsize=(12, 4.4), layout='constrained')
    tiers = np.array([source['bytes'], silver_bytes, gold_bytes]) / 1e9
    bars = axes[0].bar(['CSV nguồn', 'Silver\nParquet', 'Gold\nParquet (đặc trưng)'], tiers, color=[SERIES[1], SERIES[0], SERIES[2]], width=0.55)
    axes[0].bar_label(bars, labels=[f'{vn(v, 2)} GB' for v in tiers], padding=3)
    axes[0].set_ylabel('GB (10⁹ byte)'); axes[0].set_ylim(0, tiers.max() * 1.18)
    axes[0].set_title('Dung lượng theo tầng (khác schema và số dòng)', fontsize=10)
    mb = matched.payload_bytes.to_numpy() / 1e6
    bars = axes[1].bar(['CSV', 'Parquet (Snappy)'], mb, color=[SERIES[1], SERIES[0]], width=0.5)
    axes[1].bar_label(bars, labels=[f'{vn(v, 1)} MB\nghi {vn(s, 1)} s' for v, s in zip(mb, matched.write_seconds)], padding=3)
    axes[1].set_ylabel('MB (10⁶ byte)'); axes[1].set_ylim(0, mb.max() * 1.25)
    axes[1].set_title(f'Cùng 10.086.797 dòng, cùng 6 trường: CSV lớn gấp {vn(ratio, 1)} lần', fontsize=10)
    for ax in axes:
        tidy(ax)
    e.figure('figure_03_storage', fig)

    raw = pd.read_csv(r / 'systems/raw_trials.csv')
    summary = pd.read_csv(r / 'systems/timing_summary.csv')
    fields = ['family', 'condition', 'target_rows', 'query']
    recomputed = raw.groupby(fields, as_index=False).agg(repeats=('seconds', 'size'), mean_seconds=('seconds', 'mean'),
                    sample_sd_seconds=('seconds', 'std'), median_seconds=('seconds', 'median'), actual_rows=('actual_rows', 'first'))
    checked = recomputed.merge(summary, on=fields, suffixes=('_new', '_old'), validate='one_to_one')
    e.check('ALL_TIMING_ROWS_MATCH', len(checked) == len(summary) == len(recomputed))
    for col in ['repeats', 'mean_seconds', 'sample_sd_seconds', 'median_seconds', 'actual_rows']:
        e.check('TIMING_RECOMPUTED_' + col, np.allclose(checked[col+'_new'], checked[col+'_old'], rtol=1e-9, atol=1e-10))
    e.table('07_measured_timing_summary', summary, 20)
    core = summary[summary.family == 'core'].copy()
    core['cores'] = core.condition.str.extract(r'\[(\d+)\]').astype(int)
    base_mean = core[core.cores == 1].set_index('actual_rows').mean_seconds
    base_median = core[core.cores == 1].set_index('actual_rows').median_seconds
    core['speedup'] = core.actual_rows.map(base_mean) / core.mean_seconds
    core['parallel_efficiency'] = core.speedup / core.cores
    core['speedup_median'] = core.actual_rows.map(base_median) / core.median_seconds
    core['parallel_efficiency_median'] = core.speedup_median / core.cores
    core['rows_per_second_median'] = core.actual_rows / core.median_seconds
    core['cv_pct'] = 100 * core.sample_sd_seconds / core.mean_seconds
    e.table('08_speedup_efficiency', core)
    noisy = core[core.cv_pct > 20]
    if len(noisy):
        print('Điều kiện có hệ số biến thiên > 20% (dùng trung vị cho hình):')
        display(noisy[['condition', 'actual_rows', 'mean_seconds', 'median_seconds', 'min_seconds', 'max_seconds', 'cv_pct']])
    fig, axes = plt.subplots(1, 2, figsize=(11.5, 4.4), layout='constrained')
    for k, (n, g) in enumerate(core.groupby('actual_rows')):
        g = g.sort_values('cores')
        label = f'{vn(n / 1e6, 2)} triệu dòng'
        axes[0].plot(g.cores, g.speedup_median, marker='o', color=SERIES[k], label=label)
        axes[1].plot(g.cores, 100 * g.parallel_efficiency_median, marker='o', color=SERIES[k], label=label)
    axes[0].plot([1, 2, 4], [1, 2, 4], '--', color=INK2, lw=1.2, label='Lý tưởng')
    axes[1].axhline(100, ls='--', color=INK2, lw=1.2, label='Lý tưởng')
    for ax in axes:
        ax.set_xticks([1, 2, 4], ['local[1]', 'local[2]', 'local[4]']); ax.set_xlabel('Số luồng Spark trên một máy')
        tidy(ax)
    axes[0].set_ylabel('Tăng tốc T₁ / Tₚ (trung vị 5 lượt)'); axes[0].set_title('Tăng tốc theo số lõi', fontsize=10)
    axes[1].set_ylabel('Hiệu suất song song (%)'); axes[1].set_ylim(0, 110); axes[1].set_title('Hiệu suất = tăng tốc / số lõi', fontsize=10)
    axes[0].legend(fontsize=8.5, loc='upper left')
    e.figure('figure_04_speedup_efficiency', fig)
    fig, axes = plt.subplots(1, 2, figsize=(11.5, 4.4), layout='constrained')
    for k, (c, g) in enumerate(core.groupby('cores')):
        g = g.sort_values('actual_rows')
        axes[0].plot(g.actual_rows / 1e6, g.rows_per_second_median / 1e6, marker='o', color=SERIES[k], label=f'local[{c}]')
        axes[1].errorbar(g.actual_rows / 1e6, g.median_seconds,
                         yerr=[g.median_seconds - g.min_seconds, g.max_seconds - g.median_seconds],
                         marker='o', capsize=3, color=SERIES[k], label=f'local[{c}]')
    for ax in axes:
        ax.set_xscale('log'); ax.set_xlabel('Quy mô dữ liệu thực (triệu dòng, trục log)')
        ax.set_xticks([1, 10, 50], ['1', '10', '50']); tidy(ax); ax.legend(fontsize=8.5)
    axes[0].set_ylabel('Triệu dòng / giây (theo trung vị)'); axes[0].set_title('Thông lượng tăng theo quy mô dữ liệu', fontsize=10)
    axes[1].set_ylabel('Giây: trung vị, thanh = min–max của 5 lượt'); axes[1].set_title('Thời gian truy vấn tổng hợp theo công tơ', fontsize=10)
    e.figure('figure_05_throughput_and_runtime', fig)
    e.limits.extend(['Replots existing measured sessions; no new timing run.',
        'Gold → TEST is temporal selection, not cleaning attrition. Warmup and gaps use the accepted primary-cause ledger.',
        'Payload storage excludes directory overhead. RAW/Silver/Gold have different fields and row counts; only the format panel is matched.',
        'Spark local threads on one machine; warm OS caches, no multi-node or cold-cache speedup claim.',
        'Figures use the median of 5 repeats because one local[2] 50M repeat is an outlier; mean-based speedup is kept in table 08.',
        'Do not sum NB01 and NB04 wall times as a measured end-to-end ETL. Old NB04 audit-only time is not BUILD time.'])
    machine = read_json(r / 'systems/hardware.json')
    e.table('09_benchmark_hardware', pd.DataFrame([{'property': k, 'value': str(v)} for k, v in machine.items()]))
    conf = []
    for core_count in [1, 2, 4]:
        session = read_json(r / f'systems/session_core{core_count}.json')
        conf.extend({'cores': core_count, 'property': k, 'value': str(v)} for k, v in session['spark_conf'].items())
    e.table('10_actual_spark_configuration', pd.DataFrame(conf), 8)
    save_json(e.out / 'benchmark_scope.json', read_json(r / 'systems/workload_contract.json'))
