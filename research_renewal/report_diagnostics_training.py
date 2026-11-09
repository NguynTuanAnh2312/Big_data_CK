"""NB15: existing stopping curves and model-specific gain importance."""
from report_diagnostics_common import *


def feature_family(name):
    """Map each of the 354 LightGBM inputs to an interpretable family (duplicated lags merged)."""
    if name.startswith('history_lag_'):
        lag = int(name.rsplit('_', 1)[1])
    elif name in ('lag1', 'lag2', 'lag48', 'lag336'):
        lag = int(name[3:])
    else:
        lag = None
    if lag is not None:
        if lag <= 6:
            return f'Lag {lag}' if lag in (1, 2) else 'Lag 3–6 (30 phút–3 giờ)'
        if lag == 48:
            return 'Lag 48 (cùng giờ hôm qua)'
        if lag == 336:
            return 'Lag 336 (cùng giờ tuần trước)'
        if lag >= 334:
            return 'Lân cận lag 336 (±2 bước)'
        if lag % 48 in (0, 1, 47, 2, 46):
            return 'Lân cận các mốc 1–6 ngày (±2 bước)'
        return 'Các bước lịch sử khác'
    if name.startswith(('mean', 'std', 'zero_fraction')):
        return 'Thống kê trượt (mean/std/tỷ lệ 0)'
    if name in ('history_scale', 'log_history_scale'):
        return 'Thang tải'
    return 'Lịch (giờ, thứ, cuối tuần)'


def training_analysis(e, resources, config):
    import lightgbm as lgb
    attach_runtime(resources)
    from pilot_feature_reference import FEATURE_SPEC
    selection = read_json(resources / 'evidence/development/candidate_selection.json')['selected']
    models = [('LSTM', selection['LSTM']['candidate'], 'LSTM gốc'), ('Attention', 'ResidualLSTM_GatedAttention_H64_A16_lr0.001', 'LSTM attention'),
              ('MLP', selection['MLP']['candidate'], 'MLP'), ('LightGBM', selection['LightGBM']['candidate'], 'LightGBM')]
    combined, outcomes = [], []
    fig, axes = plt.subplots(2, 2, figsize=(13, 8.2), layout='constrained')
    for ax, (family, chosen, label) in zip(axes.flat, models):
        directory = resources / 'evidence/training' / family
        curves = pd.read_csv(directory / 'stopping_curves.csv')
        freeze = read_json(directory / 'model_freeze.json')['models']
        record = next(x for x in freeze if x['id'] == chosen)
        values = curves[curves.candidate == chosen].sort_values('step').copy()
        e.check('CURVE_PRESENT_' + family, len(values) > 0 and not values.step.duplicated().any())
        e.check('COMPLETE_STEPS_' + family, np.array_equal(values.step, np.arange(1, len(values)+1)))
        best = record.get('best_step', record.get('best_epoch'))
        steps = record.get('steps_executed', int(values.step.max()))
        e.check('CURVE_LEDGER_STEPS_' + family, steps == len(values) and best in values.step.values)
        e.check('BEST_STOP_SCORE_' + family, np.isclose(values.loc[values.step == best, 'validation_stop_MAE_kwh'].iloc[0],
                  values.validation_stop_MAE_kwh.min(), rtol=1e-7, atol=1e-9))
        search = read_json(directory / 'search_contract.json')
        cap = search['tree_max_rounds'] if family == 'LightGBM' else search['max_epochs'] if family == 'Attention' else search['neural_max_epochs']
        unit = 'vòng' if family == 'LightGBM' else 'epoch'
        if values.train_L1_kwh.notna().any():
            ax.plot(values.step, values.train_L1_kwh, color=COLOR['LSTM gốc'], label='TRAIN: L1 trung bình trong epoch')
        ax.plot(values.step, values.validation_stop_MAE_kwh, color=COLOR['LightGBM'], label='VALIDATION–STOP (tháng 9): MAE')
        best_score = float(values.validation_stop_MAE_kwh.min())
        ax.axvline(best, ls='--', color=INK2, lw=1.1)
        ax.plot(best, best_score, 'o', color=COLOR['LightGBM'], markeredgecolor='white', markeredgewidth=1.5, markersize=8, zorder=5)
        ax.annotate(f'chọn {unit} {best}\nMAE {vn(best_score, 4)}', (best, best_score), textcoords='offset points',
                    xytext=(-10, 14), ha='right', fontsize=8.5)
        if steps == cap:
            ax.axvline(cap, color=COLOR['Phối hợp thích nghi LSTM–LightGBM'], lw=1.2)
            ax.text(cap, 0.97, ' chạm trần', transform=ax.get_xaxis_transform(), color=COLOR['Phối hợp thích nghi LSTM–LightGBM'], fontsize=8.5, va='top', ha='right')
        if family == 'LightGBM':
            # The first rounds dominate the scale; zoom to the converged region so the stopping point is visible.
            tail = values[values.step >= max(30, int(0.03 * steps))]
            ax.set_ylim(tail.validation_stop_MAE_kwh.min() * 0.995, tail.validation_stop_MAE_kwh.max() * 1.01)
            ax.text(.98, .55, f'Trục tung phóng to từ vòng {int(tail.step.min())}\nTRAIN loss không được ghi lại',
                    transform=ax.transAxes, ha='right', fontsize=8.5, color=INK2)
        ax.set_title(f'{label}: dừng ở {unit} {steps}/{cap}, chọn {unit} {best}', fontsize=10)
        ax.set_xlabel('Vòng boosting' if family == 'LightGBM' else 'Epoch')
        ax.set_ylabel('kWh'); tidy(ax)
        values.insert(0, 'family', family)
        combined.append(values)
        outcomes.append({'family': family, 'selected_candidate': chosen, 'best_step': best,
                         'steps_executed': steps, 'budget_cap': cap, 'hit_budget_cap': steps == cap,
                         'steps_after_best': steps - best,
                         'fit_seconds': record['fit_seconds'], 'train_curve_recorded': bool(values.train_L1_kwh.notna().any()),
                         'stopping_MAE_kwh': best_score,
                         'first_step_stopping_MAE_kwh': float(values.validation_stop_MAE_kwh.iloc[0]),
                         'last_step_stopping_MAE_kwh': float(values.validation_stop_MAE_kwh.iloc[-1])})
    handles, labels_ = axes.flat[0].get_legend_handles_labels()
    fig.legend(handles, labels_, loc='lower center', bbox_to_anchor=(0.5, -0.05), ncol=2, fontsize=9.5)
    e.table('01_selected_training_curves', pd.concat(combined, ignore_index=True))
    e.table('02_training_diagnostics', pd.DataFrame(outcomes))
    e.figure('figure_01_selected_learning_curves', fig)
    plan = read_json(resources / 'runtime/test_protocol.json')
    tree = lgb.Booster(model_file=str(resources / 'runtime' / plan['model_files']['tree']['path']))
    # raw_design concatenates history from t-336 to t-1, then the 18 named features.
    names = [f'history_lag_{i}' for i in range(336, 0, -1)] + FEATURE_SPEC['columns']
    e.check('TREE_FEATURE_MAPPING', tree.num_feature() == len(names) == 354)
    e.check('TREE_CHECKPOINT_ROUNDS', tree.current_iteration() == plan['hybrid_plan']['tree_iterations'])
    gain = tree.feature_importance(importance_type='gain', iteration=tree.current_iteration())
    split = tree.feature_importance(importance_type='split', iteration=tree.current_iteration())
    frame = pd.DataFrame({'index': np.arange(len(names)), 'feature': names, 'gain': gain, 'split_count': split})
    frame['gain_pct'] = 100*frame.gain/frame.gain.sum() if frame.gain.sum() else 0
    frame['rank'] = frame.gain.rank(method='min', ascending=False).astype(int)
    frame['family'] = frame.feature.map(feature_family)
    e.table('03_all_feature_importances', frame.sort_values('gain', ascending=False), 20)
    focused = frame[frame.feature.isin(['history_lag_1', 'history_lag_48', 'history_lag_336', 'lag1', 'lag48', 'lag336'])]
    e.table('04_lag_duplicates_importance', focused)
    families = frame.groupby('family', as_index=False).agg(n_columns=('feature', 'size'), gain_pct=('gain_pct', 'sum'),
                                                          split_count=('split_count', 'sum')).sort_values('gain_pct', ascending=False)
    e.table('05_gain_by_feature_family', families)
    top = frame.nlargest(20, 'gain').sort_values('gain')
    key_lags = {'history_lag_1', 'history_lag_48', 'history_lag_336'}
    fig, axes = plt.subplots(1, 2, figsize=(14, 6.6), layout='constrained', gridspec_kw={'width_ratios': [1.1, 1]})
    colors = [COLOR['LightGBM'] if f in key_lags else COLOR['LSTM gốc'] for f in top.feature]
    bars = axes[0].barh(top.feature, top.gain_pct, color=colors)
    axes[0].bar_label(bars, labels=[vn(v, 1) + '%' for v in top.gain_pct], padding=3, fontsize=8)
    axes[0].set_xlabel('% tổng gain'); axes[0].set_title('Top 20 đặc trưng (cam: lag 1, 48, 336)', fontsize=10)
    axes[0].set_xlim(0, top.gain_pct.max() * 1.15); tidy(axes[0], 'x')
    fam = families.sort_values('gain_pct')
    bars = axes[1].barh(fam.family, fam.gain_pct, color=COLOR['LSTM attention'])
    axes[1].bar_label(bars, labels=[f'{vn(v, 1)}% ({c} cột)' for v, c in zip(fam.gain_pct, fam.n_columns)], padding=3, fontsize=8)
    axes[1].set_xlabel('% tổng gain'); axes[1].set_title('Gộp theo nhóm đặc trưng (cột trùng đã gộp)', fontsize=10)
    axes[1].set_xlim(0, fam.gain_pct.max() * 1.3); tidy(axes[1], 'x')
    fig.suptitle(f'LightGBM được chọn ({tree.current_iteration()} cây, 354 đầu vào): mức đóng góp gain', fontsize=11)
    e.figure('figure_02_lightgbm_gain', fig)
    e.limits.extend(['Autumn checkpoints actually used in TEST; no retraining or TEST-based model selection.',
        'TRAIN L1 is measured online during parameter updates; validation MAE is measured at epoch end on September. Their levels are not directly comparable (different months and measurement timing).',
        'LightGBM TRAIN loss was not recorded; it is left missing rather than reconstructed from a final checkpoint.',
        'Reaching an epoch budget is not proof of nonconvergence; stopping before it is not proof of a global optimum.',
        'Gain is descriptive model importance, not causal importance. Duplicate history lags and named lag features share information and importance; table 05 merges them.'])
