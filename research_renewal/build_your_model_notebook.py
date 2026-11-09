"""One quota-conscious YOUR_MODEL development fit, native cells, no TEST tuning."""
from pathlib import Path
import ast,copy,hashlib,json,shutil,zipfile
B=Path(__file__).resolve().parent
read=lambda p:json.loads(p.read_text(encoding='utf-8'))
def dump(p,v):p.write_text(json.dumps(v,ensure_ascii=False,indent=2,allow_nan=False)+'\n',encoding='utf-8')
def sha(p):return hashlib.sha256(p.read_bytes()).hexdigest()
def canonical(v):return hashlib.sha256(json.dumps(v,ensure_ascii=False,sort_keys=True,separators=(',',':'),allow_nan=False).encode()).hexdigest()
reference=read(B/'results/08_development_20261106/confirmation_inputs.json')['LSTM']['autumn'];selected=next(r for r in reference['trial_ledger'] if r['id']=='ResidualLSTM_H64_lr0.001')
baseline_source=B/'results/08_development_20261106/LSTM_autumn/models'/Path(selected['path']).name
asset=B/'your_model_assets';asset.mkdir(exist_ok=True);baseline_file=asset/'baseline_autumn_lstm.pt';shutil.copyfile(baseline_source,baseline_file)
plan={'id':'RENEWAL_YOUR_MODEL_GATED_ATTENTION_V1','status':'PROPOSAL_LOCKED_BEFORE_NEW_MODEL_TRAINING','authority':'User requests baseline→bestmodel→architectural improvement→finalevaluation; Kagglequota constraint, seed/ablation/size sweeps deferred.',
 'parent_baseline':'ResidualLSTM_H64_lr0.001','selection':'Lowest equal-fold mean developmentMAE among08candidate families; LSTM/LightGBM difference tiny, no stable-superiority claim.',
 'model_type':'ResidualLSTM_GatedAttention','fold':'autumn','family':'LSTM','train_rows':5000000,'stop_rows':1000000,'sampling_and_training_seed':42,'batch_rows':512,'learning_rate':0.001,'max_epochs':40,'patience':6,
 'architecture':{'backbone':'Same1layerLSTM1→64 andhead70→32ReLU→1; rawlastreading+residual','change':'Additive attention64→16Tanh→1 over48past hidden states; softmax across knownhistory; contextweighted sum; pooled=last_hidden+tanh(gate)*context; gate initialized0','baseline_parameters':19457,'your_model_parameters':20515,'extra_parameters':1058,'information':'Same48history+6aux, sameTRAINglobalmu/std, no added future covariates or target scaling','initialization':'Fromscratch, same-seed backbone tensors; zero gate starts with same untrained baseline function. Trained08checkpoint used only for matched validationcomparison, not warmstart.'},
 'comparison':'One newfit, sameautumnTRAIN/STOP/fullSELECT as selected08baseline. Use both re-predicted baseline andYOURMODEL in same execution. Do not compare onefoldYOURMODEL to baseline3foldaverage as if samecohort.',
 'test':'No TEST read/scoring here. Freeze proposed and baseline checkpoints before one common laterTEST assessment. No architecture/HP changes based on TEST.',
 'final_scope_proposal':'Quota-aware last-origin paired assessment: both models trained before2013-09-01, STOPSep, SELECTOct, TEST2013-11-01to2014-03-01. This is a declared change from earlier proposed finalrefitbeforeOct; do not claim that refit was performed.',
 'deferred':['09Aseedconfirmation','09BMLPablation','09Cdatacurve'],'limits':['Single seed andone developmentorigin for improvement; no robustness/isolated causal-module superiority claim.','40epochcap does not prove convergence; YOURMODEL may improve or worsen MAE/RMSE.','Attention weights are internal diagnostics, not causal attribution.','London historically observed; clock/endpoint interpretation conditional.'],
 'related_work':{'source':'https://www.frontiersin.org/journals/energy-research/articles/10.3389/fenrg.2023.1227979/full','authors':'Liao etal.','year':2023,'title':'Deep learning time pattern attention mechanism-based short-term load forecasting method','role':'Motivates attention withLSTM; this projectvariant is not a reproduction ofTPA or a claim of novel attention algorithm. No borrowed reported metric.'},
 'protocol_sha256':sha(B/'protocol.json'),'baseline08_evidence_sha256':reference['zip_sha256']}
dump(B/'your_model_plan.json',plan)
pins=read(B/'08_input_contract.json');pins['your_model_plan_sha256']=canonical(plan);pins['baseline_reference']={'path':'your_model_assets/baseline_autumn_lstm.pt','sha256':sha(baseline_file),'bytes':baseline_file.stat().st_size,'id':selected['id'],'family':'LSTM','source_evidence_sha256':reference['zip_sha256'],'metrics':next(r for r in reference['metrics'] if r['candidate']==selected['id']),'scaler':reference['scaler']};pins['status']='PINNED_DATA_AND_MATCHED_AUTUMN_PARENT_FOR_YOURMODEL';dump(B/'09_your_model_input_contract.json',pins)
files=['09_your_model_input_contract.json','your_model_plan.json','attention_lstm.py','time_data_audit.py','pilot_runtime.py','pilot_feature_reference.py','real_window_loader.py','study_window_loader.py','candidate_development.py','candidate_development_results.py','your_model_assets/baseline_autumn_lstm.pt']
manifest={'id':'RENEWAL_YOURMODEL_RESOURCES_V1','files':[{'path':n,'bytes':(B/n).stat().st_size,'sha256':sha(B/n)} for n in files],'scope':'Code/config plus already-audited baseline checkpoint for validationcomparison; no raw electricitydata'}
dump(B/'09_your_model_resource_manifest.json',manifest);manifest_hash=sha(B/'09_your_model_resource_manifest.json');archive=B/'RENEWAL_YOUR_MODEL_CODE_CONFIG.zip'
with zipfile.ZipFile(archive,'w',zipfile.ZIP_DEFLATED) as z:
    for n in ['09_your_model_resource_manifest.json']+files:z.write(B/n,'your_model_resources/'+n)
module=ast.parse((B/'attention_lstm.py').read_text(encoding='utf-8'));defs={n.name:n for n in module.body if isinstance(n,ast.FunctionDef)}
nb=copy.deepcopy(read(B/'08_model_development.ipynb'))
nb['cells'][0]['source']=['''# 09 — YOUR MODEL: Residual LSTM với gated temporal attention

## Từ baseline đến mô hình đề xuất

NB07/08 đã huấn luyện thật và so sánh các họ naive, tuyến tính, cây, LSTM và MLP. Chọn LSTM H64/lr0.001 theo MAE trung bình ba fold; chênh lệch với LightGBM rất nhỏ nên không khẳng định ưu thế ổn định. Notebook này chỉ huấn luyện **một cấu hình cải tiến**, một seed, trên cùng fold autumn, rồi so với đúng baseline autumn. Không chạy 09A/B/C để tiết kiệm quota.

## Cải tiến kiến trúc có thể kiểm tra

Baseline dùng trạng thái LSTM cuối cùng trong head. YOUR MODEL đọc thêm context từ 48 trạng thái quá khứ:

`alpha_t = softmax(vᵀ tanh(W h_t))`

`context = sum(alpha_t * h_t)`

`pooled = h_last + tanh(gate) * context`

`forecast = last_known_kWh + head([pooled, log_scale, calendar])`

Gate khởi tạo bằng 0, backbone khởi tạo cùng seed và thứ tự với baseline. Đây là huấn luyện từ đầu của một biến thể kiến trúc; checkpoint baseline đã train chỉ dùng để dự báo đối chứng, không warm-start. Cùng đầu vào 48 bước + 6 biến phụ, scaler TRAIN, raw-kWh L1, batch512, seed42, LR0.001, cap40epoch/patience6. Thêm 1.058 tham số: 19.457 → 20.515. Chưa có bằng chứng cải thiện; mọi kết quả kém vẫn được giữ.

Động cơ tham khảo: [Liao et al., 2023](https://www.frontiersin.org/journals/energy-research/articles/10.3389/fenrg.2023.1227979/full). Biến thể này không tái lập nguyên bản TPA và không tuyên bố attention là thuật toán mới. Trọng số attention chỉ là tín hiệu nội bộ, không chứng minh quan hệ nhân quả.

## Chạy một phiên trên T4

Upload **RENEWAL_YOUR_MODEL_CODE_CONFIG.zip** thành dataset mã/config và Add Input cùng **NB01 DATA Silver**, **NB04 DATA common_features**. Gói có checkpoint baseline autumn đã nghiệm thu để so sánh, không chứa raw data. Cache SELECT autumn thật từ NB07/NB08 là input tùy chọn; nếu gắn nhiều bản trùng, đặt score_cache_root rõ ràng. Restart kernel rồi Run All. Không chạy lại baseline hoặc 09A.

| Pha | Khoảng nguồn / quy mô |
|---|---|
| TRAIN | Trước 01/09/2013, 5 triệu khóa lấy mẫu như NB08 autumn |
| VALIDATION_STOP | Tháng 09/2013, cùng mẫu 1 triệu; chỉ chọn epoch |
| VALIDATION_SELECT | Tháng 10/2013, toàn bộ 7.380.990 khóa; so với baseline trên cùng hàng |
| TEST | Tháng 11/2013–02/2014; **không chấm trong notebook này** |

STOP và SELECT là hai vai trò trong VALIDATION. Không chọn kiến trúc hoặc hyperparameter từ TEST. Baseline của bảng chính ở đây là baseline autumn được dự báo lại trong cùng phiên, không lấy trung bình ba fold để so với YOUR MODEL một fold.

## Sau lượt này

Giữ toàn bộ Output/DATA/model và gửi ZIP. Sau khi đối chiếu, chốt cả baseline và YOUR MODEL để chấm TEST chung trên CPU. Giới hạn quota được ghi: một seed, một origin cho phần cải tiến, chưa có ablation hay bằng chứng ổn định nhiều seed. Phương án dùng checkpoint autumn cho cuối kỳ sẽ ghi đúng TRAIN trước01/09 và validation09–10; không được nói đã fit lại trên TRAIN trước01/10.

Giữ các kiểm soát dữ liệu lớn: nguồn chỉ đọc, Arrow projection/filter theo batch, reconstruct history theo nhóm công tơ, memmap, cùng khóa, TRAIN-only scaler, kiểm checkpoint. London từng được khảo sát; clock/DST và đầu–cuối khoảng đo vẫn là giới hạn. Bộ mã dưới đây chạy trực tiếp trong các cell; manifest dài ở JSON riêng.
''']
for i,c in enumerate(nb['cells']):
    t=''.join(c['source'])
    if c['cell_type']=='code':
        t=t.replace('RENEWAL_08_CODE_CONFIG.zip','RENEWAL_YOUR_MODEL_CODE_CONFIG.zip').replace('08_resource_manifest.json','09_your_model_resource_manifest.json').replace('renewal08_resources/','your_model_resources/').replace('renewal08_code_config','your_model_code_config').replace('08_input_contract.json','09_your_model_input_contract.json').replace('"RENEWAL_08_"','"RENEWAL_YOUR_MODEL_"').replace('renewal08_latest_result.json','your_model_latest_result.json')
        if 'RESOURCE_ROOT = ' in t and 'CONFIG = ' in t:t=t.replace("'fold': 'winter'","'fold': 'autumn'").replace('# Chỉ thay family và fold để chạy chín tổ hợp đã định.','# Một lượt YOUR MODEL autumn; giữ cấu hình đã khóa.')
        if 'EXPECTED_RESOURCE_MANIFEST_SHA256 = ' in t:
            t='\n'.join(('EXPECTED_RESOURCE_MANIFEST_SHA256 = '+repr(manifest_hash)) if line.startswith('EXPECTED_RESOURCE_MANIFEST_SHA256 = ') else line for line in t.splitlines())+'\n'
            t=t.replace('SEARCH = json.loads((resource_root / "development_search.json").read_text(encoding="utf-8"))','SEARCH = json.loads((resource_root / "your_model_plan.json").read_text(encoding="utf-8"))')
        if 'def check_configuration()' in t:
            a=t.index('CORE_FUNCTION_NAMES = [');b=t.index(']\n',a)+2
            t=t[:a]+'CORE_FUNCTION_NAMES = ["canonical", "make_kernel", "history_scaler", "neural_inputs", "neural_predict", "neural_stop", "attention_kernel", "fit_attention_model", "score_cache", "evaluate_attention", "attention_examples"]\n'+t[b:]
            t=t.replace('check(CONFIG["family"] in ["LSTM", "MLP", "LightGBM"], "Sai family")','check(CONFIG["family"] == "LSTM", "YOUR MODEL là biến thể LSTM đã khóa")')
            t=t.replace('check(CONFIG["fold"] in ["winter", "summer", "autumn"], "Chỉ chạy fold development")','check(CONFIG["fold"] == SEARCH["fold"], "Giữ fold autumn theo ngân sách đã chốt")')
            t=t.replace('PINS["search_contract_sha256"]','PINS["your_model_plan_sha256"]')
            t=t.replace('for key in ["train_rows", "stop_rows", "batch_rows", "seed"]:','for key in ["train_rows", "stop_rows", "batch_rows"]:')
            t=t.replace('actual_device = "cpu" if CONFIG["family"] == "LightGBM" else "cuda:0" if CONFIG["device"] == "cuda" else "cpu"','check(CONFIG["seed"] == SEARCH["sampling_and_training_seed"], "Giữ seed42")\n    actual_device = "cuda:0" if CONFIG["device"] == "cuda" else "cpu"')
        if 'def make_kernel(' in t:
            original=[n for n in ast.parse(t).body if isinstance(n,ast.FunctionDef) and n.name in ['make_kernel','neural_predict','neural_stop']]
            t='\n\n'.join(ast.unparse(n) for n in original)+'\n\n'+ast.unparse(defs['attention_kernel'])+'\n'
        if 'architecture = kernel(' in t:
            t='architecture = attention_kernel(torch)\nprint(architecture)\nprint("Parameters:", sum(p.numel() for p in architecture.parameters()))\ndel architecture\n'
        if 'def fit_neural(' in t:t=ast.unparse(defs['fit_attention_model'])+'\n'
        if 'models = stage("fit_candidates"' in t:t='models = stage("fit_YOUR_MODEL_once", lambda: fit_attention_model(train, stop, CONFIG, SEARCH, out, device, deadline))\nyour_model_record = models[0]\ndisplay(pd.DataFrame(models))\ndisplay(pd.read_csv(out / "stopping_curves.csv"))\n'
        if 'dump(out / "model_freeze.json"' in t:
            prefix='''baseline_path = (resource_root / PINS["baseline_reference"]["path"]).resolve()
check(baseline_path.is_relative_to(resource_root.resolve()) and sha(baseline_path) == PINS["baseline_reference"]["sha256"], "Sai checkpoint baseline tham chiếu")
baseline_copy = out / "models" / "Baseline_autumn_LSTM.pt"
shutil.copyfile(baseline_path, baseline_copy)
baseline_record = {"id": PINS["baseline_reference"]["id"], "family": "LSTM", "path": str(baseline_copy), "source": "Accepted NB08 autumn; not a new fit"}
models = [baseline_record, your_model_record]
current_scaler = json.loads((out / "train_scaler.json").read_text(encoding="utf-8"))
for field in ["mu", "sd", "raw_sd"]:
    check(math.isclose(current_scaler[field], PINS["baseline_reference"]["scaler"][field], rel_tol=1e-9, abs_tol=1e-10), "TRAIN scaler khác baseline: " + field)
'''
            t=prefix+t
        if 'def evaluate(' in t:t=ast.unparse(defs['evaluate_attention'])+'\n\n'+ast.unparse(defs['attention_examples'])+'\n'
        if 'metrics, pred = stage(' in t:
            t=t.replace('evaluate(score, models, CONFIG, out, data, train_meters, device)','evaluate_attention(score, models, CONFIG, out, data, train_meters, device)').replace('close_cache(score)','stage("attention_examples", lambda: attention_examples(score, your_model_record, CONFIG, out, device))\nclose_cache(score)')
            a=t.index('stage("Persistence_replay_NB07"');b=t.index('comparison = [',a)
            t=t[:a]+'''stage("Persistence_replay_NB07", check_baseline_replay)
reference = PINS["baseline_reference"]["metrics"]
differences = {}
for column in ["micro_MAE_kwh", "RMSE_kwh", "bias_kwh", "macro_meter_MAE_kwh", "WAPE_percent"]:
    tolerance = 0.001 if column == "WAPE_percent" else 0.000002
    difference = abs(metrics[1][column] - float(reference[column]))
    check(difference <= tolerance, "Baseline inference replay differs beyond declared tolerance: " + column)
    differences[column] = difference
dump(out / "baseline_replay.json", {"Persistence_matches07": True, "parent_LSTM_replay_differences": differences, "scope": "Baseline weights fixed; paired comparison uses same-run forecasts, allows small CPU/GPU float32 differences"})
paired_deltas = []
for column in ["micro_MAE_kwh", "RMSE_kwh", "macro_meter_MAE_kwh", "WAPE_percent", "bias_kwh"]:
    parent, proposed = metrics[1][column], metrics[2][column]
    paired_deltas.append({"metric": column, "baseline_autumn": parent, "your_model_autumn": proposed, "delta_your_minus_baseline": proposed-parent, "relative_change_percent": 100*(proposed-parent)/parent if parent else None})
rows_csv(out / "proposed_vs_parent.csv", paired_deltas, list(paired_deltas[0]))
display(pd.DataFrame(paired_deltas))
''' + t[b:]
            t=t.replace('[{"source": "This NB08 run", **row} for row in metrics[1:]]','[{"source": "Accepted NB08 baseline re-predicted", **metrics[1]}, {"source": "New YOUR MODEL fit", **metrics[2]}]')
        if 'summary = {' in t:t=t.replace('"PASS_08_ONE_FAMILY_ONE_FOLD"','"PASS_YOUR_MODEL_AUTUMN_VALIDATION"').replace('"completed_trials": len(models)','"completed_new_trials": 1').replace('"next": "Complete 3 families x3 folds, then aggregate equal-fold MAE before09."','"next": "Freeze baseline and YOURMODEL before one common CPU TEST; no TEST-based tuning."')
        t=t.replace('"BLOCKED_08"','"BLOCKED_YOUR_MODEL"')
        ast.parse(t)
    else:
        if i:
            t=t.replace('## 7. Định nghĩa kiến trúc và phép dự báo','## 7. Kiến trúc LSTM gốc và YOUR MODEL').replace('## 8. Vòng huấn luyện và dừng sớm','## 8. Một lượt huấn luyện YOUR MODEL và dừng sớm')
            if '## 11. Hình, bảng' in t:t='''## 11. Bảng so sánh, attention và lưu kết quả

So sánh YOUR MODEL với đúng baseline autumn, trên cùng khóa và cùng precision. Hình attention là mô tả nội bộ, không phải giải thích nhân quả. Có cả hình TRAIN, validation, đường học, lỗi theo công tơ và chi phí. Mọi kết quả bất lợi được giữ.

Giữ toàn bộ Output/DATA/model và gửi ZIP. Chưa chấm TEST tại đây. Không chạy 09A/B/C; bước sau là khóa checkpoint rồi đánh giá TEST một lần cho baseline và YOUR MODEL. Không tuyên bố đã cải thiện trước khi có kết quả.
'''
    c['source']=t.splitlines(True);c['id']=f'your-model-native-{i:02d}'
nb['metadata']['stage']='YOUR_MODEL_DEVELOPMENT';nb['metadata']['method_scope']='Baseline-derived architecture, one autumn fit, no TEST use'
path=B/'09_your_model_attention_lstm.ipynb';dump(path,nb);assert path.stat().st_size<1000000
print(json.dumps({'notebook':str(path),'bytes':path.stat().st_size,'resource_zip_bytes':archive.stat().st_size,'new_fits_required':1,'baseline_ref':sha(baseline_file),'no_test_metrics':True}))
