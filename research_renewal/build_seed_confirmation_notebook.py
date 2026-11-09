"""09A readable native cells: confirm frozen08 settings, never resample by model seed."""
from pathlib import Path
import ast,hashlib,json,copy,zipfile
B=Path(__file__).resolve().parent
def read(p):return json.loads(p.read_text(encoding='utf-8'))
def dump(p,v):p.write_text(json.dumps(v,ensure_ascii=False,indent=2,allow_nan=False)+'\n',encoding='utf-8')
def sha(p):return hashlib.sha256(p.read_bytes()).hexdigest()
def canonical(v):return hashlib.sha256(json.dumps(v,ensure_ascii=False,sort_keys=True,separators=(',',':'),allow_nan=False).encode()).hexdigest()
selection=read(B/'results/08_development_20261106/candidate_selection.json');accepted=read(B/'results/08_development_20261106/confirmation_inputs.json')
settings={}
for family,row in selection['selected'].items():
    trial=next(t for t in accepted[family]['winter']['trial_ledger'] if t['id']==row['candidate'])
    settings[family]={'candidate':row['candidate'],'num_leaves':trial['num_leaves']} if family=='LightGBM' else {'candidate':row['candidate'],'learning_rate':trial['learning_rate']}
epochs={fold:next(t['best_step'] for t in accepted['MLP'][fold]['trial_ledger'] if t['id']==settings['MLP']['candidate']) for fold in ['winter','summer','autumn']}
plan={'id':'RENEWAL_09A_SEED_CONFIRMATION_V1','status':'FIXED_AFTER_08SELECTION_BEFORE_CONFIRMATION_SEEDS','sampling_seed':42,'new_training_seeds':[142,242],'reference_seed':42,'reference_seed_retrained':False,'selected_hyperparameters':settings,
 'train_rows':5000000,'stop_rows':1000000,'same_full_validation_select_as08':True,
 'selection_and_summary':'Keep seed42 selected08 checkpoint/metrics, add142/242. Report all3seeds and every fold; equal mean across seeds then equal mean across folds. No ensemble or bestseed. No independent confirmation claim: settings selected atseed42 and London/validation already observed.',
 'stopping':'Same cap40/patience6 for neural andcap2000/patience100 for tree as08; do not extend limits or retune on confirmation outcomes.',
 'seed_scope':'Same TRAIN/STOP/SELECT key samples and scaler data fixed to samplingseed42. Torch initialization/batchshuffle and LightGBM training/data_random seed vary; native tree binning can vary, which is part of this seed experiment.',
 'run_count':'9family-fold jobs;2newseed fits each=18newfits. Baseline07seed42 unchanged; this confirms only3candidate families.',
 'caps_and_uncertainty':'Some08trials hit caps; no convergence claim. Three seeds describe variation, not universal superiority or full selection uncertainty. No TEST use.',
 '09B_planned_not_implemented_here':{'purpose':'ControlledMLP A/B/C/D contrasts, rawkWhL1, fixed678inputs and95233parameters; same histories, masks, scale-covariate slot, initialization and batch order perpairedseed.','fixed_epochs_from_reference_D_STOP':epochs,'matched_updates':'Within eachfold/cell/seed, same fixed referenceD epoch count; do not separately early-stop or retune A/B/C. Dseed42 checkpoint/forecasts may be reused with correct provenance.','scope':'Protocol contrast chain; not a full factorial or universal causal explanation.'},
 '09C_planned_not_implemented_here':{'training_sizes':[500000,1000000,2000000,5000000],'scope':'Nested priority42 TRAIN subsets, same fullSELECT, foldTRAIN-only transforms; report fit costs and changes in stopping/updatecount. No claim of pure data-only effect when updatebudgets differ.'},
 'protocol_sha256':sha(B/'protocol.json'),'accepted08_evidence':{fam:{fold:v['zip_sha256'] for fold,v in group.items()} for fam,group in accepted.items()}}
dump(B/'seed_confirmation_plan.json',plan)
pins=read(B/'08_input_contract.json');pins['accepted08']=accepted;pins['confirmation_plan_sha256']=canonical(plan);pins['status']='PINNED_01_04_07_08_FOR_09A_FIXED_KEY_SEED_CONFIRMATION';dump(B/'09a_input_contract.json',pins)
files=['09a_input_contract.json','development_search.json','seed_confirmation_plan.json','seed_confirmation.py','time_data_audit.py','pilot_runtime.py','pilot_feature_reference.py','real_window_loader.py','study_window_loader.py','candidate_development.py','candidate_development_results.py']
manifest={'id':'RENEWAL09A_CODE_CONFIG_V1','files':[{'path':name,'bytes':(B/name).stat().st_size,'sha256':sha(B/name)} for name in files],'scope':'Code/config,selected08metadata; no rawNPY or fitted checkpoint'}
dump(B/'09a_resource_manifest.json',manifest);manifest_sha=sha(B/'09a_resource_manifest.json')
archive=B/'RENEWAL_09A_CODE_CONFIG.zip'
with zipfile.ZipFile(archive,'w',zipfile.ZIP_DEFLATED) as z:
    for name in ['09a_resource_manifest.json']+files:z.write(B/name,'renewal09a_resources/'+name)
nb=copy.deepcopy(read(B/'08_model_development.ipynb'))
nb['cells'][0]['source']=['''# 09A — Xác nhận độ ổn định của cấu hình đã chọn qua seed

Đây là phần đầu của giai đoạn NB09, sau khi đã nghiệm thu đủ chín lượt NB08. Không chạy lại seed 42: giữ checkpoint và kết quả đã có, huấn luyện mới seed 142/242 với **cùng mẫu dữ liệu seed 42**. Không trộn thay đổi mẫu TRAIN với thay đổi seed mô hình.

## Cách chạy

1. Upload RENEWAL_09A_CODE_CONFIG.zip thành dataset mã/config rồi Add Input. Gắn cả NB01 DATA Silver và NB04 DATA common_features. Cache SELECT thật từ NB07/NB08 là input tùy chọn, không phải chỉ ZIP EVIDENCE.
2. Mỗi phiên chọn family LSTM / MLP / LightGBM và fold winter / summer / autumn. Tổng chín phiên; mỗi phiên tự fit hai seed mới 142, 242. Mặc định LSTM/winter. LSTM/MLP dùng T4; LightGBM CPU. Có thể chạy hai tổ hợp khác nhau trên hai tài khoản.
3. Restart kernel rồi Run All. Giữ toàn bộ Output/DATA/model và gửi ZIP mỗi phiên. Không cần chạy lại NB01–08. Source Python chạy trực tiếp theo cell, helper và manifest ở tệp riêng.

## Cấu hình đã khóa từ trung bình MAE ba fold của NB08

| Họ | Cấu hình | Seed mới |
|---|---|---|
| Residual LSTM | H64, 48 bước, LR 0.001 | 142, 242 |
| Residual MLP D | 336 bước, 678→128→64→1, LR 0.0003 | 142, 242 |
| LightGBM L1 | 127 lá, LR 0.05 | 142, 242 |

TRAIN 5 triệu, STOP 1 triệu, toàn bộ SELECT từng fold (7.032.769 / 7.477.856 / 7.380.990 khóa), giống NB07/08. CONFIG.seed=42 là **sampling seed** cố định; training seed được truyền riêng theo từng fit và lưu trong metadata checkpoint. LSTM mean/std phải khớp TRAIN scaler NB08 trong dung sai đã ghi. Đối với cây, data_random_seed cũng đổi nên binning là một phần biến thiên seed.

Cap/patience giữ nguyên: neural 40 epoch/6, tree 2.000 vòng/100. Một số lượt NB08 chạm cap; không gọi là hội tụ. Không tăng cap, đổi LR hoặc chọn best seed sau khi xem lượt xác nhận. Kết quả là độ ổn định có điều kiện trên cấu hình đã chọn ở seed 42 và các cohort development đã quan sát, không phải xác nhận độc lập hoàn toàn.

Tổng hợp sau khi đủ chín ZIP: mọi seed, mọi fold; trung bình metric từng seed, sau đó trung bình fold với trọng số bằng nhau; báo độ lệch chuẩn seed riêng. Không ensemble hoặc chỉ giữ seed đẹp nhất. TEST tiếp tục không được sử dụng.

## Các phần sau của NB09

- **09B:** ablation MLP A/B/C/D theo giao thức: cùng 336 slot lịch sử, mask và slot scale (678 đầu vào), cùng số tham số và update budget trong mỗi fold/seed. Epoch cố định từ reference D tại STOP được lưu trong plan, không dừng riêng từng cell. Chưa thực thi ở notebook này.
- **09C:** đường cong lượng dữ liệu trên tập SELECT chung; mẫu TRAIN lồng nhau, scaler chỉ TRAIN, báo đồng thời thời gian và update count. Chưa thực thi ở notebook này.

Clock/DST, đầu–cuối khoảng đo và độ trễ sẵn có vẫn là giới hạn của giả định source-grid. London từng được khảo sát. Giữ số 0, tải lớn và công tơ chưa có trong mẫu TRAIN; không đổi làm sạch hoặc loại khóa theo lỗi mô hình. Các bước đọc Parquet, tạo cửa sổ, mô hình và metric bên dưới giữ như NB08. MAE/RMSE/WAPE/bias/macro-MAE tính từ forecast float32 đã lưu với target float64 gốc; clip âm tại 0 và ghi số lượng trước clip.
''']
tree=ast.parse((B/'seed_confirmation.py').read_text(encoding='utf-8'));fn=next(n for n in tree.body if isinstance(n,ast.FunctionDef) and n.name=='fit_confirmations');fn_source=ast.unparse(fn)
for i,c in enumerate(nb['cells']):
    text=''.join(c['source'])
    if c['cell_type']=='markdown':
        text=text.replace('08 —','09A —').replace('NB08 dùng','NB09A dùng').replace('Kaggle','Kaggle')
        if '## 8. Vòng huấn luyện' in text:text+='\nMỗi seed mới chỉ fit cấu hình đã chọn. Hai seed được ghi vào hai thư mục riêng, tránh ghi đè checkpoint. Sampling seed vẫn 42; các scaler và khóa phải khớp dữ liệu tham chiếu.\n'
        if '## 11. Hình, bảng' in text:text=text.replace('sang NB09','sang 09B/09C').replace('Gửi ZIP từng phiên','Gửi ZIP từng phiên')
    else:
        text=text.replace('RENEWAL_08_CODE_CONFIG.zip','RENEWAL_09A_CODE_CONFIG.zip').replace('08_resource_manifest.json','09a_resource_manifest.json').replace('renewal08_resources/','renewal09a_resources/').replace('renewal08_code_config','renewal09a_code_config').replace('08_input_contract.json','09a_input_contract.json').replace('"RENEWAL_08_"','"RENEWAL_09A_"').replace('renewal08_latest_result.json','renewal09a_latest_result.json')
        if 'EXPECTED_RESOURCE_MANIFEST_SHA256 = ' in text:
            lines=text.splitlines();lines=[('EXPECTED_RESOURCE_MANIFEST_SHA256 = '+repr(manifest_sha)) if line.startswith('EXPECTED_RESOURCE_MANIFEST_SHA256 = ') else line for line in lines];text='\n'.join(lines)+'\n'
            text=text.replace('SEARCH = json.loads((resource_root / "development_search.json").read_text(encoding="utf-8"))','SEARCH = json.loads((resource_root / "development_search.json").read_text(encoding="utf-8"))\nPLAN = json.loads((resource_root / "seed_confirmation_plan.json").read_text(encoding="utf-8"))')
        if 'RESOURCE_ROOT = ' in text and 'CONFIG = ' in text:text=text.replace("'family': 'LSTM'","'family': 'LSTM'").replace('# Chỉ thay family và fold để chạy chín tổ hợp đã định.','# Chỉ thay family/fold. Sampling seed42 cố định; hai training seed142/242 chạy tự động.')
        if 'def check_configuration()' in text:
            text=text.replace('"score_cache", "evaluate",','"score_cache", "evaluate", "fit_confirmations",')
            text=text.replace('check(canonical(SEARCH) == PINS["search_contract_sha256"], "Search contract không khớp")','check(canonical(SEARCH) == PINS["search_contract_sha256"], "Search contract không khớp")\n    check(canonical(PLAN) == PINS["confirmation_plan_sha256"], "Confirmation plan không khớp")\n    check(PLAN["new_training_seeds"] == [142, 242] and CONFIG["seed"] == 42, "Tách training seeds và sampling seed42")')
            text=text.replace('dump(out / "search_contract.json", SEARCH)','dump(out / "reference08_search_contract.json", SEARCH)\ndump(out / "confirmation_plan.json", PLAN)\ndump(out / "search_contract.json", {"stage": "09A_FIXED_SETTING_CONFIRMATION", "sampling_seed": 42, "training_seeds": PLAN["new_training_seeds"], "selected_hyperparameters": PLAN["selected_hyperparameters"][CONFIG["family"]], "caps_inherited_from08": True})')
        if 'architecture = kernel(' in text:
            text=text.replace('SEARCH["tree_num_leaves"]','[PLAN["selected_hyperparameters"]["LightGBM"]["num_leaves"]]')
            text+='\ndisplay(pd.DataFrame([{"family": CONFIG["family"], **PLAN["selected_hyperparameters"][CONFIG["family"]], "sampling_seed": 42, "training_seeds": str(PLAN["new_training_seeds"])}]))\n'
        if 'def fit_neural(' in text:text+='\n\n'+fn_source+'\n'
        if 'models = stage("fit_candidates"' in text:
            text='models = stage("fit_confirmation_seeds", lambda: fit_confirmations(train, stop, CONFIG, PINS, SEARCH, PLAN, out, device, deadline))\ndisplay(pd.DataFrame(models))\ndisplay(pd.read_csv(out / "stopping_curves.csv"))\n'
        if 'dump(out / "model_freeze.json"' in text:
            text=text.replace('for path in sorted((out / "models").iterdir())','for path in sorted(Path(record["path"]) for record in models)')
        if 'comparison = [' in text:
            a=text.index('comparison = [');b=text.index('rows_csv(out / "same_key_comparison.csv"',a)
            text=text[:a]+'''selected_id = PLAN["selected_hyperparameters"][CONFIG["family"]]["candidate"]
reference42 = next(row for row in PINS["accepted08"][CONFIG["family"]][CONFIG["fold"]]["metrics"] if row["candidate"] == selected_id)
dump(out / "seed42_reference.json", {"source": "Accepted NB08, not refitted", "training_seed": 42, "evidence_zip_sha256": PINS["accepted08"][CONFIG["family"]][CONFIG["fold"]]["zip_sha256"], "metrics": reference42})
comparison = [{"source": "Accepted NB07", "training_seed": 42, **row} for row in PINS["accepted07"][CONFIG["fold"]]["baseline_metrics"]]
comparison += [{"source": "Accepted NB08 reference", "training_seed": 42, **reference42}]
comparison += [{"source": "This NB09A run", "training_seed": models[index]["training_seed"], **row} for index, row in enumerate(metrics[1:])]
''' + text[b:]
        if 'summary = {' in text:
            text=text.replace('"PASS_08_ONE_FAMILY_ONE_FOLD"','"PASS_09A_TWO_SEED_CONFIRMATIONS_ONE_FAMILY_FOLD"').replace('"next": "Complete 3 families x3 folds, then aggregate equal-fold MAE before09."','"training_seeds": PLAN["new_training_seeds"], "reference_seed": 42, "sampling_seed": 42,\n    "next": "Complete9confirmation jobs, combine seed42/142/242 honestly;09B/09C remain before final lock."')
        if '"BLOCKED_08"' in text:text=text.replace('"BLOCKED_08"','"BLOCKED_09A"')
        ast.parse(text)
    c['source']=text.splitlines(True);c['id']=f'renewal09a-native-{i:02d}'
nb['metadata']['stage']='09A_SEED_CONFIRMATION';nb['metadata']['scientific_contract_unchanged']=False;nb['metadata']['method_scope']='Frozen08 settings; new training seeds only; sampler fixed42'
path=B/'09a_seed_stability.ipynb';dump(path,nb);assert path.stat().st_size<1000000
assert not any('worker_source' in ''.join(c['source']) or 'subprocess.Popen' in ''.join(c['source']) for c in nb['cells'])
print(json.dumps({'notebook':str(path),'bytes':path.stat().st_size,'resource_zip_bytes':archive.stat().st_size,'plan':settings,'fixed_ablation_epochs_for09B':epochs}))
