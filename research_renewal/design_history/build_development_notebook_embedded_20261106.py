"""Standalone visible-code NB08 with a versioned pre-family search contract."""
from pathlib import Path
import ast,json,hashlib,pprint
B=Path(__file__).resolve().parent
def dump(p,v):p.write_text(json.dumps(v,ensure_ascii=False,indent=2,allow_nan=False)+'\n',encoding='utf-8')
def canonical(v):return hashlib.sha256(json.dumps(v,ensure_ascii=False,sort_keys=True,separators=(',',':'),allow_nan=False).encode()).hexdigest()
search={'id':'RENEWAL_08_SEARCH_20261106','version':1,'date':'2026-11-06','status':'LOCKED_BEFORE_RENEWAL_CANDIDATE_FAMILY_OUTCOMES',
 'train_rows':5000000,'stop_rows':1000000,'batch_rows':512,'seed':42,'neural_learning_rates':[0.0003,0.001],'neural_max_epochs':40,'neural_patience':6,'tree_num_leaves':[31,127],'tree_max_rounds':2000,'tree_patience':100,
 'selection_rule':'Equal-weight mean VALIDATION_SELECT micro-MAE over winter/summer/autumn. No best-fold, best-seed or TEST selection.',
 'candidate_count':'2settings per family per fold;3families x3folds=18fits in9runs, seed42. Confirmation seeds and controlled MLP contrasts belong to09.',
 'informed_by':'Actual05T4 pilot and07baseline outcomes already seen. Smaller neural LR tests step-size sensitivity; observed LinearL1oscillation does not prove an optimal LR for nonlinear models. Historical London exposure retained.',
 'LSTM':{'architecture':'1layer LSTM input1 hidden64; concatenate finalhidden+6aux, head70→32ReLU→1residual','history':48,'scaler':'One global mean/std over selectedTRAIN history48 values, populationstd floor1e-6','aux':['log1p(causal_history_scale)','slot_sin','slot_cos','weekday_sin','weekday_cos','is_weekend']},
 'MLP':{'cell':'D reference, not an ablation conclusion','architecture':'678→128ReLU→64ReLU→1residual','history':336,'inputs':'336history/causalmean48floor1e-4 +336availability ones +6aux asLSTM','mask_scope':'All336 history points eligible, so mask is constantones; retained from pilot, no claimed missingness information','target_scaling':False},
 'neural_shared':{'output':'last_known rawkWh+network residual','loss':'Mean unweighted rawkWh absolute error before clipping','optimizer':'Adam, no weightdecay or schedule; gradientnormclip1; full selectedTRAIN each epoch','stopping':'Strict clippedSTOP MAE improvement, patience6/cap40; bestcheckpoint only bySTOP'},
 'LightGBM':{'version':'4.6.0','input_columns':354,'inputs':'336rawhistory+18causal features','objective':'regression_l1','learning_rate':0.05,'min_data_in_leaf':50,'max_bin':255,'threads':4,'deterministic':True,'force_col_wise':True,'stopping':'custom clippedSTOP MAE against originalfloat64targets, no other metric for stopping','storage':'Sequence reads boundedfloat64 batches; native binned TRAIN/STOP Dataset stays inRAM; no full dense N-by354 matrix and no distributed training claim'},
 'comparability':'Same5MTRAIN keys,1MSTOP keys and fullSELECT keys as07. Input representation/history and CPU/GPU differ; do not call measured costs a controlled architecture speed benchmark.',
 'score_precision':'Clip forecast at0; savefloat32 predictions, originalfloat64targets; compute metricsfloat64. Must replay07Persistence and match all5score-cache NPY hashes.',
 'storage_failure_rule':'Release only owned TRAIN/STOP caches after model freeze. Reuse matching read-only07SELECTcache or rebuildidenticalcache from01/04. Keep all completed/failed trials; no silent reduction or row dropping.',
 'unmeasured_limits':['No full5M fit of these candidate families yet;05pilot measured1M and2epochs/50tree rounds.','Sequence bounds input staging, not native total memory.127leaves and2000round caps have no measured full-scale feasibility yet.','40epochs/2000rounds are budget caps, not proof of convergence.','Source clock/endpoint and historical London exposure remain disclosed; no independent-unseen-TEST claim.'],
 'protocol_sha256':hashlib.sha256((B/'protocol.json').read_bytes()).hexdigest(),'baseline_selection':'results/07_baselines_20261106/baseline_selection.json'}
dump(B/'development_search.json',search)
pins=json.loads((B/'results/07_baselines_20261106/winter/input_pins.json').read_text(encoding='utf-8'));pins['status']='PINNED07COHORTS_FOR08';pins['accepted07']=json.loads((B/'results/07_baselines_20261106/candidate_input_contract.json').read_text(encoding='utf-8'));pins['search_contract_sha256']=canonical(search)
config={'family':'LSTM','fold':'winter','input_root':'/kaggle/input','silver_root':'','feature_root':'','score_cache_root':'','output_root':'/kaggle/working','device':'cuda','train_rows':5000000,'stop_rows':1000000,'batch_rows':512,'seed':42,'cpu_threads':4,'eval_batch_rows':8192,'arrow_batch_rows':65536,'history_write_rows':2048,'parity_windows':1024,'minimum_free_gib':8,'wall_limit_seconds':32400,'git_commit':None}
def md(s):return {'cell_type':'markdown','metadata':{},'source':s.splitlines(True)}
def code(s):ast.parse(s);return {'cell_type':'code','metadata':{},'execution_count':None,'outputs':[],'source':s.splitlines(True)}
cells=[md('''# 08 — Phát triển mô hình trên các fold thời gian đã khóa

**Mục báo cáo: 1.3, 1.4 và 1.5.** Huấn luyện mới LightGBM L1, residual LSTM và residual MLP; so sánh trên cùng mẫu TRAIN và khóa validation của NB07. Đây là phát triển ứng viên, chưa phải chốt kết quả nghiên cứu hoặc đánh giá TEST.

## Cách chạy: một họ mô hình × một fold mỗi phiên

Gắn **cả NB01 DATA Silver và NB04 DATA common_features**. Không cần gắn EVIDENCE ZIP 05–07. Nếu có DATA/Output NB07 chứa cache SELECT thật, nên gắn thêm để notebook dùng lại sau khi kiểm hash; nếu không có, notebook tự dựng lại đúng cache từ 01/04. Không cần chạy lại NB01–07.

Chỉ đổi hai trường trong CONFIG theo bảng. Mỗi tổ hợp là một phiên riêng với thư mục working đủ trống.

| family | Thiết bị | fold cần chạy | Số fit mỗi phiên |
|---|---|---|---:|
| LSTM | GPU T4, cuda:0 | winter, summer, autumn | 2 learning rate |
| MLP | GPU T4, cuda:0 | winter, summer, autumn | 2 learning rate |
| LightGBM | CPU; có thể tắt accelerator để tiết kiệm quota | winter, summer, autumn | 2 số lá |

Tổng cộng **9 phiên, 18 fit** ở seed 42. Bắt đầu LSTM/winter; có thể chạy MLP/winter trên tài khoản thứ hai. Giữ mọi kết quả, kể cả cấu hình kém. Không chọn cấu hình từ một fold đẹp nhất. Seeds xác nhận và ablation thuộc NB09.

Nếu có nhiều bản DATA trùng, đặt silver_root/feature_root rõ ràng. score_cache_root là tùy chọn tới thư mục chứa CACHE_COMPLETE.json và 5 NPY của đúng SELECT fold. Chưa có commit thì giữ git_commit=None, không điền SHA giả.

## Giao thức được giữ nguyên

- TRAIN: 5 triệu khóa có priority nhỏ nhất; VALIDATION_STOP: 1 triệu; cùng thuật toán, seed và **hash khóa đã nghiệm thu ở NB07**.
- VALIDATION_SELECT: toàn bộ 7.032.769 / 7.477.856 / 7.380.990 khóa của winter/summer/autumn; không giảm mẫu hoặc loại khóa theo mô hình.
- VALIDATION_STOP là tháng ngay trước SELECT, chỉ quyết định epoch/iteration. Mọi thống kê học được dùng TRAIN. Chọn cấu hình cuối mỗi họ theo **trung bình micro-MAE ba fold với trọng số bằng nhau**.
- TEST không đi vào gradient, scaler, dừng sớm hoặc chấm ứng viên. Lịch sử quan sát quá khứ trong validation được dùng cho dự báo một bước sau đó, không cập nhật trọng số.
- London đã có lịch sử khảo sát. Clock/DST, đầu–cuối khoảng đo và độ trễ sẵn có vẫn là các giới hạn của giả định lưới nhãn nguồn 30 phút; không tự nhận UTC hoặc TEST hoàn toàn chưa quan sát.

## Mô hình và không gian thử được chốt trước kết quả NB08

| Thành phần | Cấu hình |
|---|---|
| Residual LSTM | 48 quan sát; một tầng LSTM H64; trạng thái cuối + 6 biến phụ → 32 ReLU → 1 residual |
| Chuẩn hóa LSTM | Mean/std toàn cục trên 48 giá trị lịch sử của các cửa sổ TRAIN được chọn; std dân số có sàn 1e-6 |
| Residual MLP D | 336 giá trị / causal scale + 336 mask bằng 1 + 6 biến phụ; 678 → 128 ReLU → 64 ReLU → 1 residual |
| Scale MLP | max(mean 48 quan sát gần nhất trước mục tiêu, 1e-4); không dùng mục tiêu tương lai |
| 6 biến phụ | log1p(scale), slot sin/cos, weekday sin/cos, weekend; theo nhãn thời gian nguồn |
| Đầu ra neural | Giá trị mới nhất đã biết + residual theo kWh gốc; không scale mục tiêu |
| Huấn luyện neural | Raw-kWh L1 không trọng số; Adam LR 0.0003 / 0.001; batch 512; gradient norm clip 1; cap 40 epoch, patience 6 |
| LightGBM L1 | 336 lịch sử gốc + 18 đặc trưng = 354 biến; 31 / 127 lá, LR 0.05, max_bin 255, min_data_in_leaf 50, 4 CPU threads |
| Dừng LightGBM | Cap 2.000 vòng, patience 100, custom MAE sau clip 0 trên STOP với mục tiêu float64 gốc |

MLP giữ mask toàn 1 từ prototype pilot vì mọi khóa đều đủ lịch sử; mask này không mang thông tin thiếu dữ liệu trong cohort hiện tại. Cấu hình D là ứng viên, chưa phải bằng chứng ưu thế hay thuật toán mới. LSTM, MLP và cây có biểu diễn/độ dài lịch sử khác nhau; không tuyên bố chúng nhận đầu vào hoàn toàn giống nhau.

Ngân sách đã thấy kết quả baseline NB07; hai mức LR neural là phép thử mới trước kết quả các họ này, có ghi bối cảnh lựa chọn trong search contract. Không gọi đây là đăng ký từ đầu dự án. Các kiến trúc giữ theo prototype pilot; cap không đồng nghĩa hội tụ.

## Đường dữ liệu lớn và kiểm soát bộ nhớ

1. Kiểm manifest/hash của 513 tệp NB01 và 257 tệp NB04. Arrow scanner đọc cột cần thiết và lọc thời gian theo batch, nguồn chỉ đọc.
2. Dựng TRAIN/STOP bằng loader đã kiểm, theo nhóm công tơ; NPY memmap thay cho tensor toàn dữ liệu. Đối chiếu hash mẫu với NB07, kiểm lịch sử liên tục và công thức trên 1.024 cửa sổ mỗi pha.
3. Neural đọc batch từ memmap, một GPU. LightGBM dùng **Sequence** để nạp ma trận theo batch float64; **native binned Dataset vẫn ở RAM**, không gọi là huấn luyện phân tán hoặc bảo đảm không OOM. Ghi riêng thời gian/RSS dựng Dataset, dùng chung Dataset cho hai cấu hình lá.
4. Lưu/khóa cả hai checkpoint trước khi chấm SELECT, giải phóng chỉ cache TRAIN/STOP do phiên tạo. Dùng lại cache SELECT read-only của NB07 nếu tìm thấy đúng một bản; hoặc dựng lại từ nguồn. Kiểm **cả năm NPY khớp hash NB07** trước dự báo.
5. Chấm toàn SELECT, lưu ba cột dự báo: Persistence và hai ứng viên. Persistence phải tái lập các metric NB07. Công tơ chưa có trong mẫu TRAIN vẫn được giữ và đếm riêng.

Khoảng 9,07 GB cache TRAIN+STOP; full SELECT lớn nhất khoảng 11,31 GB, cộng dự báo và dự phòng 8 GiB. Đó là layout mảng, không phải đo tổng đỉnh RAM/đĩa. Pilot 1 triệu không chứng minh chi phí full 5 triệu, 127 lá hay 2.000 vòng; notebook ghi tài nguyên thật và giữ lượt lỗi. Không tự giảm số hàng, đổi protocol hay bỏ kiểm tra để ép PASS. Wall budget 9 giờ kiểm ở ranh giới epoch/vòng/pha.

## Độ đo, độ chính xác số và diễn giải

MAE = mean(abs(forecast-y)); RMSE = sqrt(mean((forecast-y)^2)); WAPE (%) = 100*sum(abs(error))/sum(y); bias = mean(error). Macro-MAE là trung bình MAE của từng công tơ, mỗi công tơ một trọng số. Skill = 1-MAE/MAE(Persistence). WAPE/skill không xác định khi mẫu số bằng 0.

Dự báo âm clip tại 0 và đếm số âm trước clip. Lưu float32 forecast, giữ float64 target gốc rồi cộng dồn metric bằng float64 từ đúng giá trị đã lưu. History float32 có sai số lượng tử hóa ghi trong manifest. Neural tối ưu raw L1 trước clipping; dừng theo STOP MAE sau clipping, giống quy tắc đánh giá.

Đường học TRAIN/STOP, bảng metric, phân bố lỗi công tơ và chi phí được hiển thị trực tiếp, đầy đủ CSV và bốn hình của cùng lượt. Bảng same_key_comparison ghép 11 baseline đã nghiệm thu ở NB07 với hai ứng viên mới trên đúng khóa; cột source phân biệt nguồn số liệu, không gọi baseline là fit mới của NB08. Tree không chấm lại toàn TRAIN mỗi vòng chỉ để vẽ hình; panel ghi rõ điều này.

## Artifacts và nghiệm thu

EVIDENCE ZIP chứa model/scaler, khóa TRAIN, ledger mọi fit hoàn tất/thất bại, curves, metric theo công tơ, mã nguồn, cấu hình, contract và hash. DATA riêng có forecast/target/keys NPY và cache SELECT nếu phiên tự dựng. Cache dùng lại nằm ở input dataset, được ghi đường dẫn và hash; không nhân bản thêm 11 GB.

Giữ toàn bộ Output và phiên bản dataset. Chỉ commit code/notebook và bảng/hình nhỏ vào Git; model/mảng lớn lưu ở external artifact có hash. PASS chỉ xác nhận **một họ × một fold**. Gửi ZIP sau từng phiên; tổng hợp đủ chín phiên rồi mới chọn cấu hình cho NB09. Không kết luận mô hình phải thắng baseline, không điều chỉnh theo TEST.

API được dùng: [LightGBM Sequence 4.6.0](https://lightgbm.readthedocs.io/en/v4.6.0/pythonapi/lightgbm.Sequence.html).
'''),code('''import importlib.util,importlib.metadata,subprocess,sys
for name in ['numpy','pyarrow','pandas','matplotlib','IPython','psutil','threadpoolctl']:
    if importlib.util.find_spec(name) is None:subprocess.check_call([sys.executable,'-m','pip','install',name])
if importlib.util.find_spec('lightgbm') is None or importlib.metadata.version('lightgbm')!='4.6.0':
    subprocess.check_call([sys.executable,'-m','pip','install','lightgbm==4.6.0'])
if importlib.util.find_spec('torch') is None:raise RuntimeError('Chọn môi trường Kaggle cóTorch; neural cầnTorchCUDA, không cài bảnCPU để ép chạyGPU.')
print('Python',sys.version,'LightGBM',importlib.metadata.version('lightgbm'))
'''),code('CONFIG = '+pprint.pformat(config,sort_dicts=False)+'\nSEARCH = '+pprint.pformat(search,sort_dicts=False,width=110)+'\nPINS = '+pprint.pformat(pins,sort_dicts=False,width=110)+'\n')]
for name in ['time_data_audit.py','pilot_runtime.py','pilot_feature_reference.py','real_window_loader.py','study_window_loader.py','candidate_development.py','candidate_development_results.py']:
    body=(B/name).read_text(encoding='utf-8');ast.parse(body);assert "'''" not in body
    cells.extend([md('## Mã nguồn '+name),code('from pathlib import Path\nWORKER_DIR=Path(CONFIG["output_root"])/"renewal08_workers"\nWORKER_DIR.mkdir(parents=True,exist_ok=True)\n'+"worker_source=r'''"+body+"'''\n"+f'(WORKER_DIR/{name!r}).write_text(worker_source,encoding="utf-8")\n')])
cells.append(code('''import json,os,subprocess,hashlib,sys,importlib
pointer=WORKER_DIR/'latest_result.json';pointer.unlink(missing_ok=True)
CONFIG['result_pointer_path']=str(pointer)
for name,value in [('config.json',CONFIG),('pins.json',PINS),('search.json',SEARCH)]:
    (WORKER_DIR/name).write_text(json.dumps(value,ensure_ascii=False,indent=2,allow_nan=False)+'\\n',encoding='utf-8')
for p in sorted(WORKER_DIR.glob('*.py')):print(p.name,hashlib.sha256(p.read_bytes()).hexdigest())
env=os.environ.copy();env['PYTHONUNBUFFERED']='1';env['CUBLAS_WORKSPACE_CONFIG']=':4096:8'
process=subprocess.Popen([sys.executable,'-u',str(WORKER_DIR/'candidate_development.py'),str(WORKER_DIR/'config.json'),str(WORKER_DIR/'pins.json'),str(WORKER_DIR/'search.json')],stdout=subprocess.PIPE,stderr=subprocess.STDOUT,text=True,env=env)
for line in process.stdout:print(line,end='')
rc=process.wait()
if not pointer.is_file():raise RuntimeError('NB08 chưa ghi pointer; xem log, không dùng kết quả cũ.')
RESULT=json.loads(pointer.read_text(encoding='utf-8'))
if str(WORKER_DIR) not in sys.path:sys.path.insert(0,str(WORKER_DIR))
import candidate_development_results
importlib.reload(candidate_development_results);candidate_development_results.show(RESULT['evidence_directory'])
from IPython.display import display,FileLink
display(FileLink(RESULT['evidence_zip']))
if rc:raise RuntimeError('BLOCKED_08: gửi ZIP/log; không bỏ kiểm hoặc đổi pin để ép PASS.')
print('Giữ toàn bộ Output/DATA/models. Gửi ZIP; cần đủ3family x3fold trước khi tổng hợp chọn cấu hình.')
'''))
for i,c in enumerate(cells):c['id']=f'renewal08-{i:02d}'
nb={'nbformat':4,'nbformat_minor':5,'metadata':{'kernelspec':{'display_name':'Python 3','language':'python','name':'python3'}},'cells':cells};path=B/'08_model_development.ipynb';dump(path,nb);assert path.stat().st_size<1000000
print(path,path.stat().st_size,hashlib.sha256(path.read_bytes()).hexdigest())
