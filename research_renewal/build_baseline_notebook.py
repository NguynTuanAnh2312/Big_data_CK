"""Create standalone NB07 with visible workers and an explicit resource budget."""
from pathlib import Path
import ast,csv,hashlib,json,pprint
B=Path(__file__).resolve().parent
def digest(p):return hashlib.sha256(p.read_bytes()).hexdigest()
def dump(p,x):p.write_text(json.dumps(x,ensure_ascii=False,indent=2,allow_nan=False)+'\n',encoding='utf-8')
baseline={'train_rows':5000000,'stop_rows':1000000,'batch_rows':512,'max_epochs':40,'patience':6,'ridge_lambdas':[1e-6,1e-4,1e-2],'l1_learning_rates':[0.001,0.01],'seed':42}
budget={'id':'RENEWAL_BASELINE_BUDGET_20261105','version':1,'date':'2026-11-05','status':'LOCKED_BEFORE_RENEWAL_VALIDATION_MODEL_OUTCOMES',
 'protocol_sha256':digest(B/'protocol.json'),'pilot_evidence_zip_sha256':'db7a15e6c4cf892cfe5ad557e40b14fb91784120db9148eb74e4f3de597ebb60',
 'basis':'Actual NB05 TRAIN-only T4 pilot; no renewal validation/test ranking observed. Historical London outcomes already known.',
 'baseline_config':baseline,'folds':['winter','summer','autumn'],'validation_selection':'All common336 eligible VALIDATION_SELECT keys; select only after equal-fold mean microMAE across all3folds',
 'measured':{'pilot_train_windows':1000000,'cache_bytes':1512000640,'cache_preparation_seconds':71.254349856,'total_pilot_seconds':584.410415297,'neural_trials':12,'oom_trials':0,'fit_seconds_1M_2epochs_batch512':{'LSTM48':14.9785,'MLP336':13.3174},'tree_1M_50round_seconds':59.87045},
 'decisions':{'sampling':'5M TRAIN and1M STOP per fold, global smallest SplitMix64 key priorities, seed42; not meter-balanced sampling.',
 'storage':'TRAIN+STOP ~9.072GB; freeze models, release owned caches, then full SELECT up to7,477,856 rows ~11.307GB plus predictions; reserve8GiB.',
 'ridge':'Stream354-feature moments and355x355 Gram; mean squared loss+lambda L2, unpenalized intercept; three lambdas.',
 'linear_L1':'Direct standardized354-feature linear regressor, raw target, Adam LR.001/.01, weights0,biasTRAINmean, clipgrad1. Strict STOP clipped-MAE improvement, patience6, cap40.',
 'evaluation':'Clip negative forecasts at0; savefloat32 forecasts, compute metricsfloat64 against originalfloat64targets; historyfloat32 quantization reported.',
 'gpu':'cuda:0 only; batch512 resource choice, not TRAINloss winner selection.',
 'failure':'No silent sample reduction or row dropping. Preserve blocked evidence; log any revised budget before rerun.'},
 'limits':['5M TRAIN and full validation not yet run; pilot is not proof of their full-scale timing/RAM.','Disk figures are array-layout estimates, with runtime free-space checks.','Ridge/LinearL1 differ from pilot prototypes, costs are measured again.','This locks NB07 candidates. NB08 search caps need a separate explicit contract before scoring that family.'],
 'source_semantics_verified':False,'historically_untouched_test':False,'main_model_results_available':False}
dump(B/'training_budget.json',budget)
pins=json.loads((B/'results/04_features_20261105/PILOT_INPUT_CONTRACT.json').read_text(encoding='utf-8'));pins.pop('pilot_interval',None)
pins['status']='PINNED_01_AND_04_INPUTS_FOR_NB07';pins['study_intervals']=[]
with (B/'results/04_features_20261105/common_keys_by_split.csv').open(encoding='utf-8-sig',newline='') as f:
    for row in csv.DictReader(f):
        if row['fold']!='final':row['rows']=int(row['rows']);pins['study_intervals'].append(row)
pins['training_budget_sha256']=hashlib.sha256(json.dumps(budget,ensure_ascii=False,sort_keys=True,separators=(',',':'),allow_nan=False).encode('utf-8')).hexdigest()
pins['training_budget_hash_scheme']='Canonical UTF8 JSON sorted keys, compact separators; independent of CRLF/LF. Actual budget file bytes also hashed in run MANIFEST.'
config={'fold':'winter','input_root':'/kaggle/input','silver_root':'','feature_root':'','output_root':'/kaggle/working','device':'cuda',**baseline,
 'cpu_threads':4,'eval_batch_rows':8192,'arrow_batch_rows':65536,'history_write_rows':2048,'parity_windows':1024,'minimum_free_gib':8,'wall_limit_seconds':32400,'git_commit':None}
def md(s):return {'cell_type':'markdown','metadata':{},'source':s.splitlines(True)}
def code(s):ast.parse(s);return {'cell_type':'code','metadata':{},'execution_count':None,'outputs':[],'source':s.splitlines(True)}
cells=[md('''# 07 — Baseline trên cùng tập mục tiêu theo thời gian

**Mục báo cáo: 1.3, 1.4.4 và 1.5.** Notebook xây dựng các đối chứng dự báo trên cùng tập khóa, làm mốc so sánh cho các mô hình ở bước 08. Kết quả pilot trên TRAIN không được dùng làm độ chính xác tổng quát.

## Chuẩn bị và cách chạy

1. Bật **GPU T4**. Gắn **cả hai DATA: NB01 Silver và NB04 common_features** đã nghiệm thu ngày 05/11. ZIP EVIDENCE đơn lẻ không đủ. Không cần output 05/06 hoặc cache, checkpoint của nhánh cũ.
2. Mỗi phiên chạy **một fold**. Trong CONFIG, đặt `fold` lần lượt thành `winter`, `summer`, `autumn`; chạy ba phiên riêng với thư mục working đủ trống. Có thể chạy hai fold khác nhau trên hai tài khoản.
3. Để `silver_root` và `feature_root` rỗng khi chỉ có một DATA đúng. Nếu có bản trùng, chỉ định đúng thư mục gốc chứa manifest. Nếu đã commit nguồn, điền SHA thật vào `git_commit`; chưa có thì giữ `None`.
4. Giữ cấu hình ngân sách đã công bố. Khi lỗi, gửi ZIP để chẩn đoán; không tự hạ số mẫu hoặc đổi pin để ép PASS. Không cần chạy lại NB01–06.

## Giao thức TRAIN / VALIDATION / TEST

| Fold | TRAIN kết thúc | VALIDATION_STOP | VALIDATION_SELECT: toàn bộ common336 |
|---|---|---|---|
| winter | 01/01/2013 | Tháng 01/2013 | Tháng 02/2013: 7.032.769 khóa |
| summer | 01/05/2013 | Tháng 05/2013 | Tháng 06/2013: 7.477.856 khóa |
| autumn | 01/09/2013 | Tháng 09/2013 | Tháng 10/2013: 7.380.990 khóa |

Dùng khoảng nửa mở [start, end). TRAIN bắt đầu 01/11/2011; nguồn thực có từ 23/11/2011. Hai vùng validation vẫn thuộc **VALIDATION**: vùng sớm chỉ quyết định epoch dừng, vùng sau chấm ứng viên. Mỗi fold chọn **5 triệu TRAIN**, **1 triệu VALIDATION_STOP**; giữ **toàn bộ VALIDATION_SELECT**. Chọn cấu hình sau khi đủ ba fold, theo trung bình micro-MAE của ba fold với trọng số bằng nhau. **TEST không được dùng để chấm hoặc lựa chọn trong notebook này.**

Giữ chính sách thời gian revision 4: giả định nhãn nguồn tạo lưới 30 phút; chưa chứng minh UTC/BST hoặc đầu–cuối khoảng đo. Đây là dự báo cuốn chiếu một bước, giả định số đo ngay trước đã sẵn có. Lịch sử đã quan sát ở đầu hoặc trong validation được dùng làm đầu vào cho thời điểm sau, không dùng để fit scaler hoặc cập nhật gradient. London từng được khảo sát ở nhánh cũ; lượt chạy mới không xóa lịch sử đó.

## 11 ứng viên được chốt trước khi chấm

Ký hiệu h[-1] là quan sát mới nhất trước mục tiêu. Tất cả ứng viên chấm cùng khóa có 336 bước lịch sử liên tục.

| Nhóm | Định nghĩa và cấu hình |
|---|---|
| Persistence | h[-1] |
| Seasonal Naive 48/336 | h[-48], h[-336]; diễn giải 24 giờ/tuần phụ thuộc giả định lưới nguồn |
| Rolling Mean 6/48, Rolling Median 48 | Trung bình 6, trung bình 48, trung vị 48 quan sát trước mục tiêu |
| Ridge, ba cấu hình | 354 biến = 336 giá trị lịch sử + 18 đặc trưng; tối thiểu hóa mean((y-b-Xw)^2) + lambda*||w||²; lambda = 1e-6, 1e-4, 1e-2; intercept không bị phạt |
| Linear L1, hai cấu hình | Cùng 354 biến; dự báo tuyến tính trực tiếp có intercept; loss mean absolute error theo kWh gốc; Adam với learning rate 0.001 hoặc 0.01; batch 512, tối đa 40 epoch, patience 6, gradient norm clip 1 |

Ridge và Linear L1 chuẩn hóa từng biến bằng mean/std **chỉ từ mẫu TRAIN của fold**, dùng độ lệch chuẩn dân số với sàn 1e-6. Không chuẩn hóa mục tiêu. Linear L1 khởi tạo weights bằng 0, bias bằng mean TRAIN; seed 42 cho thứ tự batch. Dừng theo **MAE trên VALIDATION_STOP sau clipping tại 0**, chỉ ghi nhận cải thiện nghiêm ngặt. Lưu toàn bộ đường học và checkpoint tốt nhất. Giới hạn 40 epoch không chứng minh hội tụ. Đây là baseline được triển khai trong dự án, không tự nhận tái lập nguyên bản một bài báo cụ thể.

18 đặc trưng gồm: lag 1/2/48/336; mean và std 6/48/336; zero_fraction48; history_scale; log_history_scale; slot_sin/cos; weekday_sin/cos; is_weekend. Scaler và mô hình được lưu đầy đủ. Không xóa biến tương quan sau khi xem kết quả.

## Thực hiện Big Data và kiểm soát tài nguyên

1. Kiểm tra marker và hash 513 tệp NB01, 257 tệp NB04. Arrow scanner chỉ xuất các cột và hàng thuộc pha đang xử lý, theo batch. Đọc row-group vật lý hoặc hash tệp có thể chạm byte của thời gian khác, nhưng nhãn ngoài pha không đi vào thống kê, fit hoặc metric.
2. Chọn global top-K theo priority SplitMix64(key XOR 42), không dùng độ lớn nhãn. Đây là mẫu theo hàng, không cân bằng mỗi công tơ. Lưu khóa, seed và độ phủ. Full SELECT được sắp theo priority nhưng không loại khóa.
3. Dựng lịch sử từ Silver theo nhóm công tơ, giữ lịch sử trước ranh giới. Kiểm target, vị trí và tính liên tục trên toàn bộ cửa sổ; đối chiếu công thức độc lập trên 1.024 cửa sổ mỗi pha. Dùng NPY memmap, không gom 158 triệu × 336 giá trị vào RAM.
4. Ridge cộng dồn moments và ma trận Gram 355×355 theo batch, không dựng ma trận TRAIN 5 triệu × 354 trong RAM. Linear L1 đọc batch từ memmap, dùng cuda:0. GPU thứ hai không được gộp.
5. Lưu và khóa cả năm mô hình đã fit trước khi đọc nhãn SELECT để chấm. Đóng memmap rồi xóa **chỉ cache TRAIN/STOP do phiên này tạo**, giữ khóa, manifest, scaler và mô hình. Sau đó mới dựng cache SELECT đầy đủ.

Dung lượng **ước tính theo layout mảng**: TRAIN + STOP khoảng 9,07 GB; cache SELECT lớn nhất khoảng 11,31 GB, cộng tệp dự báo và dự phòng 8 GiB. Kiểm dung lượng trống trước mỗi pha. Pilot 1 triệu đã chạy; **5 triệu và full SELECT chưa được đo thực tế**. Chi phí Ridge/Linear L1 phải được đo lại, không suy từ hai epoch của các prototype pilot. Log kế thừa `TRAIN_KEY_SCAN` chỉ là tên log; manifest pha ghi đúng TRAIN, VALIDATION_STOP hoặc VALIDATION_SELECT.

## Độ đo và độ chính xác số

Với cùng N khóa, e = forecast - y:

- MAE = sum(abs(e))/N; RMSE = sqrt(sum(e²)/N).
- WAPE (%) = 100*sum(abs(e))/sum(y); không xác định khi tổng y bằng 0.
- Bias = mean(e). Macro-MAE là trung bình MAE các công tơ có dữ liệu, mỗi công tơ có một trọng số bằng nhau.
- Skill = 1 - MAE/MAE(Persistence); không xác định khi MAE(Persistence) bằng 0.

Công tơ không có trong mẫu TRAIN vẫn được chấm và đếm riêng. Không loại khóa có lỗi cao. Dự báo học máy âm được clip tại 0, đồng thời đếm số âm trước clip. Lưu dự báo float32 rồi tính metric bằng float64 từ **đúng giá trị đã lưu** và mục tiêu float64 gốc. Lịch sử float32 có sai số lượng tử hóa được ghi mỗi pha; Ridge/scaler dùng float64, Linear L1 dùng float32.

## Output, nghiệm thu và bước sau

Bảng 11 ứng viên, đường học TRAIN/STOP, phân bố lỗi công tơ, tài nguyên và sampling hiển thị trực tiếp trong notebook. Toàn bộ CSV/PNG của cùng lượt nằm trong ZIP. EVIDENCE có model/scaler, selected_train_keys, mã nguồn, cấu hình, ngân sách, hash và manifest pha.

**DATA riêng** có cache SELECT thật và `predictions/{keys,target,predictions}.npy` cùng manifest. Giữ cả DATA/Notebook Output, không chỉ ZIP, để bước 08 dùng lại đúng khóa. Không đưa các mảng hoặc model lớn vào Git thông thường; lưu phiên bản external artifact và hash.

Lưu mọi lượt thất bại. Wall budget 9 giờ được kiểm ở ranh giới epoch/pha, không phải cam kết thời gian chạy đầy đủ. PASS chỉ xác nhận **một fold hoàn tất**, chưa phải mô hình thắng hoặc toàn nghiên cứu hoàn thành. Gửi ba ZIP winter/summer/autumn để kiểm và tổng hợp trước bước 08. Bước 08 sẽ có search contract riêng trước khi chấm họ mô hình đó. Ngân sách này là quyết định mới dựa trên pilot, không phải đăng ký hồi tố.
'''),code('''import importlib.util,subprocess,sys
for name in ['numpy','pyarrow','pandas','matplotlib','IPython','psutil','threadpoolctl']:
    if importlib.util.find_spec(name) is None:subprocess.check_call([sys.executable,'-m','pip','install',name])
if importlib.util.find_spec('torch') is None:raise RuntimeError('Chọn Kaggle GPUenvironment cóTorchCUDA; không càiTorchCPU để épPASS.')
print('Python',sys.version)
'''),code('CONFIG = '+pprint.pformat(config,sort_dicts=False)+'\nBUDGET = '+pprint.pformat(budget,sort_dicts=False,width=110)+'\nPINS = '+pprint.pformat(pins,sort_dicts=False,width=110)+'\n')]
for name in ['time_data_audit.py','pilot_runtime.py','pilot_feature_reference.py','real_window_loader.py','study_window_loader.py','matched_baselines.py','matched_baseline_results.py']:
    body=(B/name).read_text(encoding='utf-8');ast.parse(body);assert "'''" not in body
    cells.extend([md('## Mã nguồn '+name),code('from pathlib import Path\nWORKER_DIR=Path(CONFIG["output_root"])/"renewal07_workers"\nWORKER_DIR.mkdir(parents=True,exist_ok=True)\n'+"worker_source=r'''"+body+"'''\n"+f'(WORKER_DIR/{name!r}).write_text(worker_source,encoding="utf-8")\n')])
cells.append(code('''import json,os,subprocess,hashlib,importlib,sys
pointer=WORKER_DIR/'latest_result.json';pointer.unlink(missing_ok=True)
CONFIG['result_pointer_path']=str(pointer)
for name,value in [('config.json',CONFIG),('pins.json',PINS),('budget.json',BUDGET)]:
    (WORKER_DIR/name).write_text(json.dumps(value,ensure_ascii=False,indent=2,allow_nan=False)+'\\n',encoding='utf-8')
for p in sorted(WORKER_DIR.glob('*.py')):print(p.name,hashlib.sha256(p.read_bytes()).hexdigest())
env=os.environ.copy();env['PYTHONUNBUFFERED']='1';env['CUBLAS_WORKSPACE_CONFIG']=':4096:8'
process=subprocess.Popen([sys.executable,'-u',str(WORKER_DIR/'matched_baselines.py'),str(WORKER_DIR/'config.json'),str(WORKER_DIR/'pins.json'),str(WORKER_DIR/'budget.json')],stdout=subprocess.PIPE,stderr=subprocess.STDOUT,text=True,env=env)
for line in process.stdout:print(line,end='')
rc=process.wait()
if not pointer.is_file():raise RuntimeError('NB07chưa ghi pointer; xem log, không dùng kết quả cũ.')
RESULT=json.loads(pointer.read_text(encoding='utf-8'))
if str(WORKER_DIR) not in sys.path:sys.path.insert(0,str(WORKER_DIR))
import matched_baseline_results
importlib.reload(matched_baseline_results);matched_baseline_results.show(RESULT['evidence_directory'])
from IPython.display import display,FileLink
display(FileLink(RESULT['evidence_zip']))
if rc:raise RuntimeError('BLOCKED_07: gửiZIP/log; không bỏ kiểm hoặc sửa pin để épPASS.')
print('Giữ DATA/models; gửi ZIP. Cần đủ winter/summer/autumn trước khi tổng hợp chọn cấu hình.')
'''))
for i,c in enumerate(cells):c['id']=f'renewal07-{i:02d}'
nb={'nbformat':4,'nbformat_minor':5,'metadata':{'kernelspec':{'display_name':'Python 3','language':'python','name':'python3'}},'cells':cells}
path=B/'07_matched_forecasting_baselines.ipynb';dump(path,nb);assert path.stat().st_size<1000000
print(path,path.stat().st_size,digest(path))
