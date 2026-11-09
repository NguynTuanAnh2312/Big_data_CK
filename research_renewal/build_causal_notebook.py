"""Generate NB04. Default audit respects the unresolved time gate in accepted NB03."""
from pathlib import Path
import ast,hashlib,json,pprint,csv
B=Path(__file__).resolve().parent;D=B/'results/03_splits_20261104'
pins=json.loads((D/'accepted_inputs.json').read_text(encoding='utf-8'))
pins['accepted03_zip_sha256']='6f576a16b293a22cb66bbf14a44648f66d5d12d0e5103432d02dc310709cdd6f'
pins['split_contract_sha256']=hashlib.sha256((D/'SPLIT_CONTRACT.json').read_bytes()).hexdigest()
policy=json.loads((B/'time_policy.json').read_text(encoding='utf-8'))
pins['accepted_time_policy_sha256']=hashlib.sha256((B/'time_policy.json').read_bytes()).hexdigest()
pins['split_rows']=list(csv.DictReader((D/'split_coverage_summary.csv').open(encoding='utf-8-sig')))
protocol=json.loads((B/'protocol.json').read_text(encoding='utf-8'))
from temporal_protocol import intervals
assert intervals(protocol)==intervals(json.loads((D/'protocol.json').read_text(encoding='utf-8'))),'Changing dates requires a separate split review'
pins['split_origin_protocol_canonical_sha256']=pins['protocol_canonical_sha256']
pins['protocol_canonical_sha256']=hashlib.sha256(json.dumps(protocol,ensure_ascii=False,sort_keys=True,separators=(',',':')).encode()).hexdigest()
assert policy['protocol_canonical_sha256']==pins['protocol_canonical_sha256']
config={'input_root':'/kaggle/input','data_root':'','output_root':'/kaggle/working','mode':'BUILD','time_policy_path':'',
 'spark_master':'local[4]','shuffle_partitions':96,'output_partitions':64,'meter_buckets':64,
 'minimum_audit_free_gib':6,'minimum_build_free_gib':12,'build_shuffle_partitions':8,
 'build_output_partitions':4,'feature_compression':'zstd','build_reserve_free_gib':2}
def md(s):return {'cell_type':'markdown','metadata':{},'source':s.splitlines(True)}
def code(s):return {'cell_type':'code','metadata':{},'execution_count':None,'outputs':[],'source':s.splitlines(True)}
cells=[md('''# 04 — Đặc trưng nhân quả, tính liên tục và tập mục tiêu chung

**CPU / GPU None.** Dùng Silver NB01 và thiết kế chia tập đã đo độ phủ ở NB03. Mục báo cáo:1.3,1.4.2và1.4.4.

## Trạng thái khoa học trước khi chạy

**Revision4 ngày05/11/2026: mặc định BUILD.** Clock/DST và đầu–cuối khoảng đo của CSV vẫn chưa được xác nhận. Giao thức cho phép thí nghiệm offline theo lưới timestamp nguồn với giả định công bố rõ; không coi thiếu xác nhận nhà phát hành là điều kiện chặn toàn bộ mô hình. Nguồn, ngày chia tập, công thức số học và chống rò rỉ được giữ nguyên.

Chính sách nhúng được ghi ra và kiểm hash tự động. Bạn không cần tự điềnUTC hoặc tạo file chấp thuận. Giả định: nhãn nguồn biểu diễn thứ tự quan sát, hai nhãn liên tiếp30phút là hai bước dự báo liên tiếp, và số đo khoảng trước sẵn có ngay để dự báo khoảng sau. Calendar là lịch theo nhãn nguồn, không tuyên bố là giờ địa phương đã xác minh. Không đổi timezone, xóa/bùDST hoặc sửa khóa dựa trên điểm mô hình. Giới hạn về clock, endpoint, multiplicity và độ trễ thu thập được giữ trong manifest/ZIP và báo cáo.

Bản AUDIT_ONLY đã nghiệm thu vẫn được bảo toàn trong hồ sơ lịch sử; lần BUILD này là bước mới tạo DATA thật. NB02B là nhánh tài liệu tùy chọn, không cần chạy để được phép BUILD theo phạm vi giả định này.

## Input

Add Input **DATA của NB01**: thư mục chứa `DATA_MANIFEST.json`, `silver/`, `quarantine_rows/`, `quarantine_keys/`. Metadata NB01–03 và hash513file đã nhúng; không bắt buộc Add Input ZIP EVIDENCE. Giữ `data_root=''` cho tự tìm; có nhiều bản sao thì chỉ định thư mục DATA.

Internet chỉ cần khi thiếu thư viện. Cần dung lượng scratch cho index kiểm toán; notebook kiểm dung lượng trước tác vụ, không âm thầm lấy mẫu để ép hoàn tất.

## Bài toán và quy tắc nhân quả

Gọi y(t) là nhãn của khoảng mục tiêu theo label nguồn. Mọi đầu vào phải dùng y(t−1),y(t−2),…; không đưa y(t) hoặc tương lai vào feature. Với L=48/336, chỉ sử dụng lịch sử liên tục Lbước và nhãn hợp lệ. Trong chuỗi có khóa duy nhất, thứ tự tăng và bước tối thiểu30phút, `t−t_lagL = L×1800giây` theo tọa độ là điều kiện kiểm sự liên tục; chỉ được gọi là thời gian vật lý khi clock được xác nhận.

Không dùng `lag336` như336dòng trước mà bỏ qua khoảng cách thời gian. Cửa sổ ở đầu validation/test được phép dùng lịch sử đã biết trước ranh giới; không tự bỏ336bước ở mọi split.

## Xử lý thiếu và khác biệt độ phủ

- Không bù thiếu hoặc nội suy trong thí nghiệm chính hiện tại.
- Giữ số0hợp lệ và tải lớn không âm; không cân bằng nhãn hoặc loại peak tùy ý.
- WARMUP: chưa có đủ Lquan sát quá khứ được giữ.
- GAP_IN_ACCEPTED_HISTORY: đã đủ số dòng nhưng lịch sử không liên tục.
- ELIGIBLE: đạt điều kiện tọa độ cho L.

Ba nguyên nhân trên rời nhau, tổng bằng số dòng nguồn mỗi split. Không tự gán gap cho lỗi RAW, bản xung đột hoặc DST khi chưa có bằng chứng. Các nguyên nhân đó có thể dẫn tới gap nhưng notebook không bịa phân rã.

Common336 là tập con của48; mọi so sánh48/336trong bảng chính dùng cùng tập common336theo chính sách vận hành đã chốt. Tập48rộng hơn chỉ dùng đánh giá coverage riêng. Khóa này định nghĩa cohort cho thí nghiệm theo tọa độ nguồn; không chứng minh độ phủ thời gian vật lý tuyệt đối.

## Đặc trưng được hiện thực

Mỗi lượt chạy còn thực hiện bộ kiểm **giả lập có nhãn SYNTHETIC_ONLY**: Spark so với công thức Python độc lập, lịch sử toàn0và thay nhãn/tương lai. Kết quả được tính trong lượt chạy và hiển thị tại `synthetic_feature_checks.csv`, không phải chỉ số dự báo London.

|Nhóm|Định nghĩa|
|---|---|
|Lag|y(t−1),y(t−2),y(t−48),y(t−336)|
|Rolling|Mean và std dân số(ddof0) trên6/48/336giá trị trước t|
|Zero fraction|Tỷ lệ số0trong48giá trị quá khứ|
|Scale|s=max(mean48,10⁻⁴kWh); thêm log1p(s)|
|Lịch|Sin/cos slot nửa giờ, thứ trong tuần; cờ cuối tuần theo label tọa độ|

Mọi rolling kết thúc ở t−1. Std dân số phải khớp công thức tham chiếu; scale của lịch sử toàn0vẫn hữu hạn. Feature calendar chưa được diễn giải thành giờ địa phương khi clock chưa chốt.

Đây là **pool đặc trưng**, không tự đưa tất cả cho mọi mô hình. Với ablation MLP: A/B chỉ nhận lịch sử48và lịch chung; C thêm logscale; D mở lịch sử336với cùng lịch/logscale. Không đưa raw rolling/scale vào A/B hoặc rolling336vào cấu hình48rồi gọi là ablation tách biệt.

Scaler được học phải fit trên **mẫu TRAIN thực tế đã khóa sau pilot NB05**, không fit trên toàn nguồn hoặc validation/test. NB04 tính scale nhân quả từng cửa sổ, chưa học scaler toàn cục. Việc này giữ đúng thứ tự vì ngân sách/lấy mẫu TRAIN chưa được chốt.

## Phương pháp Big Data

Spark đọc Parquet với column projection. AUDIT_ONLY sắp theo công tơ/thời gian, dùng Window/lag, lưu checkpoint Parquet gọn để không lặp sắp xếp; broadcast12khoảng split để tổng hợp. Pandas chỉ đọc CSV tổng hợp. Không tạo ma trận167M×336trong RAM.

BUILD, sau khi được phép, lưu feature/index Parquet theo bucket công tơ, tham chiếu Silver bất biến để data loader khôi phục lịch sử theo batch. Mỗi target có `history_position`; không lặp lại336giá trị vào mỗi dòng. Khóa chung và từng split có hash logic theo bucket/sort/canonical JSON; không phụ thuộc tên file Parquet. Model/phép lấy mẫu ở các bước sau phải tham chiếu đúng manifest này.

**Sửa lỗi dung lượng BUILD ngày05/11:** kiểm toán hẹp xong sẽ dừng Spark và xóa riêng checkpoint/thư mục tạm của chính lượt này. BUILD xử lý tuần tự64bucket công tơ; mỗi bucket chạy một tiến trình Python/JVM riêng. Lọc cả lịch sử công tơ trước Window, không cắt thời gian hoặc lấy mẫu. Chỉ repartition/sort trong bucket nhỏ; ParquetZSTD nén lossless, giữfloat64. Mỗi bucket hoàn tất, tiến trình thoát và thư mục spill riêng được giải phóng; file nguồn luôn read-only.

PyArrow kiểm độc lập giá trị hữu hạn, khóa duy nhất có thứ tự, số dòng bucket và tính hash khóa cho toàn nguồn/12split trong một lượt quét bucket. Không repartition lại158Mkhóa cho mỗi split. `build_progress.csv`, `disk_usage.csv`, log/runtime từng bucket và chiếu dung lượng dựa trên byte thực đo đều được lưu. Chiếu dung lượng là ước tính, không bảo đảm đủ đĩa; nếu không đủ, dừng sớm và giữ các chunk đã kiểm, không cắt mẫu hoặc hạ độ chính xác để ép PASS.

Chạy trong **phiên Kaggle mới** để không giữ các thư mục spill/DATA dở từ lượt lỗi cũ. Input chỉ DATA NB01; không dùng DATA dở của lượt thất bại. `_PIPELINE_SUCCESS.json` chỉ xuất khi đủ mọi bucket và các tổng/hash đã kiểm xong. Mỗi bucket đọc lại projectionSilver để đánh đổi IO lấy giới hạn đĩa/RAM; thời gian chạy có thể tăng. Đây là thay đổi cách thực thi/lưu trữ, không đổi giao thức khoa học.

## Output và trạng thái

AUDIT_ONLY tạo bảng tổng, bảng theo công tơ/split, số mất do warm-up/gap, ba biểu đồ, feature specification và NEXT_STAGE_CONTRACT. Không tạo DATA huấn luyện.

Trạng thái thành công của chế độ mặc định: **PASS_04_FEATURE_BUILD_REQUIRES_ACCEPTANCE**. BLOCKED_04 là lỗi kỹ thuật/toàn vẹn/cấu hình, không phải thiếu thư xác nhận timezone. Gửi ZIP để đối chiếu features/keys và giữ DATA thật cho pilot.

BUILD được phép mới tạo `_DATA/common_features`, FEATURE_DATA_MANIFEST, fingerprint khóa toàn cục/từng split và hash tệp. Kết quả BUILD vẫn cần đối chiếu trước huấn luyện.

Giữ Silver NB01. `_SCRATCH` là checkpoint kỹ thuật, không phải dữ liệu mô hình đã nghiệm thu. Tải EVIDENCE ZIP và notebook có output để lưu bằng chứng Git. Mọi biểu đồ dùng dữ liệu đúng lượt chạy; không chèn kết quả kỳ vọng như số liệu thực nghiệm.
'''),code('''import importlib.util,subprocess,sys
if importlib.util.find_spec('pyspark') is None:subprocess.check_call([sys.executable,'-m','pip','install','pyspark==4.0.4'])
for name in ['pandas','matplotlib','IPython','pyarrow']:
    if importlib.util.find_spec(name) is None:subprocess.check_call([sys.executable,'-m','pip','install',name])
print(sys.version)
'''),code('CONFIG = '+pprint.pformat(config,sort_dicts=False)+'\nPINS = '+pprint.pformat(pins,sort_dicts=False,width=110)+'\nPROTOCOL = '+pprint.pformat(protocol,sort_dicts=False,width=110)+'\nTIME_POLICY = '+pprint.pformat(policy,sort_dicts=False,width=110)+'\n')]
for name in ['time_data_audit.py','temporal_protocol.py','causal_features.py','bounded_feature_build.py','causal_features_results.py']:
    body=(B/name).read_text(encoding='utf-8');ast.parse(body);assert "'''" not in body
    cells.extend([md('## Mã nguồn '+name),code('from pathlib import Path\nWORKER_DIR=Path(CONFIG["output_root"])/"renewal04_workers"\nWORKER_DIR.mkdir(parents=True,exist_ok=True)\n'+"worker_source=r'''"+body+"'''\n"+f'(WORKER_DIR/{name!r}).write_text(worker_source,encoding="utf-8")\n')])
cells.append(code('''import json,os,sys,subprocess,hashlib,importlib
pointer=WORKER_DIR/'latest_result.json';pointer.unlink(missing_ok=True)
CONFIG['result_pointer_path']=str(pointer)
policy_path=WORKER_DIR/'time_policy.json'
policy_path.write_bytes((json.dumps(TIME_POLICY,ensure_ascii=False,indent=2)+'\\n').encode('utf-8'))
CONFIG['time_policy_path']=str(policy_path)
for name,value in [('config.json',CONFIG),('pins.json',PINS),('protocol.json',PROTOCOL)]:
    (WORKER_DIR/name).write_text(json.dumps(value,indent=2),encoding='utf-8')
for name in ['time_data_audit.py','temporal_protocol.py','causal_features.py','bounded_feature_build.py','causal_features_results.py']:
    print(name,hashlib.sha256((WORKER_DIR/name).read_bytes()).hexdigest())
env=os.environ.copy();env['PYSPARK_PYTHON']=sys.executable;env['PYSPARK_DRIVER_PYTHON']=sys.executable
process=subprocess.Popen([sys.executable,'-u',str(WORKER_DIR/'causal_features.py'),str(WORKER_DIR/'config.json'),str(WORKER_DIR/'pins.json'),str(WORKER_DIR/'protocol.json')],stdout=subprocess.PIPE,stderr=subprocess.STDOUT,text=True,env=env)
for line in process.stdout:print(line,end='')
rc=process.wait()
if not pointer.is_file():raise RuntimeError('NB04 chưa ghi kết quả; xem log. Không dùng output lượt cũ.')
RESULT=json.loads(pointer.read_text(encoding='utf-8'))
if str(WORKER_DIR) not in sys.path:sys.path.insert(0,str(WORKER_DIR))
import causal_features_results
importlib.reload(causal_features_results)
causal_features_results.show(RESULT['evidence_directory'])
from IPython.display import display,FileLink
display(FileLink(RESULT['evidence_zip']))
if rc:raise RuntimeError('NB04 BLOCKED: gửi ZIP/log; không thay pin hoặc bỏ kiểm tra để ép PASS.')
print('Gửi ZIP NB04 BUILD; giữ DATA mới cùng Silver NB01. Clock/endpoint vẫn chưa xác minh; bước sau là pilot loader và mô hình thật trên TRAIN.')
'''))
for i,c in enumerate(cells):
    c['id']=f'renewal04-{i:02d}'
    if c['cell_type']=='code':ast.parse(''.join(c['source']))
nb={'nbformat':4,'nbformat_minor':5,'metadata':{'kernelspec':{'display_name':'Python 3','language':'python','name':'python3'}},'cells':cells}
p=B/'04_causal_features_and_common_targets.ipynb';p.write_text(json.dumps(nb,ensure_ascii=False,indent=1)+'\n',encoding='utf-8');assert p.stat().st_size<1000000
print(p,p.stat().st_size,hashlib.sha256(p.read_bytes()).hexdigest())
