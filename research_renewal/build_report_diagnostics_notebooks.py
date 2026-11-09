"""Build native NB12--16 and a small immutable evidence/checkpoint input pack."""
from pathlib import Path
import ast
import hashlib
import json
import textwrap
import zipfile

ROOT=Path(__file__).resolve().parent
RESULTS=ROOT/'results'
ARCHIVE=ROOT/'RENEWAL_12_16_ANALYSIS_INPUTS.zip'


def sha(data):
    return hashlib.sha256(data).hexdigest()


def serialized(value):
    return json.dumps(value,ensure_ascii=False,indent=2,allow_nan=False).encode('utf-8')


def package():
    payload={}
    origins=[]
    groups={
        'source':('01_source_20261104',['row_ledger.json','source_manifest.json','summary.json','data_files.json']),
        'features':('04_features_20261105',['summary.json','coordinate_readiness_by_split.csv','coordinate_readiness_by_meter_split.csv','common_keys_by_split.csv','output_data_files.json']),
        'systems':('06_systems_20261104',['raw_trials.csv','timing_summary.csv','storage_and_preparation.csv','workload_contract.json','hardware.json','session_core1.json','session_core2.json','session_core4.json','interpretation_limits.json']),
        'test':('10_final_test_20261107',['test_metrics.csv','test_prediction_manifest.json','test_meter_mae.csv','test_errors_by_observed_load.csv']),
        'development':('08_development_20261106',['candidate_selection.json'])}
    for alias,(directory,names) in groups.items():
        for name in names:
            source=RESULTS/directory/name
            value=source.read_bytes()
            original=RESULTS/directory/'MANIFEST.json'
            if original.is_file():
                manifest=json.loads(original.read_text(encoding='utf-8-sig'))
                entries=manifest['files'] if isinstance(manifest,dict) else manifest
                match=[x for x in entries if x.get('path')==name or x.get('name')==name]
                if match:
                    assert match[0]['sha256']==sha(value),str(source)
            target=f'evidence/{alias}/{name}'
            payload[target]=value; origins.append({'pack_path':target,'source':source.relative_to(ROOT).as_posix(),'sha256':sha(value)})
    for family in ['LSTM','MLP','LightGBM','Attention']:
        directory=RESULTS/('09_your_model_20261107' if family=='Attention' else f'08_development_20261106/{family}_autumn')
        for name in ['stopping_curves.csv','model_freeze.json','search_contract.json']:
            value=(directory/name).read_bytes()
            original=json.loads((directory/'MANIFEST.json').read_text(encoding='utf-8-sig'))
            entries=original['files'] if isinstance(original,dict) else original
            match=[x for x in entries if x.get('path')==name or x.get('name')==name]
            if match:
                assert match[0]['sha256']==sha(value)
            target=f'evidence/training/{family}/{name}'
            payload[target]=value; origins.append({'pack_path':target,'source':(directory/name).relative_to(ROOT).as_posix(),'sha256':sha(value)})
    runtime=RESULTS/'10_final_test_20261107/code_config'
    original=json.loads((runtime/'10_resource_manifest.json').read_text(encoding='utf-8'))
    for rec in original['files']:
        if rec['path'].startswith('report_inputs/'):
            continue
        value=(runtime/rec['path']).read_bytes()
        assert sha(value)==rec['sha256'],rec['path']
        payload['runtime/'+rec['path']]=value
    payload['runtime/final_test.py']=(ROOT/'final_test.py').read_bytes()
    for source in sorted(ROOT.glob('report_diagnostics_*.py')):
        payload['analysis_source/'+source.name]=source.read_bytes()
    payload['SOURCE_MAP.json']=serialized(origins)
    manifest={'id':'RENEWAL_REPORT_DIAGNOSTICS_12_16','scope':'Frozen accepted evidence, model files and runtime. No raw London data or TEST arrays.',
              'files':[{'path':name,'bytes':len(data),'sha256':sha(data)} for name,data in sorted(payload.items())]}
    data=serialized(manifest); payload['ANALYSIS_MANIFEST.json']=data
    with zipfile.ZipFile(ARCHIVE,'w',zipfile.ZIP_DEFLATED) as z:
        for name,value in sorted(payload.items()):
            z.writestr('analysis_inputs/'+name,value)
    return sha(data)


DEFINITIONS={
12:dict(file='12_pipeline_and_big_data.ipynb',module='pipeline',fn='pipeline_analysis',title='Pipeline dữ liệu và bằng chứng Big Data',
 intro='Đọc số liệu đã đo ở NB01/NB04/NB06, dựng bảng và hình cho **1.4.2 và 1.5.2**. Không chạy Spark lại, không huấn luyện. Chạy trên máy cá nhân hoặc Kaggle CPU.',
 inputs='Chỉ cần gói `RENEWAL_12_16_ANALYSIS_INPUTS.zip`. Không cần Silver, Gold hoặc dữ liệu dự báo.',
 method='Đối soát RAW → Silver và Silver → Gold. Dùng các khoảng autumn TRAIN/STOP/SELECT và final TEST không chồng lấn. Gold → TEST là lọc thời gian, không phải làm sạch. Tính lại trung bình, SD mẫu và trung vị từ 5 lượt đo. Speedup = T₁/Tₚ, hiệu suất = speedup/p. Dùng **số dòng thực** và đơn vị thập phân GB/MB.',
 markers=[('r =','Đối soát bảo toàn số dòng và nguyên nhân thiếu lịch sử','Bảng nguyên nhân loại cửa sổ, độ phủ từng khoảng và từng công tơ; hình phân rã 9,03 triệu dòng và mức tập trung khoảng trống theo công tơ.'),
 ('stages =','Luồng RAW → Silver → Gold → TEST','Bảng và hình luồng từng bước: CSV → loại lỗi → gộp trùng → Silver → thiếu lịch sử/khoảng trống → Gold → TEST. Phần đỏ là bị loại; TEST là tập con theo thời gian.'),
 ('silver_bytes =','Các phép xử lý, dung lượng và thời gian','Bảng pipeline; hình hai panel tách dung lượng các tầng và so sánh CSV–Parquet cùng dữ liệu.'),
 ('raw =','Tốc độ xử lý, số lõi và thông lượng','Tái tính các thống kê thời gian; hình speedup/hiệu suất theo trung vị 5 lượt (một lượt local[2] 50M là ngoại lai, bảng vẫn giữ cả trung bình) và thông lượng/thời gian kèm min–max.'),
 ('e.limits.extend','Phạm vi diễn giải','Giữ đúng Spark một máy, cache đã ấm và phạm vi thời gian từng phiên.')]),
13:dict(file='13_hybrid_model_analysis_cpu.ipynb',module='hybrid',fn='hybrid_analysis',title='Giải thích mô hình phối hợp trên TEST',
 intro='Phân tích **1.5.6** trên toàn bộ 27.697.598 khóa TEST đã chấm. Chỉ chạy lại tầng phối hợp 276 tham số trên CPU; không chạy lại ba mạng thành phần và không fit bất cứ tham số nào.',
 inputs='Gói phân tích chung + **NB10 DATA** chứa 4 thư mục tháng `predictions/{keys,target,predictions}.npy` và `PREDICTION_MANIFEST.json` + **NB04 DATA** chứa `common_features/`. ZIP EVIDENCE NB10 không chứa các mảng lớn nên không thay thế DATA. Không cần NB01.',
 method='Ghép chính xác `(meter_id, source_timestamp)` giữa Gold và các dự báo. Tính lại trọng số softmax, phối hợp có trọng số, hiệu chỉnh bị chặn và tác động clipping. Kiểm tra hàm tách thành phần với forward gốc và dự báo TEST đã lưu. Tương quan Pearson sai số có dấu và sai số tuyệt đối là mô tả. Nhóm tải thực tế là phân tích sau quan sát; nhóm mean48 quá khứ được báo cáo riêng. Mẫu hexbin chọn theo hash khóa; 3 công tơ minh họa chọn theo hash trong các công tơ đủ 144 điểm ở ngày đã định, không chọn theo sai số.',
 markers=[('import torch','Nạp mô hình đã chốt và thiết lập thống kê','Hiện số tham số, cohort và cấu hình CPU; chuẩn bị bộ cộng dồn giới hạn RAM.'),
 ('for record in manifest','Tái tạo tầng phối hợp và ghép khóa TEST','Tiến độ từng tháng. Bất kỳ lệch khóa, target hoặc dự báo vượt dung sai đều dừng và đóng ZIP lỗi.'),
 ("e.check('FULL_TEST_JOIN'",'Tương quan sai số và phân rã lợi ích','Bảng MAE/RMSE tái tính; bảng và hình tách lợi ích (cột additive_pct_of_LSTM_MAE cùng mẫu số MAE LSTM nên hai bước cộng đúng bằng tổng); tương quan sai số ba thành phần.'),
 ('for label, stats','Trọng số theo tải và giờ; độ lệch dự báo','Bảng và hình trọng số theo tải thực tế, mean48 quá khứ và giờ; hình bias theo tải.'),
 ("e.table('05_frozen_component",'Vai trò số hạng hiệu chỉnh','MAE khi giữ trọng số rồi thêm correction/clipping; thống kê và histogram correction. Đây không phải ablation huấn luyện lại.'),
 ('require(bool(traces)','Dự báo thực tế và hexbin','Ba chuỗi đủ 3 ngày (kèm MAE từng chuỗi) và hexbin mẫu hash cố định, trục cắt ở P99,5 kèm đường dự báo trung bình theo mức thực tế để thấy đỉnh tải bị dự báo thấp; CSV lưu dữ liệu đã vẽ.'),
 ('e.limits.extend','Phạm vi kết luận','Không cộng trực tiếp các tỷ lệ có mẫu số khác nhau; không coi trọng số là bằng chứng nhân quả.')]),
14:dict(file='14_meter_segment_errors_cpu.ipynb',module='segments',fn='segment_analysis',title='Sai số theo biểu giá và công tơ',
 intro='Bổ sung **1.5.6** với MAE/RMSE/bias theo Std/ToU, ngày thường/cuối tuần, CDF MAE và lợi ích theo thang tải từng công tơ. Chạy CPU, không huấn luyện.',
 inputs='Gói phân tích chung + **NB10 DATA** đầy đủ dự báo TEST + **NB01 DATA** chứa `silver/` và `DATA_MANIFEST.json`. Không cần NB04.',
 method='Quét Silver theo batch để lấy các biểu giá quan sát ở từng công tơ và mean tải TRAIN trước 01/09/2013. Công tơ đa biểu giá giữ nhóm Mixed; thiếu/khác giữ Unknown, không join nhân bản. CDF cho mỗi công tơ trọng số bằng nhau; MAE phân khúc mặc định micro theo dòng. Biểu đồ cải thiện hiển thị cả mean TEST (mô tả sau quan sát) và mean TRAIN.',
 markers=[('meta=meter_metadata','Đọc metadata biểu giá và tải TRAIN','Bảng mỗi công tơ: Std/ToU/Mixed/Unknown, số quan sát TRAIN và tải trung bình TRAIN.'),
 ('manifest=','Cộng dồn sai số TEST theo khóa đã lưu','Đọc từng tháng, kiểm tra hash và khóa, tính nhóm ngày thường/cuối tuần theo tọa độ thời gian nguồn.'),
 ('valid=','Đối chiếu MAE mỗi công tơ','Bảng số dòng, mean tải TEST/TRAIN, MAE ba phương pháp và cải thiện.'),
 ('rows=[]','Bảng sai số theo phân khúc','MAE/RMSE/bias theo biểu giá, ngày thường/cuối tuần và tổ hợp; thêm số công tơ và macro MAE.'),
 ('cdf=[]','CDF và mức cải thiện của từng công tơ','Hai hình, bảng CDF và số công tơ tốt hơn/xấu hơn/hòa. Giữ mọi kết quả bất lợi.'),
 ('e.limits.extend','Phạm vi kết luận','Phân biệt mô tả liên hệ với quan hệ nhân quả; không coi mean TEST là đặc trưng huấn luyện.')]),
15:dict(file='15_training_diagnostics_cpu.ipynb',module='training',fn='training_analysis',title='Chẩn đoán huấn luyện và đặc trưng LightGBM',
 intro='Dùng log và checkpoint **autumn thực sự được dùng trong TEST**, phục vụ **1.5.1**. Không fit lại mô hình. Chạy CPU trên máy cá nhân hoặc Kaggle.',
 inputs='Chỉ cần gói `RENEWAL_12_16_ANALYSIS_INPUTS.zip`, đã chứa log và mô hình được chọn. Không cần NB01/NB04/NB10 DATA.',
 method='Vẽ train L1 và validation-stop MAE theo epoch của LSTM/attention/MLP; validation MAE theo vòng LightGBM. Đánh dấu best step và budget cap bằng log. TRAIN loss của LightGBM không được lưu nên không tạo đường giả. Tên 354 đặc trưng ánh xạ đúng thứ tự 336 quan sát quá khứ + 18 đặc trưng. Gain là importance của mô hình, không phải bằng chứng nhân quả; các lag trùng thông tin có thể chia nhau gain.',
 markers=[('import lightgbm','Đường học và điểm dừng','Bảng best epoch/round, số bước đã chạy; hình bốn panel cho các mô hình được chọn.'),
 ('plan =','Top 20 feature importance và các lag tham chiếu','Kiểm tra checkpoint, số cột, số vòng; lưu toàn bộ 354 gain, bảng riêng lag1/48/336 cùng bản sao trong chuỗi, và gain gộp theo nhóm đặc trưng (cột trùng đã gộp).'),
 ('e.limits.extend','Phạm vi kết luận','Không suy luận chắc chắn hội tụ chỉ từ việc chạm hay không chạm budget cap.')]),
16:dict(file='16_cpu_inference_cost.ipynb',module='latency',fn='latency_analysis',title='Chi phí suy luận CPU trên cùng cửa sổ',
 intro='Đo **1.5.6** với batch 1.024, mẫu **100.352 cửa sổ** (98 batch đầy đủ), 3 batch làm nóng và 5 lần lặp. Chỉ suy luận trên CPU; không huấn luyện.',
 inputs='Gói phân tích chung + **NB01 DATA Silver** + **NB04 DATA common_features** + **NB10 DATA predictions**. CPU, nên dùng một phiên riêng không chạy tác vụ nặng khác. Cần không gian cho cache mẫu khoảng 152 MB; cache nằm ngoài ZIP EVIDENCE.',
 method='Chọn cửa sổ bằng hash khóa trên toàn TEST, không dùng target/sai số. Dựng lịch sử từ Silver bằng loader đã dùng. Đối chiếu hai đường suy luận trên cùng CPU, rồi kiểm tra riêng dự báo lưu theo đúng khóa và target. NB10 dùng Tesla T4 cho mô hình neural, nên mỗi mô hình/tháng có giới hạn chênh lệch tối đa 0,0001 kWh và trung bình tuyệt đối 0,00001 kWh. LightGBM chạy CPU ở cả hai lần và giữ dung sai cũ. Bảng vẫn đếm mọi dòng vượt dung sai cũ. Đo từ history/features đã ở RAM qua biến đổi đầu vào đến đầu ra. TOTAL trung bình đều/phối hợp bao gồm đủ ba expert LSTM, attention, LightGBM. ONLY dùng expert đã cache để đo chi phí tăng thêm. Thứ tự mô hình được hoán vị theo seed giữa các lượt. Lưu từng batch latency, median/P95, mean ± SD theo lượt, thông lượng và kích thước model.',
 markers=[('import torch','Dựng mẫu cửa sổ và nạp mô hình','Thống kê mẫu và thời gian chuẩn bị riêng; chạy suy luận kiểm tra trước đo.'),
 ('manifest=','Kiểm tra dự báo CPU với TEST đã lưu','Bảng 02a đối chiếu với hàm dự báo gốc trên cùng CPU. Bảng 02 ghi trung bình, P99, chênh lệch tối đa, số dòng vượt dung sai cũ và khóa có chênh lệch lớn nhất theo từng mô hình/tháng. Nếu vượt giới hạn mới, lưu bảng trước khi dừng. Hai phép kiểm nằm ngoài thời gian đo.'),
 ('raw=[]','Đo CPU theo lượt và theo batch','Mỗi lượt có output thời gian từng phương pháp; lưu toàn bộ mẫu đo và không bỏ ngoại lệ chậm.'),
 ('raw=pd.DataFrame','Bảng và hình đánh đổi chi phí','Mean/SD, độ trễ batch median/P95 và dự báo mỗi giây; tách TOTAL và ONLY rõ ràng. Bảng và hình đánh đổi MAE TEST – chi phí CPU, có tỷ lệ thời gian và mức giảm MAE so với LSTM và trung bình đều.'),
 ('e.limits.extend','Phạm vi phép đo','Đây là suy luận theo batch từ RAM, không phải SLA dịch vụ hoặc thời gian toàn pipeline.')])}


def october_pins():
    """Pins for the optional NB09v2 October DATA, taken from its accepted evidence (not typed by hand)."""
    v2=RESULTS/'09_v2_hybrid_20261107'
    manifest=json.loads((v2/'prediction_manifest.json').read_text(encoding='utf-8-sig'))
    plan=json.loads((v2/'code_config/09v2_plan.json').read_text(encoding='utf-8-sig'))
    import csv
    with (v2/'validation_metrics.csv').open(encoding='utf-8-sig') as f:
        reference={r['model']:float(r['MAE_kwh']) for r in csv.DictReader(f)}
    return {'key_sha256':manifest['key_sha256'],'rows':manifest['rows'],'models':manifest['models'],'files':manifest['files'],
            'expert_checkpoint_hashes':plan['expert_checkpoint_hashes'],'reference_MAE_kwh':reference,
            'gate_plan':{k:plan[k] for k in ['learning_rate','gate_batch_rows','gate_max_epochs','gate_patience','seed']}}


DEFINITIONS[18]=dict(file='16b_combiner_leakage_and_significance_cpu.ipynb',label='16b',source='rigor_analysis.py',fn='rigor_analysis',
 title='Sửa rò rỉ bộ kết hợp và kiểm định có phụ thuộc',
 intro='Trả lời câu hỏi: **mức giảm 0,66% MAE của tầng phối hợp so với trung bình đều có còn sau khi bỏ rò rỉ và dùng kiểm định đúng cấu trúc phụ thuộc không?** Ba chuyên gia giữ nguyên checkpoint đã chốt; chỉ học lại bộ kết hợp. Chạy hoàn toàn trên CPU (Kaggle CPU 4 lõi, ước tính 30–60 phút).',
 inputs='Gói `RENEWAL_12_16_ANALYSIS_INPUTS.zip` (giữ nguyên bản đã tải) + **NB10 DATA** (4 tháng `predictions/`) + **NB04 DATA** `common_features/` + **NB09v2 DATA** (thư mục `predictions/` của lượt `09_your_model_v2_hybrid`, 7.380.990 dự báo tháng 10). Nếu không còn NB09v2 DATA, đặt `require_october=False`: notebook vẫn chạy thiết kế B (rolling origin) và ghi rõ thiết kế A bị bỏ qua.',
 method='**Rò rỉ gốc:** tháng 9 vừa dùng dừng sớm chuyên gia, vừa học (1–21/9) và dừng (22–30/9) tầng phối hợp. **Thiết kế A:** học lại gate trên tháng 10 (ngày 1–24), bỏ 1 ngày, dừng trên 6 ngày cuối; chấm toàn bộ TEST. **Thiết kế B (rolling origin):** với mỗi tháng TEST từ 12/2013, học gate trên tháng liền trước theo cùng cách chia; chấm tháng đó. Siêu tham số gate sao chép NB09v2 (không tinh chỉnh); 5 seed đổi khởi tạo, thứ tự batch và mẫu con 2 triệu dòng. Thêm ablation học lại không có số hạng hiệu chỉnh. **Baseline kết hợp** học trên cùng dữ liệu hiệu chỉnh: trung vị, chuyên gia tốt nhất, trọng số nghịch đảo MAE, stacking L1 ràng buộc đơn hình; **oracle** từng bước làm cận trên. **Kiểm định:** Diebold–Mariano với hiệu chỉnh HLN trên chuỗi chênh lệch tổn thất trung bình theo mặt cắt từng nửa giờ, phương sai HAC Newey–West 48 và 336 lag; bootstrap hai chiều công tơ × khối tuần (2.000 lần) đặt cạnh bootstrap chỉ theo công tơ để thấy khoảng tin cậy cũ quá hẹp; Model Confidence Set (T_max, bootstrap khối 1 ngày). Thêm skill so với persistence/SN48, MAE đỉnh (≥ P90 từng công tơ) và MAE 17–20 giờ.',
 markers=[('import torch','Nạp TEST, ngữ cảnh và tái tạo dự báo đã lưu','Kiểm tra cùng checkpoint chuyên gia, ghép 9 cột ngữ cảnh từ NB04 cho 27,7 triệu khóa, tái tạo gate gốc và trung bình đều so với dự báo đã lưu.'),
 ('october = load_october','Nạp tháng 10 (V2) và vai trò dữ liệu','Kiểm hash NB09v2 DATA, đối chiếu MAE với bằng chứng NB09v2, bảng vai trò dữ liệu của từng thiết kế.'),
 ('fits = []','Học lại bộ kết hợp trên dữ liệu sạch','Log từng lần học gate (thiết kế, tháng hiệu chỉnh, seed, epoch tốt nhất), đường học, trọng số của các baseline kết hợp.'),
 ('evals = {}','Chấm điểm mọi phương án','Bảng MAE/RMSE/bias/WAPE, skill, MAE đỉnh và buổi tối, % công tơ tốt hơn trung bình đều, % khoảng cách tới oracle đã đóng; bảng từng seed và mean ± SD.'),
 ('significance = []','Kiểm định DM/HLN, bootstrap hai chiều và MCS','Bảng kiểm định cho mọi phương án so với trung bình đều và LSTM; bảng MCS; lợi ích theo ngày và theo tháng rolling origin. In một dòng kết quả chính.'),
 ('figures(','Hình cho báo cáo','Forest plot lợi ích kèm hai loại khoảng tin cậy và chấm từng seed; lợi ích theo ngày; rolling origin theo tháng; p-value MCS.'),
 ('e.limits.extend','Phạm vi kết luận','Tháng 10 sạch hơn tháng 9 nhưng không nguyên vẹn; TEST đã được quan sát; oracle không khả thi.')],
 extra={'require_october':True,'october_root':'','gate_seeds':[42,142,242,342,442],'fit_rows':2000000,'stop_rows':1000000,'gap_days':1,'stop_days':6,
        'stack_grid_step':0.02,'stack_sample_rows':1000000,'peak_quantile':0.9,'bootstrap_draws':2000,'week_block':2,'hac_lags':[48,336],
        'mcs_draws':2000,'mcs_block':48})


def build(number, spec, manifest_hash):
    if number==18 and 'october_predictions' not in spec['extra']:
        pins=october_pins(); gp=pins.pop('gate_plan')
        spec['extra'].update(october_predictions=pins,gate_hyperparameters={'learning_rate':gp['learning_rate'],'weight_decay':1e-5,
            'batch_rows':gp['gate_batch_rows'],'max_epochs':gp['gate_max_epochs'],'patience':gp['gate_patience']})
    cells=[]
    def add(kind,source):
        source=source.strip()+'\n'
        c={'cell_type':kind,'metadata':{},'id':f'r{number}-{len(cells):02d}','source':source.splitlines(True)}
        if kind=='code':
            ast.parse(source); c.update(outputs=[],execution_count=None)
        cells.append(c)
    add('markdown',f"# NB{spec.get('label', number)} — {spec['title']}\n\n{spec['intro']}\n\n## 1. Đầu vào và cách chạy\n\n{spec['inputs']}\n\n**Run All theo thứ tự từ trên xuống.** Mỗi mục xử lý có cell riêng và output bảng/hình ngay bên dưới. Cell khai báo hàm chỉ in chức năng đã nạp. Không có số liệu mô phỏng trong output notebook được giao. Các kết quả thực chỉ sinh khi chạy. Không cần gắn kết quả NB11 hoặc chạy NB12 trước NB13.\n\nGói chung dùng được ở dạng ZIP nguyên vẹn hoặc được Kaggle giải nén. Nếu có nhiều DATA trùng loại, điền đường dẫn đúng ở cell cấu hình; không sửa hash để ép chạy. Trên máy cá nhân, đặt ZIP cạnh notebook.\n\n## 2. Phương pháp và phạm vi\n\n{spec['method']}\n\nCác phân tích bổ sung được thiết kế sau khi đã quan sát TEST; không đổi mô hình hay biến TEST thành holdout độc lập mới. Giờ/ngày theo timestamp nguồn; timezone/DST và đầu/cuối khoảng đo vẫn là giới hạn ngữ nghĩa đã công bố.")
    add('markdown','## 3. Môi trường CPU\n\nCell này chỉ cài thư viện còn thiếu. Kaggle cần bật Internet nếu môi trường thiếu gói. Các phiên bản thực dùng được lưu vào bằng chứng. Không cần GPU hoặc Java/Spark để tái vẽ các số đo đã có.')
    packages={'numpy':'numpy','pandas':'pandas','matplotlib':'matplotlib','IPython':'ipython'}
    if number in [13,14,16]: packages['pyarrow']='pyarrow==20.0.0'
    if number in [13,16]: packages['torch']='torch'
    if number in [15,16]: packages['lightgbm']='lightgbm==4.6.0'
    if number==16: packages['threadpoolctl']='threadpoolctl==3.6.0'
    if number==18: packages.update(pyarrow='pyarrow==20.0.0',torch='torch')
    add('code',f"import importlib.util\nimport subprocess\nimport sys\nREQUIRED_PACKAGES = {packages!r}\nfor module, package in REQUIRED_PACKAGES.items():\n    if importlib.util.find_spec(module) is None:\n        subprocess.check_call([sys.executable, '-m', 'pip', 'install', '--disable-pip-version-check', package])\nprint('Môi trường sẵn sàng:', ', '.join(REQUIRED_PACKAGES))")
    add('markdown','## 4. Cấu hình đầu vào và output\n\nGiữ mặc định để tự tìm input Kaggle. Trên máy cá nhân có thể điền `resource_root` là thư mục chứa `ANALYSIS_MANIFEST.json` đã giải nén. `prediction_root` là thư mục NB10 DATA, không phải EVIDENCE. Cấu hình hiện đầy đủ để đối chiếu trước khi chạy.')
    extra={'batch_rows':131072,'seed':42,'cpu_threads':4}
    if number==13: extra.update(trace_start='2013-12-03',plot_sample_rows=200000)
    if number==16: extra.update(batch_rows=1024,sample_rows=100352,warmup_batches=3,repeats=5)
    extra.update(spec.get('extra',{}))
    config={'resource_manifest_sha256':manifest_hash,'resource_root':'','prediction_root':'','silver_root':'','feature_root':'',**extra}
    add('code',"from pathlib import Path\nimport json\nconfig = "+repr(config)+"\nconfig['input_root'] = '/kaggle/input' if Path('/kaggle/input').exists() else str(Path.cwd())\nconfig['output_root'] = '/kaggle/working' if Path('/kaggle/working').exists() else str(Path.cwd() / 'diagnostic_outputs')\nPath(config['output_root']).mkdir(parents=True, exist_ok=True)\nprint(json.dumps(config, ensure_ascii=False, indent=2))")
    common=(ROOT/'report_diagnostics_common.py').read_text(encoding='utf-8')
    add('markdown','## 5. Hàm đọc dữ liệu và lưu bằng chứng\n\nMã Python trực tiếp: kiểm hash, đọc batch/memmap, hiển thị bảng/hình và đóng ZIP. Không dùng base64. Có thể mở rộng cell để xem toàn bộ triển khai.')
    add('code',common+"\nprint('Đã nạp hàm đọc dữ liệu, kiểm tra, hiển thị và đóng gói bằng chứng.')")
    source=(ROOT/(spec.get('source') or 'report_diagnostics_'+spec['module']+'.py')).read_text(encoding='utf-8')
    tree=ast.parse(source); main=next(x for x in tree.body if isinstance(x,ast.FunctionDef) and x.name==spec['fn'])
    helpers=[x for x in tree.body if isinstance(x,ast.FunctionDef) and x!=main]
    # Module-level imports/constants (other than the shared common module) must travel with the helpers.
    preamble=[x for x in tree.body if isinstance(x,(ast.Import,ast.ImportFrom,ast.Assign))
              and not (isinstance(x,ast.ImportFrom) and x.module=='report_diagnostics_common')]
    if helpers:
        add('markdown','## 6. Hàm phân tích chuyên biệt\n\nCác hàm bên dưới thực hiện phép tính của notebook. Chưa đọc dữ liệu hoặc tạo kết quả ở bước khai báo này.')
        add('code','\n\n'.join(ast.get_source_segment(source,x) for x in preamble+helpers)+"\nprint('Đã nạp các hàm phân tích: "+', '.join(x.name for x in helpers)+".')")
    heading = 7 if helpers else 6
    add('markdown',f'## {heading}. Xác minh nguồn đã chốt\n\nOutput: đường dẫn dữ liệu tham chiếu và thư mục kết quả. Gói chung đã chứa nguồn các bảng, log và checkpoint; mỗi tệp phải khớp hash trước khi dùng.')
    add('code',f"e, resources = start_analysis('{spec.get('label', number)}', config)\ne.required_stages = {[x[1] for x in spec['markers']]!r}\nprint('Các mục cần chạy đủ:', len(e.required_stages))")
    starts=[]
    for prefix,title,description in spec['markers']:
        match=[i for i,node in enumerate(main.body) if ast.get_source_segment(source,node).startswith(prefix)]
        assert len(match)==1,(number,prefix,match)
        starts.append((match[0],title,description))
    assert [x[0] for x in starts]==sorted(x[0] for x in starts) and starts[0][0]==0
    for index,(lo,title,description) in enumerate(starts):
        stage=heading+1+index
        next_index=starts[index+1][0] if index+1<len(starts) else len(main.body)
        nodes=main.body[lo:next_index]
        body='\n\n'.join(textwrap.dedent(ast.get_source_segment(source,n)) for n in nodes)
        # get_source_segment retains indentation after the first line; ast.unparse gives reliable native code.
        body='\n\n'.join(ast.unparse(n) for n in nodes)
        add('markdown',f'## {stage}. {title}\n\n{description}')
        add('code',f"with analysis_stage(e, {title!r}):\n"+textwrap.indent(body,'    ')+"\nprint('Số kiểm tra đã ghi:', len(e.checks))")
    add('markdown',f'## {heading+1+len(starts)}. Kết quả, giới hạn và ZIP gửi lại\n\nOutput: danh sách bảng/hình, toàn bộ phạm vi diễn giải, trạng thái và liên kết tải ZIP. Chỉ dùng số liệu trong báo cáo sau khi các phép kiểm đạt. Giữ cả kết quả bất lợi. `PASS` xác nhận các phép kiểm của notebook, không tự chứng minh cơ chế nhân quả hoặc tính độc lập của TEST.')
    add('code',"display(pd.DataFrame({'limitations': e.limits}))\ndisplay(pd.DataFrame([{'file': p.name, 'bytes': p.stat().st_size} for p in sorted(e.out.iterdir()) if p.suffix in ['.csv', '.png']]))\nRESULT, EVIDENCE_ZIP = finish_evidence(e)")
    nb={'nbformat':4,'nbformat_minor':5,'metadata':{'kernelspec':{'display_name':'Python 3','language':'python','name':'python3'},'language_info':{'name':'python','version':'3.11'}},'cells':cells}
    path=ROOT/spec['file']; path.write_bytes(serialized(nb))
    assert path.stat().st_size<1_000_000
    print(path.name,path.stat().st_size,'bytes',sum(c['cell_type']=='code' for c in cells),'code cells')


if __name__=='__main__':
    import sys
    selected=[int(x) for x in sys.argv[1:]]
    if selected:
        # Rebuild only these notebooks against the ZIP already uploaded; never repackage it here.
        with zipfile.ZipFile(ARCHIVE) as z:
            manifest_hash=sha(z.read('analysis_inputs/ANALYSIS_MANIFEST.json'))
        for number in selected:
            build(number,DEFINITIONS[number],manifest_hash)
        raise SystemExit
    manifest_hash=package()
    for number,spec in DEFINITIONS.items():
        build(number,spec,manifest_hash)
    print('Input ZIP:',ARCHIVE,ARCHIVE.stat().st_size,'bytes')
