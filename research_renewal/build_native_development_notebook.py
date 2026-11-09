"""Readable NB08: native executable Python cells, external provenance JSON, same methods."""
from pathlib import Path
import ast,hashlib,json,pprint,zipfile
B=Path(__file__).resolve().parent
def read(p):return json.loads(p.read_text(encoding='utf-8'))
def dump(p,v):p.write_text(json.dumps(v,ensure_ascii=False,indent=2,allow_nan=False)+'\n',encoding='utf-8')
def sha(p):return hashlib.sha256(p.read_bytes()).hexdigest()

nbpath=B/'08_model_development.ipynb';prior=read(nbpath)
if any('worker_source=r' in ''.join(c['source']) for c in prior['cells']):
    backup=B/'design_history/08_model_development_embedded_workers_20261106.ipynb'
    if not backup.exists():backup.write_bytes(nbpath.read_bytes())
    values={};exec(''.join(prior['cells'][2]['source']),values)
    dump(B/'08_input_contract.json',values['PINS'])
pins=read(B/'08_input_contract.json');search=read(B/'development_search.json')
resource_files=['08_input_contract.json','development_search.json','time_data_audit.py','pilot_runtime.py','pilot_feature_reference.py','real_window_loader.py','study_window_loader.py','candidate_development.py','candidate_development_results.py']
resource_manifest={'id':'RENEWAL08_CODE_CONFIG_NATIVE_CELLS_20261106','files':[{'path':name,'bytes':(B/name).stat().st_size,'sha256':sha(B/name)} for name in resource_files],'scope':'Reviewed helper code and external JSON provenance; no London data or fitted model'}
dump(B/'08_resource_manifest.json',resource_manifest);manifest_sha=sha(B/'08_resource_manifest.json')
archive=B/'RENEWAL_08_CODE_CONFIG.zip'
with zipfile.ZipFile(archive,'w',zipfile.ZIP_DEFLATED) as z:
    for name in ['08_resource_manifest.json']+resource_files:z.write(B/name,'renewal08_resources/'+name)

def md(s):return {'cell_type':'markdown','metadata':{},'source':s.strip().splitlines(True)}
def code(s):
    s=s.strip()+'\n';ast.parse(s)
    return {'cell_type':'code','metadata':{},'execution_count':None,'outputs':[],'source':s.splitlines(True)}
source=(B/'candidate_development.py').read_text(encoding='utf-8');tree=ast.parse(source);functions={n.name:n for n in tree.body if isinstance(n,ast.FunctionDef)}
runtime=ast.parse((B/'pilot_runtime.py').read_text(encoding='utf-8'));model_factory=next(n for n in runtime.body if isinstance(n,ast.FunctionDef) and n.name=='make_kernel')
def definitions(names):
    # AST unparse expands compressed semicolon statements into ordinary Python lines.
    selected=[functions[name] for name in names];text='\n\n'.join(ast.unparse(n) for n in selected)
    assert ast.dump(ast.parse(text),include_attributes=False)==ast.dump(ast.Module(body=selected,type_ignores=[]),include_attributes=False)
    return text
config={'family':'LSTM','fold':'winter','input_root':'/kaggle/input','silver_root':'','feature_root':'','score_cache_root':'','output_root':'/kaggle/working','device':'cuda','train_rows':5000000,'stop_rows':1000000,'batch_rows':512,'seed':42,'cpu_threads':4,'eval_batch_rows':8192,'arrow_batch_rows':65536,'history_write_rows':2048,'parity_windows':1024,'minimum_free_gib':8,'wall_limit_seconds':32400,'git_commit':None}
cells=[md('''
# 08 — Đọc dữ liệu, huấn luyện và đánh giá mô hình dự báo điện năng

**Bài toán:** dự báo kWh của khoảng 30 phút tiếp theo cho từng công tơ từ lịch sử đã quan sát. **Mục báo cáo:** 1.3–1.5. Dữ liệu đã được làm sạch bằng Spark ở NB01 và tạo đặc trưng ở NB04; NB08 đọc các kết quả đó theo batch để huấn luyện, không làm lại ETL.

Notebook dùng các **cell Python thực thi trực tiếp**. Mã đọc/chuẩn hóa dữ liệu, kiến trúc, vòng huấn luyện và công thức đánh giá được trình bày theo thứ tự. Các helper đã kiểm và manifest dài nằm trong tệp `.py`/JSON riêng. `feature_files` là danh sách tệp Parquet để kiểm tra nguồn, không phải danh sách biến đầu vào mô hình.

## Chuẩn bị trên Kaggle

1. Import notebook này. Upload **RENEWAL_08_CODE_CONFIG.zip** thành một dataset mã nguồn/cấu hình rồi Add Input. Nếu Kaggle giải nén ZIP tự động, notebook vẫn nhận diện được. Gói này nhỏ, không chứa dữ liệu điện năng hoặc checkpoint.
2. Gắn cả **NB01 DATA Silver** và **NB04 DATA common_features** đã nghiệm thu. Có thể gắn thêm DATA NB07 chứa cache SELECT của fold tương ứng; thiếu cache thì tự dựng lại và kiểm hash.
3. LSTM/MLP dùng T4; LightGBM dùng CPU và có thể tắt accelerator. Bật Internet nếu cần cài thư viện thiếu. Restart kernel rồi Run All để có thứ tự cell rõ ràng.

Mỗi phiên chọn một `family` và một `fold`: LSTM / MLP / LightGBM × winter / summer / autumn, tổng chín phiên. Mỗi phiên thử hai cấu hình đã khóa. Mặc định LSTM/winter. Không cần chạy lại NB01–07. Có thể chạy hai tổ hợp khác nhau trên hai tài khoản.

## Thiết kế thực nghiệm giữ nguyên

Mỗi fold dùng **5 triệu TRAIN**, **1 triệu VALIDATION_STOP**, **toàn bộ VALIDATION_SELECT**. Mẫu TRAIN/STOP và khóa SELECT phải khớp NB07. STOP chỉ quyết định epoch/vòng dừng; SELECT dùng so sánh ứng viên. Chọn cấu hình sau khi đủ ba fold bằng trung bình micro-MAE ba fold với trọng số bằng nhau. Không dùng TEST ở notebook này.

| Fold | TRAIN kết thúc | STOP | SELECT |
|---|---|---|---|
| winter | 01/01/2013 | Tháng 01/2013 | Tháng 02/2013: 7.032.769 khóa |
| summer | 01/05/2013 | Tháng 05/2013 | Tháng 06/2013: 7.477.856 khóa |
| autumn | 01/09/2013 | Tháng 09/2013 | Tháng 10/2013: 7.380.990 khóa |

Khoảng nửa mở [start,end), TRAIN bắt đầu 01/11/2011. Lịch sử trước ranh giới và các quan sát quá khứ trong validation được phép làm đầu vào dự báo bước sau; nhãn validation không vào gradient hoặc scaler. London từng được khảo sát; clock/DST, đầu–cuối khoảng đo và độ trễ sẵn có vẫn là giới hạn của giả định lưới nhãn nguồn 30 phút.

| Mô hình | Cấu hình cố định và hai ứng viên |
|---|---|
| Residual LSTM | 48 bước, một tầng H64, 6 biến phụ, head 32; Adam LR 0.0003 / 0.001 |
| Residual MLP D | 336 lịch sử / causal scale + 336 mask bằng 1 + 6 biến phụ; 678→128→64→1; hai LR như LSTM |
| LightGBM L1 | 336 lịch sử gốc + 18 đặc trưng; 31 / 127 lá; LR 0.05, max_bin 255, min_data_in_leaf 50 |

Neural dự báo `last_known_kWh + residual`, tối ưu raw-kWh L1 không trọng số; không scale mục tiêu. Batch 512, gradient clip 1, cap 40 epoch, patience 6. LightGBM cap 2.000 vòng, patience 100; dừng bằng STOP MAE sau clipping tại 0. Seed 42; seed xác nhận và ablation thuộc NB09. MLP giữ mask toàn 1 từ prototype, chưa mang thông tin thiếu dữ liệu trong cohort đủ lịch sử. Không tự nhận thuật toán mới hoặc tái lập nguyên bản một bài báo.

Ngân sách đã thấy baseline NB07 nhưng chưa thấy kết quả các họ ứng viên trên London. Chi phí full 5 triệu của các họ này chưa được đo; cap không chứng minh hội tụ. Ghi mọi kết quả bất lợi và lượt lỗi.
'''),md('## 1. Thư viện và cấu hình'),code('''
import importlib.util
import importlib.metadata
import subprocess
import sys

for package in ["numpy", "pyarrow", "pandas", "matplotlib", "IPython", "psutil", "threadpoolctl"]:
    if importlib.util.find_spec(package) is None:
        subprocess.check_call([sys.executable, "-m", "pip", "install", package])
if importlib.util.find_spec("lightgbm") is None or importlib.metadata.version("lightgbm") != "4.6.0":
    subprocess.check_call([sys.executable, "-m", "pip", "install", "lightgbm==4.6.0"])
if importlib.util.find_spec("torch") is None:
    raise RuntimeError("Chọn môi trường Kaggle có Torch; neural cần Torch CUDA.")
'''),code('''
# Chỉ thay family và fold để chạy chín tổ hợp đã định.
# Điền các đường dẫn nếu có nhiều bản DATA giống nhau.
RESOURCE_ROOT = ""  # Tùy chọn: thư mục mã/config đã giải nén.
CONFIG = '''+pprint.pformat(config,sort_dicts=False,width=90)),md('''
## 2. Nạp manifest và helper từ tệp riêng

Danh sách 513 tệp nguồn và 257 Parquet đặc trưng nằm trong `08_input_contract.json`. Chỉ đọc manifest đã khóa và kiểm hash; không dán hàng nghìn dòng metadata vào cell. Gói mã hỗ trợ có thể xem trực tiếp như một thư mục `src/config` thông thường trên GitHub.
'''),code('''
from pathlib import Path
from datetime import datetime, timezone
import gc
import hashlib
import inspect
import json
import math
import os
import shutil
import time
import traceback
import zipfile

EXPECTED_RESOURCE_MANIFEST_SHA256 = "'''+manifest_sha+'''"

def file_sha256(path):
    digest = hashlib.sha256()
    with Path(path).open("rb") as stream:
        for block in iter(lambda: stream.read(8 * 1024**2), b""):
            digest.update(block)
    return digest.hexdigest()

if RESOURCE_ROOT:
    resource_root = Path(RESOURCE_ROOT)
else:
    expanded = [
        p.parent for p in Path(CONFIG["input_root"]).rglob("08_resource_manifest.json")
        if file_sha256(p) == EXPECTED_RESOURCE_MANIFEST_SHA256
    ]
    if len(expanded) == 1:
        resource_root = expanded[0]
    elif len(expanded) > 1:
        raise ValueError("Có nhiều bản mã giống nhau; đặt RESOURCE_ROOT rõ ràng.")
    else:
        archives = list(Path(CONFIG["input_root"]).rglob("RENEWAL_08_CODE_CONFIG.zip"))
        if len(archives) != 1:
            raise ValueError("Gắn dataset từ RENEWAL_08_CODE_CONFIG.zip hoặc đặt RESOURCE_ROOT.")
        resource_root = Path(CONFIG["output_root"]) / "renewal08_code_config"
        resource_root.mkdir(parents=True, exist_ok=True)
        with zipfile.ZipFile(archives[0]) as bundle:
            members = bundle.namelist()
            prefix = "renewal08_resources/"
            manifest = json.loads(bundle.read(prefix + "08_resource_manifest.json"))
            manifest_bytes = bundle.read(prefix + "08_resource_manifest.json")
            if hashlib.sha256(manifest_bytes).hexdigest() != EXPECTED_RESOURCE_MANIFEST_SHA256:
                raise ValueError("Sai phiên bản gói mã/cấu hình.")
            for name in ["08_resource_manifest.json"] + [r["path"] for r in manifest["files"]]:
                destination = (resource_root / name).resolve()
                if not destination.is_relative_to(resource_root.resolve()):
                    raise ValueError("Đường dẫn không hợp lệ trong ZIP.")
                destination.parent.mkdir(parents=True, exist_ok=True)
                destination.write_bytes(bundle.read(prefix + name))

if file_sha256(resource_root / "08_resource_manifest.json") != EXPECTED_RESOURCE_MANIFEST_SHA256:
    raise ValueError("Manifest mã/cấu hình không khớp bản đã cung cấp.")
resource_manifest = json.loads((resource_root / "08_resource_manifest.json").read_text(encoding="utf-8"))
for record in resource_manifest["files"]:
    path = (resource_root / record["path"]).resolve()
    if not path.is_relative_to(resource_root.resolve()) or file_sha256(path) != record["sha256"]:
        raise ValueError("Mã/config không khớp: " + record["path"])

sys.path.insert(0, str(resource_root))
from time_data_audit import check, dump, sha, rows_csv
from real_window_loader import inputs
from study_window_loader import phase_cache, open_cache, close_cache, release_owned
from pilot_runtime import Memory, hardware
from pilot_feature_reference import FEATURE_SPEC
from candidate_development_results import figures, show

PINS = json.loads((resource_root / "08_input_contract.json").read_text(encoding="utf-8"))
SEARCH = json.loads((resource_root / "development_search.json").read_text(encoding="utf-8"))
os.environ["CUBLAS_WORKSPACE_CONFIG"] = ":4096:8"

import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.dataset as ds
import torch
from threadpoolctl import threadpool_limits
from IPython.display import display, FileLink

display(pd.DataFrame([
    {"Nội dung": "Tệp nguồn được kiểm", "Giá trị": len(PINS["source01_pins"]["data_files"])},
    {"Nội dung": "Tệp Parquet đặc trưng", "Giá trị": len(PINS["feature_files"])},
    {"Nội dung": "Đặc trưng đã tạo ở NB04", "Giá trị": len(FEATURE_SPEC["columns"])},
    {"Nội dung": "Lịch sử chung", "Giá trị": "336 bước; LSTM dùng 48 bước cuối"},
]))
display(pd.DataFrame(PINS["study_intervals"]))
display(pd.DataFrame({"Đặc trưng NB04": FEATURE_SPEC["columns"]}))
'''),md('''
## 3. Khởi tạo phiên và cơ chế lưu kết quả

Các cell phân tích chạy trực tiếp trong kernel, không xuất mã chuỗi rồi gọi subprocess. Hàm `stage` chỉ ghi trạng thái, lưu chẩn đoán khi lỗi và ngăn chạy tiếp trên phiên đã lỗi. ZIP là artifact cuối cùng của phân tích.
'''),code(definitions(['canonical'])),code('''
run_id = "RENEWAL_08_" + CONFIG["family"] + "_" + CONFIG["fold"] + "_" + datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S_%fZ")
base = Path(CONFIG["output_root"])
base.mkdir(parents=True, exist_ok=True)
out = base / run_id
data = base / (run_id + "_DATA")
out.mkdir()
data.mkdir()
started = time.perf_counter()
deadline = started + CONFIG["wall_limit_seconds"]
RUN_BLOCKED = False
PACKAGED = False
CORE_FUNCTION_NAMES = [
    "canonical", "make_kernel", "kernel", "history_scaler", "neural_inputs",
    "neural_predict", "neural_stop", "fit_neural", "raw_design", "fit_trees",
    "score_cache", "evaluate",
]
dump(out / "config.json", CONFIG)
dump(out / "input_pins.json", PINS)
dump(out / "search_contract.json", SEARCH)

def save_evidence(summary):
    global PACKAGED, RESULT
    summary["elapsed_seconds_before_packaging"] = time.perf_counter() - started
    summary["source_layout"] = "NATIVE_NOTEBOOK_CELLS"
    dump(out / "summary.json", summary)
    snapshots = []
    source_errors = []
    for name in CORE_FUNCTION_NAMES:
        if name in globals():
            try:
                snapshots.append(inspect.getsource(globals()[name]))
            except (OSError, TypeError) as error:
                source_errors.append({"function": name, "error": str(error)})
    (out / "executed_core_functions.py").write_text("\\n\\n".join(snapshots), encoding="utf-8")
    dump(out / "source_capture.json", {
        "scope": "Sources of the known core functions actually defined in this kernel; imported helper files copied separately. Not full kernel history.",
        "captured": len(snapshots), "unavailable": source_errors,
    })
    for record in resource_manifest["files"]:
        destination = out / "code_config" / record["path"]
        destination.parent.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(resource_root / record["path"], destination)
    shutil.copyfile(resource_root / "08_resource_manifest.json", out / "code_config" / "08_resource_manifest.json")
    dump(out / "MANIFEST.json", {
        "files": [
            {"path": path.relative_to(out).as_posix(), "bytes": path.stat().st_size, "sha256": sha(path)}
            for path in sorted(out.rglob("*")) if path.is_file() and path.name != "MANIFEST.json"
        ], "self_excluded": True,
    })
    archive = base / (run_id + "_EVIDENCE.zip")
    with zipfile.ZipFile(archive, "w", zipfile.ZIP_DEFLATED) as bundle:
        for path in sorted(out.rglob("*")):
            if path.is_file():
                bundle.write(path, run_id + "/" + path.relative_to(out).as_posix())
    RESULT = {"evidence_directory": str(out), "evidence_zip": str(archive), "status": summary["status"]}
    dump(base / "renewal08_latest_result.json", RESULT)
    PACKAGED = True
    display(FileLink(str(archive)))
    return RESULT

def stage(name, operation):
    global RUN_BLOCKED
    if RUN_BLOCKED:
        raise RuntimeError("Phiên này đã lỗi; không chạy tiếp để tạo PASS. Xem ZIP chẩn đoán.")
    print("STAGE:", name)
    try:
        value = operation()
        dump(out / "current_stage.json", {"stage": name, "status": "PASS"})
        return value
    except Exception as error:
        RUN_BLOCKED = True
        (out / "traceback.txt").write_text(traceback.format_exc(), encoding="utf-8")
        active = out / "active_trial.json"
        if active.exists():
            trial = json.loads(active.read_text(encoding="utf-8"))
            if trial.get("status") == "RUNNING":
                trial.update({"status": "FAIL", "error": repr(error)})
                dump(out / "failed_trial.json", trial)
                ledger = out / "trial_ledger.json"
                previous = json.loads(ledger.read_text(encoding="utf-8")) if ledger.exists() else []
                dump(ledger, previous + [trial])
        save_evidence({"status": "BLOCKED_08", "stage": name, "family": CONFIG["family"], "fold": CONFIG["fold"], "error": repr(error), "test_metrics_computed": False})
        raise

def check_configuration():
    check(CONFIG["family"] in ["LSTM", "MLP", "LightGBM"], "Sai family")
    check(CONFIG["fold"] in ["winter", "summer", "autumn"], "Chỉ chạy fold development")
    check(CONFIG["device"] in ["cuda", "cpu"], "Thiết bị phải ghi rõ")
    check(canonical(SEARCH) == PINS["search_contract_sha256"], "Search contract không khớp")
    for key in ["train_rows", "stop_rows", "batch_rows", "seed"]:
        check(CONFIG[key] == SEARCH[key], "Ngân sách đã thay đổi: " + key)
    actual_device = "cpu" if CONFIG["family"] == "LightGBM" else "cuda:0" if CONFIG["device"] == "cuda" else "cpu"
    check(actual_device == "cpu" or torch.cuda.is_available(), "Bật T4 trước khi chạy neural")
    torch.set_num_threads(CONFIG["cpu_threads"])
    torch.use_deterministic_algorithms(True)
    return actual_device

thread_limits = threadpool_limits(limits=CONFIG["cpu_threads"])
device = stage("configuration", check_configuration)
environment = hardware()
environment.update({"device_used": device, "deterministic_algorithms": True, "CUBLAS_WORKSPACE_CONFIG": os.environ.get("CUBLAS_WORKSPACE_CONFIG")})
environment["libraries"]["pyarrow"] = importlib.metadata.version("pyarrow")
dump(out / "hardware.json", environment)
print("Thiết bị được dùng:", device)
'''),md('''
## 4. Đọc dữ liệu Parquet và xem mẫu TRAIN thật

Arrow chỉ chiếu các cột cần thiết và lọc khoảng TRAIN. Không dùng `pandas.read_csv` để nạp toàn bộ 167 triệu dòng vào RAM. Mẫu dưới đây chỉ minh họa hàng TRAIN, không đại diện phân phối toàn tập và không đọc SELECT để lựa chọn mô hình.
'''),code('''
tick = time.perf_counter()
source, feature = stage("verify_input_data", lambda: inputs(CONFIG, PINS, out))
dump(out / "input_verification_time.json", {"seconds": time.perf_counter() - tick})

train_interval = next(row for row in PINS["study_intervals"] if row["fold"] == CONFIG["fold"] and row["role"] == "TRAIN")
feature_dataset = ds.dataset(str(feature / "common_features"), format="parquet")
train_filter = (
    (ds.field("source_timestamp") >= pa.scalar(datetime.fromisoformat(train_interval["start"]), type=pa.timestamp("us")))
    & (ds.field("source_timestamp") < pa.scalar(datetime.fromisoformat(train_interval["end"]), type=pa.timestamp("us")))
)
columns = ["meter_id", "source_timestamp", "target_kwh"] + FEATURE_SPEC["columns"]
scanner = feature_dataset.scanner(columns=columns, filter=train_filter, batch_size=8)
first_batch = next((batch for batch in scanner.to_batches() if batch.num_rows), None)
check(first_batch is not None, "Không tìm được hàng TRAIN")
train_preview = first_batch.to_pandas()
display(train_preview)
train_preview.to_csv(out / "train_parquet_preview.csv", index=False)
print(feature_dataset.schema)
del scanner, first_batch, feature_dataset
gc.collect()
'''),md('''
## 5. Tạo cửa sổ TRAIN/STOP và kiểm tra đầu vào

Tái sử dụng loader đã nghiệm thu: lấy mẫu theo khóa, dựng lịch sử từ Silver theo nhóm công tơ, kiểm liên tục trên lưới nhãn, đối chiếu đặc trưng. `phase_cache` lưu theo memmap và báo từng nhóm; không nạp toàn bộ ma trận vào RAM. Khóa phải giống NB07.
'''),code('''
trainpath = stage("build_TRAIN_windows", lambda: phase_cache(source, feature, PINS, CONFIG, "TRAIN", out, data))
train = open_cache(trainpath)
stoppath = stage("build_STOP_windows", lambda: phase_cache(source, feature, PINS, CONFIG, "VALIDATION_STOP", out, data))
stop = open_cache(stoppath)

def check_sample_keys():
    accepted = PINS["accepted07"][CONFIG["fold"]]
    for role, path, field in [("TRAIN", trainpath, "train_sampling"), ("VALIDATION_STOP", stoppath, "stop_sampling")]:
        marker = json.loads((path / "CACHE_COMPLETE.json").read_text(encoding="utf-8"))
        check(marker["sample_key_sha256"] == accepted[field]["sample_key_sha256"], "Khác mẫu NB07: " + role)
    return True

stage("same_samples_as_NB07", check_sample_keys)
train_meters = set(np.unique(train["keys"] >> np.uint64(32)).tolist())
(out / "models").mkdir()
shutil.copyfile(trainpath / "keys.npy", out / "selected_train_keys.npy")
display(pd.DataFrame([
    {"Pha": role, "Mảng": name, "Shape": str(array.shape), "Dtype": str(array.dtype)}
    for role, arrays in [("TRAIN", train), ("VALIDATION_STOP", stop)]
    for name, array in arrays.items()
]))

import matplotlib.pyplot as plt
fig, axes = plt.subplots(2, 2, figsize=(12, 6))
for index, ax in enumerate(axes.flat):
    key = int(train["keys"][index])
    meter = "MAC" + str(key >> 32).zfill(6)
    stamp = np.datetime64(key & 0xffffffff, "s")
    ax.plot(np.arange(-336, 0), np.array(train["history"][index], copy=True), label="Observed history")
    ax.scatter([0], [float(train["target"][index])], color="red", label="TRAIN target")
    ax.set_title(meter + " — " + str(stamp), fontsize=9)
    ax.set_xlabel("Source half-hour steps relative to target")
    ax.set_ylabel("kWh")
axes[0, 0].legend(fontsize=7)
fig.suptitle("Four selected TRAIN windows: history excludes the target")
fig.tight_layout()
fig.savefig(out / "figure_00_train_history.png", dpi=140, bbox_inches="tight")
display(fig)
plt.close(fig)
'''),md('''
## 6. Chuẩn hóa đầu vào theo TRAIN

LSTM dùng mean/std trên 48 giá trị lịch sử của mẫu TRAIN. MLP dùng scale tính từ lịch sử riêng của từng cửa sổ, có sàn 1e-4; không fit trên STOP/SELECT. LightGBM dùng các biến gốc. Các hàm dưới đây là mã Python trực tiếp, giữ nguyên công thức đã kiểm.
'''),code(definitions(['history_scaler','neural_inputs'])),code('''
if CONFIG["family"] == "LSTM":
    scaler_preview = stage("TRAIN_scaler_preview", lambda: history_scaler(train, CONFIG["eval_batch_rows"]))
    display(pd.DataFrame([scaler_preview]))
elif CONFIG["family"] == "MLP":
    scale_column = FEATURE_SPEC["columns"].index("history_scale")
    display(pd.DataFrame({"causal_scale_first8_TRAIN": np.array(train["features"][:8, scale_column], copy=True)}))
else:
    print("LightGBM dùng lịch sử và đặc trưng gốc; không fit mean/std hoặc scale mục tiêu.")
'''),md('''
## 7. Định nghĩa kiến trúc và phép dự báo

Đầu ra neural là giá trị gần nhất đã biết cộng residual theo kWh gốc. MLP D giữ mask toàn 1 từ prototype. Đây là hai ứng viên triển khai trong dự án; kết quả tốt hơn baseline phải được thực nghiệm, không được mặc định.
'''),code(ast.unparse(model_factory)+'\n\n'+definitions(['kernel','neural_predict','neural_stop','raw_design'])),code('''
if CONFIG["family"] != "LightGBM":
    architecture = kernel(torch, CONFIG["family"])
    print(architecture)
    print("Parameters:", sum(parameter.numel() for parameter in architecture.parameters()))
    del architecture
else:
    print("LightGBM L1: 354 inputs; leaves", SEARCH["tree_num_leaves"])
'''),md('''
## 8. Vòng huấn luyện và dừng sớm

Neural: shuffle TRAIN → minibatch → forward → raw L1 → backward → gradient clip → Adam → STOP MAE → lưu checkpoint tốt nhất. LightGBM: nạp theo `Sequence`, giữ native binned Dataset trong RAM, dừng theo STOP MAE đã clip 0. Không đọc SELECT để đổi cấu hình trong vòng fit.

RSS lấy mẫu không phải đỉnh RAM toàn hệ thống; CPU/GPU và biểu diễn khác nhau nên thời gian là chi phí các triển khai này, không phải benchmark kiến trúc được kiểm soát tuyệt đối.
'''),code(definitions(['fit_neural','fit_trees'])),code('''
if CONFIG["family"] == "LightGBM":
    models = stage("fit_candidates", lambda: fit_trees(train, stop, CONFIG, SEARCH, out, deadline))
else:
    models = stage("fit_candidates", lambda: fit_neural(train, stop, CONFIG, SEARCH, out, device, deadline))
display(pd.DataFrame(models))
display(pd.read_csv(out / "stopping_curves.csv"))
'''),md('''
## 9. Khóa checkpoint rồi chuẩn bị tập đánh giá

Lưu hash model trước khi chấm SELECT. Giải phóng **chỉ cache TRAIN/STOP do phiên này tạo**; dữ liệu input giữ nguyên. Dùng lại SELECT của NB07 nếu có, hoặc dựng lại; cả 5 NPY phải khớp hash đã nghiệm thu. Dự toán đĩa: TRAIN+STOP khoảng 9,07 GB; SELECT tối đa khoảng 11,31 GB, cộng dự báo và dự phòng 8 GiB.
'''),code(definitions(['score_cache'])),code('''
dump(out / "model_freeze.json", {
    "models": models,
    "this_run_models_frozen_before_this_run_SELECT_scoring": True,
    "baseline_outcomes_already_observed": True,
    "scope": "Other fold/family outcomes may already be observed; fixed search contract unchanged.",
    "files": [{"path": path.relative_to(out).as_posix(), "bytes": path.stat().st_size, "sha256": sha(path)} for path in sorted((out / "models").iterdir())],
})
close_cache(train)
close_cache(stop)
stage("release_owned_TRAIN_cache", lambda: release_owned(trainpath, data))
stage("release_owned_STOP_cache", lambda: release_owned(stoppath, data))
dump(out / "scratch_release.json", {"TRAIN_cache_removed": not trainpath.exists(), "STOP_cache_removed": not stoppath.exists()})
stage("remaining_wall_budget", lambda: check(time.perf_counter() < deadline, "Wall budget reached before SELECT"))
path = stage("prepare_matched_SELECT", lambda: score_cache(source, feature, PINS, CONFIG, out, data))
score = open_cache(path)
display(pd.DataFrame([json.loads((out / "score_cache_verification.json").read_text(encoding="utf-8"))]))
'''),md('''
## 10. Dự báo và tính chỉ số trên cùng khóa

Với e = forecast - y: MAE = mean(abs(e)), RMSE = sqrt(mean(e²)), WAPE (%) = 100·sum(abs(e))/sum(y), bias = mean(e). Macro-MAE là trung bình MAE theo công tơ, mỗi công tơ một trọng số. Skill = 1-MAE/MAE(Persistence). Mẫu số bằng 0 được ghi không xác định.

Clip dự báo âm tại 0 và đếm số âm trước clip. Lưu float32 forecast, giữ target float64 gốc; metric cộng dồn bằng float64 từ đúng giá trị đã lưu. Không loại công tơ chưa có trong mẫu TRAIN hoặc hàng có lỗi lớn.
'''),code(definitions(['evaluate'])),code('''
metrics, pred = stage("evaluate_full_SELECT", lambda: evaluate(score, models, CONFIG, out, data, train_meters, device))
close_cache(score)

def check_baseline_replay():
    reference = PINS["accepted07"][CONFIG["fold"]]["baseline_metrics"][0]
    for column in ["micro_MAE_kwh", "RMSE_kwh", "WAPE_percent", "bias_kwh", "macro_meter_MAE_kwh"]:
        check(math.isclose(metrics[0][column], float(reference[column]), rel_tol=1e-10, abs_tol=1e-12), "Persistence khác NB07: " + column)
    return True

stage("Persistence_replay_NB07", check_baseline_replay)
dump(out / "baseline_replay.json", {"Persistence_matches07": True, "scope": "Same full key/target cache and five metrics"})
comparison = [{"source": "Accepted NB07", **row} for row in PINS["accepted07"][CONFIG["fold"]]["baseline_metrics"]] + [{"source": "This NB08 run", **row} for row in metrics[1:]]
rows_csv(out / "same_key_comparison.csv", comparison, list(comparison[0]))
dump(out / "comparison_provenance.json", {"baseline07_evidence_zip_sha256": PINS["accepted07"][CONFIG["fold"]].get("evidence_zip_sha256", "FIXTURE_ONLY"), "same5NPY_cache_bytes": True, "new_candidate_metrics_recomputed_this_run": True, "baseline_metrics_source": "Verified NB07 tables, not new NB08 fits"})
display(pd.DataFrame(metrics))
display(pd.DataFrame(comparison))
'''),md('''
## 11. Hình, bảng và lưu kết quả

Các hình gồm mẫu TRAIN thực, so sánh MAE/RMSE, đường học, phân bố lỗi công tơ và chi phí. Mọi CSV/PNG được giữ trong EVIDENCE; các mảng dự báo/cache lớn nằm riêng trong DATA.

PASS xác nhận **một họ × một fold**, chưa xác nhận mô hình tốt nhất hay toàn dự án final. Gửi ZIP từng phiên và giữ toàn bộ Output. Không thay kết quả bất lợi; không dùng TEST để chọn phương pháp. Khi đủ chín phiên mới tổng hợp cấu hình để sang NB09.
'''),code('''
stage("render_result_figures", lambda: figures(out))
summary = {
    "status": "PASS_08_ONE_FAMILY_ONE_FOLD",
    "family": CONFIG["family"], "fold": CONFIG["fold"],
    "completed_trials": len(models), "train_rows": CONFIG["train_rows"],
    "validation_select_rows": pred["rows"], "full_validation_select": True,
    "test_metrics_computed": False, "overall_method_selected": False,
    "data_directory": str(data), "score_cache": str(path),
    "source_semantics_verified": False,
    "next": "Complete 3 families x3 folds, then aggregate equal-fold MAE before09.",
}
dump(out / "summary.json", summary)
show(out)
RESULT = save_evidence(summary)
print("Giữ DATA/model và gửi ZIP:", RESULT["evidence_zip"])
''')]
for i,c in enumerate(cells):c['id']=f'renewal08-native-{i:02d}'
nb={'nbformat':4,'nbformat_minor':5,'metadata':{'kernelspec':{'display_name':'Python 3','language':'python','name':'python3'},'source_layout':'native_executable_cells','scientific_contract_unchanged':True},'cells':cells}
dump(nbpath,nb);assert nbpath.stat().st_size<1000000
assert not any('worker_source' in ''.join(c['source']) or 'subprocess.Popen' in ''.join(c['source']) for c in cells)
print(json.dumps({'notebook':str(nbpath),'notebook_bytes':nbpath.stat().st_size,'resource_zip':str(archive),'resource_zip_bytes':archive.stat().st_size,'native_cells':len(cells),'scientific_contract_unchanged':True}))

if __name__=='__main__':pass
