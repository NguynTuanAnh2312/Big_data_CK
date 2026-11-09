"""Audit and freeze three full-TRAIN Linear L1 seeds on development validation."""

from pathlib import Path
import hashlib
import io
import json
import shutil
import statistics
import sys
import zipfile

import numpy as np

from completion_common import csvout, dump, execute
from linear_l1_pilot import metrics


def digest(data):
    return hashlib.sha256(data).hexdigest()


def read_fit_pack(path, fit_plan):
    with zipfile.ZipFile(path) as z:
        if z.testzip() is not None:
            raise ValueError("Corrupt 06G ZIP CRC: " + str(path))
        names = z.namelist()
        if len(names) != len(set(names)) or any(len(Path(n).parts) != 2 or ".." in Path(n).parts for n in names):
            raise ValueError("Invalid 06G ZIP names")
        by_base = {Path(n).name: n for n in names}
        if len(by_base) != len(names):
            raise ValueError("Duplicate 06G ZIP basenames")
        manifest = json.loads(z.read(by_base["MANIFEST.json"]))
        entries = manifest["files"]
        if {r["path"] for r in entries} != set(by_base) - {"MANIFEST.json"}:
            raise ValueError("Incomplete 06G payload manifest")
        for record in entries:
            data = z.read(by_base[record["path"]])
            if len(data) != record["bytes"] or digest(data) != record["sha256"]:
                raise ValueError("06G payload mismatch: " + record["path"])
        if json.loads(z.read(by_base["analysis_plan.json"])) != fit_plan:
            raise ValueError("06G plan differs from locked source")
        for name, expected in fit_plan["source_files"].items():
            if digest(z.read(by_base[name])) != expected:
                raise ValueError("06G worker/source mismatch: " + name)
        summary = json.loads(z.read(by_base["summary.json"]))
        cfg = json.loads(z.read(by_base["config.json"]))
        if summary["status"] != "PASS_PIPELINE_06G_LINEAR_L1_FULL" or not summary["full_gradient_training"] or summary["retrospective_read"]:
            raise ValueError("06G is incomplete or retrospective data was read")
        if summary["seed"] != cfg["seed"] or summary["seed"] not in fit_plan["full_configuration"]["seeds"]:
            raise ValueError("06G seed mismatch")
        if cfg["batch_rows"] != 8192 or cfg["threads"] != 4:
            raise ValueError("06G configuration mismatch")
        if summary["gradient_rows_per_epoch"] != 10_000_000 or summary["gradient_rows_total"] != summary["completed_epochs"] * 10_000_000 or summary["scaler_rows"] != 10_000_000 or summary["validation_rows"] != 683_726:
            raise ValueError("06G row accounting mismatch")
        model_bytes = z.read(by_base["best_model.npz"])
        prediction_bytes = z.read(by_base["best_validation_predictions.npz"])
        with np.load(io.BytesIO(model_bytes), allow_pickle=False) as model:
            coef = model["coef"].copy()
            intercept = float(model["intercept"])
            mean = model["mean"].copy()
            scale = model["scale"].copy()
        with np.load(io.BytesIO(z.read(by_base["train_feature_scaler.npz"])), allow_pickle=False) as scaler:
            if int(scaler["rows"]) != 10_000_000 or not np.array_equal(mean, scaler["mean"]) or not np.array_equal(scale, scaler["scale"]):
                raise ValueError("06G model/scaler mismatch")
        if coef.shape != (62,) or mean.shape != (62,) or scale.shape != (62,) or not (np.isfinite(coef).all() and np.isfinite(mean).all() and np.isfinite(scale).all() and np.isfinite(intercept) and (scale > 0).all()):
            raise ValueError("06G invalid model parameters")
        with np.load(io.BytesIO(prediction_bytes), allow_pickle=False) as p:
            rank = p["rank"].copy()
            ts = p["timestamp_ns"].copy()
            actual = p["actual"].copy()
            prediction = p["prediction"].copy()
        keys = np.empty(len(rank), dtype=[("rank", "<i4"), ("ts", "<i8")])
        keys["rank"], keys["ts"] = rank, ts
        if len(actual) != 683_726 or digest(keys.tobytes()) != fit_plan["validation_key_sha256"] or not np.isfinite(prediction).all() or (prediction < 0).any():
            raise ValueError("06G validation identity or prediction mismatch")
        calculated = metrics(actual, prediction)
        if any(abs(calculated[k] - summary["best_validation_metrics"][k]) > 1e-11 for k in calculated):
            raise ValueError("06G stored metrics differ from saved predictions")
        epochs = z.read(by_base["epochs.csv"]).decode("utf-8-sig").splitlines()
        import csv
        logs = list(csv.DictReader(epochs))
        if len(logs) != summary["completed_epochs"] or int(logs[summary["best_epoch"] - 1]["epoch"]) != summary["best_epoch"]:
            raise ValueError("06G epoch record mismatch")
        if any(int(r["gradient_rows_this_epoch"]) != 10_000_000 or int(r["seed"]) != summary["seed"] for r in logs):
            raise ValueError("06G epoch did not cover full TRAIN")
        best_logged = min(float(r["validation_MAE"]) for r in logs)
        if abs(best_logged - calculated["MAE"]) > 1e-11:
            raise ValueError("06G best epoch was not selected by validation MAE")
        return {"seed": summary["seed"], "zip_path": str(path), "zip_sha256": digest(Path(path).read_bytes()), "model_bytes": model_bytes, "model_sha256": digest(model_bytes), "prediction_sha256": digest(prediction_bytes), "actual_sha256": digest(actual.tobytes()), "mean": mean, "scale": scale, "best_epoch": summary["best_epoch"], "completed_epochs": summary["completed_epochs"], "metrics": calculated}


def operation(e):
    cfg, plan = e.config, e.plan
    root = Path(cfg["source_root"] or cfg["search_root"])
    choices = sorted(root.rglob("PIPELINE_06G_LINEAR_L1_FULL_*_EVIDENCE.zip"), key=str)
    e.check("THREE_06G_ZIPS", len(choices) == 3, {"found": len(choices), "root": str(root)})
    runs = [read_fit_pack(p, plan["fit_plan"]) for p in choices]
    e.check("THREE_DISTINCT_SEEDS", sorted(r["seed"] for r in runs) == [42, 142, 242])
    runs.sort(key=lambda r: r["seed"])
    e.check("SAME_VALIDATION_ACTUALS", len({r["actual_sha256"] for r in runs}) == 1)
    ref = runs[0]
    e.check("EFFECTIVE_FLOAT32_SCALER_PARITY", all(np.array_equal(r["mean"].astype("float32"), ref["mean"].astype("float32")) and np.array_equal(r["scale"].astype("float32"), ref["scale"].astype("float32")) for r in runs))
    scaler_rows = []
    for r in runs:
        scaler_rows.append({"seed": r["seed"], "max_abs_mean_vs_seed42": float(np.max(np.abs(r["mean"] - ref["mean"]))), "max_abs_scale_vs_seed42": float(np.max(np.abs(r["scale"] - ref["scale"])))})
        (e.out / ("model_seed" + str(r["seed"]) + ".npz")).write_bytes(r["model_bytes"])
    csvout(e.out / "scaler_parity.csv", scaler_rows)
    individual = [{"seed": r["seed"], "best_epoch": r["best_epoch"], "completed_epochs": r["completed_epochs"], **r["metrics"]} for r in runs]
    csvout(e.out / "development_metrics.csv", individual)
    aggregate = {"model": "LinearL1_full_10M", "runs": 3, "rows": 683_726}
    for field in ["MAE", "RMSE", "WAPE_percent", "bias"]:
        vals = [r["metrics"][field] for r in runs]
        aggregate[field + "_mean"] = statistics.mean(vals)
        aggregate[field + "_sample_sd"] = statistics.stdev(vals)
    csvout(e.out / "development_summary.csv", [aggregate])
    frozen = {"status": "FROZEN_LINEAR_L1_FULL_THREE_SEEDS", "fit_plan_sha256": hashlib.sha256(json.dumps(plan["fit_plan"], ensure_ascii=False, sort_keys=True, separators=(",", ":")).encode()).hexdigest(), "validation_key_sha256": plan["fit_plan"]["validation_key_sha256"], "selection": "model per seed selected on development validation MAE before retrospective run", "seeds": [{"seed": r["seed"], "source_zip_sha256": r["zip_sha256"], "model_file": "model_seed" + str(r["seed"]) + ".npz", "model_sha256": r["model_sha256"], "validation_predictions_sha256": r["prediction_sha256"], "best_epoch": r["best_epoch"], "development_metrics": r["metrics"]} for r in runs], "historical_test_exposure": True, "test_read_here": False}
    dump(e.out / "frozen_l1_models.json", frozen)
    e.summary.update(status="PASS_PIPELINE_06H_LINEAR_L1_FREEZE", seeds=[42, 142, 242], validation_rows=683_726, development_summary=aggregate, retrospective_read=False, frozen_model_files=3, new_main_results_accepted=False)


if __name__ == "__main__":
    result = execute("PIPELINE_06H_LINEAR_L1_FREEZE", json.loads(Path(sys.argv[1]).read_text()), json.loads(Path(sys.argv[2]).read_text()), operation)
    sys.exit(0 if result["status"].startswith("PASS_") else 2)
