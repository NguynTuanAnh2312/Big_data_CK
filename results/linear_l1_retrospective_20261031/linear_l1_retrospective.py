"""Retrospective evaluation of three frozen full-TRAIN Linear L1 models."""

from pathlib import Path
import hashlib
import io
import json
import statistics
import sys
import zipfile

import numpy as np

from completion_common import canonical, csvout, dump, execute, sha
from linear_l1_aggregate import digest
from linear_l1_pilot import metrics, predict_numpy


def frozen_input(e):
    cfg, plan = e.config, e.plan
    base = Path(cfg["frozen_root"] or cfg["search_root"])
    expected = plan["accepted_freeze_payload_sha256_by_filename"]
    matching_zips = sorted((p for p in base.rglob("PIPELINE_06H_LINEAR_L1_FREEZE_*_EVIDENCE.zip") if sha(p) == plan["accepted_freeze_zip_sha256"]), key=str)
    extracted_candidates = sorted({p.parent for p in base.rglob("frozen_l1_models.json") if (p.parent / "MANIFEST.json").is_file()}, key=str)
    matching_dirs = sorted((p for p in extracted_candidates if digest((p / "MANIFEST.json").read_bytes()) == expected["MANIFEST.json"]), key=str)
    e.check("ACCEPTED_06H_SOURCE_FOUND", bool(matching_zips or matching_dirs), {"root": str(base), "top_level_inputs": sorted(p.name for p in base.iterdir())[:30] if base.is_dir() else [], "06h_zip_candidates": len(matching_zips), "06h_extracted_candidates": len(matching_dirs), "other_manifest_dirs": len(extracted_candidates) - len(matching_dirs)})
    if matching_zips:
        path, kind = matching_zips[0], "exact_zip"
        with zipfile.ZipFile(path) as z:
            e.check("FROZEN_ZIP_CRC", z.testzip() is None)
            names = z.namelist()
            e.check("FROZEN_ZIP_NAMES", len(names) == len(set(names)) and all(len(Path(n).parts) == 2 and ".." not in Path(n).parts for n in names))
            by_base = {Path(n).name: n for n in names}
            e.check("FROZEN_UNIQUE_FILES", len(by_base) == len(names) and set(by_base) == set(expected))
            data = {name: z.read(member) for name, member in by_base.items()}
    else:
        path, kind = matching_dirs[0], "accepted_extracted_payloads"
        e.check("EXTRACTED_PAYLOADS_PRESENT", all((path / name).is_file() for name in expected), str(path))
        data = {name: (path / name).read_bytes() for name in expected}
    for name, expected_hash in expected.items():
        e.check("EXACT_ACCEPTED_PAYLOAD_" + name, digest(data[name]) == expected_hash)
    manifest = json.loads(data["MANIFEST.json"])
    e.check("FROZEN_MANIFEST_COVERAGE", {r["path"] for r in manifest["files"]} == set(expected) - {"MANIFEST.json"})
    for rec in manifest["files"]:
        payload = data[rec["path"]]
        e.check("FROZEN_HASH_" + rec["path"], len(payload) == rec["bytes"] and digest(payload) == rec["sha256"])
    e.check("FROZEN_PLAN", json.loads(data["analysis_plan.json"]) == plan["freeze_plan"])
    for filename, source_hash in plan["freeze_plan"]["source_files"].items():
        e.check("FROZEN_SOURCE_" + filename, digest(data[filename]) == source_hash)
    summary = json.loads(data["summary.json"])
    frozen = json.loads(data["frozen_l1_models.json"])
    e.check("FROZEN_STATUS", summary["status"] == "PASS_PIPELINE_06H_LINEAR_L1_FREEZE" and frozen["status"] == "FROZEN_LINEAR_L1_FULL_THREE_SEEDS" and summary["retrospective_read"] is False and frozen["test_read_here"] is False)
    e.check("FROZEN_SEEDS", [r["seed"] for r in frozen["seeds"]] == [42, 142, 242] and frozen["fit_plan_sha256"] == plan["fit_plan_canonical_sha256"])
    models = {}
    for rec in frozen["seeds"]:
        payload = data[rec["model_file"]]
        e.check("MODEL_HASH_" + str(rec["seed"]), digest(payload) == rec["model_sha256"] == plan["frozen_model_sha256_by_seed"][str(rec["seed"])])
        with np.load(io.BytesIO(payload), allow_pickle=False) as a:
            model = {k: a[k].copy() for k in ["coef", "intercept", "mean", "scale"]}
        e.check("MODEL_SHAPE_" + str(rec["seed"]), model["coef"].shape == (62,) and model["mean"].shape == (62,) and model["scale"].shape == (62,) and np.isfinite(model["coef"]).all() and np.isfinite(model["mean"]).all() and np.isfinite(model["scale"]).all() and (model["scale"] > 0).all())
        models[rec["seed"]] = model
    dump(e.out / "frozen_input.json", {"source_kind": kind, "source_path": str(path), "accepted_zip_sha256": plan["accepted_freeze_zip_sha256"], "manifest_sha256": expected["MANIFEST.json"], "frozen_models": frozen})
    return models


def test_cache(e):
    cfg, pin = e.config, e.plan["retrospective_pin"]
    base = Path(cfg["test_cache_root"] or cfg["search_root"])
    candidates = [base] if (base / "COMPLETE.json").is_file() else sorted({p.parent for p in base.rglob("COMPLETE.json")}, key=str)
    valid = []
    for root in candidates:
        try:
            complete = json.loads((root / "COMPLETE.json").read_text(encoding="utf-8-sig"))
            if complete == pin["complete"] and all((root / r["file"]).is_file() and (root / r["file"]).stat().st_size == r["bytes"] for r in pin["arrays"]):
                valid.append(root)
        except (OSError, ValueError):
            pass
    e.check("TEST_CACHE_FOUND", len(valid) > 0, "Add actual 08A DATA/test_cache, not its EVIDENCE ZIP")
    root = valid[0]
    policy = json.loads((root / "evaluation_policy.json").read_text(encoding="utf-8-sig"))
    e.check("FROZEN_TEST_POLICY", canonical(policy) == pin["complete"]["policy_sha256"])
    arrays = {}
    for rec in pin["arrays"]:
        file = root / rec["file"]
        e.budget()
        e.check("TEST_HASH_" + rec["name"], sha(file) == rec["sha256"])
        arr = np.load(file, mmap_mode="r", allow_pickle=False)
        e.check("TEST_HEADER_" + rec["name"], list(arr.shape) == rec["shape"] and str(arr.dtype) == rec["dtype"])
        arrays[rec["name"]] = arr
    n = pin["rows"]
    keys = np.empty(n, dtype=[("rank", "<i4"), ("ts", "<i8")])
    keys["rank"], keys["ts"] = arrays["rank"], arrays["ts"]
    e.check("TEST_KEYS", digest(keys.tobytes()) == pin["key_sha256"] and len(np.unique(keys)) == n)
    e.check("TEST_TARGETS", np.isfinite(arrays["y"]).all() and (arrays["y"] >= 0).all())
    e.check("TEST_SPLIT", bool((arrays["ts"] > pin["after_exclusive_ns"]).all() and (arrays["ts"] <= pin["end_inclusive_ns"]).all()))
    e.check("HISTORY_FEATURE_PARITY", bool(np.allclose(arrays["hist"][:, -1], arrays["feat"][:, 0], atol=1e-4, rtol=1e-4) and np.allclose(arrays["hist"][:, -2], arrays["feat"][:, 1], atol=1e-4, rtol=1e-4)))
    dump(e.out / "resolved_inputs.json", {"test_cache": str(root), "rows": n, "key_sha256": pin["key_sha256"]})
    return arrays


def operation(e):
    models = frozen_input(e)
    arrays = test_cache(e)
    n = len(arrays["y"])
    persistence = metrics(arrays["y"], arrays["hist"][:, -1])
    reference = next(r for r in e.plan["reference_metrics"] if r["group"] == "Persistence")
    e.check("PERSISTENCE_REFERENCE", all(abs(persistence[k] - reference[k + "_mean"]) <= 1e-11 for k in ["MAE", "RMSE", "WAPE_percent", "bias"]))
    rows = []
    saved = {"rank": arrays["rank"], "timestamp_ns": arrays["ts"], "actual": arrays["y"]}
    for seed in [42, 142, 242]:
        e.budget()
        model = models[seed]
        stats = {"mean": model["mean"], "scale": model["scale"]}
        prediction = predict_numpy(model["coef"], float(model["intercept"]), arrays["hist"], arrays["feat"], stats, sample=e.budget)
        e.check("PREDICTION_FINITE_" + str(seed), np.isfinite(prediction).all() and (prediction >= 0).all())
        result = metrics(arrays["y"], prediction)
        rows.append({"seed": seed, "rows": n, **result, "MAE_skill_vs_Persistence_percent": 100 * (1 - result["MAE"] / persistence["MAE"])})
        saved["prediction_seed" + str(seed)] = prediction
        print("RETROSPECTIVE_LINEAR_L1", rows[-1], flush=True)
    np.savez_compressed(e.out / "retrospective_predictions.npz", **saved)
    csvout(e.out / "retrospective_metrics.csv", rows)
    aggregate = {"group": "LinearL1_full_10M", "runs": 3, "rows": n}
    for field in ["MAE", "RMSE", "WAPE_percent", "bias", "MAE_skill_vs_Persistence_percent"]:
        values = [r[field] for r in rows]
        aggregate[field + "_mean"] = statistics.mean(values)
        aggregate[field + "_sample_sd"] = statistics.stdev(values)
    csvout(e.out / "retrospective_summary.csv", [aggregate])
    context = [{"origin": "carried_accepted_08B_reference", **r} for r in e.plan["reference_metrics"]]
    context.append({"origin": "new_08E_retrospective_inference", "group": "LinearL1_full_10M", "runs": 3, "n": n, **{field + suffix: aggregate[field + suffix] for field in ["MAE", "RMSE", "WAPE_percent", "bias"] for suffix in ["_mean", "_sample_sd"]}})
    csvout(e.out / "comparison_context.csv", context)
    e.summary.update(status="PASS_PIPELINE_08E_LINEAR_L1_RETROSPECTIVE", retrospective_read=True, historically_exposed_test=True, source_clock_verified=False, model_selection_after_test=False, rows=n, seeds=[42, 142, 242], retrospective_summary=aggregate, persistence_replayed=persistence, new_main_results_accepted=False)


if __name__ == "__main__":
    result = execute("PIPELINE_08E_LINEAR_L1_RETROSPECTIVE", json.loads(Path(sys.argv[1]).read_text()), json.loads(Path(sys.argv[2]).read_text()), operation)
    sys.exit(0 if result["status"].startswith("PASS_") else 2)
