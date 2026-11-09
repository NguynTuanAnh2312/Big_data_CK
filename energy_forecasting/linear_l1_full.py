"""Fixed full-TRAIN Linear L1 fit, one seed per CPU run."""

from pathlib import Path
import hashlib
import json
import sys
import time

import numpy as np

from completion_common import csvout, dump, execute, verified_cache
from linear_l1_pilot import features, metrics, predict_numpy, train_statistics


def train_one_epoch(model, optimizer, arrays, stats, seed, epoch, batch_rows, sample):
    import torch

    n = len(arrays["y"])
    order = np.random.default_rng(seed + epoch).permutation(n)
    seen = 0
    online_loss_sum = 0.0
    begin = time.perf_counter()
    for lo in range(0, n, batch_rows):
        sample("train_batch")
        ix = order[lo : lo + batch_rows]
        x = ((features(arrays["hist"][ix], arrays["feat"][ix]) - stats["mean"]) / stats["scale"]).astype(np.float32)
        y = np.asarray(arrays["y"][ix], dtype=np.float32)
        optimizer.zero_grad(set_to_none=True)
        raw_prediction = model(torch.from_numpy(x)).squeeze(1)
        loss = torch.abs(raw_prediction - torch.from_numpy(y)).mean()
        loss.backward()
        optimizer.step()
        online_loss_sum += float(loss.detach()) * len(ix)
        seen += len(ix)
    return seen, online_loss_sum / seen, time.perf_counter() - begin


def operation(e):
    import psutil
    import torch

    cfg, plan = e.config, e.plan
    hp = plan["full_configuration"]
    seed = int(cfg["seed"])
    e.check("LOCKED_FULL_CONFIG", seed in hp["seeds"] and cfg["threads"] == 4 and cfg["batch_rows"] == 8192 and hp["learning_rate"] == 0.01 and hp["max_epochs"] == 30 and hp["patience"] == 5)
    e.check("CPU_ONLY", not torch.cuda.is_available(), "Disable accelerator for this CPU notebook")
    torch.set_num_threads(4)
    torch.manual_seed(seed)
    torch.use_deterministic_algorithms(True)
    e.summary.update(training_performed=True, full_gradient_training=True, seed=seed, retrospective_read=False, pilot_only=False, selection_cohort="development_validation_683726")

    names = ["hist", "feat", "y", "rank", "ts", "val_hist", "val_feat", "val_y", "val_rank", "val_ts"]
    a = verified_cache(e, cfg.get("cache_root", ""), cfg["search_root"], plan["cache_pin"], names)
    n, nv = len(a["y"]), len(a["val_y"])
    e.check("COHORT_SIZES", n == 10_000_000 and nv == 683_726)
    keys = np.empty(nv, dtype=[("rank", "<i4"), ("ts", "<i8")])
    keys["rank"], keys["ts"] = a["val_rank"], a["val_ts"]
    e.check("VALIDATION_KEYS", hashlib.sha256(keys.tobytes()).hexdigest() == plan["validation_key_sha256"])
    e.check("TARGETS", np.isfinite(a["y"]).all() and (a["y"] >= 0).all() and np.isfinite(a["val_y"]).all() and (a["val_y"] >= 0).all())
    e.check("SPLITS", bool((a["ts"] <= plan["train_end_ns"]).all() and (a["val_ts"] > plan["train_end_ns"]).all() and (a["val_ts"] <= plan["validation_end_ns"]).all()))

    process = psutil.Process()
    resource = []

    def sample(phase):
        e.budget()
        resource.append({"elapsed_seconds": time.perf_counter() - e.started, "phase": phase, "process_rss_bytes": process.memory_info().rss})

    start = time.perf_counter()
    stats = train_statistics(a["hist"], a["feat"], sample=lambda: sample("TRAIN_scaler_scan"))
    scaler_seconds = time.perf_counter() - start
    e.check("FULL_TRAIN_SCALER_ROWS", stats["rows"] == n and np.isfinite(stats["mean"]).all() and np.isfinite(stats["scale"]).all() and (stats["scale"] > 0).all())
    np.savez_compressed(e.out / "train_feature_scaler.npz", **stats)

    model = torch.nn.Linear(62, 1)
    torch.nn.init.zeros_(model.weight)
    torch.nn.init.zeros_(model.bias)
    opt = torch.optim.AdamW(model.parameters(), lr=hp["learning_rate"], weight_decay=0.0)
    logs = []
    best_mae = float("inf")
    best_epoch = 0
    best_metrics = None
    stopped_reason = "max_epochs"
    no_improvement = 0
    total_train_seconds = 0.0
    total_eval_seconds = 0.0

    for epoch in range(1, hp["max_epochs"] + 1):
        sample("epoch_start")
        seen, online_training_loss, train_seconds = train_one_epoch(model, opt, a, stats, seed, epoch, cfg["batch_rows"], sample)
        total_train_seconds += train_seconds
        e.check("EPOCH_ROWS_" + str(epoch), seen == n)

        coef = model.weight.detach().numpy()[0].copy()
        intercept = float(model.bias.detach().numpy()[0])
        begin = time.perf_counter()
        pred = predict_numpy(coef, intercept, a["val_hist"], a["val_feat"], stats, sample=lambda: sample("validation_batch"))
        m = metrics(a["val_y"], pred)
        eval_seconds = time.perf_counter() - begin
        total_eval_seconds += eval_seconds
        e.check("FINITE_EPOCH_" + str(epoch), np.isfinite(coef).all() and all(np.isfinite(m[k]) for k in ["MAE", "RMSE", "WAPE_percent", "bias"]))
        row = {"seed": seed, "epoch": epoch, "gradient_rows_this_epoch": seen, "online_training_raw_L1_mean": online_training_loss, "validation_MAE": m["MAE"], "validation_RMSE": m["RMSE"], "validation_WAPE_percent": m["WAPE_percent"], "validation_bias": m["bias"], "training_seconds": train_seconds, "validation_seconds": eval_seconds, "gradient_rows_per_second": seen / train_seconds}
        logs.append(row)
        csvout(e.out / "epochs.csv", logs)
        print("FULL_LINEAR_L1", row, flush=True)
        if m["MAE"] < best_mae:
            best_mae, best_epoch, best_metrics, no_improvement = m["MAE"], epoch, m, 0
            np.savez_compressed(e.out / "best_model.npz", coef=coef, intercept=np.asarray(intercept), mean=stats["mean"], scale=stats["scale"])
            np.savez_compressed(e.out / "best_validation_predictions.npz", rank=a["val_rank"], timestamp_ns=a["val_ts"], actual=a["val_y"], prediction=pred)
        else:
            no_improvement += 1
        dump(e.out / "fit_progress.json", {"seed": seed, "completed_epochs": epoch, "best_epoch": best_epoch, "best_validation_metrics": best_metrics, "no_improvement_epochs": no_improvement})
        if no_improvement >= hp["patience"]:
            stopped_reason = "early_stopping"
            break

    e.check("BEST_MODEL_SAVED", best_epoch > 0 and (e.out / "best_model.npz").is_file())
    with np.load(e.out / "best_model.npz", allow_pickle=False) as fitted:
        replay = predict_numpy(fitted["coef"], float(fitted["intercept"]), a["val_hist"], a["val_feat"], stats, sample=lambda: sample("best_replay"))
    replay_metrics = metrics(a["val_y"], replay)
    e.check("BEST_VALIDATION_REPLAY", all(abs(replay_metrics[k] - best_metrics[k]) <= 1e-12 for k in replay_metrics))
    csvout(e.out / "resource_samples.csv", resource)
    dump(e.out / "cost_scope.json", {"scaler_scan_seconds": scaler_seconds, "total_training_seconds": total_train_seconds, "total_validation_seconds": total_eval_seconds, "sampled_process_rss_max_bytes": max(r["process_rss_bytes"] for r in resource), "rss_samples": len(resource), "timing_scope": "TRAIN scaler scan, per epoch full TRAIN gradients, per epoch full validation; input hash preflight and import outside these phase timings", "rss_scope": "Process RSS at recorded batch boundaries, not continuous peak or system RAM"})
    dump(e.out / "model_contract.json", {"seed": seed, "features": "48 chronological history values plus 14 cached features, 62 total", "scaler": "population mean/std from all 10M TRAIN rows; constant columns scale 1", "objective": "AdamW weight_decay 0, raw kWh L1, unclipped training output", "evaluation": "clip negative predictions to zero; select epoch by full validation MAE", "best_epoch": best_epoch, "best_validation_metrics": best_metrics, "validation_key_sha256": plan["validation_key_sha256"], "retrospective_read": False, "exact_LAD_solution": False})
    e.summary.update(best_epoch=best_epoch, completed_epochs=len(logs), stopped_reason=stopped_reason, best_validation_metrics=best_metrics, gradient_rows_per_epoch=n, gradient_rows_total=n * len(logs), validation_rows=nv, scaler_rows=n, full_seed_ensemble_complete=False, sampled_process_rss_max_bytes=max(r["process_rss_bytes"] for r in resource))


if __name__ == "__main__":
    result = execute("PIPELINE_06G_LINEAR_L1_FULL", json.loads(Path(sys.argv[1]).read_text()), json.loads(Path(sys.argv[2]).read_text()), operation)
    sys.exit(0 if result["status"].startswith("PASS_") else 2)
