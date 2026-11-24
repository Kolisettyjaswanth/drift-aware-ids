"""Run the bounded BENIGN-only SVM experiment and reuse measured supervised results."""
from datetime import datetime, timezone
import json
from pathlib import Path
from tempfile import mkdtemp
from time import perf_counter

import numpy as np
import pandas as pd
import sklearn
from sklearn.impute import SimpleImputer
from sklearn.metrics import average_precision_score, roc_auc_score
from sklearn.pipeline import Pipeline
from sklearn.preprocessing import StandardScaler
from sklearn.svm import OneClassSVM

from src.training.compare_models import OUTPUT, SEED, class_counts, development_data, fingerprint, heldout_data
from src.training.controlled_comparison import FPR_CAP, HOLDOUT, VALIDATION, features_for, metrics, select_threshold

SAMPLE_SIZE = 5000
NU_VALUES = (0.01, 0.05, 0.1)
DESTINATION = OUTPUT / "one_class_svm"


def split_pool(pool):
    if pool.SourceFile.isna().any() or pool.SourceFile.eq(HOLDOUT).any():
        raise ValueError("Unexpected capture provenance in the training pool")
    selection = pool.SourceFile.eq(VALIDATION)
    return pool.loc[~selection & pool.Label.eq("BENIGN")], pool.loc[selection]


def sample_benign(pool):
    fit, selection = split_pool(pool)
    if len(fit) < SAMPLE_SIZE or set(selection.Target) != {0, 1}:
        raise ValueError("Insufficient BENIGN fit rows or validation classes")
    rng = np.random.default_rng(SEED)
    groups = list(fit.groupby("SourceFile", sort=True))
    base, remainder = divmod(SAMPLE_SIZE, len(groups))
    sample = pd.concat([
        group.sample(n=base + (index < remainder), random_state=rng)
        for index, (_, group) in enumerate(groups)
    ])
    return sample, selection


def anomaly_scores(model, features):
    return -model.decision_function(features)


def map_native(labels):
    return (np.asarray(labels) == -1).astype(int)


def build_model(nu):
    return Pipeline([
        ("imputer", SimpleImputer(strategy="median", keep_empty_features=True)),
        ("scaler", StandardScaler()),
        ("svm", OneClassSVM(kernel="rbf", gamma="scale", nu=nu)),
    ])


def row_hashes(frame, features, include_target=False):
    columns = [*features, "Target"] if include_target else features
    return pd.util.hash_pandas_object(features_for(frame, columns).astype("float64") + 0.0, index=False)


def verify_development_separation(fit, validation, test, features):
    test_keys = row_hashes(test, features)
    if any(row_hashes(frame, features).isin(test_keys).any() for frame in (fit, validation)):
        raise ValueError("Development test feature hashes overlap fitting or validation rows")


def select_model(fit, validation, features):
    fit_features = features_for(fit, features)
    validation_features = features_for(validation, features)
    trials = []
    selected = None
    for nu in NU_VALUES:
        model = build_model(nu)
        start = perf_counter()
        model.fit(fit_features)
        fit_seconds = perf_counter() - start
        scores = anomaly_scores(model, validation_features)
        # Unlike probabilities, anomaly scores can exceed 1.
        threshold, recall, fpr = select_threshold(validation.Target, scores)
        if recall == fpr == 0:
            threshold = float(np.nextafter(scores.max(), np.inf))
        trial = {
            "nu": nu, "threshold": threshold, "recall": recall, "false_positive_rate": fpr,
            "native": metrics(validation.Target, map_native(model.predict(validation_features))),
            "fit_seconds": fit_seconds,
        }
        trials.append(trial)
        if selected is None or (recall, -fpr) > (selected[1]["recall"], -selected[1]["false_positive_rate"]):
            selected = model, trial
    return *selected, trials


def verify_reference(reference, protocol, input_files, features, test):
    if reference["protocol"] != protocol or reference["datasets"] != input_files:
        raise ValueError("Supervised input fingerprints do not match")
    if reference["features"] != features or reference["testing_rows"] != len(test):
        raise ValueError("Supervised evaluation rows or features do not match")
    if reference["test_classes"] != class_counts(test.Target):
        raise ValueError("Supervised test label counts do not match")


def evaluate(pool, test, features, protocol, paths, reference, portscan=None):
    fit, validation = sample_benign(pool)
    if portscan is None:
        verify_development_separation(fit, validation, test, features)
    model, selected, trials = select_model(fit, validation, features)
    dataset_fingerprints = [fingerprint(path) for path in paths]
    verify_reference(reference, protocol, dataset_fingerprints, features, test)
    x_test = features_for(test, features)
    start = perf_counter()
    scores = anomaly_scores(model, x_test)
    predictions = scores >= selected["threshold"]
    predict_seconds = perf_counter() - start
    outcome = metrics(test.Target, predictions, portscan)
    outcome.update(
        training_seconds=selected["fit_seconds"], inference_seconds=predict_seconds,
        average_precision=average_precision_score(test.Target, scores),
        roc_auc=roc_auc_score(test.Target, scores),
        native=metrics(test.Target, map_native(model.predict(x_test)), portscan),
    )
    supervised = reference["models"]
    models = {name: {**value,
                     "average_precision": value.get("exploratory", {}).get("average_precision"),
                     "roc_auc": value.get("exploratory", {}).get("roc_auc")}
              for name, value in supervised.items()}
    models["One-Class SVM"] = outcome
    return {
        "protocol": protocol, "features": features, "feature_count": len(features),
        "holdout_capture": HOLDOUT if portscan is not None else None,
        "datasets": dataset_fingerprints, "testing_rows": len(test), "test_classes": class_counts(test.Target),
        "supervised_training_rows": reference["training_rows"], "supervised_weighting": reference["weighting"],
        "svm_training_rows": len(fit), "fit_capture_counts": class_counts(fit.SourceFile),
        "validation_capture": VALIDATION, "validation_classes": class_counts(validation.Target),
        "selected": selected, "trials": trials, "models": models,
        "support_vectors": int(model["svm"].n_support_[0]),
    }


def main():
    started = datetime.now(timezone.utc)
    reference_path = OUTPUT / "controlled/latest.json"
    reference = json.loads(reference_path.read_text())
    balanced = [e for e in reference["evaluations"] if e["weighting"] == "Training-balanced sample weights"]
    train, dev_test, dev_features, dev_protocol, dev_paths = development_data()
    pool, capture_test, features, protocol, paths, portscan, _ = heldout_data()
    if features != dev_features:
        raise ValueError("Development and capture feature manifests disagree")
    # Historical development CSV has binary labels and no capture column.
    # Join only to its training partition on ordered features and binary target.
    dev_training = pool.loc[row_hashes(pool, features, True).isin(row_hashes(train, features, True))]
    results = [
        evaluate(dev_training, dev_test, features, dev_protocol, dev_paths, balanced[0]),
        evaluate(pool, capture_test, features, protocol, paths, balanced[1], portscan),
    ]
    capture = results[1]
    svm = capture["models"]["One-Class SVM"]
    prior = reference["candidate"]["metrics"]
    passes_quality = (
        svm["portscan_recall"] > prior["portscan_recall"]
        and svm["f1"] > prior["f1"]
        and svm["false_positive_rate"] <= FPR_CAP
        and capture["selected"]["false_positive_rate"] <= FPR_CAP
    )
    report = {
        "schema_version": 1, "started_at": started.isoformat(),
        "completed_at": datetime.now(timezone.utc).isoformat(), "sklearn": sklearn.__version__,
        "seed": SEED, "kernel": "rbf", "gamma": "scale", "nu_candidates": NU_VALUES,
        "preprocessing": "Training-only median imputation and standard scaling",
        "selection_rule": "Maximize Tuesday validation attack recall at FPR <= 1%; prefer lower FPR and then smaller nu",
        "score_type": "Negative decision function; larger means more anomalous; scores are uncalibrated",
        "supervised_reference": fingerprint(reference_path), "source_pool_inputs": [fingerprint(p) for p in paths],
        "evaluations": results, "previous_validation_selected_candidate": prior,
        "streaming_quality_gate": passes_quality,
    }
    payload = json.dumps(report, indent=2, allow_nan=False) + "\n"
    DESTINATION.mkdir(parents=True, exist_ok=True)
    directory = Path(mkdtemp(prefix=started.strftime("%Y%m%dT%H%M%SZ-"), dir=DESTINATION))
    (directory / "results.json").write_text(payload)
    temp = directory / "latest.tmp"
    temp.write_text(payload)
    temp.replace(DESTINATION / "latest.json")
    print(directory, flush=True)


if __name__ == "__main__":
    main()
