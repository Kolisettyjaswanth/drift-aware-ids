"""Run offline model comparisons without writing production model artifacts."""
from datetime import datetime, timezone
from hashlib import file_digest
from importlib.metadata import version
import json
from math import isnan
from pathlib import Path
import platform
from tempfile import mkdtemp
from time import perf_counter

import numpy as np
import pandas as pd
from sklearn.ensemble import RandomForestClassifier
from sklearn.impute import SimpleImputer
from sklearn.metrics import accuracy_score, confusion_matrix, f1_score, precision_score, recall_score
from sklearn.pipeline import Pipeline
from xgboost import XGBClassifier

from src.training.evaluate_heldout_capture import AUDIT, CHUNK_SIZE, DATA, HOLDOUT
from src.training.sample_capture_data import MAX_TRAIN_ROWS, sample_training_data
from src.training.train_baseline import DATA_DIR, SEED

OUTPUT = Path("data/processed/model_comparison")


def class_counts(labels):
    return {str(label): int(count) for label, count in labels.value_counts().items()}


def fingerprint(path):
    with path.open("rb") as stream:
        return {"path": str(path), "sha256": file_digest(stream, "sha256").hexdigest()}


def evaluate(train, test, features, protocol, datasets, portscan=None, **metadata):
    x_train = train[features].replace([np.inf, -np.inf], np.nan)
    x_test = test[features].replace([np.inf, -np.inf], np.nan)
    y_train, y_test = train["Target"], test["Target"]
    if set(y_train.unique()) != {0, 1} or not set(y_test.unique()) <= {0, 1}:
        raise ValueError("Unexpected binary class distribution")
    classifiers = {
        "RandomForest": RandomForestClassifier(
            n_estimators=100, max_depth=20, min_samples_leaf=2,
            class_weight="balanced_subsample", random_state=SEED, n_jobs=2,
        ),
        "XGBoost": XGBClassifier(
            objective="binary:logistic", eval_metric="logloss", tree_method="hist",
            device="cpu", n_estimators=100, max_depth=6, learning_rate=0.1,
            subsample=1.0, colsample_bytree=1.0, scale_pos_weight=1.0,
            random_state=SEED, n_jobs=2,
        ),
    }
    results = {}
    for name, classifier in classifiers.items():
        print(f"{protocol}: fitting {name}", flush=True)
        pipeline = Pipeline([
            ("imputer", SimpleImputer(strategy="median", keep_empty_features=True)),
            ("classifier", classifier),
        ])
        start = perf_counter()
        pipeline.fit(x_train, y_train)
        training_seconds = perf_counter() - start
        start = perf_counter()
        predictions = pipeline.predict(x_test)
        inference_seconds = perf_counter() - start
        matrix = confusion_matrix(y_test, predictions, labels=[0, 1])
        tn, fp, fn, tp = map(int, matrix.ravel())
        results[name] = {
            "accuracy": accuracy_score(y_test, predictions),
            "precision": precision_score(y_test, predictions, zero_division=0),
            "recall": recall_score(y_test, predictions, zero_division=0),
            "f1": f1_score(y_test, predictions, zero_division=0),
            "false_positive_rate": fp / (fp + tn) if fp + tn else None,
            "false_negative_rate": fn / (fn + tp) if fn + tp else None,
            "portscan_recall": float(np.mean(predictions[portscan] == 1)) if portscan is not None else None,
            "confusion_matrix": matrix.tolist(),
            "training_seconds": training_seconds,
            "inference_seconds": inference_seconds,
            "parameters": {
                key: "NaN" if isinstance(value, float) and isnan(value) else value
                for key, value in classifier.get_params().items()
            },
        }
    return {
        "protocol": protocol, "datasets": [fingerprint(path) for path in datasets],
        "training_rows": len(train), "testing_rows": len(test),
        "train_classes": class_counts(y_train), "test_classes": class_counts(y_test),
        "feature_count": len(features), "features": features, "models": results, **metadata,
    }


def development_data():
    train_path, test_path = DATA_DIR / "train.csv", DATA_DIR / "test.csv"
    train, test = pd.read_csv(train_path), pd.read_csv(test_path)
    features = train.columns.drop("Target").tolist()
    if features != test.columns.drop("Target").tolist():
        raise ValueError("Development feature order mismatch")
    return train, test, features, "Stratified random development split", [train_path, test_path]


def heldout_data():
    train = sample_training_data(HOLDOUT)
    chunks = []
    for chunk in pd.read_csv(DATA, chunksize=CHUNK_SIZE, low_memory=False):
        chunk.columns = chunk.columns.str.strip()
        selected = chunk.loc[chunk["SourceFile"].eq(HOLDOUT)]
        if not selected.empty:
            chunks.append(selected)
    if not chunks:
        raise ValueError(f"No records found in {HOLDOUT}")
    test = pd.concat(chunks, ignore_index=True)
    if train["SourceFile"].eq(HOLDOUT).any() or not test["SourceFile"].eq(HOLDOUT).all():
        raise ValueError("Capture separation check failed")
    for frame in (train, test):
        frame["Label"] = frame["Label"].astype(str).str.strip()
        frame["Target"] = frame["Label"].ne("BENIGN").astype(int)
    excluded = set(json.loads(AUDIT.read_text())["constant_columns"]) | {"Label", "Target", "SourceFile"}
    features = [column for column in train if column not in excluded]
    portscan = test["Label"].eq("PortScan").to_numpy()
    if not portscan.any() or train["Label"].eq("PortScan").any():
        raise ValueError("Expected PortScan labels exclusively in the held-out capture")
    metadata = dict(
        holdout_capture=HOLDOUT, capture_separation_verified=True,
        training_captures=sorted(train["SourceFile"].unique()),
        training_labels=class_counts(train["Label"]), testing_labels=class_counts(test["Label"]),
        max_training_rows=MAX_TRAIN_ROWS, sampling_chunk_size=CHUNK_SIZE,
    )
    return train, test, features, "PortScan capture holdout", [DATA, AUDIT], portscan, metadata


def main():
    started = datetime.now(timezone.utc)
    development = evaluate(*development_data())
    holdout = heldout_data()
    report = {
        "schema_version": 1,
        "started_at": started.isoformat(),
        "seed": SEED,
        "platform": platform.platform(),
        "python": platform.python_version(),
        "versions": {name: version(name) for name in ("xgboost-cpu", "scikit-learn", "pandas", "numpy", "scipy")},
        "imputer": {"strategy": "median", "keep_empty_features": True},
        "timing_scope": "Pipeline fit and predict wall time, including the respective imputer operation",
        "confusion_matrix_labels": ["BENIGN", "ATTACK"],
        "evaluations": [development, evaluate(*holdout[:6], **holdout[6])],
        "completed_at": datetime.now(timezone.utc).isoformat(),
    }
    payload = json.dumps(report, indent=2, allow_nan=False) + "\n"
    OUTPUT.mkdir(parents=True, exist_ok=True)
    run = Path(mkdtemp(prefix=started.strftime("%Y%m%dT%H%M%SZ-"), dir=OUTPUT))
    result = run / "results.json"
    result.write_text(payload)
    latest = run / "latest.tmp"
    latest.write_text(payload)
    latest.replace(OUTPUT / "latest.json")
    print(result, flush=True)


if __name__ == "__main__":
    main()
