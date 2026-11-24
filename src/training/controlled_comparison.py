"""Evaluate matched weighting and select a PortScan operating point offline."""
from datetime import datetime, timezone
from importlib.metadata import version
import json
from pathlib import Path
from tempfile import mkdtemp
from time import perf_counter

import numpy as np
import pandas as pd
from sklearn.ensemble import RandomForestClassifier
from sklearn.impute import SimpleImputer
from sklearn.metrics import average_precision_score, confusion_matrix, precision_recall_curve, roc_auc_score, roc_curve
from sklearn.pipeline import Pipeline
from sklearn.utils.class_weight import compute_sample_weight
from xgboost import XGBClassifier

from src.training.compare_models import OUTPUT, SEED, class_counts, development_data, fingerprint, heldout_data
from src.training.evaluate_heldout_capture import HOLDOUT

VALIDATION = "Tuesday-WorkingHours.pcap_ISCX.csv"
FPR_CAP = 0.01
POLICIES = ("Unit weights", "Training-balanced sample weights")
MODELS = ("RandomForest", "XGBoost")


def training_weights(labels, policy):
    return compute_sample_weight("balanced", labels) if policy == POLICIES[1] else np.ones(len(labels))


def validation_split(train):
    if train["SourceFile"].eq(HOLDOUT).any():
        raise ValueError("PortScan capture is present in validation inputs")
    validation = train["SourceFile"].eq(VALIDATION)
    fit, selection = train.loc[~validation], train.loc[validation]
    if any(set(frame["Target"]) != {0, 1} for frame in (fit, selection)):
        raise ValueError("Both classes are required for validation and fitting")
    return fit, selection


def select_threshold(labels, scores):
    fpr, recall, thresholds = roc_curve(labels, scores, drop_intermediate=False)
    best = max(np.flatnonzero(fpr <= FPR_CAP), key=lambda i: (recall[i], -fpr[i], thresholds[i]))
    threshold = float(thresholds[best])
    # The ROC sentinel means reject every possible probability.
    return (threshold if np.isfinite(threshold) else 1.000001), float(recall[best]), float(fpr[best])


def pipeline(name):
    if name == MODELS[0]:
        classifier = RandomForestClassifier(
            n_estimators=100, max_depth=20, min_samples_leaf=2, class_weight=None,
            random_state=SEED, n_jobs=2,
        )
    else:
        classifier = XGBClassifier(
            objective="binary:logistic", eval_metric="logloss", tree_method="hist",
            device="cpu", n_estimators=100, max_depth=6, learning_rate=0.1,
            subsample=1.0, colsample_bytree=1.0, scale_pos_weight=1.0,
            random_state=SEED, n_jobs=2,
        )
    return Pipeline([
        ("imputer", SimpleImputer(strategy="median", keep_empty_features=True)),
        ("classifier", classifier),
    ])


def features_for(frame, columns):
    return frame[columns].replace([np.inf, -np.inf], np.nan)


def fit_model(name, weights, features, labels):
    model = pipeline(name)
    start = perf_counter()
    model.fit(features, labels, classifier__sample_weight=weights)
    return model, perf_counter() - start


def metrics(labels, predictions, portscan=None):
    tn, fp, fn, tp = map(int, confusion_matrix(labels, predictions, labels=[0, 1]).ravel())
    return {
        "accuracy": (tn + tp) / len(labels),
        "precision": tp / (tp + fp) if tp + fp else 0,
        "recall": tp / (tp + fn) if tp + fn else 0,
        "f1": 2 * tp / (2 * tp + fp + fn) if 2 * tp + fp + fn else 0,
        "false_positive_rate": fp / (tn + fp) if tn + fp else None,
        "false_negative_rate": fn / (fn + tp) if fn + tp else None,
        "portscan_recall": float(np.mean(predictions[portscan] == 1)) if portscan is not None else None,
        "confusion_matrix": [[tn, fp], [fn, tp]],
    }


def quantiles(values):
    return dict(zip(("min", "p25", "median", "p75", "max"), np.quantile(values, [0, .25, .5, .75, 1]).tolist())) if len(values) else {}


def audit(train, test, columns):
    left, right = features_for(train, columns), features_for(test, columns)
    left_hash = pd.util.hash_pandas_object(left.astype("float64") + 0.0, index=False)
    right_hash = pd.util.hash_pandas_object(right.astype("float64") + 0.0, index=False)
    return {
        "training_attack_categories": class_counts(train.loc[train.Target.eq(1), "Label"]),
        "training_captures": class_counts(train.SourceFile),
        "cross_capture_test_rows_with_matching_feature_hash": int(right_hash.isin(left_hash).sum()),
        "overlap_method": "64-bit pandas row hashes on ordered float64 features before imputation; potential matches",
        "missing_by_feature": {"train": left.isna().sum().to_dict(), "test": right.isna().sum().to_dict()},
        "constant_or_empty_by_split": {
            split: frame.columns[frame.nunique(dropna=True).le(1)].tolist()
            for split, frame in (("train", left), ("test", right))
        },
        "feature_quantiles_by_class": {
            label: {
                feature: quantiles(frame.loc[mask, feature].dropna())
                for feature in ("Destination Port", "Average Packet Size", "Bwd Packet Length Std", "Flow Duration")
            }
            for label, frame, mask in (
                ("train_benign", left, train.Target.eq(0)), ("train_attack", left, train.Target.eq(1)),
                ("holdout_benign", right, test.Target.eq(0)), ("holdout_portscan", right, test.Label.eq("PortScan")),
            )
        },
    }


def choose_candidate(train, features):
    fit, selection = validation_split(train)
    x_fit, x_selection = features_for(fit, features), features_for(selection, features)
    trials = []
    for policy in POLICIES:
        weights = training_weights(fit.Target, policy)
        for name in MODELS:
            print(f"Validation: {policy} / {name}", flush=True)
            model, _ = fit_model(name, weights, x_fit, fit.Target)
            threshold, recall, fpr = select_threshold(selection.Target, model.predict_proba(x_selection)[:, 1])
            trials.append(dict(model=name, policy=policy, threshold=threshold, recall=recall, false_positive_rate=fpr))
    selected = max(trials, key=lambda trial: (trial["recall"], -trial["false_positive_rate"]))
    return {
        "selected": selected, "trials": trials, "validation_capture": VALIDATION,
        "fit_captures": sorted(fit.SourceFile.unique()), "fit_classes": class_counts(fit.Target),
        "validation_classes": class_counts(selection.Target), "false_positive_cap": FPR_CAP,
        "criterion": "Maximize recall subject to FPR <= 1%; prefer lower FPR, then higher threshold within each model; configuration ties follow declared order.",
    }


def evaluate(data, directory, selection=None):
    train, test, features, protocol, datasets, *rest = data
    portscan, metadata = rest if rest else (None, {})
    x_train, x_test = features_for(train, features), features_for(test, features)
    evaluations, candidate = [], None
    for policy_index, policy in enumerate(POLICIES):
        weights = training_weights(train.Target, policy)
        models = {}
        for name in MODELS:
            print(f"{protocol}: {policy} / {name}", flush=True)
            model, fit_seconds = fit_model(name, weights, x_train, train.Target)
            start = perf_counter()
            predictions = model.predict(x_test)
            inference_seconds = perf_counter() - start
            result = metrics(test.Target, predictions, portscan)
            result.update(training_seconds=fit_seconds, inference_seconds=inference_seconds)
            if portscan is not None:
                scores = model.predict_proba(x_test)[:, 1]
                precision, recall, thresholds = precision_recall_curve(test.Target, scores)
                np.savez_compressed(directory / f"portscan-pr-{policy_index}-{name}.npz",
                                    precision=precision, recall=recall, thresholds=thresholds)
                result["exploratory"] = {
                    "average_precision": average_precision_score(test.Target, scores),
                    "roc_auc": roc_auc_score(test.Target, scores),
                    "probability_quantiles": {
                        "BENIGN": quantiles(scores[test.Target.eq(0)]),
                        "PortScan": quantiles(scores[portscan]),
                    },
                    "thresholds": [
                        {"threshold": threshold, **metrics(test.Target, scores >= threshold, portscan)}
                        for threshold in (0.01, 0.05, 0.1, 0.25, 0.5, 0.75)
                    ],
                }
                selected = selection["selected"]
                if (policy, name) == (selected["policy"], selected["model"]):
                    start = perf_counter()
                    selected_predictions = model.predict_proba(x_test)[:, 1] >= selected["threshold"]
                    score_seconds = perf_counter() - start
                    candidate = {
                        **selected, "metrics": {
                            **metrics(test.Target, selected_predictions, portscan),
                            "training_seconds": fit_seconds, "inference_seconds": score_seconds,
                        },
                    }
            models[name] = result
        evaluations.append({
            "protocol": protocol, "weighting": policy, "decision_rule": "Estimator default (~0.5)",
            "training_rows": len(train), "testing_rows": len(test), "feature_count": len(features),
            "features": features, "datasets": [fingerprint(path) for path in datasets],
            "train_classes": class_counts(train.Target), "test_classes": class_counts(test.Target),
            "weight_per_class": {str(label): float(weights[np.flatnonzero(train.Target.to_numpy() == label)[0]]) for label in (0, 1)},
            "models": models, **metadata,
        })
    return evaluations, candidate


def main():
    started = datetime.now(timezone.utc)
    root = OUTPUT / "controlled"
    root.mkdir(parents=True, exist_ok=True)
    directory = Path(mkdtemp(prefix=started.strftime("%Y%m%dT%H%M%SZ-"), dir=root))
    development, _ = evaluate(development_data(), directory)
    holdout = heldout_data()
    selection = choose_candidate(holdout[0], holdout[2])
    heldout_audit = audit(*holdout[:3])
    captured, candidate = evaluate(holdout, directory, selection)
    report = {
        "schema_version": 1, "started_at": started.isoformat(),
        "versions": {name: version(name) for name in ("scikit-learn", "xgboost-cpu", "numpy", "pandas")},
        "seed": SEED, "imputer": {"strategy": "median", "keep_empty_features": True},
        "parameters": {
            name: {key: str(value) if isinstance(value, float) and np.isnan(value) else value
                   for key, value in pipeline(name)["classifier"].get_params().items()}
            for name in MODELS
        },
        "evaluations": development + captured, "selection": selection, "candidate": candidate,
        "audit": heldout_audit, "completed_at": datetime.now(timezone.utc).isoformat(),
    }
    payload = json.dumps(report, allow_nan=False, indent=2) + "\n"
    (directory / "results.json").write_text(payload)
    temporary = directory / "published.tmp"
    temporary.write_text(payload)
    temporary.replace(root / "latest.json")
    print(directory, flush=True)


if __name__ == "__main__":
    main()
