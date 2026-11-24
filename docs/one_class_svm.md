# One-Class SVM · offline anomaly detection

This increment starts from the verified comparison commit `cc390f9` on
branch `feat/one-class-svm`. It uses the same local data, fixed 70-feature
contract and test rows as the controlled experiment. SHA-256 fingerprints,
test row counts, class counts and ordered features were checked against the
saved supervised evidence. RandomForest and XGBoost metrics come from the
training-balanced sample-weight comparison. The earlier validation-selected
RandomForest is a separate operating point used for the streaming gate.

## Fit and validation

Each SVM fits on 5,000 BENIGN rows with seed 42. The six contributing captures
are Friday Afternoon DDoS (834 rows), Friday Morning (834), Monday (833),
Thursday Afternoon Infiltration (833), Thursday Morning WebAttacks (833), and
Wednesday (833). The source pool is the preceding experiment's deterministic
300,000-row non-PortScan sample. The SVM uses equal capture quotas. The
feature manifest stayed fixed, and no feature selection used holdout data.

The Tuesday capture is reserved for selection from the non-PortScan pool.
It contributes 51,170 BENIGN and 1,655 attack rows for the capture protocol.
For development, eligible source rows were matched by ordered numeric
features and binary target to the historical development training CSV. This
reconstructs eligible capture membership for development training and leaves
5,798 BENIGN and 519 attack rows in its Tuesday validation subset. Exact
feature-hash overlap with development test rows was checked for both fit and
selection. Hash matching and file-level separation cannot establish
near-duplicate or temporal independence.

Both SVM pipelines fit median imputation and standard scaling on the sampled
BENIGN rows. The RBF kernel uses `gamma=scale`; ν candidates are 0.01, 0.05,
and 0.1. The anomaly score is the negative SVM decision function. Higher
values indicate more anomalous behavior. Native outliers (`-1`) map to one,
and native inliers (`+1`) map to zero. The reported selected rules classify
scores at or above the validation-selected cutoff as anomalies. Scores are
uncalibrated. An anomaly can warrant investigation.

For each protocol, selection maximizes Tuesday attack recall at FPR ≤1%,
breaking ties by lower FPR and then smaller ν. When no eligible threshold
detects any validation attacks, the fallback cutoff is immediately above
the largest observed validation score. This alerts on zero validation rows
and can still flag test scores above the validation range. Development chose
ν=0.01 and cutoff 0.9047363403, with 0% validation recall and FPR. The
capture protocol chose ν=0.1 and cutoff 27.0015931082. It detected one of
1,655 validation attacks (0.0604% recall), with 0.3400% validation FPR.
The PortScan holdout was excluded from all selection.

## Measured comparison

Confusion matrices have actual BENIGN/ATTACK rows and predicted
normal/positive columns. Supervised models learned from both classes.
The SVM learned from BENIGN examples only, so the comparison evaluates
different practical training paradigms. Development and PortScan use
56,989 and 286,467 shared test rows, respectively.

| Evaluation | Model | Accuracy | Precision | Recall | F1 | FPR | FNR | AP | ROC-AUC | Fit s | Predict s | Confusion matrix |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | --- |
| Development | RandomForest | 99.8754% | 99.4669% | 99.8443% | 99.6553% | 0.1177% | 0.1557% | — | — | 17.929 | 0.150 | [[46656, 55], [16, 10262]] |
| Development | XGBoost | 99.8280% | 99.1313% | 99.9222% | 99.5251% | 0.1927% | 0.0778% | — | — | 3.975 | 0.056 | [[46621, 90], [8, 10270]] |
| Development | One-Class SVM | 82.2632% | 81.9549% | 2.1210% | 4.1351% | 0.1028% | 97.8790% | 0.6001 | 0.7630 | 0.057 | 0.350 | [[46663, 48], [10060, 218]] |
| PortScan | RandomForest | 44.3367% | 18.2912% | 0.0956% | 0.1903% | 0.5324% | 99.9044% | 0.7073 | 0.7266 | 36.948 | 0.888 | [[126858, 679], [158778, 152]] |
| PortScan | XGBoost | 44.4058% | 34.9221% | 0.2397% | 0.4762% | 0.5567% | 99.7603% | 0.7729 | 0.8344 | 7.137 | 0.499 | [[126827, 710], [158549, 381]] |
| PortScan | One-Class SVM | 44.4847% | 45.0145% | 0.2926% | 0.5814% | 0.4454% | 99.7074% | 0.5730 | 0.6140 | 0.111 | 6.209 | [[126969, 568], [158465, 465]] |

Development supervised score rankings were unavailable in the retained
evidence. The PortScan set has 158,930 attacks and 127,537 BENIGN rows.
Matched balanced RandomForest detected 152 and missed 158,778, matched
balanced XGBoost detected 381 and missed 158,549, and One-Class SVM
detected 465 and missed 158,465. It also produced fewer false positives
(568 versus 679 and 710). The absolute recall stayed below 0.3%, and the
SVM had weaker score ranking than both supervised models on this capture.

With the native SVM rule, the same fitted SVM detected 1,944 PortScan records
(1.2232%) with 8,830 false positives (6.9235%). This measured trade-off
exceeds the provisional 1% false-positive budget and was excluded from
threshold selection.

## Streaming gate · FAIL

The gate requires higher holdout recall and F1 than the preceding
validation-selected RandomForest, with both validation and holdout FPR
at or below 1%. The SVM meets the FPR condition. It detects 49 fewer
PortScan flows than that RandomForest (465 versus 514), with 388 fewer false
positives (568 versus 956) and lower F1 (0.5814% versus 0.6409%). Its
holdout scoring time is also longer than either matched supervised model.
The capture SVM retains 512 support vectors (280 KiB for the 70-feature
float64 vector matrix alone). End-to-end SVM latency and memory were not
measured. The result demonstrates a trade-off on a previously examined
holdout, with insufficient evidence to justify streaming integration.
Streaming continues to use the existing RandomForest production model.

## Verification and acceptance

| Criterion | Status | Evidence |
| --- | --- | --- |
| Repository audit and preservation | PASS | Verified source commit, clean branch, available inputs and installed scikit-learn 1.9.1. All 592 protected file hashes match. |
| BENIGN-only deterministic SVM, score semantics and threshold separation | PASS | Both protocols trained and evaluated. A repeated run reproduced selected thresholds and confusion matrices. |
| Three-model metrics on matched test records | PASS | Input SHA-256 and test identities checked against supervised evidence. |
| Material improvement over the earlier validation-selected candidate | FAIL | Fewer false positives, fewer detections, and lower F1. |
| Offline Python suite | PASS | 309 passed, two live integration tests skipped. Includes new sampling, preprocessing, cutoff, mapping and evidence tests, plus existing RandomForest regressions. |
| Frontend, TypeScript and production build | PASS | Five Refresh regressions and the build passed. |
| Comparison API and browser | PASS | Both measured protocols, six matrices, two charts, and missing evidence rendered. A historical RandomForest run retained its probability display. |
| Streaming adapter, artifact validation and fresh acceptance runs | NOT VERIFIED | Conditional integration was not undertaken. No new run IDs or SVM streaming artifacts were created. |
| Independent PortScan generalization | NOT VERIFIED | One previously examined held-out capture. |

## Reproduce and present

From the repository root, using the established environment:

```bash
.venv/bin/python -B -m src.training.one_class_comparison
.venv/bin/python -B -m uvicorn backend.app.main:app --host 127.0.0.1 --port 8000
```

Start the frontend in a second terminal:

```bash
cd /home/jaswanth/projects/drift-aware-ids/frontend
npm run dev -- --port 5173 --strictPort
```

Open `http://127.0.0.1:5173/` and select **Model Comparison**. Docker and
Kafka are only needed for new streaming replays. The read-only endpoint is
`/api/model-comparison/one-class-svm`. Full measured evidence is in
`data/processed/model_comparison/one_class_svm/20261124T142400Z-cx4l49hq/results.json`.
Verification logs and browser evidence are in `data/processed/svm_verification/`.

## Changed files

- `src/training/one_class_comparison.py` and `tests/test_one_class_comparison.py`
- `backend/app/main.py` and `backend/app/model_comparison.py`
- `frontend/src/ModelComparison.tsx`
- `docs/one_class_svm.md`
