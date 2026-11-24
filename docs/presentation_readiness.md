# Presentation readiness · 2026-11-24

This report accompanies the presentation-readiness commit on
`feat/xgboost-model-comparison`. The original experiment remains documented in
[model_comparison.md](model_comparison.md).

## Reproduce the offline experiment

From the repository root, using the existing Python 3.11 environment:

```bash
.venv/bin/python -B -m src.training.controlled_comparison
```

The original report remains at `data/processed/model_comparison/latest.json`.
The controlled experiment publishes separately under
`data/processed/model_comparison/controlled/`. Every dated run contains
`results.json` and four compressed precision–recall curve arrays
(`precision`, `recall`, `thresholds`). The results JSON includes complete
metrics, confusion matrices, fit/predict timings, fingerprints, class and
capture counts, validation trials, score quantiles, AP, ROC-AUC, and the
exploratory threshold sweeps. The reports use BENIGN/ATTACK order with actual
classes as rows and predictions as columns.

Both controlled classifiers receive the same per-row weights. Experiment A
uses one for every record. Experiment B uses `n / (2 * n_class)` computed on
the applicable training partition. The forest has `class_weight=None` and
XGBoost has `scale_pos_weight=1`. Both fit their own copies of the same
training-only median imputer. Both use seed 42, 100 trees and two threads.
RandomForest uses depth 20 and minimum leaf size 2. XGBoost uses histogram
splits, depth 6, learning rate 0.1, log loss and full row/column sampling.
Differences are attributable to the configured models as tested. The
experiment does not identify the independent effect of algorithm choice.

The bounded search uses two models and two weight policies. An entire Tuesday
capture from the sampled training pool is reserved for selection, and all
PortScan capture records stay outside that pool. Each configuration maximizes
validation recall subject to FPR ≤1%, breaking threshold ties by lower FPR,
then higher threshold. Configuration ties prefer the lower FPR and then the
declared order. The selected rule is frozen before evaluation and applied to
the selected configuration refitted on the full non-PortScan sample. Default
predictions use each estimator's own decision rule. The holdout sweeps are
exploratory and are excluded from selection. No new feature selection or
hyperparameter search is performed. The shared 70-column contract comes from
the established dataset audit. That historical audit covered the dataset and
was kept fixed for comparability.

## Start the presentation dashboard

Terminal A:

```bash
cd /home/jaswanth/projects/drift-aware-ids
.venv/bin/python -B -m uvicorn backend.app.main:app --host 127.0.0.1 --port 8000
```

Terminal B:

```bash
cd /home/jaswanth/projects/drift-aware-ids/frontend
PATH="/home/jaswanth/.nvm/versions/node/v22.23.5/bin:$PATH" npm run dev -- --port 5173 --strictPort
```

Open `http://127.0.0.1:5173/`. Select **Model Comparison** for the original
and controlled experiments. Use **Overview** to inspect the saved streaming
acceptance runs. The presentation uses saved evidence with read-only FastAPI
and Vite. Docker and Spark are required only when executing fresh replays.

The demo replays historical CSV records. Prediction coverage describes how
many inputs received a prediction. The KS detector measures distribution
change and produces separate evidence. The same PortScan holdout has already
been examined, and one capture cannot establish external generalization.

## Changed files

- Offline experiment and shared datasets — `src/training/controlled_comparison.py`,
  `src/training/compare_models.py`.
- API — `backend/app/main.py`, `backend/app/model_comparison.py`.
- Dashboard — `frontend/src/ModelComparison.tsx`, `frontend/src/style.css`.
- Verification and presentation — `tests/test_controlled_comparison.py`,
  `docs/presentation_readiness.md`.

## Model results · PASS

The development split contains 227,953 training and 56,989 test rows. The
capture-separated protocol contains 300,000 training and 286,467 test rows
(127,537 BENIGN and 158,930 PortScan). Both use 70 ordered features. Recall
in the holdout table is PortScan recall. Development labels are binary.
Timings are wall-clock seconds from one run, including imputation, and are
descriptive. Concurrent local workload can affect timings.

| Protocol | Weight policy | Model | Accuracy | Precision | Recall | F1 | FPR | FNR | Fit s | Predict s | [[TN, FP], [FN, TP]] |
| --- | --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | --- |
| Development | Original | RandomForest | 99.8631% | 99.5050% | 99.7373% | 99.6210% | 0.1092% | 0.2627% | 21.696 | 0.198 | [[46660, 51], [27, 10251]] |
| Development | Original | XGBoost | 99.8737% | 99.5822% | 99.7178% | 99.6500% | 0.0921% | 0.2822% | 4.154 | 0.052 | [[46668, 43], [29, 10249]] |
| PortScan holdout | Original | RandomForest | 44.3611% | 19.9737% | 0.0956% | 0.1904% | 0.4775% | 99.9044% | 34.082 | 0.847 | [[126928, 609], [158778, 152]] |
| PortScan holdout | Original | XGBoost | 44.4697% | 42.6707% | 0.2674% | 0.5315% | 0.4477% | 99.7326% | 6.940 | 0.453 | [[126966, 571], [158505, 425]] |
| Development | Unit weights | RandomForest | 99.8544% | 99.6107% | 99.5816% | 99.5962% | 0.0856% | 0.4184% | 24.582 | 0.182 | [[46671, 40], [43, 10235]] |
| Development | Unit weights | XGBoost | 99.8737% | 99.5822% | 99.7178% | 99.6500% | 0.0921% | 0.2822% | 3.867 | 0.055 | [[46668, 43], [29, 10249]] |
| Development | Training-balanced sample weights | RandomForest | 99.8754% | 99.4669% | 99.8443% | 99.6553% | 0.1177% | 0.1557% | 17.929 | 0.150 | [[46656, 55], [16, 10262]] |
| Development | Training-balanced sample weights | XGBoost | 99.8280% | 99.1313% | 99.9222% | 99.5251% | 0.1927% | 0.0778% | 3.975 | 0.056 | [[46621, 90], [8, 10270]] |
| PortScan holdout | Unit weights | RandomForest | 44.3856% | 21.9971% | 0.0956% | 0.1905% | 0.4226% | 99.9044% | 42.113 | 0.963 | [[126998, 539], [158778, 152]] |
| PortScan holdout | Unit weights | XGBoost | 44.4697% | 42.6707% | 0.2674% | 0.5315% | 0.4477% | 99.7326% | 13.500 | 0.627 | [[126966, 571], [158505, 425]] |
| PortScan holdout | Training-balanced sample weights | RandomForest | 44.3367% | 18.2912% | 0.0956% | 0.1903% | 0.5324% | 99.9044% | 36.948 | 0.888 | [[126858, 679], [158778, 152]] |
| PortScan holdout | Training-balanced sample weights | XGBoost | 44.4058% | 34.9221% | 0.2397% | 0.4762% | 0.5567% | 99.7603% | 7.137 | 0.499 | [[126827, 710], [158549, 381]] |

## PortScan investigation · PASS

- The sampled training set includes zero PortScan labels and 47,096 attack
  records across 13 categories. DoS Hulk (27,281) and DDoS (15,091) make up
  about 90% of those attacks. All 300,000 training rows come from seven other
  capture files. The full class and capture breakdowns are saved.
- Feature hashes identify 5,721 holdout rows with a potential match in the
  sampled training set after numeric normalization and before imputation.
  Hash comparison can suggest duplicate features. Capture separation alone
  cannot establish record-level or temporal independence.
- Two rate fields each had 310 missing values in train and 371 in test.
  No retained feature was constant or empty in training. Two retained
  features were constant in the holdout. All four audited feature
  distributions by class are in the measured evidence.
- The median PortScan average packet size was 3 bytes, versus 74 for training
  BENIGN and about 852 for training ATTACK. PortScan flows were also much
  shorter in this sample. Those shifts and the dominant training attack
  categories support a training-coverage hypothesis. The audit cannot identify
  a causal feature or prove that other classes contain no scan-like behavior.
- Median PortScan attack scores ranged from 0.00044 to 0.00247 across the four
  controlled configurations, far below the default decision boundary. This
  directly explains why default decisions miss most PortScan flows even when
  score rankings exhibit some separation. The holdout positive prevalence is
  55.48%, which provides context for average precision.

### Exploratory score analysis · PASS

These curves and sweeps use the previously examined PortScan holdout. The
threshold results below were never used in the candidate decision. The full
sweeps cover 0.01, 0.05, 0.10, 0.25, 0.50 and 0.75, with precision, recall,
FPR and confusion counts saved for each.

| Weights | Model | Average precision | ROC-AUC | Recall at 0.01 | FPR at 0.01 |
| --- | --- | ---: | ---: | ---: | ---: |
| Unit weights | RandomForest | 0.7170 | 0.6528 | 4.4762% | 4.4034% |
| Unit weights | XGBoost | 0.7517 | 0.8160 | 2.4143% | 1.6450% |
| Training-balanced sample weights | RandomForest | 0.7073 | 0.7266 | 14.1874% | 7.6252% |
| Training-balanced sample weights | XGBoost | 0.7729 | 0.8344 | 2.6483% | 4.3603% |

### Validation-selected operating point · PASS

Tuesday contains 51,170 BENIGN and 1,655 attack rows in the sampled pool.
The selected configuration was RandomForest with fixed balanced sample
weights and threshold 0.2666249806. Validation recall was 37.3414%, with
0.9595% FPR, satisfying the 1% cap. Both XGBoost validation configurations
had zero recall at their selected rules under that cap for this capture, so their best
eligible rule rejected every record. This is a result for the chosen
validation capture and cap.

| PortScan operating point | Detected | False positives | Recall | FPR | F1 |
| --- | ---: | ---: | ---: | ---: | ---: |
| Original RandomForest | 152 | 609 | 0.0956% | 0.4775% | 0.1904% |
| Original XGBoost | 425 | 571 | 0.2674% | 0.4477% | 0.5315% |
| Matched balanced RandomForest default | 152 | 679 | 0.0956% | 0.5324% | 0.1903% |
| Validation-selected RandomForest | 514 | 956 | 0.3234% | 0.7496% | 0.6409% |

The candidate detected 362 additional PortScan flows versus original
RandomForest, with 347 additional false positives. It detected 89 more than
original XGBoost, with 385 additional false positives. The absolute recall
gain over original RandomForest was 0.2278 percentage points, and 158,416 of
158,930 PortScan records were still missed. The gain is measurable and too
small for deployment. The validation FPR constraint was met, and the
measured holdout FPR was 0.7496%. The production model remains in use.
Independent scan captures and richer behavioral context are needed to
evaluate generalization. No supervised PortScan experiment was attempted.

## Live streaming regression

| Check | Status | Evidence |
| --- | --- | --- |
| Kafka opt-in integration | PASS | One test, including real CSV broker roundtrip, 3.867 s |
| Spark opt-in integration | PASS | One test covering real valid replay and malformed-record rejection, 43.274 s |
| Inference-only acceptance | PASS | `29eaf6ce-4d40-4753-bed1-c567dc414f6c` |
| Inference and KS acceptance | PASS | `e7630fef-aadc-4509-9ef4-d854c485f81e` |
| Preservation | PASS | SHA-256 rechecked 438 pre-existing files with zero changes |

Each acceptance run created a fresh `ids.analysis-<run ID>` topic with
one partition and observed broker watermarks [0, 1000]. Each run delivered
1,000 acknowledged records, verified all 1,000 unique source rows and made
1,000 predictions over ten batches, with zero missing predictions. There
were no failed or unconfirmed deliveries, invalid or unrelated messages,
duplicate records, repeated offsets, unexpected rows, or missing expected
rows. Both final summaries succeeded. Each produced 999 BENIGN and one
ATTACK prediction, including a prediction for source row 65 using the
existing model's imputer.

Inference-only kept drift disabled. The second run evaluated one complete,
capture-compatible 1,000-record window. It raised an alert with 10 of 10
features flagged at the existing detector settings. The recorded snapshot
`025317b49500db25634707425e78533c63c84fa87375e3e806dd84a1b65dde57` matched
the independently recomputed canonical KS evidence byte for byte.
The reference SHA-256 was
`2db894325651cb263656ffe3c506d670b9774e94af22cf7bd4007c03b8317358`.

The full commands, logs, topic and replay IDs, accounting, saved KS results,
and preservation manifest are under `data/processed/presentation_verification/`.
The runs use the existing local Compose Kafka service, Java 17, PySpark 3.5.7,
the existing cached Spark connector, and the fingerprinted production
RandomForest model. The Windows Docker Desktop engine was started from WSL
after the Linux client reported no daemon socket. No existing topic or volume
was removed.

## Verification checklist

| Item | Status | Result |
| --- | --- | --- |
| Initial audit | PASS | Clean starting branch at `13cf72d`. Python 3.11.18, scikit-learn 1.9.1, XGBoost 3.2.0, Java 17, Node 22.23.5. Existing inputs, model and reference available. |
| Matched weighting and reproduction | PASS | Both policies ran on both protocols. Original results retained. |
| Capture audit and threshold separation | PASS | No held-out capture in selection or fitting. Four bounded validation trials. |
| Measurable improvement | PASS | 362 additional detections compared with original RandomForest. Gains are too small for operational use. |
| Offline Python tests | PASS | 305 passed. The two live tests were skipped in the offline command and passed separately with their opt-in flags. |
| Frontend regression and production build | PASS | All five Refresh tests passed. TypeScript and Vite passed. |
| Independent scan generalization and operational suitability | NOT VERIFIED | One previously examined PortScan capture, substantial residual misses, and possible cross-capture duplicate features. |
| API and Chromium dashboard | PASS | Both comparison routes returned measured evidence. Chromium rendered 12 original/controlled confusion matrices, the candidate matrix and four charts. Both new runs appeared and retained their selection on Refresh. The mobile view showed Results unavailable for a missing controlled report. |

**Final status — READY WITH LIMITATIONS.** The presentation can demonstrate
the controlled comparison, the false-positive trade-off and the two verified
streaming replays. The small absolute recall gain on a previously examined
capture is the main research limitation.
