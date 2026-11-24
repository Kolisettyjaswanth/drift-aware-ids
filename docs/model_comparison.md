# Offline model comparison

From the repository root, using the existing Python 3.11 research environment:

```bash
uv pip install --python .venv/bin/python --no-deps -r requirements-comparison.txt
.venv/bin/python -m src.training.compare_models
```

The runner consumes the existing `data/processed/ml/train.csv` and `test.csv`
for the stratified development split. For the capture holdout it uses
`capture_aware_cicids2017.csv`, `dataset_audit.json`, and the existing seeded
300,000-row sampler. It checks the source capture on both sides and verifies
that PortScan is absent from training. Each model uses the same rows and
ordered features within each evaluation, with a median imputer fitted on
training rows. Fit and batch prediction timings include imputation and exclude
CSV loading. The two models use fixed configurations and two CPU threads.
RandomForest uses its established balanced subsample weighting. XGBoost uses
unit class weight. This compares those two configurations.

Each completed execution writes a dated `results.json` under
`data/processed/model_comparison/` and atomically publishes `latest.json`
for the dashboard. The report contains input SHA-256 hashes, feature order,
class counts, parameters, versions, timings, and confusion matrices. Matrix
rows are actual labels and columns are predictions, in BENIGN, ATTACK order.
The API at `/api/model-comparison` serves the dashboard's metrics from the
published report. Use **Model Comparison** in the dashboard navigation.

PortScan recall is measured among the original PortScan labels on the held-out
capture. The development split has binary targets and cannot measure
PortScan-specific recall. The held-out false-positive rate uses the BENIGN
records from that same capture and is unavailable when there are none.
Capture separation establishes source-file isolation. It cannot establish
generalization to other networks or capture periods.

## Measured run

The local run `20261124T063945Z-0ggnyxo2` used scikit-learn 1.9.1 and
XGBoost 3.2.0. Both evaluations used 70 features. The development split
contained 227,953 training and 56,989 test rows. The holdout used 300,000
training rows from seven other captures and 286,467 test rows from the PortScan
capture, including 127,537 BENIGN records.

| Protocol | Model | Accuracy | F1 | PortScan recall | False-positive rate |
| --- | --- | ---: | ---: | ---: | ---: |
| Development | RandomForest | 99.8631% | 99.6210% | Unavailable | 0.1092% |
| Development | XGBoost | 99.8737% | 99.6500% | Unavailable | 0.0921% |
| PortScan holdout | RandomForest | 44.3611% | 0.1904% | 0.0956% | 0.4775% |
| PortScan holdout | XGBoost | 44.4697% | 0.5315% | 0.2674% | 0.4477% |

XGBoost detected 425 of 158,930 held-out PortScan records, compared with 152
for RandomForest. Its false positives decreased from 609 to 571. XGBoost is
the stronger of these two configurations on this capture. Both missed more
than 99.7% of PortScan records, so this experiment does not support replacing
the production RandomForest. Timings come from one execution on one machine.
