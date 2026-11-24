import { useEffect, useState } from "react";
import { getJson } from "./api";

type Metrics = {
  accuracy: number;
  precision: number;
  recall: number;
  f1: number;
  false_positive_rate: number | null;
  false_negative_rate: number | null;
  portscan_recall: number | null;
  training_seconds: number;
  inference_seconds: number;
  confusion_matrix: [[number, number], [number, number]];
};
type Evaluation = {
  protocol: string;
  weighting?: string;
  decision_rule?: string;
  datasets: { path: string }[];
  holdout_capture: string | null;
  training_rows: number;
  testing_rows: number;
  feature_count: number;
  test_classes: Record<string, number>;
  models: Record<"RandomForest" | "XGBoost", Metrics>;
};
type Report = { evaluations: Evaluation[] };
type ControlledReport = Report & {
  candidate: {
    model: string;
    policy: string;
    threshold: number;
    recall: number;
    false_positive_rate: number;
    metrics: Metrics;
  };
  selection: { validation_capture: string; false_positive_cap: number; criterion: string };
  parameters: Record<string, Record<string, unknown>>;
};

const metrics = [
  ["Accuracy", "accuracy"], ["Precision", "precision"], ["Recall", "recall"],
  ["F1-score", "f1"], ["False-positive rate", "false_positive_rate"],
  ["False-negative rate", "false_negative_rate"], ["Held-out PortScan recall", "portscan_recall"],
  ["Training time", "training_seconds"], ["Inference time", "inference_seconds"],
] as const;
const models = ["RandomForest", "XGBoost"] as const;
const percent = (value: number) => (value * 100).toFixed(3) + "%";

function interpretation(evaluation: Evaluation) {
  if (!evaluation.holdout_capture) {
    return "The stratified development split measures performance on a random sample from the same dataset.";
  }
  const { RandomForest: forest, XGBoost: boost } = evaluation.models;
  if (boost.portscan_recall === null || forest.portscan_recall === null) {
    return "Held-out PortScan recall is unavailable.";
  }
  const recall = boost.portscan_recall - forest.portscan_recall;
  const summary = recall === 0 ? "Both models detected the same share of PortScan records."
    : `XGBoost detected ${(Math.abs(recall) * 100).toFixed(3)} percentage points ${recall > 0 ? "more" : "fewer"} PortScan records.`;
  if (forest.false_positive_rate === null || boost.false_positive_rate === null) {
    return summary + " The held-out capture has no BENIGN records for a false-positive comparison.";
  }
  return summary + ` The false-positive rate on held-out BENIGN records was ${percent(forest.false_positive_rate)} for RandomForest and ${percent(boost.false_positive_rate)} for XGBoost.`;
}

function useReport<T>(path: string) {
  const [report, setReport] = useState<T | null>();
  useEffect(() => {
    const controller = new AbortController();
    getJson<T>(path, controller.signal)
      .then(result => { if (!controller.signal.aborted) setReport(result); })
      .catch(() => { if (!controller.signal.aborted) setReport(null); });
    return () => controller.abort();
  }, [path]);
  return report;
}

function EvaluationPanel({ evaluation }: { evaluation: Evaluation }) {
  return <section className="panel comparison-panel">
      <h3>{evaluation.protocol}</h3>
      <p>{evaluation.weighting ?? "RandomForest balanced subsample weights · XGBoost unit weights"} · {evaluation.decision_rule ?? "Estimator default (~0.5)"}</p>
      <p>{evaluation.training_rows.toLocaleString()} training rows · {evaluation.testing_rows.toLocaleString()} test rows · {evaluation.feature_count} features</p>
      <p>{(evaluation.test_classes["0"] ?? 0).toLocaleString()} BENIGN · {(evaluation.test_classes["1"] ?? 0).toLocaleString()} ATTACK in the test split</p>
      {evaluation.holdout_capture && <p>Held-out capture <code>{evaluation.holdout_capture}</code></p>}
      <p>Inputs {evaluation.datasets.map(dataset => <code key={dataset.path}>{dataset.path} </code>)}</p>
      <div className="table-scroll">
        <table aria-label={evaluation.protocol + " metrics"}>
          <thead><tr><th scope="col">Metric</th>{models.map(model => <th scope="col" key={model}>{model}</th>)}</tr></thead>
          <tbody>{metrics.filter(([, key]) => key !== "portscan_recall" || evaluation.holdout_capture).map(([label, key]) =>
            <tr key={key}><th scope="row">{label}</th>{models.map(model => {
              const value = evaluation.models[model][key];
              return <td key={model}>{value === null ? "Unavailable" : key.endsWith("_seconds") ? value.toFixed(3) + " s" : percent(value)}</td>;
            })}</tr>)}</tbody>
        </table>
      </div>
      <div className="comparison-matrices">{models.map(model => <div className="table-scroll" key={model}>
        <table>
          <caption>{model} confusion matrix</caption>
          <thead><tr><th scope="col">Actual class</th><th scope="col">Predicted BENIGN</th><th scope="col">Predicted ATTACK</th></tr></thead>
          <tbody>{evaluation.models[model].confusion_matrix.map((row, index) => <tr key={index}>
            <th scope="row">{index === 0 ? "BENIGN" : "ATTACK"}</th>
            {row.map((value, column) => <td key={column}>{value.toLocaleString()}</td>)}
          </tr>)}</tbody>
        </table>
      </div>)}</div>
      <p>{interpretation(evaluation)}</p>
    </section>;
}

const chartMetrics = [
  ["PortScan recall", "portscan_recall"],
  ["Training time", "training_seconds"],
  ["F1-score", "f1"],
  ["False-positive rate", "false_positive_rate"],
] as const;

function Candidate({ original, controlled }: { original?: Evaluation; controlled: ControlledReport }) {
  const { candidate, selection } = controlled;
  const matched = controlled.evaluations.find(evaluation =>
    evaluation.holdout_capture && evaluation.weighting === candidate.policy);
  const series = [
    ...models.flatMap(model => original ? [{ label: `Original ${model}`, metrics: original.models[model] }] : []),
    ...models.flatMap(model => matched ? [{ label: `Matched ${model}`, metrics: matched.models[model] }] : []),
    { label: `Candidate ${candidate.model}`, metrics: candidate.metrics },
  ];
  const matrix = candidate.metrics.confusion_matrix;
  const baseline = original?.models[candidate.model as typeof models[number]];
  return <section className="panel comparison-panel">
    <h3>PortScan holdout operating point</h3>
    <p>{candidate.model} · {candidate.policy} · Threshold {candidate.threshold.toPrecision(7)} · Selected on {selection.validation_capture}</p>
    <p>Validation recall {percent(candidate.recall)} · Validation false-positive rate {percent(candidate.false_positive_rate)} · Validation cap {percent(selection.false_positive_cap)}</p>
    <p>Holdout recall {candidate.metrics.portscan_recall === null ? "Unavailable" : percent(candidate.metrics.portscan_recall)} · {matrix[1][1].toLocaleString()} PortScan detections · {matrix[0][1].toLocaleString()} false positives · Holdout FPR {candidate.metrics.false_positive_rate === null ? "Unavailable" : percent(candidate.metrics.false_positive_rate)}</p>
    {baseline && <p>Original {candidate.model} detected {baseline.confusion_matrix[1][1].toLocaleString()} PortScan records and produced {baseline.confusion_matrix[0][1].toLocaleString()} false positives.</p>}
    <p>The threshold was selected on a training-side capture and applied to the previously examined holdout after refitting. Exploratory holdout sweeps are saved in the experiment report.</p>
    <div className="comparison-matrices">
      {chartMetrics.map(([label, key]) => {
        const maximum = Math.max(...series.map(entry => entry.metrics[key] ?? 0), Number.EPSILON);
        return <figure className="comparison-chart" key={key}>
          <figcaption>{label}</figcaption>
          {series.map(entry => {
            const value = entry.metrics[key];
            return <div key={entry.label}>
              <span>{entry.label}</span>
              <strong>{value === null ? "Unavailable" : key === "training_seconds" ? value.toFixed(2) + " s" : percent(value)}</strong>
              <div className="chart-track" aria-hidden="true"><span style={{ width: `${100 * (value ?? 0) / maximum}%` }} /></div>
            </div>;
          })}
        </figure>;
      })}
    </div>
    <p>Candidate confusion matrix (BENIGN, ATTACK) [[{matrix[0].join(", ")}], [{matrix[1].join(", ")}]] · Fit {candidate.metrics.training_seconds.toFixed(2)} s · Score {candidate.metrics.inference_seconds.toFixed(3)} s</p>
  </section>;
}

export default function ModelComparison() {
  const original = useReport<Report>("/api/model-comparison");
  const anomaly = useReport<AnomalyReport>("/api/model-comparison/one-class-svm");
  const controlled = useReport<ControlledReport>("/api/model-comparison/controlled");
  return <div className="workspace">
    <h1>Model Comparison</h1>
    <h2>One-Class SVM experiment</h2>
    {anomaly === undefined && <p role="status">Loading anomaly detection results…</p>}
    {anomaly === null && <p role="status">Results unavailable</p>}
    {anomaly && <AnomalyComparison report={anomaly} />}
    {controlled && <Candidate original={original?.evaluations.find(e => e.holdout_capture)} controlled={controlled} />}
    <h2>Controlled weighting</h2>
    {controlled === undefined && <p role="status">Loading controlled comparison…</p>}
    {controlled === null && <p role="status">Results unavailable</p>}
    {controlled?.evaluations.map(e => <EvaluationPanel key={e.protocol + e.weighting} evaluation={e} />)}
    {controlled && <details className="technical"><summary>Controlled model configurations</summary>
      <pre className="table-scroll">{JSON.stringify(controlled.parameters, null, 2)}</pre>
    </details>}
    <h2>Original comparison</h2>
    {original === undefined && <p role="status">Loading original comparison…</p>}
    {original === null && <p role="status">Results unavailable</p>}
    {original?.evaluations.map(e => <EvaluationPanel key={e.protocol} evaluation={e} />)}
  </div>;
}

const anomalyModels = [...models, "One-Class SVM"] as const;
type AnomalyMetrics = Metrics & { average_precision: number | null; roc_auc: number | null };
type AnomalyReport = {
  kernel: string;
  gamma: string;
  seed: number;
  score_type: string;
  selection_rule: string;
  streaming_quality_gate: boolean;
  evaluations: {
    protocol: string;
    holdout_capture: string | null;
    testing_rows: number;
    feature_count: number;
    supervised_training_rows: number;
    supervised_weighting: string;
    svm_training_rows: number;
    validation_capture: string;
    selected: { nu: number; threshold: number; recall: number; false_positive_rate: number };
    models: Record<typeof anomalyModels[number], AnomalyMetrics>;
  }[];
};

function AnomalyComparison({ report }: { report: AnomalyReport }) {
  return <>
    <p>RandomForest and XGBoost learn from BENIGN and ATTACK records. One-Class SVM learns only from BENIGN records and flags anomalies for investigation.</p>
    {report.evaluations.map(evaluation => {
      const { selected } = evaluation;
      return <section className="panel comparison-panel anomaly-panel" key={evaluation.protocol}>
        <h3>{evaluation.protocol}</h3>
        <p>{evaluation.testing_rows.toLocaleString()} shared test rows · {evaluation.feature_count} features · {evaluation.supervised_training_rows.toLocaleString()} supervised training rows · {evaluation.svm_training_rows.toLocaleString()} BENIGN-only SVM training rows</p>
        <p>Supervised weighting: {evaluation.supervised_weighting}. SVM: {report.kernel} kernel, gamma {report.gamma}, ν {selected.nu}, seed {report.seed}. Median imputation and scaling were fitted on the BENIGN sample.</p>
        <p>SVM threshold {selected.threshold.toPrecision(7)} selected on {evaluation.validation_capture} · Validation recall {percent(selected.recall)} · Validation FPR {percent(selected.false_positive_rate)}</p>
        <p>{report.score_type}. {report.selection_rule}.</p>
        <div className="table-scroll">
          <table>
            <thead><tr><th scope="col">Metric</th>{anomalyModels.map(name => <th scope="col" key={name}>{name}</th>)}</tr></thead>
            <tbody>
              {[...metrics, ["Average precision", "average_precision"], ["ROC-AUC", "roc_auc"]]
                .filter(([, key]) => key !== "portscan_recall" || evaluation.holdout_capture)
                .map(([label, key]) => <tr key={key}><th scope="row">{label}</th>{anomalyModels.map(name => {
                  const value = evaluation.models[name][key as Exclude<keyof AnomalyMetrics, "confusion_matrix">];
                  return <td key={name}>{value === null ? "Unavailable" : key.endsWith("_seconds") ? value.toFixed(3) + " s" : percent(value)}</td>;
                })}</tr>)}
              {evaluation.holdout_capture && <tr><th scope="row">PortScan detected / missed</th>{anomalyModels.map(name => {
                const [missed, detected] = evaluation.models[name].confusion_matrix[1];
                return <td key={name}>{detected.toLocaleString()} / {missed.toLocaleString()}</td>;
              })}</tr>}
            </tbody>
          </table>
        </div>
        {evaluation.holdout_capture && <div className="comparison-matrices">
          {([["PortScan recall", "portscan_recall"], ["False-positive rate", "false_positive_rate"]] as const).map(([label, key]) => {
            const maximum = Math.max(...anomalyModels.map(name => evaluation.models[name][key] ?? 0), Number.EPSILON);
            return <figure className="comparison-chart" key={key}>
              <figcaption>{label}</figcaption>
              {anomalyModels.map(name => {
                const value = evaluation.models[name][key];
                return <div key={name}>
                  <span>{name}</span><strong>{value === null ? "Unavailable" : percent(value)}</strong>
                  <div className="chart-track" aria-hidden="true"><span style={{ width: `${100 * (value ?? 0) / maximum}%` }} /></div>
                </div>;
              })}
            </figure>;
          })}
        </div>}
        <div className="comparison-matrices">{anomalyModels.map(name => <div className="table-scroll" key={name}>
          <table>
            <caption>{name} confusion matrix</caption>
            <thead><tr><th scope="col">Actual class</th><th scope="col">Predicted normal</th><th scope="col">Predicted positive</th></tr></thead>
            <tbody>{evaluation.models[name].confusion_matrix.map((row, index) => <tr key={index}>
              <th scope="row">{index === 0 ? "BENIGN" : "ATTACK"}</th>
              {row.map((value, column) => <td key={column}>{value.toLocaleString()}</td>)}
            </tr>)}</tbody>
          </table>
        </div>)}</div>
        {evaluation.holdout_capture && <p>{report.streaming_quality_gate
          ? "The candidate met the offline quality gate on this previously examined capture."
          : "The candidate failed the offline quality gate. Streaming continues to use the production RandomForest."} Results from a single previously examined capture have limited reach.</p>}
      </section>;
    })}
  </>;
}
