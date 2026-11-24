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
  datasets: { path: string }[];
  holdout_capture: string | null;
  training_rows: number;
  testing_rows: number;
  feature_count: number;
  test_classes: Record<string, number>;
  models: Record<"RandomForest" | "XGBoost", Metrics>;
};
type Report = { evaluations: Evaluation[] };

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

export default function ModelComparison() {
  const [report, setReport] = useState<Report | null>();
  useEffect(() => {
    const controller = new AbortController();
    getJson<Report>("/api/model-comparison", controller.signal)
      .then(result => { if (!controller.signal.aborted) setReport(result); })
      .catch(() => { if (!controller.signal.aborted) setReport(null); });
    return () => controller.abort();
  }, []);

  return <div className="workspace">
    <h1>Model Comparison</h1>
    {report === undefined && <p role="status">Loading comparison…</p>}
    {report === null && <p role="status">Results unavailable</p>}
    {report?.evaluations.map(evaluation => <section className="panel comparison-panel" key={evaluation.protocol}>
      <h2>{evaluation.protocol}</h2>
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
    </section>)}
  </div>;
}
