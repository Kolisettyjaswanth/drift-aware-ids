"""Serve the published offline comparison through a fixed read-only path."""
from pathlib import Path
from typing import TypeVar

from fastapi import HTTPException
from pydantic import BaseModel, Field, FiniteFloat


class Metrics(BaseModel):
    accuracy: FiniteFloat
    precision: FiniteFloat
    recall: FiniteFloat
    f1: FiniteFloat
    false_positive_rate: FiniteFloat | None
    false_negative_rate: FiniteFloat | None
    portscan_recall: FiniteFloat | None
    training_seconds: FiniteFloat
    inference_seconds: FiniteFloat
    confusion_matrix: tuple[tuple[int, int], tuple[int, int]]


class Models(BaseModel):
    RandomForest: Metrics
    XGBoost: Metrics


class Dataset(BaseModel):
    path: str
    sha256: str


class Evaluation(BaseModel):
    protocol: str
    datasets: list[Dataset]
    holdout_capture: str | None = None
    training_rows: int
    testing_rows: int
    feature_count: int
    test_classes: dict[str, int]
    models: Models


class Comparison(BaseModel):
    schema_version: int
    evaluations: tuple[Evaluation, Evaluation]


RESULT = Path("data/processed/model_comparison/latest.json")


Report = TypeVar("Report", bound=BaseModel)


def read_report(path: Path, schema: type[Report]) -> Report:
    try:
        if path.is_symlink() or not path.is_file():
            raise FileNotFoundError(path)
        with path.open("rb") as stream:
            payload = stream.read(262145)
        if len(payload) > 262144:
            raise ValueError("Comparison report exceeds size limit")
        report = schema.model_validate_json(payload)
        if report.schema_version != 1:
            raise ValueError("Unsupported comparison schema")
        return report
    except (OSError, ValueError):
        raise HTTPException(status_code=404, detail="Results unavailable") from None


def read_comparison() -> Comparison:
    return read_report(RESULT, Comparison)


class ControlledEvaluation(Evaluation):
    weighting: str
    decision_rule: str


class OperatingPoint(BaseModel):
    model: str
    policy: str
    threshold: FiniteFloat
    recall: FiniteFloat
    false_positive_rate: FiniteFloat


class Candidate(OperatingPoint):
    metrics: Metrics


class Selection(BaseModel):
    validation_capture: str
    false_positive_cap: FiniteFloat
    criterion: str
    selected: OperatingPoint


class ControlledComparison(BaseModel):
    schema_version: int
    evaluations: tuple[ControlledEvaluation, ControlledEvaluation, ControlledEvaluation, ControlledEvaluation]
    selection: Selection
    candidate: Candidate
    parameters: dict[str, dict]


CONTROLLED_RESULT = RESULT.parent / "controlled" / "latest.json"


def read_controlled_comparison() -> ControlledComparison:
    return read_report(CONTROLLED_RESULT, ControlledComparison)


class AnomalyMetrics(Metrics):
    average_precision: FiniteFloat | None
    roc_auc: FiniteFloat | None


class AnomalyModels(BaseModel):
    RandomForest: AnomalyMetrics
    XGBoost: AnomalyMetrics
    one_class_svm: AnomalyMetrics = Field(alias="One-Class SVM")


class AnomalySelection(BaseModel):
    nu: FiniteFloat
    threshold: FiniteFloat
    recall: FiniteFloat
    false_positive_rate: FiniteFloat


class AnomalyEvaluation(BaseModel):
    protocol: str
    datasets: list[Dataset]
    holdout_capture: str | None
    testing_rows: int
    feature_count: int
    test_classes: dict[str, int]
    models: AnomalyModels
    supervised_training_rows: int
    supervised_weighting: str
    svm_training_rows: int
    fit_capture_counts: dict[str, int]
    validation_capture: str
    validation_classes: dict[str, int]
    selected: AnomalySelection
    support_vectors: int


class AnomalyComparison(BaseModel):
    schema_version: int
    evaluations: tuple[AnomalyEvaluation, AnomalyEvaluation]
    seed: int
    kernel: str
    gamma: str
    preprocessing: str
    selection_rule: str
    score_type: str
    streaming_quality_gate: bool


ANOMALY_RESULT = RESULT.parent / "one_class_svm" / "latest.json"


def read_anomaly_comparison() -> AnomalyComparison:
    return read_report(ANOMALY_RESULT, AnomalyComparison)
