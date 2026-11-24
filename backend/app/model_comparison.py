"""Serve the published offline comparison through a fixed read-only path."""
from pathlib import Path
from typing import TypeVar

from fastapi import HTTPException
from pydantic import BaseModel, FiniteFloat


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
