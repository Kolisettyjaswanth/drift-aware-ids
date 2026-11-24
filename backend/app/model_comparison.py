"""Serve the published offline comparison through a fixed read-only path."""
from pathlib import Path

from fastapi import HTTPException
from pydantic import BaseModel, FiniteFloat, ValidationError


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


def read_comparison() -> Comparison:
    try:
        if RESULT.is_symlink() or not RESULT.is_file():
            raise FileNotFoundError(RESULT)
        with RESULT.open("rb") as stream:
            payload = stream.read(65537)
        if len(payload) > 65536:
            raise ValueError("Comparison report exceeds size limit")
        report = Comparison.model_validate_json(payload)
        if report.schema_version != 1:
            raise ValueError("Unsupported comparison schema")
        return report
    except (OSError, ValueError, ValidationError):
        raise HTTPException(status_code=404, detail="Results unavailable") from None
