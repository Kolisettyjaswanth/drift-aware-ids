from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

import numpy as np
import pandas as pd
from fastapi import HTTPException

from backend.app.model_comparison import read_anomaly_comparison
from src.training.one_class_comparison import (
    HOLDOUT, VALIDATION, anomaly_scores, build_model, map_native, sample_benign, select_model,
    verify_development_separation,
)


class OneClassComparisonTests(unittest.TestCase):
    def setUp(self):
        self.pool = pd.DataFrame({
            "SourceFile": ["a", "a", "a", "b", "b", "b", VALIDATION, VALIDATION],
            "Label": ["BENIGN", "BENIGN", "attack", "BENIGN", "BENIGN", "attack", "BENIGN", "attack"],
            "Target": [0, 0, 1, 0, 0, 1, 0, 1],
            "feature": [0., 1., 30., 2., 3., 30., 100., 200.],
        })

    def test_sampling_is_deterministic_benign_only_and_capture_balanced(self):
        with patch("src.training.one_class_comparison.SAMPLE_SIZE", 2):
            fit, validation = sample_benign(self.pool)
            again, _ = sample_benign(self.pool)
            pd.testing.assert_frame_equal(fit, again)
            self.assertEqual(set(fit.SourceFile), {"a", "b"})
            self.assertEqual(set(fit.Label), {"BENIGN"})
            self.assertEqual(set(validation.SourceFile), {VALIDATION})
            self.pool.loc[0, "SourceFile"] = HOLDOUT
            with self.assertRaisesRegex(ValueError, "provenance"):
                sample_benign(self.pool)

    def test_preprocessing_and_threshold_selection_use_only_their_respective_partitions(self):
        with patch("src.training.one_class_comparison.SAMPLE_SIZE", 4):
            fit, validation = sample_benign(self.pool)
        fit = fit.copy()
        fit.loc[0, "feature"] = np.nan
        model, selected, _ = select_model(fit, validation, ["feature"])
        self.assertEqual(model["imputer"].statistics_[0], 2)
        self.assertEqual(model["scaler"].mean_[0], 2)
        self.assertLessEqual(selected["false_positive_rate"], 0.01)
        with self.assertRaisesRegex(ValueError, "overlap"):
            verify_development_separation(fit, validation, self.pool.iloc[[-1]], ["feature"])

    def test_native_label_mapping_and_score_direction(self):
        frame = pd.DataFrame({"feature": np.linspace(-1, 1, 100)})
        fitted = build_model(0.05).fit(frame)
        check = pd.DataFrame({"feature": [0.1, 100.]})
        scores = anomaly_scores(fitted, check)
        np.testing.assert_array_equal(map_native([1, -1, 1]), [0, 1, 0])
        np.testing.assert_array_equal(map_native(fitted.predict(check)), scores > 0)
        self.assertGreater(scores[1], scores[0])

    def test_missing_and_malformed_evidence(self):
        with tempfile.TemporaryDirectory() as directory:
            report = Path(directory) / "latest.json"
            with patch("backend.app.model_comparison.ANOMALY_RESULT", report):
                for contents in (None, "[", '{"schema_version":1,"evaluations":[]}'):
                    if contents is not None:
                        report.write_text(contents)
                    with self.assertRaises(HTTPException) as error:
                        read_anomaly_comparison()
                    self.assertEqual(error.exception.status_code, 404)
