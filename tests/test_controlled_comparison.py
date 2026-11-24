import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

import numpy as np
import pandas as pd
from fastapi import HTTPException

from backend.app.model_comparison import read_controlled_comparison
from src.training.controlled_comparison import (
    HOLDOUT, MODELS, POLICIES, VALIDATION, pipeline, select_threshold,
    training_weights, validation_split,
)


class ControlledComparisonTests(unittest.TestCase):
    def test_identical_sample_weight_formula_with_no_estimator_reweighting(self):
        labels = np.array([0, 0, 0, 1])
        np.testing.assert_array_equal(training_weights(labels, POLICIES[0]), [1, 1, 1, 1])
        np.testing.assert_allclose(training_weights(labels, POLICIES[1]), [2/3, 2/3, 2/3, 2])
        self.assertIsNone(pipeline(MODELS[0])["classifier"].class_weight)
        self.assertEqual(pipeline(MODELS[1])["classifier"].scale_pos_weight, 1)

    def test_validation_holds_out_entire_training_side_capture_and_rejects_test_capture(self):
        train = pd.DataFrame({
            "SourceFile": ["other", VALIDATION, "other", VALIDATION],
            "Target": [0, 0, 1, 1],
        })
        fit, selection = validation_split(train)
        self.assertEqual(set(fit.SourceFile), {"other"})
        self.assertEqual(set(selection.SourceFile), {VALIDATION})
        train.loc[0, "SourceFile"] = HOLDOUT
        with self.assertRaisesRegex(ValueError, "PortScan"):
            validation_split(train)

    def test_threshold_respects_cap_and_prefers_fewer_false_positives(self):
        labels = np.array([0] * 100 + [1, 1, 1])
        scores = np.array([0.2] * 99 + [0.6, 0.9, 0.8, 0.3])
        self.assertEqual(select_threshold(labels, scores), (0.3, 1.0, 0.01))
        scores[-1] = 0.1
        self.assertEqual(select_threshold(labels, scores), (0.8, 2/3, 0.0))

    def test_controlled_evidence_missing_or_malformed(self):
        with tempfile.TemporaryDirectory() as directory:
            evidence = Path(directory) / "latest.json"
            with patch("backend.app.model_comparison.CONTROLLED_RESULT", evidence):
                for payload in (None, "[", '{"schema_version":1,"evaluations":[]}'):
                    with self.subTest(payload=payload):
                        if payload is not None:
                            evidence.write_text(payload)
                        with self.assertRaises(HTTPException) as result:
                            read_controlled_comparison()
                        self.assertEqual(result.exception.status_code, 404)
                        self.assertEqual(result.exception.detail, "Results unavailable")
