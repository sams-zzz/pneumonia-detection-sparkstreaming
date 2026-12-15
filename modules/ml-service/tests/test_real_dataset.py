"""Tests sur de vraies radiographies et le vrai modèle (ignorés si le dataset ou le modèle n'est pas présent)."""
# =====================================================================================================
# FICHIER : modules/ml-service/tests/test_real_dataset.py
# RÔLE    : test pytest avec le VRAI modèle et de VRAIES radiographies : l'export ONNX donne les mêmes
#           probabilités que Keras, et le modèle détecte bien les pneumonies sur un petit échantillon.
# =====================================================================================================
import numpy as np
import pytest

from conftest import PROJECT_ROOT
from pneumonia_ml.settings import load_settings

SETTINGS = load_settings(PROJECT_ROOT / "config.properties")
TEST_DIR = SETTINGS.dataset_dir / "test"
pytestmark = pytest.mark.skipif(not (TEST_DIR / "NORMAL").is_dir() or not SETTINGS.model_path.is_file(),
                                reason="dataset ou modèle absent")


def sample(label: str, n: int):
    return sorted(p for p in (TEST_DIR / label).iterdir() if p.suffix.lower() in {".jpeg", ".jpg", ".png"})[:n]


def test_onnx_export_of_real_model_matches_keras_on_real_xrays():
    from pneumonia_ml.model import load_classifier
    from pneumonia_ml.onnx_export import keras_to_onnx, verify
    from pneumonia_ml.preprocessing import preprocess_bytes

    files = [(p, "NORMAL") for p in sample("NORMAL", 16)] + [(p, "PNEUMONIA") for p in sample("PNEUMONIA", 16)]
    batch = np.stack([preprocess_bytes(p.read_bytes(), 150)[0] for p, _ in files])
    model = load_classifier(SETTINGS.model_path)
    assert verify(keras_to_onnx(model, {"version": "test"}), model, batch) < 1e-4

    probs = model.predict(batch, verbose=0).ravel()
    labels = ["PNEUMONIA" if p > SETTINGS.threshold else "NORMAL" for p in probs]
    assert set(labels) == {"NORMAL", "PNEUMONIA"}, "le modèle doit produire les deux classes sur cet échantillon"
    hits = sum(lab == "PNEUMONIA" for lab, (_, t) in zip(labels, files) if t == "PNEUMONIA")
    assert hits >= 12, f"rappel PNEUMONIA anormalement bas sur l'échantillon : {hits}/16"
