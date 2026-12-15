"""Export Keras -> ONNX : le fichier lu par le Consumer Scala doit donner les mêmes probabilités que Keras."""
# =====================================================================================================
# FICHIER : modules/ml-service/tests/test_onnx_export.py
# RÔLE    : tests pytest de l'export ONNX : mêmes probabilités que Keras, contrat et métadonnées corrects,
#           couche non gérée refusée, commande "train_model.py export" complète.
# =====================================================================================================
import json
import os

import numpy as np
import onnx
import onnxruntime as ort
import pytest

keras = pytest.importorskip("keras")

from pneumonia_ml.model import build_model  # noqa: E402
from pneumonia_ml.onnx_export import (INPUT_NAME, OUTPUT_NAME, UnsupportedLayerError, keras_to_onnx,  # noqa: E402
                                      save_atomic, verify)


@pytest.fixture(scope="module")
def model():
    keras.utils.set_random_seed(0)
    return build_model(150)  # même architecture que le modèle du projet (poids aléatoires)


def test_onnx_matches_keras(model):
    x = np.random.default_rng(1).random((6, 150, 150, 3), dtype=np.float32)
    onnx_model = keras_to_onnx(model, {"version": "t"})
    assert verify(onnx_model, model, x, atol=1e-5) < 1e-5


def test_contract_and_metadata(model, tmp_path):
    meta = {"version": "v1", "threshold": "0.5", "image_size": "150", "class_names": "NORMAL,PNEUMONIA"}
    path = tmp_path / "m.onnx"
    save_atomic(keras_to_onnx(model, meta), path)
    assert not list(tmp_path.glob(".*.tmp")), "pas de fichier temporaire restant"
    loaded = onnx.load(path)
    assert {p.key: p.value for p in loaded.metadata_props} == meta
    assert loaded.opset_import[0].version == 17
    sess = ort.InferenceSession(str(path), providers=["CPUExecutionProvider"])
    assert sess.get_inputs()[0].name == INPUT_NAME and sess.get_inputs()[0].shape[1:] == [150, 150, 3]
    out = sess.run([OUTPUT_NAME], {INPUT_NAME: np.zeros((3, 150, 150, 3), np.float32)})[0]
    assert out.shape == (3, 1) and ((out >= 0) & (out <= 1)).all()


def test_unsupported_layer_is_refused():
    m = keras.Sequential([keras.layers.Input((32, 32, 3)), keras.layers.BatchNormalization(),
                          keras.layers.Flatten(), keras.layers.Dense(1, activation="sigmoid")])
    with pytest.raises(UnsupportedLayerError):
        keras_to_onnx(m, {})


def test_export_command_end_to_end(model, tmp_path):
    """train_model.py export : lit config.properties, exporte, vérifie et écrit un rapport."""
    import train_model

    (tmp_path / "models").mkdir()
    model.save(tmp_path / "models" / "classifier.keras")
    (tmp_path / "config.properties").write_text(
        "pipeline.dataset-dir=absent\nml.threshold=0.5\n", encoding="utf-8")
    os.environ["PIPELINE_CONFIG"] = str(tmp_path / "config.properties")
    try:
        assert train_model.main(["export"]) == 0
    finally:
        del os.environ["PIPELINE_CONFIG"]
    meta = {p.key: p.value for p in onnx.load(tmp_path / "models" / "classifier.onnx").metadata_props}
    assert meta["threshold"] == "0.5" and meta["image_size"] == "150" and meta["class_names"] == "NORMAL,PNEUMONIA"
    assert meta["version"].startswith("classifier-")
    report = json.loads((tmp_path / "artifacts" / "export_classifier.json").read_text(encoding="utf-8"))
    assert report["verification"]["max_abs_diff_keras_vs_onnx"] < 1e-4
