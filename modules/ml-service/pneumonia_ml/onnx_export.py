"""Export du modèle Keras au format ONNX, pour que le Consumer Scala l'exécute lui-même (ONNX Runtime Java).

Pourquoi ONNX : c'est un format standard et portable. Un modèle entraîné en Python (Keras) peut être exécuté
dans la JVM du Consumer Spark grâce à la librairie `onnxruntime` (dépendance du module consumer). Il n'y a donc
plus de service à appeler pendant le streaming : le Consumer charge le fichier .onnx et prédit lui-même.

Comment : le CNN du projet n'utilise que des couches simples (Conv2D, MaxPooling2D, Flatten, Dense, Dropout).
On traduit chaque couche en opérations ONNX standard, avec les poids appris, puis on VÉRIFIE que le modèle ONNX
donne les mêmes probabilités que Keras. Si ce n'est pas le cas, rien n'est exporté.
Cette traduction directe évite tf2onnx, dont la compatibilité avec Keras 3 / TensorFlow 2.20 est fragile.

Contrat du fichier produit (lu par consumer.OnnxModel) :
    entrée  "input"       float32 [n, taille, taille, 3]  (NHWC, RGB, pixels / 255 : comme Keras)
    sortie  "probability" float32 [n, 1]                  (sigmoïde = P(PNEUMONIA))
    métadonnées : version, class_names, threshold, image_size, preprocessing, source_model
"""
# =====================================================================================================
# FICHIER : modules/ml-service/pneumonia_ml/onnx_export.py
# RÔLE    : convertir models/classifier.keras en models/classifier.onnx, couche par couche, vérifier que
#           les deux donnent les mêmes probabilités, puis écrire le fichier de façon atomique.
# UTILISÉ PAR : train_model.py export (scripts/export-model.ps1) ; testé par tests/test_onnx_export.py.
# =====================================================================================================
from __future__ import annotations

import os
from pathlib import Path

import numpy as np
import onnx
from onnx import TensorProto, helper, numpy_helper

# opset lisible par onnxruntime Java 1.19 (dépendance du Consumer) ; les opérations utilisées existent depuis longtemps.
TARGET_OPSET = 17
INPUT_NAME = "input"
OUTPUT_NAME = "probability"
SUPPORTED_ACTIVATIONS = {"linear": None, "relu": "Relu", "sigmoid": "Sigmoid"}


class UnsupportedLayerError(ValueError):
    pass


def keras_to_onnx(model, metadata: dict[str, str]) -> onnx.ModelProto:
    """Traduit un modèle Keras séquentiel (Conv2D / MaxPooling2D / Flatten / Dense / Dropout) en graphe ONNX."""
    _, height, width, channels = model.input_shape
    nodes, initializers = [], []
    counter = iter(range(10_000))

    def name(prefix: str) -> str:
        return f"{prefix}_{next(counter)}"

    def const(array: np.ndarray, prefix: str) -> str:
        n = name(prefix)
        initializers.append(numpy_helper.from_array(np.ascontiguousarray(array), n))
        return n

    def activation(x: str, act: str) -> str:
        if act not in SUPPORTED_ACTIVATIONS:
            raise UnsupportedLayerError(f"Activation '{act}' non prise en charge")
        op = SUPPORTED_ACTIVATIONS[act]
        if op is None:
            return x
        out = name(op.lower())
        nodes.append(helper.make_node(op, [x], [out]))
        return out

    # Keras travaille en NHWC (canaux à la fin), les opérateurs ONNX Conv/MaxPool en NCHW.
    current = name("nchw")
    nodes.append(helper.make_node("Transpose", [INPUT_NAME], [current], perm=[0, 3, 1, 2]))
    layout = "NCHW"

    for layer in model.layers:
        kind = layer.__class__.__name__
        cfg = layer.get_config()
        if kind in ("InputLayer", "Dropout"):  # Dropout ne fait rien en inférence
            continue
        if kind == "Conv2D":
            _require(layout == "NCHW", "Conv2D après Flatten")
            _require(cfg.get("data_format", "channels_last") == "channels_last", "Conv2D channels_first")
            _require(cfg.get("groups", 1) == 1, "Conv2D groupée")
            kernel, bias = layer.get_weights() if cfg["use_bias"] else (layer.get_weights()[0], None)
            w = const(np.transpose(kernel, (3, 2, 0, 1)).astype(np.float32), "conv_w")  # HWIO -> OIHW
            inputs = [current, w] + ([const(bias.astype(np.float32), "conv_b")] if bias is not None else [])
            out = name("conv")
            nodes.append(helper.make_node(
                "Conv", inputs, [out], kernel_shape=list(cfg["kernel_size"]), strides=list(cfg["strides"]),
                dilations=list(cfg["dilation_rate"]), **_padding(cfg["padding"])))
            current = activation(out, cfg["activation"])
        elif kind == "MaxPooling2D":
            _require(layout == "NCHW", "MaxPooling2D après Flatten")
            pool = list(cfg["pool_size"])
            strides = list(cfg["strides"] or pool)
            out = name("maxpool")
            nodes.append(helper.make_node("MaxPool", [current], [out], kernel_shape=pool, strides=strides,
                                          **_padding(cfg["padding"])))
            current = out
        elif kind == "Flatten":
            # Keras aplatit dans l'ordre (hauteur, largeur, canaux) : on revient en NHWC avant d'aplatir,
            # sinon les poids de la couche Dense suivante seraient appliqués aux mauvaises valeurs.
            nhwc = name("nhwc")
            nodes.append(helper.make_node("Transpose", [current], [nhwc], perm=[0, 2, 3, 1]))
            out = name("flatten")
            nodes.append(helper.make_node("Flatten", [nhwc], [out], axis=1))
            current, layout = out, "FLAT"
        elif kind == "Dense":
            _require(layout == "FLAT", "Dense avant Flatten")
            weights = layer.get_weights()
            w = const(weights[0].astype(np.float32), "dense_w")
            matmul = name("matmul")
            nodes.append(helper.make_node("MatMul", [current, w], [matmul]))
            out = matmul
            if cfg["use_bias"]:
                out = name("dense")
                nodes.append(helper.make_node("Add", [matmul, const(weights[1].astype(np.float32), "dense_b")], [out]))
            current = activation(out, cfg["activation"])
        else:
            raise UnsupportedLayerError(f"Couche {kind} non prise en charge par l'export ONNX du projet")

    _require(layout == "FLAT", "le modèle doit se terminer par des couches Dense")
    nodes.append(helper.make_node("Identity", [current], [OUTPUT_NAME]))
    graph = helper.make_graph(
        nodes, "pneumonia_cnn",
        [helper.make_tensor_value_info(INPUT_NAME, TensorProto.FLOAT, ["n", height, width, channels])],
        [helper.make_tensor_value_info(OUTPUT_NAME, TensorProto.FLOAT, ["n", model.output_shape[-1]])],
        initializers)
    onnx_model = helper.make_model(graph, opset_imports=[helper.make_opsetid("", TARGET_OPSET)],
                                   producer_name="pneumonia-ml-service")
    onnx_model.ir_version = 8  # lisible par onnxruntime 1.19 (Java)
    for key, value in metadata.items():
        prop = onnx_model.metadata_props.add()
        prop.key, prop.value = key, str(value)
    onnx.checker.check_model(onnx_model)
    return onnx_model


def verify(onnx_model: onnx.ModelProto, model, samples: np.ndarray, atol: float = 1e-4) -> float:
    """Écart maximal entre les probabilités ONNX Runtime et Keras ; lève une erreur au-delà de `atol`."""
    import onnxruntime as ort

    session = ort.InferenceSession(onnx_model.SerializeToString(), providers=["CPUExecutionProvider"])
    onnx_probs = session.run([OUTPUT_NAME], {INPUT_NAME: samples.astype(np.float32)})[0]
    keras_probs = np.asarray(model.predict(samples, verbose=0))
    diff = float(np.max(np.abs(onnx_probs - keras_probs)))
    if diff > atol:
        raise RuntimeError(f"Le modèle ONNX diffère de Keras (écart max {diff:.2e} > {atol}) : export annulé")
    return diff


def save_atomic(onnx_model: onnx.ModelProto, path: Path) -> None:
    """Écrit puis renomme : le Consumer (qui recharge le modèle quand le fichier change) ne lit jamais un
    fichier à moitié écrit."""
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(f".{path.name}.tmp")
    tmp.write_bytes(onnx_model.SerializeToString())
    os.replace(tmp, path)


def _padding(mode: str) -> dict:
    if mode == "valid":
        return {"pads": [0, 0, 0, 0]}
    if mode == "same":
        return {"auto_pad": "SAME_UPPER"}  # Keras/TF "same" ajoute le surplus en bas / à droite
    raise UnsupportedLayerError(f"padding '{mode}' non pris en charge")


def _require(condition: bool, what: str) -> None:
    if not condition:
        raise UnsupportedLayerError(f"Structure non prise en charge : {what}")
