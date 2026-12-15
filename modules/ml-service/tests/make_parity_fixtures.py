"""Génère les fichiers de test du Consumer Scala (modules/consumer/src/test/resources/).

    python modules/ml-service/tests/make_parity_fixtures.py

1. parity/ : des images d'entrée variées (JPEG gris et couleur, PNG gris / palette / RGBA, agrandissement et
   réduction) et, pour chacune, le résultat EXACT du prétraitement Python (Pillow) enregistré en PNG sans perte.
   Le test Scala PreprocessingParitySpec vérifie que consumer.ImagePreprocessing donne les mêmes pixels.
2. test-model.onnx : un tout petit modèle ONNX qui respecte le contrat du vrai modèle (entrée [n,150,150,3],
   sortie [n,1], mêmes métadonnées). Sa "prédiction" est simple : probabilité élevée pour une image claire,
   faible pour une image sombre. Il sert aux tests d'intégration du Consumer, sans le vrai modèle (lourd).
"""
# =====================================================================================================
# FICHIER : modules/ml-service/tests/make_parity_fixtures.py
# RÔLE    : script (pas un test) qui fabrique les fichiers de test du Consumer Scala : images de référence
#           Pillow (parity/) et petit modèle ONNX de test (test-model.onnx). À relancer seulement si besoin.
# =====================================================================================================
from __future__ import annotations

import sys
from pathlib import Path

import numpy as np
import onnx
from onnx import TensorProto, helper
from PIL import Image

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent))
from pneumonia_ml.preprocessing import to_uint8_array  # noqa: E402

RESOURCES = HERE.parents[2] / "modules" / "consumer" / "src" / "test" / "resources"
SIZE = 150


def _texture(h: int, w: int, channels: int, rng: np.random.Generator) -> np.ndarray:
    """Dégradés + bruit : assez de détails pour que la moindre différence de redimensionnement se voie."""
    y, x = np.mgrid[0:h, 0:w]
    base = 128 + 90 * np.sin(x / 17.0) * np.cos(y / 11.0)
    img = base[..., None] + rng.normal(0, 30, (h, w, channels))
    return np.clip(img, 0, 255).astype(np.uint8)


def make_parity_images() -> None:
    out = RESOURCES / "parity"
    out.mkdir(parents=True, exist_ok=True)
    rng = np.random.default_rng(42)
    cases = {
        "gray_420x350.jpeg": Image.fromarray(_texture(350, 420, 1, rng)[..., 0], "L"),
        "rgb_333x500.jpeg": Image.fromarray(_texture(500, 333, 3, rng), "RGB"),
        "gray_upscale_120x130.png": Image.fromarray(_texture(130, 120, 1, rng)[..., 0], "L"),
        "palette_260x210.png": Image.fromarray(_texture(210, 260, 3, rng), "RGB").convert("P", palette=Image.Palette.ADAPTIVE),
        "rgba_200x180.png": Image.fromarray(np.dstack([_texture(180, 200, 3, rng), _texture(180, 200, 1, rng)]), "RGBA"),
    }
    for name, img in cases.items():
        path = out / name
        img.save(path, quality=90) if name.endswith(".jpeg") else img.save(path)
        expected = to_uint8_array(Image.open(path), SIZE)  # le prétraitement Python de référence
        Image.fromarray(expected, "RGB").save(out / f"{name}.expected.png")
        print(f"{path.relative_to(RESOURCES)} -> {name}.expected.png")


def make_test_model() -> None:
    """probabilité = sigmoïde(40 * (moyenne des pixels - 0,5)) : ~1 pour une image blanche, ~0 pour une noire."""
    nodes = [
        helper.make_node("ReduceMean", ["input"], ["mean"], axes=[1, 2, 3], keepdims=1),
        helper.make_node("Reshape", ["mean", "shape"], ["mean2d"]),
        helper.make_node("Sub", ["mean2d", "half"], ["centered"]),
        helper.make_node("Mul", ["centered", "gain"], ["logit"]),
        helper.make_node("Sigmoid", ["logit"], ["probability"]),
    ]
    inits = [
        helper.make_tensor("shape", TensorProto.INT64, [2], [-1, 1]),
        helper.make_tensor("half", TensorProto.FLOAT, [], [0.5]),
        helper.make_tensor("gain", TensorProto.FLOAT, [], [40.0]),
    ]
    graph = helper.make_graph(
        nodes, "test_model",
        [helper.make_tensor_value_info("input", TensorProto.FLOAT, ["n", SIZE, SIZE, 3])],
        [helper.make_tensor_value_info("probability", TensorProto.FLOAT, ["n", 1])], inits)
    model = helper.make_model(graph, opset_imports=[helper.make_opsetid("", 17)])
    model.ir_version = 8
    for key, value in {"version": "test-model", "threshold": "0.5", "image_size": str(SIZE),
                       "class_names": "NORMAL,PNEUMONIA"}.items():
        prop = model.metadata_props.add()
        prop.key, prop.value = key, value
    onnx.checker.check_model(model)
    onnx.save(model, RESOURCES / "test-model.onnx")
    print("test-model.onnx")


if __name__ == "__main__":
    make_parity_images()
    make_test_model()
