"""Architecture, chargement et identification du modèle."""
# =====================================================================================================
# FICHIER : modules/ml-service/pneumonia_ml/model.py
# RÔLE    : définir le réseau de neurones (CNN), charger le modèle Keras entraîné en vérifiant sa forme, et
#           calculer sa "version" (nom + empreinte SHA-256 du fichier).
# UTILISÉ PAR : train_model.py, onnx_export.py, evaluation.py.
# =====================================================================================================
from __future__ import annotations

import hashlib
import os
from pathlib import Path

os.environ.setdefault("TF_CPP_MIN_LOG_LEVEL", "2")

import keras  # noqa: E402  (après TF_CPP_MIN_LOG_LEVEL pour réduire les logs TensorFlow)
from keras import layers  # noqa: E402

from .preprocessing import IMAGE_SIZE  # noqa: E402


def build_model(image_size: int = IMAGE_SIZE) -> keras.Model:
    """Architecture identique au notebook d'origine (CNN à 3 blocs convolutionnels, sortie sigmoïde)."""
    model = keras.Sequential([
        layers.Input(shape=(image_size, image_size, 3)),
        layers.Conv2D(32, (3, 3), activation="relu"),
        layers.MaxPooling2D((2, 2)),
        layers.Conv2D(64, (3, 3), activation="relu"),
        layers.MaxPooling2D((2, 2)),
        layers.Conv2D(128, (3, 3), activation="relu"),
        layers.MaxPooling2D((2, 2)),
        layers.Flatten(),
        layers.Dense(128, activation="relu"),
        layers.Dropout(0.5),
        layers.Dense(1, activation="sigmoid"),
    ])
    model.compile(optimizer="adam", loss="binary_crossentropy", metrics=["accuracy"])
    return model


def load_classifier(path: Path, image_size: int = IMAGE_SIZE) -> keras.Model:
    """Charge le modèle exporté et vérifie qu'il respecte le contrat attendu par le pipeline."""
    if not path.is_file():
        raise FileNotFoundError(f"Modèle introuvable : {path} (paramètre pipeline.model-path)")
    model = keras.models.load_model(path, compile=False)
    expected_in = (None, image_size, image_size, 3)
    if tuple(model.input_shape) != expected_in:
        raise ValueError(f"Entrée du modèle {model.input_shape}, attendu {expected_in}")
    if tuple(model.output_shape) != (None, 1):
        raise ValueError(f"Sortie du modèle {model.output_shape}, attendu (None, 1) : une probabilité sigmoïde")
    return model


def file_sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as fh:
        for chunk in iter(lambda: fh.read(1 << 20), b""):
            digest.update(chunk)
    return digest.hexdigest()


def model_version(path: Path) -> str:
    """Identifiant court et stable : nom du fichier + début de son empreinte SHA-256."""
    return f"{path.stem}-{file_sha256(path)[:12]}"
