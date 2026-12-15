"""Prétraitement de référence, utilisé à l'entraînement et à l'évaluation (Python).

Il reproduit exactement le notebook d'origine (Kaggle yahiaag/pneum-detect) :

    img = Image.open(io.BytesIO(content)).convert('RGB')
    img = img.resize((150, 150))            # filtre par défaut de Pillow pour une image RGB : BICUBIC
    X = np.array(images).astype('float32') / 255.0

Pendant le streaming, c'est le Consumer Scala qui prépare les images (consumer.ImagePreprocessing) avant
de les donner au modèle ONNX. Il reproduit CE code à l'identique (même conversion RGB, même redimensionnement
bicubique que Pillow, même division par 255) : le test Scala PreprocessingParitySpec le vérifie pixel par
pixel sur des images de référence produites par Pillow (tests/make_parity_fixtures.py).

Version de Pillow : < 13. Pillow 13 a changé l'ordre interne des passes du redimensionnement (écarts de 1/255
sur certains pixels) ; le modèle a été entraîné avec une version antérieure, et le Consumer reproduit celle-ci.
"""
# =====================================================================================================
# FICHIER : modules/ml-service/pneumonia_ml/preprocessing.py
# RÔLE    : préparation d'une image côté Python (décoder, vérifier, RGB, 150x150, /255) et règle de décision
#           (probabilité > seuil -> PNEUMONIA). C'est la RÉFÉRENCE que le Consumer Scala copie à l'identique.
# UTILISÉ PAR : dataset.py, evaluation.py, onnx_export.py, train_model.py, les tests.
# =====================================================================================================
from __future__ import annotations

import io

import numpy as np
from PIL import Image, UnidentifiedImageError

IMAGE_SIZE = 150
# Index = valeur du label dans le notebook : when(label == "PNEUMONIA", 1).otherwise(0)
CLASS_NAMES = ("NORMAL", "PNEUMONIA")
POSITIVE_CLASS = "PNEUMONIA"
DEFAULT_THRESHOLD = 0.5
# Explicite pour ne pas dépendre de la version de Pillow (c'est le défaut de resize() en RGB depuis Pillow 7).
RESAMPLE = Image.Resampling.BICUBIC
SUPPORTED_FORMATS = {"JPEG", "PNG"}


class InvalidImageError(ValueError):
    """Image inexploitable. `code` est repris tel quel dans les résultats du pipeline."""

    def __init__(self, code: str, message: str):
        super().__init__(message)
        self.code = code


def decode_image(data: bytes, min_side: int = 0) -> Image.Image:
    """Décode et vérifie une image (format, intégrité, taille minimale)."""
    if not data:
        raise InvalidImageError("EMPTY_FILE", "Fichier vide (0 octet)")
    try:
        img = Image.open(io.BytesIO(data))
        img.load()  # force le décodage complet : un fichier tronqué lève une erreur ici
    except (UnidentifiedImageError, OSError, SyntaxError, ValueError, Image.DecompressionBombError) as exc:
        raise InvalidImageError("DECODE_ERROR", f"Image illisible ou corrompue : {exc}") from exc
    if img.format not in SUPPORTED_FORMATS:
        raise InvalidImageError("UNSUPPORTED_FORMAT", f"Format {img.format} non pris en charge (JPEG ou PNG)")
    if img.mode in ("CMYK", "YCbCr", "LAB", "HSV"):
        # Jamais une radiographie ; même refus que le Consumer Scala (UNSUPPORTED_COLOR_SPACE).
        raise InvalidImageError("UNSUPPORTED_COLOR_SPACE", f"Espace couleur {img.mode} non pris en charge (gris ou RGB)")
    width, height = img.size
    if min(width, height) < min_side:
        raise InvalidImageError("IMAGE_TOO_SMALL", f"Image {width}x{height} : moins de {min_side} px de côté")
    return img


def to_uint8_array(img: Image.Image, size: int = IMAGE_SIZE) -> np.ndarray:
    """RGB + redimensionnement -> tableau (size, size, 3) uint8 (forme compacte pour stocker un dataset)."""
    return np.asarray(img.convert("RGB").resize((size, size), RESAMPLE), dtype=np.uint8)


def normalize(pixels: np.ndarray) -> np.ndarray:
    """uint8 [0, 255] -> float32 [0, 1], comme astype('float32') / 255.0 dans le notebook."""
    return pixels.astype(np.float32) / 255.0


def preprocess_bytes(data: bytes, size: int = IMAGE_SIZE, min_side: int = 0) -> tuple[np.ndarray, tuple[int, int]]:
    """Octets d'un fichier -> (tenseur float32 (size, size, 3) prêt pour le modèle, (largeur, hauteur) d'origine)."""
    img = decode_image(data, min_side=min_side)
    return normalize(to_uint8_array(img, size)), img.size


def label_from_probability(probability: float, threshold: float = DEFAULT_THRESHOLD) -> str:
    """Sortie sigmoïde = P(PNEUMONIA). Même règle que le notebook : PNEUMONIA si probabilité > seuil."""
    return POSITIVE_CLASS if probability > threshold else CLASS_NAMES[0]
