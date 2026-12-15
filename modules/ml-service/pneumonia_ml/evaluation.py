"""Calcul et export des métriques d'évaluation (sur un jeu de test indépendant uniquement)."""
# =====================================================================================================
# FICHIER : modules/ml-service/pneumonia_ml/evaluation.py
# RÔLE    : calculer la qualité du modèle sur le jeu de test (justesse, AUC, sensibilité, spécificité,
#           matrice de confusion), tableau par seuil, image de la matrice de confusion, écriture JSON.
# UTILISÉ PAR : train_model.py (commandes train et evaluate) ; résultats dans artifacts/, affichés par le dashboard.
# =====================================================================================================
from __future__ import annotations

import json
import platform
from datetime import datetime, timezone
from pathlib import Path

import numpy as np
from sklearn.metrics import (accuracy_score, classification_report, confusion_matrix, roc_auc_score)

from .preprocessing import CLASS_NAMES


def compute_metrics(y_true: np.ndarray, probabilities: np.ndarray, threshold: float) -> dict:
    y_pred = (probabilities > threshold).astype(int)
    labels = list(range(len(CLASS_NAMES)))
    cm = confusion_matrix(y_true, y_pred, labels=labels)
    tn, fp, fn, tp = cm.ravel()
    return {
        "threshold": threshold,
        "n_images": int(len(y_true)),
        "accuracy": float(accuracy_score(y_true, y_pred)),
        "roc_auc": float(roc_auc_score(y_true, probabilities)) if len(set(y_true.tolist())) == 2 else None,
        # Pneumonie = classe positive
        "sensitivity_pneumonia": float(tp / (tp + fn)) if tp + fn else None,
        "specificity_normal": float(tn / (tn + fp)) if tn + fp else None,
        "classification_report": classification_report(
            y_true, y_pred, labels=labels, target_names=list(CLASS_NAMES), output_dict=True, zero_division=0),
        "confusion_matrix": {"labels": list(CLASS_NAMES), "rows": "vérité", "columns": "prédiction",
                             "matrix": cm.tolist()},
    }


def threshold_table(y_true: np.ndarray, probabilities: np.ndarray, thresholds=(0.3, 0.5, 0.7, 0.9, 0.95)) -> list[dict]:
    """Sensibilité / spécificité pour plusieurs seuils : montre le compromis sans changer le modèle.
    À titre d'analyse seulement : choisir un seuil sur le test reviendrait à "tricher" sur ce jeu."""
    rows = []
    for t in thresholds:
        pred = (probabilities > t).astype(int)
        tp = int(((pred == 1) & (y_true == 1)).sum()); fn = int(((pred == 0) & (y_true == 1)).sum())
        tn = int(((pred == 0) & (y_true == 0)).sum()); fp = int(((pred == 1) & (y_true == 0)).sum())
        rows.append({"threshold": t, "accuracy": float((tp + tn) / len(y_true)),
                     "sensitivity_pneumonia": tp / (tp + fn) if tp + fn else None,
                     "specificity_normal": tn / (tn + fp) if tn + fp else None})
    return rows


def save_confusion_matrix_png(matrix: list[list[int]], title: str, path: Path) -> None:
    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.pyplot as plt

    cm = np.asarray(matrix)
    fig, ax = plt.subplots(figsize=(4.8, 4.2))
    ax.imshow(cm, cmap="Blues")
    ax.set_xticks(range(len(CLASS_NAMES)), CLASS_NAMES)
    ax.set_yticks(range(len(CLASS_NAMES)), CLASS_NAMES)
    ax.set_xlabel("Prédiction")
    ax.set_ylabel("Vérité terrain")
    ax.set_title(title, fontsize=10)
    for i in range(cm.shape[0]):
        for j in range(cm.shape[1]):
            ax.text(j, i, str(cm[i, j]), ha="center", va="center",
                    color="white" if cm[i, j] > cm.max() / 2 else "black", fontsize=13)
    fig.tight_layout()
    path.parent.mkdir(parents=True, exist_ok=True)
    fig.savefig(path, dpi=120)
    plt.close(fig)


def environment_info() -> dict:
    import keras
    import PIL
    import sklearn
    import tensorflow as tf
    return {"python": platform.python_version(), "platform": platform.platform(), "tensorflow": tf.__version__,
            "keras": keras.__version__, "numpy": np.__version__, "pillow": PIL.__version__,
            "scikit_learn": sklearn.__version__}


def now_iso() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def write_json(data: dict, path: Path) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(path.suffix + ".tmp")
    tmp.write_text(json.dumps(data, indent=2, ensure_ascii=False), encoding="utf-8")
    tmp.replace(path)  # remplacement atomique : Streamlit ne lit jamais un JSON à moitié écrit
