"""Chargement du dataset local chest_xray/{train,val,test}/{NORMAL,PNEUMONIA}/*.jpeg (lecture seule)."""
# =====================================================================================================
# FICHIER : modules/ml-service/pneumonia_ml/dataset.py
# RÔLE    : lister les images du dataset (split + classe déduits des dossiers), compter par split/classe, et
#           charger les images en tableaux numpy avec le prétraitement de référence.
# UTILISÉ PAR : train_model.py (entraînement et évaluation), tests/test_real_dataset.py.
# =====================================================================================================
from __future__ import annotations

from collections import Counter
from dataclasses import dataclass
from pathlib import Path

import numpy as np

from .preprocessing import CLASS_NAMES, InvalidImageError, decode_image, to_uint8_array

SPLITS = ("train", "val", "test")
IMAGE_SUFFIXES = {".jpeg", ".jpg", ".png"}


@dataclass(frozen=True)
class ImageRecord:
    path: Path
    split: str
    label: str

    @property
    def target(self) -> int:
        return CLASS_NAMES.index(self.label)


def scan_dataset(root: Path, splits: tuple[str, ...] = SPLITS) -> list[ImageRecord]:
    """Inventaire des images ; vérifie la structure attendue et la signale clairement si elle diffère."""
    if not root.is_dir():
        raise FileNotFoundError(
            f"Dataset introuvable : {root}. Renseignez pipeline.dataset-dir dans config.properties "
            "(dossier contenant train/, val/ et test/)."
        )
    records: list[ImageRecord] = []
    for split in splits:
        for label in CLASS_NAMES:
            folder = _find_child(root / split, label) if (root / split).is_dir() else None
            if folder is None:
                continue
            records.extend(
                ImageRecord(p, split, label)
                for p in sorted(folder.iterdir())
                if p.is_file() and p.suffix.lower() in IMAGE_SUFFIXES and not p.name.startswith((".", "_"))
            )
    if not records:
        raise FileNotFoundError(
            f"Aucune image trouvée sous {root}. Structure attendue : {root}/<split>/<NORMAL|PNEUMONIA>/*.jpeg "
            f"avec split parmi {', '.join(splits)}."
        )
    return records


def _find_child(parent: Path, name: str) -> Path | None:
    """Dossier `name` sans tenir compte de la casse (NORMAL / normal)."""
    for child in parent.iterdir():
        if child.is_dir() and child.name.upper() == name:
            return child
    return None


def describe(records: list[ImageRecord]) -> dict[str, dict[str, int]]:
    counts = Counter((r.split, r.label) for r in records)
    return {split: {label: counts.get((split, label), 0) for label in CLASS_NAMES}
            for split in sorted({r.split for r in records})}


def load_arrays(records: list[ImageRecord], size: int, min_side: int, progress_every: int = 500
                ) -> tuple[np.ndarray, np.ndarray, list[ImageRecord], list[tuple[str, str]]]:
    """Décode toutes les images (uint8) avec le prétraitement partagé.

    Retourne (X uint8 (n, size, size, 3), y int (n,), enregistrements conservés, [(chemin, raison du rejet)]).
    Les images illisibles ou trop petites sont écartées, comme dans le nettoyage du notebook.
    """
    images, targets, kept, skipped = [], [], [], []
    for i, record in enumerate(records, start=1):
        try:
            img = decode_image(record.path.read_bytes(), min_side=min_side)
            images.append(to_uint8_array(img, size))
            targets.append(record.target)
            kept.append(record)
        except InvalidImageError as exc:
            skipped.append((str(record.path), f"{exc.code}: {exc}"))
        if progress_every and i % progress_every == 0:
            print(f"  {i}/{len(records)} images chargées")
    if not images:
        raise ValueError("Aucune image exploitable dans la sélection")
    return np.stack(images), np.asarray(targets, dtype=np.int32), kept, skipped
