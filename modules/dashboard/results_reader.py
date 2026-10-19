"""Lecture des résultats du Consumer, sans jamais bloquer ni perturber Spark.

Structure écrite par le Consumer :
    output/predictions/batch_000001/part-....parquet + _SUCCESS
    output/predictions/batch_000002/...

Règle clé : un dossier de micro-batch n'est lu que s'il contient `_SUCCESS`, que Spark crée en tout dernier.
Un dossier en cours d'écriture (ou réécrit lors d'un rejeu) est donc simplement ignoré jusqu'au prochain
rafraîchissement : Streamlit n'affiche jamais un résultat partiel.
"""
from __future__ import annotations

import re
from dataclasses import dataclass, field
from pathlib import Path

import pandas as pd

BATCH_DIR = re.compile(r"^batch_(\d+)$")

COLUMNS = ["batch_id", "file_name", "file_path", "file_size_bytes", "received_at", "processed_at", "latency_ms",
           "inference_ms", "status", "error_code", "error_message", "predicted_label", "pneumonia_probability",
           "confidence", "threshold", "true_label", "source_split", "image_width", "image_height", "model_version"]


@dataclass(frozen=True)
class BatchDir:
    batch_id: int
    path: Path
    committed_at: float  # date de modification de _SUCCESS : sert de clé de cache


@dataclass
class ReadReport:
    committed: int = 0
    in_progress: list[str] = field(default_factory=list)
    unreadable: list[tuple[str, str]] = field(default_factory=list)


def list_batches(output_dir: Path) -> tuple[list[BatchDir], list[str]]:
    """(dossiers complets, dossiers encore en cours d'écriture)."""
    if not output_dir.is_dir():
        return [], []
    complete, pending = [], []
    for child in output_dir.iterdir():
        match = BATCH_DIR.match(child.name)
        if not match or not child.is_dir():
            continue
        success = child / "_SUCCESS"
        try:
            complete.append(BatchDir(int(match.group(1)), child, success.stat().st_mtime))
        except FileNotFoundError:
            pending.append(child.name)
    return sorted(complete, key=lambda b: b.batch_id), sorted(pending)


def read_batch(path: Path) -> pd.DataFrame:
    """pyarrow ignore les fichiers commençant par '_' ou '.' (_SUCCESS, .crc) : seuls les .parquet sont lus."""
    return pd.read_parquet(path, engine="pyarrow")


def combine(frames: list[pd.DataFrame]) -> pd.DataFrame:
    """Concatène les micro-batches et garantit une ligne par fichier (la plus récente)."""
    frames = [f for f in frames if not f.empty]
    if not frames:
        return pd.DataFrame(columns=COLUMNS)
    df = pd.concat(frames, ignore_index=True)
    for col in ("received_at", "processed_at"):
        df[col] = pd.to_datetime(df[col])
    # Ceinture et bretelles : le Consumer écrit déjà de façon idempotente, mais si une même image était
    # reçue deux fois on ne la compte qu'une fois dans les statistiques.
    df = df.sort_values(["batch_id", "processed_at"]).drop_duplicates(subset=["file_name"], keep="last")
    return df.reset_index(drop=True)


def load_predictions(output_dir: Path, reader=read_batch) -> tuple[pd.DataFrame, ReadReport]:
    report = ReadReport()
    batches, report.in_progress = list_batches(output_dir)
    frames = []
    for b in batches:
        try:
            frames.append(reader(b.path))
            report.committed += 1
        except Exception as exc:  # fichier supprimé pendant la lecture (rejeu en cours), Parquet illisible…
            report.unreadable.append((b.path.name, f"{type(exc).__name__}: {exc}"))
    return combine(frames), report


def read_csv_log(path: Path, key: str = "batch_id") -> pd.DataFrame:
    """Journal CSV écrit en continu : une dernière ligne incomplète est ignorée, un batch rejoué n'est compté qu'une fois."""
    if not path.is_file():
        return pd.DataFrame()
    try:
        df = pd.read_csv(path, on_bad_lines="skip")
    except (pd.errors.EmptyDataError, pd.errors.ParserError, OSError):
        return pd.DataFrame()
    if key in df.columns:
        df = df[pd.to_numeric(df[key], errors="coerce").notna()].drop_duplicates(subset=[key], keep="last")
    return df.reset_index(drop=True)


def count_incoming(incoming_dir: Path) -> int:
    """Images visibles dans le répertoire surveillé (fichiers temporaires exclus)."""
    if not incoming_dir.is_dir():
        return 0
    return sum(1 for p in incoming_dir.iterdir() if p.is_file() and not p.name.startswith((".", "_")))


def streaming_evaluation(df: pd.DataFrame) -> dict | None:
    """Justesse mesurée sur les images reçues dont la vérité terrain est connue (nom de fichier).
    Rien n'est calculé s'il n'y a aucune image étiquetée : pas de métrique inventée."""
    ok = df[(df["status"] == "OK") & df["true_label"].isin(["NORMAL", "PNEUMONIA"])]
    if ok.empty:
        return None
    t, p = ok["true_label"], ok["predicted_label"]
    tp = int(((t == "PNEUMONIA") & (p == "PNEUMONIA")).sum())
    tn = int(((t == "NORMAL") & (p == "NORMAL")).sum())
    fp = int(((t == "NORMAL") & (p == "PNEUMONIA")).sum())
    fn = int(((t == "PNEUMONIA") & (p == "NORMAL")).sum())
    return {
        "n": len(ok),
        "accuracy": (tp + tn) / len(ok),
        "sensitivity": tp / (tp + fn) if tp + fn else None,
        "specificity": tn / (tn + fp) if tn + fp else None,
        "matrix": [[tn, fp], [fn, tp]],
    }
