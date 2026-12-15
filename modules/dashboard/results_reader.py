"""Lecture des fichiers écrits par le pipeline, sans jamais bloquer ni perturber Spark.

Utilisé par le tableau de bord Streamlit, par le service ML (commande `monitor`) et par les benchmarks.

Résultats du Consumer (output/predictions) : écrits par le puits Parquet de Spark
(`writeStream.format("parquet")`). Le dossier contient des fichiers part-*.parquet et un journal
`_spark_metadata/` (un fichier par micro-batch validé, qui liste les fichiers Parquet de ce micro-batch).
Règle clé : on ne lit QUE les fichiers listés dans ce journal. Un fichier en cours d'écriture, ou laissé par un
micro-batch interrompu puis rejoué, n'y figure pas : il est ignoré, exactement comme Spark le ferait.
"""
# =====================================================================================================
# FICHIER : modules/dashboard/results_reader.py
# RÔLE    : fonctions de lecture "sans risque" des fichiers du pipeline : résultats Parquet (seulement les
#           fichiers validés par Spark), CSV de logs, conversions d'heures, justesse sur le flux, chronologie
#           de bout en bout de chaque image.
# UTILISÉ PAR : app.py (dashboard), send_image.py, train_model.py monitor, le benchmark (analysis.py).
# =====================================================================================================
from __future__ import annotations

import json
import re
from dataclasses import dataclass, field
from datetime import datetime
from pathlib import Path

import pandas as pd

COLUMNS = ["batch_id", "file_name", "file_path", "file_size_bytes", "received_at", "processing_started_at",
           "processed_at", "latency_ms", "preprocess_ms", "inference_ms", "status", "error_code", "error_message",
           "predicted_label", "pneumonia_probability", "confidence", "threshold", "true_label", "source_split",
           "image_width", "image_height", "model_version"]
TIMESTAMP_COLUMNS = ("received_at", "processing_started_at", "processed_at")
METADATA_ENTRY = re.compile(r"^(\d+)(\.compact)?$")


@dataclass
class ReadReport:
    committed_files: int = 0
    micro_batches: int = 0
    unreadable: list[tuple[str, str]] = field(default_factory=list)


def committed_files(output_dir: Path) -> list[tuple[Path, int]]:
    """Fichiers Parquet validés par Spark, avec le numéro du micro-batch qui les a écrits.

    Format du journal (identique sous Windows, macOS et Linux) : un fichier par micro-batch nommé 0, 1, 2…,
    et tous les 10 micro-batches un fichier "N.compact" qui regroupe tous les précédents. Chaque fichier
    commence par la ligne "v1" puis une ligne JSON par fichier Parquet ({"path": ..., "action": "add"}).
    """
    meta = output_dir / "_spark_metadata"
    if not meta.is_dir():
        return []
    entries = []
    for p in meta.iterdir():
        m = METADATA_ENTRY.match(p.name)
        if m and p.is_file():
            entries.append((int(m.group(1)), bool(m.group(2)), p))
    if not entries:
        return []
    last_compact = max((n for n, compact, _ in entries if compact), default=-1)
    files: dict[str, int] = {}
    for n, compact, path in sorted(entries, key=lambda e: e[0]):
        if n < last_compact or (n == last_compact and not compact):
            continue
        try:
            lines = path.read_text(encoding="utf-8").splitlines()[1:]
        except OSError:
            continue
        for line in lines:
            if not line.strip():
                continue
            entry = json.loads(line)
            # Les chemins du journal sont absolus : on ne garde que le nom, le dossier a pu être déplacé.
            name = entry["path"].rstrip("/").rsplit("/", 1)[-1]
            if entry.get("action", "add") == "delete":
                files.pop(name, None)
            else:
                files.setdefault(name, n)
    return [(output_dir / name, n) for name, n in files.items()]


def read_parquet_file(path: Path) -> pd.DataFrame:
    return pd.read_parquet(path, engine="pyarrow")


def load_predictions(output_dir: Path, reader=read_parquet_file, dedupe: bool = True) -> tuple[pd.DataFrame, ReadReport]:
    """Toutes les lignes validées. dedupe=True : une ligne par fichier (la plus récente) ; les doublons
    éventuels sont comptés dans le benchmark avec dedupe=False."""
    report = ReadReport()
    frames, batches = [], set()
    for path, batch in committed_files(output_dir):
        try:
            frames.append(reader(path))
            report.committed_files += 1
            batches.add(batch)
        except Exception as exc:  # fichier supprimé pendant la lecture (reset), Parquet illisible…
            report.unreadable.append((path.name, f"{type(exc).__name__}: {exc}"))
    report.micro_batches = len(batches)
    frames = [f for f in frames if not f.empty]
    if not frames:
        return pd.DataFrame(columns=COLUMNS), report
    df = pd.concat(frames, ignore_index=True)
    for col in TIMESTAMP_COLUMNS:
        if col in df:
            df[col] = pd.to_datetime(df[col])
    if dedupe:
        df = df.sort_values(["batch_id", "processed_at"]).drop_duplicates(subset=["file_name"], keep="last")
    return df.reset_index(drop=True), report


def epoch_ms(series: pd.Series) -> pd.Series:
    """Horodatage Spark (instant UTC, lu sans fuseau) -> millisecondes depuis 1970, comparables aux journaux."""
    s = pd.to_datetime(series)
    if getattr(s.dt, "tz", None) is not None:
        s = s.dt.tz_convert("UTC").dt.tz_localize(None)
    return ((s - pd.Timestamp("1970-01-01")) // pd.Timedelta(milliseconds=1)).astype("Int64")


def to_local_time(series: pd.Series) -> pd.Series:
    """Instant UTC -> heure locale de la machine (pour l'affichage)."""
    s = pd.to_datetime(series)
    local = datetime.now().astimezone().tzinfo
    if getattr(s.dt, "tz", None) is None:
        s = s.dt.tz_localize("UTC")
    return s.dt.tz_convert(local).dt.tz_localize(None)


def read_csv_log(path: Path, key: str | None = "batch_id") -> pd.DataFrame:
    """Journal CSV écrit en continu : une dernière ligne incomplète est ignorée, une clé rejouée n'est comptée
    qu'une fois (la dernière)."""
    if not path.is_file():
        return pd.DataFrame()
    try:
        df = pd.read_csv(path, on_bad_lines="skip")
    except (pd.errors.EmptyDataError, pd.errors.ParserError, OSError, UnicodeDecodeError):
        return pd.DataFrame()
    if key and key in df.columns:
        df = df[pd.to_numeric(df[key], errors="coerce").notna()]
        df = df.drop_duplicates(subset=[key], keep="last")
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


def benchmark_sessions(results_dir: Path) -> list[Path]:
    """Sessions de benchmark (un dossier par lancement), la plus récente en premier."""
    if not results_dir.is_dir():
        return []
    return sorted((p for p in results_dir.iterdir() if p.is_dir() and (p / "results.csv").is_file()), reverse=True)


def end_to_end(manifest: pd.DataFrame, batches: pd.DataFrame, predictions: pd.DataFrame) -> pd.DataFrame:
    """Chronologie de chaque image publiée par le Producer :
    published_at_ms (T1, manifeste) -> trigger_start_ms (T2) -> committed_at_ms (T5, métriques du Consumer).
    latency_ms = T5 - T1 (latence de bout en bout : jusqu'au résultat écrit ET validé)."""
    cols = ["file_name", "published_at_ms", "batch_id", "status", "trigger_start_ms", "committed_at_ms", "latency_ms"]
    if manifest.empty or batches.empty or predictions.empty or "published_at_ms" not in manifest:
        return pd.DataFrame(columns=cols)
    pub = manifest[manifest["status"] == "COPIED"][["file_name", "published_at_ms"]]
    first = predictions.sort_values("batch_id").drop_duplicates("file_name", keep="first")[["file_name", "batch_id", "status"]]
    df = pub.merge(first, on="file_name").merge(batches[["batch_id", "trigger_start_ms", "committed_at_ms"]], on="batch_id")
    df["latency_ms"] = df["committed_at_ms"] - df["published_at_ms"]
    return df[cols].sort_values("published_at_ms").reset_index(drop=True)
