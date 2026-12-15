"""Démo « une image en direct » : dépose une ou plusieurs images dans le répertoire surveillé, attend leur
résultat et affiche le temps passé à chaque étape.

Le Consumer doit tourner (scripts/run-consumer.ps1). Le Producer n'est pas nécessaire.

    .\\scripts\\send-image.ps1 C:\\chemin\\radio.jpeg
    .\\scripts\\send-image.ps1 data\\chest_xray\\test\\NORMAL\\IM-0001-0001.jpeg data\\chest_xray\\test\\PNEUMONIA\\person1_virus_6.jpeg

Chronologie mesurée pour chaque image (mêmes définitions que le benchmark) :
    T1  l'image apparaît dans data/incoming           (heure du dépôt, mesurée ici)
    T2  début du micro-batch Spark qui la prend         (logs/consumer-batches.csv)
    T5  fin de ce micro-batch : résultat écrit + validé (logs/consumer-batches.csv)
    attente = T2 - T1, traitement = T5 - T2, total = T5 - T1
"""
# =====================================================================================================
# FICHIER : modules/dashboard/send_image.py
# RÔLE    : outil de démo. Copie une image dans data/incoming (copie atomique, nom unique, date du fichier
#           = maintenant), attend que le Consumer l'ait traitée, puis affiche T1/T2/T5, le détail du temps
#           (attente, découverte, traitement, checkpoint) et le résultat (classe prédite, vraie classe).
# LANCÉ PAR : scripts/send-image.ps1 / send-image.sh.
# =====================================================================================================
from __future__ import annotations

import argparse
import shutil
import sys
import time
from datetime import datetime
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
sys.path.insert(0, str(HERE.parents[1] / "modules" / "ml-service"))

from pneumonia_ml.settings import load_settings  # noqa: E402
from results_reader import load_predictions, read_csv_log  # noqa: E402

LABELS = {"NORMAL", "PNEUMONIA"}


def demo_name(src: Path) -> str:
    """Nom unique (un même fichier peut être envoyé plusieurs fois) ; la vraie classe est gardée si l'image
    vient d'un dossier NORMAL/ ou PNEUMONIA/, pour comparer avec la prédiction. Elle n'est pas donnée au modèle."""
    label = src.parent.name.upper() if src.parent.name.upper() in LABELS else "UNKNOWN"
    stamp = datetime.now().strftime("%H%M%S%f")[:-3]
    stem = "".join(c if c.isalnum() or c in "-_" else "-" for c in src.stem)
    return f"demo__{label}__{stem}-{stamp}{src.suffix.lower()}"


def publish(src: Path, incoming: Path) -> tuple[str, int]:
    """Copie « tout ou rien », comme le Producer : fichier temporaire caché (ignoré par Spark) puis renommage."""
    name = demo_name(src)
    incoming.mkdir(parents=True, exist_ok=True)
    tmp = incoming / f".{name}.tmp"
    shutil.copyfile(src, tmp)
    tmp.replace(incoming / name)
    return name, int(time.time() * 1000)


def fmt_s(ms: float) -> str:
    return f"{ms / 1000:.2f} s".replace(".", ",")


def clock(ms: int) -> str:
    return datetime.fromtimestamp(ms / 1000).strftime("%H:%M:%S.%f")[:-3]


def wait_result(name: str, settings, timeout_s: float):
    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline:
        df, _ = load_predictions(settings.output_dir)
        row = df[df["file_name"] == name] if not df.empty else df
        if not row.empty:
            row = row.iloc[0]
            batches = read_csv_log(settings.consumer_batch_log)
            if not batches.empty:
                b = batches[batches["batch_id"] == row["batch_id"]]
                if not b.empty:
                    return row, b.iloc[0]
        time.sleep(0.2)
    return None, None


def report(src: Path, name: str, t1: int, row, batch) -> None:
    t2, t5 = int(batch["trigger_start_ms"]), int(batch["committed_at_ms"])
    print(f"\nImage : {src.name}")
    print(f"  {clock(t1)}  T1  déposée dans {name}")
    print(f"  {clock(t2)}  T2  prise par le micro-batch n° {int(row['batch_id'])} "
          f"({int(batch['num_input_rows'])} image(s) dans ce micro-batch)")
    print(f"  {clock(t5)}  T5  résultat écrit et validé")
    print(f"\n  Attente du prochain passage de Spark (T2 - T1) : {fmt_s(max(t2 - t1, 0))}"
          f"   (trigger = {int(batch['trigger_interval_ms'])} ms)")
    print(f"  Traitement du micro-batch (T5 - T2)            : {fmt_s(t5 - t2)}")
    detail = [("découverte du fichier", batch["latest_offset_ms"] + batch["get_batch_ms"]),
              ("lecture + prétraitement + modèle + écriture", batch["add_batch_ms"]),
              ("checkpoint", batch["wal_commit_ms"] + batch["commit_offsets_ms"])]
    for label, ms in detail:
        print(f"      - {label:<45}: {fmt_s(float(ms))}")
    if row["status"] == "OK":
        print(f"      dont, pour cette image : prétraitement {row['preprocess_ms']:.0f} ms, "
              f"modèle {row['inference_ms']:.1f} ms")
    print(f"  TOTAL (T5 - T1)                                : {fmt_s(max(t5 - t1, 0))}")

    if row["status"] == "OK":
        p = float(row["pneumonia_probability"])
        print(f"\n  Résultat : {row['predicted_label']}  (probabilité de pneumonie {p:.1%}, seuil {row['threshold']})")
        truth = row.get("true_label")
        if isinstance(truth, str) and truth in LABELS:
            print(f"  Vraie classe (nom du dossier) : {truth} -> {'correct' if truth == row['predicted_label'] else 'erreur du modèle'}")
    else:
        print(f"\n  Résultat : {row['status']}  {row.get('error_code') or ''} {row.get('error_message') or ''}")


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description="Envoie une image au Consumer et mesure le temps de traitement.")
    ap.add_argument("images", nargs="+", type=Path, help="image(s) JPEG ou PNG")
    ap.add_argument("--timeout", type=float, default=60, help="attente maximale du résultat (s)")
    args = ap.parse_args(argv)
    settings = load_settings()

    for src in args.images:
        if not src.is_file():
            print(f"Introuvable : {src}")
            return 1
        name, t1 = publish(src, settings.incoming_dir)
        print(f"Envoyée : {src.name}  ->  en attente du résultat...", flush=True)
        row, batch = wait_result(name, settings, args.timeout)
        if row is None:
            print(f"Aucun résultat après {args.timeout:.0f} s : le Consumer tourne-t-il ? (scripts\\run-consumer.ps1)")
            return 1
        report(src, name, t1, row, batch)
    return 0


if __name__ == "__main__":
    sys.exit(main())
