"""Cycle de vie du modèle : évaluation du modèle existant, ou ré-entraînement avec une séparation corrigée.

Exemples (depuis la racine du projet, venv activé) :
    python modules/ml-service/train_model.py inspect
    python modules/ml-service/train_model.py evaluate
    python modules/ml-service/train_model.py train --output models/classifier_v2.keras

Pourquoi deux commandes : le pipeline de streaming ne ré-entraîne JAMAIS le modèle. On évalue une fois le
modèle fourni (ou on en entraîne un nouveau, une fois), puis l'API d'inférence charge le fichier exporté.

Correction de la fuite de données du notebook d'origine :
  - le notebook validait (EarlyStopping + restore_best_weights) sur le dossier test/ : le modèle était donc
    sélectionné sur le jeu de test, et ses métriques de test étaient optimistes ;
  - son "test final" était le dossier val/ : 16 images seulement, statistiquement inexploitable.
  Ici : validation = 15 % stratifiés pris dans train/ + val/, test/ (624 images) n'est utilisé qu'une
  seule fois, à la fin, pour l'évaluation.
"""
from __future__ import annotations

import argparse
import json
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

from pneumonia_ml.settings import load_settings  # noqa: E402


def cmd_inspect(args, settings) -> int:
    """Audit du modèle exporté : formes, couches, nombre de paramètres, empreinte."""
    from pneumonia_ml.model import load_classifier, model_version
    model_path = _resolve(args.model, settings) if args.model else settings.model_path
    model = load_classifier(model_path, settings.image_size)
    info = {
        "path": str(model_path),
        "version": model_version(model_path),
        "input_shape": list(model.input_shape),
        "output_shape": list(model.output_shape),
        "parameters": int(model.count_params()),
        "layers": [f"{layer.__class__.__name__}" + (f"({layer.get_config().get('activation')})"
                                                     if "activation" in layer.get_config() else "")
                   for layer in model.layers],
        "contrat": {"entrée": "RGB 150x150, pixels / 255", "sortie": "P(PNEUMONIA) (sigmoïde)",
                    "seuil": settings.threshold, "classes": ["NORMAL = 0", "PNEUMONIA = 1"]},
    }
    print(json.dumps(info, indent=2, ensure_ascii=False))
    return 0


def cmd_evaluate(args, settings) -> int:
    """Évalue un modèle sur le dossier test/ et écrit les métriques dans artifacts/."""
    from pneumonia_ml.dataset import describe, load_arrays, scan_dataset
    from pneumonia_ml.evaluation import (compute_metrics, environment_info, now_iso, save_confusion_matrix_png,
                                         threshold_table, write_json)
    from pneumonia_ml.model import load_classifier, model_version
    from pneumonia_ml.preprocessing import normalize

    model_path = _resolve(args.model, settings) if args.model else settings.model_path
    model = load_classifier(model_path, settings.image_size)
    records = scan_dataset(settings.dataset_dir, splits=("test",))
    print(f"Jeu de test : {describe(records)}")
    x, y, kept, skipped = load_arrays(records, settings.image_size, settings.min_image_side)
    started = time.perf_counter()
    probabilities = model.predict(normalize(x), batch_size=32, verbose=0).ravel()
    elapsed = time.perf_counter() - started

    metrics = compute_metrics(y, probabilities, settings.threshold)
    report = {
        "model": {"path": str(model_path), "version": model_version(model_path)},
        "evaluated_at": now_iso(),
        "dataset": {"root": str(settings.dataset_dir), "split": "test", "counts": describe(kept),
                    "skipped": [{"path": p, "reason": r} for p, r in skipped]},
        "protocol": args.protocol,
        "metrics": metrics,
        "threshold_analysis": threshold_table(y, probabilities),
        "inference_seconds_total": round(elapsed, 3),
        "environment": environment_info(),
    }
    out_dir = settings.artifacts_dir
    stem = model_path.stem
    write_json(report, out_dir / f"metrics_{stem}.json")
    save_confusion_matrix_png(metrics["confusion_matrix"]["matrix"],
                              f"{stem} — test ({metrics['n_images']} images), seuil {settings.threshold}",
                              out_dir / f"confusion_matrix_{stem}.png")
    (out_dir / f"classification_report_{stem}.txt").write_text(_report_text(metrics), encoding="utf-8")
    if model_path == settings.model_path:
        # Métriques du modèle déployé : affichées par Streamlit.
        write_json(report, settings.metrics_path)
        save_confusion_matrix_png(metrics["confusion_matrix"]["matrix"],
                                  f"Modèle déployé — test ({metrics['n_images']} images)",
                                  out_dir / "confusion_matrix.png")

    print(_report_text(metrics))
    print(f"Métriques écrites dans {out_dir}")
    return 0


def cmd_train(args, settings) -> int:
    import numpy as np
    import tensorflow as tf
    from sklearn.model_selection import train_test_split

    from pneumonia_ml.dataset import describe, load_arrays, scan_dataset
    from pneumonia_ml.evaluation import now_iso, write_json
    from pneumonia_ml.model import build_model

    output = _resolve(args.output, settings)
    if output.exists() and not args.force:
        print(f"{output} existe déjà : aucun ré-entraînement (utilisez --force pour l'écraser).")
        return 1
    keras_seed = args.seed
    tf.keras.utils.set_random_seed(keras_seed)

    pool = scan_dataset(settings.dataset_dir, splits=("train", "val"))
    print(f"Images d'entraînement disponibles (train + val) : {describe(pool)}")
    x, y, kept, skipped = load_arrays(pool, settings.image_size, settings.min_image_side)
    if skipped:
        print(f"{len(skipped)} image(s) écartée(s) (illisibles ou trop petites)")
    x_tr, x_val, y_tr, y_val = train_test_split(x, y, test_size=args.val_fraction, stratify=y, random_state=args.seed)
    counts = np.bincount(y_tr, minlength=2)
    # Pondération inverse à la fréquence : compense le déséquilibre (~3 PNEUMONIA pour 1 NORMAL).
    class_weight = {i: float(len(y_tr) / (2 * c)) for i, c in enumerate(counts)}
    print(f"Entraînement : {len(y_tr)} images {counts.tolist()}, validation : {len(y_val)} images, poids {class_weight}")

    def dataset(xs, ys, shuffle):
        ds = tf.data.Dataset.from_tensor_slices((xs, ys))
        if shuffle:
            ds = ds.shuffle(len(ys), seed=args.seed)
        # Même normalisation que pneumonia_ml.preprocessing.normalize (float32 / 255).
        return ds.batch(32).map(lambda a, b: (tf.cast(a, tf.float32) / 255.0, b)).prefetch(tf.data.AUTOTUNE)

    model = build_model(settings.image_size)
    history = model.fit(
        dataset(x_tr, y_tr, True), validation_data=dataset(x_val, y_val, False), epochs=args.epochs,
        class_weight=class_weight,
        callbacks=[tf.keras.callbacks.EarlyStopping(monitor="val_loss", patience=3, restore_best_weights=True)],
        verbose=2,
    )
    output.parent.mkdir(parents=True, exist_ok=True)
    model.save(output)
    write_json({"trained_at": now_iso(), "output": str(output), "train_counts": counts.tolist(),
                "validation_size": int(len(y_val)), "class_weight": class_weight, "epochs_run": len(history.history["loss"]),
                "history": {k: [float(v) for v in vals] for k, vals in history.history.items()},
                "protocol": "validation = 15 % stratifiés de train+val ; test/ non utilisé pendant l'entraînement"},
               settings.artifacts_dir / f"training_{output.stem}.json")
    print(f"Modèle enregistré : {output}. Évaluation sur le jeu de test indépendant…")
    args.model = str(output)
    args.protocol = "Entraîné par train_model.py : validation interne, test/ jamais vu pendant l'entraînement"
    return cmd_evaluate(args, settings)


def _resolve(raw: str, settings) -> Path:
    """Chemin relatif = relatif à la racine du projet (comme dans config.properties)."""
    p = Path(raw).expanduser()
    return (p if p.is_absolute() else settings.project_root / p).resolve()


def _report_text(metrics: dict) -> str:
    rep = metrics["classification_report"]
    lines = [f"Images : {metrics['n_images']}   seuil : {metrics['threshold']}",
             f"Accuracy : {metrics['accuracy']:.4f}   ROC AUC : {metrics['roc_auc']:.4f}" if metrics["roc_auc"] is not None
             else f"Accuracy : {metrics['accuracy']:.4f}",
             f"{'classe':<12}{'précision':>10}{'rappel':>10}{'f1':>10}{'support':>10}"]
    for name in ("NORMAL", "PNEUMONIA"):
        r = rep[name]
        lines.append(f"{name:<12}{r['precision']:>10.3f}{r['recall']:>10.3f}{r['f1-score']:>10.3f}{int(r['support']):>10}")
    m = metrics["confusion_matrix"]["matrix"]
    lines.append(f"Matrice de confusion (lignes = vérité, colonnes = prédiction) : NORMAL {m[0]}  PNEUMONIA {m[1]}")
    return "\n".join(lines)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = parser.add_subparsers(dest="command", required=True)

    p_inspect = sub.add_parser("inspect", help="Afficher le contrat du modèle exporté")
    p_inspect.add_argument("--model", help="Chemin du modèle (défaut : pipeline.model-path)")

    p_eval = sub.add_parser("evaluate", help="Évaluer un modèle sur le dossier test/")
    p_eval.add_argument("--model", help="Chemin du modèle (défaut : pipeline.model-path)")
    p_eval.add_argument("--protocol", default=(
        "Modèle fourni (notebook Kaggle yahiaag/pneum-detect). Attention : ce notebook a utilisé test/ comme "
        "validation pendant l'entraînement (EarlyStopping) : ces métriques de test sont donc probablement optimistes."))

    p_train = sub.add_parser("train", help="Ré-entraîner avec une séparation train/validation/test corrigée")
    p_train.add_argument("--output", default="models/classifier_retrained.keras")
    p_train.add_argument("--epochs", type=int, default=10)
    p_train.add_argument("--val-fraction", type=float, default=0.15)
    p_train.add_argument("--seed", type=int, default=42)
    p_train.add_argument("--force", action="store_true", help="Écraser le modèle de sortie s'il existe")

    args = parser.parse_args(argv)
    settings = load_settings()
    handler = {"inspect": cmd_inspect, "evaluate": cmd_evaluate, "train": cmd_train}[args.command]
    return handler(args, settings)


if __name__ == "__main__":
    sys.exit(main())
