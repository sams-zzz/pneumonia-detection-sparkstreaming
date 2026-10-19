"""Tableau de bord Streamlit du pipeline de détection de pneumonie en streaming.

Lancement (racine du projet, venv activé) :
    streamlit run modules/dashboard/app.py

Il LIT les résultats écrits par le Consumer Spark (output/predictions) et les journaux (logs/).
Il ne refait aucune prédiction : tout ce qui est affiché provient du pipeline.
"""
from __future__ import annotations

import json
import os
import sys
from datetime import timedelta
from pathlib import Path

import altair as alt
import pandas as pd
import streamlit as st

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
sys.path.insert(0, str(HERE.parent / "ml-service"))  # pour réutiliser la lecture de config.properties

from pneumonia_ml.settings import load_settings  # noqa: E402
from results_reader import (count_incoming, load_predictions, read_batch, read_csv_log,  # noqa: E402
                            streaming_evaluation)

COLORS = {"NORMAL": "#2a78d6", "PNEUMONIA": "#eb6834", "REJETÉ": "#8a8984"}
LABEL_ORDER = ["NORMAL", "PNEUMONIA"]

st.set_page_config(page_title="Pneumonie — pipeline streaming", page_icon="🫁", layout="wide")


@st.cache_resource
def settings(config_file: str | None):
    return load_settings(Path(config_file) if config_file else None)


@st.cache_data(show_spinner=False, max_entries=5000)
def cached_batch(path: str, committed_at: float) -> pd.DataFrame:
    """Un micro-batch terminé ne change plus : il est lu une seule fois (clé = chemin + date de _SUCCESS)."""
    return read_batch(Path(path))


def load_all(output_dir: Path):
    from results_reader import list_batches
    stamps = {b.path: b.committed_at for b in list_batches(output_dir)[0]}
    return load_predictions(output_dir, reader=lambda p: cached_batch(str(p), stamps.get(p, 0.0)))


def load_offline_metrics(artifacts: Path) -> tuple[dict | None, str | None]:
    for name in ("metrics.json", "metrics_kaggle_original.json"):
        path = artifacts / name
        if path.is_file():
            try:
                return json.loads(path.read_text(encoding="utf-8")), name
            except (json.JSONDecodeError, OSError):
                continue
    return None, None


# ------------------------------------------------------------------------------------------------ en-tête
s = settings(os.environ.get("PIPELINE_CONFIG"))
st.title("Détection de pneumonie — pipeline en streaming")
st.warning("**Projet pédagogique.** Cette application n'est pas un dispositif médical et ne doit en aucun cas "
           "servir à poser ou orienter un diagnostic.", icon="⚠️")

with st.sidebar:
    st.header("Rafraîchissement")
    auto = st.toggle("Actualisation automatique", value=True)
    every = st.slider("Intervalle (s)", 2, 60, s.dashboard_refresh_seconds, disabled=not auto)
    st.button("Actualiser maintenant", use_container_width=True)
    st.divider()
    st.caption(f"Résultats : `{s.output_dir}`")
    st.caption(f"Répertoire surveillé : `{s.incoming_dir}`")
    st.caption(f"Journaux : `{s.logs_dir}`")


@st.fragment(run_every=timedelta(seconds=every) if auto else None)
def dashboard():
    df, report = load_all(s.output_dir)
    consumer_log = read_csv_log(s.logs_dir / "consumer-batches.csv")
    producer_log = read_csv_log(s.logs_dir / "producer-batches.csv")
    incoming = count_incoming(s.incoming_dir)

    if report.in_progress:
        st.caption(f"Micro-batch en cours d'écriture (ignoré jusqu'à sa fin) : {', '.join(report.in_progress)}")
    for name, err in report.unreadable:
        st.caption(f"Lecture impossible de {name} pour l'instant : {err}")

    if df.empty:
        st.info(
            "Aucun résultat pour l'instant.\n\n"
            "Ordre de lancement : 1) service ML `scripts\\run-ml-service.ps1` → 2) Consumer "
            "`scripts\\run-consumer.ps1` → 3) Producer `scripts\\run-producer.ps1`.\n\n"
            f"Images actuellement dans le répertoire surveillé : **{incoming}**.")
        render_offline_metrics()
        return

    ok = df[df["status"] == "OK"]
    rejected = df[df["status"] != "OK"]
    counts = ok["predicted_label"].value_counts()

    # ---------------------------------------------------------------------------------------- indicateurs
    c = st.columns(6)
    c[0].metric("Images traitées", len(df))
    c[1].metric("Prédites NORMAL", int(counts.get("NORMAL", 0)))
    c[2].metric("Prédites PNEUMONIA", int(counts.get("PNEUMONIA", 0)))
    c[3].metric("Rejetées", len(rejected))
    c[4].metric("Latence médiane", f"{df['latency_ms'].median() / 1000:.1f} s",
                help="Du dépôt du fichier dans le répertoire surveillé à l'écriture du résultat")
    c[5].metric("En attente", max(incoming - len(df), 0),
                help="Images présentes dans le répertoire surveillé et pas encore dans les résultats")

    # ---------------------------------------------------------------------------------------- évolution
    left, right = st.columns(2)
    with left:
        st.subheader("Images traitées au fil du temps")
        timeline = df.assign(classe=df["predicted_label"].where(df["status"] == "OK", "REJETÉ"))
        timeline = timeline.sort_values("processed_at")
        timeline["cumul"] = timeline.groupby("classe").cumcount() + 1
        domain = [k for k in ["NORMAL", "PNEUMONIA", "REJETÉ"] if k in set(timeline["classe"])]
        chart = alt.Chart(timeline).mark_line(strokeWidth=2, interpolate="step-after").encode(
            x=alt.X("processed_at:T", title="Heure de traitement"),
            y=alt.Y("cumul:Q", title="Nombre cumulé"),
            color=alt.Color("classe:N", title="Classe",
                            scale=alt.Scale(domain=domain, range=[COLORS[k] for k in domain])),
            tooltip=[alt.Tooltip("classe:N"), alt.Tooltip("cumul:Q", title="Cumul"),
                     alt.Tooltip("processed_at:T", title="Heure", format="%H:%M:%S"),
                     alt.Tooltip("file_name:N", title="Dernier fichier")])
        st.altair_chart(chart, use_container_width=True)
    with right:
        st.subheader("Distribution des scores du modèle")
        thr = float(ok["threshold"].dropna().iloc[0]) if ok["threshold"].notna().any() else s.threshold
        hist = alt.Chart(ok).mark_bar(cornerRadiusTopLeft=4, cornerRadiusTopRight=4).encode(
            x=alt.X("pneumonia_probability:Q", bin=alt.Bin(step=0.05, extent=[0, 1]),
                    title="Probabilité de pneumonie (sortie du modèle)"),
            y=alt.Y("count():Q", title="Images", stack=True),
            color=alt.Color("predicted_label:N", title="Classe prédite",
                            scale=alt.Scale(domain=LABEL_ORDER, range=[COLORS[k] for k in LABEL_ORDER])),
            tooltip=[alt.Tooltip("predicted_label:N", title="Classe"), alt.Tooltip("count():Q", title="Images")])
        rule = alt.Chart(pd.DataFrame({"x": [thr]})).mark_rule(strokeDash=[4, 4], color="#52514e").encode(
            x="x:Q", tooltip=[alt.Tooltip("x:Q", title="Seuil")])
        st.altair_chart(hist + rule, use_container_width=True)
        st.caption(f"Ligne pointillée : seuil de décision ({thr}). Au-dessus → PNEUMONIA.")

    # ---------------------------------------------------------------------------------------- pipeline
    st.subheader("Statistiques du pipeline")
    p = st.columns(4)
    p[0].metric("Micro-batches Spark", report.committed)
    p[1].metric("Lots envoyés par le Producer", len(producer_log))
    p[2].metric("Inférence moyenne / image",
                f"{ok['inference_ms'].mean():.0f} ms" if ok["inference_ms"].notna().any() else "—")
    span = (df["processed_at"].max() - df["processed_at"].min()).total_seconds()
    p[3].metric("Débit", f"{len(df) / span * 60:.1f} img/min" if span > 0 else "—")
    if not consumer_log.empty and "duration_ms" in consumer_log:
        bars = alt.Chart(consumer_log).mark_bar(color=COLORS["NORMAL"], cornerRadiusTopLeft=4,
                                                cornerRadiusTopRight=4).encode(
            x=alt.X("batch_id:O", title="Micro-batch"), y=alt.Y("duration_ms:Q", title="Durée (ms)"),
            tooltip=["batch_id", "files", "ok", "rejected", "duration_ms"])
        st.altair_chart(bars, use_container_width=True)

    # ---------------------------------------------------------------------------------------- justesse
    st.subheader("Justesse mesurée sur le flux")
    ev = streaming_evaluation(df)
    if ev is None:
        st.caption("Aucune image reçue n'a de vérité terrain connue : rien à mesurer.")
    else:
        e = st.columns(4)
        e[0].metric("Images étiquetées", ev["n"])
        e[1].metric("Exactitude", f"{ev['accuracy']:.1%}")
        e[2].metric("Sensibilité (PNEUMONIA)", f"{ev['sensitivity']:.1%}" if ev["sensitivity"] is not None else "—")
        e[3].metric("Spécificité (NORMAL)", f"{ev['specificity']:.1%}" if ev["specificity"] is not None else "—")
        st.table(pd.DataFrame(ev["matrix"], index=["Vérité NORMAL", "Vérité PNEUMONIA"],
                              columns=["Prédit NORMAL", "Prédit PNEUMONIA"]))
        st.caption("Vérité terrain lue dans le nom de fichier (dossier d'origine). Elle n'est jamais transmise au "
                   "modèle. Mesure calculée uniquement sur les images déjà passées dans le pipeline.")

    render_offline_metrics()

    # ---------------------------------------------------------------------------------------- tableaux
    st.subheader("Fichiers rejetés")
    if rejected.empty:
        st.caption("Aucun fichier rejeté.")
    else:
        st.dataframe(rejected[["processed_at", "file_name", "error_code", "error_message", "file_size_bytes"]]
                     .sort_values("processed_at", ascending=False), hide_index=True, use_container_width=True)

    st.subheader("Dernières prédictions")
    latest = ok.sort_values("processed_at", ascending=False).head(200)
    st.dataframe(
        latest[["processed_at", "file_name", "predicted_label", "pneumonia_probability", "confidence", "true_label",
                "latency_ms", "batch_id"]],
        hide_index=True, use_container_width=True,
        column_config={
            "pneumonia_probability": st.column_config.ProgressColumn("P(pneumonie)", min_value=0.0, max_value=1.0,
                                                                     format="%.3f"),
            "confidence": st.column_config.NumberColumn("Confiance", format="%.3f"),
            "processed_at": st.column_config.DatetimeColumn("Traité à", format="HH:mm:ss"),
            "latency_ms": st.column_config.NumberColumn("Latence (ms)"),
        })


def render_offline_metrics():
    st.subheader("Évaluation hors ligne du modèle (jeu de test)")
    metrics, name = load_offline_metrics(s.artifacts_dir)
    if metrics is None:
        st.caption("Aucun fichier de métriques. Lancez `python modules/ml-service/train_model.py evaluate`.")
        return
    if name == "metrics.json":
        m = metrics["metrics"]
        rep = m["classification_report"]
        cols = st.columns(4)
        cols[0].metric("Images de test", m["n_images"])
        cols[1].metric("Exactitude", f"{m['accuracy']:.1%}")
        cols[2].metric("Rappel PNEUMONIA", f"{rep['PNEUMONIA']['recall']:.1%}")
        cols[3].metric("Rappel NORMAL", f"{rep['NORMAL']['recall']:.1%}")
        st.caption(f"Modèle {metrics['model']['version']} évalué le {metrics['evaluated_at']}. {metrics.get('protocol', '')}")
        png = s.artifacts_dir / "confusion_matrix.png"
        if png.is_file():
            st.image(str(png), width=360)
    else:
        test = metrics.get("validation_set_624", {})
        st.caption("Métriques d'origine du notebook Kaggle (non recalculées localement). Attention : la clé "
                   "« validation_set_624 » correspond au dossier test/, qui a aussi servi à l'arrêt anticipé de "
                   "l'entraînement : ces chiffres sont probablement optimistes. Pour une mesure traçable : "
                   "`python modules/ml-service/train_model.py evaluate`.")
        if test:
            cols = st.columns(3)
            cols[0].metric("Exactitude (624 images)", f"{test['accuracy']:.1%}")
            cols[1].metric("Rappel PNEUMONIA", f"{test['PNEUMONIA']['recall']:.1%}")
            cols[2].metric("Rappel NORMAL", f"{test['NORMAL']['recall']:.1%}")


dashboard()
