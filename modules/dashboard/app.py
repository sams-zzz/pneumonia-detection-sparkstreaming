"""Tableau de bord Streamlit du pipeline de détection de pneumonie en streaming.

Lancement (racine du projet, venv activé) :
    streamlit run modules/dashboard/app.py

Il LIT seulement les fichiers écrits par le pipeline (aucune dépendance à Spark, Python pur) :
    output/predictions          résultats du Consumer (Parquet)
    output/aggregates           agrégations en temps réel (fenêtres de temps, tableau par classe)
    logs/                       métriques des micro-batches (Consumer), lots et manifeste (Producer)
    benchmark/results/          résultats des benchmarks
    artifacts/                  évaluation hors ligne du modèle
Il ne refait aucune prédiction et ne se trouve pas sur le chemin critique : s'il est arrêté, le pipeline
continue de fonctionner normalement.
"""
# =====================================================================================================
# FICHIER : modules/dashboard/app.py
# RÔLE    : la page web Streamlit (http://localhost:8501) avec 4 onglets : Flux en direct, Performances,
#           Benchmarks, Modèle. Elle relit les fichiers toutes les quelques secondes et affiche chiffres et
#           graphiques. Elle ne fait aucun calcul de prédiction.
# LANCÉ PAR : scripts/run-dashboard.ps1 / run-dashboard.sh ("streamlit run modules/dashboard/app.py").
# Note : Streamlit ré-exécute ce fichier de haut en bas à chaque interaction ou rafraîchissement.
# =====================================================================================================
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
from results_reader import (benchmark_sessions, count_incoming, end_to_end, load_predictions,  # noqa: E402
                            read_csv_log, read_parquet_file, streaming_evaluation, to_local_time)

COLORS = {"NORMAL": "#2a78d6", "PNEUMONIA": "#eb6834", "REJECTED": "#8a8984", "FAILED": "#c0392b"}
LABEL_ORDER = ["NORMAL", "PNEUMONIA"]
CATEGORIES = ["NORMAL", "PNEUMONIA", "REJECTED", "FAILED"]

st.set_page_config(page_title="Pneumonie — pipeline streaming", page_icon="🫁", layout="wide")


@st.cache_resource
def settings(config_file: str | None):
    return load_settings(Path(config_file) if config_file else None)


@st.cache_data(show_spinner=False, max_entries=20000)
def cached_file(path: str) -> pd.DataFrame:
    """Un fichier Parquet validé par Spark ne change plus : il est lu une seule fois."""
    return read_parquet_file(Path(path))


def load_offline_metrics(artifacts: Path) -> tuple[dict | None, str | None]:
    for name in ("metrics.json", "metrics_kaggle_original.json"):
        path = artifacts / name
        if path.is_file():
            try:
                return json.loads(path.read_text(encoding="utf-8")), name
            except (json.JSONDecodeError, OSError):
                continue
    return None, None


def read_csv(path: Path) -> pd.DataFrame:
    if not path.is_file():
        return pd.DataFrame()
    try:
        return pd.read_csv(path, on_bad_lines="skip")
    except (pd.errors.EmptyDataError, pd.errors.ParserError, OSError):
        return pd.DataFrame()


# ------------------------------------------------------------------------------------------------ en-tête
s = settings(os.environ.get("PIPELINE_CONFIG"))
st.title("Détection de pneumonie — pipeline en streaming")
st.warning("**Projet pédagogique.** Cette application n'est pas un dispositif médical et ne doit en aucun cas "
           "servir à poser ou orienter un diagnostic.", icon="⚠️")

with st.sidebar:
    st.header("Rafraîchissement")
    auto = st.toggle("Actualisation automatique", value=True)
    every = st.slider("Intervalle (s)", 2, 60, s.dashboard_refresh_seconds, disabled=not auto)
    st.button("Actualiser maintenant", width="stretch")
    st.divider()
    st.caption(f"Résultats : `{s.output_dir}`")
    st.caption(f"Répertoire surveillé : `{s.incoming_dir}`")
    st.caption(f"Métriques : `{s.consumer_batch_log}`")

tab_live, tab_perf, tab_bench, tab_model = st.tabs(["Flux en direct", "Performances", "Benchmarks", "Modèle"])


def load_results() -> tuple[pd.DataFrame, object]:
    return load_predictions(s.output_dir, reader=lambda p: cached_file(str(p)))


# ------------------------------------------------------------------------------------------------ flux
@st.fragment(run_every=timedelta(seconds=every) if auto else None)
def live():
    df, report = load_results()
    incoming = count_incoming(s.incoming_dir)
    for name, err in report.unreadable:
        st.caption(f"Lecture impossible de {name} pour l'instant : {err}")

    if df.empty:
        st.info(
            "Aucun résultat pour l'instant.\n\n"
            "Ordre de lancement : 0) export du modèle `scripts\\export-model.ps1` (une fois) → 1) Consumer "
            "`scripts\\run-consumer.ps1` → 2) Producer `scripts\\run-producer.ps1`.\n\n"
            f"Images actuellement dans le répertoire surveillé : **{incoming}**.")
        return

    df = df.assign(processed_local=to_local_time(df["processed_at"]))
    ok = df[df["status"] == "OK"]
    counts = ok["predicted_label"].value_counts()

    c = st.columns(6)
    c[0].metric("Images traitées", len(df))
    c[1].metric("Prédites NORMAL", int(counts.get("NORMAL", 0)))
    c[2].metric("Prédites PNEUMONIA", int(counts.get("PNEUMONIA", 0)))
    c[3].metric("Rejetées", int((df["status"] == "REJECTED").sum()), help="Fichier inexploitable (voir error_code)")
    c[4].metric("Échecs d'inférence", int((df["status"] == "FAILED").sum()), help="Image valide que le modèle n'a pas pu prédire")
    c[5].metric("En attente", max(incoming - len(df), 0),
                help="Images présentes dans le répertoire surveillé et pas encore dans les résultats")

    left, right = st.columns(2)
    with left:
        st.subheader("Images traitées au fil du temps")
        timeline = df.assign(classe=df["predicted_label"].where(df["status"] == "OK", df["status"]))
        timeline = timeline.sort_values("processed_local")
        timeline["cumul"] = timeline.groupby("classe").cumcount() + 1
        domain = [k for k in CATEGORIES if k in set(timeline["classe"])]
        chart = alt.Chart(timeline).mark_line(strokeWidth=2, interpolate="step-after").encode(
            x=alt.X("processed_local:T", title="Heure de traitement"),
            y=alt.Y("cumul:Q", title="Nombre cumulé"),
            color=alt.Color("classe:N", title="Classe", scale=alt.Scale(domain=domain, range=[COLORS[k] for k in domain])),
            tooltip=[alt.Tooltip("classe:N"), alt.Tooltip("cumul:Q", title="Cumul"),
                     alt.Tooltip("processed_local:T", title="Heure", format="%H:%M:%S")])
        st.altair_chart(chart, width="stretch")
    with right:
        st.subheader("Distribution des scores du modèle")
        thr = float(ok["threshold"].dropna().iloc[0]) if not ok.empty and ok["threshold"].notna().any() else 0.5
        if ok.empty:
            st.caption("Aucune prédiction pour l'instant.")
        else:
            hist = alt.Chart(ok).mark_bar(cornerRadiusTopLeft=4, cornerRadiusTopRight=4).encode(
                x=alt.X("pneumonia_probability:Q", bin=alt.Bin(step=0.05, extent=[0, 1]),
                        title="Probabilité de pneumonie (sortie du modèle)"),
                y=alt.Y("count():Q", title="Images", stack=True),
                color=alt.Color("predicted_label:N", title="Classe prédite",
                                scale=alt.Scale(domain=LABEL_ORDER, range=[COLORS[k] for k in LABEL_ORDER])))
            rule = alt.Chart(pd.DataFrame({"x": [thr]})).mark_rule(strokeDash=[4, 4], color="#52514e").encode(x="x:Q")
            st.altair_chart(hist + rule, width="stretch")
            st.caption(f"Ligne pointillée : seuil de décision ({thr}). Au-dessus → PNEUMONIA.")

    # Agrégations calculées par Spark (fenêtres de temps avec watermark) : rien n'est recalculé ici.
    windows = read_csv(s.aggregates_dir / "window_counts.csv")
    st.subheader("Images par fenêtre de temps (agrégation Spark avec watermark)")
    if windows.empty:
        st.caption("Pas encore d'agrégation (consumer.aggregations=true, mise à jour toutes les "
                   "consumer.aggregates-trigger-ms).")
    else:
        domain = [k for k in CATEGORIES if k in set(windows["category"])]
        bars = alt.Chart(windows).mark_bar().encode(
            x=alt.X("window_start:T", title="Début de la fenêtre (heure d'arrivée des images)"),
            y=alt.Y("images:Q", title="Images", stack=True),
            color=alt.Color("category:N", title="Catégorie", scale=alt.Scale(domain=domain, range=[COLORS[k] for k in domain])),
            tooltip=["window_start", "window_end", "category", "images", "avg_confidence", "avg_latency_ms"])
        st.altair_chart(bars, width="stretch")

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

    problems = df[df["status"] != "OK"]
    st.subheader("Fichiers rejetés ou en échec")
    if problems.empty:
        st.caption("Aucun.")
    else:
        st.dataframe(problems[["processed_local", "file_name", "status", "error_code", "error_message"]]
                     .sort_values("processed_local", ascending=False), hide_index=True, width="stretch")

    st.subheader("Dernières prédictions")
    latest = ok.sort_values("processed_local", ascending=False).head(200)
    st.dataframe(
        latest[["processed_local", "file_name", "predicted_label", "pneumonia_probability", "confidence", "true_label",
                "batch_id"]],
        hide_index=True, width="stretch",
        column_config={
            "pneumonia_probability": st.column_config.ProgressColumn("P(pneumonie)", min_value=0.0, max_value=1.0, format="%.3f"),
            "confidence": st.column_config.NumberColumn("Confiance", format="%.3f"),
            "processed_local": st.column_config.DatetimeColumn("Traité à", format="HH:mm:ss"),
        })


# ------------------------------------------------------------------------------------------------ performances
@st.fragment(run_every=timedelta(seconds=every) if auto else None)
def performance():
    batches = read_csv_log(s.consumer_batch_log)
    if batches.empty:
        st.info("Pas encore de micro-batch terminé (métriques écrites dans "
                f"`{s.consumer_batch_log}` par le StreamingQueryListener du Consumer).")
        return
    df, _ = load_results()
    manifest = read_csv_log(s.producer_manifest, key=None)
    e2e = end_to_end(manifest, batches, df)
    batches = batches.assign(end=pd.to_datetime(batches["committed_at_ms"], unit="ms"))
    batches["end"] = to_local_time(batches["end"])

    # Débit réel sur les 60 dernières secondes de traitement : images terminées / durée.
    last = batches["committed_at_ms"].max()
    recent = batches[batches["committed_at_ms"] >= last - 60_000]
    span = (recent["committed_at_ms"].max() - recent["trigger_start_ms"].min()) / 1000 if len(recent) else 0
    fps_recent = recent["num_input_rows"].sum() / span if span > 0 else None

    c = st.columns(5)
    c[0].metric("Débit récent (img/s)", f"{fps_recent:.1f}" if fps_recent else "—",
                help="Images terminées sur la dernière minute d'activité / durée correspondante")
    c[1].metric("Micro-batches", len(batches))
    c[2].metric("Durée moyenne d'un micro-batch", f"{batches['trigger_execution_ms'].mean():.0f} ms")
    c[3].metric("Images par micro-batch", f"{batches['num_input_rows'].mean():.1f}",
                help="À comparer à producer.batch-size : Spark prend tout ce qui est arrivé, dans la limite de maxFilesPerTrigger")
    if not e2e.empty:
        c[4].metric("Latence p50 / p95", f"{e2e['latency_ms'].median() / 1000:.2f} / {e2e['latency_ms'].quantile(.95) / 1000:.2f} s",
                    help="Publication par le Producer (manifeste) → micro-batch écrit et validé")
    else:
        c[4].metric("Latence p50 / p95", "—", help="Nécessite le manifeste du Producer (logs/producer-manifest.csv)")

    left, right = st.columns(2)
    with left:
        st.subheader("Débit par micro-batch")
        st.altair_chart(alt.Chart(batches).mark_line(point=True).encode(
            x=alt.X("end:T", title="Fin du micro-batch"),
            y=alt.Y("processed_rows_per_s:Q", title="Images / s (Spark)"),
            tooltip=["batch_id", "num_input_rows", "processed_rows_per_s", "trigger_execution_ms"]),
            width="stretch")
    with right:
        st.subheader("Durée des micro-batches (décomposée)")
        parts = batches.assign(
            autres=(batches["trigger_execution_ms"] - batches["add_batch_ms"] - batches["latest_offset_ms"]
                    - batches["get_batch_ms"] - batches["wal_commit_ms"] - batches["commit_offsets_ms"]).clip(lower=0))
        long = parts.melt(id_vars=["batch_id"], value_vars=["latest_offset_ms", "get_batch_ms", "add_batch_ms",
                                                              "wal_commit_ms", "commit_offsets_ms", "autres"],
                          var_name="étape", value_name="ms")
        st.altair_chart(alt.Chart(long).mark_bar().encode(
            x=alt.X("batch_id:O", title="Micro-batch"), y=alt.Y("ms:Q", title="Durée (ms)", stack=True),
            color=alt.Color("étape:N"), tooltip=["batch_id", "étape", "ms"]), width="stretch")
        st.caption("add_batch = lecture + prétraitement + inférence + écriture Parquet ; latest_offset/get_batch = "
                   "découverte des nouveaux fichiers ; wal_commit/commit_offsets = checkpoint.")

    if not e2e.empty:
        st.subheader("Latence de bout en bout par image")
        e2e = e2e.assign(publiee=to_local_time(pd.to_datetime(e2e["published_at_ms"], unit="ms")))
        st.altair_chart(alt.Chart(e2e).mark_circle(size=30).encode(
            x=alt.X("publiee:T", title="Publication par le Producer"), y=alt.Y("latency_ms:Q", title="Latence (ms)"),
            tooltip=["file_name", "batch_id", "latency_ms"]), width="stretch")
        st.caption("Si la latence augmente au fil du temps, le Consumer ne suit pas le débit d'arrivée (file d'attente).")
    cols = [c for c in ["avg_preprocess_ms", "avg_inference_ms"] if c in batches]
    if cols:
        st.caption(f"Prétraitement moyen : {batches['avg_preprocess_ms'].mean():.1f} ms/image ; inférence ONNX moyenne : "
                   f"{batches['avg_inference_ms'].mean():.1f} ms/image (par tâche Spark).")


# ------------------------------------------------------------------------------------------------ benchmarks
def benchmarks():
    sessions = benchmark_sessions(s.benchmark_dir / "results")
    if not sessions:
        st.info("Aucun benchmark. Lancez `python modules/benchmark/run_benchmark.py --quick` (vérification rapide) "
                "ou `python modules/benchmark/run_benchmark.py` (plan complet).")
        return
    chosen = st.selectbox("Session", sessions, format_func=lambda p: p.name)
    results = read_csv(chosen / "results.csv")
    summary = read_csv(chosen / "summary.csv")
    md = chosen / "summary.md"
    if md.is_file():
        text = md.read_text(encoding="utf-8")
        conclusions = text.split("## Conclusions", 1)[-1].split("##", 1)[0].strip() if "## Conclusions" in text else ""
        if conclusions:
            st.markdown(conclusions)
    if summary.empty or results.empty:
        st.caption("Session sans résultat exploitable.")
        return
    phase = st.radio("Phase", sorted(summary["phase"].unique()), horizontal=True)
    ph = summary[summary["phase"] == phase]
    st.dataframe(ph, hide_index=True, width="stretch")
    runs = results[results["phase"] == phase].copy()
    if "e2e_fps" in runs and runs["e2e_fps"].notna().any():
        runs["suit le débit"] = runs["keeps_up"].map({True: "oui", False: "non"}).fillna("rafale")
        left, right = st.columns(2)
        with left:
            st.subheader("Débit d'arrivée vs débit traité")
            pts = alt.Chart(runs).mark_circle(size=90).encode(
                x=alt.X("achieved_rate:Q", title="Débit d'arrivée obtenu (img/s)"),
                y=alt.Y("e2e_fps:Q", title="Débit de bout en bout (img/s)"),
                color=alt.Color("suit le débit:N"), tooltip=["experiment", "description", "achieved_rate", "e2e_fps",
                                                             "latency_p95_ms"])
            top = float(max(runs["achieved_rate"].max(), runs["e2e_fps"].max()))
            diag = alt.Chart(pd.DataFrame({"x": [0, top], "y": [0, top]})).mark_line(strokeDash=[4, 4], color="#999").encode(x="x", y="y")
            st.altair_chart(pts + diag, width="stretch")
            st.caption("Sur la diagonale : tout ce qui arrive est traité. En dessous : le Consumer sature.")
        with right:
            st.subheader("Latence p95 par expérience")
            st.altair_chart(alt.Chart(runs).mark_bar().encode(
                x=alt.X("experiment:N", title="Expérience", sort=None), y=alt.Y("mean(latency_p95_ms):Q", title="Latence p95 (ms)"),
                tooltip=["experiment", "description", "mean(latency_p95_ms)"]), width="stretch")
    model = read_csv(chosen / "model_bench.csv")
    if not model.empty:
        st.subheader("Modèle seul (sans Spark) : images par seconde sur un cœur")
        inf = model[model["kind"] == "inference"].assign(threads=lambda d: d["threads"].map(lambda t: "défaut" if t == 0 else str(t)))
        st.altair_chart(alt.Chart(inf).mark_line(point=True).encode(
            x=alt.X("batch_size:O", title="Images par appel ONNX"), y=alt.Y("images_per_s:Q", title="Images / s"),
            color=alt.Color("threads:N", title="Threads ONNX")), width="stretch")
        pre = model[model["kind"] == "preprocess"]
        if not pre.empty:
            st.caption(f"Prétraitement (décodage + redimensionnement) : {pre['ms_per_image'].iloc[0]:.1f} ms/image, "
                       f"soit {pre['images_per_s'].iloc[0]:.0f} images/s par cœur.")


# ------------------------------------------------------------------------------------------------ modèle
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
        st.caption("Métriques d'origine du notebook Kaggle (non recalculées localement). Pour une mesure traçable : "
                   "`python modules/ml-service/train_model.py evaluate`.")
        if test:
            cols = st.columns(3)
            cols[0].metric("Exactitude (624 images)", f"{test['accuracy']:.1%}")
            cols[1].metric("Rappel PNEUMONIA", f"{test['PNEUMONIA']['recall']:.1%}")
            cols[2].metric("Rappel NORMAL", f"{test['NORMAL']['recall']:.1%}")
    report = s.artifacts_dir / "streaming_report.json"
    if report.is_file():
        st.subheader("Surveillance du flux par le service ML (`train_model.py monitor`)")
        st.json(json.loads(report.read_text(encoding="utf-8")), expanded=False)


with tab_live:
    live()
with tab_perf:
    performance()
with tab_bench:
    benchmarks()
with tab_model:
    render_offline_metrics()
