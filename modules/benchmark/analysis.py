"""Calcul des métriques d'un run de benchmark, à partir des seuls fichiers écrits par le pipeline.

Pour chaque image publiée, on reconstitue sa chronologie :

    T1  published_at_ms  le fichier devient visible dans le répertoire surveillé  (manifeste du Producer)
    T2  trigger_start_ms début du micro-batch Spark qui l'a prise                  (métriques du Consumer)
    T5  committed_at_ms  ce micro-batch est écrit ET validé (checkpoint)           (métriques du Consumer)

    latence de bout en bout = T5 - T1   (attente du déclenchement + traitement + écriture)
    attente                 = T2 - T1   (dépend surtout de consumer.trigger-interval-ms)
    traitement              = T5 - T2   (lecture, prétraitement, inférence, écriture, commit)

Débits (images par seconde) :
    target_rate   = producer.batch-size / producer.interval-ms           débit d'arrivée demandé
    achieved_rate = images publiées / durée de publication                débit d'arrivée réellement obtenu
    e2e_fps       = images terminées / (dernier T5 - premier T1)          débit de bout en bout (horloge murale)
    spark_fps     = moyenne de processedRowsPerSecond des micro-batches   débit "interne" de Spark

Le système est "temps réel" pour un débit donné s'il suit ce débit (keeps_up) : Spark n'enchaîne pas les
micro-batches sans pause (utilisation < 95 %) et la latence ne grandit pas au fil du run. Voir keeps_up_rule().
"""
# =====================================================================================================
# FICHIER : modules/benchmark/analysis.py
# RÔLE    : transformer les fichiers d'un run (manifeste du Producer, CSV des micro-batches, Parquet des
#           résultats) en chiffres : débits, latences p50/p95, utilisation, "suit le débit ou non" ; puis
#           résumer une session (moyennes, écarts-types) et écrire le rapport summary.md.
# UTILISÉ PAR : run_benchmark.py ; testé par tests/test_analysis.py.
# =====================================================================================================
from __future__ import annotations

import math
import sys
from pathlib import Path

import numpy as np
import pandas as pd

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "dashboard"))
from results_reader import load_predictions, read_csv_log  # noqa: E402

KEEPS_UP_FACTOR = 1.5      # la latence de la fin du run ne doit pas dépasser 1,5 x celle du début ...
KEEPS_UP_MARGIN_MS = 1000  # ... + 1 s (tolérance pour la granularité des micro-batches)
MAX_UTILIZATION = 0.95     # au-delà, Spark enchaîne les micro-batches sans pause : il est saturé


def run_files(run_dir: Path) -> tuple[pd.DataFrame, pd.DataFrame, pd.DataFrame, pd.DataFrame]:
    """(manifeste, lots du Producer, micro-batches du Consumer, résultats Parquet bruts) d'un run."""
    logs = run_dir / "logs"
    manifest = read_csv_log(logs / "producer-manifest.csv", key=None)
    producer = read_csv_log(logs / "producer-batches.csv")
    consumer = read_csv_log(logs / "consumer-batches.csv")
    predictions, _ = load_predictions(run_dir / "output" / "predictions", dedupe=False)
    return manifest, producer, consumer, predictions


def keeps_up_rule(latencies_by_publication: pd.Series, interval_ms: float, producer_batches: int,
                  utilization: float | None = None) -> bool | None:
    """True si le Consumer suit le débit d'arrivée. Deux conditions :

    1. il n'est pas saturé : la part du temps passée à exécuter des micro-batches (utilization) reste sous 95 %.
       Un Consumer qui suit le débit attend entre deux déclenchements ; un Consumer saturé enchaîne les
       micro-batches sans pause, et les images en attente s'accumulent ;
    2. la latence ne grandit pas : la latence médiane du dernier quart des images (dans l'ordre de publication)
       ne dépasse pas 1,5 x celle du premier quart + 1 s.
    None pour une rafale (interval 0 ou trop peu de lots) : c'est alors un test de capacité, pas de temps réel.
    """
    if interval_ms <= 0 or producer_batches < 8 or len(latencies_by_publication) < 8:
        return None
    if utilization is not None and utilization >= MAX_UTILIZATION:
        return False
    q = max(1, len(latencies_by_publication) // 4)
    first = float(np.median(latencies_by_publication.iloc[:q]))
    last = float(np.median(latencies_by_publication.iloc[-q:]))
    return last <= KEEPS_UP_FACTOR * first + KEEPS_UP_MARGIN_MS


def max_backlog(published_ms: pd.Series, committed_ms: pd.Series) -> int:
    """Nombre maximal d'images publiées mais pas encore terminées à un même instant (file d'attente)."""
    events = [(t, 1) for t in published_ms.dropna()] + [(t, -1) for t in committed_ms.dropna()]
    events.sort(key=lambda e: (e[0], e[1]))  # à égalité, une fin avant une arrivée
    level = peak = 0
    for _, delta in events:
        level += delta
        peak = max(peak, level)
    return peak


def compute_metrics(manifest: pd.DataFrame, producer: pd.DataFrame, consumer: pd.DataFrame,
                    predictions: pd.DataFrame, params: dict, timed_out: bool = False) -> dict:
    batch_size = float(params.get("producer.batch-size", 0) or 0)
    interval = float(params.get("producer.interval-ms", 0) or 0)
    out: dict = {
        "images_planned": int(params.get("images", 0) or 0),
        "target_rate": round(batch_size * 1000 / interval, 3) if interval > 0 else None,
        "timed_out": bool(timed_out),
    }
    published = manifest[manifest.get("status", pd.Series(dtype=str)) == "COPIED"] if not manifest.empty else manifest
    published = published[["file_name", "published_at_ms"]].copy() if not published.empty else \
        pd.DataFrame(columns=["file_name", "published_at_ms"])
    out["published"] = n_pub = len(published)
    out["publication_failures"] = int((manifest["status"] == "FAILED").sum()) if not manifest.empty else 0
    if n_pub == 0:
        return out | {"completed": 0, "missing": 0, "duplicates": 0}

    span_pub = (published["published_at_ms"].max() - published["published_at_ms"].min())
    out["achieved_rate"] = round(n_pub * 1000 / (span_pub + interval), 3) if span_pub + interval > 0 else None
    if not producer.empty and "lag_ms" in producer:
        out["producer_avg_lag_ms"] = round(float(producer["lag_ms"].mean()), 1)
        out["producer_late_batches"] = int((producer["lag_ms"] > max(50.0, interval / 10)).sum())
        out["producer_batches"] = len(producer)

    # Résultats des images publiées (les images de chauffe ne sont pas dans le manifeste).
    preds = predictions[predictions["file_name"].isin(published["file_name"])] if not predictions.empty else predictions
    out["duplicates"] = int(len(preds) - preds["file_name"].nunique()) if not preds.empty else 0
    first = preds.sort_values("batch_id").drop_duplicates("file_name", keep="first") if not preds.empty else preds
    cols = ["file_name", "batch_id", "status", "preprocess_ms", "inference_ms"]
    merged = published.merge(first[cols] if not first.empty else pd.DataFrame(columns=cols), on="file_name", how="left")
    batch_cols = ["batch_id", "trigger_start_ms", "committed_at_ms"]
    if consumer.empty:
        consumer = pd.DataFrame(columns=batch_cols)
    merged = merged.merge(consumer[batch_cols], on="batch_id", how="left")
    done = merged[merged["committed_at_ms"].notna()].sort_values("published_at_ms")

    out["completed"] = n_done = len(done)
    out["missing"] = n_pub - n_done
    for status in ("OK", "REJECTED", "FAILED"):
        out[status.lower()] = int((done["status"] == status).sum())
    if n_done == 0:
        return out

    latency = (done["committed_at_ms"] - done["published_at_ms"]).astype(float)
    wait = (done["trigger_start_ms"] - done["published_at_ms"]).astype(float).clip(lower=0)
    process = (done["committed_at_ms"] - done["trigger_start_ms"]).astype(float)
    wall = done["committed_at_ms"].max() - published["published_at_ms"].min()
    out["e2e_fps"] = round(n_done * 1000 / wall, 3) if wall > 0 else None
    out["latency_p50_ms"] = round(float(latency.quantile(0.5)), 1)
    out["latency_p95_ms"] = round(float(latency.quantile(0.95)), 1)
    out["latency_mean_ms"] = round(float(latency.mean()), 1)
    out["latency_max_ms"] = round(float(latency.max()), 1)
    out["wait_p50_ms"] = round(float(wait.quantile(0.5)), 1)
    out["process_p50_ms"] = round(float(process.quantile(0.5)), 1)
    out["drain_ms"] = round(float(done["committed_at_ms"].max() - published["published_at_ms"].max()), 1)
    out["max_backlog"] = max_backlog(done["published_at_ms"], done["committed_at_ms"])

    batches = consumer[consumer["batch_id"].isin(done["batch_id"].unique())]
    out["micro_batches"] = len(batches)
    if not batches.empty:
        out["avg_files_per_batch"] = round(float(batches["num_input_rows"].mean()), 2)
        out["max_files_per_batch"] = int(batches["num_input_rows"].max())
        out["avg_batch_ms"] = round(float(batches["trigger_execution_ms"].mean()), 1)
        out["max_batch_ms"] = round(float(batches["trigger_execution_ms"].max()), 1)
        out["avg_add_batch_ms"] = round(float(batches["add_batch_ms"].mean()), 1)
        rate = pd.to_numeric(batches.get("processed_rows_per_s"), errors="coerce")
        out["spark_fps"] = round(float(rate.mean()), 2) if rate.notna().any() else None
        # Part du temps où Spark exécute un micro-batch (entre le début du premier et la fin du dernier).
        busy_span = batches["committed_at_ms"].max() - batches["trigger_start_ms"].min()
        out["utilization"] = round(float(batches["trigger_execution_ms"].sum() / busy_span), 3) if busy_span > 0 else None
    out["avg_preprocess_ms"] = _round(done["preprocess_ms"].mean(), 3)
    out["avg_inference_ms"] = _round(done["inference_ms"].mean(), 3)
    out["model_fps_per_core"] = _round(1000 / out["avg_inference_ms"], 1) if out["avg_inference_ms"] else None

    keeps = keeps_up_rule(latency.reset_index(drop=True), interval, int(out.get("producer_batches", 0)),
                          out.get("utilization"))
    if keeps is not None:
        keeps = keeps and not timed_out and out["missing"] == 0
    out["keeps_up"] = keeps
    return out


def _round(v, digits):
    return None if v is None or (isinstance(v, float) and math.isnan(v)) else round(float(v), digits)


def analyze_run(run_dir: Path, params: dict, timed_out: bool = False) -> dict:
    return compute_metrics(*run_files(run_dir), params=params, timed_out=timed_out)


# ------------------------------------------------------------------------------------------------- synthèse
METRICS = ["achieved_rate", "e2e_fps", "latency_p50_ms", "latency_p95_ms", "avg_batch_ms", "avg_files_per_batch",
           "max_backlog", "utilization"]


def summarize(results: pd.DataFrame, param_columns: list[str]) -> pd.DataFrame:
    """Une ligne par expérience : moyenne et écart-type sur les répétitions."""
    if results.empty:
        return pd.DataFrame()
    keys = ["phase", "experiment", "description"] + [c for c in param_columns if c in results]
    rows = []
    for key, g in results.groupby(keys, sort=False, dropna=False):
        row = dict(zip(keys, key))
        row["runs"] = len(g)
        row["target_rate"] = g["target_rate"].iloc[0] if "target_rate" in g else None
        for m in METRICS:
            if m in g:
                vals = pd.to_numeric(g[m], errors="coerce")
                row[f"{m}_mean"] = _round(vals.mean(), 2)
                row[f"{m}_std"] = _round(vals.std(ddof=1), 2) if len(vals.dropna()) > 1 else None
        k = g["keeps_up"].dropna() if "keeps_up" in g else pd.Series(dtype=object)
        row["keeps_up"] = None if k.empty else f"{int(k.astype(bool).sum())}/{len(k)}"
        row["incidents"] = int(g.get("missing", pd.Series([0])).fillna(0).sum() + g.get("duplicates", pd.Series([0])).fillna(0).sum()
                               + g.get("failed", pd.Series([0])).fillna(0).sum() + g.get("timed_out", pd.Series([False])).astype(bool).sum())
        rows.append(row)
    return pd.DataFrame(rows)


def best_configurations(summary: pd.DataFrame) -> list[str]:
    """Conclusions en une ligne par phase, uniquement à partir des mesures (rien n'est supposé)."""
    lines = []
    needed = {"phase", "keeps_up", "achieved_rate_mean", "e2e_fps_mean", "latency_p95_ms_mean"}
    if summary.empty or not needed.issubset(summary.columns):
        return lines
    for phase, g in summary.groupby("phase", sort=False):
        all_up = g[g["keeps_up"].fillna("").map(lambda s: bool(s) and s.split("/")[0] == s.split("/")[1])]
        if not all_up.empty:
            fastest = all_up.sort_values("achieved_rate_mean", ascending=False).iloc[0]
            lowest = all_up.sort_values("latency_p95_ms_mean").iloc[0]
            lines.append(f"**{phase}** — débit le plus élevé suivi en temps réel (toutes les répétitions) : "
                         f"**{fastest['achieved_rate_mean']} img/s** ({fastest['experiment']}, {fastest['description']}) ; "
                         f"latence p95 la plus basse : **{lowest['latency_p95_ms_mean']} ms** ({lowest['experiment']}).")
        bursts = g[g["keeps_up"].isna()]
        if not bursts.empty and bursts["e2e_fps_mean"].notna().any():
            top = bursts.sort_values("e2e_fps_mean", ascending=False).iloc[0]
            lines.append(f"**{phase}** — capacité maximale mesurée en rafale : **{top['e2e_fps_mean']} img/s** "
                         f"({top['experiment']}, {top['description']}).")
        if all_up.empty and bursts.empty:
            lines.append(f"**{phase}** — aucune configuration n'a suivi le débit sur toutes ses répétitions.")
    return lines


def summary_markdown(summary: pd.DataFrame, results: pd.DataFrame, session: str, environment: dict,
                     model_bench: pd.DataFrame | None = None) -> str:
    lines = [f"# Résultats du benchmark — session {session}", ""]
    lines += ["Mesures réelles produites par `modules/benchmark/run_benchmark.py` (aucune valeur estimée).", ""]
    lines += ["## Environnement", ""] + [f"- {k} : {v}" for k, v in environment.items()] + [""]
    lines += ["## Conclusions", ""] + ([f"- {b}" for b in best_configurations(summary)] or ["- (aucune)"]) + [""]
    lines += ["## Synthèse par expérience (moyenne ± écart-type sur les répétitions)", ""]
    if not summary.empty:
        cols = ["phase", "experiment", "description", "runs", "target_rate", "achieved_rate_mean", "e2e_fps_mean",
                "e2e_fps_std", "latency_p50_ms_mean", "latency_p95_ms_mean", "latency_p95_ms_std", "avg_files_per_batch_mean",
                "avg_batch_ms_mean", "max_backlog_mean", "utilization_mean", "keeps_up", "incidents"]
        lines.append(_markdown_table(summary[[c for c in cols if c in summary]]))
    lines += ["", "Colonnes : target/achieved_rate = débit d'arrivée visé/obtenu ; e2e_fps = images terminées par seconde "
              "(de la 1re publication au dernier commit) ; latence = publication -> micro-batch validé ; "
              "utilization = part du temps où Spark exécute un micro-batch ; keeps_up = répétitions où le Consumer "
              "suit le débit (utilisation < 95 % et latence stable) ; "
              "incidents = images manquantes + doublons + échecs d'inférence + délais dépassés.", ""]
    if model_bench is not None and not model_bench.empty:
        lines += ["## Modèle seul (sans Spark) : plafond théorique", "", _markdown_table(model_bench), ""]
    lines += [f"Données brutes : `results.csv` ({len(results)} runs)."]
    return "\n".join(lines) + "\n"


def _markdown_table(df: pd.DataFrame) -> str:
    def cell(v):
        if v is None or (isinstance(v, float) and math.isnan(v)):
            return ""
        return str(v)
    header = "| " + " | ".join(df.columns) + " |"
    sep = "|" + "|".join("---" for _ in df.columns) + "|"
    body = ["| " + " | ".join(cell(v) for v in row) + " |" for row in df.itertuples(index=False)]
    return "\n".join([header, sep, *body])
