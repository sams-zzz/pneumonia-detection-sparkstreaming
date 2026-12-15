"""Tests des calculs du benchmark sur des chronologies fabriquées (valeurs connues à l'avance)."""
# =====================================================================================================
# FICHIER : modules/benchmark/tests/test_analysis.py
# RÔLE    : tests pytest de analysis.py. On fabrique de faux runs dont on connaît les bons chiffres à
#           l'avance (latence, débit, utilisation...) et on vérifie que les calculs les retrouvent.
# LANCEMENT : python -m pytest modules/benchmark/tests
# =====================================================================================================
import sys
from pathlib import Path

import pandas as pd

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from analysis import compute_metrics, keeps_up_rule, max_backlog, summarize, summary_markdown  # noqa: E402

PARAMS = {"producer.batch-size": 2, "producer.interval-ms": 1000, "images": 20}


def scenario(n=20, per_batch=2, interval=1000, processing_ms=lambda b: 500, lost=()):
    """Simule un vrai Consumer : n images publiées par lots de per_batch toutes les `interval` ms ; un micro-batch
    par lot, qui démarre à la publication du lot ou à la fin du micro-batch précédent (Spark n'en exécute qu'un
    à la fois) et dure processing_ms(numéro du lot)."""
    manifest, batches, preds = [], [], []
    end_prev = 0
    for b in range(n // per_batch):
        t = b * interval
        start = max(t, end_prev)
        end_prev = start + processing_ms(b)
        batches.append({"batch_id": b, "num_input_rows": per_batch, "trigger_start_ms": start, "committed_at_ms": end_prev,
                        "trigger_execution_ms": processing_ms(b), "add_batch_ms": processing_ms(b) - 50,
                        "processed_rows_per_s": per_batch * 1000 / processing_ms(b)})
        for j in range(per_batch):
            i = b * per_batch + j
            name = f"test__NORMAL__{i}.jpeg"
            manifest.append({"batch_id": b + 1, "file_name": name, "status": "COPIED", "published_at_ms": t})
            if i not in lost:
                preds.append({"file_name": name, "batch_id": b, "status": "OK", "preprocess_ms": 20.0, "inference_ms": 4.0})
    producer = pd.DataFrame({"batch_id": range(1, n // per_batch + 1), "lag_ms": [0] * (n // per_batch)})
    return pd.DataFrame(manifest), producer, pd.DataFrame(batches), pd.DataFrame(preds)


def test_stable_latency_keeps_up_with_exact_values():
    m = compute_metrics(*scenario(), params=PARAMS)
    assert m["published"] == 20 and m["completed"] == 20 and m["missing"] == 0 and m["duplicates"] == 0
    assert m["target_rate"] == 2.0 and m["achieved_rate"] == 2.0, "20 images sur 10 lots d'1 s"
    assert m["latency_p50_ms"] == 500 and m["latency_p95_ms"] == 500 and m["wait_p50_ms"] == 0
    assert m["e2e_fps"] == round(20 * 1000 / 9500, 3), "de la 1re publication (0 ms) au dernier commit (9500 ms)"
    assert m["utilization"] == round(10 * 500 / 9500, 3), "Spark occupé la moitié du temps : il attend entre deux lots"
    assert m["keeps_up"] is True and m["ok"] == 20 and m["avg_inference_ms"] == 4.0 and m["max_backlog"] == 2


def test_slower_consumer_than_arrivals_is_falling_behind():
    # 1,5 s de traitement par lot alors qu'un lot arrive chaque seconde : micro-batches enchaînés sans pause.
    m = compute_metrics(*scenario(processing_ms=lambda b: 1500), params=PARAMS)
    assert m["utilization"] == 1.0 and m["keeps_up"] is False
    assert m["latency_max_ms"] == 10 * 1500 - 9 * 1000, "le dernier lot attend la fin des 9 précédents"
    assert m["e2e_fps"] < m["achieved_rate"]


def test_missing_images_are_counted_and_prevent_keeps_up():
    m = compute_metrics(*scenario(lost=(5, 6)), params=PARAMS)
    assert m["completed"] == 18 and m["missing"] == 2 and m["keeps_up"] is False


def test_duplicates_are_counted_not_hidden():
    manifest, producer, batches, preds = scenario()
    preds = pd.concat([preds, preds.iloc[[0]].assign(batch_id=99)])
    m = compute_metrics(manifest, producer, batches, preds, params=PARAMS)
    assert m["duplicates"] == 1 and m["completed"] == 20


def test_burst_is_a_capacity_test_not_a_real_time_verdict():
    m = compute_metrics(*scenario(per_batch=20, interval=0, processing_ms=lambda b: 3000), params={**PARAMS, "producer.interval-ms": 0})
    assert m["keeps_up"] is None and m["target_rate"] is None


def test_keeps_up_rule_and_backlog():
    assert keeps_up_rule(pd.Series([100.0] * 20), 1000, 10) is True
    assert keeps_up_rule(pd.Series([100.0 * i for i in range(1, 21)]), 1000, 10) is False
    assert keeps_up_rule(pd.Series([100.0] * 20), 0, 10) is None
    assert keeps_up_rule(pd.Series([100.0] * 20), 1000, 10, utilization=0.97) is False, "saturé même si la latence est stable"
    assert max_backlog(pd.Series([0, 0, 0, 10]), pd.Series([5, 6, 20, 21])) == 3


def test_summary_and_markdown():
    rows = []
    for rep in (1, 2):
        m = compute_metrics(*scenario(), params=PARAMS)
        rows.append({"phase": "P1", "experiment": "B", "description": "2 img/s", "repeat": rep,
                     "producer.batch-size": 2, "producer.interval-ms": 1000, **m})
    results = pd.DataFrame(rows)
    summary = summarize(results, ["producer.batch-size", "producer.interval-ms"])
    assert summary.loc[0, "runs"] == 2 and summary.loc[0, "keeps_up"] == "2/2" and summary.loc[0, "incidents"] == 0
    md = summary_markdown(summary, results, "test", {"cœurs": 8})
    assert "## Conclusions" in md and "2.0 img/s" in md
