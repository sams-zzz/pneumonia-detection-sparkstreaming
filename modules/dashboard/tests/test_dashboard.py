"""Tests du lecteur de résultats et de l'application Streamlit (exécutée en mode headless avec AppTest).

Les fichiers sont fabriqués ici avec la même structure que le puits Parquet de Spark : des fichiers
part-*.parquet et un journal _spark_metadata/ (un fichier par micro-batch validé : "v1" puis une ligne JSON
par fichier Parquet ; un fichier N.compact tous les 10 micro-batches regroupe les précédents)."""
# =====================================================================================================
# FICHIER : modules/dashboard/tests/test_dashboard.py
# RÔLE    : tests automatiques (pytest) du dashboard. On fabrique de faux résultats Spark dans un dossier
#           temporaire, puis on vérifie :
#           - que results_reader.py ne lit que les fichiers validés ;
#           - les calculs : justesse, latence, lecture des CSV ;
#           - que la page Streamlit s'affiche sans erreur, avec les bons chiffres.
# LANCÉ PAR : python -m pytest modules/dashboard/tests
# =====================================================================================================
import json
import sys
from datetime import datetime, timedelta
from pathlib import Path

import pandas as pd
import pytest

HERE = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(HERE))

from results_reader import (COLUMNS, committed_files, count_incoming, end_to_end, epoch_ms, load_predictions,  # noqa: E402
                            read_csv_log, streaming_evaluation)

T0 = datetime(2026, 10, 17, 12)


def record(batch_id, name, status="OK", label="NORMAL", prob=0.2, true_label="NORMAL"):
    ok = status == "OK"
    return {"batch_id": batch_id, "file_name": name, "file_path": f"file:/x/{name}", "file_size_bytes": 1000,
            "received_at": T0, "processing_started_at": T0 + timedelta(seconds=batch_id),
            "processed_at": T0 + timedelta(seconds=batch_id, milliseconds=300), "latency_ms": 1500,
            "preprocess_ms": 20.0, "inference_ms": 4.0 if status != "REJECTED" else None, "status": status,
            "error_code": None if ok else ("DECODE_ERROR" if status == "REJECTED" else "INFERENCE_ERROR"),
            "error_message": None if ok else "erreur",
            "predicted_label": label if ok else None, "pneumonia_probability": prob if ok else None,
            "confidence": max(prob, 1 - prob) if ok else None, "threshold": 0.5,
            "true_label": true_label, "source_split": "test", "image_width": 800, "image_height": 600,
            "model_version": "classifier-abc"}


def write_part(output: Path, name: str, rows):
    output.mkdir(parents=True, exist_ok=True)
    pd.DataFrame(rows, columns=COLUMNS).to_parquet(output / name, index=False)


def commit(output: Path, batch: int, names, compact=False, action="add"):
    meta = output / "_spark_metadata"
    meta.mkdir(parents=True, exist_ok=True)
    lines = ["v1"] + [json.dumps({"path": f"file:///somewhere/else/{n}", "size": 1, "isDir": False,
                                  "modificationTime": 0, "blockReplication": 1, "blockSize": 1, "action": action})
                      for n in names]
    (meta / (f"{batch}.compact" if compact else str(batch))).write_text("\n".join(lines), encoding="utf-8")
    (meta / f".{batch}.crc").write_bytes(b"crc")  # fichiers de contrôle Hadoop : à ignorer


@pytest.fixture
def output(tmp_path):
    out = tmp_path / "output" / "predictions"
    write_part(out, "part-00000-a.snappy.parquet", [record(0, "test__NORMAL__a.jpeg"),
                                                    record(0, "test__PNEUMONIA__b.jpeg", label="PNEUMONIA", prob=0.9,
                                                           true_label="PNEUMONIA")])
    commit(out, 0, ["part-00000-a.snappy.parquet"])
    write_part(out, "part-00000-b.snappy.parquet", [record(1, "test__PNEUMONIA__c.jpeg", label="NORMAL", prob=0.3,
                                                           true_label="PNEUMONIA"),
                                                    record(1, "test__NORMAL__bad.jpeg", status="REJECTED"),
                                                    record(1, "test__NORMAL__ko.jpeg", status="FAILED")])
    commit(out, 1, ["part-00000-b.snappy.parquet"])
    # Fichier écrit par un micro-batch interrompu (jamais validé) : Spark l'ignore, nous aussi.
    write_part(out, "part-00000-orphan.snappy.parquet", [record(2, "test__NORMAL__z.jpeg")])
    return out


def test_only_committed_files_are_read(output):
    df, report = load_predictions(output)
    assert report.committed_files == 2 and report.micro_batches == 2
    assert len(df) == 5 and "test__NORMAL__z.jpeg" not in set(df["file_name"])


def test_compact_file_replaces_previous_entries_and_delete_is_honoured(output):
    write_part(output, "part-00000-c.snappy.parquet", [record(10, "test__NORMAL__k.jpeg")])
    commit(output, 9, ["part-00000-a.snappy.parquet", "part-00000-b.snappy.parquet"], compact=True)
    commit(output, 10, ["part-00000-c.snappy.parquet"])
    assert {p.name for p, _ in committed_files(output)} == {"part-00000-a.snappy.parquet", "part-00000-b.snappy.parquet",
                                                           "part-00000-c.snappy.parquet"}
    commit(output, 11, ["part-00000-c.snappy.parquet"], action="delete")
    assert "part-00000-c.snappy.parquet" not in {p.name for p, _ in committed_files(output)}


def test_duplicates_kept_on_demand_and_deduplicated_by_default(output):
    write_part(output, "part-00000-d.snappy.parquet", [record(3, "test__NORMAL__a.jpeg", prob=0.1)])
    commit(output, 3, ["part-00000-d.snappy.parquet"])
    df, _ = load_predictions(output)
    assert len(df) == 5 and df.loc[df.file_name == "test__NORMAL__a.jpeg", "batch_id"].item() == 3
    raw, _ = load_predictions(output, dedupe=False)
    assert len(raw) == 6, "le benchmark doit pouvoir compter les doublons"


def test_missing_output_dir_gives_empty_frame(tmp_path):
    df, report = load_predictions(tmp_path / "absent")
    assert df.empty and report.committed_files == 0


def test_streaming_evaluation_uses_only_labelled_ok_rows(output):
    df, _ = load_predictions(output)
    ev = streaming_evaluation(df)
    assert ev["n"] == 3 and ev["matrix"] == [[1, 0], [1, 1]]
    assert ev["sensitivity"] == 0.5 and ev["specificity"] == 1.0
    assert streaming_evaluation(df.assign(true_label=None)) is None


def test_epoch_ms_treats_spark_timestamps_as_utc():
    s = pd.Series(pd.to_datetime(["1970-01-01 00:00:01.5"]))
    assert epoch_ms(s).tolist() == [1500]


def test_end_to_end_latency_joins_manifest_results_and_commits(output):
    df, _ = load_predictions(output)
    manifest = pd.DataFrame({"batch_id": [1, 1, 2], "file_name": ["test__NORMAL__a.jpeg", "test__PNEUMONIA__c.jpeg", "x.jpeg"],
                             "status": ["COPIED", "COPIED", "COPIED"], "published_at_ms": [1000, 1100, 1200]})
    batches = pd.DataFrame({"batch_id": [0, 1], "trigger_start_ms": [1500, 2500], "committed_at_ms": [2400, 3300]})
    e2e = end_to_end(manifest, batches, df)
    assert e2e.set_index("file_name")["latency_ms"].to_dict() == {"test__NORMAL__a.jpeg": 1400, "test__PNEUMONIA__c.jpeg": 2200}


def test_csv_log_tolerates_partial_last_line_and_replays(tmp_path):
    log = tmp_path / "consumer.csv"
    log.write_text("batch_id,num_input_rows,ok\n0,2,2\n1,2,1\n1,2,2\n2,3", encoding="utf-8")
    df = read_csv_log(log)
    assert df["batch_id"].tolist()[:2] == [0, 1]
    assert df.loc[df.batch_id == 1, "ok"].item() == 2


def test_count_incoming_ignores_temporary_files(tmp_path):
    (tmp_path / "a.jpeg").write_bytes(b"x")
    (tmp_path / ".b.jpeg.tmp").write_bytes(b"x")
    assert count_incoming(tmp_path) == 1


def _app(tmp_path, monkeypatch, with_results):
    from streamlit.testing.v1 import AppTest
    root = tmp_path / "projet"
    (root / "logs").mkdir(parents=True)
    (root / "config.properties").write_text("dashboard.refresh-seconds=5\n", encoding="utf-8")
    if with_results:
        out = root / "output" / "predictions"
        write_part(out, "part-0.parquet", [record(0, "test__NORMAL__a.jpeg"),
                                           record(0, "test__PNEUMONIA__b.jpeg", label="PNEUMONIA", prob=0.9, true_label="PNEUMONIA")])
        write_part(out, "part-1.parquet", [record(1, "test__NORMAL__bad.jpeg", status="REJECTED")])
        commit(out, 0, ["part-0.parquet"]); commit(out, 1, ["part-1.parquet"])
        (root / "output" / "aggregates").mkdir(parents=True)
        (root / "output" / "aggregates" / "window_counts.csv").write_text(
            "window_start,window_end,category,images,avg_confidence,avg_latency_ms\n"
            "2026-10-17T12:00:00,2026-10-17T12:00:10,NORMAL,1,0.8,1500\n", encoding="utf-8")
        header = ("batch_id,num_input_rows,ok,rejected,failed,trigger_start_ms,committed_at_ms,trigger_execution_ms,"
                  "add_batch_ms,get_batch_ms,latest_offset_ms,query_planning_ms,wal_commit_ms,commit_offsets_ms,"
                  "avg_preprocess_ms,avg_inference_ms,input_rows_per_s,processed_rows_per_s,trigger_interval_ms,max_files_per_trigger")
        (root / "logs" / "consumer-batches.csv").write_text(
            header + "\n0,2,2,0,0,1000,1800,800,600,50,40,20,30,40,20.0,4.0,2.0,2.5,1000,50\n"
                     "1,1,0,1,0,2000,2300,300,200,20,30,10,20,20,15.0,,1.0,3.3,1000,50\n", encoding="utf-8")
        (root / "logs" / "producer-manifest.csv").write_text(
            "batch_id,file_name,status,bytes,published_at_ms,atomic,error\n"
            '1,"test__NORMAL__a.jpeg",COPIED,10,900,true,""\n1,"test__NORMAL__bad.jpeg",COPIED,10,1900,true,""\n',
            encoding="utf-8")
        session = root / "benchmark" / "results" / "20261017-120000"
        session.mkdir(parents=True)
        pd.DataFrame([{"phase": "P1", "experiment": "A", "description": "1 img/s", "achieved_rate": 1.0, "e2e_fps": 1.0,
                       "latency_p95_ms": 900.0, "keeps_up": True}]).to_csv(session / "results.csv", index=False)
        pd.DataFrame([{"phase": "P1", "experiment": "A", "description": "1 img/s", "runs": 1, "achieved_rate_mean": 1.0,
                       "e2e_fps_mean": 1.0, "latency_p95_ms_mean": 900.0, "keeps_up": "1/1"}]).to_csv(session / "summary.csv", index=False)
        (session / "summary.md").write_text("# x\n\n## Conclusions\n\n- **P1** — test\n\n## Synthèse\n", encoding="utf-8")
    monkeypatch.setenv("PIPELINE_CONFIG", str(root / "config.properties"))
    at = AppTest.from_file(str(HERE / "app.py"), default_timeout=60)
    at.run()
    return at


def test_streamlit_app_without_results(tmp_path, monkeypatch):
    at = _app(tmp_path, monkeypatch, with_results=False)
    assert not at.exception, at.exception
    assert any("Aucun résultat" in i.value for i in at.info)
    assert any("Aucun benchmark" in i.value for i in at.info)
    assert any("pédagogique" in w.value for w in at.warning)


def test_streamlit_app_with_results(tmp_path, monkeypatch):
    at = _app(tmp_path, monkeypatch, with_results=True)
    assert not at.exception, at.exception
    metrics = {m.label: m.value for m in at.metric}
    assert metrics["Images traitées"] == "3"
    assert metrics["Prédites PNEUMONIA"] == "1"
    assert metrics["Rejetées"] == "1"
    assert metrics["Exactitude"] == "100.0%"
    assert metrics["Micro-batches"] == "2"
    assert metrics["Latence p50 / p95"] != "—", "latence de bout en bout calculée à partir du manifeste"
