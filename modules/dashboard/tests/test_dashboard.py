"""Tests du lecteur de résultats et de l'application Streamlit (exécutée en mode headless avec AppTest).
Les fichiers Parquet sont fabriqués ici avec le même schéma et la même structure de dossiers que le Consumer."""
import sys
from datetime import datetime, timedelta
from pathlib import Path

import pandas as pd
import pytest

HERE = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(HERE))

from results_reader import COLUMNS, count_incoming, load_predictions, read_csv_log, streaming_evaluation  # noqa: E402


def record(batch_id, name, status="OK", label="NORMAL", prob=0.2, true_label="NORMAL", t0=datetime(2026, 10, 17, 12)):
    return {"batch_id": batch_id, "file_name": name, "file_path": f"file:/x/{name}", "file_size_bytes": 1000,
            "received_at": t0, "processed_at": t0 + timedelta(seconds=batch_id), "latency_ms": 1500,
            "inference_ms": 12.5 if status == "OK" else None, "status": status,
            "error_code": None if status == "OK" else "DECODE_ERROR",
            "error_message": None if status == "OK" else "illisible",
            "predicted_label": label if status == "OK" else None,
            "pneumonia_probability": prob if status == "OK" else None,
            "confidence": max(prob, 1 - prob) if status == "OK" else None, "threshold": 0.5,
            "true_label": true_label, "source_split": "test", "image_width": 800, "image_height": 600,
            "model_version": "classifier-abc"}


def write_batch(output: Path, batch_id: int, rows, success=True):
    d = output / f"batch_{batch_id:06d}"
    d.mkdir(parents=True)
    pd.DataFrame(rows, columns=COLUMNS).to_parquet(d / "part-00000.snappy.parquet", index=False)
    (d / ".part-00000.snappy.parquet.crc").write_bytes(b"crc")
    if success:
        (d / "_SUCCESS").write_bytes(b"")


@pytest.fixture
def output(tmp_path):
    out = tmp_path / "output" / "predictions"
    write_batch(out, 0, [record(0, "test__NORMAL__a.jpeg"), record(0, "test__PNEUMONIA__b.jpeg", label="PNEUMONIA",
                                                                  prob=0.9, true_label="PNEUMONIA")])
    write_batch(out, 1, [record(1, "test__PNEUMONIA__c.jpeg", label="NORMAL", prob=0.3, true_label="PNEUMONIA"),
                         record(1, "test__NORMAL__bad.jpeg", status="REJECTED")])
    write_batch(out, 2, [record(2, "test__NORMAL__z.jpeg")], success=False)  # en cours d'écriture
    return out


def test_only_committed_batches_are_read(output):
    df, report = load_predictions(output)
    assert report.committed == 2 and report.in_progress == ["batch_000002"]
    assert len(df) == 4 and "test__NORMAL__z.jpeg" not in set(df["file_name"])


def test_duplicate_file_counted_once(output):
    write_batch(output, 3, [record(3, "test__NORMAL__a.jpeg", prob=0.1)])
    df, _ = load_predictions(output)
    assert len(df) == 4
    assert df.loc[df.file_name == "test__NORMAL__a.jpeg", "batch_id"].item() == 3


def test_missing_output_dir_gives_empty_frame(tmp_path):
    df, report = load_predictions(tmp_path / "absent")
    assert df.empty and report.committed == 0


def test_streaming_evaluation_uses_only_labelled_ok_rows(output):
    df, _ = load_predictions(output)
    ev = streaming_evaluation(df)
    assert ev["n"] == 3 and ev["matrix"] == [[1, 0], [1, 1]]
    assert ev["sensitivity"] == 0.5 and ev["specificity"] == 1.0
    assert streaming_evaluation(df.assign(true_label=None)) is None


def test_csv_log_tolerates_partial_last_line_and_replays(tmp_path):
    log = tmp_path / "consumer.csv"
    log.write_text("batch_id,files,ok,rejected,duration_ms\n0,2,2,0,100\n1,2,1,1,90\n1,2,1,1,95\n2,3", encoding="utf-8")
    df = read_csv_log(log)
    assert df["batch_id"].tolist() == [0, 1, 2] or df["batch_id"].tolist() == [0, 1]
    assert df.loc[df.batch_id == 1, "duration_ms"].item() == 95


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
        write_batch(out, 0, [record(0, "test__NORMAL__a.jpeg"),
                             record(0, "test__PNEUMONIA__b.jpeg", label="PNEUMONIA", prob=0.9, true_label="PNEUMONIA")])
        write_batch(out, 1, [record(1, "test__NORMAL__bad.jpeg", status="REJECTED")])
        (root / "logs" / "consumer-batches.csv").write_text(
            "batch_id,files,ok,rejected,duration_ms,started_at_iso,finished_at_iso\n0,2,2,0,800,a,b\n1,1,0,1,90,a,b\n")
    monkeypatch.setenv("PIPELINE_CONFIG", str(root / "config.properties"))
    at = AppTest.from_file(str(HERE / "app.py"), default_timeout=30)
    at.run()
    return at


def test_streamlit_app_without_results(tmp_path, monkeypatch):
    at = _app(tmp_path, monkeypatch, with_results=False)
    assert not at.exception
    assert any("Aucun résultat" in i.value for i in at.info)
    assert any("pédagogique" in w.value for w in at.warning)


def test_streamlit_app_with_results(tmp_path, monkeypatch):
    at = _app(tmp_path, monkeypatch, with_results=True)
    assert not at.exception, at.exception
    metrics = {m.label: m.value for m in at.metric}
    assert metrics["Images traitées"] == "3"
    assert metrics["Prédites PNEUMONIA"] == "1"
    assert metrics["Rejetées"] == "1"
    assert metrics["Exactitude"] == "100.0%"
