"""Benchmarks du pipeline : fait varier les paramètres du Producer et du Consumer et mesure le débit réel (FPS)
et la latence de bout en bout. Simple à relancer et à modifier : le plan est un fichier CSV.

Depuis la racine du projet (venv activé, modèle ONNX exporté) :

    python modules/benchmark/run_benchmark.py                   # tout le plan (modules/benchmark/plan.csv)
    python modules/benchmark/run_benchmark.py --phase P1        # une seule phase
    python modules/benchmark/run_benchmark.py --quick           # 1 répétition, 100 images max : vérification rapide
    python modules/benchmark/run_benchmark.py --model-only      # benchmark du modèle seul (sans Spark)
    python modules/benchmark/run_benchmark.py --dry-run         # affiche les runs prévus sans rien lancer

Déroulement d'un run (une ligne du plan x une répétition), tout dans benchmark/runs/<session>/<run>/ :
  1. démarrage du Consumer avec ses propres dossiers (entrée, sortie, checkpoint vierges) et la configuration
     de la ligne ; on attend qu'il soit prêt (modèle chargé, requêtes démarrées) : le chronomètre ne compte
     PAS le démarrage de Spark ni le chargement du modèle ;
  2. chauffe : quelques images (--warmup) sont déposées et traitées avant la mesure (compilation JIT, premier
     micro-batch plus lent) ; elles sont exclues des résultats ;
  3. le Producer publie `images` images au rythme batch-size / interval-ms (graine fixe : mêmes images, même
     ordre à chaque répétition) ;
  4. on attend que toutes les images publiées soient traitées (ou --timeout secondes après la fin du Producer) ;
  5. arrêt du Consumer, calcul des métriques (analysis.py) à partir du manifeste du Producer, des métriques
     des micro-batches et des résultats Parquet, ajout d'une ligne dans benchmark/results/<session>/results.csv.
À la fin : summary.csv et summary.md (moyennes, écarts-types, meilleures configurations).

Les programmes Scala sont lancés directement avec `java @target/benchmark/java-launch.args` (fichier créé une
fois par `sbt benchmark/run`, voir modules/benchmark/src/main/scala/benchmark/WriteLauncher.scala) : c'est
beaucoup plus rapide que de passer par sbt à chaque run.
"""
# =====================================================================================================
# FICHIER : modules/benchmark/run_benchmark.py
# RÔLE    : chef d'orchestre du benchmark. Pour chaque ligne de plan.csv (et chaque répétition) : lance un
#           Consumer neuf, fait une chauffe, lance le Producer avec les réglages de la ligne, attend la fin du
#           traitement, puis calcule les mesures (analysis.py). Écrit results.csv, summary.csv et summary.md.
# LANCÉ PAR : scripts/benchmark.ps1 / benchmark.sh, ou directement "python modules/benchmark/run_benchmark.py".
# =====================================================================================================
from __future__ import annotations

import argparse
import csv
import json
import os
import platform
import shutil
import subprocess
import sys
import time
from datetime import datetime
from pathlib import Path

import pandas as pd

HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[1]
sys.path.insert(0, str(HERE))
sys.path.insert(0, str(ROOT / "modules" / "ml-service"))
sys.path.insert(0, str(ROOT / "modules" / "dashboard"))

from analysis import analyze_run, summarize, summary_markdown  # noqa: E402
from pneumonia_ml.settings import load_settings  # noqa: E402
from results_reader import read_csv_log  # noqa: E402

LAUNCHER = ROOT / "target" / "benchmark" / "java-launch.args"
SPECIAL_COLUMNS = ("phase", "experiment", "description", "images", "repeats")
IMAGE_EXTENSIONS = {".jpg", ".jpeg", ".png"}


def log(msg: str) -> None:
    print(f"{datetime.now():%H:%M:%S} [benchmark] {msg}", flush=True)


# ------------------------------------------------------------------------------------------------ plan
def read_plan(path: Path) -> list[dict]:
    with path.open(encoding="utf-8") as f:
        rows = [r for r in csv.DictReader(f) if r.get("phase") and not r["phase"].startswith("#")]
    for r in rows:
        r["images"] = int(r["images"])
        r["repeats"] = int(r["repeats"])
    return rows


def config_overrides(row: dict) -> dict[str, str]:
    """Les colonnes du plan qui contiennent un point sont des clés de config.properties."""
    return {k: str(v).strip() for k, v in row.items() if "." in k and v not in (None, "")}


# ------------------------------------------------------------------------------------------------ processus
def java_executable() -> str:
    home = os.environ.get("JAVA_HOME")
    if home:
        exe = Path(home) / "bin" / ("java.exe" if os.name == "nt" else "java")
        if exe.is_file():
            return str(exe)
    exe = shutil.which("java")
    if not exe:
        sys.exit("java introuvable (installez Java 17 et/ou définissez JAVA_HOME).")
    return exe


def ensure_launcher(rebuild: bool) -> None:
    if LAUNCHER.is_file() and not rebuild:
        return
    sbt = shutil.which("sbt")
    if not sbt:
        sys.exit("sbt introuvable : impossible de créer target/benchmark/java-launch.args.")
    log("Compilation et préparation du lancement rapide : sbt benchmark/run (une seule fois)…")
    subprocess.run([sbt, "-batch", "benchmark/run"], cwd=ROOT, check=True)
    if not LAUNCHER.is_file():
        sys.exit(f"{LAUNCHER} n'a pas été créé : vérifiez la sortie de sbt ci-dessus.")


def start_java(main_class: str, overrides: dict[str, str], log_file: Path) -> subprocess.Popen:
    cmd = [java_executable(), f"@{LAUNCHER}", main_class] + [f"{k}={v}" for k, v in overrides.items()]
    log_file.parent.mkdir(parents=True, exist_ok=True)
    out = log_file.open("w", encoding="utf-8")
    return subprocess.Popen(cmd, cwd=ROOT, stdout=out, stderr=subprocess.STDOUT)


def stop(proc: subprocess.Popen) -> None:
    if proc.poll() is None:
        proc.terminate()
        try:
            proc.wait(timeout=20)
        except subprocess.TimeoutExpired:
            proc.kill()
            proc.wait()


def wait_until(cond, timeout_s: float, proc: subprocess.Popen | None = None, what: str = "") -> bool:
    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline:
        if cond():
            return True
        if proc is not None and proc.poll() is not None:
            raise RuntimeError(f"le processus s'est arrêté pendant l'attente : {what} (code {proc.returncode})")
        time.sleep(0.2)
    return cond()


def consumed_rows(batch_log: Path) -> int:
    df = read_csv_log(batch_log)
    return int(df["num_input_rows"].sum()) if not df.empty and "num_input_rows" in df else 0


def published_count(manifest: Path) -> int:
    df = read_csv_log(manifest, key=None)
    return int((df["status"] == "COPIED").sum()) if not df.empty and "status" in df else 0


def warmup_sources(source_dir: Path, n: int) -> list[Path]:
    files = sorted(p for p in source_dir.rglob("*") if p.suffix.lower() in IMAGE_EXTENSIONS and not p.name.startswith((".", "_")))
    return files[:n]


def publish_atomically(src: Path, dest: Path) -> None:
    tmp = dest.with_name(f".{dest.name}.tmp")
    shutil.copyfile(src, tmp)
    os.replace(tmp, dest)


# ------------------------------------------------------------------------------------------------ un run
def run_once(row: dict, repeat: int, run_dir: Path, settings, args) -> dict:
    p = lambda sub: (run_dir / sub).as_posix()  # noqa: E731  (chemins absolus, slashs acceptés partout)
    overrides = config_overrides(row)
    common = {
        "pipeline.incoming-dir": p("incoming"),
        "pipeline.output-dir": p("output/predictions"),
        "pipeline.aggregates-dir": p("output/aggregates"),
        "consumer.checkpoint-dir": p("checkpoint"),
        "consumer.batch-log-file": p("logs/consumer-batches.csv"),
        "consumer.ready-file": p("consumer.ready"),
        "producer.state-file": p("state/sent-files.txt"),
        "producer.batch-log-file": p("logs/producer-batches.csv"),
        "producer.manifest-file": p("logs/producer-manifest.csv"),
        "producer.max-images": str(row["images"]),
        "producer.loop": "true",            # autant d'images que demandé, même au-delà de la taille du dataset
        "producer.shuffle": "true",
        "producer.shuffle-seed": "42",      # mêmes images dans le même ordre à chaque répétition
    }
    settings_all = {**common, **overrides}
    (run_dir / "incoming").mkdir(parents=True, exist_ok=True)
    (run_dir / "params.json").write_text(json.dumps({**row, "repeat": repeat, "overrides": settings_all}, indent=2,
                                                    ensure_ascii=False), encoding="utf-8")

    consumer_log = run_dir / "logs" / "consumer-batches.csv"
    consumer = start_java("consumer.StreamingJob", settings_all, run_dir / "consumer.log")
    timed_out = False
    try:
        if not wait_until(lambda: (run_dir / "consumer.ready").is_file(), 300, consumer, "démarrage du Consumer"):
            raise RuntimeError("le Consumer n'est pas prêt après 300 s (voir consumer.log)")

        # Chauffe : images hors mesure (noms "warmup-…", absentes du manifeste du Producer).
        warm = warmup_sources(settings.source_dir if not overrides.get("producer.source-dir")
                              else Path(overrides["producer.source-dir"]), args.warmup)
        for i, src in enumerate(warm):
            publish_atomically(src, run_dir / "incoming" / f"warmup-{i:03d}{src.suffix.lower()}")
        if warm and not wait_until(lambda: consumed_rows(consumer_log) >= len(warm), 180, consumer, "chauffe"):
            raise RuntimeError("la chauffe n'a pas été traitée en 180 s (voir consumer.log)")

        producer = start_java("producer.FileProducer", settings_all, run_dir / "producer.log")
        rate = float(row["producer.batch-size"]) * 1000 / max(float(row["producer.interval-ms"]), 1.0)
        expected_s = row["images"] / max(rate, 0.1)
        try:
            producer.wait(timeout=expected_s + 300)
        except subprocess.TimeoutExpired:
            stop(producer)
            raise RuntimeError("le Producer ne s'est pas terminé dans les temps (voir producer.log)")
        if producer.returncode != 0:
            raise RuntimeError(f"le Producer a échoué (code {producer.returncode}, voir producer.log)")

        published = published_count(run_dir / "logs" / "producer-manifest.csv")
        target = len(warm) + published
        timed_out = not wait_until(lambda: consumed_rows(consumer_log) >= target, args.timeout, consumer, "traitement")
        time.sleep(0.5)
    finally:
        stop(consumer)

    metrics = analyze_run(run_dir, {**row, **overrides}, timed_out=timed_out)
    if not args.keep_images:
        shutil.rmtree(run_dir / "incoming", ignore_errors=True)
    return metrics


# ------------------------------------------------------------------------------------------------ session
def environment() -> dict:
    java = subprocess.run([java_executable(), "-version"], capture_output=True, text=True)
    return {
        "machine": platform.platform(),
        "processeur": platform.processor() or platform.machine(),
        "cœurs logiques": os.cpu_count(),
        "java": next((l for l in (java.stderr + java.stdout).splitlines() if "version" in l), "?"),
        "python": platform.python_version(),
    }


def run_model_benchmark(session_dir: Path, settings, args) -> pd.DataFrame | None:
    out = session_dir / "model_bench.csv"
    overrides = {"bench.output": out.as_posix(), "bench.images": str(args.model_images)}
    log("Benchmark du modèle seul (prétraitement + ONNX, sans Spark)…")
    proc = start_java("consumer.ModelBenchmark", overrides, session_dir / "model_bench.log")
    proc.wait()
    if proc.returncode != 0 or not out.is_file():
        log(f"Échec du benchmark du modèle (voir {session_dir / 'model_bench.log'})")
        return None
    return pd.read_csv(out)


def write_summary(session_dir: Path, results: pd.DataFrame, param_columns: list[str], env: dict,
                  model_bench: pd.DataFrame | None) -> None:
    summary = summarize(results, param_columns)
    summary.to_csv(session_dir / "summary.csv", index=False)
    (session_dir / "summary.md").write_text(
        summary_markdown(summary, results, session_dir.name, env, model_bench), encoding="utf-8")


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--plan", type=Path, default=HERE / "plan.csv")
    ap.add_argument("--phase", action="append", help="ne lancer que cette phase (répétable)")
    ap.add_argument("--experiment", action="append", help="ne lancer que cette expérience (répétable)")
    ap.add_argument("--repeats", type=int, help="nombre de répétitions (remplace celui du plan)")
    ap.add_argument("--images", type=int, help="images par run (remplace celui du plan)")
    ap.add_argument("--quick", action="store_true", help="1 répétition et 100 images max par run")
    ap.add_argument("--warmup", type=int, default=10, help="images de chauffe, exclues de la mesure (défaut 10)")
    ap.add_argument("--timeout", type=float, default=180, help="attente max (s) après la fin du Producer")
    ap.add_argument("--model", action="store_true", help="ajouter le benchmark du modèle seul")
    ap.add_argument("--model-only", action="store_true", help="uniquement le benchmark du modèle seul")
    ap.add_argument("--model-images", type=int, default=200)
    ap.add_argument("--keep-images", action="store_true", help="garder les images copiées de chaque run")
    ap.add_argument("--rebuild-launcher", action="store_true", help="relancer sbt benchmark/run (après un changement de code)")
    ap.add_argument("--dry-run", action="store_true")
    args = ap.parse_args(argv)

    settings = load_settings()
    plan = read_plan(args.plan)
    if args.phase:
        plan = [r for r in plan if r["phase"] in args.phase]
    if args.experiment:
        plan = [r for r in plan if r["experiment"] in args.experiment]
    for r in plan:
        if args.repeats:
            r["repeats"] = args.repeats
        if args.images:
            r["images"] = args.images
        if args.quick:
            r["repeats"], r["images"] = 1, min(r["images"], 100)
    if args.model_only:
        plan = []

    runs = [(r, k) for r in plan for k in range(1, r["repeats"] + 1)]
    log(f"{len(runs)} run(s) prévus ({len(plan)} expérience(s))")
    if args.dry_run:
        for r, k in runs:
            log(f"  {r['phase']}/{r['experiment']} r{k} : {r['images']} images, {config_overrides(r)}")
        return 0

    if not settings.onnx_model_path.is_file():
        sys.exit(f"Modèle ONNX introuvable : {settings.onnx_model_path}. Exportez-le : python modules/ml-service/train_model.py export")
    ensure_launcher(args.rebuild_launcher)
    session = datetime.now().strftime("%Y%m%d-%H%M%S")
    session_dir = settings.benchmark_dir / "results" / session
    runs_dir = settings.benchmark_dir / "runs" / session
    session_dir.mkdir(parents=True, exist_ok=True)
    env = environment()
    (session_dir / "environment.json").write_text(json.dumps(env, indent=2, ensure_ascii=False), encoding="utf-8")
    param_columns = sorted({k for r in plan for k in config_overrides(r)})

    results_file = session_dir / "results.csv"
    all_rows: list[dict] = []
    for i, (row, k) in enumerate(runs, start=1):
        run_id = f"{row['phase']}-{row['experiment']}-r{k}"
        log(f"[{i}/{len(runs)}] {run_id} : {row['description']}")
        started = time.monotonic()
        try:
            metrics = run_once(row, k, runs_dir / run_id, settings, args)
            error = ""
        except Exception as exc:  # un run raté n'arrête pas la session : il est noté et on continue
            metrics, error = {}, f"{type(exc).__name__}: {exc}"
            log(f"   ÉCHEC : {error}")
        record = {"session": session, "run_id": run_id, "phase": row["phase"], "experiment": row["experiment"],
                  "description": row["description"], "repeat": k, **config_overrides(row), **metrics,
                  "error": error, "duration_s": round(time.monotonic() - started, 1)}
        all_rows.append(record)
        pd.DataFrame(all_rows).to_csv(results_file, index=False)  # réécrit après chaque run : rien n'est perdu
        if metrics:
            log(f"   publiées {metrics.get('published')} à {metrics.get('achieved_rate')} img/s -> "
                f"{metrics.get('completed')} terminées, {metrics.get('e2e_fps')} img/s de bout en bout, "
                f"latence p50 {metrics.get('latency_p50_ms')} ms / p95 {metrics.get('latency_p95_ms')} ms, "
                f"suit le débit : {metrics.get('keeps_up')}")

    model_bench = run_model_benchmark(session_dir, settings, args) if (args.model or args.model_only) else None
    results = pd.DataFrame(all_rows)
    write_summary(session_dir, results, param_columns, env, model_bench)
    log(f"Terminé. Résultats : {session_dir / 'summary.md'}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
