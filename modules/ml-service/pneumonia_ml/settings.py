"""Lecture de config.properties (le même fichier que le Producer et le Consumer Scala).

Règles identiques au côté Scala :
- un chemin relatif est résolu par rapport au dossier de config.properties (racine du projet) ;
- le fichier peut être désigné par la variable d'environnement PIPELINE_CONFIG.
"""
# =====================================================================================================
# FICHIER : modules/ml-service/pneumonia_ml/settings.py
# RÔLE    : lire config.properties côté Python et fournir un objet Settings (chemins absolus, seuil, taille
#           d'image...). Équivalent Python de common/PipelineConfig.scala.
# UTILISÉ PAR : train_model.py, le dashboard (app.py, send_image.py), le benchmark (run_benchmark.py).
# =====================================================================================================
from __future__ import annotations

import os
import re
from dataclasses import dataclass, field
from pathlib import Path

CONFIG_FILE_NAME = "config.properties"


def parse_properties(text: str) -> dict[str, str]:
    """Analyse un fichier .properties simple (une clé=valeur par ligne).

    Gère les commentaires (# et !), les séparateurs '=' et ':' et l'échappement par antislash comme Java
    (``C:\\\\data`` -> ``C:\\data``). Les valeurs sur plusieurs lignes ne sont pas prises en charge.
    """
    props: dict[str, str] = {}
    for raw in text.splitlines():
        line = raw.strip()
        if not line or line[0] in "#!":
            continue
        match = re.match(r"^((?:[^=:\s\\]|\\.)+)\s*[=:]?\s*(.*)$", line)
        if not match:
            continue
        props[_unescape(match.group(1))] = _unescape(match.group(2)).strip()
    return props


def _unescape(value: str) -> str:
    out, i = [], 0
    specials = {"t": "\t", "n": "\n", "r": "\r", "f": "\f"}
    while i < len(value):
        ch = value[i]
        if ch == "\\" and i + 1 < len(value):
            nxt = value[i + 1]
            out.append(specials.get(nxt, nxt))
            i += 2
        else:
            out.append(ch)
            i += 1
    return "".join(out)


def find_config_file(start: Path | None = None) -> Path:
    """PIPELINE_CONFIG, sinon recherche de config.properties en remontant depuis `start` puis depuis ce fichier."""
    env = os.environ.get("PIPELINE_CONFIG")
    if env:
        path = Path(env).expanduser().resolve()
        if not path.is_file():
            raise FileNotFoundError(f"PIPELINE_CONFIG pointe vers un fichier introuvable : {path}")
        return path
    for origin in (start or Path.cwd(), Path(__file__).resolve()):
        for folder in [origin, *origin.parents]:
            candidate = folder / CONFIG_FILE_NAME
            if candidate.is_file():
                return candidate.resolve()
    raise FileNotFoundError(
        f"{CONFIG_FILE_NAME} introuvable. Lancez la commande depuis la racine du projet "
        "ou définissez la variable d'environnement PIPELINE_CONFIG."
    )


@dataclass(frozen=True)
class Settings:
    project_root: Path
    dataset_dir: Path
    incoming_dir: Path
    output_dir: Path          # résultats Parquet du Consumer (writeStream.format("parquet"))
    aggregates_dir: Path      # agrégations en temps réel (window_counts.csv, stats_by_label.csv)
    logs_dir: Path
    consumer_batch_log: Path  # métriques par micro-batch (StreamingQueryListener)
    producer_batch_log: Path  # un ligne par lot publié
    producer_manifest: Path   # une ligne par image publiée (heure exacte de publication)
    source_dir: Path          # images diffusées par le Producer
    benchmark_dir: Path
    model_path: Path          # modèle Keras (source de l'export)
    onnx_model_path: Path     # modèle exporté, chargé par le Consumer Spark
    artifacts_dir: Path
    threshold: float
    image_size: int
    min_image_side: int
    dashboard_refresh_seconds: int
    properties: dict = field(default_factory=dict, compare=False, repr=False)  # toutes les clés du fichier

    @property
    def metrics_path(self) -> Path:
        """Métriques du modèle déployé (celui de pipeline.model-path)."""
        return self.artifacts_dir / "metrics.json"


def load_settings(config_file: Path | None = None) -> Settings:
    path = config_file or find_config_file()
    props = parse_properties(path.read_text(encoding="utf-8"))
    root = path.parent

    def get(key: str, default: str) -> str:
        value = props.get(key, "").strip()
        return value if value else default

    def as_path(key: str, default: str) -> Path:
        raw = get(key, default)
        if re.match(r"^[A-Za-z]:[^/\\]", raw):
            raise ValueError(
                f"Paramètre '{key}' : le chemin '{raw}' semble avoir perdu ses antislashs. "
                "Écrivez C:/dossier/sous-dossier ou C:\\\\dossier\\\\sous-dossier dans config.properties."
            )
        p = Path(raw).expanduser()
        return (p if p.is_absolute() else root / p).resolve()

    def as_int(key: str, default: int) -> int:
        try:
            return int(get(key, str(default)))
        except ValueError as exc:
            raise ValueError(f"Paramètre '{key}' : '{props.get(key)}' n'est pas un entier") from exc

    def as_float(key: str, default: float) -> float:
        try:
            return float(get(key, str(default)))
        except ValueError as exc:
            raise ValueError(f"Paramètre '{key}' : '{props.get(key)}' n'est pas un nombre") from exc

    settings = Settings(
        project_root=root,
        dataset_dir=as_path("pipeline.dataset-dir", "data/chest_xray"),
        incoming_dir=as_path("pipeline.incoming-dir", "data/incoming"),
        output_dir=as_path("pipeline.output-dir", "output/predictions"),
        aggregates_dir=as_path("pipeline.aggregates-dir", "output/aggregates"),
        logs_dir=as_path("pipeline.logs-dir", "logs"),
        consumer_batch_log=as_path("consumer.batch-log-file", "logs/consumer-batches.csv"),
        producer_batch_log=as_path("producer.batch-log-file", "logs/producer-batches.csv"),
        producer_manifest=as_path("producer.manifest-file", "logs/producer-manifest.csv"),
        source_dir=as_path("producer.source-dir", "data/chest_xray/test"),
        benchmark_dir=as_path("pipeline.benchmark-dir", "benchmark"),
        model_path=as_path("pipeline.model-path", "models/classifier.keras"),
        onnx_model_path=as_path("pipeline.onnx-model-path", "models/classifier.onnx"),
        artifacts_dir=as_path("pipeline.artifacts-dir", "artifacts"),
        threshold=as_float("ml.threshold", 0.5),
        image_size=as_int("ml.image-size", 150),
        min_image_side=as_int("ml.min-image-side", 100),
        dashboard_refresh_seconds=as_int("dashboard.refresh-seconds", 5),
        properties=dict(props),
    )
    if not 0.0 < settings.threshold < 1.0:
        raise ValueError(f"ml.threshold doit être strictement entre 0 et 1 (reçu {settings.threshold})")
    if settings.image_size <= 0:
        raise ValueError("ml.image-size doit être > 0")
    return settings
