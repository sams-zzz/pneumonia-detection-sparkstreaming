"""Lecture de config.properties (le même fichier que le Producer et le Consumer Scala).

Règles identiques au côté Scala :
- un chemin relatif est résolu par rapport au dossier de config.properties (racine du projet) ;
- le fichier peut être désigné par la variable d'environnement PIPELINE_CONFIG.
"""
from __future__ import annotations

import os
import re
from dataclasses import dataclass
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
    output_dir: Path
    logs_dir: Path
    model_path: Path
    artifacts_dir: Path
    host: str
    port: int
    threshold: float
    image_size: int
    min_image_side: int
    max_images_per_request: int
    max_image_bytes: int
    dashboard_refresh_seconds: int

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
        logs_dir=as_path("pipeline.logs-dir", "logs"),
        model_path=as_path("pipeline.model-path", "models/classifier.keras"),
        artifacts_dir=as_path("pipeline.artifacts-dir", "artifacts"),
        host=get("ml.host", "127.0.0.1"),
        port=as_int("ml.port", 8000),
        threshold=as_float("ml.threshold", 0.5),
        image_size=as_int("ml.image-size", 150),
        min_image_side=as_int("ml.min-image-side", 100),
        max_images_per_request=as_int("ml.max-images-per-request", 64),
        max_image_bytes=as_int("ml.max-image-bytes", 20 * 1024 * 1024),
        dashboard_refresh_seconds=as_int("dashboard.refresh-seconds", 5),
    )
    if not 0.0 < settings.threshold < 1.0:
        raise ValueError(f"ml.threshold doit être strictement entre 0 et 1 (reçu {settings.threshold})")
    if settings.image_size <= 0 or settings.max_images_per_request <= 0:
        raise ValueError("ml.image-size et ml.max-images-per-request doivent être > 0")
    return settings
