"""API d'inférence : charge UNE FOIS le modèle exporté et classe les images envoyées par le Consumer Spark.

Lancement (racine du projet, venv activé) :
    python modules/ml-service/app.py
Documentation interactive : http://127.0.0.1:8000/docs

Endpoints :
    GET  /health        200 si le modèle est chargé, 503 sinon (le Consumer attend ce 200 avant de démarrer)
    GET  /model/info    contrat du modèle + métriques d'évaluation si disponibles
    POST /predict       lot d'images encodées en base64 (utilisé par le Consumer)
    POST /predict/file  une image téléversée (test manuel via /docs ou curl)

Ce service ne ré-entraîne jamais le modèle : l'entraînement est fait hors ligne par train_model.py.
"""
from __future__ import annotations

import base64
import binascii
import json
import logging
import sys
import threading
import time
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Literal

import numpy as np
from fastapi import FastAPI, File, HTTPException, Request, UploadFile
from fastapi.responses import JSONResponse
from pydantic import BaseModel, Field, field_validator

sys.path.insert(0, str(Path(__file__).resolve().parent))

from pneumonia_ml.preprocessing import (CLASS_NAMES, InvalidImageError, label_from_probability,  # noqa: E402
                                        preprocess_bytes)
from pneumonia_ml.settings import Settings, load_settings  # noqa: E402

log = logging.getLogger("ml-service")


# ---------------------------------------------------------------------------------------------------------
# Schémas d'entrée / sortie (validés automatiquement par FastAPI / Pydantic)
# ---------------------------------------------------------------------------------------------------------
class ImageIn(BaseModel):
    id: str = Field(min_length=1, max_length=256, description="Identifiant renvoyé tel quel dans la réponse")
    filename: str | None = Field(default=None, max_length=1024)
    content_base64: str = Field(min_length=1, description="Octets du fichier JPEG/PNG encodés en base64")


class PredictRequest(BaseModel):
    images: list[ImageIn] = Field(min_length=1)

    @field_validator("images")
    @classmethod
    def unique_ids(cls, images: list[ImageIn]) -> list[ImageIn]:
        ids = [img.id for img in images]
        if len(ids) != len(set(ids)):
            raise ValueError("les ids doivent être uniques dans une requête")
        return images


class PredictionOut(BaseModel):
    id: str
    filename: str | None = None
    status: Literal["OK", "REJECTED"]
    label: Literal["NORMAL", "PNEUMONIA"] | None = None
    probability_pneumonia: float | None = Field(default=None, description="Sortie sigmoïde du modèle")
    confidence: float | None = Field(default=None, description="Probabilité de la classe prédite")
    width: int | None = None
    height: int | None = None
    error_code: str | None = None
    error_message: str | None = None


class PredictResponse(BaseModel):
    model_version: str
    threshold: float
    class_names: list[str]
    elapsed_ms: float
    results: list[PredictionOut]


# ---------------------------------------------------------------------------------------------------------
# Modèle
# ---------------------------------------------------------------------------------------------------------
class ModelService:
    """Modèle chargé en mémoire + verrou (TensorFlow n'est pas utilisé de façon concurrente ici)."""

    def __init__(self, settings: Settings):
        from pneumonia_ml.model import load_classifier, model_version

        self.settings = settings
        started = time.perf_counter()
        self.model = load_classifier(settings.model_path, settings.image_size)
        self.version = model_version(settings.model_path)
        self._lock = threading.Lock()
        # Premier appel "à vide" : le coût d'initialisation de TensorFlow n'est pas payé par la 1re vraie image.
        self.predict(np.zeros((1, settings.image_size, settings.image_size, 3), dtype=np.float32))
        log.info("Modèle %s chargé en %.1f s", self.version, time.perf_counter() - started)

    def predict(self, batch: np.ndarray) -> np.ndarray:
        with self._lock:
            return np.asarray(self.model.predict_on_batch(batch)).reshape(-1)

    def classify(self, items: list[tuple[str, str | None, bytes | None, str | None]]) -> list[PredictionOut]:
        """items : (id, nom de fichier, octets ou None, code d'erreur déjà connu)."""
        s = self.settings
        results: dict[str, PredictionOut] = {}
        valid_ids, tensors, sizes = [], [], {}
        for item_id, filename, data, early_error in items:
            if early_error is not None:
                results[item_id] = PredictionOut(id=item_id, filename=filename, status="REJECTED",
                                                 error_code=early_error[0], error_message=early_error[1])
                continue
            try:
                if len(data) > s.max_image_bytes:
                    raise InvalidImageError("FILE_TOO_LARGE", f"{len(data)} octets, maximum {s.max_image_bytes}")
                tensor, size = preprocess_bytes(data, s.image_size, s.min_image_side)
            except InvalidImageError as exc:
                results[item_id] = PredictionOut(id=item_id, filename=filename, status="REJECTED",
                                                 error_code=exc.code, error_message=str(exc))
                continue
            valid_ids.append((item_id, filename))
            tensors.append(tensor)
            sizes[item_id] = size

        if tensors:
            probabilities = self.predict(np.stack(tensors))
            for (item_id, filename), p in zip(valid_ids, probabilities):
                prob = float(p)
                label = label_from_probability(prob, s.threshold)
                results[item_id] = PredictionOut(
                    id=item_id, filename=filename, status="OK", label=label, probability_pneumonia=prob,
                    confidence=prob if label == "PNEUMONIA" else 1.0 - prob,
                    width=sizes[item_id][0], height=sizes[item_id][1])
        return [results[item[0]] for item in items]


# ---------------------------------------------------------------------------------------------------------
# Application
# ---------------------------------------------------------------------------------------------------------
@asynccontextmanager
async def lifespan(app: FastAPI):
    app.state.settings = load_settings()
    app.state.service = None
    app.state.load_error = None
    try:
        app.state.service = ModelService(app.state.settings)
    except Exception as exc:  # le service démarre quand même : /health renverra 503 avec la cause
        log.exception("Échec du chargement du modèle")
        app.state.load_error = f"{type(exc).__name__}: {exc}"
    yield


app = FastAPI(title="Pneumonia inference API", version="1.0.0", lifespan=lifespan,
              description="Projet pédagogique — ne constitue pas un outil de diagnostic médical.")


def _service(request: Request) -> ModelService:
    service = request.app.state.service
    if service is None:
        raise HTTPException(status_code=503, detail=f"Modèle non chargé : {request.app.state.load_error}")
    return service


@app.get("/health")
def health(request: Request):
    service = request.app.state.service
    if service is None:
        return JSONResponse(status_code=503, content={"status": "unavailable", "model_loaded": False,
                                                      "error": request.app.state.load_error})
    s = service.settings
    return {"status": "ok", "model_loaded": True, "model_version": service.version,
            "model_path": str(s.model_path), "input_shape": [s.image_size, s.image_size, 3],
            "threshold": s.threshold, "class_names": list(CLASS_NAMES)}


@app.get("/model/info")
def model_info(request: Request):
    service = _service(request)
    metrics_path = service.settings.metrics_path
    metrics = json.loads(metrics_path.read_text(encoding="utf-8")) if metrics_path.is_file() else None
    return {"model_version": service.version, "threshold": service.settings.threshold,
            "preprocessing": "RGB, redimensionnement 150x150 (bicubique), pixels / 255",
            "output": "probabilité sigmoïde de PNEUMONIA ; PNEUMONIA si probabilité > seuil",
            "evaluation": metrics}


@app.post("/predict", response_model=PredictResponse)
def predict(body: PredictRequest, request: Request):
    service = _service(request)
    if len(body.images) > service.settings.max_images_per_request:
        raise HTTPException(status_code=413, detail=(
            f"{len(body.images)} images dans la requête, maximum {service.settings.max_images_per_request}"))
    started = time.perf_counter()
    items = []
    for img in body.images:
        try:
            items.append((img.id, img.filename, base64.b64decode(img.content_base64, validate=True), None))
        except (binascii.Error, ValueError) as exc:
            items.append((img.id, img.filename, None, ("INVALID_BASE64", f"Contenu base64 invalide : {exc}")))
    results = service.classify(items)
    return PredictResponse(model_version=service.version, threshold=service.settings.threshold,
                           class_names=list(CLASS_NAMES), elapsed_ms=(time.perf_counter() - started) * 1000,
                           results=results)


@app.post("/predict/file", response_model=PredictionOut)
async def predict_file(request: Request, file: UploadFile = File(...)):
    service = _service(request)
    data = await file.read(service.settings.max_image_bytes + 1)
    return service.classify([("0", file.filename, data, None)])[0]


if __name__ == "__main__":
    import uvicorn

    logging.basicConfig(level=logging.INFO, format="%(asctime)s [ml-service] %(levelname)s %(message)s")
    cfg = load_settings()
    uvicorn.run(app, host=cfg.host, port=cfg.port, log_level="info")
