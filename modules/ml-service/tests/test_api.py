"""Tests de l'API avec le VRAI modèle (models/classifier.keras). Images synthétiques : on vérifie le contrat
et la cohérence avec un appel direct au modèle, pas la qualité médicale des prédictions."""
import base64

import numpy as np
import pytest
from fastapi.testclient import TestClient

from conftest import PROJECT_ROOT, make_image

MODEL = PROJECT_ROOT / "models" / "classifier.keras"
pytestmark = pytest.mark.skipif(not MODEL.is_file(), reason="models/classifier.keras absent")


@pytest.fixture(scope="module")
def client():
    import app as api
    with TestClient(api.app) as c:
        yield c


def b64(data: bytes) -> str:
    return base64.b64encode(data).decode()


def test_health_reports_loaded_model(client):
    r = client.get("/health")
    assert r.status_code == 200
    body = r.json()
    assert body["model_loaded"] and body["input_shape"] == [150, 150, 3] and body["threshold"] == 0.5
    assert body["class_names"] == ["NORMAL", "PNEUMONIA"]


def test_predict_batch_mixes_valid_and_rejected(client):
    images = [
        {"id": "a", "filename": "a.jpeg", "content_base64": b64(make_image("JPEG", seed=1))},
        {"id": "b", "filename": "b.png", "content_base64": b64(make_image("PNG", mode="RGB", seed=2))},
        {"id": "c", "filename": "c.jpeg", "content_base64": b64(b"\xff\xd8\xff corrompu")},
        {"id": "d", "filename": "d.jpeg", "content_base64": "%%%pas-du-base64%%%"},
        {"id": "e", "filename": "e.jpeg", "content_base64": b64(make_image("JPEG", size=(50, 50)))},
    ]
    r = client.post("/predict", json={"images": images})
    assert r.status_code == 200, r.text
    res = {x["id"]: x for x in r.json()["results"]}
    assert [x["id"] for x in r.json()["results"]] == ["a", "b", "c", "d", "e"], "ordre de la requête conservé"
    for ok in ("a", "b"):
        assert res[ok]["status"] == "OK" and res[ok]["label"] in ("NORMAL", "PNEUMONIA")
        p = res[ok]["probability_pneumonia"]
        assert 0.0 <= p <= 1.0
        assert res[ok]["label"] == ("PNEUMONIA" if p > 0.5 else "NORMAL")
        assert res[ok]["confidence"] == pytest.approx(max(p, 1 - p))
    assert res["c"]["error_code"] == "DECODE_ERROR"
    assert res["d"]["error_code"] == "INVALID_BASE64"
    assert res["e"]["error_code"] == "IMAGE_TOO_SMALL"


def test_api_probability_equals_direct_model_call(client):
    """L'API applique exactement le prétraitement d'entraînement : même résultat qu'un appel direct."""
    import app as api
    from pneumonia_ml.preprocessing import preprocess_bytes

    data = make_image("JPEG", seed=7)
    tensor, _ = preprocess_bytes(data, 150)
    direct = float(api.app.state.service.model.predict(tensor[np.newaxis], verbose=0)[0, 0])
    r = client.post("/predict", json={"images": [{"id": "x", "content_base64": b64(data)}]})
    assert r.json()["results"][0]["probability_pneumonia"] == pytest.approx(direct, abs=1e-5)


@pytest.mark.parametrize("payload", [{}, {"images": []},
                                     {"images": [{"id": "a", "content_base64": "AA=="}, {"id": "a", "content_base64": "AA=="}]}])
def test_malformed_requests_are_rejected_with_422(client, payload):
    assert client.post("/predict", json=payload).status_code == 422


def test_too_many_images_413(client):
    images = [{"id": str(i), "content_base64": "AA=="} for i in range(65)]
    assert client.post("/predict", json={"images": images}).status_code == 413


def test_upload_endpoint(client):
    r = client.post("/predict/file", files={"file": ("x.jpeg", make_image("JPEG"), "image/jpeg")})
    assert r.status_code == 200 and r.json()["status"] == "OK"


def test_model_info(client):
    r = client.get("/model/info")
    assert r.status_code == 200 and r.json()["threshold"] == 0.5
