"""Tests sur de vraies radiographies (ignorés si le dataset n'est pas configuré)."""
import base64

import numpy as np
import pytest
from fastapi.testclient import TestClient

from conftest import PROJECT_ROOT
from pneumonia_ml.settings import load_settings

SETTINGS = load_settings(PROJECT_ROOT / "config.properties")
TEST_DIR = SETTINGS.dataset_dir / "test"
MODEL = SETTINGS.model_path
pytestmark = pytest.mark.skipif(not (TEST_DIR / "NORMAL").is_dir() or not MODEL.is_file(),
                                reason="dataset ou modèle absent")


def sample(label: str, n: int):
    return sorted(p for p in (TEST_DIR / label).iterdir() if p.suffix.lower() in {".jpeg", ".jpg", ".png"})[:n]


@pytest.fixture(scope="module")
def client():
    import app as api
    with TestClient(api.app) as c:
        yield c


def test_predictions_on_both_classes_match_offline_model(client):
    import app as api
    from pneumonia_ml.preprocessing import preprocess_bytes

    files = [(p, "NORMAL") for p in sample("NORMAL", 16)] + [(p, "PNEUMONIA") for p in sample("PNEUMONIA", 16)]
    images = [{"id": str(i), "filename": p.name, "content_base64": base64.b64encode(p.read_bytes()).decode()}
              for i, (p, _) in enumerate(files)]
    r = client.post("/predict", json={"images": images})
    assert r.status_code == 200, r.text
    results = r.json()["results"]
    assert all(x["status"] == "OK" for x in results), "les vraies radiographies doivent toutes être acceptées"

    # Même probabilité que le modèle appelé directement sur le prétraitement d'entraînement.
    batch = np.stack([preprocess_bytes(p.read_bytes(), 150)[0] for p, _ in files])
    direct = api.app.state.service.model.predict(batch, verbose=0).ravel()
    np.testing.assert_allclose([x["probability_pneumonia"] for x in results], direct, atol=1e-5)

    predicted = {x["label"] for x in results}
    assert predicted == {"NORMAL", "PNEUMONIA"}, "le modèle doit produire les deux classes sur cet échantillon"
    pneumonia_hits = sum(x["label"] == "PNEUMONIA" for x, (_, t) in zip(results, files) if t == "PNEUMONIA")
    assert pneumonia_hits >= 12, f"rappel PNEUMONIA anormalement bas sur l'échantillon : {pneumonia_hits}/16"
