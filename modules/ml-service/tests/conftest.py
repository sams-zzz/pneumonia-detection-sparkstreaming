import io
import sys
from pathlib import Path

import numpy as np
import pytest
from PIL import Image

SERVICE_DIR = Path(__file__).resolve().parents[1]
PROJECT_ROOT = SERVICE_DIR.parents[1]
sys.path.insert(0, str(SERVICE_DIR))


def make_image(fmt: str = "JPEG", size=(300, 260), mode: str = "L", seed: int = 0) -> bytes:
    """Image synthétique (bruit) : sert à tester la mécanique, pas la qualité du modèle."""
    rng = np.random.default_rng(seed)
    channels = 1 if mode == "L" else 3
    pixels = rng.integers(0, 256, size=(size[1], size[0], channels), dtype=np.uint8).squeeze()
    buf = io.BytesIO()
    Image.fromarray(pixels, mode=mode).save(buf, format=fmt)
    return buf.getvalue()


@pytest.fixture
def jpeg_bytes() -> bytes:
    return make_image("JPEG")


@pytest.fixture
def png_bytes() -> bytes:
    return make_image("PNG", mode="RGB")
