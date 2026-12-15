# =====================================================================================================
# FICHIER : modules/ml-service/tests/test_preprocessing_and_settings.py
# RÔLE    : tests pytest du prétraitement Python (forme, valeurs, identique au notebook, codes de rejet,
#           règle du seuil) et de la lecture de config.properties (chemins Windows, chemins relatifs).
# =====================================================================================================
import io

import numpy as np
import pytest
from PIL import Image

from conftest import make_image
from pneumonia_ml.preprocessing import (InvalidImageError, label_from_probability, normalize, preprocess_bytes,
                                        to_uint8_array)
from pneumonia_ml.settings import load_settings, parse_properties


def test_preprocess_shape_dtype_range(jpeg_bytes):
    tensor, size = preprocess_bytes(jpeg_bytes, 150, 100)
    assert tensor.shape == (150, 150, 3) and tensor.dtype == np.float32
    assert 0.0 <= tensor.min() and tensor.max() <= 1.0
    assert size == (300, 260)


def test_grayscale_becomes_three_identical_channels(jpeg_bytes):
    tensor, _ = preprocess_bytes(jpeg_bytes, 150)
    assert np.array_equal(tensor[..., 0], tensor[..., 1]) and np.array_equal(tensor[..., 1], tensor[..., 2])


def test_identical_to_notebook_code(png_bytes):
    """Le prétraitement partagé doit donner exactement le même tenseur que le code du notebook."""
    notebook = np.array([np.array(Image.open(io.BytesIO(png_bytes)).convert("RGB").resize((150, 150)))])
    notebook = notebook.astype("float32") / 255.0
    ours, _ = preprocess_bytes(png_bytes, 150)
    assert np.array_equal(notebook[0], ours)
    assert np.array_equal(normalize(to_uint8_array(Image.open(io.BytesIO(png_bytes)))), ours)


@pytest.mark.parametrize("data, code", [
    (b"", "EMPTY_FILE"),
    (b"ceci n'est pas une image", "DECODE_ERROR"),
    (make_image("JPEG")[:400], "DECODE_ERROR"),           # JPEG tronqué
    (make_image("JPEG", size=(60, 60)), "IMAGE_TOO_SMALL"),
    (make_image("BMP", mode="RGB"), "UNSUPPORTED_FORMAT"),
    (make_image("JPEG", mode="CMYK"), "UNSUPPORTED_COLOR_SPACE"),
])
def test_invalid_images_have_explicit_codes(data, code):
    with pytest.raises(InvalidImageError) as exc:
        preprocess_bytes(data, 150, min_side=100)
    assert exc.value.code == code


def test_threshold_rule_matches_notebook():
    assert label_from_probability(0.51) == "PNEUMONIA"
    assert label_from_probability(0.5) == "NORMAL"  # le notebook utilise une inégalité stricte (> 0.5)
    assert label_from_probability(0.2) == "NORMAL"


def test_properties_parser_handles_windows_paths():
    props = parse_properties("# commentaire\na.b=C:\\\\data\\\\xray\nc = C:/data/x\nvide=\n")
    assert props == {"a.b": "C:\\data\\xray", "c": "C:/data/x", "vide": ""}


def test_settings_resolve_relative_paths_from_config_dir(tmp_path):
    cfg = tmp_path / "config.properties"
    cfg.write_text("pipeline.model-path=models/m.keras\nml.threshold=0.5\n", encoding="utf-8")
    s = load_settings(cfg)
    assert s.model_path == (tmp_path / "models/m.keras").resolve()
    assert s.onnx_model_path == (tmp_path / "models/classifier.onnx").resolve()
    assert s.image_size == 150 and s.min_image_side == 100


def test_settings_reject_broken_windows_path(tmp_path):
    cfg = tmp_path / "config.properties"
    cfg.write_text("pipeline.dataset-dir=C:\\Users\\moi\\xray\n", encoding="utf-8")
    with pytest.raises(ValueError, match="antislash"):
        load_settings(cfg)


def test_project_config_is_valid():
    from conftest import PROJECT_ROOT
    s = load_settings(PROJECT_ROOT / "config.properties")
    assert s.threshold == 0.5 and s.image_size == 150
