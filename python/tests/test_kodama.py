"""In-process KodamaEmbed models (the model tests need a local e5-large directory)."""

import os
import re

import pytest

import citadeldb
from citadeldb import _core

MODEL = os.environ.get("CITADEL_EMBEDDER_DIR", "")

needs_build = pytest.mark.skipif(
    not hasattr(_core, "KodamaEmbedder"), reason="this build has no KodamaEmbed"
)
needs_model = pytest.mark.skipif(
    not hasattr(_core, "KodamaEmbedder") or not MODEL or not os.path.isdir(MODEL),
    reason="set CITADEL_EMBEDDER_DIR to a local e5-large directory",
)


@needs_model
def test_kodama_embedder_loads_and_embeds():
    emb = citadeldb.KodamaEmbedder(MODEL, preset="e5-large")
    assert emb.dim == 1024 and emb.metric == "cosine"
    assert re.fullmatch(
        r"e5-large@citadel-candle-v1-p1:[0-9a-f]{64}", emb.model_id
    )
    assert emb.device_name.startswith("CPU")
    v = emb.embed(["a", "b c d"])
    assert len(v) == 2 and len(v[0]) == 1024


@needs_model
def test_kodama_semantic_recall():
    emb = citadeldb.KodamaEmbedder(MODEL, preset="e5-large")
    mem = citadeldb.connect(key="k").memory()
    mem.create_region("kb", emb)
    for t in ["The Eiffel Tower is in Paris.", "Cats are small mammals.", "The sun is a star."]:
        mem.remember("kb", {"kind": "fact", "text": t})
    hits = mem.recall("kb", text="Where is the Eiffel Tower located?", k=1)
    assert "Eiffel" in hits[0].text


@needs_build
@pytest.mark.parametrize(
    "option", [{"preset": "not-a-model"}, {"device": "gpu"}, {"precision": "int8"}]
)
def test_an_unknown_option_raises_before_the_model_is_read(tmp_path, option):
    with pytest.raises(ValueError):
        citadeldb.KodamaEmbedder(str(tmp_path / "missing"), **option)


@needs_build
def test_a_preset_name_is_read_in_any_letter_case(tmp_path):
    with pytest.raises(citadeldb.OperationalError):
        citadeldb.KodamaEmbedder(str(tmp_path / "missing"), preset="E5-Large")


@needs_build
def test_a_cross_encoder_rejects_an_unknown_device(tmp_path):
    with pytest.raises(ValueError, match="device must be"):
        citadeldb.CrossEncoder(str(tmp_path / "missing"), device="gpu")
