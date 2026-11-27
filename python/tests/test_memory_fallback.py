"""Default-wheel fallback: the KodamaEmbed classes raise a helpful RuntimeError."""

import pytest

import citadeldb.memory as memory
from citadeldb import _core

pytestmark = pytest.mark.skipif(
    hasattr(_core, "CrossEncoder"),
    reason="kodama-embed build: the real CrossEncoder/KodamaEmbedder are present",
)


@pytest.mark.parametrize("name", ["CrossEncoder", "KodamaEmbedder"])
def test_kodama_embed_class_raises_build_hint(name):
    cls = getattr(memory, name)
    with pytest.raises(RuntimeError, match="kodama-embed"):
        cls()
