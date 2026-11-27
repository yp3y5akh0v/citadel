"""A build without KodamaEmbed: its two classes raise a RuntimeError naming the feature."""

import pytest

import citadeldb.memory as memory
from citadeldb import _core

pytestmark = pytest.mark.skipif(
    hasattr(_core, "CrossEncoder"),
    reason="this build carries KodamaEmbed: the real CrossEncoder/KodamaEmbedder are present",
)


@pytest.mark.parametrize("name", ["CrossEncoder", "KodamaEmbedder"])
def test_kodama_embed_class_raises_build_hint(name):
    cls = getattr(memory, name)
    with pytest.raises(RuntimeError, match="kodama-embed"):
        cls()
