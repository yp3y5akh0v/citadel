"""Memory engine: regions, recall/remember, forgetting, attestation."""

from typing import TYPE_CHECKING

from citadeldb._core import (
    AtomAttestation,
    AtomHit,
    ErasureReceipt,
    EvictionPolicy,
    Memory,
    MemoryMaintenance,
    MemoryRegionInfo,
    MemoryRegionInventory,
    MockEmbedder,
    MockReranker,
    RecallOptions,
    ReembedReport,
    RememberOutcome,
    RegionIdentity,
    SlotErasure,
)

__all__ = [
    "Memory",
    "MemoryMaintenance",
    "MemoryRegionInfo",
    "MemoryRegionInventory",
    "MockEmbedder",
    "MockReranker",
    "EvictionPolicy",
    "RecallOptions",
    "AtomHit",
    "RegionIdentity",
    "ErasureReceipt",
    "ReembedReport",
    "RememberOutcome",
    "SlotErasure",
    "AtomAttestation",
]

# KodamaEmbedder + CrossEncoder are only in builds with the `kodama-embed` feature.
if TYPE_CHECKING:
    from citadeldb._core import CrossEncoder as CrossEncoder
    from citadeldb._core import KodamaEmbedder as KodamaEmbedder
else:
    try:
        from citadeldb._core import CrossEncoder, KodamaEmbedder
    except ImportError:

        class KodamaEmbedder:
            """Available only in builds with the ``kodama-embed`` feature."""

            def __init__(self, *args, **kwargs):
                raise RuntimeError(
                    "KodamaEmbedder needs a build with the `kodama-embed` feature "
                    "(not in the default wheel). Bring your own embedder, or build "
                    "from source: maturin build --features kodama-embed."
                )

        class CrossEncoder:
            """Available only in builds with the ``kodama-embed`` feature."""

            def __init__(self, *args, **kwargs):
                raise RuntimeError(
                    "CrossEncoder needs a build with the `kodama-embed` feature "
                    "(not in the default wheel). Bring your own reranker, or build "
                    "from source: maturin build --features kodama-embed."
                )

    __all__.append("KodamaEmbedder")
    __all__.append("CrossEncoder")
