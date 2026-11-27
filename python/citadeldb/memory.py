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

# A build made with `--no-default-features` has no KodamaEmbedder or CrossEncoder.
if TYPE_CHECKING:
    from citadeldb._core import CrossEncoder as CrossEncoder
    from citadeldb._core import KodamaEmbedder as KodamaEmbedder
else:
    try:
        from citadeldb._core import CrossEncoder, KodamaEmbedder
    except ImportError:

        class KodamaEmbedder:
            """Absent from this build, which was made without the ``kodama-embed`` feature."""

            def __init__(self, *args, **kwargs):
                raise RuntimeError(
                    "KodamaEmbedder is not in this build: it was made without the "
                    "`kodama-embed` feature. Install the citadeldb wheel or build with "
                    "default features, or bring your own embedder."
                )

        class CrossEncoder:
            """Absent from this build, which was made without the ``kodama-embed`` feature."""

            def __init__(self, *args, **kwargs):
                raise RuntimeError(
                    "CrossEncoder is not in this build: it was made without the "
                    "`kodama-embed` feature. Install the citadeldb wheel or build with "
                    "default features, or bring your own reranker."
                )

    __all__.append("KodamaEmbedder")
    __all__.append("CrossEncoder")
