"""CLI: ``python -m cdsci.lake.sources.sra_stat`` — land NCBI's per-run taxon counts."""

from __future__ import annotations

from .._cli import build_app
from .ingest import ingest

app = build_app(
    "sra_stat", ingest, help="Land the SRA STAT snapshot (per-run taxon counts) into lake.sra_stat."
)

if __name__ == "__main__":
    app()
