"""CLI: ``python -m cdsci.lake.sources.sandpiper`` — land the newest Sandpiper release."""

from __future__ import annotations

from .._cli import build_app
from .ingest import ingest

app = build_app(
    "sandpiper",
    ingest,
    help="Land the newest Sandpiper release (SingleM profiles) into lake.sandpiper.",
)

if __name__ == "__main__":
    app()
