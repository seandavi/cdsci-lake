# Task runner. `just --list` for recipes.

default:
    @just --list

# all extras, as CI does
sync:
    uv sync --all-extras

# what .github/workflows/ci.yml runs
check: sync
    uv run ruff check src/ tests/
    uv run pytest -q
