"""Per-step cost estimate from ``response.usage``.

Prices are USD per million tokens and are an *estimate* for dashboards and budget
alerts - the invoice is the source of truth. Unknown models fall back to the
default row so a new model never crashes cost accounting.
"""

from __future__ import annotations

from app.domain import TokenUsage

# model: (input, output, cache_write_5m, cache_read)
PRICES_PER_MTOK: dict[str, tuple[float, float, float, float]] = {
    "claude-opus-5-5": (4.00, 20.00, 5.00, 0.20),
}
DEFAULT_PRICE = PRICES_PER_MTOK["claude-opus-5-5"]


def estimate_cost(model: str, usage: TokenUsage) -> float:
    inp, out, cache_write, cache_read = PRICES_PER_MTOK.get(model, DEFAULT_PRICE)
    cost = (
        usage.input_tokens * inp
        + usage.output_tokens * out
        + usage.cache_creation_input_tokens * cache_write
        + usage.cache_read_input_tokens * cache_read
    ) / 1_000_000
    return round(cost, 6)
