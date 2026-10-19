"""
Fast, bounded extraction of the Yahoo Finance "Historical Data" table.

Why this exists
---------------
The original StockCollector logic cost ~60 s per ticker and could hang for minutes
on some symbols:

* It tried 5 stale absolute XPaths, each with its own 10 s ``WebDriverWait``, before
  the one that matched (~50 s wasted per ticker).
* It read every ``<td>`` through 1-4 separate WebDriver round-trips (``.text`` plus
  ``textContent``/``innerText``/``innerHTML`` fallbacks).
* It dropped every cell whose text was ``"-"``. Forex pairs and thin crypto tokens
  (e.g. ``EURUSD=X``, Yahoo's ``EUR-USD``) report ``-`` for *Volume*, so every row
  came back with 6 cells, was classified as "stale", and triggered a full-table
  debug dump (hundreds of extra round-trips **per row**) -- the apparent
  "infinite loop" on ``eur-usd``.

This module replaces all of that with:

* one JavaScript call that locates the tbody (semantic selectors + header-text
  fallback) and returns ``textContent`` for the first *N* rows -- immune to Yahoo's
  lazy rendering, where off-screen rows have an empty ``WebElement.text``;
* a single bounded poll that waits for the *hydrated* table (a row with >= 7 cells)
  instead of the server-side placeholder row Yahoo ships before JS runs;
* a tolerant row parser that keeps all 7 cells, maps ``-`` to ``None`` (SQL NULL)
  and silently skips dividend / split / placeholder rows.

Everything here is pure Python + a JS snippet; it only needs an object with an
``execute_script(script, *args)`` method, so it is trivially unit-testable.
"""

from __future__ import annotations

import time
from datetime import datetime
from typing import Any, Callable, Dict, List, Optional
from urllib.parse import quote

# --------------------------------------------------------------------------------------
# Symbol mapping
# --------------------------------------------------------------------------------------

#: Bitso book (``xxx-yyy``) -> Yahoo Finance symbol, for the cases where the naive
#: ``book.upper()`` resolves to the wrong instrument. Everything else maps 1:1.
BOOK_TO_YAHOO_SYMBOL: Dict[str, str] = {
    # Bitso's eur_usd is the EUR/USD fiat pair. Yahoo's "EUR-USD" is a defunct "EUR Coin"
    # token with flat placeholder prices; the real forex quote lives at EURUSD=X.
    "eur-usd": "EURUSD=X",
    # Yahoo disambiguates clashing crypto tickers with a numeric CoinMarketCap-style id;
    # the plain "<TICKER>-USD" form redirects to /lookup (no data). Verified 2026-10.
    "uni-usd": "UNI7083-USD",       # Uniswap
    "pepe-usd": "PEPE24478-USD",    # Pepe (prices render as 0.00000 -> rows rejected, see parse_history_row)
    "hype-usd": "HYPE32196-USD",    # Hyperliquid
    "neiro-usd": "NEIRO32521-USD",  # Neiro (ETH)
    # Note: Yahoo has no USDT/USDS-quoted pairs (btc-usdt, eth-usdt, sol-usdt, xrp-usdt,
    # btc-usds, usd-usdt) -> they are reported as no_match on purpose.
}

YAHOO_HISTORY_URL = "https://finance.yahoo.com/quote/{symbol}/history/"


def to_yahoo_symbol(book: str) -> str:
    """Map a Bitso book such as ``btc-usd`` / ``btc_usd`` to the Yahoo Finance symbol."""
    key = book.strip().lower().replace("_", "-")
    return BOOK_TO_YAHOO_SYMBOL.get(key, key.upper())


def history_url(book: str) -> str:
    """Historical-data URL for a Bitso book (symbol is URL-encoded, e.g. ``EURUSD%3DX``)."""
    return YAHOO_HISTORY_URL.format(symbol=quote(to_yahoo_symbol(book), safe=""))


# --------------------------------------------------------------------------------------
# Table discovery + extraction (one WebDriver round-trip)
# --------------------------------------------------------------------------------------

#: CSS selectors for the history ``<tbody>``, most specific / current layout first.
HISTORY_TBODY_CSS_SELECTORS: List[str] = [
    "div[data-testid='history-table'] table tbody",   # 2025/26 layout
    "table[data-test='historical-prices'] tbody",     # legacy layout
    "article table tbody",                            # older article-wrapped layout
]

#: Column headers of a price row, in order. Rows with a different cell count are
#: dividend / stock-split / placeholder rows and are skipped.
HISTORY_COLUMNS = ("date", "open", "high", "low", "close", "adj_close", "volume")
PRICE_ROW_CELL_COUNT = len(HISTORY_COLUMNS)

#: Returns ``{"total": <tbody row count>, "rows": [[cell, ...], ...]}`` or ``null``.
#: ``arguments[0]`` = list of CSS selectors, ``arguments[1]`` = max rows to return.
READ_HISTORY_ROWS_JS = r"""
const selectors = arguments[0] || [];
const maxRows = arguments[1] || 10;
let tbody = null;
for (const sel of selectors) {
  tbody = document.querySelector(sel);
  if (tbody) break;
}
if (!tbody) {
  // Layout-agnostic fallback: any table whose header mentions Date and Volume.
  for (const table of document.querySelectorAll('table')) {
    const head = (table.tHead ? table.tHead.textContent : '').toLowerCase();
    if (head.includes('date') && head.includes('volume') && table.tBodies.length) {
      tbody = table.tBodies[0];
      break;
    }
  }
}
if (!tbody) return null;
const rows = Array.from(tbody.rows);
const clean = (c) => (c.textContent || '').replace(/\u00a0/g, ' ').trim();
return {
  total: rows.length,
  rows: rows.slice(0, maxRows).map((r) => Array.from(r.cells).map(clean)),
};
"""


def read_history_rows(driver: Any, max_rows: int = 10) -> Optional[Dict[str, Any]]:
    """Return ``{"total": int, "rows": [[str, ...], ...]}`` for the first ``max_rows`` rows
    of the history table, or ``None`` if no table is present yet."""
    return driver.execute_script(READ_HISTORY_ROWS_JS, list(HISTORY_TBODY_CSS_SELECTORS), int(max_rows))


def has_price_row(snapshot: Optional[Dict[str, Any]]) -> bool:
    """True when at least one returned row looks like a hydrated price row (>= 7 cells)."""
    if not snapshot:
        return False
    return any(len(row) >= PRICE_ROW_CELL_COUNT for row in snapshot.get("rows", []))


def wait_for_history_rows(
    driver: Any,
    max_rows: int = 10,
    timeout: float = 10.0,
    poll: float = 0.25,
    sleep: Callable[[float], None] = time.sleep,
    clock: Callable[[], float] = time.monotonic,
) -> Optional[Dict[str, Any]]:
    """Poll (bounded by ``timeout``) until the history table contains a hydrated price row.

    Yahoo server-renders a one-row placeholder (``"There are no ... in the selected time
    period."``) and fills the real rows client-side, so merely waiting for ``tbody tr`` is
    not enough. Returns the last snapshot seen (possibly the placeholder, possibly ``None``)
    when the timeout elapses, so callers can distinguish "no table" from "no data".
    """
    deadline = clock() + timeout
    snapshot = read_history_rows(driver, max_rows)
    while not has_price_row(snapshot) and clock() < deadline:
        sleep(poll)
        snapshot = read_history_rows(driver, max_rows)
    return snapshot


# --------------------------------------------------------------------------------------
# Row parsing
# --------------------------------------------------------------------------------------

_MONTHS = {
    "jan": 1, "feb": 2, "mar": 3, "apr": 4, "may": 5, "jun": 6,
    "jul": 7, "aug": 8, "sep": 9, "sept": 9, "oct": 10, "nov": 11, "dec": 12,
}


def parse_history_date(value: str) -> datetime:
    """Parse Yahoo's ``"Oct 19, 2026"`` (also tolerates ``"Oct 19 2026"``)."""
    text = str(value or "").replace(",", " ").split()
    if len(text) != 3:
        raise ValueError(f"invalid date format: {value!r}")
    month, day, year = text
    month_num = _MONTHS.get(month.lower().rstrip("."))
    if month_num is None:
        raise ValueError(f"invalid month in date: {value!r}")
    return datetime(int(year), month_num, int(day))


def to_float(value: Any) -> Optional[float]:
    """``"82,012.34"`` -> 82012.34; ``"-"``/``""``/``None`` -> ``None``."""
    if value is None:
        return None
    text = str(value).replace(",", "").strip()
    if text in ("", "-", "—", "N/A", "n/a"):
        return None
    return float(text)


def to_int(value: Any) -> Optional[int]:
    """``"19,675,176,960"`` -> 19675176960; ``"-"`` -> ``None``."""
    number = to_float(value)
    return None if number is None else int(number)


def parse_history_row(cells: List[str]) -> Optional[List[Any]]:
    """Convert one table row (7 cell strings) into typed values, or ``None`` to skip it.

    Returns ``[date, open, high, low, close, adj_close, volume]``. ``adj_close`` and
    ``volume`` may be ``None`` (stored as SQL NULL); ``open``/``high``/``low``/``close``
    are required. Dividend, split and placeholder rows (different cell count or an
    unparseable date) yield ``None``, as do rows whose four prices are all ``0`` --
    Yahoo renders at most 5 decimals, so sub-$0.00001 tokens (e.g. PEPE) show ``0.00000``
    and storing that would be worse than storing nothing.
    """
    if not cells or len(cells) != PRICE_ROW_CELL_COUNT:
        return None
    try:
        date = parse_history_date(cells[0])
        open_, high, low, close, adj_close = (to_float(c) for c in cells[1:6])
        volume = to_int(cells[6])
    except (ValueError, TypeError):
        return None
    if None in (open_, high, low, close):
        return None
    if open_ == high == low == close == 0:
        return None
    return [date, open_, high, low, close, adj_close, volume]


def parse_history_rows(rows: List[List[str]], limit: Optional[int] = None) -> List[List[Any]]:
    """Parse many rows, dropping the ones ``parse_history_row`` rejects."""
    parsed = []
    for cells in rows:
        row = parse_history_row(cells)
        if row is not None:
            parsed.append(row)
            if limit is not None and len(parsed) >= limit:
                break
    return parsed


__all__ = [
    "BOOK_TO_YAHOO_SYMBOL",
    "HISTORY_COLUMNS",
    "HISTORY_TBODY_CSS_SELECTORS",
    "PRICE_ROW_CELL_COUNT",
    "READ_HISTORY_ROWS_JS",
    "YAHOO_HISTORY_URL",
    "has_price_row",
    "history_url",
    "parse_history_date",
    "parse_history_row",
    "parse_history_rows",
    "read_history_rows",
    "to_float",
    "to_int",
    "to_yahoo_symbol",
    "wait_for_history_rows",
]
