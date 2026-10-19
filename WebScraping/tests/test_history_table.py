"""
Tests for WebScraping.src.utils.history_table (StockCollector row extraction/parsing).

Pure-Python: a fake driver stands in for Selenium's ``execute_script``.
"""

from datetime import datetime

import pytest

from WebScraping.src.utils.history_table import (
    BOOK_TO_YAHOO_SYMBOL,
    HISTORY_TBODY_CSS_SELECTORS,
    PRICE_ROW_CELL_COUNT,
    READ_HISTORY_ROWS_JS,
    has_price_row,
    history_url,
    parse_history_date,
    parse_history_row,
    parse_history_rows,
    read_history_rows,
    to_float,
    to_int,
    to_yahoo_symbol,
    wait_for_history_rows,
)

BTC_ROW = ["Oct 19, 2026", "82,012.34", "82,597.06", "81,942.16", "82,606.80", "82,606.80", "19,675,176,960"]
FX_ROW = ["Oct 8, 2026", "1.1579", "1.1580", "1.1570", "1.1579", "1.1579", "-"]
PLACEHOLDER_ROW = ["There are no  in the selected time period."]
DIVIDEND_ROW = ["Aug 12, 2026", "0.25 Dividend"]


class FakeDriver:
    """Returns successive snapshots from ``execute_script`` and records the calls."""

    def __init__(self, snapshots):
        self.snapshots = list(snapshots)
        self.calls = []

    def execute_script(self, script, *args):
        self.calls.append((script, args))
        if len(self.snapshots) > 1:
            return self.snapshots.pop(0)
        return self.snapshots[0] if self.snapshots else None


# ---------------------------------------------------------------- symbol mapping

class TestSymbolMapping:
    def test_default_is_uppercase_hyphenated(self):
        assert to_yahoo_symbol("btc-usd") == "BTC-USD"
        assert to_yahoo_symbol("btc_usd") == "BTC-USD"
        assert to_yahoo_symbol(" ETH-USDT ") == "ETH-USDT"

    def test_eur_usd_maps_to_forex_pair(self):
        assert "eur-usd" in BOOK_TO_YAHOO_SYMBOL
        assert to_yahoo_symbol("eur-usd") == "EURUSD=X"
        assert to_yahoo_symbol("eur_usd") == "EURUSD=X"

    @pytest.mark.parametrize("book, symbol", [
        ("uni-usd", "UNI7083-USD"),
        ("pepe-usd", "PEPE24478-USD"),
        ("hype-usd", "HYPE32196-USD"),
        ("neiro-usd", "NEIRO32521-USD"),
    ])
    def test_disambiguated_crypto_ids(self, book, symbol):
        assert to_yahoo_symbol(book) == symbol
        assert history_url(book) == f"https://finance.yahoo.com/quote/{symbol}/history/"

    def test_usdt_pairs_are_not_remapped(self):
        """Yahoo has no USDT-quoted pairs; they must stay naive so they show up as no_match."""
        assert to_yahoo_symbol("btc-usdt") == "BTC-USDT"

    def test_history_url_encodes_symbol(self):
        assert history_url("btc-usd") == "https://finance.yahoo.com/quote/BTC-USD/history/"
        assert history_url("eur-usd") == "https://finance.yahoo.com/quote/EURUSD%3DX/history/"


# ---------------------------------------------------------------- number / date parsing

class TestScalarParsing:
    def test_to_float_strips_thousands_separators(self):
        assert to_float("82,012.34") == pytest.approx(82012.34)
        assert to_float(" 1.1579 ") == pytest.approx(1.1579)

    @pytest.mark.parametrize("value", ["-", "", None, "N/A", "—"])
    def test_to_float_missing_values_become_none(self, value):
        assert to_float(value) is None

    def test_to_int(self):
        assert to_int("19,675,176,960") == 19675176960
        assert to_int("-") is None

    def test_to_float_rejects_garbage(self):
        with pytest.raises(ValueError):
            to_float("abc")

    def test_parse_history_date(self):
        assert parse_history_date("Oct 19, 2026") == datetime(2026, 10, 19)
        assert parse_history_date("Oct 19 2026") == datetime(2026, 10, 19)
        assert parse_history_date("Sept 1, 2025") == datetime(2025, 9, 1)

    @pytest.mark.parametrize("value", ["", "Dividend", "19 Oct", "Foo 1, 2026"])
    def test_parse_history_date_invalid(self, value):
        with pytest.raises(ValueError):
            parse_history_date(value)


# ---------------------------------------------------------------- row parsing

class TestRowParsing:
    def test_full_crypto_row(self):
        assert parse_history_row(BTC_ROW) == [
            datetime(2026, 10, 19), 82012.34, 82597.06, 81942.16, 82606.80, 82606.80, 19675176960,
        ]

    def test_forex_row_with_dash_volume_is_kept(self):
        """Regression: '-' volume used to drop the cell -> 6 cells -> row skipped (+ debug dump)."""
        row = parse_history_row(FX_ROW)
        assert row is not None
        assert len(row) == PRICE_ROW_CELL_COUNT
        assert row[-1] is None            # volume -> NULL
        assert row[4] == pytest.approx(1.1579)

    def test_missing_adj_close_is_allowed(self):
        cells = BTC_ROW[:5] + ["-", "-"]
        row = parse_history_row(cells)
        assert row is not None and row[5] is None and row[6] is None

    def test_missing_price_is_rejected(self):
        cells = list(BTC_ROW)
        cells[4] = "-"  # close
        assert parse_history_row(cells) is None

    @pytest.mark.parametrize("cells", [PLACEHOLDER_ROW, DIVIDEND_ROW, [], None, BTC_ROW + ["extra"]])
    def test_non_price_rows_are_skipped(self, cells):
        assert parse_history_row(cells) is None

    def test_unparseable_date_is_skipped(self):
        cells = list(BTC_ROW)
        cells[0] = "n/a"
        assert parse_history_row(cells) is None

    def test_all_zero_prices_are_rejected(self):
        """Yahoo renders <= 5 decimals: sub-$0.00001 tokens (PEPE) show 0.00000 everywhere."""
        pepe = ["Oct 19, 2026", "0.00000", "0.00000", "0.00000", "0.00000", "0.00000", "188,529,744"]
        assert parse_history_row(pepe) is None
        # but a legitimately tiny, non-zero price is kept
        neiro = ["Oct 19, 2026", "0.000071", "0.000072", "0.000071", "0.000071", "0.000071", "5,040,010"]
        assert parse_history_row(neiro)[4] == pytest.approx(0.000071)

    def test_parse_history_rows_filters_and_limits(self):
        rows = [PLACEHOLDER_ROW, BTC_ROW, DIVIDEND_ROW, FX_ROW, BTC_ROW]
        parsed = parse_history_rows(rows)
        assert len(parsed) == 3
        assert len(parse_history_rows(rows, limit=2)) == 2


# ---------------------------------------------------------------- driver interaction

class TestDriverInteraction:
    def test_read_history_rows_single_round_trip(self):
        drv = FakeDriver([{"total": 1, "rows": [BTC_ROW]}])
        out = read_history_rows(drv, max_rows=8)
        assert out["rows"] == [BTC_ROW]
        assert len(drv.calls) == 1
        script, args = drv.calls[0]
        assert script is READ_HISTORY_ROWS_JS
        assert args == (list(HISTORY_TBODY_CSS_SELECTORS), 8)

    def test_has_price_row(self):
        assert has_price_row({"total": 365, "rows": [BTC_ROW]})
        assert not has_price_row({"total": 1, "rows": [PLACEHOLDER_ROW]})
        assert not has_price_row(None)

    def test_wait_returns_as_soon_as_hydrated(self):
        placeholder = {"total": 1, "rows": [PLACEHOLDER_ROW]}
        hydrated = {"total": 365, "rows": [BTC_ROW]}
        drv = FakeDriver([None, placeholder, hydrated])
        slept = []
        fake_now = [0.0]

        def clock():
            return fake_now[0]

        def sleep(s):
            slept.append(s)
            fake_now[0] += s

        out = wait_for_history_rows(drv, max_rows=8, timeout=10, poll=0.25, sleep=sleep, clock=clock)
        assert out is hydrated
        assert len(drv.calls) == 3
        assert slept == [0.25, 0.25]

    def test_wait_is_bounded_and_returns_last_snapshot(self):
        placeholder = {"total": 1, "rows": [PLACEHOLDER_ROW]}
        drv = FakeDriver([placeholder])
        fake_now = [0.0]

        def clock():
            return fake_now[0]

        def sleep(s):
            fake_now[0] += s

        out = wait_for_history_rows(drv, timeout=2.0, poll=0.5, sleep=sleep, clock=clock)
        assert out is placeholder                      # caller can report "no data"
        assert len(drv.calls) == 1 + 4                 # initial read + 4 polls (2.0 / 0.5)

    def test_wait_no_table_at_all(self):
        drv = FakeDriver([None])
        fake_now = [0.0]
        out = wait_for_history_rows(
            drv, timeout=1.0, poll=0.5,
            sleep=lambda s: fake_now.__setitem__(0, fake_now[0] + s), clock=lambda: fake_now[0],
        )
        assert out is None
