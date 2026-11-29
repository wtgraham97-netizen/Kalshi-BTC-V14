"""Kalshi BTC 15-minute PAPER-ONLY stop-limit strategy monitor.

Never places a real trade. Uses Kalshi public market/orderbook REST data.
For the official Bitcoin reference (BRTI), an authenticated Kalshi WS feed
is optional and may require entitlement. Coinbase is an explicitly labeled
PAPER-ONLY proxy and must not be used to infer exact Kalshi settlement.
"""
from __future__ import annotations

import argparse
import base64
import csv
import json
import logging
import math
import os
from dataclasses import asdict, dataclass, field
from datetime import datetime, timezone
from decimal import Decimal, InvalidOperation, ROUND_DOWN
from pathlib import Path
from threading import Event, Lock, Thread
from time import monotonic, sleep, time
from typing import Any, Optional

import requests

D = Decimal
LOG = logging.getLogger("kalshi-paper")
BASE = "https://external-api.kalshi.com/trade-api/v2"
WS_URL = "wss://external-api-ws.kalshi.com/trade-api/ws/v2"
COINBASE_TICKER = "https://api.exchange.coinbase.com/products/BTC-USD/ticker"
HEADERS = {"User-Agent": "KalshiBTC15MPaperBot/1.0 (paper trading only)", "Accept": "application/json"}


def number(x: Any) -> Decimal:
    if x is None or isinstance(x, bool):
        raise ValueError("A numeric field is missing")
    value = D(str(x))
    if not value.is_finite():
        raise ValueError("Non-finite price")
    return value


def parse_time(value: str) -> float:
    return datetime.fromisoformat(value.replace("Z", "+00:00")).timestamp()


def iso(ts: Optional[float] = None) -> str:
    return datetime.fromtimestamp(ts if ts is not None else time(), tz=timezone.utc).isoformat(timespec="seconds")


@dataclass
class Configuration:
    starting_cash: str = "10000.00"  # paper account only
    trigger: str = "0.9400"
    entry_limit: str = "0.9600"
    stop_trigger: str = "0.8000"
    take_profit: str = "0.9950"
    # Staged BTC distance requirements. Distances are percentages, not fractions.
    # From 10:00 remaining down to >7:00: >=0.2% favorable BTC distance.
    # From 7:00 remaining through expiry: >=0.1% favorable BTC distance.
    early_entry_max_remaining_seconds: int = 900
    early_min_btc_distance_pct: str = "0.2"
    late_entry_max_remaining_seconds: int = 420
    late_min_btc_distance_pct: str = "0.2"
    market_duration_seconds: int = 900
    position_premium_fraction: str = "0.333333333333333333333333333333"  # about one third of paper equity
    max_nominal_stop_risk_fraction: Optional[str] = None  # optional extra risk cap, OFF by default
    # Optional extra caps; disabled by default so they do not defeat one-third equity sizing.
    max_premium_fraction: Optional[str] = None
    max_contracts_per_trade: Optional[int] = None
    poll_seconds: float = 2.0
    market_refresh_seconds: float = 8.0
    btc_source: str = "coinbase_proxy"  # 'brti_ws' recommended for fidelity

    @classmethod
    def load(cls, path: Path) -> "Configuration":
        data = json.loads(path.read_text(encoding="utf-8"))
        names = set(cls.__dataclass_fields__)
        unknown = set(data) - names
        if unknown:
            raise ValueError(f"Unknown config settings: {sorted(unknown)}")
        out = cls(**data)
        out.validate()
        return out

    def validate(self):
        assert self.btc_source in {"coinbase_proxy", "brti_ws"}
        assert 0 < number(self.trigger) <= number(self.entry_limit) < 1
        assert 0 < number(self.stop_trigger) < number(self.trigger)
        assert number(self.entry_limit) < number(self.take_profit) < 1
        assert 0 < number(self.early_min_btc_distance_pct) < 100
        assert 0 < number(self.late_min_btc_distance_pct) <= number(self.early_min_btc_distance_pct)
        assert 0 < self.late_entry_max_remaining_seconds < self.early_entry_max_remaining_seconds <= self.market_duration_seconds
        assert 0 < number(self.position_premium_fraction) <= 1
        if self.max_nominal_stop_risk_fraction is not None:
            assert 0 < number(self.max_nominal_stop_risk_fraction) <= 1
        if self.max_premium_fraction is not None:
            assert 0 < number(self.max_premium_fraction) <= 1
        if self.max_contracts_per_trade is not None:
            assert self.max_contracts_per_trade > 0
        assert 0 < self.poll_seconds


@dataclass
class Quote:
    bid: Optional[Decimal]
    ask: Optional[Decimal]
    ask_qty: int
    bid_qty: int = 0


@dataclass
class Position:
    market: str
    side: str
    entry_price: str
    quantity: int
    strike: str
    btc_at_entry: str
    entry_time: str
    source: str
    stop_triggered: bool = False
    # These metadata fields are optional for backwards compatibility with v1 state.
    equity_at_entry: str = ""
    risk_budget_at_entry: str = ""  # legacy metadata from v2
    premium_budget_at_entry: str = ""
    nominal_stop_risk_at_entry: str = ""


@dataclass
class Pending:
    market: str
    side: str
    triggered_at: str


@dataclass
class MarketSnapshot:
    ticker: str
    strike: Decimal
    close_ts: float
    status: str
    yes: Quote
    no: Quote
    result: str = ""
    price_ranges: list[dict] = field(default_factory=list)


def valid_price_tick(price: Decimal, ranges: list[dict]) -> bool:
    """Fail closed if price ranges aren't advertised or price is off-grid."""
    if not ranges:
        return False
    for r in ranges:
        try:
            start, end, step = (number(r[key]) for key in ("start", "end", "step"))
        except (KeyError, ValueError, InvalidOperation):
            continue
        if step > 0 and start <= price <= end and (price - start) % step == 0:
            return True
    return False


def orderbook_to_quotes(book: dict) -> tuple[Quote, Quote]:
    """Kalshi orderbook returns bid ladders, not ask ladders."""
    data = book["orderbook_fp"]

    def top(side: str):
        ladder = data.get(f"{side}_dollars") or []
        valid = [(number(p), int(number(q))) for p, q in ladder if number(q) >= 1]
        return max(valid, key=lambda x: x[0]) if valid else (None, 0)

    y_bid, y_qty = top("yes")
    n_bid, n_qty = top("no")
    y_ask = D(1) - n_bid if n_bid is not None else None
    n_ask = D(1) - y_bid if y_bid is not None else None
    return Quote(y_bid, y_ask, n_qty, y_qty), Quote(n_bid, n_ask, y_qty, n_qty)


def favorable(side: str, btc: Decimal, strike: Decimal, threshold_pct: Decimal) -> bool:
    """0.1% means a relative distance of 0.001 from the strike."""
    if btc <= 0 or strike <= 0:
        return False
    buffer = strike * threshold_pct / D(100)
    if side == "yes":
        return btc >= strike + buffer
    if side == "no":
        return btc <= strike - buffer
    return False


def market_from_api(data: dict, book: dict) -> MarketSnapshot:
    """Require the exchange-provided strike; never parse it from a title."""
    ticker = data["ticker"]
    if not ticker.startswith("KXBTC15M-"):
        raise ValueError(f"Not a KXBTC15M market: {ticker}")
    close = data.get("close_time")
    if not close:
        raise ValueError("No close_time")
    strike_data = data.get("floor_strike")
    if strike_data in (None, ""):
        strike_data = data.get("functional_strike")
    if strike_data in (None, ""):
        raise ValueError("No official market strike")
    strike = number(strike_data)
    if strike < 1000:  # BTC/USD should be a plausible positive absolute dollar price
        raise ValueError("Unexpected strike; refusing to infer strike")
    yes, no = orderbook_to_quotes(book)
    return MarketSnapshot(ticker=ticker, strike=strike, close_ts=parse_time(close),
                          status=data.get("status", ""), yes=yes, no=no,
                          result=str(data.get("result") or "").lower(),
                          price_ranges=data.get("price_ranges") or [])


class KalshiPublic:
    def __init__(self):
        self.session = requests.Session()
        self.session.headers.update(HEADERS)

    def _get(self, path: str, params: Optional[dict] = None) -> dict:
        r = self.session.get(BASE + path, params=params, timeout=6)
        r.raise_for_status()
        return r.json()

    def active_market(self, now: float, duration: int) -> Optional[dict]:
        resp = self._get("/markets", {"series_ticker": "KXBTC15M", "status": "open", "limit": 100})
        eligible = []
        for m in resp.get("markets", []):
            try:
                if not m["ticker"].startswith("KXBTC15M-"):
                    continue
                remaining = parse_time(m["close_time"]) - now
                if 0 < remaining <= duration:
                    eligible.append((remaining, m))
            except (KeyError, ValueError, TypeError):
                continue
        return min(eligible, key=lambda x: x[0])[1] if eligible else None

    def snapshot(self, ticker: str) -> MarketSnapshot:
        m = self._get(f"/markets/{ticker}")["market"]
        ob = self._get(f"/markets/{ticker}/orderbook", {"depth": 1})
        return market_from_api(m, ob)


class CoinbaseProxy:
    """NOT Kalshi settlement feed. Only for approximate paper experiments."""
    def __init__(self):
        self.session = requests.Session()
        self.session.headers.update(HEADERS)

    def latest(self) -> tuple[Optional[Decimal], str]:
        r = self.session.get(COINBASE_TICKER, timeout=5)
        r.raise_for_status()
        return number(r.json()["price"]), "coinbase_proxy_NOT_KALSHI_REFERENCE"


class KalshiBRTI:
    """Authenticated read-only Kalshi WebSocket CF Benchmarks BRTI feed."""
    def __init__(self, api_key_id: str, private_key_path: str):
        if not api_key_id or not private_key_path:
            raise ValueError("Set KALSHI_API_KEY_ID and KALSHI_PRIVATE_KEY_PATH for BRTI")
        from cryptography.hazmat.primitives import serialization
        self.key_id = api_key_id
        self.private_key = serialization.load_pem_private_key(Path(private_key_path).read_bytes(), password=None)
        self.latest_value: Optional[Decimal] = None
        self.latest_received_at = 0.0
        self.latest_source_ts = 0.0
        self.lock = Lock()
        self.stop_event = Event()
        self.worker = Thread(target=self._run, daemon=True)

    def _signed_headers(self):
        from cryptography.hazmat.primitives import hashes
        from cryptography.hazmat.primitives.asymmetric import padding
        from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey
        stamp = str(int(time() * 1000))
        message = f"{stamp}GET/trade-api/ws/v2".encode()
        if isinstance(self.private_key, Ed25519PrivateKey):
            sig = self.private_key.sign(message)
        else:
            sig = self.private_key.sign(message, padding.PSS(mgf=padding.MGF1(hashes.SHA256()),
                                            salt_length=padding.PSS.DIGEST_LENGTH), hashes.SHA256())
        return {"KALSHI-ACCESS-KEY": self.key_id, "KALSHI-ACCESS-TIMESTAMP": stamp,
                "KALSHI-ACCESS-SIGNATURE": base64.b64encode(sig).decode()}

    def start(self):
        self.worker.start()

    def close(self):
        self.stop_event.set()

    def _run(self):
        import websocket
        backoff = 2
        while not self.stop_event.is_set():
            ws = None
            try:
                headers = [f"{k}: {v}" for k, v in self._signed_headers().items()]
                ws = websocket.create_connection(WS_URL, header=headers, timeout=10)
                ws.settimeout(2)
                ws.send(json.dumps({"id": 1, "cmd": "subscribe", "params": {
                    "channels": ["cfbenchmarks_value"], "index_ids": ["BRTI"]}}))
                backoff = 2
                while not self.stop_event.is_set():
                    try:
                        raw = ws.recv()
                    except websocket.WebSocketTimeoutException:
                        continue
                    if not raw:
                        raise ConnectionError("WebSocket disconnected")
                    event = json.loads(raw)
                    if event.get("type") == "error":
                        LOG.error("BRTI stream error: %s", event.get("msg"))
                        raise RuntimeError("BRTI subscription rejected")
                    if event.get("type") != "cfbenchmarks_value":
                        continue
                    msg = event.get("msg") or {}
                    if msg.get("index_id") != "BRTI":
                        continue
                    upstream = json.loads(msg["data"])
                    value = number(upstream["value"])
                    src_ms = float(upstream["time"])
                    # Use raw BRTI tick, not 60s average. BRTI is not necessarily
                    # the closing settlement's 60s averaging value.
                    if value <= 0 or abs(time() - src_ms / 1000) > 10:
                        continue
                    with self.lock:
                        self.latest_value = value
                        self.latest_source_ts = src_ms / 1000
                        self.latest_received_at = monotonic()
            except Exception as ex:
                LOG.warning("BRTI connection unavailable: %s; retrying in %ss", ex, backoff)
                self.stop_event.wait(backoff)
                backoff = min(backoff * 2, 60)
            finally:
                if ws:
                    try:
                        ws.close()
                    except Exception:
                        pass

    def latest(self) -> tuple[Optional[Decimal], str]:
        with self.lock:
            if (self.latest_value is not None and
                monotonic() - self.latest_received_at < 5 and
                abs(time() - self.latest_source_ts) < 7):
                return self.latest_value, "kalshi_cfbenchmarks_BRTI"
        return None, "BRTI_stale_or_unavailable"


class Journal:
    def __init__(self, root: Path):
        self.root = root
        root.mkdir(parents=True, exist_ok=True)
        self.state_file = root / "paper_state.json"
        self.trades_file = root / "paper_trades.csv"
        self.events_file = root / "paper_events.csv"

    def emit(self, kind: str, message: str, ticker: str = ""):
        LOG.info("[%s] %s %s", kind, ticker, message)
        self._csv_row(self.events_file, ["utc", "type", "market", "details"],
                      [iso(), kind, ticker, message])

    @staticmethod
    def _csv_row(path: Path, columns: list[str], values: list[Any]):
        exists = path.exists()
        with path.open("a", encoding="utf-8", newline="") as f:
            w = csv.writer(f)
            if not exists:
                w.writerow(columns)
            w.writerow(values)
            f.flush()

    def trade(self, pos: Position, exit_price: Decimal, reason: str):
        entry = number(pos.entry_price)
        gross = (exit_price - entry) * pos.quantity
        self._csv_row(self.trades_file,
                      ["entry_utc", "exit_utc", "market", "side", "qty", "entry_price_dollars",
                       "exit_price_dollars", "exit_reason", "gross_pnl_before_fees_usd",
                       "btc_at_entry", "strike", "source"],
                      [pos.entry_time, iso(), pos.market, pos.side, pos.quantity,
                       str(entry), str(exit_price), reason, str(gross),
                       pos.btc_at_entry, pos.strike, pos.source])

    def persist(self, state: dict):
        path = self.state_file.with_suffix(".tmp")
        path.write_text(json.dumps(state, indent=2), encoding="utf-8")
        path.replace(self.state_file)

    def restore(self):
        if not self.state_file.exists():
            return None
        return json.loads(self.state_file.read_text(encoding="utf-8"))


class PaperEngine:
    def __init__(self, cfg: Configuration, journal: Journal):
        self.cfg = cfg
        self.journal = journal
        saved = journal.restore()
        if saved is None:
            self.cash = number(cfg.starting_cash)
            self.position: Optional[Position] = None
            self.pending: Optional[Pending] = None
            self.traded_markets: list[str] = []
            self.save()
        else:
            self.cash = number(saved["cash"])
            self.position = Position(**saved["position"]) if saved.get("position") else None
            self.pending = Pending(**saved["pending"]) if saved.get("pending") else None
            self.traded_markets = saved.get("traded_markets", [])

    def save(self):
        self.journal.persist({"cash": str(self.cash),
                              "position": asdict(self.position) if self.position else None,
                              "pending": asdict(self.pending) if self.pending else None,
                              "traded_markets": self.traded_markets[-10000:]})

    def required_distance_pct(self, snap: MarketSnapshot, now: float) -> Optional[Decimal]:
        """Both timing stages use the same 0.20% distance in this configuration.

        Return None when entries are too early or market has already expired.
        """
        remaining = snap.close_ts - now
        if remaining <= 0 or remaining > self.cfg.market_duration_seconds:
            return None
        if remaining <= self.cfg.late_entry_max_remaining_seconds:
            return number(self.cfg.late_min_btc_distance_pct)
        if remaining <= self.cfg.early_entry_max_remaining_seconds:
            return number(self.cfg.early_min_btc_distance_pct)
        return None

    def eligible(self, snap: MarketSnapshot, now: float) -> bool:
        return (snap.status in ("open", "active") and
                self.required_distance_pct(snap, now) is not None)

    def current_equity(self, position_bid: Optional[Decimal] = None) -> Decimal:
        """Paper account equity = cash + open contracts marked to an executable bid.

        In an entry calculation the account is necessarily flat, so equity=cash.
        For an open position, refuse to guess if a current bid is unavailable.
        """
        if self.position is None:
            return self.cash
        if position_bid is None or not D(0) <= position_bid <= D(1):
            raise ValueError("Need a valid bid to mark current account equity")
        return self.cash + position_bid * self.position.quantity

    def _quantity(self, actual_fill_price: Decimal, available: int) -> int:
        """Paper sizing: buy contracts costing up to 1/3 of entry-time equity.

        The simulated executable ask is treated as the actual fill. A future
        live stop-limit order MUST reserve premium at the 96c maximum buy
        limit until exchange-confirmed average fills are known.
        """
        if self.position is not None or actual_fill_price <= 0 or available <= 0:
            return 0
        equity = self.current_equity()
        if equity <= 0 or actual_fill_price <= number(self.cfg.stop_trigger):
            return 0
        premium_budget = equity * number(self.cfg.position_premium_fraction)
        qty = int((premium_budget / actual_fill_price).to_integral_value(rounding=ROUND_DOWN))
        # Optional extra safety caps can reduce the target but not increase it.
        if self.cfg.max_nominal_stop_risk_fraction is not None:
            risk_budget = equity * number(self.cfg.max_nominal_stop_risk_fraction)
            per_contract_loss_at_stop = actual_fill_price - number(self.cfg.stop_trigger)
            qty = min(qty, int((risk_budget / per_contract_loss_at_stop).to_integral_value(rounding=ROUND_DOWN)))
        if self.cfg.max_premium_fraction is not None:
            qty = min(qty, int((equity * number(self.cfg.max_premium_fraction)
                                / actual_fill_price).to_integral_value(rounding=ROUND_DOWN)))
        if self.cfg.max_contracts_per_trade is not None:
            qty = min(qty, self.cfg.max_contracts_per_trade)
        # Hard limits: available paper cash and displayed top-of-book ask size.
        qty = min(qty, int((self.cash / actual_fill_price).to_integral_value(rounding=ROUND_DOWN)), available)
        return max(0, qty)

    def close_position(self, price: Decimal, reason: str, available: Optional[int] = None):
        pos = self.position
        if pos is None:
            return
        filled_qty = pos.quantity if available is None else min(pos.quantity, max(0, available))
        if filled_qty == 0:
            self.journal.emit("NO_FILL", f"{reason}: no top-of-book bid size; position held", pos.market)
            return
        proceeds = price * filled_qty
        self.cash += proceeds
        gross = (price - number(pos.entry_price)) * filled_qty
        filled = Position(**{**asdict(pos), "quantity": filled_qty})
        self.journal.trade(filled, price, reason)
        self.journal.emit("EXIT", f"{pos.side.upper()} {filled_qty} @ ${price} ; {reason}; gross P&L ${gross:+.4f} BEFORE fees ; paper cash ${self.cash:.2f}", pos.market)
        pos.quantity -= filled_qty
        if pos.quantity == 0:
            self.position = None
        self.save()

    def process(self, snap: MarketSnapshot, btc: Optional[Decimal], source: str, now: float):
        """One discrete tick; no live order submission anywhere."""
        if self.position:
            if self.position.market != snap.ticker:
                return  # manage original position before looking at next market
            pos = self.position
            if snap.result in {"yes", "no"}:
                win = (pos.side == snap.result)
                self.close_position(D(1) if win else D(0), "OFFICIAL_SETTLEMENT")
                return
            if snap.status in ("open", "active") and now < snap.close_ts:
                q = snap.yes if pos.side == "yes" else snap.no
                target = number(self.cfg.take_profit)
                stop = number(self.cfg.stop_trigger)
                if q.bid is not None and q.bid >= target:
                    self.close_position(target, "TAKE_PROFIT_SIMULATED_AT_RESTING_LIMIT", q.bid_qty)
                elif q.bid is not None and (q.bid <= stop or pos.stop_triggered):
                    if not pos.stop_triggered:
                        self.journal.emit("STOP", f"Configured stop triggered; attempting simulated exit at current bid ${q.bid}", snap.ticker)
                    pos.stop_triggered = True
                    self.close_position(q.bid, "STOP_SIMULATED_AT_BID", q.bid_qty)
                else:
                    self.save()
            return

        if self.pending and self.pending.market != snap.ticker:
            self.journal.emit("CANCEL", "Pending entry for earlier market expired", self.pending.market)
            self.pending = None
            self.save()

        if not self.eligible(snap, now):
            if self.pending:
                self.journal.emit("CANCEL", "Pending paper entry expired with time/status", self.pending.market)
                self.pending = None
                self.save()
            return

        if snap.ticker in self.traded_markets:
            return

        if not valid_price_tick(number(self.cfg.take_profit), snap.price_ranges):
            # This can happen if the market's price ladder does not allow 99.5c.
            self.journal.emit("SKIP", "99.5c is not confirmed a valid market tick; fail-closed", snap.ticker)
            return

        if btc is None:
            if self.pending:
                self.journal.emit("CANCEL", "BTC source stale, pending entry cancelled", snap.ticker)
                self.pending = None
                self.save()
            return

        required_pct = self.required_distance_pct(snap, now)
        if required_pct is None:
            return
        for side, q in (("yes", snap.yes), ("no", snap.no)):
            if self.pending and self.pending.side != side:
                continue
            if not favorable(side, btc, snap.strike, required_pct):
                if self.pending and self.pending.side == side:
                    self.journal.emit("CANCEL", f"BTC no longer >= {required_pct}% favorable; cancel pending", snap.ticker)
                    self.pending = None
                    self.save()
                continue
            if q.ask is None:
                continue
            if self.pending is None and q.ask >= number(self.cfg.trigger):
                self.pending = Pending(snap.ticker, side, iso(now))
                self.journal.emit("TRIGGER", f"{side.upper()} buy stop activated at {number(self.cfg.trigger)*100}c; limit {number(self.cfg.entry_limit)*100}c; "
                                  f"ask ${q.ask}; BTC ${btc}; minimum BTC distance {required_pct}%", snap.ticker)
                self.save()
            if self.pending and self.pending.market == snap.ticker and self.pending.side == side:
                if q.ask > number(self.cfg.entry_limit):
                    return  # triggered, but paper limit is not executable within max buy price
                # Snapshot ask is the modeled fill (any ask >=94c and <=96c).
                # A real buy limit at 96c may execute below its maximum price.
                equity_before = self.current_equity()
                premium_budget = equity_before * number(self.cfg.position_premium_fraction)
                qty = self._quantity(q.ask, q.ask_qty)
                if qty <= 0:
                    return
                actual_premium = q.ask * qty
                modeled_stop_risk = (q.ask - number(self.cfg.stop_trigger)) * qty
                if actual_premium > premium_budget:
                    raise AssertionError("BUG: premium exceeded equity-based 1/3 budget")
                if self.cfg.max_nominal_stop_risk_fraction is not None:
                    risk_budget = equity_before * number(self.cfg.max_nominal_stop_risk_fraction)
                    if modeled_stop_risk > risk_budget:
                        raise AssertionError("BUG: optional modeled stop risk cap exceeded")
                self.cash -= q.ask * qty
                self.position = Position(snap.ticker, side, str(q.ask), qty,
                                         str(snap.strike), str(btc), iso(now), source,
                                         equity_at_entry=str(equity_before),
                                         premium_budget_at_entry=str(premium_budget),
                                         nominal_stop_risk_at_entry=str(modeled_stop_risk))
                self.pending = None
                self.traded_markets.append(snap.ticker)
                self.save()
                self.journal.emit("BUY",
                    f"PAPER {side.upper()} {qty} @ ${q.ask}; notional ${q.ask*qty:.2f}; "
                    f"equity before ${equity_before:.2f}; 1/3 premium budget ${premium_budget:.2f}; "
                    f"modeled loss if sold at configured stop ${modeled_stop_risk:.2f}; "
                    f"BTC ${btc} vs strike ${snap.strike}; source {source}",
                    snap.ticker)
                return


def run(cfg: Configuration, root: Path, seconds: Optional[int] = None):
    journal = Journal(root)
    engine = PaperEngine(cfg, journal)
    api = KalshiPublic()
    if cfg.btc_source == "brti_ws":
        bitcoin = KalshiBRTI(os.getenv("KALSHI_API_KEY_ID", ""),
                             os.getenv("KALSHI_PRIVATE_KEY_PATH", ""))
        bitcoin.start()
        journal.emit("START", "OFFICIAL BRTI WebSocket (access may require entitlement); PAPER ONLY")
    else:
        bitcoin = CoinbaseProxy()
        journal.emit("START", "COINBASE PROXY; NOT KALSHI BRTI; PAPER ONLY; approximate signals")
    next_discovery = 0.0
    active: Optional[str] = None
    deadline = time() + seconds if seconds else None
    previous_signature = None
    try:
        while deadline is None or time() < deadline:
            now = time()
            try:
                if engine.position:
                    ticker = engine.position.market
                else:
                    if now >= next_discovery or not active:
                        m = api.active_market(now, cfg.market_duration_seconds)
                        active = m["ticker"] if m else None
                        next_discovery = now + cfg.market_refresh_seconds
                    ticker = active
                if not ticker:
                    LOG.info("No current KXBTC15M window. Checking again...")
                    sleep(cfg.poll_seconds)
                    continue
                snap = api.snapshot(ticker)
                btc, source = bitcoin.latest()
                signature = (snap.ticker, snap.status, engine.eligible(snap, now),
                             str(snap.yes.bid), str(snap.yes.ask), str(snap.no.bid),
                             str(snap.no.ask), str(btc), bool(engine.position))
                if signature != previous_signature:
                    remaining = max(0, int(snap.close_ts - now))
                    LOG.info("%s %02d:%02d left | YES %s/%s NO %s/%s | BTC %s | strike %s | cash $%.2f",
                             snap.ticker, remaining//60, remaining%60,
                             snap.yes.bid, snap.yes.ask, snap.no.bid, snap.no.ask,
                             btc if btc is not None else "UNAVAILABLE", snap.strike, engine.cash)
                    previous_signature = signature
                engine.process(snap, btc, source, now)
                if now >= snap.close_ts and not engine.position:
                    active = None  # new quarter-hour
            except (requests.RequestException, ValueError, KeyError, TypeError) as ex:
                LOG.warning("Market/source error; fail closed for this tick: %s", ex)
                active = None
            sleep(cfg.poll_seconds)
    except KeyboardInterrupt:
        LOG.info("Stopped by user. Paper positions remain saved.")
    finally:
        if hasattr(bitcoin, "close"):
            bitcoin.close()
        engine.save()


def main():
    parser = argparse.ArgumentParser(description="Kalshi BTC 15m paper bot; NEVER places orders")
    parser.add_argument("--config", default="config.json")
    parser.add_argument("--data-dir", default="output")
    parser.add_argument("--seconds", type=int, help="Stop after N seconds (for testing)")
    parser.add_argument("--source", choices=["coinbase_proxy", "brti_ws"],
                        help="Override configured Bitcoin price source")
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    cfg = Configuration.load(Path(args.config))
    if args.source:
        cfg.btc_source = args.source
    LOG.warning("PAPER ONLY. No real Kalshi orders. P&L is GROSS before fees; simulated fills are not guaranteed.")
    LOG.warning("Paper entry premium budget: %s%% of current equity; configured stop is NOT guaranteed",
                (number(cfg.position_premium_fraction) * 100).quantize(D('0.01')))
    if cfg.max_nominal_stop_risk_fraction is not None:
        LOG.warning("Additional modeled stop risk cap active at %s%% of equity",
                    number(cfg.max_nominal_stop_risk_fraction) * 100)
    LOG.warning("Staged entry: <=10:00 left requires >=%s%% favorable BTC distance; <=7:00 left >=%s%%; buy trigger %sc; buy limit %sc",
                cfg.early_min_btc_distance_pct, cfg.late_min_btc_distance_pct,
                number(cfg.trigger)*100, number(cfg.entry_limit)*100)
    if cfg.btc_source == "coinbase_proxy":
        LOG.warning("Coinbase price is NOT the BRTI settlement reference. Staged distance signals are approximate.")
    run(cfg, Path(args.data_dir), args.seconds)


if __name__ == "__main__":
    main()
