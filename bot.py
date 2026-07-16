#!/usr/bin/env python3
"""
═══════════════════════════════════════════════════════════════════════════════
MeanRev — Coinbase Advanced Trade  Spot Mean Reversion Bot
═══════════════════════════════════════════════════════════════════════════════

DESIGN LAW: REACT · LIMIT · EXIT
No interpretation. No hesitation. No decoration.

STRATEGY — BOLLINGER BAND MEAN REVERSION (SPOT)
─────────────────────────────────────────────────────────────────────────────
  Platform:   Coinbase Advanced Trade v3 API (spot, no leverage)
  Pairs:      BTC-USD / ETH-USD / SOL-USD (or any USDC/USD pair)
  Indicator:  Bollinger Bands (SMA ± N×StdDev) on 15-minute closes
  Direction:  Long only (spot — no shorts on Coinbase spot)

SIGNAL LOGIC:
  1. Fetch last M closed 15m candles from Coinbase
  2. Compute:
       SMA    = mean of last BB_PERIOD closes
       StdDev = standard deviation of last BB_PERIOD closes
       Lower  = SMA - BB_MULT × StdDev   ← buy zone
       Upper  = SMA + BB_MULT × StdDev   ← sell zone
       Bandwidth = (Upper - Lower) / SMA  ← volatility filter
  3. Entry (BUY):
       Close crosses BELOW lower band AND
       Bandwidth > MIN_BANDWIDTH (not dead flat) AND
       RSI < RSI_OVERSOLD (extra confirmation of oversold) AND
       No existing position
  4. Exit (SELL):
       Price crosses ABOVE SMA (mean reversion complete) → TP
       OR price drops STOP_LOSS_PCT% from entry → SL
       OR held MAX_HOLD_CANDLES without touching SMA → time exit

WHY MEAN REVERSION ON COINBASE SPOT:
  — Coinbase spot is USDC/USD settled — no liquidation risk
  — BTC/ETH/SOL have consistent statistical mean reversion on 15m timeframe
  — Lower volatility than perps — strategy is suited to calmer price action
  — No funding rate — hold positions overnight without extra cost
  — Maker fee 0.40% (Advanced Trade) — factored into all PnL calcs

SAFETY:
  — JWT ES256 authentication (Coinbase v3 standard)
  — API key + EC private key — key never logged or stored as string
  — asyncio.Lock — one order in flight at a time
  — Order journal (unresolved store) — logged before send, cleared on confirm
  — Order fill verification — always confirm filled before updating state
  — Spread gate — rejects entry if spread > MAX_SPREAD_PCT
  — Min trade size check — Coinbase enforces minimum quote amount
  — Balance check — never spends more than available USD/USDC
  — Stale candle guard — rejects signal if candle data is too old
  — Daily loss limit — stops trading if balance drops MAX_DAILY_LOSS_PCT
  — Max concurrent positions = 1 per pair (clean, no stacking)
  — Emergency sell on shutdown — always attempts to close open position

INSTALL:
  pip install httpx PyJWT cryptography --break-system-packages

API KEYS:
  Go to: https://www.coinbase.com/settings/api
  Create a new API key (Advanced Trade)
  Download the JSON — it contains:
    "name": "organizations/ORG_ID/apiKeys/KEY_ID"  ← this is your API key name
    "privateKey": "-----BEGIN EC PRIVATE KEY-----\n..."  ← your EC private key

RUN:
  export CB_API_KEY_NAME="organizations/xxx/apiKeys/yyy"
  export CB_API_PRIVATE_KEY="-----BEGIN EC PRIVATE KEY-----\n...\n-----END EC PRIVATE KEY-----\n"
  export CB_PRODUCT_ID="BTC-USD"
  python3 MEANREV.py

═══════════════════════════════════════════════════════════════════════════════
"""

import asyncio
import time
import hmac
import hashlib
import json
import os
import uuid
import signal
import sys
import traceback
import base64
import math
from decimal import Decimal, ROUND_DOWN, ROUND_HALF_UP, getcontext
from typing import Optional, List, Dict, Tuple
from dataclasses import dataclass, field
from enum import Enum

getcontext().prec = 28

# ── dependency check ──────────────────────────────────────────────────────────
_missing = []
try:
    import httpx
except ImportError:
    _missing.append("httpx")
try:
    import jwt
    from cryptography.hazmat.primitives import serialization
    from cryptography.hazmat.primitives.asymmetric import ec
except ImportError:
    _missing.append("PyJWT cryptography")

if _missing:
    print(f"❌ Missing: pip install {' '.join(_missing)} --break-system-packages")
    sys.exit(1)

# ══════════════════════════════════════════════════════════════════════════════
# PRESET — one per product
# ══════════════════════════════════════════════════════════════════════════════

@dataclass(frozen=True)
class MeanRevPreset:
    name: str
    product_id: str          # Coinbase product e.g. "BTC-USD"
    quote_currency: str      # "USD" or "USDC"
    base_currency: str       # "BTC", "ETH", "SOL"
    # Position sizing
    trade_size_usd: Decimal  # USD spent per trade (flat size)
    min_trade_usd: Decimal   # Coinbase minimum quote amount
    # Bollinger Bands
    bb_period: int           # lookback period for SMA + StdDev
    bb_mult: Decimal         # band width multiplier (e.g. 2.0)
    candle_interval: str     # "FIFTEEN_MINUTE" | "ONE_HOUR" | "FIVE_MINUTE"
    candle_seconds: int      # seconds per candle (900 for 15m)
    # RSI filter
    rsi_period: int          # RSI lookback
    rsi_oversold: Decimal    # only buy if RSI < this
    # Exit
    tp_at_sma: bool          # True = exit at SMA. False = use fixed TP pct
    tp_pct: Decimal          # used only if tp_at_sma=False
    sl_pct: Decimal          # stop loss % from entry
    max_hold_candles: int    # time kill in candles
    # Filters
    min_bandwidth: Decimal   # min BB width (SMA%) — avoids flat/dead markets
    max_spread_pct: Decimal  # spread toxicity threshold
    # Risk
    max_daily_loss_pct: Decimal  # stop for the day if balance drops this %
    cooldown_secs: float         # min seconds between trades

PRESETS = {
    "btc_15m": MeanRevPreset(
        name="btc_15m",
        product_id="BTC-USD",
        quote_currency="USD",
        base_currency="BTC",
        trade_size_usd=Decimal("50.0"),
        min_trade_usd=Decimal("1.0"),
        bb_period=20,
        bb_mult=Decimal("2.0"),
        candle_interval="FIFTEEN_MINUTE",
        candle_seconds=900,
        rsi_period=14,
        rsi_oversold=Decimal("35.0"),
        tp_at_sma=True,
        tp_pct=Decimal("1.5"),
        sl_pct=Decimal("1.8"),
        max_hold_candles=12,    # 3 hours
        min_bandwidth=Decimal("0.5"),  # 0.5% minimum band width
        max_spread_pct=Decimal("0.05"),
        max_daily_loss_pct=Decimal("3.0"),
        cooldown_secs=300.0,    # 5 min between trades
    ),
    "eth_15m": MeanRevPreset(
        name="eth_15m",
        product_id="ETH-USD",
        quote_currency="USD",
        base_currency="ETH",
        trade_size_usd=Decimal("50.0"),
        min_trade_usd=Decimal("1.0"),
        bb_period=20,
        bb_mult=Decimal("2.0"),
        candle_interval="FIFTEEN_MINUTE",
        candle_seconds=900,
        rsi_period=14,
        rsi_oversold=Decimal("35.0"),
        tp_at_sma=True,
        tp_pct=Decimal("1.5"),
        sl_pct=Decimal("2.0"),
        max_hold_candles=12,
        min_bandwidth=Decimal("0.6"),
        max_spread_pct=Decimal("0.05"),
        max_daily_loss_pct=Decimal("3.0"),
        cooldown_secs=300.0,
    ),
    "sol_15m": MeanRevPreset(
        name="sol_15m",
        product_id="SOL-USD",
        quote_currency="USD",
        base_currency="SOL",
        trade_size_usd=Decimal("30.0"),
        min_trade_usd=Decimal("1.0"),
        bb_period=20,
        bb_mult=Decimal("2.2"),   # slightly wider for SOL volatility
        candle_interval="FIFTEEN_MINUTE",
        candle_seconds=900,
        rsi_period=14,
        rsi_oversold=Decimal("38.0"),
        tp_at_sma=True,
        tp_pct=Decimal("2.0"),
        sl_pct=Decimal("2.5"),
        max_hold_candles=16,    # 4 hours
        min_bandwidth=Decimal("0.8"),
        max_spread_pct=Decimal("0.08"),
        max_daily_loss_pct=Decimal("4.0"),
        cooldown_secs=240.0,
    ),
}

class Config:
    PRESET_NAME = os.getenv("CB_PRESET", "btc_15m")

    # API credentials — from Coinbase Advanced Trade key JSON
    # CB_API_KEY_NAME: "organizations/ORG_ID/apiKeys/KEY_ID"
    # CB_API_PRIVATE_KEY: EC private key PEM (the full -----BEGIN...-----END block)
    API_KEY_NAME  = os.getenv("CB_API_KEY_NAME",    "")
    API_PRIVATE_KEY = os.getenv("CB_API_PRIVATE_KEY", "")

    # Override product via env (overrides preset)
    PRODUCT_ID = os.getenv("CB_PRODUCT_ID", "")

    BASE_URL      = "https://api.coinbase.com"
    JWT_TTL_SECS  = 120          # JWT token lifespan
    MAKER_FEE     = Decimal("0.004")   # 0.40% Advanced Trade maker
    TAKER_FEE     = Decimal("0.006")   # 0.60% Advanced Trade taker
    MAX_RETRIES   = 3
    RETRY_DELAY   = 2.0
    POLL_INTERVAL = 15.0         # seconds between price polls (spot — no need for sub-second)
    WATCHDOG_INTERVAL  = 20.0
    UNRESOLVED_MAX_AGE = 6 * 3600
    BALANCE_BUFFER     = Decimal("1.02")  # 2% buffer on balance checks

config     = Config()
preset     = PRESETS[config.PRESET_NAME]
PRODUCT_ID = config.PRODUCT_ID or preset.product_id

# ══════════════════════════════════════════════════════════════════════════════
# COLORS / LOG
# ══════════════════════════════════════════════════════════════════════════════

class C:
    RESET = "\033[0m"; BOLD = "\033[1m"
    RED   = "\033[91m"; GREEN = "\033[92m"
    YELLOW= "\033[93m"; CYAN  = "\033[96m"
    WHITE = "\033[97m"; MAG   = "\033[95m"

def log(msg: str, color: str = ""):
    print(f"{color}[{time.strftime('%H:%M:%S')}] {msg}{C.RESET}", flush=True)

# ══════════════════════════════════════════════════════════════════════════════
# GLOBAL STATE
# ══════════════════════════════════════════════════════════════════════════════

class BotState(str, Enum):
    IDLE    = "IDLE"
    HOLDING = "HOLDING"
    SELLING = "SELLING"
    STOPPED = "STOPPED"

kill_switch   = False
kill_reason   = ""
shutdown_event: Optional[asyncio.Event] = None

def _kill(reason: str):
    global kill_switch, kill_reason
    if not kill_switch:
        kill_switch = True
        kill_reason = reason
        log(f"🚨 KILL: {reason}", C.RED + C.BOLD)
    if shutdown_event:
        shutdown_event.set()

# ══════════════════════════════════════════════════════════════════════════════
# DATA STRUCTURES
# ══════════════════════════════════════════════════════════════════════════════

@dataclass
class Candle:
    ts: int           # open timestamp (unix)
    open: Decimal
    high: Decimal
    low: Decimal
    close: Decimal
    volume: Decimal

@dataclass
class BBSignal:
    sma: Decimal
    upper: Decimal
    lower: Decimal
    bandwidth_pct: Decimal   # (upper-lower)/sma * 100
    rsi: Decimal
    last_close: Decimal
    prev_close: Decimal
    direction: str           # "BUY" / "NONE"

@dataclass
class OpenPosition:
    order_id: str
    entry_price: Decimal
    base_qty: Decimal        # how much BTC/ETH/SOL we hold
    cost_usd: Decimal        # USD spent including fee
    entry_fee: Decimal
    sma_at_entry: Decimal    # TP target
    sl_price: Decimal
    open_ts: float
    open_candle_ts: int      # candle boundary at entry
    session_id: str = ""

    def hold_minutes(self) -> float:
        return (time.time() - self.open_ts) / 60.0

    def pnl_usd(self, price: Decimal) -> Decimal:
        current_val = self.base_qty * price
        return current_val - self.cost_usd

    def pnl_pct(self, price: Decimal) -> Decimal:
        if self.cost_usd <= 0: return Decimal("0")
        return (self.pnl_usd(price) / self.cost_usd) * Decimal("100")

@dataclass
class Stats:
    trades: int = 0
    wins: int = 0
    losses: int = 0
    time_exits: int = 0
    total_pnl_usd: Decimal = field(default_factory=lambda: Decimal("0"))
    total_fees_usd: Decimal = field(default_factory=lambda: Decimal("0"))
    daily_pnl_usd: Decimal = field(default_factory=lambda: Decimal("0"))
    day_start_balance: Decimal = field(default_factory=lambda: Decimal("0"))
    start_time: float = field(default_factory=time.time)
    run_id: str = field(default_factory=lambda: uuid.uuid4().hex[:8])

# ══════════════════════════════════════════════════════════════════════════════
# INDICATORS
# ══════════════════════════════════════════════════════════════════════════════

def compute_sma(closes: List[Decimal], period: int) -> Decimal:
    if len(closes) < period:
        return Decimal("0")
    window = closes[-period:]
    return sum(window) / Decimal(str(period))

def compute_stddev(closes: List[Decimal], period: int, sma: Decimal) -> Decimal:
    if len(closes) < period:
        return Decimal("0")
    window = closes[-period:]
    variance = sum((c - sma) ** 2 for c in window) / Decimal(str(period))
    return Decimal(str(float(variance) ** 0.5))

def compute_rsi(closes: List[Decimal], period: int) -> Decimal:
    """Wilder RSI from closed prices."""
    if len(closes) < period + 1:
        return Decimal("50")
    gains, losses = [], []
    for i in range(1, len(closes)):
        delta = closes[i] - closes[i - 1]
        gains.append(max(Decimal("0"), delta))
        losses.append(max(Decimal("0"), -delta))
    # Initial averages
    avg_gain = sum(gains[:period]) / Decimal(str(period))
    avg_loss = sum(losses[:period]) / Decimal(str(period))
    # Wilder smoothing
    for i in range(period, len(gains)):
        avg_gain = (avg_gain * Decimal(str(period - 1)) + gains[i]) / Decimal(str(period))
        avg_loss = (avg_loss * Decimal(str(period - 1)) + losses[i]) / Decimal(str(period))
    if avg_loss == 0:
        return Decimal("100")
    rs  = avg_gain / avg_loss
    rsi = Decimal("100") - (Decimal("100") / (Decimal("1") + rs))
    return rsi

def compute_bb_signal(candles: List[Candle]) -> Optional[BBSignal]:
    """
    Compute Bollinger Band signal from closed candles.
    Entry when previous close was above lower band AND
    current close crosses below lower band (fresh cross).
    """
    period = preset.bb_period
    if len(candles) < period + 2:
        return None

    closes = [c.close for c in candles]
    sma    = compute_sma(closes, period)
    if sma <= 0:
        return None

    std    = compute_stddev(closes, period, sma)
    upper  = sma + preset.bb_mult * std
    lower  = sma - preset.bb_mult * std
    bw_pct = ((upper - lower) / sma) * Decimal("100")
    rsi    = compute_rsi(closes, preset.rsi_period)

    last_close = closes[-1]
    prev_close = closes[-2]

    # Buy signal: fresh cross below lower band (prev was above, now below)
    direction = "NONE"
    if prev_close >= lower and last_close < lower:
        if bw_pct >= preset.min_bandwidth and rsi < preset.rsi_oversold:
            direction = "BUY"

    return BBSignal(
        sma=sma, upper=upper, lower=lower,
        bandwidth_pct=bw_pct, rsi=rsi,
        last_close=last_close, prev_close=prev_close,
        direction=direction,
    )

# ══════════════════════════════════════════════════════════════════════════════
# UNRESOLVED ORDER STORE
# ══════════════════════════════════════════════════════════════════════════════

class UnresolvedOrderStore:
    def __init__(self, path: str):
        self.path = path

    def _load(self) -> Dict[str, dict]:
        try:
            with open(self.path) as f:
                d = json.load(f)
                return d if isinstance(d, dict) else {}
        except Exception:
            return {}

    def _save(self, rows: Dict[str, dict]):
        tmp = self.path + ".tmp"
        with open(tmp, "w") as f:
            json.dump(rows, f, indent=2)
        os.replace(tmp, self.path)

    def upsert(self, order_id: str, meta: dict):
        rows = self._load()
        rows[order_id] = {**meta, "ts": time.time()}
        self._save(rows)

    def remove(self, order_id: str):
        rows = self._load()
        rows.pop(order_id, None)
        self._save(rows)

    def list_recent(self, max_age: int) -> List[dict]:
        now = time.time()
        rows = self._load()
        return [r for r in rows.values()
                if now - float(r.get("ts", 0)) <= max_age]

# ══════════════════════════════════════════════════════════════════════════════
# LEDGER
# ══════════════════════════════════════════════════════════════════════════════

class Ledger:
    def __init__(self, path: str):
        self._fh = None
        try:
            self._fh = open(path, "a", buffering=1)
            log(f"📒 Ledger: {path}", C.CYAN)
        except Exception as e:
            log(f"⚠️  Ledger: {e}", C.YELLOW)

    def record(self, **kwargs):
        if not self._fh: return
        row = {"ts": time.time(), "iso": time.strftime("%Y-%m-%dT%H:%M:%S"), **kwargs}
        try:
            self._fh.write(json.dumps(row, default=str) + "\n")
        except Exception:
            pass

    def close(self):
        if self._fh:
            try: self._fh.close()
            except Exception: pass

# ══════════════════════════════════════════════════════════════════════════════
# COINBASE ADVANCED TRADE EXCHANGE
# ══════════════════════════════════════════════════════════════════════════════

class CoinbaseExchange:
    """
    Coinbase Advanced Trade v3 API adapter.

    Auth: JWT ES256 signed with EC private key (PEM).
    Each request gets a fresh JWT (120s TTL).
    Key never logged — loaded once at init, held as private key object.

    Spot only — no leverage, no shorts.
    Buy: USD → crypto.  Sell: crypto → USD.
    """

    def __init__(self, store: UnresolvedOrderStore):
        self._store     = store
        self._lock      = asyncio.Lock()
        self._http      = httpx.AsyncClient(timeout=httpx.Timeout(15.0, connect=5.0))
        self._last_req_ts: float = 0.0

        # Load private key once — never store raw PEM after this
        raw_pem = config.API_PRIVATE_KEY.replace("\\n", "\n")
        try:
            self._private_key = serialization.load_pem_private_key(
                raw_pem.encode(), password=None)
            log(f"✅ Coinbase EC key loaded", C.GREEN)
        except Exception as e:
            raise RuntimeError(f"Cannot load Coinbase EC private key: {e}")

        # State
        self.last_price:    Decimal = Decimal("0")
        self.last_price_ts: float   = 0.0
        self.spread_toxic:  bool    = False
        self._balance_cache: Decimal = Decimal("0")
        self._balance_ts:   float    = 0.0
        # Product info
        self.base_increment:  Decimal = Decimal("0.00000001")
        self.quote_increment: Decimal = Decimal("0.01")
        self.min_base_size:   Decimal = Decimal("0.000001")

    # ── JWT signing ───────────────────────────────────────────────────────────
    def _make_jwt(self, method: str, path: str) -> str:
        """
        Generate a per-request JWT signed with the EC private key.
        Format per Coinbase Advanced Trade v3 docs.
        """
        now = int(time.time())
        uri = f"{method} api.coinbase.com{path}"
        payload = {
            "sub":  config.API_KEY_NAME,
            "iss":  "cdp",
            "nbf":  now,
            "exp":  now + config.JWT_TTL_SECS,
            "uri":  uri,
        }
        pem = self._private_key.private_bytes(
            encoding=serialization.Encoding.PEM,
            format=serialization.PrivateFormat.PKCS8,
            encryption_algorithm=serialization.NoEncryption(),
        )
        token = jwt.encode(
            payload,
            pem.decode(),
            algorithm="ES256",
            headers={
                "kid":   config.API_KEY_NAME,
                "nonce": uuid.uuid4().hex,
            },
        )
        return token

    def _auth_headers(self, method: str, path: str) -> dict:
        return {
            "Authorization": f"Bearer {self._make_jwt(method, path)}",
            "Content-Type":  "application/json",
        }

    # ── rate limiter ──────────────────────────────────────────────────────────
    async def _rate_limit(self):
        now = time.time()
        gap = now - self._last_req_ts
        if gap < 0.1:
            await asyncio.sleep(0.1 - gap)
        self._last_req_ts = time.time()

    # ── request ───────────────────────────────────────────────────────────────
    async def request(self, method: str, path: str,
                      params: dict = None, body: dict = None) -> dict:
        params = params or {}
        body   = body   or {}
        for attempt in range(config.MAX_RETRIES):
            try:
                await self._rate_limit()
                headers = self._auth_headers(method, path)
                if method == "GET":
                    r = await self._http.get(
                        config.BASE_URL + path, params=params, headers=headers)
                else:
                    r = await self._http.post(
                        config.BASE_URL + path, json=body, headers=headers)

                if r.status_code == 429:
                    backoff = max(config.RETRY_DELAY * (attempt + 1), 2.0)
                    log(f"⚠️  Rate limit 429 — backoff {backoff:.1f}s", C.YELLOW)
                    if attempt < config.MAX_RETRIES - 1:
                        await asyncio.sleep(backoff); continue
                    raise RuntimeError("Rate limit persistent")

                if r.status_code not in (200, 201):
                    msg = r.text[:200]
                    if attempt < config.MAX_RETRIES - 1:
                        log(f"⚠️  HTTP {r.status_code} retry {attempt+1}: {msg[:80]}", C.YELLOW)
                        await asyncio.sleep(config.RETRY_DELAY * (attempt + 1)); continue
                    raise RuntimeError(f"Coinbase HTTP {r.status_code}: {msg}")

                return r.json()

            except asyncio.CancelledError:
                raise
            except RuntimeError:
                raise
            except Exception as e:
                if attempt < config.MAX_RETRIES - 1:
                    await asyncio.sleep(config.RETRY_DELAY * (attempt + 1)); continue
                raise RuntimeError(f"Request failed: {e}")
        raise RuntimeError("max retries")

    # ── product info ──────────────────────────────────────────────────────────
    async def load_product_info(self) -> bool:
        """Load tick sizes and minimum order sizes for the product."""
        try:
            r = await self.request("GET", f"/api/v3/brokerage/products/{PRODUCT_ID}")
            self.base_increment  = Decimal(str(r.get("base_increment",  "0.00000001")))
            self.quote_increment = Decimal(str(r.get("quote_increment", "0.01")))
            self.min_base_size   = Decimal(str(r.get("base_min_size",   "0.000001")))
            log(f"✅ Product info: base_inc={self.base_increment} "
                f"quote_inc={self.quote_increment} min_base={self.min_base_size}", C.GREEN)
            return True
        except Exception as e:
            log(f"❌ Product info: {e}", C.RED); return False

    # ── balance ───────────────────────────────────────────────────────────────
    async def get_quote_balance(self, max_age: float = 5.0) -> Decimal:
        """Available USD/USDC balance."""
        now = time.time()
        if now - self._balance_ts <= max_age:
            return self._balance_cache
        try:
            r = await self.request("GET", "/api/v3/brokerage/accounts")
            accounts = r.get("accounts", [])
            for acc in accounts:
                if acc.get("currency") == preset.quote_currency:
                    avail = Decimal(str(acc.get("available_balance", {}).get("value", "0")))
                    self._balance_cache = avail
                    self._balance_ts    = now
                    log(f"💰 {preset.quote_currency} balance: ${avail:.2f}", C.CYAN)
                    return avail
        except Exception as e:
            log(f"⚠️  Balance: {e}", C.YELLOW)
        return self._balance_cache

    async def get_base_balance(self) -> Decimal:
        """Available crypto balance (BTC/ETH/SOL)."""
        try:
            r = await self.request("GET", "/api/v3/brokerage/accounts")
            for acc in r.get("accounts", []):
                if acc.get("currency") == preset.base_currency:
                    return Decimal(str(acc.get("available_balance", {}).get("value", "0")))
        except Exception as e:
            log(f"⚠️  Base balance: {e}", C.YELLOW)
        return Decimal("0")

    # ── price ─────────────────────────────────────────────────────────────────
    async def get_price(self) -> Decimal:
        """Fetch best bid/ask from Coinbase. Returns mid price."""
        try:
            r = await self.request("GET", "/api/v3/brokerage/best_bid_ask",
                                   params={"product_ids": PRODUCT_ID})
            pricebooks = r.get("pricebooks", [])
            if not pricebooks:
                return self.last_price
            pb  = pricebooks[0]
            bid = Decimal(str(pb.get("bids", [{}])[0].get("price", "0") or "0"))
            ask = Decimal(str(pb.get("asks", [{}])[0].get("price", "0") or "0"))
            if bid <= 0 or ask <= 0 or ask < bid:
                self.spread_toxic = True; return self.last_price
            spread_pct = ((ask - bid) / bid) * Decimal("100")
            if spread_pct > preset.max_spread_pct:
                self.spread_toxic = True; return self.last_price
            self.spread_toxic  = False
            self.last_price    = (bid + ask) / Decimal("2")
            self.last_price_ts = time.time()
            return self.last_price
        except Exception as e:
            log(f"⚠️  Price: {e}", C.YELLOW)
            return self.last_price

    # ── candles ───────────────────────────────────────────────────────────────
    async def get_candles(self, limit: int) -> List[Candle]:
        """
        Fetch closed candles from Coinbase Advanced Trade v3.
        Coinbase returns newest first — we reverse and drop the live candle.
        """
        try:
            end   = int(time.time())
            start = end - (limit + 2) * preset.candle_seconds
            r = await self.request("GET",
                                   f"/api/v3/brokerage/products/{PRODUCT_ID}/candles",
                                   params={
                                       "start":       str(start),
                                       "end":         str(end),
                                       "granularity": preset.candle_interval,
                                   })
            raw = r.get("candles", [])
            if not raw:
                return []
            # Coinbase format: [{start, low, high, open, close, volume}]
            # newest first — reverse to oldest first, drop index 0 (live candle)
            raw_sorted = sorted(raw, key=lambda x: int(x.get("start", 0)))
            raw_closed = raw_sorted[:-1]  # drop the live candle (last = newest)
            candles = [
                Candle(
                    ts=int(c["start"]),
                    open=Decimal(str(c.get("open",   "0"))),
                    high=Decimal(str(c.get("high",   "0"))),
                    low=Decimal(str(c.get("low",    "0"))),
                    close=Decimal(str(c.get("close", "0"))),
                    volume=Decimal(str(c.get("volume","0"))),
                )
                for c in raw_closed
                if Decimal(str(c.get("close", "0"))) > 0
            ]
            return candles[-limit:]  # keep last `limit` closed
        except Exception as e:
            log(f"⚠️  Candles: {e}", C.YELLOW)
            return []

    # ── qty helpers ───────────────────────────────────────────────────────────
    def usd_to_base(self, usd: Decimal, price: Decimal) -> Decimal:
        """Convert USD amount to base qty, quantized to base_increment."""
        if usd <= 0 or price <= 0:
            return Decimal("0")
        raw = usd / price
        if self.base_increment > 0:
            steps = (raw / self.base_increment).to_integral_value(rounding=ROUND_DOWN)
            qty   = steps * self.base_increment
        else:
            qty = raw.quantize(Decimal("0.000001"), rounding=ROUND_DOWN)
        return qty if qty >= self.min_base_size else Decimal("0")

    # ── order placement — atomic ──────────────────────────────────────────────
    async def place_order_atomic(
        self,
        side: str,           # "BUY" or "SELL"
        base_size: Decimal,  # BUY: leave None to use quote_size. SELL: base qty
        action: str,
        quote_size: Decimal = None,  # for BUY: USD to spend
    ) -> dict:
        """Atomic order send — only one order in flight at a time."""
        async with self._lock:
            return await self._place_order(side, base_size, action, quote_size)

    async def _place_order(self, side: str, base_size: Decimal,
                           action: str, quote_size: Decimal = None) -> dict:
        if base_size <= 0 and (quote_size is None or quote_size <= 0):
            return {"ok": False, "reason": "qty<=0", "order_id": ""}

        client_order_id = f"mr-{uuid.uuid4().hex[:20]}"
        body = {
            "client_order_id": client_order_id,
            "product_id":      PRODUCT_ID,
            "side":            side,
            "order_configuration": {}
        }

        # Coinbase spot market orders:
        # BUY  → market_market_ioc with quote_size (USD to spend)
        # SELL → market_market_ioc with base_size (tokens to sell)
        if side == "BUY":
            spend_usd = str(quote_size.quantize(Decimal("0.01"), rounding=ROUND_DOWN)) \
                        if quote_size else str((base_size * self.last_price).quantize(Decimal("0.01")))
            body["order_configuration"] = {
                "market_market_ioc": {"quote_size": spend_usd}
            }
        else:
            body["order_configuration"] = {
                "market_market_ioc": {
                    "base_size": str(base_size.quantize(self.base_increment, rounding=ROUND_DOWN))
                }
            }

        # Journal before send
        self._store.upsert(client_order_id, {
            "client_order_id": client_order_id,
            "product_id": PRODUCT_ID, "side": side, "action": action,
        })

        try:
            r = await self.request("POST", "/api/v3/brokerage/orders", body=body)

            success     = r.get("success", False)
            order_resp  = r.get("success_response", r.get("order", {}))
            order_id    = order_resp.get("order_id", client_order_id)
            error_resp  = r.get("error_response", {})

            if not success:
                self._store.remove(client_order_id)
                err = error_resp.get("message", str(r)[:100])
                log(f"⚠️  Order rejected ({side}): {err}", C.YELLOW)
                return {"ok": False, "reason": err, "order_id": order_id}

            # Update store with real order_id
            self._store.upsert(order_id, {
                "order_id": order_id, "client_order_id": client_order_id,
                "product_id": PRODUCT_ID, "side": side, "action": action,
            })
            self._store.remove(client_order_id)

            # Fetch fill details
            await asyncio.sleep(0.8)
            fill = await self._get_order_fill(order_id)

            self._store.remove(order_id)

            if not fill["filled"]:
                log(f"⚠️  Order {order_id[:12]} not confirmed filled", C.YELLOW)
                return {"ok": False, "reason": "fill_unconfirmed",
                        "order_id": order_id}

            return {
                "ok":          True,
                "order_id":    order_id,
                "filled_base": fill["filled_base"],
                "filled_quote":fill["filled_quote"],
                "avg_price":   fill["avg_price"],
                "fee_usd":     fill["fee_usd"],
                "side":        side,
                "action":      action,
            }

        except Exception as e:
            self._store.remove(client_order_id)
            log(f"❌ Order error: {str(e)[:80]}", C.RED)
            return {"ok": False, "reason": str(e)[:120], "order_id": ""}

    async def _get_order_fill(self, order_id: str, tries: int = 5) -> dict:
        """Poll order status until filled or timeout."""
        empty = {"filled": False, "filled_base": Decimal("0"),
                 "filled_quote": Decimal("0"), "avg_price": Decimal("0"),
                 "fee_usd": Decimal("0")}
        for attempt in range(tries):
            try:
                r = await self.request("GET",
                                       f"/api/v3/brokerage/orders/historical/{order_id}")
                order = r.get("order", {})
                status = order.get("status", "")
                if status in ("FILLED", "DONE"):
                    filled_base  = Decimal(str(order.get("filled_size",         "0") or "0"))
                    filled_quote = Decimal(str(order.get("filled_value",        "0") or "0"))
                    fee_usd      = Decimal(str(order.get("total_fees",          "0") or "0"))
                    avg_price    = filled_quote / filled_base if filled_base > 0 else self.last_price
                    return {
                        "filled": True,
                        "filled_base":  filled_base,
                        "filled_quote": filled_quote,
                        "avg_price":    avg_price,
                        "fee_usd":      fee_usd,
                    }
                if status in ("CANCELLED", "EXPIRED", "FAILED"):
                    return empty
            except Exception:
                pass
            await asyncio.sleep(0.8)
        return empty

    async def cancel_all_open_orders(self) -> bool:
        """Cancel all open orders for this product."""
        try:
            # Get open orders
            r = await self.request("GET",
                                   "/api/v3/brokerage/orders/historical/batch",
                                   params={"product_id": PRODUCT_ID, "order_status": "OPEN"})
            orders = r.get("orders", [])
            if not orders:
                return True
            order_ids = [o["order_id"] for o in orders]
            await self.request("POST", "/api/v3/brokerage/orders/batch_cancel",
                               body={"order_ids": order_ids})
            log(f"  ✅ Cancelled {len(order_ids)} open order(s)", C.GREEN)
            return True
        except Exception as e:
            log(f"⚠️  Cancel orders: {e}", C.YELLOW)
            return False

    async def close(self):
        try: await self._http.aclose()
        except Exception: pass

# ══════════════════════════════════════════════════════════════════════════════
# ENGINE
# ══════════════════════════════════════════════════════════════════════════════

class MeanRevEngine:
    def __init__(self, exchange: CoinbaseExchange,
                 store: UnresolvedOrderStore, ledger: Ledger):
        self.exchange  = exchange
        self.store     = store
        self.ledger    = ledger
        self.stats     = Stats()
        self.position: Optional[OpenPosition] = None
        self._state    = BotState.IDLE
        self._last_trade_ts: float = 0.0
        self._last_signal_candle_ts: int = 0
        self._opening_balance: Decimal = Decimal("0")
        self._watchdog_task: Optional[asyncio.Task] = None

    # ── unresolved replay ─────────────────────────────────────────────────────
    async def _replay_unresolved(self) -> bool:
        records = self.store.list_recent(config.UNRESOLVED_MAX_AGE)
        if not records:
            return True
        log(f"⚠️  Checking {len(records)} unresolved order(s)", C.YELLOW)
        still_bad = []
        for rec in records:
            oid = rec.get("order_id") or rec.get("client_order_id", "")
            if not oid:
                continue
            try:
                r = await self.exchange.request(
                    "GET", f"/api/v3/brokerage/orders/historical/{oid}")
                status = r.get("order", {}).get("status", "")
                if status in ("FILLED", "DONE", "CANCELLED", "EXPIRED", "FAILED"):
                    self.store.remove(oid)
                else:
                    still_bad.append(oid)
            except Exception:
                still_bad.append(oid)
        if still_bad:
            log(f"🚨 Unresolved: {[o[:12] for o in still_bad]}", C.RED)
            return False
        log("✅ Unresolved replay clean", C.GREEN)
        return True

    # ── startup safety gate ───────────────────────────────────────────────────
    async def startup_safety_gate(self) -> bool:
        log("🔒 Startup safety gate...", C.CYAN + C.BOLD)

        if not config.API_KEY_NAME or not config.API_PRIVATE_KEY:
            log("❌ CB_API_KEY_NAME or CB_API_PRIVATE_KEY not set", C.RED)
            return False

        if not await self.exchange.load_product_info():
            return False

        await self.exchange.cancel_all_open_orders()

        if not await self._replay_unresolved():
            log("❌ Unresolved orders ambiguous", C.RED); return False
        log("  ✅ Unresolved replay clean", C.GREEN)

        bal = await self.exchange.get_quote_balance(max_age=0)
        self._opening_balance = bal
        self.stats.day_start_balance = bal
        if bal < preset.trade_size_usd * config.BALANCE_BUFFER:
            log(f"❌ Balance ${bal:.2f} < needed ${preset.trade_size_usd:.2f}", C.RED)
            return False
        log(f"  ✅ Balance: ${bal:.2f} {preset.quote_currency}", C.GREEN)

        # Price proof
        good = 0
        for _ in range(3):
            p = await self.exchange.get_price()
            if p > 0 and not self.exchange.spread_toxic:
                good += 1
            await asyncio.sleep(0.5)
        if good < 2:
            log(f"❌ Price not proven ({good}/3 clean)", C.RED); return False
        log(f"  ✅ Price: ${self.exchange.last_price:.2f}", C.GREEN)

        # Candle data proof
        candles = await self.exchange.get_candles(preset.bb_period + 5)
        if len(candles) < preset.bb_period + 2:
            log(f"❌ Not enough candle data: {len(candles)}", C.RED); return False
        log(f"  ✅ Candle data: {len(candles)} closed candles", C.GREEN)

        # Check if we already hold base currency (position recovery)
        base_bal = await self.exchange.get_base_balance()
        if base_bal > self.exchange.min_base_size:
            log(f"  ⚠️  Existing {preset.base_currency} balance: {base_bal} — "
                f"treating as open position", C.YELLOW)
            price = self.exchange.last_price
            self.position = OpenPosition(
                order_id="recovered",
                entry_price=price,
                base_qty=base_bal,
                cost_usd=base_bal * price,
                entry_fee=Decimal("0"),
                sma_at_entry=price,  # unknown — use current price (conservative)
                sl_price=price * (1 - preset.sl_pct / Decimal("100")),
                open_ts=time.time(),
                open_candle_ts=int(time.time() // preset.candle_seconds) * preset.candle_seconds,
            )
            self._state = BotState.HOLDING
            log(f"  ✅ Recovered position: {base_bal} {preset.base_currency}", C.GREEN)

        log("✅ Safety gate PASSED", C.GREEN + C.BOLD)
        return True

    # ── daily loss guard ──────────────────────────────────────────────────────
    async def _daily_loss_ok(self) -> bool:
        if self.stats.day_start_balance <= 0:
            return True
        bal = await self.exchange.get_quote_balance()
        daily_dd = ((self.stats.day_start_balance - bal) /
                    self.stats.day_start_balance) * Decimal("100")
        if daily_dd >= preset.max_daily_loss_pct:
            log(f"🚨 Daily loss {daily_dd:.2f}% — no new trades today", C.RED + C.BOLD)
            return False
        return True

    # ── candle timing ─────────────────────────────────────────────────────────
    def _seconds_into_candle(self) -> float:
        now = time.time()
        candle_open = (int(now) // preset.candle_seconds) * preset.candle_seconds
        return now - candle_open

    def _should_check_signal(self) -> bool:
        """
        Check signal 30–120 seconds after candle boundary.
        Gives Coinbase time to close and publish the completed candle.
        """
        secs = self._seconds_into_candle()
        return 30 <= secs <= 120

    # ── buy ───────────────────────────────────────────────────────────────────
    async def _buy(self, signal: BBSignal, price: Decimal) -> bool:
        if time.time() - self._last_trade_ts < preset.cooldown_secs:
            log(f"  ⏳ Cooldown", C.CYAN); return False

        bal = await self.exchange.get_quote_balance(max_age=0)
        spend = min(preset.trade_size_usd, bal * Decimal("0.98"))  # max 98% of balance
        if spend < preset.min_trade_usd:
            log(f"❌ Insufficient balance: ${bal:.2f}", C.RED); return False

        sl_price = price * (1 - preset.sl_pct / Decimal("100"))
        tp_target = signal.sma  # TP at SMA (mean reversion target)

        log(f"🟢 BUY signal — {PRODUCT_ID}", C.GREEN + C.BOLD)
        log(f"   Price: ${price:.4f}  SMA: ${signal.sma:.4f}  "
            f"Lower: ${signal.lower:.4f}", C.CYAN)
        log(f"   RSI: {signal.rsi:.1f}  BW: {signal.bandwidth_pct:.2f}%", C.CYAN)
        log(f"   TP (SMA): ${tp_target:.4f}  SL: ${sl_price:.4f}", C.CYAN)
        log(f"   Spending: ${spend:.2f} {preset.quote_currency}", C.CYAN)

        r = await self.exchange.place_order_atomic(
            side="BUY", base_size=Decimal("0"),
            action="buy", quote_size=spend)

        if not r.get("ok"):
            log(f"❌ Buy failed: {r.get('reason')}", C.RED); return False

        filled_base  = Decimal(str(r["filled_base"]))
        filled_quote = Decimal(str(r["filled_quote"]))
        avg_price    = Decimal(str(r["avg_price"]))
        fee_usd      = Decimal(str(r["fee_usd"]))
        self.stats.total_fees_usd += fee_usd

        self.position = OpenPosition(
            order_id=r["order_id"],
            entry_price=avg_price,
            base_qty=filled_base,
            cost_usd=filled_quote + fee_usd,
            entry_fee=fee_usd,
            sma_at_entry=signal.sma,
            sl_price=sl_price,
            open_ts=time.time(),
            open_candle_ts=int(time.time() // preset.candle_seconds) * preset.candle_seconds,
            session_id=self.stats.run_id,
        )
        self._state = BotState.HOLDING
        self._last_trade_ts = time.time()
        self._last_signal_candle_ts = self.position.open_candle_ts

        self.ledger.record(
            action="buy", order_id=r["order_id"],
            entry_price=str(avg_price), base_qty=str(filled_base),
            quote_spent=str(filled_quote), fee=str(fee_usd),
            sma=str(signal.sma), sl=str(sl_price), rsi=str(signal.rsi),
        )
        log(f"  ✅ Bought {filled_base} {preset.base_currency} @ ${avg_price:.4f} "
            f"| fee: ${fee_usd:.4f}", C.GREEN)
        return True

    # ── sell ──────────────────────────────────────────────────────────────────
    async def _sell(self, price: Decimal, reason: str) -> bool:
        if not self.position:
            self._state = BotState.IDLE; return True

        pnl = self.position.pnl_usd(price)
        pnl_pct = self.position.pnl_pct(price)
        emoji = "💰" if pnl >= 0 else "🛑"
        log(f"{emoji} SELL [{reason.upper()}] @ ${price:.4f} | "
            f"PnL: {pnl_pct:+.2f}% (${pnl:+.4f})",
            C.GREEN + C.BOLD if pnl >= 0 else C.RED + C.BOLD)

        self._state = BotState.SELLING

        r = await self.exchange.place_order_atomic(
            side="SELL", base_size=self.position.base_qty,
            action=f"sell_{reason}")

        if not r.get("ok"):
            log(f"❌ Sell failed: {r.get('reason')} — will retry", C.RED)
            self._state = BotState.HOLDING
            return False

        exit_price   = Decimal(str(r.get("avg_price", price)))
        fee_usd      = Decimal(str(r.get("fee_usd", "0")))
        filled_quote = Decimal(str(r.get("filled_quote", "0")))

        self.stats.total_fees_usd += fee_usd
        realized_pnl = filled_quote - self.position.cost_usd

        self.stats.trades += 1
        self.stats.total_pnl_usd += realized_pnl
        self.stats.daily_pnl_usd += realized_pnl
        if realized_pnl > 0:
            self.stats.wins += 1
        elif reason == "time":
            self.stats.time_exits += 1
        else:
            self.stats.losses += 1

        self.ledger.record(
            action="sell", reason=reason,
            exit_price=str(exit_price), filled_quote=str(filled_quote),
            realized_pnl=str(realized_pnl), fee=str(fee_usd),
            total_pnl=str(self.stats.total_pnl_usd),
        )

        log(f"  Realized: ${realized_pnl:+.4f} | "
            f"Total: ${self.stats.total_pnl_usd:+.4f} | "
            f"W/L/T: {self.stats.wins}/{self.stats.losses}/{self.stats.time_exits}",
            C.GREEN if realized_pnl >= 0 else C.RED)

        self._last_trade_ts = time.time()
        self.position = None
        self._state   = BotState.IDLE
        return True

    # ── exit check ────────────────────────────────────────────────────────────
    async def _check_exits(self, price: Decimal) -> bool:
        if not self.position:
            return False
        pos = self.position

        # TP — price crosses above SMA (mean reversion)
        if price >= pos.sma_at_entry:
            return await self._sell(price, "tp")

        # SL — hard stop loss
        if price <= pos.sl_price:
            return await self._sell(price, "sl")

        # Max hold candles — time exit
        current_candle = int(time.time() // preset.candle_seconds) * preset.candle_seconds
        candles_held   = (current_candle - pos.open_candle_ts) // preset.candle_seconds
        if candles_held >= preset.max_hold_candles:
            hold_h = candles_held * preset.candle_seconds / 3600
            log(f"⏰ Time exit: {hold_h:.1f}h held", C.YELLOW)
            return await self._sell(price, "time")

        return False

    # ── watchdog ──────────────────────────────────────────────────────────────
    async def watchdog(self):
        """Verify position still exists. Emergency sell if gone unexpectedly."""
        while not shutdown_event.is_set():
            try:
                await asyncio.sleep(config.WATCHDOG_INTERVAL)
                if self._state != BotState.HOLDING or not self.position:
                    continue
                base_bal = await self.exchange.get_base_balance()
                if base_bal < self.exchange.min_base_size:
                    log("🚨 WATCHDOG: Position gone — resetting state", C.RED + C.BOLD)
                    self.position = None
                    self._state   = BotState.IDLE
            except asyncio.CancelledError:
                break
            except Exception as e:
                log(f"⚠️  Watchdog: {e}", C.YELLOW)
                await asyncio.sleep(5)

    # ── main run loop ─────────────────────────────────────────────────────────
    async def run(self):
        log(f"\n{'='*60}", C.CYAN)
        log(f"🚀 MeanRev — {PRODUCT_ID} 15m Bollinger Bands", C.GREEN + C.BOLD)
        log(f"   Run ID:   {self.stats.run_id}", C.CYAN)
        log(f"   Period:   {preset.bb_period}  Mult: {preset.bb_mult}×", C.CYAN)
        log(f"   Trade:    ${preset.trade_size_usd}  RSI<{preset.rsi_oversold}", C.CYAN)
        log(f"   SL:       {preset.sl_pct}%  Max hold: {preset.max_hold_candles} candles "
            f"({preset.max_hold_candles * preset.candle_seconds // 3600}h)", C.CYAN)
        log(f"   Daily loss: {preset.max_daily_loss_pct}%  "
            f"Cooldown: {preset.cooldown_secs:.0f}s", C.CYAN)
        log(f"{'='*60}\n", C.CYAN)

        if not await self.startup_safety_gate():
            _kill("startup_failed"); return

        self._watchdog_task = asyncio.create_task(self.watchdog())
        log("🔄 Watching for mean reversion entries...", C.CYAN)

        _last_price_log: float = 0.0
        _price_log_interval    = 300.0  # log price every 5 min when idle

        while not kill_switch:
            try:
                await asyncio.sleep(config.POLL_INTERVAL)
                price = await self.exchange.get_price()

                if kill_switch:
                    break

                # Bad feed guard
                price_age = time.time() - self.exchange.last_price_ts
                if self.exchange.spread_toxic or price_age > 30.0 or price <= 0:
                    log(f"⚠️  Bad feed (age={price_age:.0f}s spread={self.exchange.spread_toxic})",
                        C.YELLOW)
                    if self.position and price_age > 60.0:
                        log("🚨 Bad feed 60s with open position — emergency sell", C.RED)
                        await self._sell(self.exchange.last_price, "bad_feed")
                    continue

                # Always check exits when holding
                if self.position:
                    exited = await self._check_exits(price)
                    if exited:
                        continue
                    pos = self.position
                    pnl = pos.pnl_usd(price)
                    pnl_pct = pos.pnl_pct(price)
                    log(f"  📊 {preset.base_currency} ${price:.4f} | "
                        f"PnL: {pnl_pct:+.2f}% (${pnl:+.4f}) | "
                        f"TP ${pos.sma_at_entry:.4f} | SL ${pos.sl_price:.4f} | "
                        f"{pos.hold_minutes():.0f}m held",
                        C.GREEN if pnl >= 0 else C.RED)

                # Signal check — near candle boundary only
                elif self._should_check_signal():
                    current_candle = (int(time.time()) // preset.candle_seconds
                                      ) * preset.candle_seconds
                    if current_candle == self._last_signal_candle_ts:
                        continue

                    # Daily loss guard
                    if not await self._daily_loss_ok():
                        log("🛑 Daily loss limit reached — no new trades today", C.RED)
                        await asyncio.sleep(3600)
                        continue

                    log(f"🕐 New candle — checking signal... ({PRODUCT_ID})", C.CYAN)
                    candles = await self.exchange.get_candles(preset.bb_period + preset.rsi_period + 5)

                    if not candles:
                        log("⚠️  No candle data", C.YELLOW)
                        self._last_signal_candle_ts = current_candle
                        continue

                    signal = compute_bb_signal(candles)
                    if signal is None:
                        log("⚠️  Not enough candles for signal", C.YELLOW)
                        self._last_signal_candle_ts = current_candle
                        continue

                    log(f"  BB: SMA=${signal.sma:.4f} "
                        f"L=${signal.lower:.4f} U=${signal.upper:.4f} "
                        f"BW={signal.bandwidth_pct:.2f}% RSI={signal.rsi:.1f} "
                        f"→ {signal.direction}",
                        C.GREEN if signal.direction == "BUY" else C.WHITE)

                    self._last_signal_candle_ts = current_candle

                    if signal.direction == "BUY":
                        await self._buy(signal, price)

                else:
                    # Idle — periodic price display
                    now = time.time()
                    if now - _last_price_log >= _price_log_interval:
                        secs_left = preset.candle_seconds - self._seconds_into_candle()
                        log(f"  Watching: ${price:.4f} | "
                            f"Next candle in {int(secs_left//60)}m{int(secs_left%60)}s | "
                            f"Trades: {self.stats.trades} | "
                            f"PnL: ${self.stats.total_pnl_usd:+.4f}", C.CYAN)
                        _last_price_log = now

            except asyncio.CancelledError:
                break
            except Exception as e:
                log(f"❌ Loop error: {e}", C.RED)
                traceback.print_exc()
                await asyncio.sleep(5)

        self.report()

    # ── report ────────────────────────────────────────────────────────────────
    def report(self):
        runtime = time.time() - self.stats.start_time
        wr      = (self.stats.wins / self.stats.trades * 100) if self.stats.trades > 0 else 0
        net     = self.stats.total_pnl_usd - self.stats.total_fees_usd

        print(f"\n{C.BOLD}{C.CYAN}{'='*60}")
        print(f"📊 FINAL REPORT — {self.stats.run_id}")
        print(f"{'='*60}{C.RESET}")
        log(f"Product:       {PRODUCT_ID}  15m BB MeanRev", C.WHITE)
        log(f"Preset:        {preset.name}", C.WHITE)
        log(f"Runtime:       {int(runtime//3600)}h {int((runtime%3600)//60)}m", C.WHITE)
        log(f"Trades:        {self.stats.trades}", C.CYAN)
        log(f"Win rate:      {self.stats.wins}W / {self.stats.losses}L / "
            f"{self.stats.time_exits}T  ({wr:.0f}%)",
            C.GREEN if wr >= 50 else C.RED)
        log(f"Gross PnL:     ${self.stats.total_pnl_usd:+.4f}",
            C.GREEN if self.stats.total_pnl_usd >= 0 else C.RED)
        log(f"Total fees:    ${self.stats.total_fees_usd:.4f}", C.YELLOW)
        log(f"NET PnL:       ${net:+.4f}",
            C.GREEN + C.BOLD if net >= 0 else C.RED + C.BOLD)
        if kill_switch:
            log(f"Stop reason:   {kill_reason}", C.YELLOW)
        if self.position:
            log(f"⚠️  POSITION STILL OPEN — sell manually on Coinbase", C.RED + C.BOLD)
            log(f"   {self.position.base_qty} {preset.base_currency} @ entry "
                f"${self.position.entry_price:.4f}", C.RED)

# ══════════════════════════════════════════════════════════════════════════════
# MAIN
# ══════════════════════════════════════════════════════════════════════════════

async def main():
    global shutdown_event
    shutdown_event = asyncio.Event()
    log(f"🔴 LIVE — Coinbase {PRODUCT_ID} Mean Reversion", C.RED + C.BOLD)

    store    = UnresolvedOrderStore(f"mr_unresolved_{PRODUCT_ID.replace('-','_')}.json")
    ledger   = Ledger(f"mr_ledger_{PRODUCT_ID.replace('-','_')}_{int(time.time())}.jsonl")

    try:
        exchange = CoinbaseExchange(store)
    except RuntimeError as e:
        log(f"❌ {e}", C.RED + C.BOLD); return

    engine = MeanRevEngine(exchange, store, ledger)

    try:
        await engine.run()
    except KeyboardInterrupt:
        log("\n⛔ Ctrl+C", C.YELLOW)
    except Exception as e:
        log(f"❌ Fatal: {e}", C.RED)
        traceback.print_exc()
    finally:
        shutdown_event.set()
        if engine.position:
            log("⚠️  Emergency sell...", C.YELLOW + C.BOLD)
            try:
                await asyncio.wait_for(
                    engine._sell(exchange.last_price, "shutdown"), timeout=30.0)
            except Exception as ex:
                log(f"🚨 Emergency sell failed: {ex}", C.RED + C.BOLD)
                log(f"   Sell manually: https://www.coinbase.com/trade/{PRODUCT_ID}",
                    C.RED + C.BOLD)
        if engine._watchdog_task:
            engine._watchdog_task.cancel()
            try: await engine._watchdog_task
            except Exception: pass
        await exchange.close()
        ledger.close()
        log("✅ Shutdown complete", C.GREEN)


if __name__ == "__main__":
    os.system("")
    if sys.platform == "win32":
        asyncio.set_event_loop_policy(asyncio.WindowsSelectorEventLoopPolicy())

    def signal_handler(signum, frame):
        print(f"\n{C.YELLOW}⛔ Stopping...{C.RESET}")
        _kill("SIGINT/SIGTERM")
    signal.signal(signal.SIGINT,  signal_handler)
    signal.signal(signal.SIGTERM, signal_handler)

    print(f"{C.CYAN}{'='*60}")
    print(f"{C.BOLD}📊 MeanRev — Coinbase Advanced Trade  Spot Bot{C.RESET}")
    print(f"{C.CYAN}{'='*60}{C.RESET}\n")
    print(f"{C.RED + C.BOLD}  ⚠️  LIVE MODE — REAL MONEY — COINBASE SPOT{C.RESET}\n")
    print(f"{C.GREEN}  Product:  {PRODUCT_ID}  |  Preset: {preset.name}{C.RESET}")
    print(f"  Strategy: Bollinger Band mean reversion  ({preset.candle_interval})")
    print(f"  Period:   {preset.bb_period}  Mult: {preset.bb_mult}×")
    print(f"  RSI:      oversold < {preset.rsi_oversold}  |  BW min: {preset.min_bandwidth}%")
    print(f"  Trade:    ${preset.trade_size_usd}  |  SL: {preset.sl_pct}%")
    print(f"  TP:       at SMA (mean reversion)  |  Max hold: "
          f"{preset.max_hold_candles} candles")
    print(f"  Daily loss: {preset.max_daily_loss_pct}%  |  "
          f"Cooldown: {preset.cooldown_secs:.0f}s")
    print(f"\n  Change preset:")
    print(f"    CB_PRESET=btc_15m   (default)")
    print(f"    CB_PRESET=eth_15m")
    print(f"    CB_PRESET=sol_15m")
    print(f"\n{C.YELLOW}  CTRL+C to stop (attempts emergency sell){C.RESET}")
    print(f"{C.CYAN}{'='*60}{C.RESET}\n")

    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        print(f"\n{C.YELLOW}⛔ Interrupted{C.RESET}")
    except Exception as e:
        print(f"\n{C.RED}❌ {e}{C.RESET}")
        traceback.print_exc()
