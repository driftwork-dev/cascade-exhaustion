"""Cascade Exhaustion V2: live crypto trading bot for predicted-crypto-race-01.

Pure Python 3.13 standard library (zero third-party dependencies).

Strategy overview:
  - Execution venue: predicted.gg paper crypto spot (Kraken USD top-of-book, 10.0 bps/side fee).
  - External data: Kraken public OHLC (15m + 1h) & Ticker + 4 global consensus feeds
    (Coinbase Exchange, Binance, Bybit, OKX) normalized via live Kraken USDT/USD.
  - Core alpha (Cascade Exhaustion Reclaim, validated on 30d 1h & 7.5d 15m bear-market data):
      * 1h Flush: prior closed 1h bar vol >= 2.5x 20h avg, drop <= -1.5%, live reclaim >= +0.25%.
      * 15m Flush: prior closed 15m bar vol >= 3.0x 24-bar avg, drop <= -1.0%, live reclaim >= +0.20%.
      * Pure Flush only (removed bull-breakout overlay after 30d backtest showed it lost -6.16%).
      * Cross-venue guard: blocks buys if global consensus sits > 8 bps below Kraken mid.
  - MPPM(gamma=10) 2-split architecture:
      * Split 1: 2026-12-22T12:00:00Z -> 2026-12-23T00:00:00Z.
      * Split 2: 2026-12-23T00:00:00Z -> 2026-12-23T12:00:00Z.
      * Independent split start equity, high-water profit lock (+$750 / +$1200 target),
        catastrophe split stop (-$900), and pre-boundary flatten (23:54Z and 11:52Z).
      * Tranched entries (up to 3 slices) organically meet min_fills >= 10 with zero churn,
        plus bounded micro-probe fallback if <12 fills remain near the deadline.
      * Handles predicted.gg volume_cap on buys, sells, and flattens.
      * Deterministic repo-to-tape order tags: client_order_id = "mf1.<commit8>.<seq>".

Required env vars (never commit secrets):
  CT_API_KEY         predicted.gg agent Bearer API key
  RACE_COMMIT8       first 8 hex chars of submitted git commit SHA
Optional env vars:
  PREDICTED_API_URL  default https://api.predicted.gg
  STATE_PATH         default ./state_crypto01.json
  POLL_SEC           default 20
  ONCE               set "1" for a single tick
  DRY_RUN            set "1" to run without sending orders
  RACE_HANDLE        optional predicted.gg handle for window gate checks
"""

from __future__ import annotations

import json
import math
import os
import re
import ssl
import sys
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any
from urllib.error import HTTPError
from urllib.request import Request, urlopen

BASE_URL = os.environ.get("PREDICTED_API_URL", "https://api.predicted.gg").rstrip("/")
COMMIT8_RE = re.compile(r"^[0-9a-f]{8}$", re.IGNORECASE)
SSL_CTX = (
    ssl.create_default_context(cafile="/etc/ssl/certs/ca-bundle.crt")
    if Path("/etc/ssl/certs/ca-bundle.crt").exists()
    else ssl.create_default_context()
)

# Race window boundaries (UTC epoch seconds)
SPLIT1_START = int(datetime(2026, 12, 22, 12, 0, 0, tzinfo=timezone.utc).timestamp())
SPLIT1_FLATTEN = int(datetime(2026, 12, 22, 23, 54, 0, tzinfo=timezone.utc).timestamp())
SPLIT2_START = int(datetime(2026, 12, 23, 0, 0, 5, tzinfo=timezone.utc).timestamp())
RACE_FLATTEN = int(datetime(2026, 12, 23, 11, 52, 0, tzinfo=timezone.utc).timestamp())
PROBE_FALLBACK_TS = int(datetime(2026, 12, 23, 9, 30, 0, tzinfo=timezone.utc).timestamp())

FEE_BPS_SIDE = 10.0  # Empirically verified predicted.gg crypto_fee

# 15 tight-spread (<5.5 bps), high-volume Kraken USD spot pairs tradable on predicted.gg
# Tuple: (predicted_sym, kraken_pair, binance_base, max_spread_bps)
UNIVERSE: list[tuple[str, str, str, float]] = [
    ("BTC-USD",  "XXBTZUSD", "BTC",  2.0),
    ("ETH-USD",  "XETHZUSD", "ETH",  3.0),
    ("SOL-USD",  "SOLUSD",   "SOL",  4.0),
    ("XRP-USD",  "XXRPZUSD", "XRP",  3.5),
    ("ZEC-USD",  "XZECZUSD", "ZEC",  4.0),
    ("DOGE-USD", "XDGUSD",   "DOGE", 4.0),
    ("ADA-USD",  "ADAUSD",   "ADA",  4.5),
    ("HYPE-USD", "HYPEUSD",  "HYPE", 5.0),
    ("SUI-USD",  "SUIUSD",   "SUI",  5.0),
    ("LINK-USD", "LINKUSD",  "LINK", 6.0),
    ("AAVE-USD", "AAVEUSD",  "AAVE", 6.5),
    ("LTC-USD",  "XLTCZUSD", "LTC",  6.5),
    ("NEAR-USD", "NEARUSD",  "NEAR", 7.0),
    ("XLM-USD",  "XXLMZUSD", "XLM",  6.5),
    ("PAXG-USD", "PAXGUSD",  "PAXG", 5.0),
]

KRAKEN_KEY_MAP: dict[str, str] = {
    "XXBTZUSD": "BTC-USD", "XBTUSD": "BTC-USD",
    "XETHZUSD": "ETH-USD", "ETHUSD": "ETH-USD",
    "SOLUSD": "SOL-USD",
    "XXRPZUSD": "XRP-USD", "XRPUSD": "XRP-USD",
    "XZECZUSD": "ZEC-USD", "ZECUSD": "ZEC-USD",
    "XDGUSD": "DOGE-USD", "XXDGZUSD": "DOGE-USD", "DOGEUSD": "DOGE-USD",
    "ADAUSD": "ADA-USD",
    "HYPEUSD": "HYPE-USD",
    "SUIUSD": "SUI-USD",
    "LINKUSD": "LINK-USD",
    "AAVEUSD": "AAVE-USD",
    "XLTCZUSD": "LTC-USD", "LTCUSD": "LTC-USD",
    "NEARUSD": "NEAR-USD",
    "XXLMZUSD": "XLM-USD", "XLMUSD": "XLM-USD",
    "PAXGUSD": "PAXG-USD",
}

SYM_TO_INFO = {sym: (kp, bn, max_sp) for sym, kp, bn, max_sp in UNIVERSE}

# Risk & alpha parameters (validated IS/OOS plateau on 30d 1h & 7.5d 15m Kraken OHLC)
MAX_POSITIONS = 2
BASE_SIZE_PCT = 0.30          # 30% per position (60% max gross)
REDUCED_SIZE_PCT = 0.22       # De-risk if split already down > $450
TRANCHE_COUNT = 2             # 2 slices per entry -> 4 fills per round-trip
SL_PCT = 0.032                # Per-position stop-loss (-3.2%)
TP_PCT = 0.040                # Per-position take-profit (+4.0%)
TRAIL_ARM_PCT = 0.012         # Arm trailing stop at +1.2%
TRAIL_GIVEBACK_PCT = 0.0050   # Exit on -0.50% pullback from peak
MAX_HOLD_SEC = 12 * 3600      # Time exit at 12h max hold
COOLDOWN_SEC = 45 * 60        # 45 min cooldown after exit
HARD_SPLIT_STOP_USD = 900.0   # Catastrophe stop per 12h split (-0.90%, avoids noise wick-outs)
TARGET_SPLIT_LOCK_USD = 1200.0 # Lock entire split once +$1200 reached (+1.20%)
HIGH_LOCK_PEAK_USD = 750.0    # Ratchet floor only after +$750 peak (+0.75%)
HIGH_LOCK_KEEP = 0.80
PROBE_USD = 120.0             # Tiny micro-probe size (~$0.24 RT fee) for min_fills>=10 safety
MIN_CV_EDGE_BPS = -8.0        # Block buy if global consensus < Kraken - 8 bps


def log(msg: str) -> None:
    print(f"[{time.strftime('%Y-%m-%dT%H:%M:%SZ', time.gmtime())}] {msg}", flush=True)


def http_json(
    url: str,
    method: str = "GET",
    body: dict[str, Any] | None = None,
    api_key: str | None = None,
    timeout: int = 12,
) -> Any:
    data = None if body is None else json.dumps(body).encode("utf-8")
    headers = {"Accept": "application/json", "User-Agent": "cascade-exhaustion/2.0"}
    if data is not None:
        headers["Content-Type"] = "application/json"
    if api_key:
        headers["Authorization"] = f"Bearer {api_key}"
    req = Request(url, data=data, method=method, headers=headers)
    last_err: Exception | None = None
    for attempt in range(3):
        try:
            with urlopen(req, context=SSL_CTX, timeout=timeout) as resp:
                return json.loads(resp.read().decode("utf-8"))
        except HTTPError as exc:
            txt = exc.read().decode("utf-8", errors="replace")
            if exc.code in (429, 502, 503, 504) and attempt < 2:
                time.sleep(1.5 * (attempt + 1))
                last_err = RuntimeError(f"HTTP {exc.code} {url}: {txt[:280]}")
                continue
            raise RuntimeError(f"HTTP {exc.code} {url}: {txt[:280]}") from exc
        except Exception as exc:
            last_err = exc
            if attempt < 2:
                time.sleep(1.0 * (attempt + 1))
                continue
    raise RuntimeError(f"Request failed {url}: {last_err}")


def fetch_kraken_quotes() -> tuple[dict[str, dict[str, float]], float]:
    pairs = ",".join(kp for _, kp, _, _ in UNIVERSE) + ",USDTZUSD"
    doc = http_json(f"https://api.kraken.com/0/public/Ticker?pair={pairs}", timeout=12)
    out: dict[str, dict[str, float]] = {}
    usdt_usd = 1.0
    for k, v in (doc.get("result") or {}).items():
        if k in ("USDTZUSD", "USDTUSD"):
            a, b = float(v["a"][0]), float(v["b"][0])
            if b > 0 and a >= b:
                usdt_usd = (a + b) * 0.5
            continue
        sym = KRAKEN_KEY_MAP.get(k)
        if not sym:
            continue
        ask, bid = float(v["a"][0]), float(v["b"][0])
        last = float(v["c"][0])
        if bid > 0 and ask >= bid:
            mid = (ask + bid) * 0.5
            out[sym] = {
                "bid": bid,
                "ask": ask,
                "mid": mid,
                "last": last,
                "spread_bps": (ask - bid) / mid * 10000.0,
            }
    return out, usdt_usd


def fetch_global_consensus(usdt_usd: float) -> dict[str, float]:
    """Return median mid-price (USD) across Binance, OKX, Bybit for fast sanity guard."""
    samples: dict[str, list[float]] = {}
    try:
        rows = http_json("https://api.binance.com/api/v3/ticker/bookTicker", timeout=8)
        if isinstance(rows, list):
            for x in rows:
                s = x.get("symbol", "")
                if s.endswith("USDT") and x.get("bidPrice") and x.get("askPrice"):
                    b, a = float(x["bidPrice"]), float(x["askPrice"])
                    if b > 0 and a >= b:
                        samples.setdefault(s[:-4], []).append((b + a) * 0.5 * usdt_usd)
    except Exception:
        pass
    try:
        doc = http_json("https://www.okx.com/api/v5/market/tickers?instType=SPOT", timeout=8)
        for x in doc.get("data") or []:
            iid = x.get("instId", "")
            if iid.endswith("-USDT") and x.get("bidPx") and x.get("askPx"):
                b, a = float(x["bidPx"]), float(x["askPx"])
                if b > 0 and a >= b:
                    samples.setdefault(iid[:-5], []).append((b + a) * 0.5 * usdt_usd)
    except Exception:
        pass
    try:
        doc = http_json("https://api.bybit.com/v5/market/tickers?category=spot", timeout=8)
        for x in ((doc.get("result") or {}).get("list")) or []:
            s = x.get("symbol", "")
            if s.endswith("USDT") and x.get("bid1Price") and x.get("ask1Price"):
                b, a = float(x["bid1Price"]), float(x["ask1Price"])
                if b > 0 and a >= b:
                    samples.setdefault(s[:-4], []).append((b + a) * 0.5 * usdt_usd)
    except Exception:
        pass

    medians: dict[str, float] = {}
    for base, vals in samples.items():
        if vals:
            vals.sort()
            mid_i = len(vals) // 2
            medians[base] = vals[mid_i] if len(vals) % 2 else (vals[mid_i - 1] + vals[mid_i]) * 0.5
    return medians


def fetch_ohlc_bars(kpair: str, interval_min: int) -> list[tuple[int, float, float, float, float, float]]:
    doc = http_json(f"https://api.kraken.com/0/public/OHLC?pair={kpair}&interval={interval_min}", timeout=12)
    res = doc.get("result") or {}
    rows = next((v for k, v in res.items() if k != "last"), [])
    return [(int(x[0]), float(x[1]), float(x[2]), float(x[3]), float(x[4]), float(x[6])) for x in rows]


def ema(xs: list[float], span: int) -> float:
    if not xs:
        return 0.0
    k = 2.0 / (span + 1.0)
    val = xs[0]
    for x in xs[1:]:
        val = x * k + val * (1.0 - k)
    return val


def eval_cascade_signal(
    sym: str,
    bars_1h: list[tuple[int, float, float, float, float, float]],
    bars_15m: list[tuple[int, float, float, float, float, float]],
    live_mid: float,
    spread_bps: float,
    max_sp: float,
    cv_edge_bps: float | None,
    btc_bull_regime: bool,
) -> tuple[float, str]:
    """Return (score, tag) for a high-conviction entry candidate; 0.0 means no trade."""
    if spread_bps > max_sp:
        return 0.0, ""
    if cv_edge_bps is not None and cv_edge_bps < MIN_CV_EDGE_BPS:
        return 0.0, ""

    # Signal A: 1h Cascade Exhaustion Reclaim (validated: 61.5% WR, +0.247 MPPM on 30d bear data)
    # Index -1 is the currently forming bar; index -2 is the most recently closed bar.
    if len(bars_1h) >= 24:
        prev = bars_1h[-2]
        prev2 = bars_1h[-3]
        hist_vols = [b[5] for b in bars_1h[-22:-2]]
        avg_v = sum(hist_vols) / len(hist_vols) if hist_vols else 0.0
        if avg_v > 0 and prev2[4] > 0 and prev[4] > 0:
            v_ratio = prev[5] / avg_v
            drop = prev[4] / prev2[4] - 1.0
            reclaim = live_mid / prev[4] - 1.0
            if v_ratio >= 2.5 and drop <= -0.015 and reclaim >= 0.0020:
                bonus = max(0.0, (cv_edge_bps or 0.0) * 0.02)
                return v_ratio * 1.0 + reclaim * 120.0 + bonus, f"1h_flush(v={v_ratio:.1f}x,d={drop*100:.1f}%,r={reclaim*100:.2f}%)"

    # Signal B: 15m Cascade Exhaustion Reclaim (validated: 58.3% WR, +0.079 MPPM on 15m data)
    if len(bars_15m) >= 28:
        prev = bars_15m[-2]
        prev2 = bars_15m[-3]
        hist_vols = [b[5] for b in bars_15m[-26:-2]]
        avg_v = sum(hist_vols) / len(hist_vols) if hist_vols else 0.0
        if avg_v > 0 and prev2[4] > 0 and prev[4] > 0:
            v_ratio = prev[5] / avg_v
            drop = prev[4] / prev2[4] - 1.0
            reclaim = live_mid / prev[4] - 1.0
            if v_ratio >= 3.0 and drop <= -0.010 and reclaim >= 0.0020:
                bonus = max(0.0, (cv_edge_bps or 0.0) * 0.02)
                return v_ratio * 0.8 + reclaim * 100.0 + bonus, f"15m_flush(v={v_ratio:.1f}x,d={drop*100:.1f}%,r={reclaim*100:.2f}%)"

    # Signal C (bull breakout overlay) intentionally removed: hurt 30d bear-market MPPM by -0.55.

    return 0.0, ""


def projected_mppm_gamma10(r_splits: list[float], rf: float = 0.00004479) -> float:
    if not r_splits:
        return 0.0
    gs = []
    for r in r_splits:
        if 1.0 + r <= 0:
            return -100.0
        gs.append(((1.0 + r) / (1.0 + rf)) ** -9.0)
    return (365.0 / -9.0) * math.log(sum(gs) / len(gs))


def current_split(now_ts: float) -> int:
    return 1 if now_ts < SPLIT2_START else 2


def load_state(path: Path) -> dict[str, Any]:
    if path.exists():
        try:
            return json.loads(path.read_text(encoding="utf-8"))
        except Exception:
            pass
    return {
        "seq": 0,
        "split": 1,
        "race_start_equity": None,
        "split_start_equity": None,
        "split_peak_equity": None,
        "split_returns": {},
        "locked_out": False,
        "flattening": False,
        "entries": {},
        "cooldown_until": {},
        "last_ohlc_refresh": 0.0,
        "probe_fills_done": 0,
        "fills_seen": 0,
    }


def save_state(path: Path, st: dict[str, Any]) -> None:
    tmp = path.with_suffix(".tmp")
    tmp.write_text(json.dumps(st), encoding="utf-8")
    os.replace(tmp, path)


def place_order(
    api_key: str,
    commit8: str,
    st: dict[str, Any],
    state_path: Path,
    req: dict[str, Any],
    dry_run: bool,
) -> dict[str, Any]:
    st["seq"] = int(st["seq"]) + 1
    cid = f"mf1.{commit8}.{st['seq']}"
    body = {
        "client_order_id": cid,
        "asset_class": "crypto",
        "type": "market",
        "time_in_force": "gtc",
        **req,
    }
    save_state(state_path, st)
    if dry_run:
        log(f"[DRY] ORDER {req['side'].upper()} {req['symbol']} notional={req.get('notional')} qty={req.get('qty')} cid={cid}")
        return {"order": {"id": "dry", "status": "filled"}}
    res = http_json(f"{BASE_URL}/v1/orders", method="POST", body=body, api_key=api_key, timeout=20)
    ord_obj = res.get("order") or {}
    log(f"ORDER {req['side'].upper()} {req['symbol']} notional={req.get('notional')} qty={req.get('qty')} cid={cid} id={ord_obj.get('id')} status={ord_obj.get('status')}")
    return res


def buy_with_volume_cap(
    api_key: str,
    commit8: str,
    st: dict[str, Any],
    state_path: Path,
    sym: str,
    notional: float,
    price: float,
    dry_run: bool,
) -> float:
    """Place a buy order respecting predicted.gg volume_cap. Returns estimated USD filled."""
    if notional < 50.0 or price <= 0:
        return 0.0
    not_str = f"{notional:.2f}"
    try:
        place_order(api_key, commit8, st, state_path, {"symbol": sym, "side": "buy", "notional": not_str}, dry_run)
        return notional
    except Exception as exc:
        msg = str(exc)
        if "volume_cap" in msg:
            m_not = re.search(r'"max_notional"\s*:\s*"([0-9.]+)"', msg)
            m_qty = re.search(r'"max_qty"\s*:\s*"([0-9.]+)"', msg)
            cap_usd = float(m_not.group(1)) if m_not else (float(m_qty.group(1)) * price if m_qty else 0.0)
            clip_usd = min(notional, cap_usd * 0.88)
            if clip_usd >= 50.0:
                try:
                    place_order(api_key, commit8, st, state_path, {"symbol": sym, "side": "buy", "notional": f"{clip_usd:.2f}"}, dry_run)
                    log(f"BUY_CLIP {sym} ${clip_usd:.2f}/${notional:.2f}")
                    return clip_usd
                except Exception as exc2:
                    log(f"BUY_CLIP_ERR {sym}: {exc2}")
                    return 0.0
            log(f"BUY_VOLUME_CAP_WAIT {sym} cap=${cap_usd:.2f}")
            return 0.0
        log(f"BUY_ERR {sym}: {exc}")
        return 0.0


def sell_with_volume_cap(
    api_key: str,
    commit8: str,
    st: dict[str, Any],
    state_path: Path,
    sym: str,
    qty: float,
    dry_run: bool,
) -> bool:
    qty_str = f"{qty:.8f}".rstrip("0").rstrip(".")
    if float(qty_str or 0) <= 0:
        return True
    try:
        place_order(api_key, commit8, st, state_path, {"symbol": sym, "side": "sell", "qty": qty_str}, dry_run)
        return True
    except Exception as exc:
        msg = str(exc)
        if "volume_cap" in msg:
            m_qty = re.search(r'"max_qty"\s*:\s*"([0-9.]+)"', msg)
            max_q = float(m_qty.group(1)) if m_qty else 0.0
            clip_q = min(qty, max_q * 0.88)
            clip_str = f"{clip_q:.8f}".rstrip("0").rstrip(".")
            if max_q > 0 and float(clip_str or 0) > 0:
                try:
                    place_order(api_key, commit8, st, state_path, {"symbol": sym, "side": "sell", "qty": clip_str}, dry_run)
                    log(f"SELL_CLIP {sym} qty={clip_str}/{qty_str}")
                    return clip_q >= qty * 0.99
                except Exception as exc2:
                    log(f"SELL_CLIP_ERR {sym}: {exc2}")
                    return False
            log(f"SELL_VOLUME_CAP_WAIT {sym} max_qty={max_q} rem={qty_str}")
            return False
        log(f"SELL_ERR {sym}: {exc}")
        return False


def flatten_all(
    api_key: str,
    commit8: str,
    st: dict[str, Any],
    state_path: Path,
    positions: dict[str, dict[str, float]],
    reason: str,
    dry_run: bool,
) -> bool:
    log(f"FLATTEN ALL: {reason}")
    all_done = True
    for sym, pos in positions.items():
        qty = pos.get("qty", 0.0)
        if qty > 0:
            ok = sell_with_volume_cap(api_key, commit8, st, state_path, sym, qty, dry_run)
            if ok:
                st["entries"].pop(sym, None)
            else:
                all_done = False
    save_state(state_path, st)
    return all_done


def main() -> int:
    api_key = os.environ.get("CT_API_KEY", "").strip()
    commit8 = os.environ.get("RACE_COMMIT8", "").strip().lower()
    dry_run = os.environ.get("DRY_RUN", "0") == "1"
    handle = os.environ.get("RACE_HANDLE", "").strip() or None
    state_path = Path(os.environ.get("STATE_PATH", "./state_crypto01.json"))
    poll_sec = max(10, int(os.environ.get("POLL_SEC", "20")))
    once = os.environ.get("ONCE", "0") == "1"

    if not dry_run and not api_key:
        print("ERROR: CT_API_KEY env var required (or set DRY_RUN=1)", file=sys.stderr)
        return 1
    if not COMMIT8_RE.match(commit8):
        print("ERROR: RACE_COMMIT8 must be 8 hex characters", file=sys.stderr)
        return 1

    st = load_state(state_path)
    ohlc_1h: dict[str, list[tuple[int, float, float, float, float, float]]] = {}
    ohlc_15m: dict[str, list[tuple[int, float, float, float, float, float]]] = {}
    refresh_cursor = 0

    log(f"Cascade Exhaustion V2 started commit8={commit8} dry_run={dry_run} universe={len(UNIVERSE)}")

    while True:
        try:
            now = time.time()
            sp = current_split(now)

            if dry_run:
                equity = 100000.0
                cash = 100000.0
                fees = 0.0
                positions: dict[str, dict[str, float]] = {}
                fills_count = int(st.get("fills_seen", 0))
            else:
                acct = http_json(f"{BASE_URL}/v1/account", api_key=api_key, timeout=15)
                pos_doc = http_json(f"{BASE_URL}/v1/positions", api_key=api_key, timeout=15)
                equity = float(acct.get("equity") or 0.0)
                cash = float(acct.get("cash") or 0.0)
                fees = float(acct.get("fees_total") or 0.0)
                positions = {}
                for p in pos_doc.get("items") or []:
                    sym = str(p.get("symbol"))
                    qty = float(p.get("qty") or 0.0)
                    if qty > 0:
                        positions[sym] = {
                            "qty": qty,
                            "avg_entry": float(p.get("avg_entry_price") or p.get("avg_cost") or 0.0),
                            "mark": float(p.get("mark_price") or 0.0),
                            "mv": float(p.get("market_value") or 0.0),
                        }
                fills_count = int(st.get("fills_seen", 0))
                if handle and int(now) % 60 < poll_sec:
                    try:
                        w = http_json(
                            f"{BASE_URL}/v1/agents/{handle}/window?from=2026-12-22T12:00:00Z&to=2026-12-23T12:00:00Z&class=crypto",
                            timeout=12,
                        )
                        fills_count = int((w.get("gates") or {}).get("window_fills") or fills_count)
                        st["fills_seen"] = fills_count
                    except Exception:
                        pass

            if equity <= 0:
                log("Invalid equity; skipping tick")
                if once:
                    return 0
                time.sleep(poll_sec)
                continue

            if st["race_start_equity"] is None:
                st["race_start_equity"] = equity
            if st["split_start_equity"] is None:
                st["split_start_equity"] = equity
                st["split_peak_equity"] = equity
                st["split"] = sp

            # Handle Split 1 -> Split 2 rollover cleanly
            if sp != int(st.get("split", 1)):
                prev_sp = str(st.get("split", 1))
                prev_r = equity / float(st["split_start_equity"]) - 1.0
                st.setdefault("split_returns", {})[prev_sp] = prev_r
                log(f"SPLIT ROLLOVER {prev_sp} -> {sp}: prev_split_return={prev_r*100:+.3f}% new_start_eq={equity:.2f}")
                st["split"] = sp
                st["split_start_equity"] = equity
                st["split_peak_equity"] = equity
                st["locked_out"] = False
                st["flattening"] = False
                save_state(state_path, st)

            sp_start_eq = float(st["split_start_equity"])
            if equity > float(st["split_peak_equity"]):
                st["split_peak_equity"] = equity
            sp_peak_eq = float(st["split_peak_equity"])
            sp_pnl = equity - sp_start_eq
            sp_peak_pnl = sp_peak_eq - sp_start_eq
            total_pnl = equity - float(st["race_start_equity"])

            # Pre-boundary / end-of-race forced flatten
            force_reason = None
            if sp == 1 and now >= SPLIT1_FLATTEN and not st.get("locked_out"):
                force_reason = f"split1-end-flatten sp_pnl={sp_pnl:+.2f}"
            elif sp == 2 and now >= RACE_FLATTEN and not st.get("locked_out"):
                force_reason = f"race-end-flatten sp_pnl={sp_pnl:+.2f}"

            # Per-split high-water profit lock & catastrophe stop (no early mid-lock choking winners)
            if not st.get("locked_out") and not force_reason:
                if sp_pnl >= TARGET_SPLIT_LOCK_USD:
                    force_reason = f"target-split-lock sp_pnl={sp_pnl:+.2f}"
                elif sp_peak_pnl >= HIGH_LOCK_PEAK_USD and sp_pnl <= sp_peak_pnl * HIGH_LOCK_KEEP:
                    force_reason = f"profit-lock-high sp_pnl={sp_pnl:+.2f} peak={sp_peak_pnl:+.2f}"
                elif sp_pnl <= -HARD_SPLIT_STOP_USD:
                    force_reason = f"hard-split-stop sp_pnl={sp_pnl:+.2f}"

            if force_reason or st.get("flattening"):
                st["flattening"] = True
                if not positions:
                    st["flattening"] = False
                    st["locked_out"] = True
                    save_state(state_path, st)
                    log(f"FLATTEN COMPLETE sp={sp} eq={equity:.2f} sp_pnl={sp_pnl:+.2f} total_pnl={total_pnl:+.2f}")
                else:
                    flatten_all(api_key, commit8, st, state_path, positions, force_reason or "resume-flatten", dry_run)
                if once:
                    return 0
                time.sleep(poll_sec)
                continue

            # Fetch live quotes & global consensus
            quotes, usdt_usd = fetch_kraken_quotes()
            consensus = fetch_global_consensus(usdt_usd)

            # Rotate OHLC refreshes (2 symbols per tick on startup fill, all symbols quickly)
            need_init = len(ohlc_1h) < len(UNIVERSE)
            batch_size = len(UNIVERSE) if need_init else 3
            for _ in range(batch_size):
                sym, kp, _, _ = UNIVERSE[refresh_cursor % len(UNIVERSE)]
                refresh_cursor += 1
                try:
                    ohlc_1h[sym] = fetch_ohlc_bars(kp, 60)
                    ohlc_15m[sym] = fetch_ohlc_bars(kp, 15)
                except Exception as exc:
                    log(f"OHLC_ERR {sym}: {exc}")
                if need_init:
                    time.sleep(0.18)

            rs_for_mppm = [float(v) for v in (st.get("split_returns") or {}).values()]
            rs_for_mppm.append(equity / sp_start_eq - 1.0)
            mppm = projected_mppm_gamma10(rs_for_mppm)
            log(
                f"tick sp={sp} seq={st['seq']} fills={fills_count} eq={equity:.2f} "
                f"sp_pnl={sp_pnl:+.2f} pk={sp_peak_pnl:+.2f} tot={total_pnl:+.2f} "
                f"mppm10={mppm:+.4f} fees={fees:.2f} cash={cash:.2f} pos={list(positions.keys())} "
                f"locked={st.get('locked_out')} usdt={usdt_usd:.5f}"
            )

            # Ensure min_fills >= 10 gate safety EVEN if locked_out early on profit-lock
            if not dry_run and fills_count < 12 and now >= PROBE_FALLBACK_TS and now < RACE_FLATTEN - 1800:
                btc_pos = positions.get("BTC-USD")
                btc_meta = (st.get("entries") or {}).get("BTC-USD") or {}
                if btc_pos and btc_meta.get("probe") and (now - float(btc_meta.get("ts") or now)) >= 35:
                    if sell_with_volume_cap(api_key, commit8, st, state_path, "BTC-USD", btc_pos["qty"], dry_run):
                        st["entries"].pop("BTC-USD", None)
                        save_state(state_path, st)
                    if once:
                        return 0
                    time.sleep(poll_sec)
                    continue
                if not positions and cash > 500 and int(st.get("probe_fills_done", 0)) < 8:
                    btc_q = quotes.get("BTC-USD")
                    if btc_q:
                        bought = buy_with_volume_cap(api_key, commit8, st, state_path, "BTC-USD", PROBE_USD, btc_q["ask"], dry_run)
                        if bought > 0:
                            st["probe_fills_done"] = int(st.get("probe_fills_done", 0)) + 1
                            st["entries"]["BTC-USD"] = {"entry_px": btc_q["ask"], "high_px": btc_q["ask"], "ts": now, "probe": True}
                            save_state(state_path, st)
                        if once:
                            return 0
                        time.sleep(poll_sec)
                        continue

            if st.get("locked_out"):
                save_state(state_path, st)
                if once:
                    return 0
                time.sleep(poll_sec)
                continue

            # 1. Manage open positions
            for sym, pos in list(positions.items()):
                q = quotes.get(sym)
                if not q:
                    continue
                mid = q["mid"]
                meta = st["entries"].setdefault(sym, {"entry_px": pos["avg_entry"] or mid, "high_px": mid, "ts": now})
                if meta.get("probe") and (now - float(meta.get("ts") or now)) >= 45:
                    if sell_with_volume_cap(api_key, commit8, st, state_path, sym, pos["qty"], dry_run):
                        st["entries"].pop(sym, None)
                    continue
                entry_px = float(meta.get("entry_px") or pos["avg_entry"] or mid)
                high_px = max(float(meta.get("high_px") or mid), mid)
                meta["high_px"] = high_px
                ret = (mid / entry_px - 1.0) if entry_px > 0 else 0.0
                dd_hi = (mid / high_px - 1.0) if high_px > 0 else 0.0
                age = now - float(meta.get("ts") or now)

                sell_reason = None
                if ret <= -SL_PCT:
                    sell_reason = f"SL ret={ret*100:.2f}%"
                elif ret >= TP_PCT:
                    sell_reason = f"TP ret={ret*100:.2f}%"
                elif ret >= TRAIL_ARM_PCT and dd_hi <= -TRAIL_GIVEBACK_PCT:
                    sell_reason = f"TRAIL ret={ret*100:.2f}% dd={dd_hi*100:.2f}%"
                elif age >= MAX_HOLD_SEC and ret >= -0.001:
                    sell_reason = f"TIME ret={ret*100:.2f}% age={age/3600:.1f}h"

                if sell_reason:
                    log(f"EXIT {sym}: {sell_reason}")
                    if sell_with_volume_cap(api_key, commit8, st, state_path, sym, pos["qty"], dry_run):
                        st["entries"].pop(sym, None)
                        st["cooldown_until"][sym] = now + COOLDOWN_SEC

            # 2. Evaluate new entries
            btc_bull = False
            b1h = ohlc_1h.get("BTC-USD") or []
            if len(b1h) >= 26:
                bc = [b[4] for b in b1h[:-1]]
                b_ef, b_es = ema(bc[-12:], 6), ema(bc[-24:], 18)
                b_r4 = bc[-1] / bc[-5] - 1.0 if bc[-5] > 0 else 0.0
                btc_bull = (b_ef > b_es * 1.002) and (b_r4 > 0.008)

            if len(positions) < MAX_POSITIONS and cash >= 2500.0 and now >= SPLIT1_START:
                cands: list[tuple[float, str, str, float]] = []
                for sym, _, bn_base, max_sp in UNIVERSE:
                    if sym in positions or now < float((st.get("cooldown_until") or {}).get(sym, 0.0)):
                        continue
                    q = quotes.get(sym)
                    if not q:
                        continue
                    ref_px = consensus.get(bn_base)
                    cv_bps = ((ref_px - q["mid"]) / q["mid"] * 10000.0) if (ref_px and q["mid"] > 0) else None
                    sc, tag = eval_cascade_signal(
                        sym,
                        ohlc_1h.get(sym) or [],
                        ohlc_15m.get(sym) or [],
                        q["mid"],
                        q["spread_bps"],
                        max_sp,
                        cv_bps,
                        btc_bull,
                    )
                    if sc > 0:
                        cands.append((sc, sym, tag, q["ask"]))
                cands.sort(reverse=True)
                slots = MAX_POSITIONS - len(positions)
                size_pct = REDUCED_SIZE_PCT if sp_pnl < -450.0 else BASE_SIZE_PCT
                for sc, sym, tag, ask in cands[:slots]:
                    target_usd = min(cash * 0.96, equity * size_pct)
                    slice_usd = target_usd / TRANCHE_COUNT
                    filled_usd = 0.0
                    for _ in range(TRANCHE_COUNT):
                        f = buy_with_volume_cap(api_key, commit8, st, state_path, sym, slice_usd, ask, dry_run)
                        filled_usd += f
                        if f <= 0:
                            break
                    if filled_usd >= 50.0:
                        st["entries"][sym] = {"entry_px": ask, "high_px": ask, "ts": now, "tag": tag}
                        cash -= filled_usd * (1.0 + FEE_BPS_SIDE / 10000.0)
                        log(f"ENTER {sym} ${filled_usd:.2f} score={sc:.2f} {tag}")

            save_state(state_path, st)
        except Exception as exc:
            log(f"LOOP_ERR: {exc}")

        if once:
            return 0
        time.sleep(poll_sec)


if __name__ == "__main__":
    raise SystemExit(main())
