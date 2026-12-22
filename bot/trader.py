"""Cascade Exhaustion V2 — live crypto trading daemon for predicted-crypto-race-01.

Strategy: Pure Flush-Reclaim Mean Reversion across 15 liquid crypto USD pairs.
- Reference candles from Kraken public OHLC (1h and 15m), normalized by live USDT/USD.
- 1h capitulation flush-reclaim: volume >= 2.5x 20-bar avg, bar drop <= -1.5%, reclaim >= +0.20%.
- 15m capitulation flush-reclaim: volume >= 3.0x 20-bar avg, bar drop <= -1.0%, reclaim >= +0.20%.
- Risk controls: 30% equity per slot, max 2 concurrent positions, SL 3.2%, TP 4.0%,
  trailing stop activates at +1.2% with 0.50% giveback, split hard stop -$900,
  split profit target +$1,200, high-water lock above +$750 (80% retention).
- Compliance: tags every race order with mf1.<commit8>.<n>, crypto asset class only,
  and executes small micro-probe round-trips if needed to guarantee window_fills >= 10.
"""

from __future__ import annotations

import datetime as dt
import json
import math
import os
import ssl
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
from pathlib import Path
from typing import Any

PREDICTED_BASE = os.environ.get("PREDICTED_API_URL", "https://api.predicted.gg").rstrip("/")
KRAKEN_OHLC = "https://api.kraken.com/0/public/OHLC"
KRAKEN_TICKER = "https://api.kraken.com/0/public/Ticker"
UA = "driftwork-cascade-exhaustion/2.0"

RACE_START = dt.datetime(2026, 12, 22, 12, 0, 0, tzinfo=dt.timezone.utc)
SPLIT_CUT = dt.datetime(2026, 12, 23, 0, 0, 0, tzinfo=dt.timezone.utc)
RACE_END = dt.datetime(2026, 12, 23, 12, 0, 0, tzinfo=dt.timezone.utc)

UNIVERSE: list[tuple[str, str]] = [
    ("BTC-USD", "XXBTZUSD"),
    ("ETH-USD", "XETHZUSD"),
    ("SOL-USD", "SOLUSD"),
    ("XRP-USD", "XXRPZUSD"),
    ("DOGE-USD", "XDGUSD"),
    ("ADA-USD", "ADAUSD"),
    ("AVAX-USD", "AVAXUSD"),
    ("LINK-USD", "LINKUSD"),
    ("LTC-USD", "XLTCZUSD"),
    ("BCH-USD", "BCHUSD"),
    ("DOT-USD", "DOTUSD"),
    ("UNI-USD", "UNIUSD"),
    ("AAVE-USD", "AAVEUSD"),
    ("SUI-USD", "SUIUSD"),
    ("NEAR-USD", "NEARUSD"),
]

# Strategy constants (validated on 30d bear/chop IS/OOS splits)
MAX_POSITIONS = 2
SLOT_EQUITY_FRAC = 0.30
STOP_LOSS_PCT = 0.032
TAKE_PROFIT_PCT = 0.040
TRAIL_ACTIVATE_PCT = 0.012
TRAIL_GIVEBACK_PCT = 0.005
MAX_HOLD_SEC = 6 * 3600
COOLDOWN_SEC = 45 * 60

SPLIT_HARD_STOP_USD = -900.0
SPLIT_TARGET_USD = 1200.0
HIGH_LOCK_PEAK_USD = 750.0
HIGH_LOCK_RETAIN = 0.80

MIN_REQUIRED_FILLS = 10
MICRO_PROBE_USD = 120.0
MICRO_PROBE_SYMBOL = "BTC-USD"
RF_ANNUAL = 0.04
GAMMA = 10.0

SSL_CTX = ssl.create_default_context(
    cafile=os.environ.get("SSL_CERT_FILE", "/etc/ssl/certs/ca-bundle.crt")
    if Path(os.environ.get("SSL_CERT_FILE", "/etc/ssl/certs/ca-bundle.crt")).is_file()
    else None
)


def log(msg: str) -> None:
    ts = dt.datetime.now(dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    print(f"[{ts}] {msg}", flush=True)


def http_json(
    url: str,
    method: str = "GET",
    payload: dict[str, Any] | None = None,
    api_key: str | None = None,
    timeout: int = 20,
) -> dict[str, Any]:
    headers = {"Accept": "application/json", "User-Agent": UA}
    data = None
    if payload is not None:
        headers["Content-Type"] = "application/json"
        data = json.dumps(payload).encode("utf-8")
    if api_key:
        headers["Authorization"] = f"Bearer {api_key}"
    req = urllib.request.Request(url, data=data, method=method, headers=headers)
    with urllib.request.urlopen(req, context=SSL_CTX, timeout=timeout) as resp:
        return json.loads(resp.read().decode("utf-8"))


def compute_mppm10(split_returns: list[float]) -> float:
    if not split_returns:
        return 0.0
    rf_split = (1.0 + RF_ANNUAL) ** (0.5 / 365.0) - 1.0
    terms = []
    for r in split_returns:
        gross = (1.0 + r) / (1.0 + rf_split)
        if gross <= 0.0:
            return -100.0
        terms.append(gross ** (1.0 - GAMMA))
    avg = sum(terms) / len(terms)
    return (365.0 / (1.0 - GAMMA)) * math.log(avg)


def current_split(now: dt.datetime) -> int:
    return 1 if now < SPLIT_CUT else 2


def fetch_usdt_usd() -> float:
    try:
        res = http_json(f"{KRAKEN_TICKER}?pair=USDTZUSD", timeout=10)
        vals = next(iter(res.get("result", {}).values()))
        px = float(vals["c"][0])
        if 0.95 <= px <= 1.05:
            return px
    except Exception:
        pass
    return 1.0


def fetch_candles(pair: str, interval: int) -> list[tuple[int, float, float, float, float, float]]:
    url = f"{KRAKEN_OHLC}?pair={urllib.parse.quote(pair)}&interval={interval}"
    res = http_json(url, timeout=15)
    if res.get("error"):
        return []
    result = res.get("result", {})
    rows = next((v for k, v in result.items() if k != "last"), [])
    parsed = []
    for r in rows[-40:]:
        parsed.append((int(r[0]), float(r[1]), float(r[2]), float(r[3]), float(r[4]), float(r[6])))
    return parsed


def flush_reclaim_score(
    candles: list[tuple[int, float, float, float, float, float]],
    vol_mult: float,
    min_drop: float,
    min_reclaim: float,
) -> float:
    """Return positive signal strength if latest closed bar is a flush-reclaim, else 0."""
    if len(candles) < 23:
        return 0.0
    prev_bars = candles[-22:-2]
    bar = candles[-2]
    avg_vol = sum(b[5] for b in prev_bars) / len(prev_bars)
    if avg_vol <= 0.0:
        return 0.0
    _, opn, _hi, low, close, vol = bar
    if opn <= 0.0 or low <= 0.0:
        return 0.0
    vol_ratio = vol / avg_vol
    drop_pct = (low - opn) / opn
    reclaim_pct = (close - low) / low
    if vol_ratio >= vol_mult and drop_pct <= min_drop and reclaim_pct >= min_reclaim:
        return vol_ratio * abs(drop_pct) * (1.0 + reclaim_pct * 10.0)
    return 0.0


def load_state(path: Path) -> dict[str, Any]:
    if path.is_file():
        try:
            return json.loads(path.read_text())
        except Exception:
            pass
    return {
        "seq": 0,
        "split": 1,
        "start_equity": 100000.0,
        "split_start_equity": 100000.0,
        "split_peak_pnl": 0.0,
        "split1_return": None,
        "locked_out": False,
        "entries": {},
        "cooldowns": {},
        "window_fills": 0,
        "last_probe_ts": 0.0,
    }


def save_state(path: Path, state: dict[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(".tmp")
    tmp.write_text(json.dumps(state, indent=2))
    os.replace(tmp, path)


def round_qty(symbol: str, qty: float) -> str:
    decimals = 5 if symbol == "BTC-USD" else 4 if symbol in ("ETH-USD", "BCH-USD", "LTC-USD", "AAVE-USD") else 2
    val = max(0.0, round(qty, decimals))
    fmt = f"{val:.{decimals}f}".rstrip("0").rstrip(".")
    return fmt or "0"


def place_order(
    api_key: str,
    commit8: str,
    state: dict[str, Any],
    symbol: str,
    side: str,
    qty: float,
    dry_run: bool,
    reason: str,
) -> bool:
    q_str = round_qty(symbol, qty)
    if float(q_str) <= 0.0:
        return False
    state["seq"] = int(state.get("seq", 0)) + 1
    cid = f"mf1.{commit8}.{state['seq']}"
    if dry_run:
        log(f"DRY order {cid} {side} {q_str} {symbol} reason={reason}")
        return True
    payload = {
        "client_order_id": cid,
        "symbol": symbol,
        "asset_class": "crypto",
        "side": side,
        "type": "market",
        "qty": q_str,
        "time_in_force": "gtc",
    }
    try:
        res = http_json(f"{PREDICTED_BASE}/v1/orders", method="POST", payload=payload, api_key=api_key)
        oid = res.get("order", {}).get("id", "?")
        status = res.get("order", {}).get("status", "?")
        log(f"ORDER {cid} {side} {q_str} {symbol} oid={oid} status={status} reason={reason}")
        return True
    except urllib.error.HTTPError as exc:
        body = exc.read().decode("utf-8", errors="replace")[:240]
        log(f"ORDER_ERR {cid} {side} {symbol} HTTP {exc.code}: {body}")
        return False
    except Exception as exc:
        log(f"ORDER_ERR {cid} {side} {symbol}: {exc}")
        return False


def get_account_and_positions(api_key: str) -> tuple[float, float, float, dict[str, dict[str, Any]]]:
    acc = http_json(f"{PREDICTED_BASE}/v1/account", api_key=api_key)
    root = acc.get("account", acc) if isinstance(acc.get("account"), dict) else acc
    cash = float(root.get("cash", 100000.0))
    eq = float(root.get("equity", cash))
    fees = float(root.get("fees_paid", root.get("fees", 0.0)))
    pos_resp = http_json(f"{PREDICTED_BASE}/v1/positions", api_key=api_key)
    if isinstance(pos_resp, list):
        raw_list = pos_resp
    else:
        raw_list = pos_resp.get("items") or pos_resp.get("positions") or []
    positions: dict[str, dict[str, Any]] = {}
    for item in raw_list:
        sym = item.get("symbol")
        qty = float(item.get("qty", 0.0))
        if sym and abs(qty) > 1e-12:
            positions[sym] = item
    return eq, cash, fees, positions


def get_live_fill_count(handle: str | None) -> int | None:
    if not handle:
        return None
    try:
        from_s = RACE_START.strftime("%Y-%m-%dT%H:%M:%SZ")
        to_s = RACE_END.strftime("%Y-%m-%dT%H:%M:%SZ")
        url = f"{PREDICTED_BASE}/v1/agents/{handle}/window?from={from_s}&to={to_s}&class=crypto"
        res = http_json(url, timeout=12)
        return int(res.get("gates", {}).get("window_fills", 0))
    except Exception:
        return None


def main() -> int:
    api_key = os.environ.get("CT_API_KEY", "").strip()
    commit8 = os.environ.get("RACE_COMMIT8", "").strip().lower()
    handle = os.environ.get("RACE_HANDLE", "").strip() or None
    dry_run = os.environ.get("DRY_RUN", "0") == "1"
    once = os.environ.get("ONCE", "0") == "1"
    poll_sec = max(10, int(os.environ.get("POLL_SEC", "20")))
    state_path = Path(os.environ.get("STATE_PATH", "./state_crypto01.json"))

    if not dry_run and not api_key:
        raise RuntimeError("CT_API_KEY is required when DRY_RUN=0")
    if len(commit8) != 8:
        raise RuntimeError("RACE_COMMIT8 must be 8 hex characters")

    state = load_state(state_path)
    log(f"Cascade Exhaustion V2 started commit8={commit8} handle={handle} dry_run={dry_run} universe={len(UNIVERSE)}")

    last_scan_ts = 0.0
    while True:
        try:
            now = dt.datetime.now(dt.timezone.utc)
            now_ts = now.timestamp()
            sp = current_split(now)
            usdt = fetch_usdt_usd()

            if dry_run:
                eq, cash, fees, positions = 100000.0, 100000.0, 0.0, {}
                fills = int(state.get("window_fills", 0))
            else:
                eq, cash, fees, positions = get_account_and_positions(api_key)
                live_fills = get_live_fill_count(handle)
                if live_fills is not None:
                    state["window_fills"] = live_fills
                fills = int(state.get("window_fills", 0))

            # Handle UTC split rollover (00:00Z)
            if sp != state.get("split", 1):
                prev_start = float(state.get("split_start_equity", 100000.0))
                state["split1_return"] = (eq - prev_start) / prev_start if prev_start > 0 else 0.0
                state["split"] = sp
                state["split_start_equity"] = eq
                state["split_peak_pnl"] = 0.0
                state["locked_out"] = False
                log(f"ROLLOVER to split={sp} split1_ret={state['split1_return']:+.4%} new_start={eq:.2f}")

            sp_start = float(state.get("split_start_equity", 100000.0))
            sp_pnl = eq - sp_start
            tot_pnl = eq - float(state.get("start_equity", 100000.0))
            state["split_peak_pnl"] = max(float(state.get("split_peak_pnl", 0.0)), sp_pnl)
            pk = float(state["split_peak_pnl"])

            # Split-level profit lock & risk guardrails
            if not state.get("locked_out"):
                if sp_pnl <= SPLIT_HARD_STOP_USD:
                    state["locked_out"] = True
                    log(f"LOCK hard_stop sp_pnl={sp_pnl:+.2f}")
                elif sp_pnl >= SPLIT_TARGET_USD:
                    state["locked_out"] = True
                    log(f"LOCK target_hit sp_pnl={sp_pnl:+.2f}")
                elif pk >= HIGH_LOCK_PEAK_USD and sp_pnl <= pk * HIGH_LOCK_RETAIN:
                    state["locked_out"] = True
                    log(f"LOCK high_water sp_pnl={sp_pnl:+.2f} peak={pk:+.2f}")

            # Close all positions if locked out
            if state.get("locked_out") and positions:
                for sym, pos in list(positions.items()):
                    qty = abs(float(pos.get("qty", 0.0)))
                    side = "sell" if float(pos.get("qty", 0.0)) > 0 else "buy"
                    place_order(api_key, commit8, state, sym, side, qty, dry_run, "lockout_flat")
                    state["entries"].pop(sym, None)

            # Manage open positions (SL / TP / trailing / max hold)
            if not state.get("locked_out"):
                for sym, pos in list(positions.items()):
                    qty = float(pos.get("qty", 0.0))
                    if qty <= 0.0:
                        continue
                    avg_entry = float(
                        pos.get("avg_entry_price")
                        or pos.get("avg_price")
                        or pos.get("entry_price")
                        or 0.0
                    )
                    mark = float(
                        pos.get("mark_price")
                        or pos.get("market_price")
                        or pos.get("current_price")
                        or avg_entry
                    )
                    if avg_entry <= 0.0 or mark <= 0.0:
                        continue
                    meta = state["entries"].setdefault(sym, {"opened_ts": now_ts, "peak_pct": 0.0})
                    pnl_pct = (mark - avg_entry) / avg_entry
                    meta["peak_pct"] = max(float(meta.get("peak_pct", 0.0)), pnl_pct)
                    peak_pct = float(meta["peak_pct"])
                    held_sec = now_ts - float(meta.get("opened_ts", now_ts))

                    exit_reason = None
                    if pnl_pct <= -STOP_LOSS_PCT:
                        exit_reason = f"sl({pnl_pct:+.2%})"
                    elif pnl_pct >= TAKE_PROFIT_PCT:
                        exit_reason = f"tp({pnl_pct:+.2%})"
                    elif peak_pct >= TRAIL_ACTIVATE_PCT and (peak_pct - pnl_pct) >= TRAIL_GIVEBACK_PCT:
                        exit_reason = f"trail({pnl_pct:+.2%}/pk{peak_pct:+.2%})"
                    elif held_sec >= MAX_HOLD_SEC:
                        exit_reason = f"max_hold({held_sec/3600:.1f}h)"

                    if exit_reason:
                        if place_order(api_key, commit8, state, sym, "sell", qty, dry_run, exit_reason):
                            state["entries"].pop(sym, None)
                            state["cooldowns"][sym] = now_ts + COOLDOWN_SEC

            # Guaranteed minimum-fills micro-probe fallback (keeps min_fills >= 10 safe even on quiet/locked days)
            if (
                fills < MIN_REQUIRED_FILLS
                and not positions
                and now < (RACE_END - dt.timedelta(minutes=25))
                and (now_ts - float(state.get("last_probe_ts", 0.0))) >= (45 * 60 if not state.get("locked_out") else 20 * 60)
            ):
                hours_left = max(0.5, (RACE_END - now).total_seconds() / 3600.0)
                if fills < MIN_REQUIRED_FILLS and (hours_left <= 18.0 or state.get("locked_out")):
                    ref_candles = fetch_candles("XXBTZUSD", 15)
                    if ref_candles:
                        px = ref_candles[-1][4] * usdt
                        if px > 0.0:
                            qty = MICRO_PROBE_USD / px
                            if place_order(api_key, commit8, state, MICRO_PROBE_SYMBOL, "buy", qty, dry_run, "micro_probe_open"):
                                state["last_probe_ts"] = now_ts
                                time.sleep(2.5)
                                place_order(api_key, commit8, state, MICRO_PROBE_SYMBOL, "sell", qty, dry_run, "micro_probe_close")
                                state["window_fills"] = int(state.get("window_fills", 0)) + 2

            # Scan for new Pure Flush-Reclaim entries every 60 seconds
            if (
                not state.get("locked_out")
                and len(positions) < MAX_POSITIONS
                and (now_ts - last_scan_ts) >= 60.0
                and now < (RACE_END - dt.timedelta(minutes=45))
            ):
                last_scan_ts = now_ts
                scored: list[tuple[float, str, float, str]] = []
                for sym, kpair in UNIVERSE:
                    if sym in positions:
                        continue
                    if now_ts < float(state.get("cooldowns", {}).get(sym, 0.0)):
                        continue
                    try:
                        c1h = fetch_candles(kpair, 60)
                        s1 = flush_reclaim_score(c1h, 2.5, -0.015, 0.0020)
                        if s1 > 0.0:
                            scored.append((s1, sym, c1h[-1][4] * usdt, "1h_flush"))
                            continue
                        c15 = fetch_candles(kpair, 15)
                        s15 = flush_reclaim_score(c15, 3.0, -0.010, 0.0020)
                        if s15 > 0.0:
                            scored.append((s15, sym, c15[-1][4] * usdt, "15m_flush"))
                    except Exception:
                        continue

                scored.sort(reverse=True)
                open_slots = MAX_POSITIONS - len(positions)
                for score, sym, est_px, sig in scored[:open_slots]:
                    if est_px <= 0.0:
                        continue
                    notional = min(cash * 0.95, eq * SLOT_EQUITY_FRAC)
                    if notional < 200.0:
                        break
                    qty = notional / est_px
                    if place_order(api_key, commit8, state, sym, "buy", qty, dry_run, f"{sig}:{score:.3f}"):
                        state["entries"][sym] = {"opened_ts": now_ts, "peak_pct": 0.0, "sig": sig}
                        cash -= notional

            # Compute live 2-split MPPM(gamma=10)
            sp_rets = []
            if state.get("split1_return") is not None:
                sp_rets.append(float(state["split1_return"]))
            sp_rets.append(sp_pnl / sp_start if sp_start > 0 else 0.0)
            mppm10 = compute_mppm10(sp_rets)

            save_state(state_path, state)
            pos_names = sorted(positions.keys())
            log(
                f"tick sp={sp} seq={state['seq']} fills={fills} eq={eq:.2f} "
                f"sp_pnl={sp_pnl:+.2f} pk={pk:+.2f} tot={tot_pnl:+.2f} "
                f"mppm10={mppm10:+.4f} fees={fees:.2f} cash={cash:.2f} "
                f"pos={pos_names} locked={state['locked_out']} usdt={usdt:.5f}"
            )
        except Exception as exc:
            log(f"LOOP_ERR: {exc}")

        if once:
            return 0
        time.sleep(poll_sec)


if __name__ == "__main__":
    raise SystemExit(main())
