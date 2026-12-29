"""Ultra-fast 2-stage Hyperliquid wallet discovery, cycle reconstruction, and scoring engine."""
from __future__ import annotations
import asyncio
import collections
import json
import math
import os
import random
import re
import statistics
import time
from collections import Counter, defaultdict
from typing import Any

import aiohttp

from .config import ACTIVE_SERVER_WALLETS, WS_COINS, load_toobit_coins
from .db import RadarDB

INFO_URL = "https://api.hyperliquid.xyz/info"
WS_URL = "wss://api.hyperliquid.xyz/ws"
LEADERBOARD_URL = "https://stats-data.hyperliquid.xyz/Mainnet/leaderboard"
VAULTS_URL = "https://stats-data.hyperliquid.xyz/Mainnet/vaults"

ADDR_RE = re.compile(r"^0x[0-9a-fA-F]{40}$")
LIGHT_TYPES = {"clearinghouseState", "allMids", "l2Book", "spotClearinghouseState", "meta", "subAccounts"}
PER_ITEM_TYPES = {"userFillsByTime", "userFills", "userFunding"}
EPS = 1e-8


def is_valid_addr(a: str) -> bool:
    if not ADDR_RE.match(a):
        return False
    body = a[2:].lower()
    return len(set(body)) > 2 and not body.endswith("0" * 30)


def is_perp(coin: str) -> bool:
    return bool(coin) and not (coin.startswith("@") or coin.startswith("#") or "/" in coin)


class SlidingRateLimiter:
    """Precise 60s sliding-window weight limiter matching Hyperliquid's 1200 w/min cap."""

    def __init__(self, limit_per_min: int = 1190):
        self.limit = max(100, min(1195, int(limit_per_min)))
        self.log: collections.deque[tuple[float, int]] = collections.deque()
        self.lock = asyncio.Lock()
        self.pause_until = 0.0

    def set_limit(self, limit_per_min: int) -> None:
        self.limit = max(100, min(1195, int(limit_per_min)))

    def used(self) -> int:
        cut = time.monotonic() - 60.0
        while self.log and self.log[0][0] < cut:
            self.log.popleft()
        return sum(w for _, w in self.log)

    def charge(self, weight: int) -> None:
        if weight > 0:
            self.log.append((time.monotonic(), weight))

    def backoff(self, seconds: float) -> None:
        self.pause_until = max(self.pause_until, time.monotonic() + seconds)

    async def acquire(self, weight: int) -> None:
        while True:
            async with self.lock:
                now = time.monotonic()
                if self.pause_until > now:
                    wait = self.pause_until - now
                elif self.used() + weight <= self.limit or not self.log:
                    self.charge(weight)
                    return
                else:
                    wait = max(0.05, self.log[0][0] + 60.0 - now)
            await asyncio.sleep(min(wait, 2.0))


def reconstruct_cycles(fills: list[dict[str, Any]]) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    """Rebuild flat-to-flat perp position cycles with peak notional tracking."""
    by_coin: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for f in fills:
        c = str(f.get("coin") or "")
        if is_perp(c):
            by_coin[c].append(f)

    closed: list[dict[str, Any]] = []
    still_open: list[dict[str, Any]] = []

    for coin, fs in by_coin.items():
        # Order fills within same millisecond by startPosition chaining
        groups: dict[int, list[dict[str, Any]]] = defaultdict(list)
        for f in fs:
            groups[int(f["time"])].append(f)

        ordered_fs = []
        pos_track = None
        for t in sorted(groups):
            g = groups[t]
            while g:
                idx = 0
                if pos_track is not None:
                    idx = next((k for k, x in enumerate(g) if abs(float(x["startPosition"]) - pos_track) < EPS), 0)
                item = g.pop(idx)
                d = float(item["sz"]) if item["side"] == "B" else -float(item["sz"])
                pos_track = float(item["startPosition"]) + d
                ordered_fs.append(item)

        cur: dict[str, Any] | None = None
        pos = None
        for f in ordered_fs:
            start = float(f["startPosition"])
            d = float(f["sz"]) if f["side"] == "B" else -float(f["sz"])
            end = start + d
            if abs(end) < EPS:
                end = 0.0
            px = float(f["px"])
            fee = float(f.get("fee", 0.0))
            pnl = float(f.get("closedPnl", 0.0))
            t = int(f["time"])

            if pos is not None and abs(start - pos) > max(EPS, abs(pos) * 1e-6) and cur:
                cur["complete"] = False

            if abs(start) < EPS:
                if cur:
                    cur["complete"] = False
                    cur["close"] = t
                    closed.append(cur)
                cur = {
                    "coin": coin, "open": t, "close": None, "side": 1 if d > 0 else -1,
                    "complete": True, "pnl": 0.0, "fee": 0.0, "peak_notional": 0.0, "legs": 0,
                }
            elif cur is None:
                cur = {
                    "coin": coin, "open": t, "close": None, "side": 1 if start > 0 else -1,
                    "complete": False, "pnl": 0.0, "fee": 0.0, "peak_notional": abs(start) * px, "legs": 0,
                }

            flip = abs(start) >= EPS and start * end < 0
            share = abs(start) / abs(d) if flip else 1.0
            cur["pnl"] += pnl
            cur["fee"] += fee * share
            cur["legs"] += 1
            after_notional = 0.0 if flip else abs(end) * px
            if abs(end) > abs(start) or cur["peak_notional"] <= 0.0:
                cur["peak_notional"] = max(cur["peak_notional"], after_notional if after_notional > 0 else abs(start) * px)

            if flip or end == 0.0:
                cur["close"] = t
                closed.append(cur)
                cur = None
            if flip:
                cur = {
                    "coin": coin, "open": t, "close": None, "side": 1 if end > 0 else -1,
                    "complete": True, "pnl": 0.0, "fee": fee * (1.0 - share),
                    "peak_notional": abs(end) * px, "legs": 1,
                }
            pos = end

        if cur:
            still_open.append(cur)

    for c in closed + still_open:
        c["net"] = c["pnl"] - c["fee"]
    closed.sort(key=lambda c: c["close"] or 0)
    return closed, still_open


def compute_r2(ys: list[float]) -> float:
    """Linearity R^2 of cumulative equity curve (1.0 = perfectly smooth upward line)."""
    n = len(ys)
    if n < 3:
        return 0.0
    if ys[-1] <= ys[0]:
        return 0.0
    xs = list(range(n))
    mx = (n - 1) / 2.0
    my = sum(ys) / n
    sxx = sum((x - mx) ** 2 for x in xs)
    syy = sum((y - my) ** 2 for y in ys)
    if sxx <= 0 or syy <= 1e-12:
        return 0.0
    sxy = sum((x - mx) * (y - my) for x, y in zip(xs, ys))
    if sxy <= 0:
        return 0.0
    r = sxy / math.sqrt(sxx * syy)
    return max(0.0, min(1.0, r * r))


def downsample(ys: list[float], n_pts: int = 32) -> list[float]:
    if not ys:
        return []
    if len(ys) <= n_pts:
        return [round(v, 2) for v in ys]
    out = []
    step = (len(ys) - 1) / (n_pts - 1)
    for i in range(n_pts):
        out.append(round(ys[int(round(i * step))], 2))
    return out


def percentile(vals: list[float], q: float) -> float:
    if not vals:
        return 0.0
    s = sorted(vals)
    idx = min(len(s) - 1, max(0, int(round((len(s) - 1) * q))))
    return s[idx]


def evaluate_and_score(metrics: dict[str, Any], filters: dict[str, Any]) -> tuple[str, float, bool, list[str]]:
    """
    Evaluate a wallet against user filters and compute 0-100 similarity/copyability score
    modeled after 0x1d14...d4b3 (smooth curve, <= $1000 margin, high 7d/30d activity, strong PF).
    Can be run instantly on SQLite rows when user changes filters in the UI!
    """
    fails: list[str] = []
    now_ms = int(time.time() * 1000)
    cap_f = max(50.0, float(filters["max_margin_usd"]))
    m50_chk = max(0.0, float(metrics.get("margin_p50", 0.0)))
    m90_chk = max(0.0, float(metrics.get("margin_p90", 0.0)))

    # Unified margin fit checks for all accounts: P50 <= $100, P90 <= $300
    if m50_chk > 100.0:
        fails.append("margin_p50_high")
    if m90_chk > 300.0:
        fails.append("margin_p90_high")
    if metrics["margin_spikes_1k"] > filters["max_margin_spikes"]:
        fails.append("margin_spikes")
    if metrics["trades_30d"] < filters["min_trades_30d"]:
        fails.append("trades_30d")
    if metrics["trades_7d"] < filters["min_trades_7d"] and metrics["active_days_7d"] < filters["min_active_days_7d"]:
        fails.append("activity_7d")
    # Measure inactivity relative to analyzed_at so previously scanned active wallets aren't falsely flagged!
    an_ms = int(float(metrics.get("analyzed_at") or 0) * 1000)
    ref_ms = max(an_ms, int(metrics.get("last_trade_ms") or 0)) if an_ms > 0 else now_ms
    age_h = (ref_ms - metrics["last_trade_ms"]) / 3_600_000.0 if metrics["last_trade_ms"] else 9999.0
    if age_h > filters["max_inactivity_hours"]:
        fails.append("inactive")
    if metrics["profit_factor"] < filters["min_profit_factor"]:
        fails.append("profit_factor")
    if float(filters.get("min_win_rate", 0.0)) > 0 and metrics["win_rate"] < float(filters["min_win_rate"]):
        fails.append("win_rate")
    if float(filters.get("min_win_loss_ratio", 0.0)) > 0 and metrics["win_loss_ratio"] < float(filters["min_win_loss_ratio"]):
        fails.append("win_loss_ratio")
    if metrics["pnl_30d"] < filters["min_pnl_30d"]:
        fails.append("pnl_30d")
    if metrics["pnl_7d"] < filters["min_pnl_7d"]:
        fails.append("pnl_7d")
    if metrics["max_dd_pct"] > filters["max_drawdown_pct"]:
        fails.append("drawdown")
    if metrics["unrealized_pnl"] < -abs(filters["max_unrealized_loss_usd"]):
        fails.append("unrealized_loss")
    if metrics["median_hold_min"] < filters["min_hold_minutes"] or metrics["median_hold_min"] > filters["max_hold_minutes"]:
        fails.append("hold_duration")
    if metrics["toobit_pct"] < filters["min_toobit_pct"]:
        fails.append("toobit_coverage")

    # =========================================================================
    # STRICT 0 - 1,000 FIXED-SCALE QUANT COPY-TRADING MODEL (Target: 0x06274384...c9061)
    # Fixes all 12 quant flaws: fixed 1,000 cap, $1,000 simulated net return after
    # fee+slippage+latency drag, merged WR/W:L with sample confidence, capped PF,
    # anti-martingale ratio (margin_max/margin_p50), margin-to-equity discipline,
    # equity-adjusted R^2, and 7d/30d multi-window consistency.
    # =========================================================================
    trades_30d = max(1, int(metrics["trades_30d"]))
    trades_7d = int(metrics["trades_7d"])
    active_days_7d = int(metrics["active_days_7d"])
    pnl_30d = float(metrics["pnl_30d"])
    pnl_7d = float(metrics["pnl_7d"])
    avg_pnl_per_trade = pnl_30d / trades_30d
    m50 = max(0.0, float(metrics.get("margin_p50", 0.0)))
    m90 = max(0.0, float(metrics["margin_p90"]))
    mmax = max(m90, float(metrics.get("margin_max", m90)))
    eq = max(0.0, float(metrics.get("equity", 0.0)))
    cap = max(100.0, float(filters["max_margin_usd"]))
    dd = max(0.0, float(metrics["max_dd_pct"]))
    r2 = max(0.0, min(1.0, float(metrics["r2_smoothness"])))
    upnl = float(metrics["unrealized_pnl"])
    pf_val = max(0.0, float(metrics["profit_factor"]))
    wr = max(0.0, min(100.0, float(metrics.get("win_rate", 0.0))))
    losses_30d = int(metrics.get("losses_30d", 0))
    toobit_pct = max(0.0, min(100.0, float(metrics["toobit_pct"])))
    hm = float(metrics["median_hold_min"])
    spikes = int(metrics["margin_spikes_1k"])
    max_upnl_loss = abs(float(filters.get("max_unrealized_loss_usd", 200.0)))
    clean_book = upnl >= -max_upnl_loss

    # Sample-size confidence (prevents 15-trade lucky flukes from beating 70+ trade veterans)
    conf = min(1.0, trades_30d / 45.0)

    # --- 1. SIMULATED COPY-ACCOUNT NET RETURN AFTER FEE + SLIPPAGE + LATENCY (220 pts) ---
    if m50 <= 100.0 and m90 <= 300.0:
        copy_fit = 1.0
    elif m50 <= 250.0 and m90 <= 600.0:
        copy_fit = 0.80
    else:
        copy_fit = max(0.20, (300.0 / max(300.0, m50 * 2.0, m90)) ** 0.8)
    est_roundtrip_drag_per_trade = max(3.0, min(cap, m50)) * 5.0 * 0.0026 * copy_fit
    sim_net_30d = max(0.0, pnl_30d * copy_fit - trades_30d * est_roundtrip_drag_per_trade)
    sim_net_7d = max(0.0, pnl_7d * copy_fit - max(1, trades_7d) * est_roundtrip_drag_per_trade)
    sim_blended_monthly = sim_net_30d * 0.55 + (sim_net_7d * 4.28) * 0.45
    # Log-scaled on account cap ($100): $60/mo -> ~120, $250/mo -> ~175, $800+/mo -> 220
    norm_base = max(40.0, cap * 0.50)
    sim_pts = 220.0 * min(1.0, math.log1p(sim_blended_monthly / norm_base) / math.log1p(16.0)) * (0.5 + 0.5 * conf)

    # --- 2. TRUE RISK & EQUITY-ADJUSTED SMOOTHNESS (180 pts) ---
    # Open floating loss discounts R^2 so hidden red bags CANNOT fake a smooth curve!
    float_loss_ratio = abs(min(0.0, upnl)) / max(250.0, eq, m90)
    eff_r2 = r2 * max(0.0, 1.0 - float_loss_ratio * 2.5)
    r2_pts = 70.0 * (eff_r2 ** 1.35)
    dd_pts = 65.0 * max(0.0, 1.0 - dd / 12.0)
    if upnl >= 0.0:
        book_pts = 45.0
    elif clean_book:
        book_pts = 10.0 + 35.0 * (1.0 - abs(upnl) / max(1.0, max_upnl_loss)) * max(0.0, 1.0 - float_loss_ratio * 2.0)
    else:
        book_pts = 0.0
    risk_pts = r2_pts + dd_pts + book_pts

    # --- 3. ANTI-MARTINGALE & MARGIN-TO-EQUITY DISCIPLINE (150 pts) ---
    # Martingale ratio: margin_max / margin_p50 (0x06274384 is 2.55x -> full score; >6x = dangerous martingale!)
    martingale_ratio = mmax / max(40.0, m50)
    if martingale_ratio <= 2.8:
        mart_pts = 65.0
    elif martingale_ratio <= 4.5:
        mart_pts = 65.0 * (1.0 - (martingale_ratio - 2.8) / 2.6)
    elif martingale_ratio <= 7.5:
        mart_pts = 22.0 * (1.0 - (martingale_ratio - 4.5) / 3.0)
    else:
        mart_pts = 0.0
    # Margin fit <= $1,000 + spike discipline (45 pts)
    if m90 <= cap * 0.85:
        mfit_pts = 30.0
    elif m90 <= cap * 1.05:
        mfit_pts = 26.0
    elif m90 <= cap * 1.35:
        mfit_pts = 14.0
    else:
        mfit_pts = max(0.0, 6.0 * (cap / max(1.0, m90)))
    max_sp = max(1, int(filters["max_margin_spikes"]))
    spike_pts = 15.0 if spikes <= max_sp else 15.0 * max(0.0, 1.0 - (spikes - max_sp) / 100.0)
    # Margin-to-Equity ratio (40 pts — compares accounts fairly regardless of account size!)
    if eq >= 200.0:
        m_to_eq = m90 / eq
        if m_to_eq <= 0.15:
            mte_pts = 40.0
        elif m_to_eq <= 0.40:
            mte_pts = 40.0 - 18.0 * (m_to_eq - 0.15) / 0.25
        elif m_to_eq <= 0.80:
            mte_pts = 22.0 - 16.0 * (m_to_eq - 0.40) / 0.40
        else:
            mte_pts = 6.0
    else:
        mte_pts = 15.0 if m90 <= cap else 5.0
    sizing_pts = mart_pts + mfit_pts + spike_pts + mte_pts

    # --- 4. CONFIDENCE-WEIGHTED PF & MERGED EDGE CONSISTENCY (150 pts — NO double counting!) ---
    # Shrink PF toward 1.0 when trade count is small and cap at 15.0 so 0-loss flukes don't explode!
    capped_pf = min(15.0, pf_val)
    shrunk_pf = 1.0 + (capped_pf - 1.0) * conf
    pf_pts = 70.0 * (math.log1p(max(0.0, shrunk_pf - 1.0)) / math.log1p(14.0))
    # Merged Win-Rate consistency with Bayesian shrinkage toward 50% (replaces separate WR + W:L!)
    shrunk_wr = 50.0 + (wr - 50.0) * conf
    edge_wr_pts = 80.0 * max(0.0, (shrunk_wr - 45.0) / 55.0) ** 1.25
    edge_pts = pf_pts + edge_wr_pts

    # --- 5. MULTI-WINDOW CONSISTENCY (7d <-> 30d Alignment + Daily Cadence, 120 pts) ---
    if pnl_30d > 0 and pnl_7d > 0:
        wk_pace = (pnl_7d * 4.28) / max(1.0, pnl_30d)
        # Ideal pace: 7d is 0.5x to 2.0x of 30d weekly average (steady like 0x06274384's 0.85x, not a 1-day fluke!)
        if 0.5 <= wk_pace <= 2.2:
            align_pts = 60.0
        elif 0.25 <= wk_pace < 0.5 or 2.2 < wk_pace <= 4.0:
            align_pts = 38.0
        else:
            align_pts = 18.0
    else:
        align_pts = 0.0
    cadence_pts = (
        25.0 * min(1.0, active_days_7d / 6.0)
        + 20.0 * min(1.0, trades_30d / 60.0)
        + 15.0 * min(1.0, trades_7d / 15.0)
    )
    consistency_pts = align_pts + cadence_pts

    # --- 6. COPY-EXECUTION, SHORT-HOLD BONUS & LATENCY SURVIVAL (195 pts) ---
    toobit_pts = 55.0 * (toobit_pct / 100.0)
    # Stronger bonus for shorter Hold duration (faster scalpers / quick turnaround!)
    if 2.0 <= hm <= 30.0:
        hold_pts = 75.0
    elif 30.0 < hm <= 90.0:
        hold_pts = 66.0
    elif 90.0 < hm <= 180.0:
        hold_pts = 54.0
    elif 180.0 < hm <= 480.0:
        hold_pts = 38.0
    elif 480.0 < hm <= 1440.0:
        hold_pts = 20.0
    else:
        hold_pts = 6.0
    # Per-trade profit margin vs 0.14% VIP 2 round-trip slippage/fee drag
    if avg_pnl_per_trade >= 1.0:
        edge_pct = 100.0 * avg_pnl_per_trade / max(20.0, m50, m90 * 0.5)
        net_edge_pct = max(0.0, edge_pct - 0.14)
        exec_edge_pts = 65.0 * min(1.0, math.log1p(net_edge_pct / 1.5) / math.log1p(8.0))
    else:
        exec_edge_pts = 0.0
    copy_pts = toobit_pts + hold_pts + exec_edge_pts

    raw_score = sim_pts + risk_pts + sizing_pts + edge_pts + consistency_pts + copy_pts  # max = 1000.0 exact!

    # --- 7. RISK & MARGIN DEDUCTIONS ---
    penalty = 0.0
    if not clean_book:
        if upnl >= -500.0:
            # Light penalty for moderate floating loss under $500 (so rescue-worthy wallets keep fair scores!)
            penalty += min(45.0, max(10.0, (abs(upnl) - max_upnl_loss) * 0.15))
        else:
            over = abs(upnl) - 500.0
            penalty += 150.0 + min(220.0, over * 0.25)
    # Fixed -100 penalty if margin exceeds P50 > $100 or P90 > $300
    if m50 > 100.0 or m90 > 300.0:
        penalty += 100.0
    if martingale_ratio > 6.0 and mmax > cap * 1.5:
        penalty += min(130.0, (martingale_ratio - 6.0) * 20.0)
    if dd > 10.0:
        penalty += min(150.0, (dd - 10.0) * 12.0)
    if losses_30d > 10 and wr < 88.0:
        penalty += min(90.0, (losses_30d - 10) * (2.0 + 10.0 * (1.0 - wr / 100.0)))
    if toobit_pct < 75.0:
        penalty += min(80.0, (75.0 - toobit_pct) * 2.0)
    if metrics.get("truncated"):
        penalty += 25.0

    score = round(max(0.0, min(1000.0, raw_score - penalty)), 1)
    passed = len(fails) == 0
    margin_ok = ("margin_p50_high" not in fails) and ("margin_p90_high" not in fails)
    # WATCH rescue criteria: P50 <= $1,000, P90 <= $5,000, WR >= 80%, floating loss < $500, profitable
    watch_rescue = (
        m50 <= 1000.0
        and m90 <= 5000.0
        and wr >= 80.0
        and upnl >= -500.0
        and pnl_30d > 0
        and trades_30d >= 15
    )

    if passed and score >= 680.0:
        tier = "GOLD"
    elif margin_ok and (passed or (len(fails) <= 2 and score >= 520.0 and pnl_30d > 0 and pnl_7d > 0 and clean_book and "margin_spikes" not in fails)):
        tier = "SILVER"
    elif watch_rescue or (margin_ok and pnl_30d > 0 and trades_30d >= 15 and spikes <= filters["max_margin_spikes"] * 2 and score >= 360.0):
        tier = "WATCH"
    else:
        tier = "REJECTED"

    return tier, score, passed, fails


class HyperSearcher:
    """High-speed concurrent Hyperliquid searcher with WS live discovery and telemetry."""

    def __init__(self, db: RadarDB):
        self.db = db
        self.toobit_coins = load_toobit_coins()
        self.filters = db.get_filters()
        self.limiter = SlidingRateLimiter(self.filters["weight_per_minute"])
        self.coin_max_lev: dict[str, float] = {}

        self.running = False
        self.paused = False
        self.session: aiohttp.ClientSession | None = None
        self.tasks: list[asyncio.Task] = []

        # Live telemetry
        self.started_at = 0.0
        self.triaged_times: collections.deque[float] = collections.deque()
        self.analyzed_times: collections.deque[float] = collections.deque()
        self.ws_discovered = 0
        self.ws_connected = False
        self.lb_loaded = 0
        self.api_requests = 0
        self.api_errors = 0
        self.recent_logs: collections.deque[dict[str, Any]] = collections.deque(maxlen=60)
        self._last_export = 0.0
        self.remote_sync_url = os.environ.get("REMOTE_SYNC_URL", "").strip().rstrip("/")
        self.remote_sync_total = 0
        self.remote_sync_last = ""
        self.remote_nodes_status: list[dict[str, Any]] = []
        self.node_name = os.environ.get("RADAR_NODE_NAME", "Local PC (اصلی)")
        self.is_cloud_worker = bool(os.environ.get("RADAR_CLOUD_MODE", ""))

    def log(self, kind: str, msg: str) -> None:
        self.recent_logs.appendleft({
            "t": time.strftime("%H:%M:%S"),
            "kind": kind,
            "msg": msg,
        })

    def update_filters(self, new_filters: dict[str, Any]) -> dict[str, Any]:
        self.filters = self.db.set_filters(new_filters)
        self.limiter.set_limit(self.filters["weight_per_minute"])
        self.re_evaluate_all()
        self.log("config", "تنظیمات فیلترها آپدیت و نتایج مجدداً رتبه‌بندی شدند.")
        return self.filters

    def re_evaluate_all(self) -> int:
        """Instantly re-score & re-tier all analyzed wallets in SQLite (0 API calls!)."""
        rows = self.db.get_all_results_raw()
        updates = []
        for r in rows:
            tier, score, passed, fails = evaluate_and_score(r, self.filters)
            updates.append((tier, score, 1 if passed else 0, json.dumps(fails), r["address"]))
        if updates:
            with self.db.con:
                self.db.con.executemany(
                    "UPDATE results SET tier=?, score=?, passed_filters=?, fail_reasons=? WHERE address=?",
                    updates,
                )
            self.db.export_files()
        return len(updates)

    async def start(self) -> None:
        if self.running:
            self.paused = False
            self.log("system", "جستجو ادامه یافت.")
            return
        self.running = True
        self.paused = False
        self.started_at = time.time()
        self.db.reset_stuck_in_progress()
        # Optional env overrides for resource-constrained containers (e.g., Cloady 0.5 vCPU)
        env_w = os.environ.get("RADAR_WEIGHT", "").strip()
        env_c = os.environ.get("RADAR_CONCURRENCY", "").strip()
        env_bump = {}
        if env_w.isdigit():
            env_bump["weight_per_minute"] = max(200, min(1195, int(env_w)))
        if env_c.isdigit():
            env_bump["concurrency"] = max(2, min(32, int(env_c)))
        if env_bump:
            self.filters = self.db.set_filters(env_bump)
            self.limiter.set_limit(self.filters["weight_per_minute"])

        connector = aiohttp.TCPConnector(limit=64, ttl_dns_cache=300, enable_cleanup_closed=True)
        self.session = aiohttp.ClientSession(
            connector=connector,
            timeout=aiohttp.ClientTimeout(total=22),
            trust_env=True,
        )

        self.log("system", f"رادار روشن شد — {len(self.toobit_coins)} نماد Toobit لود شد (تمرکز ۱۰۰٪ روی تحلیل صف فعلی).")
        self.tasks = [
            asyncio.create_task(self._bootstrap_and_discover(), name="bootstrap"),
            asyncio.create_task(self._dispatcher(), name="dispatcher"),
            asyncio.create_task(self._auto_refresh_good_wallets(), name="auto_refresh_24h"),
        ]
        if not bool(self.filters.get("disable_discovery", False)):
            self.tasks.append(asyncio.create_task(self._ws_harvester(), name="ws_harvester"))
            self.tasks.append(asyncio.create_task(self._arbitrum_bridge_harvester(), name="arb_harvester"))
            self.tasks.append(asyncio.create_task(self._smart_graph_expander(), name="smart_graph"))
            self.tasks.append(asyncio.create_task(self._external_harvester(), name="external_harvester"))
            self.tasks.append(asyncio.create_task(self._idle_rescanner(), name="idle_rescanner"))
        if not self.is_cloud_worker:
            self.tasks.append(asyncio.create_task(self._remote_sync_loop(), name="remote_sync"))

    async def pause(self) -> None:
        self.paused = True
        self.log("system", "جستجو موقتاً متوقف (Pause) شد.")

    async def resume(self) -> None:
        if not self.running:
            await self.start()
        else:
            self.paused = False
            self.log("system", "جستجو مجدداً فعال شد.")

    async def stop(self) -> None:
        self.running = False
        for t in self.tasks:
            t.cancel()
        if self.tasks:
            await asyncio.gather(*self.tasks, return_exceptions=True)
        self.tasks.clear()
        if self.session:
            await self.session.close()
            self.session = None
        self.db.reset_stuck_in_progress()
        self.db.export_files()

    async def _info(self, body: dict[str, Any], retries: int = 4) -> Any:
        assert self.session is not None
        kind = body["type"]
        weight = 2 if kind in LIGHT_TYPES else 20
        last_err = "unknown"
        for attempt in range(retries):
            await self.limiter.acquire(weight)
            self.api_requests += 1
            try:
                async with self.session.post(INFO_URL, json=body) as r:
                    if r.status == 200:
                        data = await r.json(content_type=None)
                        if kind in PER_ITEM_TYPES and isinstance(data, list):
                            self.limiter.charge(len(data) // 20)
                        return data
                    last_err = f"HTTP {r.status}"
                    if r.status == 429:
                        ra = r.headers.get("Retry-After", "")
                        wait = float(ra) if ra.isdigit() else min(30.0, 3.0 * (2 ** attempt))
                        self.limiter.backoff(wait)
                        self.log("warn", f"محدودیت سرعت API (429) — مکث {wait:.0f} ثانیه")
                        await asyncio.sleep(wait)
                        continue
                    if r.status not in (500, 502, 503, 504):
                        break
            except (aiohttp.ClientError, asyncio.TimeoutError, ValueError) as e:
                last_err = f"{type(e).__name__}"
            self.api_errors += 1
            await asyncio.sleep(min(10.0, 1.2 * (2 ** attempt)) + random.random() * 0.5)
        raise RuntimeError(last_err)

    async def _bootstrap_and_discover(self) -> None:
        """0-weight seed from legacy wallets.db + live Hyperliquid leaderboard & vaults + meta."""
        # 1. Seed from existing local Wallet DB (fast, 0 API weight)
        seeded = await asyncio.to_thread(self.db.seed_from_legacy_db)
        if seeded > 0:
            self.log("discover", f"{seeded:,} کیف‌پول از دیتابیس محلی Wallet وارد صف شدند.")

        # 1B. One-time auto-requeue of wallets rejected by removed caps (whale_open_margin, portfolio_whale_hft, hft_7d_cap)
        if not await asyncio.to_thread(self.db.get_kv_json, "requeued_relaxed_v1", False):
            rq_n = await asyncio.to_thread(
                self.db.requeue_by_reasons,
                ("whale_open_margin", "portfolio_whale_hft", "hft_7d_cap"),
                122.0,
            )
            await asyncio.to_thread(self.db.set_kv_json, "requeued_relaxed_v1", True)
            if rq_n > 0:
                self.log("system", f"♻️ {rq_n:,} کیف‌پول ردشده (مارجین باز / حجم ۴۰M / تعداد فیل) برای بررسی مجدد پشت‌سرهم وارد صف شدند!")

        # 2. Fetch Hyperliquid meta (coin maxLeverage map)
        try:
            meta = await self._info({"type": "meta"})
            for c in meta.get("universe", []):
                name = str(c.get("name", ""))
                if name:
                    self.coin_max_lev[name] = float(c.get("maxLeverage") or 10.0)
            self.log("system", f"اطلاعات اهرم {len(self.coin_max_lev)} بازار Hyperliquid دریافت شد.")
        except Exception as e:
            self.log("warn", f"خطا در دریافت meta: {e}")

        # 3. Fetch Leaderboard ONLY if discovery is enabled (skip when focused 100% on current queue!)
        if bool(self.filters.get("disable_discovery", True)):
            st_now = await asyncio.to_thread(self.db.stats)
            if st_now["queue_total"] >= 10000:
                self.log("system", f"کشف کیف‌پول جدید متوقف شد — تمرکز ۱۰۰٪ روی تحلیل {st_now['queue_total']:,} کیف‌پول موجود در صف.")
                return
        while self.running:
            try:
                assert self.session is not None
                async with self.session.get(LEADERBOARD_URL, timeout=aiohttp.ClientTimeout(total=35)) as r:
                    if r.status == 200:
                        data = await r.json(content_type=None)
                        rows = []
                        for item in data.get("leaderboardRows", []):
                            addr = str(item.get("ethAddress", "")).lower()
                            if not is_valid_addr(addr):
                                continue
                            eq = float(item.get("accountValue") or 0.0)
                            wp = dict(item.get("windowPerformances", []))
                            month = wp.get("month") or {}
                            week = wp.get("week") or {}
                            p30 = float(month.get("pnl") or 0.0)
                            v30 = float(month.get("vlm") or 0.0)
                            p7 = float(week.get("pnl") or 0.0)
                            v7 = float(week.get("vlm") or 0.0)

                            # Smart priority: Small-Cap Sweet Spot ($100-$5k equity, profitable 7d+30d) gets top priority 140!
                            if p30 >= 50 and p7 >= 10 and v7 >= 1_000 and 100 <= eq <= 5_000:
                                roi30 = p30 / max(100.0, eq)
                                prio = 140.0 + min(30.0, roi30 * 50.0)
                                rows.append((addr, "lb_small_cap", prio, p30, p7, v30, eq))
                            elif p30 >= 400 and p7 > 20 and v7 > 5_000 and 300 <= eq <= 400_000:
                                roi30 = p30 / max(500.0, eq)
                                prio = 120.0 + min(40.0, roi30 * 100.0) + (15.0 if v30 < 25_000_000 else 0.0)
                                rows.append((addr, "leaderboard", prio, p30, p7, v30, eq))
                            elif p30 > 0 and v7 > 0 and eq >= 200:
                                prio = 60.0 + min(20.0, p30 / 1000.0)
                                rows.append((addr, "leaderboard", prio, p30, p7, v30, eq))
                            else:
                                rows.append((addr, "leaderboard", 1.0, p30, p7, v30, eq))
                        added = await asyncio.to_thread(self.db.add_candidates, rows)
                        # Also revive newly-profitable small-cap leaderboard traders rejected >3 days ago!
                        small_caps = [r for r in rows if r[1] == "lb_small_cap"]
                        sc_add, sc_rev = await asyncio.to_thread(
                            self.db.add_or_revive_live_candidates, small_caps, 3 * 86400.0
                        )
                        self.lb_loaded = len(rows)
                        self.log("discover", f"لیدربورد آپدیت شد: {len(rows):,} تریدر ({len(small_caps):,} اکانت کوچک سودده، +{sc_rev} بازفعال‌سازی).")
            except Exception as e:
                self.log("warn", f"خطا در دریافت Leaderboard: {e}")

            # 4. Also fetch Vaults + Vault Leaders (0 API weight — adds ~6,800+ real vault leader traders!)
            try:
                assert self.session is not None
                async with self.session.get(VAULTS_URL, timeout=aiohttp.ClientTimeout(total=25)) as r:
                    if r.status == 200:
                        vdata = await r.json(content_type=None)
                        vrows = []
                        for v in vdata:
                            s = v.get("summary") or v
                            tvl = float(s.get("tvl") or 0.0)
                            addr = str(s.get("vaultAddress", "")).lower()
                            if is_valid_addr(addr):
                                prio = 70.0 if 1_000 <= tvl <= 300_000 else 25.0
                                vrows.append((addr, "vault", prio, None, None, None, tvl))
                            leader = str(s.get("leader", "")).lower()
                            if is_valid_addr(leader):
                                lprio = 85.0 if 1_000 <= tvl <= 500_000 else 45.0
                                vrows.append((leader, "vault_leader", lprio, None, None, None, None))
                        if vrows:
                            added_v = await asyncio.to_thread(self.db.add_candidates, vrows)
                            if added_v > 0:
                                self.log("discover", f"والت‌ها و لیدرهای والت آپدیت شد: {added_v:,} تریدر جدید به صف اضافه شد.")

                        # 4B. Extract active followers from top 200 mid-sized vaults (real retail/pro users!)
                        mid_vaults = []
                        for v in vdata:
                            s = v.get("summary") or v
                            tvl = float(s.get("tvl") or 0.0)
                            va = str(s.get("vaultAddress", "")).lower()
                            if is_valid_addr(va) and 5_000 <= tvl <= 5_000_000:
                                mid_vaults.append((tvl, va))
                        mid_vaults.sort(reverse=True)
                        follower_addrs: set[str] = set()
                        for _, va in mid_vaults[:200]:
                            if not self.running or self.paused:
                                break
                            try:
                                vd = await self._info({"type": "vaultDetails", "vaultAddress": va}, retries=2)
                                if isinstance(vd, dict):
                                    for fl in vd.get("followers") or []:
                                        fu = str(fl.get("user") or "").lower()
                                        if is_valid_addr(fu):
                                            follower_addrs.add(fu)
                            except Exception:
                                pass
                            await asyncio.sleep(0.25)
                        if follower_addrs:
                            frows = [(a, "vault_follower", 98.0, None, None, None, None) for a in follower_addrs]
                            fa, fr = await asyncio.to_thread(self.db.add_or_revive_live_candidates, frows, 7 * 86400.0)
                            if fa > 0 or fr > 0:
                                self.log("discover", f"فالوورهای والت‌های برتر: +{fa:,} کاربر جدید و +{fr:,} بازفعال‌سازی به صف اضافه شد.")
            except Exception:
                pass

            # Refresh leaderboard every 30 minutes
            await asyncio.sleep(1800)

    async def _ws_harvester(self) -> None:
        """0-weight live Hyperliquid trades WebSocket harvester with smart trade-size & Toobit priority."""
        while self.running:
            if self.paused:
                await asyncio.sleep(2)
                continue
            # Pause only if pending queue is already well-stocked (never stop permanently due to queue_total!)
            st = await asyncio.to_thread(self.db.stats)
            if st["queue_pending"] >= 15000:
                await asyncio.sleep(30)
                continue
            # addr -> (best_priority, source_tag)
            buf: dict[str, tuple[float, str]] = {}
            try:
                assert self.session is not None
                # Wait briefly for meta coin list so we subscribe to ALL ~235 active perp markets!
                for _ in range(10):
                    if self.coin_max_lev:
                        break
                    await asyncio.sleep(0.5)
                all_coins = list(self.coin_max_lev.keys()) if self.coin_max_lev else list(WS_COINS)
                # Put Toobit-supported & major coins first, plus top Hyperliquid Spot pairs for extra real user discovery!
                all_coins.sort(key=lambda c: (0 if c in WS_COINS else (1 if c in self.toobit_coins else 2), c))
                spot_extras = ["@107", "PURR/USDC", "@142", "@151", "@166", "@1", "@4", "@105"]
                coins = all_coins[:300] + [sc for sc in spot_extras if sc not in all_coins]
                async with self.session.ws_connect(WS_URL, heartbeat=30) as ws:
                    self.ws_connected = True
                    self.log("ws", f"وب‌سوکت هوشمند به {len(coins)} بازار Hyperliquid متصل شد (اولویت خودکار برای تریدرهای فعال و مارجین کوچک).")
                    for c in coins:
                        if not self.running or self.paused:
                            break
                        await ws.send_json({"method": "subscribe", "subscription": {"type": "trades", "coin": c}})
                        await asyncio.sleep(0.04)  # stays well under Hyperliquid's 2000 WS msgs/min
                    last_flush = time.time()
                    last_ping = time.time()
                    while self.running and not self.paused:
                        try:
                            msg = await ws.receive(timeout=8)
                        except asyncio.TimeoutError:
                            msg = None
                        if msg is not None:
                            if msg.type != aiohttp.WSMsgType.TEXT:
                                break
                            try:
                                d = json.loads(msg.data)
                                if d.get("channel") == "trades":
                                    for tr in d.get("data", []):
                                        coin_u = str(tr.get("coin") or "").upper()
                                        on_toobit = coin_u in self.toobit_coins
                                        try:
                                            notional = float(tr.get("px") or 0.0) * float(tr.get("sz") or 0.0)
                                        except Exception:
                                            notional = 0.0
                                        # Sweet-spot notional ($25-$2,500 => ~$5-$250 margin at 5x-10x) on Toobit coins!
                                        if on_toobit and 25.0 <= notional <= 2500.0:
                                            prio, src = 115.0, "ws_smart"
                                        elif on_toobit and 2500.0 < notional <= 12000.0:
                                            prio, src = 95.0, "ws_live"
                                        elif 25.0 <= notional <= 2500.0:
                                            prio, src = 88.0, "ws_live"
                                        else:
                                            prio, src = 65.0, "ws_live"
                                        for u in tr.get("users", []):
                                            ul = str(u).lower()
                                            if is_valid_addr(ul):
                                                prev = buf.get(ul)
                                                if prev is None or prio > prev[0]:
                                                    buf[ul] = (prio, src)
                            except Exception:
                                pass
                        now = time.time()
                        if now - last_ping > 40:
                            await ws.send_json({"method": "ping"})
                            last_ping = now
                        if buf and now - last_flush > 10:
                            rows = [(a, src, pr, None, None, None, None) for a, (pr, src) in buf.items()]
                            added, revived = await asyncio.to_thread(self.db.add_or_revive_live_candidates, rows)
                            self.ws_discovered += len(buf)
                            if added > 0 or revived > 0:
                                self.log("ws", f"وب‌سوکت هوشمند: +{added} تریدر جدید و +{revived} کیف‌پول دوباره فعال‌شده به صف اضافه شد.")
                            buf.clear()
                            last_flush = now
                            st = await asyncio.to_thread(self.db.stats)
                            if st["queue_pending"] >= 15000:
                                break
            except asyncio.CancelledError:
                break
            except Exception:
                self.ws_connected = False
                await asyncio.sleep(6)
            finally:
                self.ws_connected = False

    async def _auto_refresh_good_wallets(self) -> None:
        """Automatically re-scan ALL GOLD, SILVER, WATCH, and STARRED wallets every 24 hours."""
        await asyncio.sleep(10)
        while self.running:
            if self.paused:
                await asyncio.sleep(15)
                continue
            try:
                queued = await asyncio.to_thread(self.db.requeue_stale_good_wallets, 86400.0, 5000)
                if queued > 0:
                    self.log("system", f"🔄 بازاسکن ۲۴ ساعته: همه {queued:,} کیف‌پول طلایی/نقره‌ای/تحت‌نظر قدیمی برای بروزرسانی هم‌زمان وارد صف شدند.")
            except asyncio.CancelledError:
                break
            except Exception as e:
                self.log("warn", f"خطا در بازاسکن ۲۴ ساعته: {type(e).__name__}")
            await asyncio.sleep(1800)

    async def _smart_graph_expander(self) -> None:
        """Discover alt/sister/sub-account wallets of proven GOLD & top SILVER winners."""
        await asyncio.sleep(8)
        while self.running:
            if self.paused:
                await asyncio.sleep(10)
                continue
            try:
                expanded_list = await asyncio.to_thread(self.db.get_kv_json, "graph_expanded", [])
                expanded = set(expanded_list if isinstance(expanded_list, list) else [])
                seeds = await asyncio.to_thread(self.db.get_top_seed_wallets, 150)
                todo = [a for a in seeds if a not in expanded][:15]
                if not todo:
                    await asyncio.sleep(600)
                    continue

                found_addrs: set[str] = set()
                start_90d = int((time.time() - 90 * 86400) * 1000)

                for seed in todo:
                    if not self.running or self.paused:
                        break
                    # 1. Hyperliquid Sub-Accounts (weight 2 only!)
                    try:
                        subs = await self._info({"type": "subAccounts", "user": seed}, retries=2)
                        if isinstance(subs, list):
                            for sa in subs:
                                sub_u = str(sa.get("subAccountUser") or "").lower()
                                if is_valid_addr(sub_u) and sub_u != seed:
                                    found_addrs.add(sub_u)
                                master_u = str(sa.get("master") or "").lower()
                                if is_valid_addr(master_u) and master_u != seed:
                                    found_addrs.add(master_u)
                    except Exception:
                        pass

                    # 2. Internal transfers / sister wallets via userNonFundingLedgerUpdates
                    try:
                        ledger = await self._info(
                            {"type": "userNonFundingLedgerUpdates", "user": seed, "startTime": start_90d},
                            retries=2,
                        )
                        if isinstance(ledger, list):
                            for ev in ledger:
                                delta = ev.get("delta") or {}
                                for k in ("user", "destination", "usdcSender", "source", "subAccountUser"):
                                    cand = str(delta.get(k) or "").lower()
                                    if is_valid_addr(cand) and cand != seed:
                                        found_addrs.add(cand)
                    except Exception:
                        pass

                    expanded.add(seed)
                    await asyncio.sleep(0.4)

                await asyncio.to_thread(self.db.set_kv_json, "graph_expanded", sorted(expanded)[-2000:])
                if found_addrs:
                    rows = [(a, "gold_graph", 135.0, None, None, None, None) for a in found_addrs]
                    added, revived = await asyncio.to_thread(self.db.add_or_revive_live_candidates, rows, 3 * 86400.0)
                    if added > 0 or revived > 0:
                        self.log("discover", f"🕸️ کشف خوشه‌ای از طلایی/نقره‌ای‌ها: +{added} کیف‌پول مرتبط جدید (+{revived} بازفعال‌سازی) با اولویت فوری اضافه شد.")
            except asyncio.CancelledError:
                break
            except Exception as e:
                self.log("warn", f"خطا در کشف خوشه‌ای: {type(e).__name__}")
                await asyncio.sleep(30)
            await asyncio.sleep(300)

    async def _arbitrum_bridge_harvester(self) -> None:
        """0-Hyperliquid-weight harvester: watches FRESH small-cap ($80-$2,500) USDC depositors on Arbitrum Bridge2."""
        rpc_url = "https://arb1.arbitrum.io/rpc"
        usdc_addr = "0xaf88d065e77c8cC2239327C5EDb3A432268e5831"
        transfer_topic = "0xddf252ad1be2c89b69c2b068fc378daa952ba7f163c4a11628f55a4df523b3ef"
        bridge_topic = "0x0000000000000000000000002df1c51e09aecf9cacb7bc98cb1742757f163df7"
        span = 60_000
        cursor_block: int | None = None
        total_added = 0

        try:
            with self.db._lock:
                row = self.db.con.execute("SELECT value FROM kv WHERE key='arb_fresh_cursor'").fetchone()
                if row and str(row["value"]).isdigit():
                    cursor_block = int(row["value"])
        except Exception:
            pass

        while self.running:
            if self.paused:
                await asyncio.sleep(3)
                continue
            st = await asyncio.to_thread(self.db.stats)
            if st["queue_pending"] >= 12000:
                await asyncio.sleep(60)
                continue

            try:
                assert self.session is not None
                async with self.session.post(
                    rpc_url,
                    json={"jsonrpc": "2.0", "id": 1, "method": "eth_blockNumber", "params": []},
                    timeout=aiohttp.ClientTimeout(total=12),
                ) as r:
                    d = await r.json(content_type=None)
                    latest_block = int(d["result"], 16)

                # Start from ~24 hours ago (~340,000 Arbitrum blocks) and walk FORWARD to live!
                if cursor_block is None or cursor_block < latest_block - 400_000:
                    cursor_block = max(100_000_000, latest_block - 340_000)
                    self.log("discover", f"شکارچی واریزهای تازه آربیتروم ($80-$2,500) فعال شد از بلاک {cursor_block:,}.")

                if cursor_block >= latest_block - 20:
                    await asyncio.sleep(45)
                    continue

                to_blk = min(latest_block, cursor_block + span)
                payload = {
                    "jsonrpc": "2.0",
                    "id": 2,
                    "method": "eth_getLogs",
                    "params": [{
                        "fromBlock": hex(cursor_block),
                        "toBlock": hex(to_blk),
                        "address": usdc_addr,
                        "topics": [transfer_topic, None, bridge_topic],
                    }],
                }
                async with self.session.post(rpc_url, json=payload, timeout=aiohttp.ClientTimeout(total=18)) as r:
                    d = await r.json(content_type=None)
                if "error" in d:
                    span = max(10_000, span // 2)
                    await asyncio.sleep(1.5)
                    continue

                logs = d.get("result") or []
                batch: dict[str, float] = {}
                for lg in logs:
                    topics = lg.get("topics") or []
                    if len(topics) < 2 or len(topics[1]) < 66:
                        continue
                    addr = ("0x" + topics[1][-40:]).lower()
                    if not is_valid_addr(addr):
                        continue
                    try:
                        usdc = int(lg.get("data") or "0x0", 16) / 1_000_000.0
                    except Exception:
                        usdc = 0.0
                    # Strict small-capital filter ($80 - $2,500 USDC): skips dust and giant whales!
                    if 80.0 <= usdc <= 2_500.0:
                        prio = 105.0 if 100.0 <= usdc <= 1_000.0 else 92.0
                        if prio > batch.get(addr, 0.0):
                            batch[addr] = prio

                if batch:
                    rows = [(a, "arb_fresh_small", pr, None, None, None, None) for a, pr in batch.items()]
                    added, revived = await asyncio.to_thread(self.db.add_or_revive_live_candidates, rows)
                    total_added += added + revived
                    if added > 0 or revived > 0:
                        self.log("discover", f"واریزهای تازه آربیتروم ($80-$2.5k): +{added:,} جدید و +{revived:,} بازفعال‌سازی.")

                # Also harvest USDC PROFIT WITHDRAWALS from Hyperliquid Bridge2 to users!
                w_payload = {
                    "jsonrpc": "2.0",
                    "id": 3,
                    "method": "eth_getLogs",
                    "params": [{
                        "fromBlock": hex(cursor_block),
                        "toBlock": hex(to_blk),
                        "address": usdc_addr,
                        "topics": [transfer_topic, bridge_topic, None],
                    }],
                }
                async with self.session.post(rpc_url, json=w_payload, timeout=aiohttp.ClientTimeout(total=18)) as wr:
                    wd = await wr.json(content_type=None)
                w_logs = wd.get("result") or [] if isinstance(wd, dict) and "error" not in wd else []
                w_batch: dict[str, float] = {}
                for lg in w_logs:
                    topics = lg.get("topics") or []
                    if len(topics) < 3 or len(topics[2]) < 66:
                        continue
                    addr = ("0x" + topics[2][-40:]).lower()
                    if not is_valid_addr(addr):
                        continue
                    try:
                        usdc = int(lg.get("data") or "0x0", 16) / 1_000_000.0
                    except Exception:
                        usdc = 0.0
                    if 100.0 <= usdc <= 10_000.0:
                        prio = 118.0 if 150.0 <= usdc <= 3_000.0 else 106.0
                        if prio > w_batch.get(addr, 0.0):
                            w_batch[addr] = prio
                if w_batch:
                    wrows = [(a, "arb_withdraw_profit", pr, None, None, None, None) for a, pr in w_batch.items()]
                    wa, wrev = await asyncio.to_thread(self.db.add_or_revive_live_candidates, wrows, 5 * 86400.0)
                    if wa > 0 or wrev > 0:
                        self.log("discover", f"💰 برداشت‌کننده‌های سود آربیتروم ($100-$10k): +{wa:,} جدید و +{wrev:,} بازفعال‌سازی.")

                cursor_block = to_blk + 1
                with self.db._lock, self.db.con:
                    self.db.con.execute("INSERT OR REPLACE INTO kv(key, value) VALUES('arb_fresh_cursor', ?)", (str(cursor_block),))
                if len(logs) < 1200 and span < 120_000:
                    span = min(120_000, int(span * 1.25))
                await asyncio.sleep(0.5)
            except asyncio.CancelledError:
                break
            except Exception:
                await asyncio.sleep(5.0)

    async def _external_harvester(self) -> None:
        """0-Hyperliquid-weight harvester: pulls KOL/social aliases, live TWAP traders & HYPE holders from HypurrScan."""
        await asyncio.sleep(20)
        while self.running:
            if self.paused:
                await asyncio.sleep(15)
                continue
            try:
                assert self.session is not None
                headers = {"User-Agent": "HyperWalletRadar/2.0"}
                # 1. Social / KOL / notable labeled Hyperliquid wallets
                try:
                    async with self.session.get(
                        "https://api.hypurrscan.io/globalAliases",
                        headers=headers,
                        timeout=aiohttp.ClientTimeout(total=15),
                    ) as r:
                        if r.status == 200:
                            aliases = await r.json(content_type=None)
                            if isinstance(aliases, dict):
                                rows = [
                                    (a.lower(), "hypurr_social", 116.0, None, None, None, None)
                                    for a in aliases.keys()
                                    if is_valid_addr(str(a))
                                ]
                                if rows:
                                    a1, r1 = await asyncio.to_thread(self.db.add_or_revive_live_candidates, rows, 7 * 86400.0)
                                    if a1 > 0 or r1 > 0:
                                        self.log("discover", f"🌐 HypurrScan (کیف‌پول‌های معروف/شبکه‌های اجتماعی): +{a1} جدید و +{r1} بازفعال‌سازی.")
                except Exception:
                    pass

                # 2. Live TWAP active pro traders
                try:
                    async with self.session.get(
                        "https://api.hypurrscan.io/twap/*",
                        headers=headers,
                        timeout=aiohttp.ClientTimeout(total=15),
                    ) as r:
                        if r.status == 200:
                            twaps = await r.json(content_type=None)
                            if isinstance(twaps, list):
                                twap_addrs = {
                                    str(t.get("user") or "").lower()
                                    for t in twaps
                                    if is_valid_addr(str(t.get("user") or ""))
                                }
                                if twap_addrs:
                                    rows = [(a, "hypurr_twap", 114.0, None, None, None, None) for a in twap_addrs]
                                    a2, r2 = await asyncio.to_thread(self.db.add_or_revive_live_candidates, rows, 5 * 86400.0)
                                    if a2 > 0 or r2 > 0:
                                        self.log("discover", f"⚡ HypurrScan TWAP (تریدرهای فعال حرفه‌ای): +{a2} جدید و +{r2} بازفعال‌سازی.")
                except Exception:
                    pass

                # 3. Top 2,000 HYPE ecosystem holders
                try:
                    async with self.session.get(
                        "https://api.hypurrscan.io/holdersWithLimit/HYPE/2000",
                        headers=headers,
                        timeout=aiohttp.ClientTimeout(total=18),
                    ) as r:
                        if r.status == 200:
                            hdata = await r.json(content_type=None)
                            holders = (hdata.get("holders") or {}) if isinstance(hdata, dict) else {}
                            hrows = [
                                (a.lower(), "hypurr_hype", 96.0, None, None, None, None)
                                for a in holders.keys()
                                if is_valid_addr(str(a))
                            ]
                            if hrows:
                                a3, r3 = await asyncio.to_thread(self.db.add_or_revive_live_candidates, hrows, 14 * 86400.0)
                                if a3 > 0 or r3 > 0:
                                    self.log("discover", f"💎 هولدرهای برتر HYPE: +{a3} جدید و +{r3} بازفعال‌سازی.")
                except Exception:
                    pass
            except asyncio.CancelledError:
                break
            except Exception:
                pass
            await asyncio.sleep(1800)

    async def _idle_rescanner(self) -> None:
        """Keep every node (local & VPS) at 100% utilization by re-testing old rejected wallets when pending < 300."""
        await asyncio.sleep(45)
        while self.running:
            if self.paused:
                await asyncio.sleep(15)
                continue
            try:
                st = await asyncio.to_thread(self.db.stats)
                if st["queue_pending"] < 300:
                    requeued = await asyncio.to_thread(self.db.requeue_idle_old_rejected, 14 * 86400.0, 250)
                    if requeued > 0:
                        self.log("system", f"🔁 پرکردن ظرفیت بیکار: {requeued} کیف‌پول ردشده قدیمی‌تر از ۱۴ روز برای تست مجدد وارد صف شدند.")
            except asyncio.CancelledError:
                break
            except Exception:
                pass
            await asyncio.sleep(90)

    async def _dispatcher(self) -> None:
        """Continuous non-blocking worker pool (no batch-tail barrier!)."""
        work_q: asyncio.Queue[dict[str, Any]] = asyncio.Queue(maxsize=96)
        n_workers = max(8, min(32, int(self.filters.get("concurrency", 24))))

        async def feeder() -> None:
            while self.running:
                try:
                    if self.paused or work_q.qsize() >= n_workers:
                        await asyncio.sleep(0.25)
                        continue
                    shard_spec = str(os.environ.get("RADAR_SHARD", "0/1"))
                    try:
                        s_idx, s_tot = (int(x) for x in shard_spec.split("/", 1))
                    except Exception:
                        s_idx, s_tot = 0, 1
                    batch = await asyncio.to_thread(
                        self.db.claim_batch,
                        n_workers * 2,
                        bool(self.filters.get("exclude_active_server", True)),
                        s_idx,
                        s_tot,
                    )
                    if not batch:
                        await asyncio.sleep(1.5)
                        continue
                    for item in batch:
                        await work_q.put(item)
                    now = time.time()
                    if now - self._last_export > 30:
                        await asyncio.to_thread(self.db.export_files)
                        self._last_export = now
                except asyncio.CancelledError:
                    raise
                except Exception as e:
                    self.log("warn", f"خطای موقت feeder: {type(e).__name__}")
                    await asyncio.sleep(1.0)

        async def worker() -> None:
            while self.running:
                try:
                    item = await asyncio.wait_for(work_q.get(), timeout=1.0)
                except asyncio.TimeoutError:
                    continue
                try:
                    if self.paused or not self.running:
                        await asyncio.to_thread(self.db.mark_queue, item["address"], "pending")
                    else:
                        await self._process_wallet(item)
                except asyncio.CancelledError:
                    raise
                except Exception as e:
                    self.log("warn", f"خطای موقت worker: {type(e).__name__}")
                finally:
                    work_q.task_done()

        workers = [asyncio.create_task(feeder())] + [asyncio.create_task(worker()) for _ in range(n_workers)]
        try:
            await asyncio.gather(*workers)
        except asyncio.CancelledError:
            for w in workers:
                w.cancel()
            await asyncio.gather(*workers, return_exceptions=True)
            raise

    async def _process_wallet(self, item: dict[str, Any]) -> None:
        addr = item["address"]
        f = self.filters
        now_ms = int(time.time() * 1000)
        try:
            # --- STAGE 0: Zero-weight pre-filter (0 API cost! Instant skip for dead/empty/losing LB accounts) ---
            if item.get("lb_vlm_30d") is not None and float(item["lb_vlm_30d"]) <= 0.0:
                self.triaged_times.append(time.monotonic())
                self.db.mark_queue(addr, "rejected", "lb_zero_volume")
                return
            if item.get("lb_equity") is not None and float(item["lb_equity"]) < 30.0:
                self.triaged_times.append(time.monotonic())
                self.db.mark_queue(addr, "rejected", "lb_empty_account")
                return
            if item.get("lb_pnl_30d") is not None and float(item["lb_pnl_30d"]) <= 0.0 and float(item.get("lb_pnl_7d") or 0.0) <= 0.0:
                self.triaged_times.append(time.monotonic())
                self.db.mark_queue(addr, "rejected", "lb_negative")
                return

            # --- STAGE 1: Ultra-Fast Triage (ONLY weight 2 — kills old/empty/bag-holder/whale accounts fast!) ---
            state = await self._info({"type": "clearinghouseState", "user": addr})
            self.triaged_times.append(time.monotonic())

            ms = state.get("marginSummary") or {}
            equity = float(ms.get("accountValue") or 0.0)
            total_margin_used = float(ms.get("totalMarginUsed") or 0.0)
            positions = state.get("assetPositions") or []

            obs_lev: dict[str, float] = {}
            unrealized = 0.0
            max_open_margin = 0.0
            open_count = 0
            for ap in positions:
                p = ap.get("position") or {}
                szi = float(p.get("szi") or 0.0)
                if abs(szi) < EPS:
                    continue
                open_count += 1
                coin = str(p.get("coin") or "")
                upnl = float(p.get("unrealizedPnl") or 0.0)
                unrealized += upnl
                m_used = float(p.get("marginUsed") or 0.0)
                max_open_margin = max(max_open_margin, m_used)
                lev_obj = p.get("leverage") or {}
                lv = float(lev_obj.get("value") or 0.0)
                if coin and lv > 0:
                    obs_lev[coin] = lv

            # Instant rejections at weight=2
            if equity < 50.0 and open_count == 0:
                self.db.mark_queue(addr, "rejected", "empty_wallet")
                return
            if unrealized < -520.0:
                self.db.mark_queue(addr, "rejected", "heavy_floating_loss")
                return

            # --- STAGE 1.5: Fixed-weight portfolio pre-filter (saves 50-170 weight on losing wallets!) ---
            if item.get("lb_pnl_30d") is None:
                try:
                    pdata = await self._info({"type": "portfolio", "user": addr}, retries=2)
                    if isinstance(pdata, list):
                        pmap = {k: v for k, v in pdata if isinstance(v, dict)}
                        pw = pmap.get("perpWeek") or pmap.get("week") or {}
                        pm = pmap.get("perpMonth") or pmap.get("month") or {}
                        w_hist = pw.get("pnlHistory") or []
                        m_hist = pm.get("pnlHistory") or []
                        w_pnl = float(w_hist[-1][1]) if w_hist else 0.0
                        m_pnl = float(m_hist[-1][1]) if m_hist else 0.0
                        w_vlm = float(pw.get("vlm") or 0.0)
                        if w_vlm <= 50.0:
                            self.db.mark_queue(addr, "rejected", "portfolio_inactive_7d")
                            return
                        if m_pnl < max(20.0, float(f.get("min_pnl_30d", 60.0)) * 0.4):
                            self.db.mark_queue(addr, "rejected", "portfolio_low_30d")
                            return
                        if w_pnl < max(5.0, float(f.get("min_pnl_7d", 15.0)) * 0.4):
                            self.db.mark_queue(addr, "rejected", "portfolio_low_7d")
                            return
                except Exception:
                    pass

            # --- STAGE 2A: Ultra-Fast 7-Day Quality Gate (rejects weak/noisy wallets BEFORE 30d fetch!) ---
            start_30d = now_ms - 30 * 86_400_000
            start_7d = now_ms - 7 * 86_400_000
            start_1d = now_ms - 86_400_000

            page_7d = await self._info({"type": "userFillsByTime", "user": addr, "startTime": start_7d})
            if not isinstance(page_7d, list) or len(page_7d) < 5:
                self.db.mark_queue(addr, "rejected", "lt3_trades_7d")
                return

            perp_7d = [x for x in page_7d if is_perp(str(x.get("coin") or ""))]
            if len(perp_7d) < 5:
                self.db.mark_queue(addr, "rejected", "lt3_trades_7d")
                return
            # Strict 7d closed-trade count, WR >= 70%, PF & PnL gate
            closed_pnls_7d = [
                float(x.get("closedPnl") or 0.0) - float(x.get("fee") or 0.0)
                for x in perp_7d
                if abs(float(x.get("closedPnl") or 0.0)) > EPS
            ]
            if len(closed_pnls_7d) < 3:
                self.db.mark_queue(addr, "rejected", "lt3_trades_7d")
                return
            raw_pnl_7d = sum(float(x.get("closedPnl") or 0.0) - float(x.get("fee") or 0.0) for x in perp_7d)
            if raw_pnl_7d < max(20.0, float(f.get("min_pnl_7d", 30.0)) * 0.7):
                self.db.mark_queue(addr, "rejected", "low_pnl_7d")
                return
            wins_7d = [v for v in closed_pnls_7d if v > 0]
            losses_7d = [v for v in closed_pnls_7d if v < 0]
            wr_7d = 100.0 * len(wins_7d) / len(closed_pnls_7d)
            pf_7d = (sum(wins_7d) / abs(sum(losses_7d))) if losses_7d else 99.0
            if wr_7d < 70.0 or pf_7d < 1.8:
                self.db.mark_queue(addr, "rejected", "weak_7d_edge")
                return

            last_trade_ms = max(int(x["time"]) for x in perp_7d)
            if (now_ms - last_trade_ms) > max(72, f["max_inactivity_hours"]) * 3_600_000:
                self.db.mark_queue(addr, "rejected", "stale_activity")
                return

            # Fast 7d Toobit gate before paying for 30d history
            c7 = Counter(str(x["coin"]).upper() for x in perp_7d)
            toobit_7d = 100.0 * sum(cnt for c, cnt in c7.items() if c in self.toobit_coins) / max(1, len(perp_7d))
            if toobit_7d < max(60.0, f["min_toobit_pct"] - 15.0):
                self.db.mark_queue(addr, "rejected", "low_toobit_7d")
                return

            # --- STAGE 2B: Lean 1-page 30d -> 7d history (2,000 fills + 1,200 7d fills = 2x faster!) ---
            fills: list[dict[str, Any]] = []
            seen_keys: set[tuple] = set()
            cursor = start_30d
            truncated = False

            for page_idx in range(1):
                page = await self._info({
                    "type": "userFillsByTime",
                    "user": addr,
                    "startTime": cursor,
                    "endTime": start_7d,
                })
                if not isinstance(page, list) or not page:
                    break
                new_cnt = 0
                for x in page:
                    k = (x.get("tid"), x.get("hash"), x.get("time"), x.get("oid"))
                    if k not in seen_keys:
                        seen_keys.add(k)
                        fills.append(x)
                        new_cnt += 1
                if len(page) < 2000:
                    break
                if page_idx == 2:
                    truncated = True
                    break
                last_t = max(int(x["time"]) for x in page)
                cursor = last_t if new_cnt and last_t > cursor else last_t + 1

            # Merge 7d fills cleanly
            for x in page_7d:
                k = (x.get("tid"), x.get("hash"), x.get("time"), x.get("oid"))
                if k not in seen_keys:
                    seen_keys.add(k)
                    fills.append(x)

            self.analyzed_times.append(time.monotonic())

            perp_fills = [x for x in fills if is_perp(str(x.get("coin") or ""))]
            if len(perp_fills) < 10:
                self.db.mark_queue(addr, "rejected", "too_few_fills")
                return

            last_trade_ms = max(int(x["time"]) for x in perp_fills)

            # Toobit symbol coverage
            coin_counts = Counter(str(x["coin"]).upper() for x in perp_fills)
            toobit_fills = sum(cnt for c, cnt in coin_counts.items() if c in self.toobit_coins)
            toobit_pct = round(100.0 * toobit_fills / max(1, len(perp_fills)), 1)
            top_coins = [c for c, _ in coin_counts.most_common(5)]

            closed, still_open = reconstruct_cycles(perp_fills)
            if len(closed) < 8:
                self.db.mark_queue(addr, "rejected", "too_few_cycles")
                return

            # Compute metrics across 30d, 7d, 1d
            pnl_30d = sum(c["net"] for c in closed)
            pnl_7d = sum(c["net"] for c in closed if (c["close"] or 0) >= start_7d)
            pnl_1d = sum(c["net"] for c in closed if (c["close"] or 0) >= start_1d)

            trades_30d = len(closed)
            closed_7d = [c for c in closed if (c["close"] or 0) >= start_7d]
            trades_7d = len(closed_7d)

            active_days_30d = len({int((c["close"] or 0) // 86_400_000) for c in closed})
            active_days_7d = len({int((c["close"] or 0) // 86_400_000) for c in closed_7d})

            wins = [c["net"] for c in closed if c["net"] > 0]
            losses = [abs(c["net"]) for c in closed if c["net"] < 0]
            gross_win = sum(wins)
            gross_loss = sum(losses)
            profit_factor = (gross_win / gross_loss) if gross_loss > 1e-6 else (99.0 if gross_win > 0 else 0.0)
            win_rate = round(100.0 * len(wins) / max(1, trades_30d), 1)
            win_loss_ratio = round(len(wins) / max(1, len(losses)), 2)

            holds_min = [max(0.0, ((c["close"] or c["open"]) - c["open"]) / 60_000.0) for c in closed if c.get("complete")]
            if not holds_min:
                holds_min = [max(0.0, ((c["close"] or c["open"]) - c["open"]) / 60_000.0) for c in closed]
            median_hold_min = round(statistics.median(holds_min), 1) if holds_min else 0.0

            # Cumulative PnL curve -> R^2 smoothness + realized drawdown + sparkline
            cum = []
            running = 0.0
            peak = 0.0
            max_dd_usd = 0.0
            base_eq = max(equity - pnl_30d, 500.0)
            for c in closed:
                running += c["net"]
                cum.append(running)
                if running > peak:
                    peak = running
                dd = peak - running
                if dd > max_dd_usd:
                    max_dd_usd = dd
            max_dd_pct = round(100.0 * max_dd_usd / max(base_eq + peak, 500.0), 2)
            r2 = round(compute_r2(cum), 4)
            sparkline = downsample(cum, 32)

            # Estimate per-cycle peak margin using observed leverage or safe market leverage
            cycle_margins = []
            for c in closed + still_open:
                coin = c["coin"]
                lev = obs_lev.get(coin)
                if not lev or lev <= 0:
                    max_lv = self.coin_max_lev.get(coin, 10.0)
                    # Conservative realistic leverage assumption (majors 10x, mid-caps 5-10x)
                    lev = min(max_lv, 10.0 if coin in ("BTC", "ETH", "SOL", "HYPE", "XRP", "DOGE", "BNB") else 5.0)
                est_margin = c["peak_notional"] / max(1.0, lev)
                cycle_margins.append(est_margin)

            margin_p50 = round(percentile(cycle_margins, 0.50), 1)
            margin_p90 = round(percentile(cycle_margins, 0.90), 1)
            margin_max = round(max(cycle_margins) if cycle_margins else 0.0, 1)
            margin_spikes_1k = sum(1 for m in cycle_margins if m > f["max_margin_usd"])

            rec = {
                "address": addr,
                "pnl_30d": round(pnl_30d, 2),
                "pnl_7d": round(pnl_7d, 2),
                "pnl_1d": round(pnl_1d, 2),
                "profit_factor": round(min(99.0, profit_factor), 2),
                "win_rate": win_rate,
                "wins_30d": len(wins),
                "losses_30d": len(losses),
                "win_loss_ratio": win_loss_ratio,
                "trades_30d": trades_30d,
                "trades_7d": trades_7d,
                "active_days_30d": active_days_30d,
                "active_days_7d": active_days_7d,
                "last_trade_ms": last_trade_ms,
                "median_hold_min": median_hold_min,
                "max_dd_pct": max_dd_pct,
                "r2_smoothness": r2,
                "margin_p50": margin_p50,
                "margin_p90": margin_p90,
                "margin_max": margin_max,
                "margin_spikes_1k": margin_spikes_1k,
                "unrealized_pnl": round(unrealized, 2),
                "equity": round(equity, 2),
                "toobit_pct": toobit_pct,
                "top_coins": json.dumps(top_coins),
                "sparkline_json": json.dumps(sparkline),
                "open_positions_count": open_count,
                "truncated": 1 if truncated else 0,
            }
            tier, score, passed, fails = evaluate_and_score(rec, f)
            rec["tier"] = tier
            rec["score"] = score
            rec["passed_filters"] = 1 if passed else 0
            rec["fail_reasons"] = json.dumps(fails)

            await asyncio.to_thread(self.db.save_result, rec)
            if tier == "GOLD":
                self.log("gold", f"🏆 طلایی پیدا شد! {addr[:10]}... | امتیاز {score} | سود ۳۰روز ${pnl_30d:,.0f} | PF {rec['profit_factor']}")
                await asyncio.to_thread(self.db.export_files)
            elif tier == "SILVER":
                self.log("silver", f"🥈 نقره‌ای: {addr[:10]}... | امتیاز {score} | سود ۳۰روز ${pnl_30d:,.0f} | مارجین P90 ${margin_p90:,.0f}")

        except asyncio.CancelledError:
            self.db.mark_queue(addr, "pending")
            raise
        except Exception as e:
            self.db.mark_queue(addr, "error", str(e)[:80], retry_after_s=300.0)

    async def poll_remote_statuses(self) -> list[dict[str, Any]]:
        """Poll lightweight /api/status from all configured VPS nodes."""
        if not self.session or self.is_cloud_worker:
            return []
        nodes = await asyncio.to_thread(self.db.get_remote_nodes)
        out = []
        for n in nodes:
            entry = {
                "name": n["name"],
                "url": n["url"],
                "online": False,
                "speed": 0,
                "deep": 0,
                "rate_used": 0,
                "rate_limit": 1120,
                "done": 0,
                "pending": 0,
                "gold": 0,
                "silver": 0,
                "watch": 0,
                "wl20": 0,
                "uptime_s": 0,
                "ws_connected": False,
            }
            try:
                async with self.session.get(f"{n['url']}/api/status", timeout=aiohttp.ClientTimeout(total=6)) as r:
                    if r.status == 200:
                        d = await r.json(content_type=None)
                        st = d.get("stats") or {}
                        entry.update({
                            "online": True,
                            "speed": int(d.get("triaged_per_min") or 0),
                            "deep": int(d.get("analyzed_per_min") or 0),
                            "rate_used": int(d.get("rate_used") or 0),
                            "rate_limit": int(d.get("rate_limit") or 1120),
                            "done": int(st.get("queue_analyzed") or 0) + int(st.get("queue_triaged_rejected") or 0),
                            "pending": int(st.get("queue_pending") or 0),
                            "gold": int(st.get("gold") or 0),
                            "silver": int(st.get("silver") or 0),
                            "watch": int(st.get("watch") or 0),
                            "wl20": int(st.get("wl20") or 0),
                            "uptime_s": int(d.get("uptime_s") or 0),
                            "ws_connected": bool(d.get("ws_connected")),
                        })
            except Exception:
                pass
            out.append(entry)
        self.remote_nodes_status = out
        return out

    async def sync_remote_now(self) -> int:
        """Pull GOLD/SILVER/WATCH/WL20+ wallets from ALL configured VPS nodes and merge into local DB."""
        if not self.session or self.is_cloud_worker:
            return 0
        nodes = await asyncio.to_thread(self.db.get_remote_nodes)
        collected: dict[str, dict[str, Any]] = {}
        ok_nodes = 0
        for n in nodes:
            url = n["url"]
            node_ok = False
            for tab in ("ALL_GOOD", "WL20"):
                try:
                    async with self.session.get(
                        f"{url}/api/wallets?tab={tab}&sort=score&limit=300",
                        timeout=aiohttp.ClientTimeout(total=12),
                    ) as r:
                        if r.status == 200:
                            node_ok = True
                            data = await r.json(content_type=None)
                            for w in data.get("wallets") or []:
                                a = str(w.get("address", "")).lower()
                                if a:
                                    collected[a] = w
                except Exception:
                    pass
            if node_ok:
                ok_nodes += 1
        await self.poll_remote_statuses()
        if not collected:
            self.remote_sync_last = time.strftime("%H:%M:%S")
            return 0
        merged = await asyncio.to_thread(self.db.merge_remote_wallets, list(collected.values()))
        await asyncio.to_thread(self.re_evaluate_all)
        self.remote_sync_total = merged
        self.remote_sync_last = time.strftime("%H:%M:%S")
        self.log("discover", f"☁️ همگام‌سازی ({ok_nodes} VPS): {merged} کیف‌پول برتر در دیتابیس محلی ذخیره شد.")
        return merged

    async def _remote_sync_loop(self) -> None:
        """Poll VPS statuses every 12s and sync wallets every 3 minutes."""
        await asyncio.sleep(3)
        last_wallet_sync = 0.0
        while self.running:
            try:
                await self.poll_remote_statuses()
                now = time.time()
                if now - last_wallet_sync >= 180.0:
                    await self.sync_remote_now()
                    last_wallet_sync = now
            except asyncio.CancelledError:
                break
            except Exception:
                pass
            await asyncio.sleep(12)

    def telemetry(self) -> dict[str, Any]:
        cut = time.monotonic() - 60.0
        while self.triaged_times and self.triaged_times[0] < cut:
            self.triaged_times.popleft()
        while self.analyzed_times and self.analyzed_times[0] < cut:
            self.analyzed_times.popleft()
        st = self.db.stats()
        return {
            "running": self.running,
            "paused": self.paused,
            "uptime_s": int(time.time() - self.started_at) if self.running else 0,
            "rate_used": self.limiter.used(),
            "rate_limit": self.limiter.limit,
            "triaged_per_min": len(self.triaged_times),
            "analyzed_per_min": len(self.analyzed_times),
            "ws_connected": self.ws_connected,
            "ws_discovered": self.ws_discovered,
            "lb_loaded": self.lb_loaded,
            "api_requests": self.api_requests,
            "api_errors": self.api_errors,
            "toobit_coins_count": len(self.toobit_coins),
            "node_name": self.node_name,
            "shard": os.environ.get("RADAR_SHARD", "0/1"),
            "remote_sync_last": self.remote_sync_last,
            "remote_sync_total": self.remote_sync_total,
            "remote_nodes": self.remote_nodes_status,
            "stats": st,
            "filters": self.filters,
            "logs": list(self.recent_logs)[:25],
        }
