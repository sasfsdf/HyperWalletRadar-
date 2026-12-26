import tempfile, time
from pathlib import Path
from engine.analyzer import compute_r2, evaluate_and_score, reconstruct_cycles
from engine.config import DEFAULT_FILTERS, load_toobit_coins
from engine.db import RadarDB


def test_toobit_contracts_loaded():
    coins = load_toobit_coins()
    assert len(coins) >= 50
    assert "BTC" in coins and "HYPE" in coins and "ETH" in coins


def test_cycle_reconstruction_and_margin():
    t0 = 1798000000000
    fills = [
        {"coin": "HYPE", "side": "B", "sz": "10", "px": "70", "startPosition": "0", "fee": "0.3", "closedPnl": "0", "time": t0},
        {"coin": "HYPE", "side": "B", "sz": "20", "px": "70", "startPosition": "10", "fee": "0.6", "closedPnl": "0", "time": t0 + 60_000},
        {"coin": "HYPE", "side": "A", "sz": "30", "px": "72", "startPosition": "30", "fee": "0.9", "closedPnl": "60", "time": t0 + 3_600_000},
    ]
    closed, still_open = reconstruct_cycles(fills)
    assert len(closed) == 1 and len(still_open) == 0
    c = closed[0]
    assert abs(c["peak_notional"] - 2100.0) < 1e-6
    assert abs(c["net"] - (60.0 - 1.8)) < 1e-6


def test_r2_and_scoring_gold():
    xs = [i * 50.0 for i in range(1, 30)]
    assert compute_r2(xs) > 0.99
    now_ms = int(time.time() * 1000)
    rec = {
        "margin_p50": 280.0,
        "margin_p90": 650.0,
        "margin_spikes_1k": 2,
        "trades_30d": 120,
        "trades_7d": 35,
        "active_days_7d": 7,
        "last_trade_ms": now_ms - 3_600_000,
        "profit_factor": 12.5,
        "win_loss_ratio": 15.0,
        "pnl_30d": 4200.0,
        "pnl_7d": 950.0,
        "max_dd_pct": 2.4,
        "unrealized_pnl": -35.0,
        "median_hold_min": 54.0,
        "toobit_pct": 100.0,
        "r2_smoothness": 0.97,
    }
    tier, score, passed, fails = evaluate_and_score(rec, DEFAULT_FILTERS)
    assert passed and not fails
    assert tier == "GOLD" and score >= 85.0


def test_db_roundtrip():
    with tempfile.TemporaryDirectory() as td:
        db = RadarDB(Path(td) / "test.db")
        n = db.add_candidates([("0x" + "ab" * 20, "test", 100.0, 1000.0, 200.0, 50000.0, 10000.0)])
        assert n == 1
        batch = db.claim_batch(5)
        assert len(batch) == 1
        db.close()
