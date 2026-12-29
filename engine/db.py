"""High-performance WAL SQLite storage for HyperWallet Radar."""
from __future__ import annotations
import csv
import json
import sqlite3
import threading
import time
from pathlib import Path
from typing import Any

from .config import ACTIVE_SERVER_WALLETS, DB_PATH, DEFAULT_FILTERS, LEGACY_WALLET_DB, OUTPUT_DIR

SCHEMA = """
PRAGMA journal_mode=WAL;
PRAGMA synchronous=NORMAL;
PRAGMA temp_store=MEMORY;
PRAGMA cache_size=-32000;

CREATE TABLE IF NOT EXISTS queue (
    address TEXT PRIMARY KEY,
    source TEXT NOT NULL DEFAULT 'unknown',
    priority REAL NOT NULL DEFAULT 0.0,
    status TEXT NOT NULL DEFAULT 'pending',
    reason TEXT DEFAULT '',
    lb_pnl_30d REAL DEFAULT NULL,
    lb_pnl_7d REAL DEFAULT NULL,
    lb_vlm_30d REAL DEFAULT NULL,
    lb_equity REAL DEFAULT NULL,
    added_at REAL NOT NULL,
    checked_at REAL DEFAULT 0,
    next_check REAL DEFAULT 0
);
CREATE INDEX IF NOT EXISTS idx_queue_pick ON queue(status, priority DESC, next_check ASC);
CREATE INDEX IF NOT EXISTS idx_queue_source ON queue(source);

CREATE TABLE IF NOT EXISTS results (
    address TEXT PRIMARY KEY,
    tier TEXT NOT NULL,
    score REAL NOT NULL,
    passed_filters INTEGER NOT NULL DEFAULT 0,
    fail_reasons TEXT NOT NULL DEFAULT '[]',
    pnl_30d REAL NOT NULL DEFAULT 0,
    pnl_7d REAL NOT NULL DEFAULT 0,
    pnl_1d REAL NOT NULL DEFAULT 0,
    profit_factor REAL NOT NULL DEFAULT 0,
    win_rate REAL NOT NULL DEFAULT 0,
    wins_30d INTEGER NOT NULL DEFAULT 0,
    losses_30d INTEGER NOT NULL DEFAULT 0,
    win_loss_ratio REAL NOT NULL DEFAULT 0,
    trades_30d INTEGER NOT NULL DEFAULT 0,
    trades_7d INTEGER NOT NULL DEFAULT 0,
    active_days_30d INTEGER NOT NULL DEFAULT 0,
    active_days_7d INTEGER NOT NULL DEFAULT 0,
    last_trade_ms INTEGER NOT NULL DEFAULT 0,
    median_hold_min REAL NOT NULL DEFAULT 0,
    max_dd_pct REAL NOT NULL DEFAULT 0,
    r2_smoothness REAL NOT NULL DEFAULT 0,
    margin_p50 REAL NOT NULL DEFAULT 0,
    margin_p90 REAL NOT NULL DEFAULT 0,
    margin_max REAL NOT NULL DEFAULT 0,
    margin_spikes_1k INTEGER NOT NULL DEFAULT 0,
    unrealized_pnl REAL NOT NULL DEFAULT 0,
    equity REAL NOT NULL DEFAULT 0,
    toobit_pct REAL NOT NULL DEFAULT 0,
    top_coins TEXT NOT NULL DEFAULT '[]',
    sparkline_json TEXT NOT NULL DEFAULT '[]',
    open_positions_count INTEGER NOT NULL DEFAULT 0,
    truncated INTEGER NOT NULL DEFAULT 0,
    starred INTEGER NOT NULL DEFAULT 0,
    hidden INTEGER NOT NULL DEFAULT 0,
    analyzed_at REAL NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_results_tier ON results(tier, score DESC);
CREATE INDEX IF NOT EXISTS idx_results_score ON results(score DESC);

CREATE TABLE IF NOT EXISTS kv (
    key TEXT PRIMARY KEY,
    value TEXT NOT NULL
);
"""


class RadarDB:
    def __init__(self, path: Path = DB_PATH):
        self.path = path
        self._lock = threading.RLock()
        self.con = sqlite3.connect(str(path), timeout=30.0, check_same_thread=False)
        self.con.row_factory = sqlite3.Row
        self.con.executescript(SCHEMA)
        self.con.commit()

    def close(self) -> None:
        self.con.close()

    def get_filters(self) -> dict[str, Any]:
        row = self.con.execute("SELECT value FROM kv WHERE key='filters'").fetchone()
        merged = dict(DEFAULT_FILTERS)
        if row:
            try:
                saved = json.loads(row["value"])
                if isinstance(saved, dict):
                    merged.update(saved)
            except Exception:
                pass
        return merged

    def set_filters(self, updates: dict[str, Any]) -> dict[str, Any]:
        cur = self.get_filters()
        for k, v in updates.items():
            if k in DEFAULT_FILTERS:
                default_val = DEFAULT_FILTERS[k]
                try:
                    if isinstance(default_val, bool):
                        cur[k] = bool(v)
                    elif isinstance(default_val, int):
                        cur[k] = int(float(v))
                    elif isinstance(default_val, float):
                        cur[k] = float(v)
                    else:
                        cur[k] = v
                except Exception:
                    pass
        with self.con:
            self.con.execute(
                "INSERT OR REPLACE INTO kv(key, value) VALUES('filters', ?)",
                (json.dumps(cur),),
            )
        return cur

    def add_candidates(self, rows: list[tuple[str, str, float, float | None, float | None, float | None, float | None]]) -> int:
        """rows: [(address, source, priority, pnl30, pnl7, vlm30, equity), ...]"""
        if not rows:
            return 0
        now = time.time()
        with self._lock:
            before = self.con.total_changes
            with self.con:
                self.con.executemany(
                    """
                    INSERT INTO queue(address, source, priority, lb_pnl_30d, lb_pnl_7d, lb_vlm_30d, lb_equity, added_at)
                    VALUES(?, ?, ?, ?, ?, ?, ?, ?)
                    ON CONFLICT(address) DO UPDATE SET
                        priority = MAX(queue.priority, excluded.priority),
                        lb_pnl_30d = COALESCE(excluded.lb_pnl_30d, queue.lb_pnl_30d),
                        lb_pnl_7d = COALESCE(excluded.lb_pnl_7d, queue.lb_pnl_7d),
                        lb_vlm_30d = COALESCE(excluded.lb_vlm_30d, queue.lb_vlm_30d),
                        lb_equity = COALESCE(excluded.lb_equity, queue.lb_equity)
                    """,
                    [(a.lower(), s, p, p30, p7, v30, eq, now) for a, s, p, p30, p7, v30, eq in rows],
                )
            return max(0, self.con.total_changes - before)

    def add_or_revive_live_candidates(
        self,
        rows: list[tuple[str, str, float, float | None, float | None, float | None, float | None]],
        revive_after_s: float = 7 * 86400.0,
    ) -> tuple[int, int]:
        """Insert new live candidates AND revive previously inactive/empty rejected wallets seen trading again."""
        if not rows:
            return 0, 0
        now = time.time()
        revive_cutoff = now - revive_after_s
        revivable_reasons = (
            "empty_wallet",
            "lt3_trades_7d",
            "stale_activity",
            "low_7d_activity",
            "low_pnl_7d",
            "weak_7d_edge",
            "too_few_fills",
            "too_few_cycles",
        )
        added = 0
        revived = 0
        with self._lock:
            with self.con:
                for a, s, p, p30, p7, v30, eq in rows:
                    addr = a.lower()
                    cur = self.con.execute(
                        "SELECT status, reason, checked_at FROM queue WHERE address=?",
                        (addr,),
                    ).fetchone()
                    if cur is None:
                        self.con.execute(
                            """
                            INSERT INTO queue(address, source, priority, lb_pnl_30d, lb_pnl_7d, lb_vlm_30d, lb_equity, added_at)
                            VALUES(?, ?, ?, ?, ?, ?, ?, ?)
                            """,
                            (addr, s, p, p30, p7, v30, eq, now),
                        )
                        added += 1
                    elif (
                        cur["status"] == "rejected"
                        and (cur["reason"] or "") in revivable_reasons
                        and float(cur["checked_at"] or 0.0) <= revive_cutoff
                    ):
                        self.con.execute(
                            """
                            UPDATE queue
                            SET status='pending', source=?, priority=MAX(priority, ?), reason='revived_live', next_check=0
                            WHERE address=?
                            """,
                            (s, p, addr),
                        )
                        revived += 1
        return added, revived

    def get_kv_json(self, key: str, default: Any = None) -> Any:
        with self._lock:
            row = self.con.execute("SELECT value FROM kv WHERE key=?", (key,)).fetchone()
        if not row:
            return default
        try:
            return json.loads(row["value"])
        except Exception:
            return default

    def set_kv_json(self, key: str, value: Any) -> None:
        with self._lock, self.con:
            self.con.execute(
                "INSERT OR REPLACE INTO kv(key, value) VALUES(?, ?)",
                (key, json.dumps(value)),
            )

    def get_top_seed_wallets(self, limit: int = 120) -> list[str]:
        """Return GOLD and top SILVER wallet addresses for graph/subaccount expansion."""
        with self._lock:
            rows = self.con.execute(
                """
                SELECT address FROM results
                WHERE hidden = 0 AND tier IN ('GOLD', 'SILVER')
                ORDER BY CASE tier WHEN 'GOLD' THEN 2 ELSE 1 END DESC, score DESC
                LIMIT ?
                """,
                (limit,),
            ).fetchall()
        return [str(r["address"]).lower() for r in rows]

    def requeue_stale_good_wallets(self, max_age_s: float = 86400.0, limit: int = 5000) -> int:
        """Re-queue ALL GOLD, SILVER, WATCH, and STARRED wallets whose analysis is older than max_age_s (default 24h)."""
        now = time.time()
        cutoff = now - max_age_s
        with self._lock:
            rows = self.con.execute(
                """
                SELECT r.address, r.tier, r.starred
                FROM results r
                LEFT JOIN queue q ON q.address = r.address
                WHERE r.hidden = 0
                  AND (r.starred = 1 OR r.tier IN ('GOLD', 'SILVER', 'WATCH'))
                  AND r.analyzed_at < ?
                  AND (q.status IS NULL OR q.status NOT IN ('pending', 'in_progress'))
                ORDER BY r.starred DESC,
                         CASE r.tier WHEN 'GOLD' THEN 3 WHEN 'SILVER' THEN 2 ELSE 1 END DESC,
                         r.analyzed_at ASC
                LIMIT ?
                """,
                (cutoff, limit),
            ).fetchall()
            if not rows:
                return 0
            with self.con:
                for r in rows:
                    addr = str(r["address"]).lower()
                    if r["starred"] or r["tier"] == "GOLD":
                        prio = 125.0
                    elif r["tier"] == "SILVER":
                        prio = 112.0
                    else:
                        prio = 104.0
                    self.con.execute(
                        """
                        INSERT INTO queue(address, source, priority, status, reason, added_at, next_check)
                        VALUES(?, 'auto_refresh_24h', ?, 'pending', 'auto_refresh_24h', ?, 0)
                        ON CONFLICT(address) DO UPDATE SET
                            status='pending',
                            priority=MAX(queue.priority, excluded.priority),
                            reason='auto_refresh_24h',
                            next_check=0
                        """,
                        (addr, prio, now),
                    )
            return len(rows)

    def requeue_by_reasons(self, reasons: tuple[str, ...], priority: float = 122.0) -> int:
        """Re-queue all rejected wallets whose reject reason is in `reasons`."""
        if not reasons:
            return 0
        placeholders = ",".join("?" for _ in reasons)
        with self._lock, self.con:
            cur = self.con.execute(
                f"""
                UPDATE queue
                SET status='pending', priority=MAX(priority, ?), reason='recheck_relaxed', next_check=0
                WHERE status='rejected' AND reason IN ({placeholders})
                """,
                (priority, *reasons),
            )
            return cur.rowcount

    def requeue_idle_old_rejected(self, min_age_s: float = 14 * 86400.0, limit: int = 250) -> int:
        """When a node is idle (low pending queue), re-test old rejected wallets to catch newly profitable traders."""
        cutoff = time.time() - min_age_s
        reasons = (
            "stale_activity",
            "weak_7d_edge",
            "low_pnl_7d",
            "lt3_trades_7d",
            "portfolio_low_7d",
            "portfolio_low_30d",
            "empty_wallet",
        )
        placeholders = ",".join("?" for _ in reasons)
        with self._lock:
            rows = self.con.execute(
                f"""
                SELECT address FROM queue
                WHERE status='rejected' AND reason IN ({placeholders}) AND checked_at > 0 AND checked_at < ?
                ORDER BY checked_at ASC
                LIMIT ?
                """,
                (*reasons, cutoff, limit),
            ).fetchall()
            if not rows:
                return 0
            with self.con:
                self.con.executemany(
                    "UPDATE queue SET status='pending', priority=55.0, reason='idle_recheck', next_check=0 WHERE address=?",
                    [(r["address"],) for r in rows],
                )
            return len(rows)

    def seed_from_legacy_db(self) -> int:
        """Read-only seed from C:\\Users\\PC-Kosar\\Desktop\\Wallet\\data\\wallets.db (0 API weight!)."""
        if not LEGACY_WALLET_DB.exists():
            return 0
        already = self.con.execute("SELECT value FROM kv WHERE key='legacy_seeded'").fetchone()
        if already:
            return 0
        uri = f"file:{LEGACY_WALLET_DB.as_posix()}?mode=ro"
        batch = []
        try:
            src = sqlite3.connect(uri, uri=True, timeout=5.0)
            src.row_factory = sqlite3.Row
            # Prioritize previously promising / verified / screened wallets first!
            q = """
                SELECT address, status, priority
                FROM wallets
                ORDER BY
                    CASE status
                        WHEN 'qualified' THEN 5
                        WHEN 'fallback' THEN 4
                        WHEN 'near' THEN 3
                        WHEN 'screened' THEN 2
                        WHEN 'new' THEN 1
                        ELSE 0
                    END DESC,
                    priority DESC
            """
            for row in src.execute(q):
                addr = str(row["address"]).lower()
                st = str(row["status"] or "")
                pr = float(row["priority"] or 0.0)
                boost = {"qualified": 90.0, "fallback": 85.0, "near": 75.0, "screened": 45.0, "new": 15.0}.get(st, 2.0)
                batch.append((addr, f"legacy:{st}", boost + min(10.0, pr), None, None, None, None))
            src.close()
        except Exception:
            return 0

        added = self.add_candidates(batch)
        with self.con:
            self.con.execute("INSERT OR REPLACE INTO kv(key, value) VALUES('legacy_seeded', ?)", (str(int(time.time())),))
        return added

    def claim_batch(self, limit: int = 24, exclude_server: bool = True, shard_idx: int = 0, shard_total: int = 1) -> list[dict[str, Any]]:
        now = time.time()
        shard_sql = ""
        if shard_total > 1:
            hex_chars = "0123456789abcdef"
            mine = [c for i, c in enumerate(hex_chars) if (i % shard_total) == (shard_idx % shard_total)]
            if mine:
                quoted = ",".join(f"'{c}'" for c in mine)
                shard_sql = f" AND lower(substr(address, -1)) IN ({quoted})"
        with self._lock:
            rows = self.con.execute(
                f"""
                SELECT address, source, priority, lb_pnl_30d, lb_pnl_7d, lb_vlm_30d, lb_equity
                FROM queue
                WHERE (status = 'pending' OR (status = 'error' AND next_check <= ?)){shard_sql}
                ORDER BY priority DESC, added_at ASC
                LIMIT ?
                """,
                (now, limit + 15),
            ).fetchall()
            # Auto work-stealing: if this shard finished its half, help finish remaining queue from opposite end!
            if not rows and shard_sql:
                rows = self.con.execute(
                    """
                    SELECT address, source, priority, lb_pnl_30d, lb_pnl_7d, lb_vlm_30d, lb_equity
                    FROM queue
                    WHERE (status = 'pending' OR (status = 'error' AND next_check <= ?))
                    ORDER BY priority ASC, added_at DESC
                    LIMIT ?
                    """,
                    (now, limit + 15),
                ).fetchall()
            picked = []
            skipped_server = []
            for r in rows:
                addr = r["address"]
                if exclude_server and addr in ACTIVE_SERVER_WALLETS:
                    skipped_server.append(addr)
                    continue
                picked.append(dict(r))
                if len(picked) >= limit:
                    break
            if skipped_server:
                with self.con:
                    self.con.executemany(
                        "UPDATE queue SET status='rejected', reason='active_on_server', checked_at=? WHERE address=?",
                        [(now, a) for a in skipped_server],
                    )
            if picked:
                with self.con:
                    self.con.executemany(
                        "UPDATE queue SET status='in_progress', checked_at=? WHERE address=?",
                        [(now, p["address"]) for p in picked],
                    )
            return picked

    def reset_stuck_in_progress(self) -> int:
        with self._lock:
            with self.con:
                cur = self.con.execute("UPDATE queue SET status='pending' WHERE status='in_progress'")
                return cur.rowcount

    def mark_queue(self, address: str, status: str, reason: str = "", retry_after_s: float = 0.0) -> None:
        now = time.time()
        nxt = now + retry_after_s if retry_after_s > 0 else 0.0
        addr = address.lower()
        with self._lock:
            with self.con:
                self.con.execute(
                    "UPDATE queue SET status=?, reason=?, checked_at=?, next_check=? WHERE address=?",
                    (status, reason, now, nxt, addr),
                )
                # If a previously GOLD/SILVER/WATCH wallet fails triage on a 24h refresh, demote it cleanly!
                if status == "rejected" and reason and reason != "active_on_server":
                    self.con.execute(
                        """
                        UPDATE results
                        SET tier='REJECTED', passed_filters=0, fail_reasons=?, analyzed_at=?
                        WHERE address=? AND tier IN ('GOLD', 'SILVER', 'WATCH')
                        """,
                        (json.dumps([reason]), now, addr),
                    )

    def save_result(self, rec: dict[str, Any]) -> None:
        now = time.time()
        with self._lock, self.con:
            self.con.execute(
                """
                INSERT INTO results (
                    address, tier, score, passed_filters, fail_reasons,
                    pnl_30d, pnl_7d, pnl_1d, profit_factor, win_rate,
                    wins_30d, losses_30d, win_loss_ratio, trades_30d, trades_7d,
                    active_days_30d, active_days_7d, last_trade_ms, median_hold_min,
                    max_dd_pct, r2_smoothness, margin_p50, margin_p90, margin_max,
                    margin_spikes_1k, unrealized_pnl, equity, toobit_pct,
                    top_coins, sparkline_json, open_positions_count, truncated,
                    analyzed_at
                ) VALUES (
                    :address, :tier, :score, :passed_filters, :fail_reasons,
                    :pnl_30d, :pnl_7d, :pnl_1d, :profit_factor, :win_rate,
                    :wins_30d, :losses_30d, :win_loss_ratio, :trades_30d, :trades_7d,
                    :active_days_30d, :active_days_7d, :last_trade_ms, :median_hold_min,
                    :max_dd_pct, :r2_smoothness, :margin_p50, :margin_p90, :margin_max,
                    :margin_spikes_1k, :unrealized_pnl, :equity, :toobit_pct,
                    :top_coins, :sparkline_json, :open_positions_count, :truncated,
                    :analyzed_at
                )
                ON CONFLICT(address) DO UPDATE SET
                    tier=excluded.tier,
                    score=excluded.score,
                    passed_filters=excluded.passed_filters,
                    fail_reasons=excluded.fail_reasons,
                    pnl_30d=excluded.pnl_30d,
                    pnl_7d=excluded.pnl_7d,
                    pnl_1d=excluded.pnl_1d,
                    profit_factor=excluded.profit_factor,
                    win_rate=excluded.win_rate,
                    wins_30d=excluded.wins_30d,
                    losses_30d=excluded.losses_30d,
                    win_loss_ratio=excluded.win_loss_ratio,
                    trades_30d=excluded.trades_30d,
                    trades_7d=excluded.trades_7d,
                    active_days_30d=excluded.active_days_30d,
                    active_days_7d=excluded.active_days_7d,
                    last_trade_ms=excluded.last_trade_ms,
                    median_hold_min=excluded.median_hold_min,
                    max_dd_pct=excluded.max_dd_pct,
                    r2_smoothness=excluded.r2_smoothness,
                    margin_p50=excluded.margin_p50,
                    margin_p90=excluded.margin_p90,
                    margin_max=excluded.margin_max,
                    margin_spikes_1k=excluded.margin_spikes_1k,
                    unrealized_pnl=excluded.unrealized_pnl,
                    equity=excluded.equity,
                    toobit_pct=excluded.toobit_pct,
                    top_coins=excluded.top_coins,
                    sparkline_json=excluded.sparkline_json,
                    open_positions_count=excluded.open_positions_count,
                    truncated=excluded.truncated,
                    analyzed_at=excluded.analyzed_at
                """,
                {**rec, "analyzed_at": now},
            )
            self.con.execute(
                "UPDATE queue SET status='analyzed', reason=?, checked_at=? WHERE address=?",
                (rec["tier"], now, rec["address"]),
            )

    def toggle_flag(self, address: str, field: str) -> int:
        if field not in ("starred", "hidden"):
            raise ValueError("invalid field")
        row = self.con.execute(f"SELECT {field} FROM results WHERE address=?", (address.lower(),)).fetchone()
        if not row:
            return 0
        nv = 0 if row[field] else 1
        with self._lock, self.con:
            self.con.execute(f"UPDATE results SET {field}=? WHERE address=?", (nv, address.lower()))
        return nv

    def get_all_results_raw(self) -> list[dict[str, Any]]:
        return [dict(r) for r in self.con.execute("SELECT * FROM results").fetchall()]

    def query_results(self, tab: str = "ALL_GOOD", sort: str = "score", search: str = "", limit: int = 100) -> list[dict[str, Any]]:
        where = ["hidden = 0"]
        params: list[Any] = []
        if tab == "GOLD":
            where.append("tier = 'GOLD'")
        elif tab == "SILVER":
            where.append("tier = 'SILVER'")
        elif tab == "WATCH":
            where.append("tier = 'WATCH'")
        elif tab == "WL20":
            where.append("win_loss_ratio >= 20 AND pnl_30d > 0")
        elif tab == "STARRED":
            where = ["starred = 1"]
        elif tab == "ALL_GOOD":
            where.append("tier IN ('GOLD', 'SILVER', 'WATCH')")
        elif tab == "ALL":
            pass
        if search:
            where.append("(address LIKE ? OR top_coins LIKE ?)")
            like = f"%{search.strip()}%"
            params.extend([like.lower(), like.upper()])
        order_map = {
            "score": "score DESC, pnl_30d DESC",
            "ppt": "(pnl_30d * 1.0 / MAX(1, trades_30d)) DESC, score DESC",
            "roi": "(pnl_30d * 1.0 / MAX(100.0, equity)) DESC, score DESC",
            "wr": "win_rate DESC, win_loss_ratio DESC, trades_30d DESC",
            "wl": "win_loss_ratio DESC, win_rate DESC, trades_30d DESC",
            "pnl30": "pnl_30d DESC",
            "pnl7": "pnl_7d DESC",
            "pf": "profit_factor DESC, trades_30d DESC",
            "trades7": "trades_7d DESC, score DESC",
            "smooth": "r2_smoothness DESC, score DESC",
            "margin": "margin_p90 ASC, score DESC",
        }
        order_sql = order_map.get(sort, "score DESC, pnl_30d DESC")
        sql = f"SELECT * FROM results WHERE {' AND '.join(where)} ORDER BY {order_sql} LIMIT ?"
        params.append(limit)
        out = []
        for r in self.con.execute(sql, params).fetchall():
            d = dict(r)
            d["fail_reasons"] = json.loads(d["fail_reasons"] or "[]")
            d["top_coins"] = json.loads(d["top_coins"] or "[]")
            d["sparkline"] = json.loads(d["sparkline_json"] or "[]")
            d["hyperdash"] = f"https://hyperdash.com/address/{d['address']}"
            del d["sparkline_json"]
            out.append(d)
        return out

    def stats(self) -> dict[str, Any]:
        with self._lock:
            q_counts = {r["status"]: r["c"] for r in self.con.execute("SELECT status, COUNT(*) c FROM queue GROUP BY status")}
            r_counts = {r["tier"]: r["c"] for r in self.con.execute("SELECT tier, COUNT(*) c FROM results WHERE hidden=0 GROUP BY tier")}
            starred = self.con.execute("SELECT COUNT(*) c FROM results WHERE starred=1").fetchone()["c"]
            wl20 = self.con.execute("SELECT COUNT(*) c FROM results WHERE hidden=0 AND win_loss_ratio >= 20 AND pnl_30d > 0").fetchone()["c"]
        return {
            "queue_total": sum(q_counts.values()),
            "queue_pending": q_counts.get("pending", 0) + q_counts.get("in_progress", 0),
            "queue_triaged_rejected": q_counts.get("rejected", 0),
            "queue_analyzed": q_counts.get("analyzed", 0),
            "queue_errors": q_counts.get("error", 0),
            "gold": r_counts.get("GOLD", 0),
            "silver": r_counts.get("SILVER", 0),
            "watch": r_counts.get("WATCH", 0),
            "wl20": wl20,
            "rejected_deep": r_counts.get("REJECTED", 0),
            "starred": starred,
        }

    def get_remote_nodes(self) -> list[dict[str, str]]:
        row = self.con.execute("SELECT value FROM kv WHERE key='remote_nodes'").fetchone()
        if row:
            try:
                data = json.loads(row["value"])
                if isinstance(data, list):
                    return data
            except Exception:
                pass
        return [{"name": "Emtu-Server01 (Singapore)", "url": "http://sg-sgp12.altare.global:26927"}]

    def set_remote_nodes(self, nodes: list[dict[str, str]]) -> list[dict[str, str]]:
        clean = []
        seen = set()
        for n in nodes:
            url = str(n.get("url", "")).strip().rstrip("/")
            name = str(n.get("name", "")).strip() or url
            if url.startswith(("http://", "https://")) and url not in seen:
                seen.add(url)
                clean.append({"name": name[:60], "url": url})
        with self.con:
            self.con.execute("INSERT OR REPLACE INTO kv(key, value) VALUES('remote_nodes', ?)", (json.dumps(clean),))
        return clean

    def merge_remote_wallets(self, wallets: list[dict[str, Any]]) -> int:
        """Merge valuable (GOLD/SILVER/WATCH/WL20+) wallets from remote shard without bloating DB."""
        if not wallets:
            return 0
        now = time.time()
        merged = 0
        with self._lock, self.con:
            for w in wallets:
                addr = str(w.get("address", "")).lower()
                if not addr.startswith("0x") or len(addr) != 42:
                    continue
                tier = str(w.get("tier") or "WATCH")
                wl = float(w.get("win_loss_ratio") or 0.0)
                if tier not in ("GOLD", "SILVER", "WATCH") and wl < 20.0:
                    continue
                rec = {
                    "address": addr,
                    "tier": tier,
                    "score": float(w.get("score") or 0.0),
                    "passed_filters": int(w.get("passed_filters") or 0),
                    "fail_reasons": json.dumps(w.get("fail_reasons") or []),
                    "pnl_30d": float(w.get("pnl_30d") or 0.0),
                    "pnl_7d": float(w.get("pnl_7d") or 0.0),
                    "pnl_1d": float(w.get("pnl_1d") or 0.0),
                    "profit_factor": float(w.get("profit_factor") or 0.0),
                    "win_rate": float(w.get("win_rate") or 0.0),
                    "wins_30d": int(w.get("wins_30d") or 0),
                    "losses_30d": int(w.get("losses_30d") or 0),
                    "win_loss_ratio": wl,
                    "trades_30d": int(w.get("trades_30d") or 0),
                    "trades_7d": int(w.get("trades_7d") or 0),
                    "active_days_30d": int(w.get("active_days_30d") or 0),
                    "active_days_7d": int(w.get("active_days_7d") or 0),
                    "last_trade_ms": int(w.get("last_trade_ms") or 0),
                    "median_hold_min": float(w.get("median_hold_min") or 0.0),
                    "max_dd_pct": float(w.get("max_dd_pct") or 0.0),
                    "r2_smoothness": float(w.get("r2_smoothness") or 0.0),
                    "margin_p50": float(w.get("margin_p50") or 0.0),
                    "margin_p90": float(w.get("margin_p90") or 0.0),
                    "margin_max": float(w.get("margin_max") or 0.0),
                    "margin_spikes_1k": int(w.get("margin_spikes_1k") or 0),
                    "unrealized_pnl": float(w.get("unrealized_pnl") or 0.0),
                    "equity": float(w.get("equity") or 0.0),
                    "toobit_pct": float(w.get("toobit_pct") or 0.0),
                    "top_coins": json.dumps(w.get("top_coins") or []),
                    "sparkline_json": json.dumps(w.get("sparkline") or []),
                    "open_positions_count": int(w.get("open_positions_count") or 0),
                    "truncated": int(w.get("truncated") or 0),
                    "analyzed_at": float(w.get("analyzed_at") or now),
                }
                self.con.execute(
                    """
                    INSERT INTO results (
                        address, tier, score, passed_filters, fail_reasons,
                        pnl_30d, pnl_7d, pnl_1d, profit_factor, win_rate,
                        wins_30d, losses_30d, win_loss_ratio, trades_30d, trades_7d,
                        active_days_30d, active_days_7d, last_trade_ms, median_hold_min,
                        max_dd_pct, r2_smoothness, margin_p50, margin_p90, margin_max,
                        margin_spikes_1k, unrealized_pnl, equity, toobit_pct,
                        top_coins, sparkline_json, open_positions_count, truncated,
                        analyzed_at
                    ) VALUES (
                        :address, :tier, :score, :passed_filters, :fail_reasons,
                        :pnl_30d, :pnl_7d, :pnl_1d, :profit_factor, :win_rate,
                        :wins_30d, :losses_30d, :win_loss_ratio, :trades_30d, :trades_7d,
                        :active_days_30d, :active_days_7d, :last_trade_ms, :median_hold_min,
                        :max_dd_pct, :r2_smoothness, :margin_p50, :margin_p90, :margin_max,
                        :margin_spikes_1k, :unrealized_pnl, :equity, :toobit_pct,
                        :top_coins, :sparkline_json, :open_positions_count, :truncated,
                        :analyzed_at
                    )
                    ON CONFLICT(address) DO UPDATE SET
                        tier=excluded.tier, score=excluded.score, passed_filters=excluded.passed_filters,
                        fail_reasons=excluded.fail_reasons, pnl_30d=excluded.pnl_30d, pnl_7d=excluded.pnl_7d,
                        pnl_1d=excluded.pnl_1d, profit_factor=excluded.profit_factor, win_rate=excluded.win_rate,
                        wins_30d=excluded.wins_30d, losses_30d=excluded.losses_30d, win_loss_ratio=excluded.win_loss_ratio,
                        trades_30d=excluded.trades_30d, trades_7d=excluded.trades_7d,
                        active_days_30d=excluded.active_days_30d, active_days_7d=excluded.active_days_7d,
                        last_trade_ms=excluded.last_trade_ms, median_hold_min=excluded.median_hold_min,
                        max_dd_pct=excluded.max_dd_pct, r2_smoothness=excluded.r2_smoothness,
                        margin_p50=excluded.margin_p50, margin_p90=excluded.margin_p90, margin_max=excluded.margin_max,
                        margin_spikes_1k=excluded.margin_spikes_1k, unrealized_pnl=excluded.unrealized_pnl,
                        equity=excluded.equity, toobit_pct=excluded.toobit_pct, top_coins=excluded.top_coins,
                        sparkline_json=excluded.sparkline_json, open_positions_count=excluded.open_positions_count,
                        truncated=excluded.truncated, analyzed_at=excluded.analyzed_at
                    WHERE excluded.analyzed_at >= results.analyzed_at
                    """,
                    rec,
                )
                self.con.execute(
                    "INSERT INTO queue(address, source, priority, status, reason, added_at, checked_at) VALUES(?, 'singapore_sync', 0, 'analyzed', ?, ?, ?) "
                    "ON CONFLICT(address) DO UPDATE SET status='analyzed', reason=excluded.reason, checked_at=excluded.checked_at",
                    (addr, tier, now, now),
                )
                merged += 1
        return merged

    def export_files(self) -> tuple[Path, Path]:
        """Auto-export top GOLD/SILVER/WATCH wallets to CSV, Hyperdash TXT, and compact AI handoff JSON."""
        rows = self.query_results(tab="ALL_GOOD", sort="score", limit=500)
        wl20_rows = self.query_results(tab="WL20", sort="wl", limit=100)
        csv_path = OUTPUT_DIR / "top_wallets.csv"
        txt_path = OUTPUT_DIR / "gold_silver_links.txt"
        ai_path = OUTPUT_DIR / "ai_handoff_summary.json"
        cols = [
            "tier", "score", "address", "hyperdash", "pnl_30d", "pnl_7d", "profit_factor",
            "win_rate", "wins_30d", "losses_30d", "win_loss_ratio", "trades_30d", "trades_7d",
            "active_days_7d", "median_hold_min", "max_dd_pct", "r2_smoothness",
            "margin_p50", "margin_p90", "margin_max", "margin_spikes_1k",
            "unrealized_pnl", "equity", "toobit_pct", "top_coins",
        ]
        with csv_path.open("w", newline="", encoding="utf-8-sig") as f:
            w = csv.DictWriter(f, fieldnames=cols)
            w.writeheader()
            for r in rows:
                out_r = {k: r.get(k) for k in cols}
                out_r["top_coins"] = ",".join(r.get("top_coins") or [])
                w.writerow(out_r)
        with txt_path.open("w", encoding="utf-8") as f:
            for r in rows:
                if r["tier"] in ("GOLD", "SILVER"):
                    f.write(
                        f"[{r['tier']} | {r['score']:.1f}] {r['address']} | "
                        f"30d: ${r['pnl_30d']:,.0f} | 7d: ${r['pnl_7d']:,.0f} | "
                        f"PF: {r['profit_factor']:.2f} | Trades(30d/7d): {r['trades_30d']}/{r['trades_7d']} | "
                        f"MarginP90: ${r['margin_p90']:,.0f} (spikes>{1000}: {r['margin_spikes_1k']}) | "
                        f"Toobit: {r['toobit_pct']:.0f}% | {r['hyperdash']}\n"
                    )
        # Compact, self-describing JSON for instant AI/human handoff (~25 KB max)
        def compact(r: dict[str, Any]) -> dict[str, Any]:
            m90 = max(50.0, float(r.get("margin_p90") or 0.0))
            return {
                "addr": r["address"],
                "tier": r["tier"],
                "score": r["score"],
                "pnl_30d": r["pnl_30d"],
                "pnl_7d": r["pnl_7d"],
                "pf": r["profit_factor"],
                "wr_pct": r["win_rate"],
                "wl_ratio": r["win_loss_ratio"],
                "trades_30d_7d": f"{r['trades_30d']}/{r['trades_7d']}",
                "margin_p50_p90": f"${round(r['margin_p50'])}/${round(r['margin_p90'])}",
                "margin_roi_x": round(float(r["pnl_30d"]) / m90, 2),
                "spikes_1k": r["margin_spikes_1k"],
                "hold_min": r["median_hold_min"],
                "dd_pct": r["max_dd_pct"],
                "r2": r["r2_smoothness"],
                "toobit_pct": r["toobit_pct"],
                "coins": r.get("top_coins") or [],
                "hyperdash": r["hyperdash"],
            }
        handoff = {
            "project": "HyperWalletRadar",
            "updated_at": time.strftime("%Y-%m-%d %H:%M:%S"),
            "notes": "Merged results from local PC (Shard 0/2) + Singapore Emtu-Server01 (Shard 1/2). Only valuable GOLD/SILVER/WATCH/WL20+ wallets included.",
            "stats": self.stats(),
            "filters": self.get_filters(),
            "top_by_score": [compact(r) for r in rows[:40]],
            "top_wl20_plus": [compact(r) for r in wl20_rows[:25]],
        }
        ai_path.write_text(json.dumps(handoff, ensure_ascii=False, indent=2), encoding="utf-8")
        return csv_path, txt_path
