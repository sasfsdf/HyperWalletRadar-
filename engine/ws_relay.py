from __future__ import annotations

import asyncio
import json
import os
import time
from pathlib import Path
from typing import Any, Dict, List, Optional

import aiohttp


class HyperliquidWSRelay:
    """Ultra-lightweight Hyperliquid userFills WS relay for multi-IP wallet tracking (<=15 users/IP)."""

    def __init__(self, data_dir: Path) -> None:
        self.cfg_path = data_dir / "relay_config.json"
        self.config: Dict[str, Any] = {}
        self.task: Optional[asyncio.Task] = None
        self.connected: bool = False
        self.subscribed_ok: int = 0
        self.subscribed_err: int = 0
        self.last_error: str = ""
        self.fills_forwarded: int = 0
        self.last_fill_ts: int = 0
        self.last_heartbeat_ts: int = 0
        self._load_config()

    def _load_config(self) -> None:
        if self.cfg_path.is_file():
            try:
                d = json.loads(self.cfg_path.read_text(encoding="utf-8"))
                if isinstance(d, dict) and d.get("wallets") and d.get("ingest_url"):
                    self.config = d
            except Exception:
                pass

    def save_and_start(self, cfg: Dict[str, Any]) -> Dict[str, Any]:
        wallets = [str(w).strip().lower() for w in (cfg.get("wallets") or []) if str(w).strip().startswith("0x")]
        wallets = list(dict.fromkeys(wallets))[:15]  # Strictly <= 15 unique users per IP
        self.config = {
            "enabled": bool(cfg.get("enabled", True)) and bool(wallets),
            "node": str(cfg.get("node", os.environ.get("RADAR_NODE_NAME", "vps"))).strip(),
            "ingest_url": str(cfg.get("ingest_url", "")).strip(),
            "token": str(cfg.get("token", "")).strip(),
            "wallets": wallets,
        }
        self.cfg_path.parent.mkdir(parents=True, exist_ok=True)
        self.cfg_path.write_text(json.dumps(self.config, ensure_ascii=False, indent=2), encoding="utf-8")
        self.restart()
        return self.status()

    def start_if_configured(self) -> None:
        if self.config.get("enabled") and self.config.get("wallets") and self.config.get("ingest_url"):
            self.restart()

    def restart(self) -> None:
        if self.task and not self.task.done():
            self.task.cancel()
        self.connected = False
        self.subscribed_ok = 0
        self.subscribed_err = 0
        self.last_error = ""
        if self.config.get("enabled") and self.config.get("wallets") and self.config.get("ingest_url"):
            self.task = asyncio.create_task(self._run_loop())

    def status(self) -> Dict[str, Any]:
        return {
            "enabled": bool(self.config.get("enabled", False)),
            "node": self.config.get("node", ""),
            "wallets_count": len(self.config.get("wallets") or []),
            "connected": self.connected,
            "subscribed_ok": self.subscribed_ok,
            "subscribed_err": self.subscribed_err,
            "fills_forwarded": self.fills_forwarded,
            "last_fill_ts": self.last_fill_ts,
            "last_heartbeat_ts": self.last_heartbeat_ts,
            "last_error": self.last_error,
        }

    async def _post_ingest(self, session: aiohttp.ClientSession, payload: Dict[str, Any]) -> None:
        url = self.config.get("ingest_url", "")
        token = self.config.get("token", "")
        if not url:
            return
        try:
            async with session.post(
                url,
                json=payload,
                headers={"X-Relay-Token": token, "User-Agent": "HyperWalletRelay/1.0"},
                timeout=aiohttp.ClientTimeout(total=8),
            ) as resp:
                if resp.status >= 400:
                    txt = await resp.text()
                    self.last_error = f"INGEST_HTTP_{resp.status}: {txt[:120]}"
        except Exception as e:
            self.last_error = f"INGEST_ERR: {e}"

    async def _run_loop(self) -> None:
        retry = 2
        while self.config.get("enabled"):
            wallets: List[str] = list(self.config.get("wallets") or [])
            if not wallets:
                await asyncio.sleep(5)
                continue
            try:
                timeout = aiohttp.ClientTimeout(total=None, sock_connect=15, sock_read=None)
                async with aiohttp.ClientSession(timeout=timeout) as session:
                    async with session.ws_connect(
                        "wss://api.hyperliquid.xyz/ws",
                        heartbeat=25,
                        autoping=True,
                        max_msg_size=4 * 1024 * 1024,
                    ) as ws:
                        self.connected = True
                        self.subscribed_ok = 0
                        self.subscribed_err = 0
                        self.last_error = ""
                        retry = 2
                        for w in wallets:
                            await ws.send_json({
                                "method": "subscribe",
                                "subscription": {"type": "userFills", "user": w},
                            })

                        last_hb = 0.0
                        async for msg in ws:
                            now_s = time.time()
                            if now_s - last_hb >= 30.0:
                                last_hb = now_s
                                self.last_heartbeat_ts = int(now_s * 1000)
                                asyncio.create_task(self._post_ingest(session, {
                                    "kind": "heartbeat",
                                    "node": self.config.get("node", "vps"),
                                    "wallets": len(wallets),
                                    "sub_ok": self.subscribed_ok,
                                    "sub_err": self.subscribed_err,
                                    "ts": self.last_heartbeat_ts,
                                }))
                            if msg.type == aiohttp.WSMsgType.TEXT:
                                try:
                                    d = json.loads(msg.data)
                                except Exception:
                                    continue
                                ch = d.get("channel")
                                if ch == "subscriptionResponse":
                                    self.subscribed_ok += 1
                                elif ch == "error":
                                    self.subscribed_err += 1
                                    self.last_error = str(d.get("data", ""))[:180]
                                elif ch == "userFills":
                                    data = d.get("data") or {}
                                    if data.get("isSnapshot"):
                                        continue
                                    user = str(data.get("user") or "").lower()
                                    fills = data.get("fills") or []
                                    if user and fills:
                                        self.fills_forwarded += len(fills)
                                        self.last_fill_ts = int(time.time() * 1000)
                                        asyncio.create_task(self._post_ingest(session, {
                                            "kind": "fills",
                                            "node": self.config.get("node", "vps"),
                                            "user": user,
                                            "fills": fills,
                                            "ts": self.last_fill_ts,
                                        }))
                            elif msg.type in (aiohttp.WSMsgType.CLOSED, aiohttp.WSMsgType.ERROR):
                                break
            except asyncio.CancelledError:
                self.connected = False
                return
            except Exception as e:
                self.connected = False
                self.last_error = str(e)[:180]
            await asyncio.sleep(retry)
            retry = min(15, retry * 2)
