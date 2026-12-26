"""HyperWallet Radar — Local Mini-App Web Server & Background Search Engine."""
from __future__ import annotations
import argparse
import asyncio
import json
import os
import re
import subprocess
import sys
from pathlib import Path

from aiohttp import web

from engine.analyzer import HyperSearcher, is_valid_addr
from engine.config import BASE_DIR, OUTPUT_DIR
from engine.db import RadarDB
from engine.ws_relay import HyperliquidWSRelay

WEB_DIR = BASE_DIR / "web"
PID_FILE = BASE_DIR / "data" / "radar.pid"
GITHUB_REPO = "https://github.com/sasfsdf/HyperWalletRadar-.git"


def _git_check_and_pull(force: bool = False) -> tuple[bool, str]:
    """Safely pull latest code ONLY from the owner's GitHub repo (never touches data/radar.db)."""
    try:
        git_dir = BASE_DIR / ".git"
        if not git_dir.exists():
            subprocess.run(["git", "init", "-q"], cwd=str(BASE_DIR), check=True, timeout=20)
            subprocess.run(["git", "remote", "add", "origin", GITHUB_REPO], cwd=str(BASE_DIR), check=True, timeout=20)
        subprocess.run(["git", "fetch", "-q", "origin", "main"], cwd=str(BASE_DIR), check=True, timeout=30)
        cur = subprocess.run(["git", "rev-parse", "HEAD"], cwd=str(BASE_DIR), capture_output=True, text=True, timeout=10)
        rem = subprocess.run(["git", "rev-parse", "origin/main"], cwd=str(BASE_DIR), capture_output=True, text=True, check=True, timeout=10)
        cur_sha = cur.stdout.strip() if cur.returncode == 0 else ""
        rem_sha = rem.stdout.strip()
        if not force and cur_sha == rem_sha:
            return False, f"up-to-date ({rem_sha[:7]})"
        subprocess.run(["git", "reset", "--hard", "origin/main"], cwd=str(BASE_DIR), check=True, timeout=20)
        return True, f"updated {cur_sha[:7]} -> {rem_sha[:7]}"
    except Exception as e:
        return False, f"update_err: {e}"


def create_app(autostart: bool = True) -> web.Application:
    db = RadarDB()
    searcher = HyperSearcher(db)
    relay = HyperliquidWSRelay(BASE_DIR / "data")
    app = web.Application()
    app["db"] = db
    app["searcher"] = searcher
    app["relay"] = relay

    async def _restart_process() -> None:
        await asyncio.sleep(0.8)
        try:
            await searcher.stop()
            db.close()
        except Exception:
            pass
        os.execv(sys.executable, [sys.executable] + sys.argv)

    async def _auto_update_loop() -> None:
        """Cloud workers check GitHub every 10 minutes and auto-restart on new commits."""
        while True:
            await asyncio.sleep(600)
            updated, msg = await asyncio.to_thread(_git_check_and_pull, False)
            if updated:
                searcher.log("system", f"آپدیت خودکار از گیت‌هاب انجام شد ({msg}) — ری‌استارت خودکار...")
                asyncio.create_task(_restart_process())
                return

    async def on_startup(_app: web.Application) -> None:
        PID_FILE.write_text(str(os.getpid()), encoding="utf-8")
        await asyncio.to_thread(searcher.re_evaluate_all)
        relay.start_if_configured()
        if autostart and not relay.config.get("enabled"):
            await searcher.start()
        if os.environ.get("RADAR_CLOUD_MODE", ""):
            app["updater_task"] = asyncio.create_task(_auto_update_loop())

    async def on_cleanup(_app: web.Application) -> None:
        ut = app.get("updater_task")
        if ut:
            ut.cancel()
        await searcher.stop()
        db.close()
        try:
            if PID_FILE.exists():
                PID_FILE.unlink()
        except Exception:
            pass

    app.on_startup.append(on_startup)
    app.on_cleanup.append(on_cleanup)

    async def index(_req: web.Request) -> web.StreamResponse:
        return web.FileResponse(
            WEB_DIR / "index.html",
            headers={"Cache-Control": "no-store, no-cache, must-revalidate, max-age=0"},
        )

    async def api_status(_req: web.Request) -> web.Response:
        return web.json_response(searcher.telemetry())

    async def api_wallets(req: web.Request) -> web.Response:
        tab = req.query.get("tab", "ALL_GOOD")
        sort = req.query.get("sort", "score")
        search = req.query.get("q", "")
        limit = min(300, max(10, int(req.query.get("limit", "100"))))
        rows = await asyncio.to_thread(db.query_results, tab, sort, search, limit)
        return web.json_response({"wallets": rows, "count": len(rows)})

    async def api_control(req: web.Request) -> web.Response:
        body = await req.json()
        action = str(body.get("action", "")).lower()
        if action == "start" or action == "resume":
            await searcher.resume()
        elif action == "pause":
            await searcher.pause()
        elif action == "reeval":
            n = await asyncio.to_thread(searcher.re_evaluate_all)
            searcher.log("system", f"{n} کیف‌پول تحلیل‌شده با فیلترهای فعلی مجدداً امتیازدهی شدند.")
        elif action == "export":
            csv_p, txt_p = await asyncio.to_thread(db.export_files)
            searcher.log("system", f"خروجی‌ها ذخیره شدند: {csv_p.name} و {txt_p.name}")
        elif action == "sync_remote":
            await searcher.sync_remote_now()
        elif action == "self_update":
            if not os.environ.get("RADAR_CLOUD_MODE", ""):
                return web.json_response({"updated": False, "msg": "local node — skipped"})
            updated, msg = await asyncio.to_thread(_git_check_and_pull, bool(body.get("force", False)))
            if updated:
                searcher.log("system", f"آپدیت از راه دور انجام شد ({msg}) — ری‌استارت...")
                asyncio.create_task(_restart_process())
            return web.json_response({"updated": updated, "msg": msg})
        else:
            return web.json_response({"error": "invalid action"}, status=400)
        return web.json_response(searcher.telemetry())

    async def api_filters(req: web.Request) -> web.Response:
        body = await req.json()
        updated = await asyncio.to_thread(searcher.update_filters, body)
        return web.json_response({"filters": updated, "stats": db.stats()})

    async def api_flag(req: web.Request) -> web.Response:
        body = await req.json()
        addr = str(body.get("address", "")).lower()
        field = str(body.get("field", ""))
        if not is_valid_addr(addr) or field not in ("starred", "hidden"):
            return web.json_response({"error": "invalid params"}, status=400)
        nv = await asyncio.to_thread(db.toggle_flag, addr, field)
        return web.json_response({"address": addr, "field": field, "value": nv})

    async def api_add_wallet(req: web.Request) -> web.Response:
        body = await req.json()
        text = str(body.get("text", ""))
        addrs = list(dict.fromkeys(a.lower() for a in re.findall(r"0x[0-9a-fA-F]{40}", text) if is_valid_addr(a)))
        if not addrs:
            return web.json_response({"error": "آدرس معتبر 0x پیدا نشد"}, status=400)
        rows = [(a, "manual", 999.0, None, None, None, None) for a in addrs]
        await asyncio.to_thread(db.add_candidates, rows)
        with db.con:
            db.con.executemany(
                "UPDATE queue SET status='pending', priority=999.0, next_check=0 WHERE address=?",
                [(a,) for a in addrs],
            )
        searcher.log("discover", f"{len(addrs)} آدرس دستی با اولویت فوری به صف اضافه شد.")
        return web.json_response({"added": len(addrs), "addresses": addrs})

    async def api_export_csv(_req: web.Request) -> web.StreamResponse:
        csv_p, _ = await asyncio.to_thread(db.export_files)
        return web.FileResponse(
            csv_p,
            headers={"Content-Disposition": 'attachment; filename="hyper_radar_wallets.csv"'},
        )

    async def api_export_txt(_req: web.Request) -> web.StreamResponse:
        _, txt_p = await asyncio.to_thread(db.export_files)
        return web.FileResponse(
            txt_p,
            headers={"Content-Disposition": 'attachment; filename="hyper_radar_links.txt"'},
        )

    async def api_nodes(req: web.Request) -> web.Response:
        if req.method == "POST":
            body = await req.json()
            action = str(body.get("action", "add"))
            nodes = await asyncio.to_thread(db.get_remote_nodes)
            if action == "add":
                name = str(body.get("name", "")).strip()
                url = str(body.get("url", "")).strip().rstrip("/")
                if not url.startswith(("http://", "https://")):
                    return web.json_response({"error": "آدرس باید با http:// یا https:// شروع شود"}, status=400)
                nodes.append({"name": name or url, "url": url})
            elif action == "remove":
                url = str(body.get("url", "")).strip().rstrip("/")
                nodes = [n for n in nodes if n["url"] != url]
            saved = await asyncio.to_thread(db.set_remote_nodes, nodes)
            await searcher.poll_remote_statuses()
            return web.json_response({"nodes": saved, "remote_nodes": searcher.remote_nodes_status})
        return web.json_response({"nodes": await asyncio.to_thread(db.get_remote_nodes), "remote_nodes": searcher.remote_nodes_status})

    async def api_relay_status(_req: web.Request) -> web.Response:
        return web.json_response(relay.status())

    async def api_relay_configure(req: web.Request) -> web.Response:
        body = await req.json()
        st = relay.save_and_start(body)
        if st.get("enabled"):
            await searcher.pause()
        return web.json_response(st)

    app.router.add_get("/", index)
    app.router.add_get("/api/relay/status", api_relay_status)
    app.router.add_post("/api/relay/configure", api_relay_configure)
    app.router.add_get("/api/status", api_status)
    app.router.add_get("/api/wallets", api_wallets)
    app.router.add_post("/api/control", api_control)
    app.router.add_post("/api/filters", api_filters)
    app.router.add_post("/api/flag", api_flag)
    app.router.add_post("/api/add", api_add_wallet)
    app.router.add_get("/api/nodes", api_nodes)
    app.router.add_post("/api/nodes", api_nodes)
    app.router.add_get("/api/export.csv", api_export_csv)
    app.router.add_get("/api/export.txt", api_export_txt)
    return app


def main() -> None:
    parser = argparse.ArgumentParser(description="HyperWallet Radar Mini-App")
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=8787)
    parser.add_argument("--no-autostart", action="store_true")
    args = parser.parse_args()

    app = create_app(autostart=not args.no_autostart)
    print(f"HyperWallet Radar running at http://{args.host}:{args.port} (output: {OUTPUT_DIR})", flush=True)
    web.run_app(app, host=args.host, port=args.port, print=None)


if __name__ == "__main__":
    main()
