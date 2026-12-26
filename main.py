"""Cloud / Altare (Pterodactyl) entrypoint for Emtu-Server01 (Singapore parallel worker + Mini-App UI)."""
import os
from aiohttp import web
from server import create_app


def main() -> None:
    # Default to Shard 1 of 2 on cloud server so it scans the complementary half of the local PC!
    os.environ.setdefault("RADAR_SHARD", "1/2")
    os.environ.setdefault("RADAR_CLOUD_MODE", "1")
    host = os.environ.get("SERVER_HOST", "0.0.0.0")
    port = int(os.environ.get("SERVER_PORT") or os.environ.get("PORT") or "26927")
    app = create_app(autostart=True)
    print(f"HyperWalletRadar Cloud Worker (Shard {os.environ['RADAR_SHARD']}) listening on http://{host}:{port}", flush=True)
    web.run_app(app, host=host, port=port, print=None)


if __name__ == "__main__":
    main()
