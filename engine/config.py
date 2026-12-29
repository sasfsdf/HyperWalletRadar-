"""Configuration, Toobit contract loader, and active server exclusions."""
from __future__ import annotations
import json
from pathlib import Path

BASE_DIR = Path(__file__).resolve().parent.parent
DATA_DIR = BASE_DIR / "data"
OUTPUT_DIR = BASE_DIR / "output"
DATA_DIR.mkdir(parents=True, exist_ok=True)
OUTPUT_DIR.mkdir(parents=True, exist_ok=True)

DB_PATH = DATA_DIR / "radar.db"
TOOBIT_CONTRACTS_PATH = DATA_DIR / "toobit_contracts.json"
LEGACY_WALLET_DB = Path(r"C:\Users\PC-Kosar\Desktop\Wallet\data\wallets.db")

REFERENCE_WALLET = "0x1d14c6221aa536eb86360b611089d881cc5cd4b3"

# 10 wallets currently active on NobiPanel Demo 1 & Demo 2 (auto-excluded by default)
ACTIVE_SERVER_WALLETS = {
    "0x1d14c6221aa536eb86360b611089d881cc5cd4b3",
    "0xe9c312d4a2e69e4247a1e2ba12dedd098010a419",
    "0x0627438477f071f4459b22099f1f1602723c9061",
    "0xccf595171e2e56655fb4d386b7424da16be69d42",
    "0xfae1f396c7e09f9d401bc4a0fc0251932b696dbb",
    "0x4102ef9de91d1a1fa99839293b3a878f94679499",
    "0x82828e03fb6a9873993e1f5ba48a9664c85ec8c1",
    "0xae8da1fcab050318c5c1f015cb8f9a510d0e3254",
    "0x6f0fa9043888a3582d3267f01623bae59cb49ce3",
    "0xcfa487758ee67a438018f130471092a5da75e916",
}

# Top active coins to subscribe on Hyperliquid public trades WebSocket (0 REST weight!)
WS_COINS = [
    "BTC", "ETH", "SOL", "HYPE", "XRP", "DOGE", "LINK", "ADA", "SUI",
    "AVAX", "ARB", "OP", "LTC", "UNI", "AAVE", "WIF", "PEPE", "TON",
    "APT", "NEAR", "STRK", "BERA", "BNB", "TIA", "INJ", "ENA", "SEI",
]

DEFAULT_FILTERS = {
    "max_margin_usd": 100.0,          # سقف مارجین اکانت ۱۰۰ دلاری (دلار)
    "max_margin_spikes": 50,          # حداکثر دفعات عبور مارجین از ۱۰۰ دلار (< ۵۰ بار اوکیه)
    "min_trades_30d": 20,             # حداقل معاملات بسته‌شده در ۳۰ روز
    "min_trades_7d": 5,               # حداقل معاملات بسته‌شده در ۷ روز اخیر (۵ معامله)
    "min_active_days_7d": 3,          # یا حداقل روزهای فعال در ۷ روز اخیر
    "max_inactivity_hours": 48,       # حداکثر ساعت از آخرین معامله (نسبت به زمان اسکن)
    "min_profit_factor": 2.0,         # حداقل Profit Factor
    "min_win_rate": 80.0,             # حداقل Win Rate درصد (بالای ۸۰٪)
    "min_win_loss_ratio": 0.0,        # حداقل نسبت تعداد برد به باخت (0 = بدون محدودیت)
    "min_pnl_30d": 60.0,              # حداقل سود خالص ۳۰ روزه مناسب اکانت ۱۰۰ دلاری
    "min_pnl_7d": 15.0,               # حداقل سود خالص ۷ روزه (دلار)
    "max_drawdown_pct": 20.0,         # حداکثر افت سرمایه (درصد)
    "max_unrealized_loss_usd": 200.0, # حداکثر ضرر شناور فعلی (نهایت ۲۰۰ دلار)
    "min_hold_minutes": 1.0,          # حداقل میانه زمان نگهداری (دقیقه)
    "max_hold_minutes": 1440.0,       # حداکثر میانه زمان نگهداری (دقیقه = ۲۴ ساعت)
    "min_toobit_pct": 75.0,           # حداقل درصد معاملات روی کوین‌های Toobit (بالای ۷۵٪)
    "exclude_active_server": True,    # حذف خودکار ۱۰ کیف‌پول فعلی سرور
    "disable_discovery": False,       # کشف زنده کیف‌پول‌های جدید فعال
    "target_queue_size": 360000,      # سقف صف فعلی
    "weight_per_minute": 1190,        # بودجه حداکثری API (۹۹٪ سقف رسمی ۱۲۰۰)
    "concurrency": 24,                # ۲۴ Worker هم‌زمان برای حداکثر سرعت
}


def load_toobit_coins() -> set[str]:
    """Load supported USDT-M base symbols from server's toobit_contracts.json."""
    if not TOOBIT_CONTRACTS_PATH.exists():
        return {"BTC", "ETH", "SOL", "HYPE", "XRP", "DOGE", "LINK", "ADA", "SUI", "STRK", "BERA"}
    raw = TOOBIT_CONTRACTS_PATH.read_bytes()
    for enc in ("utf-8-sig", "utf-16", "utf-8", "latin-1"):
        try:
            text = raw.decode(enc)
            data = json.loads(text)
            contracts = data.get("contracts") or {}
            if isinstance(contracts, dict) and contracts:
                return {str(k).upper() for k in contracts.keys()}
        except Exception:
            continue
    return {"BTC", "ETH", "SOL", "HYPE", "XRP", "DOGE", "LINK", "ADA", "SUI", "STRK", "BERA"}
