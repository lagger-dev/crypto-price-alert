import asyncio
import html
import json
import logging
import os
import sqlite3
import sys
import time
from pathlib import Path

import aiohttp
from aiogram import Bot, Dispatcher, F, Router
from aiogram.client.default import DefaultBotProperties
from aiogram.enums import ParseMode
from aiogram.exceptions import TelegramBadRequest, TelegramForbiddenError
from aiogram.filters import Command, CommandObject, CommandStart
from aiogram.types import BotCommand, Message

BASE = Path(__file__).parent
CONFIG_FILE = BASE / "config.json"
DB_FILE = BASE / "alerts.db"

API = "https://api.coingecko.com/api/v3"
MAX_COINS = 15
DEFAULT_COINS = ["bitcoin", "ethereum"]

# Частые монеты, чтобы не ходить за ними в поиск: тикер -> (id в CoinGecko, тикер, название)
KNOWN = {
    "btc": ("bitcoin", "BTC", "Bitcoin"),
    "eth": ("ethereum", "ETH", "Ethereum"),
    "ton": ("the-open-network", "TON", "Toncoin"),
    "sol": ("solana", "SOL", "Solana"),
    "bnb": ("binancecoin", "BNB", "BNB"),
    "xrp": ("ripple", "XRP", "XRP"),
    "doge": ("dogecoin", "DOGE", "Dogecoin"),
    "ada": ("cardano", "ADA", "Cardano"),
    "trx": ("tron", "TRX", "TRON"),
    "ltc": ("litecoin", "LTC", "Litecoin"),
    "dot": ("polkadot", "DOT", "Polkadot"),
    "link": ("chainlink", "LINK", "Chainlink"),
    "avax": ("avalanche-2", "AVAX", "Avalanche"),
    "shib": ("shiba-inu", "SHIB", "Shiba Inu"),
}

HELP = (
    "Я слежу за курсом монет и пишу, когда цена резко меняется.\n\n"
    "/price цены сейчас\n"
    "/list мои монеты и настройки\n"
    "/add btc добавить монету (тикер или название)\n"
    "/remove btc убрать монету\n"
    "/threshold 3 порог изменения в процентах (сейчас: <b>{threshold:g}%</b>)\n"
    "/window 60 за какое время считать изменение, в минутах (сейчас: <b>{window} мин</b>)\n\n"
    "Пример: порог 3% и окно 60 минут значит, что я напишу, если цена изменилась "
    "на 3% и больше за последний час.\n\n"
    "Это не финансовая рекомендация, просто уведомления о цене."
)


class RateLimited(Exception):
    pass


def load_config():
    cfg = {}
    if CONFIG_FILE.exists():
        with open(CONFIG_FILE, "r", encoding="utf-8") as f:
            cfg = json.load(f)
    token = os.getenv("BOT_TOKEN") or str(cfg.get("token", ""))
    if ":" not in token or "ВСТАВЬ" in token:
        sys.exit("ОШИБКА: не указан токен. Впиши его в config.json или в переменную BOT_TOKEN.")
    try:
        interval = max(60, int(cfg.get("interval_seconds", 300)))
    except (TypeError, ValueError):
        sys.exit("ОШИБКА: interval_seconds в config.json должен быть числом.")
    return {
        "token": token,
        "interval": interval,
        "api_key": str(cfg.get("coingecko_api_key", "")).strip(),
    }


CFG = load_config()


def q(sql, params=(), one=False, many=False):
    conn = sqlite3.connect(DB_FILE)
    try:
        conn.row_factory = sqlite3.Row
        cur = conn.execute(sql, params)
        conn.commit()
        if one:
            return cur.fetchone()
        if many:
            return cur.fetchall()
        return cur.lastrowid
    finally:
        conn.close()


def init_db():
    conn = sqlite3.connect(DB_FILE)
    try:
        conn.execute("PRAGMA journal_mode=WAL")
        conn.executescript(
            """
            CREATE TABLE IF NOT EXISTS users (
                user_id INTEGER PRIMARY KEY,
                chat_id INTEGER,
                threshold REAL DEFAULT 3,
                window_min INTEGER DEFAULT 60
            );
            CREATE TABLE IF NOT EXISTS watch (
                user_id INTEGER,
                coin_id TEXT,
                PRIMARY KEY (user_id, coin_id)
            );
            CREATE TABLE IF NOT EXISTS coins (
                coin_id TEXT PRIMARY KEY,
                symbol TEXT,
                name TEXT
            );
            CREATE TABLE IF NOT EXISTS prices (
                coin_id TEXT,
                ts INTEGER,
                usd REAL
            );
            CREATE INDEX IF NOT EXISTS idx_prices ON prices (coin_id, ts);
            CREATE TABLE IF NOT EXISTS alerts (
                user_id INTEGER,
                coin_id TEXT,
                ts INTEGER,
                price REAL,
                PRIMARY KEY (user_id, coin_id)
            );
            """
        )
        conn.commit()
    finally:
        conn.close()


# ---------- работа с CoinGecko ----------

CACHE = {}  # coin_id -> {"usd", "rub", "chg", "ts"}


async def api_get(path, params):
    headers = {"accept": "application/json"}
    if CFG["api_key"]:
        headers["x-cg-demo-api-key"] = CFG["api_key"]
    timeout = aiohttp.ClientTimeout(total=20)
    async with aiohttp.ClientSession(timeout=timeout, headers=headers) as session:
        async with session.get(API + path, params=params) as r:
            if r.status == 429:
                raise RateLimited()
            r.raise_for_status()
            return await r.json()


async def fetch_prices(ids):
    data = await api_get(
        "/simple/price",
        {
            "ids": ",".join(ids),
            "vs_currencies": "usd,rub",
            "include_24hr_change": "true",
        },
    )
    now = time.time()
    out = {}
    for coin_id, p in data.items():
        if "usd" not in p:
            continue
        entry = {
            "usd": float(p["usd"]),
            "rub": p.get("rub"),
            "chg": p.get("usd_24h_change"),
            "ts": now,
        }
        CACHE[coin_id] = entry
        out[coin_id] = entry
    return out


async def get_prices(ids, max_age=60):
    now = time.time()
    if all(i in CACHE and now - CACHE[i]["ts"] <= max_age for i in ids):
        return {i: CACHE[i] for i in ids}
    return await fetch_prices(ids)


async def resolve_coin(query):
    """Ищет монету по тикеру, названию или id. Возвращает (id, тикер, название) или None."""
    key = query.strip().lower()
    if key in KNOWN:
        return KNOWN[key]
    for coin in KNOWN.values():
        if key in (coin[0], coin[2].lower()):
            return coin
    data = await api_get("/search", {"query": query})
    coins = data.get("coins", [])
    if not coins:
        return None
    best = coins[0]
    for c in coins:
        if key in (c["id"].lower(), c["symbol"].lower(), c["name"].lower()):
            best = c
            break
    return best["id"], best["symbol"].upper(), best["name"]


# ---------- форматирование ----------


def fmt_usd(v):
    if v >= 1:
        return "$" + f"{v:,.2f}".replace(",", " ")
    return "$" + f"{v:.6f}".rstrip("0").rstrip(".")


def fmt_rub(v):
    return f"{v:,.0f}".replace(",", " ") + " ₽"


def parse_number(text):
    text = text.strip().replace(",", ".").rstrip("%").strip()
    try:
        return float(text)
    except ValueError:
        return None


# ---------- пользователи ----------


def ensure_user(m: Message):
    row = q("SELECT 1 FROM users WHERE user_id=?", (m.from_user.id,), one=True)
    if row:
        q("UPDATE users SET chat_id=? WHERE user_id=?", (m.chat.id, m.from_user.id))
        return
    q("INSERT INTO users (user_id, chat_id) VALUES (?, ?)", (m.from_user.id, m.chat.id))
    for coin_id in DEFAULT_COINS:
        for known in KNOWN.values():
            if known[0] == coin_id:
                save_coin(*known)
        q("INSERT OR IGNORE INTO watch (user_id, coin_id) VALUES (?, ?)", (m.from_user.id, coin_id))


def save_coin(coin_id, symbol, name):
    q(
        "INSERT INTO coins (coin_id, symbol, name) VALUES (?, ?, ?) "
        "ON CONFLICT(coin_id) DO UPDATE SET symbol=excluded.symbol, name=excluded.name",
        (coin_id, symbol, name),
    )


def user_coins(user_id):
    return q(
        "SELECT w.coin_id AS coin_id, COALESCE(c.symbol, w.coin_id) AS symbol, "
        "COALESCE(c.name, w.coin_id) AS name FROM watch w "
        "LEFT JOIN coins c ON c.coin_id = w.coin_id WHERE w.user_id=? ORDER BY symbol",
        (user_id,),
        many=True,
    )


def user_settings(user_id):
    return q("SELECT * FROM users WHERE user_id=?", (user_id,), one=True)


# ---------- команды ----------

router = Router()
router.message.filter(F.chat.type == "private")


@router.message(CommandStart())
@router.message(Command("help"))
async def start(m: Message):
    ensure_user(m)
    s = user_settings(m.from_user.id)
    await m.answer(HELP.format(threshold=s["threshold"], window=s["window_min"]))


@router.message(Command("price"))
async def price_cmd(m: Message):
    ensure_user(m)
    coins = user_coins(m.from_user.id)
    if not coins:
        await m.answer("Список пуст. Добавь монету, например: /add btc")
        return
    try:
        data = await get_prices([c["coin_id"] for c in coins])
    except RateLimited:
        await m.answer("Сервис цен просит подождать. Попробуй через минуту.")
        return
    except Exception:
        logging.exception("Не получилось получить цены")
        await m.answer("Не получилось получить цены, попробуй чуть позже.")
        return
    lines = []
    for c in coins:
        p = data.get(c["coin_id"])
        if not p:
            lines.append(f"<b>{html.escape(c['symbol'])}</b>: нет данных")
            continue
        line = f"<b>{html.escape(c['symbol'])}</b>  {fmt_usd(p['usd'])}"
        if p.get("rub"):
            line += f"  ({fmt_rub(p['rub'])})"
        if p.get("chg") is not None:
            arrow = "📈" if p["chg"] >= 0 else "📉"
            line += f"\n{arrow} {p['chg']:+.1f}% за 24 часа"
        lines.append(line)
    await m.answer("\n\n".join(lines))


@router.message(Command("list"))
async def list_cmd(m: Message):
    ensure_user(m)
    s = user_settings(m.from_user.id)
    coins = user_coins(m.from_user.id)
    names = "\n".join(f"• {html.escape(c['symbol'])} ({html.escape(c['name'])})" for c in coins) or "пока пусто"
    await m.answer(
        f"<b>Слежу за:</b>\n{names}\n\n"
        f"Порог: <b>{s['threshold']:g}%</b>\n"
        f"Окно: <b>{s['window_min']} мин</b>"
    )


@router.message(Command("add"))
async def add_cmd(m: Message, command: CommandObject):
    ensure_user(m)
    query = (command.args or "").strip()
    if not query:
        await m.answer("Напиши монету: /add btc, /add ton или /add dogecoin")
        return
    if len(user_coins(m.from_user.id)) >= MAX_COINS:
        await m.answer(f"Максимум {MAX_COINS} монет. Убери ненужные через /remove.")
        return
    try:
        coin = await resolve_coin(query)
        if not coin:
            await m.answer(f"Не нашёл монету «{html.escape(query)}». Попробуй тикер, например btc или eth.")
            return
        prices = await get_prices([coin[0]])
    except RateLimited:
        await m.answer("Сервис цен просит подождать. Попробуй через минуту.")
        return
    except Exception:
        logging.exception("Ошибка при добавлении монеты")
        await m.answer("Не получилось найти монету, попробуй чуть позже.")
        return
    if coin[0] not in prices:
        await m.answer("Для этой монеты нет цены, добавить не получится.")
        return
    save_coin(*coin)
    q("INSERT OR IGNORE INTO watch (user_id, coin_id) VALUES (?, ?)", (m.from_user.id, coin[0]))
    await m.answer(
        f"Добавил <b>{html.escape(coin[1])}</b> ({html.escape(coin[2])}). "
        f"Сейчас {fmt_usd(prices[coin[0]]['usd'])}."
    )


@router.message(Command("remove"))
async def remove_cmd(m: Message, command: CommandObject):
    ensure_user(m)
    key = (command.args or "").strip().lower()
    if not key:
        await m.answer("Напиши монету: /remove btc")
        return
    for c in user_coins(m.from_user.id):
        if key in (c["coin_id"].lower(), c["symbol"].lower(), c["name"].lower()):
            q("DELETE FROM watch WHERE user_id=? AND coin_id=?", (m.from_user.id, c["coin_id"]))
            q("DELETE FROM alerts WHERE user_id=? AND coin_id=?", (m.from_user.id, c["coin_id"]))
            await m.answer(f"Убрал {html.escape(c['symbol'])} ✅")
            return
    await m.answer("Этой монеты нет в твоём списке. Посмотри /list")


@router.message(Command("threshold"))
async def threshold_cmd(m: Message, command: CommandObject):
    ensure_user(m)
    value = parse_number(command.args or "")
    if value is None or not 0.5 <= value <= 50:
        await m.answer("Напиши число от 0.5 до 50, например: /threshold 3")
        return
    q("UPDATE users SET threshold=? WHERE user_id=?", (value, m.from_user.id))
    await m.answer(f"Порог теперь <b>{value:g}%</b>")


@router.message(Command("window"))
async def window_cmd(m: Message, command: CommandObject):
    ensure_user(m)
    value = parse_number(command.args or "")
    if value is None or not 5 <= value <= 1440:
        await m.answer("Напиши число минут от 5 до 1440, например: /window 60")
        return
    q("UPDATE users SET window_min=? WHERE user_id=?", (int(value), m.from_user.id))
    await m.answer(f"Окно теперь <b>{int(value)} мин</b>")


@router.message()
async def other(m: Message):
    await m.answer("Не понял. Нажми /help, там все команды.")


# ---------- проверка цен ----------


async def notify(bot: Bot, user, text):
    try:
        await bot.send_message(user["chat_id"], text)
        return True
    except TelegramForbiddenError:
        logging.warning("Пользователь %s заблокировал бота, удаляю", user["user_id"])
        q("DELETE FROM watch WHERE user_id=?", (user["user_id"],))
        q("DELETE FROM alerts WHERE user_id=?", (user["user_id"],))
        q("DELETE FROM users WHERE user_id=?", (user["user_id"],))
    except TelegramBadRequest as e:
        logging.warning("Не отправить пользователю %s: %s", user["user_id"], e)
    except Exception as e:
        logging.warning("Сбой отправки пользователю %s: %s", user["user_id"], e)
    return False


async def cycle(bot: Bot):
    ids = [r["coin_id"] for r in q("SELECT DISTINCT coin_id FROM watch", many=True)]
    if not ids:
        return
    data = await fetch_prices(ids)
    now = int(time.time())
    for coin_id, p in data.items():
        q("INSERT INTO prices (coin_id, ts, usd) VALUES (?, ?, ?)", (coin_id, now, p["usd"]))
    q("DELETE FROM prices WHERE ts < ?", (now - 90000,))

    for user in q("SELECT * FROM users", many=True):
        since = now - user["window_min"] * 60
        for c in user_coins(user["user_id"]):
            cid = c["coin_id"]
            if cid not in data:
                continue
            cur = data[cid]["usd"]

            base = q(
                "SELECT ts, usd FROM prices WHERE coin_id=? AND ts>=? ORDER BY ts ASC LIMIT 1",
                (cid, since),
                one=True,
            )
            last = q(
                "SELECT ts, price FROM alerts WHERE user_id=? AND coin_id=?",
                (user["user_id"], cid),
                one=True,
            )
            if base is None:
                continue
            ref_ts, ref = base["ts"], base["usd"]
            # после уведомления следующее придёт только при новом скачке от той цены
            if last and last["ts"] >= since:
                ref_ts, ref = last["ts"], last["price"]
            if ref <= 0:
                continue

            change = (cur - ref) / ref * 100
            if abs(change) < user["threshold"]:
                continue

            minutes = max(1, round((now - ref_ts) / 60))
            arrow = "📈" if change > 0 else "📉"
            word = "вырос" if change > 0 else "упал"
            text = (
                f"{arrow} <b>{html.escape(c['symbol'])}</b> {word} на {abs(change):.1f}% за {minutes} мин\n"
                f"Сейчас: {fmt_usd(cur)}"
            )
            if data[cid].get("rub"):
                text += f" ({fmt_rub(data[cid]['rub'])})"
            text += f"\nБыло: {fmt_usd(ref)}"

            if await notify(bot, user, text):
                q(
                    "INSERT INTO alerts (user_id, coin_id, ts, price) VALUES (?, ?, ?, ?) "
                    "ON CONFLICT(user_id, coin_id) DO UPDATE SET ts=excluded.ts, price=excluded.price",
                    (user["user_id"], cid, now, cur),
                )


async def scheduler(bot: Bot):
    while True:
        wait = CFG["interval"]
        try:
            await cycle(bot)
        except RateLimited:
            logging.warning("CoinGecko просит подождать (429), пауза 2 минуты")
            wait = max(wait, 120)
        except Exception:
            logging.exception("Ошибка в цикле проверки")
        await asyncio.sleep(wait)


async def main():
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    init_db()
    bot = Bot(token=CFG["token"], default=DefaultBotProperties(parse_mode=ParseMode.HTML))
    dp = Dispatcher()
    dp.include_router(router)
    await bot.set_my_commands(
        [
            BotCommand(command="price", description="Цены сейчас"),
            BotCommand(command="list", description="Мои монеты и настройки"),
            BotCommand(command="add", description="Добавить монету"),
            BotCommand(command="remove", description="Убрать монету"),
            BotCommand(command="threshold", description="Порог изменения, %"),
            BotCommand(command="window", description="Окно в минутах"),
            BotCommand(command="help", description="Как пользоваться"),
        ]
    )
    task = asyncio.create_task(scheduler(bot))
    logging.info("Бот запущен, проверка цен каждые %s сек", CFG["interval"])
    try:
        await dp.start_polling(bot)
    finally:
        task.cancel()


if __name__ == "__main__":
    asyncio.run(main())
