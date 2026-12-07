from __future__ import annotations

import asyncio
import html
import json
import logging
import os
import re
import secrets
import time
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from typing import Any

import aiosqlite
from aiogram import Bot, Dispatcher, F
from aiogram.client.default import DefaultBotProperties
from aiogram.client.session.aiohttp import AiohttpSession
from aiogram.client.telegram import TelegramAPIServer
from aiogram.enums import ParseMode
from aiogram.exceptions import TelegramBadRequest, TelegramForbiddenError, TelegramNetworkError, TelegramRetryAfter
from aiogram.filters import CommandStart
from aiogram.fsm.context import FSMContext
from aiogram.fsm.state import State, StatesGroup
from aiogram.types import (
    CallbackQuery, InlineKeyboardButton, InlineKeyboardMarkup, LabeledPrice,
    Message, PreCheckoutQuery,
)
from aiogram.utils.keyboard import InlineKeyboardBuilder
from dotenv import load_dotenv

load_dotenv()
logging.basicConfig(level=os.getenv("LOG_LEVEL", "INFO"))
log = logging.getLogger("nyxgram_autoads")

TOKEN = os.getenv("NYXGRAM_BOT_TOKEN", "1780245836:RqiwjHt2PmccoSXv-843HO8LPwoIVsQCrzL").strip()
ADMIN_IDS = {int(x) for x in os.getenv("ADMIN_IDS", os.getenv("ADMIN_ID", "1780244725")).split(",") if x.strip().isdigit()}
DB_PATH = os.getenv("DB_PATH", "data/autoads.sqlite3")
API_BASE = "https://nyxgram.new.tg"
POLLING_TIMEOUT = int(os.getenv("POLLING_TIMEOUT", "30"))
MIN_INTERVAL_MINUTES = 360  # conservative anti-flood default: 6 hours
MAX_TARGETS_PER_CAMPAIGN = 20
MAX_CAMPAIGNS_PER_USER = 20
MAX_AD_TEXT = 3500

if not TOKEN:
    raise RuntimeError("Переменная NYXGRAM_BOT_TOKEN не задана в окружении.")

os.makedirs(os.path.dirname(DB_PATH) or ".", exist_ok=True)
session = AiohttpSession(api=TelegramAPIServer.from_base(API_BASE))
bot = Bot(TOKEN, session=session, default=DefaultBotProperties(parse_mode=ParseMode.HTML))
dp = Dispatcher()

DEFAULT_PLANS = [
    ("1 час", 1000, 1), ("3 часа", 2500, 3), ("5 часов", 4000, 5),
    ("10 часов", 7000, 10), ("24 часа", 17500, 24),
    ("3 дня", 30000, 72), ("7 дней", 50000, 168),
]
INTERVALS = [(360, "Каждые 6 часов"), (720, "Каждые 12 часов"), (1440, "Раз в сутки")]

class Flow(StatesGroup):
    waiting_chat = State()
    waiting_ad = State()
    waiting_button = State()
    waiting_interval = State()
    selecting_targets = State()
    waiting_promo = State()
    waiting_promo_create = State()
    waiting_plan_edit = State()
    waiting_broadcast = State()


def utcnow() -> datetime:
    return datetime.now(timezone.utc)


def iso(dt: datetime) -> str:
    return dt.astimezone(timezone.utc).isoformat(timespec="seconds")


def parse_dt(value: str | None) -> datetime | None:
    if not value:
        return None
    result = datetime.fromisoformat(value)
    return result.replace(tzinfo=timezone.utc) if result.tzinfo is None else result


def esc(value: Any) -> str:
    return html.escape(str(value or ""), quote=True)


def is_admin(user_id: int) -> bool:
    return user_id in ADMIN_IDS


async def connect() -> aiosqlite.Connection:
    con = await aiosqlite.connect(DB_PATH, timeout=30)
    con.row_factory = aiosqlite.Row
    await con.execute("PRAGMA foreign_keys=ON")
    await con.execute("PRAGMA busy_timeout=30000")
    return con


async def init_db() -> None:
    async with await connect() as con:
        await con.execute("PRAGMA journal_mode=WAL")
        await con.executescript("""
        CREATE TABLE IF NOT EXISTS users(
          user_id INTEGER PRIMARY KEY, username TEXT, first_name TEXT,
          joined_at TEXT NOT NULL, blocked INTEGER NOT NULL DEFAULT 0
        );
        CREATE TABLE IF NOT EXISTS plans(
          plan_id INTEGER PRIMARY KEY AUTOINCREMENT, title TEXT NOT NULL UNIQUE,
          stars INTEGER NOT NULL CHECK(stars>0), hours INTEGER NOT NULL CHECK(hours>0),
          active INTEGER NOT NULL DEFAULT 1
        );
        CREATE TABLE IF NOT EXISTS subscriptions(
          user_id INTEGER PRIMARY KEY, expires_at TEXT NOT NULL,
          FOREIGN KEY(user_id) REFERENCES users(user_id)
        );
        CREATE TABLE IF NOT EXISTS chats(
          id INTEGER PRIMARY KEY AUTOINCREMENT, owner_id INTEGER NOT NULL,
          chat_id TEXT NOT NULL, title TEXT NOT NULL, chat_type TEXT,
          added_at TEXT NOT NULL, UNIQUE(owner_id,chat_id),
          FOREIGN KEY(owner_id) REFERENCES users(user_id)
        );
        CREATE TABLE IF NOT EXISTS campaigns(
          id INTEGER PRIMARY KEY AUTOINCREMENT, owner_id INTEGER NOT NULL,
          body TEXT NOT NULL, media_type TEXT, file_id TEXT,
          button_text TEXT, button_url TEXT, interval_minutes INTEGER NOT NULL,
          active INTEGER NOT NULL DEFAULT 1, next_run TEXT NOT NULL,
          created_at TEXT NOT NULL, last_status TEXT DEFAULT 'Ожидает публикации',
          FOREIGN KEY(owner_id) REFERENCES users(user_id)
        );
        CREATE TABLE IF NOT EXISTS campaign_chats(
          campaign_id INTEGER NOT NULL, chat_id TEXT NOT NULL,
          PRIMARY KEY(campaign_id,chat_id),
          FOREIGN KEY(campaign_id) REFERENCES campaigns(id) ON DELETE CASCADE
        );
        CREATE TABLE IF NOT EXISTS publication_log(
          id INTEGER PRIMARY KEY AUTOINCREMENT, campaign_id INTEGER NOT NULL,
          chat_id TEXT NOT NULL, status TEXT NOT NULL, details TEXT,
          published_at TEXT NOT NULL,
          FOREIGN KEY(campaign_id) REFERENCES campaigns(id) ON DELETE CASCADE
        );
        CREATE TABLE IF NOT EXISTS promos(
          code TEXT PRIMARY KEY, hours INTEGER NOT NULL CHECK(hours>0),
          max_uses INTEGER NOT NULL CHECK(max_uses>0), uses INTEGER NOT NULL DEFAULT 0,
          active INTEGER NOT NULL DEFAULT 1, created_at TEXT NOT NULL
        );
        CREATE TABLE IF NOT EXISTS promo_uses(
          code TEXT NOT NULL, user_id INTEGER NOT NULL, used_at TEXT NOT NULL,
          PRIMARY KEY(code,user_id), FOREIGN KEY(code) REFERENCES promos(code)
        );
        CREATE TABLE IF NOT EXISTS pending_payments(
          payload TEXT PRIMARY KEY, user_id INTEGER NOT NULL, plan_id INTEGER NOT NULL,
          stars INTEGER NOT NULL, hours INTEGER NOT NULL, title TEXT NOT NULL,
          created_at TEXT NOT NULL, status TEXT NOT NULL DEFAULT 'pending'
        );
        CREATE TABLE IF NOT EXISTS payments(
          charge_id TEXT PRIMARY KEY, user_id INTEGER NOT NULL, stars INTEGER NOT NULL,
          plan_title TEXT NOT NULL, created_at TEXT NOT NULL, payload TEXT NOT NULL UNIQUE
        );
        CREATE INDEX IF NOT EXISTS idx_campaign_due ON campaigns(active,next_run);
        CREATE INDEX IF NOT EXISTS idx_campaign_owner ON campaigns(owner_id,id);
        CREATE INDEX IF NOT EXISTS idx_chats_owner ON chats(owner_id,id);
        """)
        cur = await con.execute("SELECT COUNT(*) AS n FROM plans")
        row = await cur.fetchone()
        if row["n"] == 0:
            await con.executemany("INSERT INTO plans(title,stars,hours) VALUES(?,?,?)", DEFAULT_PLANS)
        # Forward-compatible migrations for databases created by AutoAds v1.
        migrations = {
            "users": {"blocked": "INTEGER NOT NULL DEFAULT 0"},
            "chats": {"chat_type": "TEXT", "added_at": "TEXT"},
            "campaigns": {"button_text": "TEXT", "button_url": "TEXT", "last_status": "TEXT DEFAULT 'Ожидает публикации'"},
            "promos": {"created_at": "TEXT"},
            "payments": {"payload": "TEXT"},
        }
        for table, columns in migrations.items():
            cur = await con.execute(f"PRAGMA table_info({table})")
            existing = {row[1] for row in await cur.fetchall()}
            for column, declaration in columns.items():
                if column not in existing:
                    await con.execute(f"ALTER TABLE {table} ADD COLUMN {column} {declaration}")
        await con.execute("CREATE UNIQUE INDEX IF NOT EXISTS idx_payments_payload ON payments(payload)")
        await con.commit()


async def register_user(user) -> None:
    async with await connect() as con:
        await con.execute("""INSERT INTO users(user_id,username,first_name,joined_at)
            VALUES(?,?,?,?) ON CONFLICT(user_id) DO UPDATE SET
            username=excluded.username,first_name=excluded.first_name""",
            (user.id, user.username, user.first_name, iso(utcnow())))
        await con.commit()


async def get_expiry(user_id: int) -> datetime | None:
    async with await connect() as con:
        cur = await con.execute("SELECT expires_at FROM subscriptions WHERE user_id=?", (user_id,))
        row = await cur.fetchone()
        return parse_dt(row["expires_at"]) if row else None


async def has_access(user_id: int) -> bool:
    expiry = await get_expiry(user_id)
    return bool(expiry and expiry > utcnow())


def menu_kb(user_id: int) -> InlineKeyboardMarkup:
    b = InlineKeyboardBuilder()
    b.button(text="➕ Создать кампанию", callback_data="campaign_new")
    b.button(text="📚 Мои кампании", callback_data="campaign_list")
    b.button(text="💬 Мои площадки", callback_data="chat_list")
    b.button(text="⭐ Подписка", callback_data="subscription")
    b.button(text="🎟 Промокод", callback_data="promo")
    b.button(text="📊 Статистика", callback_data="stats")
    if is_admin(user_id):
        b.button(text="🛠 Панель администратора", callback_data="admin")
    b.adjust(2, 2, 2, 1)
    return b.as_markup()


def back_kb(dest="home"):
    return InlineKeyboardMarkup(inline_keyboard=[[InlineKeyboardButton(text="‹ Назад", callback_data=dest)]])


async def show_home(target: Message | CallbackQuery, user_id: int, first_name: str = "") -> None:
    expiry = await get_expiry(user_id)
    active = bool(expiry and expiry > utcnow())
    access_line = f"Доступ до: <b>{expiry.astimezone().strftime('%d.%m.%Y %H:%M')}</b>" if active else "Доступ: <b>не активен</b>"
    text = (f"<b>AutoAds</b>  <i>· управление рекламными кампаниями</i>\n\n"
            f"Привет, {esc(first_name or 'пользователь')}!\n{access_line}\n\n"
            "Создавай публикации, выбирай разрешённые площадки и управляй расписанием в одном месте.")
    if isinstance(target, Message):
        await target.answer(text, reply_markup=menu_kb(user_id))
    else:
        await safe_edit(target.message, text, menu_kb(user_id))


async def safe_edit(message: Message, text: str, markup=None) -> None:
    try:
        await message.edit_text(text, reply_markup=markup)
    except TelegramBadRequest as exc:
        if "message is not modified" not in str(exc).lower():
            raise


async def require_access(call: CallbackQuery) -> bool:
    if await has_access(call.from_user.id):
        return True
    await call.answer("Нужна активная подписка", show_alert=True)
    await show_subscription(call.message, call.from_user.id)
    return False


async def show_subscription(message: Message, user_id: int) -> None:
    expiry = await get_expiry(user_id)
    status = (f"Активна до <b>{expiry.astimezone().strftime('%d.%m.%Y %H:%M')}</b>" if expiry and expiry > utcnow()
              else "Подписка не активна")
    async with await connect() as con:
        cur = await con.execute("SELECT plan_id,title,stars,hours FROM plans WHERE active=1 ORDER BY stars")
        plans = await cur.fetchall()
    b = InlineKeyboardBuilder()
    for p in plans:
        b.button(text=f"{p['title']} · ⭐ {p['stars']:,}".replace(",", " "), callback_data=f"buy:{p['plan_id']}")
    b.button(text="‹ Главное меню", callback_data="home")
    b.adjust(1)
    await safe_edit(message, f"<b>Подписка AutoAds</b>\n{status}\n\nВыбери срок доступа:", b.as_markup())


@dp.message(CommandStart())
async def start(message: Message, state: FSMContext):
    await state.clear()
    await register_user(message.from_user)
    await show_home(message, message.from_user.id, message.from_user.first_name)


@dp.callback_query(F.data == "home")
async def home_cb(call: CallbackQuery, state: FSMContext):
    await state.clear(); await call.answer()
    await show_home(call, call.from_user.id, call.from_user.first_name)


@dp.callback_query(F.data == "subscription")
async def subscription_cb(call: CallbackQuery):
    await call.answer(); await show_subscription(call.message, call.from_user.id)


@dp.callback_query(F.data.startswith("buy:"))
async def buy_plan(call: CallbackQuery):
    await call.answer()
    try:
        plan_id = int(call.data.split(":", 1)[1])
    except ValueError:
        return await call.message.answer("Не удалось определить тариф. Открой раздел подписки ещё раз.")
    async with await connect() as con:
        cur = await con.execute("SELECT title,stars,hours FROM plans WHERE plan_id=? AND active=1", (plan_id,))
        plan = await cur.fetchone()
        if not plan:
            return await call.message.answer("Тариф больше недоступен.")
        payload = "aa2_" + secrets.token_urlsafe(18)
        await con.execute("INSERT INTO pending_payments(payload,user_id,plan_id,stars,hours,title,created_at) VALUES(?,?,?,?,?,?,?)",
                          (payload, call.from_user.id, plan_id, plan["stars"], plan["hours"], plan["title"], iso(utcnow())))
        await con.commit()
    try:
        await bot.send_invoice(chat_id=call.from_user.id, title=f"AutoAds — {plan['title']}",
            description=f"Доступ к функциям AutoAds на {plan['title']}.", payload=payload,
            provider_token="", currency="XTR", prices=[LabeledPrice(label=f"Доступ: {plan['title']}", amount=plan["stars"])])
    except Exception:
        log.exception("Invoice delivery failed for user %s", call.from_user.id)
        await call.message.answer("Не удалось выставить счёт. Попробуй ещё раз позже.")


@dp.pre_checkout_query()
async def pre_checkout(query: PreCheckoutQuery):
    async with await connect() as con:
        cur = await con.execute("SELECT user_id,stars,created_at,status FROM pending_payments WHERE payload=?", (query.invoice_payload,))
        row = await cur.fetchone()
    valid = bool(row and row["status"] == "pending" and row["user_id"] == query.from_user.id
                 and row["stars"] == query.total_amount and query.currency == "XTR"
                 and parse_dt(row["created_at"]) and parse_dt(row["created_at"]) > utcnow() - timedelta(hours=2))
    await query.answer(ok=valid, error_message=None if valid else "Счёт устарел или не прошёл проверку. Создай новый.")


@dp.message(F.successful_payment)
async def payment_success(message: Message):
    payment = message.successful_payment
    user_id = message.from_user.id
    async with await connect() as con:
        await con.execute("BEGIN IMMEDIATE")
        cur = await con.execute("SELECT * FROM pending_payments WHERE payload=?", (payment.invoice_payload,))
        pending = await cur.fetchone()
        if not pending or pending["user_id"] != user_id or pending["stars"] != payment.total_amount or payment.currency != "XTR":
            await con.rollback()
            log.error("Unmatched successful payment from user %s", user_id)
            return await message.answer("Платёж получен, но не удалось автоматически сопоставить счёт. Обратись в поддержку с ID платежа.")
        cur = await con.execute("SELECT 1 FROM payments WHERE charge_id=? OR payload=?", (payment.telegram_payment_charge_id, payment.invoice_payload))
        if await cur.fetchone():
            await con.commit()
            return await message.answer("Этот платёж уже обработан. Подписка повторно не продлевалась.")
        cur = await con.execute("SELECT expires_at FROM subscriptions WHERE user_id=?", (user_id,))
        old = await cur.fetchone()
        old_expiry = parse_dt(old["expires_at"]) if old else None
        base = old_expiry if old_expiry and old_expiry > utcnow() else utcnow()
        expiry = base + timedelta(hours=pending["hours"])
        await con.execute("INSERT INTO subscriptions(user_id,expires_at) VALUES(?,?) ON CONFLICT(user_id) DO UPDATE SET expires_at=excluded.expires_at",
                          (user_id, iso(expiry)))
        await con.execute("INSERT INTO payments(charge_id,user_id,stars,plan_title,created_at,payload) VALUES(?,?,?,?,?,?)",
                          (payment.telegram_payment_charge_id, user_id, payment.total_amount, pending["title"], iso(utcnow()), payment.invoice_payload))
        await con.execute("UPDATE pending_payments SET status='paid' WHERE payload=?", (payment.invoice_payload,))
        await con.commit()
    await message.answer(f"<b>Оплата подтверждена!</b>\nПодписка активна до <b>{expiry.astimezone().strftime('%d.%m.%Y %H:%M')}</b>.", reply_markup=menu_kb(user_id))


@dp.callback_query(F.data == "chat_list")
async def chat_list(call: CallbackQuery):
    await call.answer()
    async with await connect() as con:
        cur = await con.execute("SELECT id,title,chat_id,chat_type FROM chats WHERE owner_id=? ORDER BY title", (call.from_user.id,))
        rows = await cur.fetchall()
    b = InlineKeyboardBuilder(); b.button(text="➕ Подключить площадку", callback_data="chat_add")
    for row in rows:
        b.button(text=f"✖ {row['title'][:35]}", callback_data=f"chat_del:{row['id']}")
    b.button(text="‹ Главное меню", callback_data="home"); b.adjust(1)
    body = "\n".join(f"• <b>{esc(r['title'])}</b> · <code>{esc(r['chat_id'])}</code> · {esc(r['chat_type'] or 'чат')}" for r in rows)
    await safe_edit(call.message, "<b>Подключённые площадки</b>\n\n" + (body or "Пока нет подключённых площадок.") +
                    "\n\nДобавь AutoAds в чат и предоставь ему право публиковать сообщения.", b.as_markup())


@dp.callback_query(F.data == "chat_add")
async def chat_add(call: CallbackQuery, state: FSMContext):
    await call.answer(); await state.set_state(Flow.waiting_chat)
    await safe_edit(call.message, "Отправь @username или числовой ID чата. AutoAds должен уже состоять в нём и иметь право отправки сообщений.", back_kb("chat_list"))


@dp.message(Flow.waiting_chat)
async def chat_add_value(message: Message, state: FSMContext):
    value = (message.text or "").strip()
    if not value or len(value) > 100:
        return await message.answer("Укажи @username или числовой ID чата.")
    try:
        chat = await bot.get_chat(value)
        me = await bot.get_me()
        member = await bot.get_chat_member(chat.id, me.id)
        status = getattr(member, "status", "")
        if status == "restricted":
            if not getattr(member, "is_member", False) or not getattr(member, "can_send_messages", False):
                return await message.answer("В этом чате боту запрещено отправлять сообщения.")
        elif status not in {"administrator", "creator", "member"}:
            return await message.answer("AutoAds не состоит в этом чате или не имеет доступа.")
        if chat.type == "channel" and status not in {"administrator", "creator"}:
            return await message.answer("Для публикации в канале боту нужны права администратора.")
        title = chat.title or chat.username or str(chat.id)
        async with await connect() as con:
            await con.execute("INSERT OR IGNORE INTO chats(owner_id,chat_id,title,chat_type,added_at) VALUES(?,?,?,?,?)",
                              (message.from_user.id, str(chat.id), title, chat.type, iso(utcnow())))
            await con.commit()
        await state.clear()
        await message.answer(f"<b>Площадка подключена</b>\n{esc(title)}", reply_markup=menu_kb(message.from_user.id))
    except Exception as exc:
        log.info("Chat validation failed: %s", exc)
        await message.answer("Не удалось проверить площадку. Проверь username/ID и права AutoAds.")


@dp.callback_query(F.data.startswith("chat_del:"))
async def chat_del(call: CallbackQuery):
    try: row_id = int(call.data.split(":", 1)[1])
    except ValueError: return await call.answer("Некорректный ID", show_alert=True)
    async with await connect() as con:
        await con.execute("DELETE FROM chats WHERE id=? AND owner_id=?", (row_id, call.from_user.id))
        await con.commit()
    await call.answer("Площадка удалена")
    await chat_list(call)


@dp.callback_query(F.data == "campaign_new")
async def campaign_new(call: CallbackQuery, state: FSMContext):
    await call.answer()
    if not await require_access(call): return
    async with await connect() as con:
        n = await (await con.execute("SELECT COUNT(*) FROM campaigns WHERE owner_id=?", (call.from_user.id,))).fetchone()
        chats = await (await con.execute("SELECT COUNT(*) FROM chats WHERE owner_id=?", (call.from_user.id,))).fetchone()
    if n[0] >= MAX_CAMPAIGNS_PER_USER:
        return await call.message.answer(f"Достигнут лимит: {MAX_CAMPAIGNS_PER_USER} кампаний.")
    if chats[0] == 0:
        return await safe_edit(call.message, "Сначала подключи хотя бы одну площадку.", back_kb("chat_list"))
    await state.set_state(Flow.waiting_ad)
    await safe_edit(call.message, "<b>Новая кампания · 1/4</b>\n\nПришли одним сообщением рекламный текст, фото с подписью или видео с подписью. Максимум 3500 символов.", back_kb())


@dp.message(Flow.waiting_ad)
async def receive_ad(message: Message, state: FSMContext):
    body = ""; media_type = None; file_id = None
    if message.photo:
        media_type, file_id, body = "photo", message.photo[-1].file_id, message.caption or ""
    elif message.video:
        media_type, file_id, body = "video", message.video.file_id, message.caption or ""
    elif message.text:
        body = message.text
    else:
        return await message.answer("Поддерживаются текст, фото и видео.")
    if len(body) > MAX_AD_TEXT:
        return await message.answer(f"Слишком длинный текст. Максимум {MAX_AD_TEXT} символов.")
    await state.update_data(body=body, media_type=media_type, file_id=file_id)
    await state.set_state(Flow.waiting_button)
    kb = InlineKeyboardMarkup(inline_keyboard=[
        [InlineKeyboardButton(text="Без кнопки", callback_data="ad_button:none")],
        [InlineKeyboardButton(text="Добавить кнопку-ссылку", callback_data="ad_button:add")],
        [InlineKeyboardButton(text="‹ Отмена", callback_data="home")],
    ])
    await message.answer("<b>Новая кампания · 2/4</b>\n\nДобавить кнопку со ссылкой под публикацией?", reply_markup=kb)


@dp.callback_query(F.data.startswith("ad_button:"))
async def choose_button(call: CallbackQuery, state: FSMContext):
    await call.answer()
    if call.data.endswith("add"):
        await state.update_data(button_mode=True)
        await state.set_state(Flow.waiting_button)
        await call.message.answer("Пришли кнопку в формате: <code>Текст кнопки | https://example.com</code>")
        return
    await state.update_data(button_text=None, button_url=None)
    await state.set_state(Flow.waiting_interval)
    await show_interval_choice(call.message)


@dp.message(Flow.waiting_button)
async def receive_button(message: Message, state: FSMContext):
    raw = (message.text or "").strip()
    if "|" not in raw:
        return await message.answer("Формат: <code>Текст кнопки | https://example.com</code>")
    label, url = [x.strip() for x in raw.split("|", 1)]
    if not label or len(label) > 32 or not re.fullmatch(r"https?://[^\s]+", url):
        return await message.answer("Проверь текст (до 32 символов) и ссылку (http:// или https://).")
    await state.update_data(button_text=label, button_url=url)
    await state.set_state(Flow.waiting_interval)
    await show_interval_choice(message)


async def show_interval_choice(message: Message):
    kb = InlineKeyboardMarkup(inline_keyboard=[
        [InlineKeyboardButton(text=label, callback_data=f"interval:{minutes}")] for minutes, label in INTERVALS
    ] + [[InlineKeyboardButton(text="‹ Отмена", callback_data="home")]])
    await message.answer("<b>Новая кампания · 3/4</b>\n\nВыбери безопасный интервал повторной публикации:", reply_markup=kb)


@dp.callback_query(F.data.startswith("interval:"))
async def select_interval(call: CallbackQuery, state: FSMContext):
    await call.answer()
    try: interval = int(call.data.split(":", 1)[1])
    except ValueError: return await call.answer("Неверный интервал", show_alert=True)
    if interval < MIN_INTERVAL_MINUTES:
        return await call.answer("Слишком частые публикации запрещены настройками", show_alert=True)
    async with await connect() as con:
        rows = await (await con.execute("SELECT id,title FROM chats WHERE owner_id=? ORDER BY title", (call.from_user.id,))).fetchall()
    data = await state.get_data()
    if not rows:
        await state.clear(); return await safe_edit(call.message, "Сначала подключи площадку.", back_kb("chat_list"))
    await state.update_data(interval=interval, selected_chat_ids=[])
    await state.set_state(Flow.selecting_targets)
    await render_target_picker(call.message, rows, [], interval)


async def render_target_picker(message: Message, rows, selected: list[int], interval: int):
    b = InlineKeyboardBuilder()
    for r in rows:
        mark = "☑" if r["id"] in selected else "□"
        b.button(text=f"{mark} {r['title'][:35]}", callback_data=f"target_toggle:{r['id']}")
    b.button(text=f"Создать кампанию ({len(selected)})", callback_data="target_done")
    b.button(text="‹ Отмена", callback_data="home")
    b.adjust(1)
    await safe_edit(message, f"<b>Новая кампания · 4/4</b>\n\nВыбери площадки (до {MAX_TARGETS_PER_CAMPAIGN}).\nВыбрано: <b>{len(selected)}</b>", b.as_markup())


@dp.callback_query(F.data.startswith("target_toggle:"))
async def target_toggle(call: CallbackQuery, state: FSMContext):
    try: row_id = int(call.data.split(":", 1)[1])
    except ValueError: return await call.answer("Некорректная площадка", show_alert=True)
    data = await state.get_data(); selected = list(data.get("selected_chat_ids", []))
    async with await connect() as con:
        exists = await (await con.execute("SELECT 1 FROM chats WHERE id=? AND owner_id=?", (row_id, call.from_user.id))).fetchone()
        rows = await (await con.execute("SELECT id,title FROM chats WHERE owner_id=? ORDER BY title", (call.from_user.id,))).fetchall()
    if not exists: return await call.answer("Площадка не найдена", show_alert=True)
    if row_id in selected: selected.remove(row_id)
    elif len(selected) < MAX_TARGETS_PER_CAMPAIGN: selected.append(row_id)
    else: return await call.answer(f"Максимум {MAX_TARGETS_PER_CAMPAIGN} площадок", show_alert=True)
    await state.update_data(selected_chat_ids=selected)
    await call.answer()
    await render_target_picker(call.message, rows, selected, int(data.get("interval", 360)))


@dp.callback_query(F.data == "target_done")
async def target_done(call: CallbackQuery, state: FSMContext):
    data = await state.get_data(); selected = list(data.get("selected_chat_ids", []))
    if not selected: return await call.answer("Выбери хотя бы одну площадку", show_alert=True)
    async with await connect() as con:
        placeholders = ",".join("?" for _ in selected)
        rows = await (await con.execute(f"SELECT id,chat_id FROM chats WHERE owner_id=? AND id IN ({placeholders})", (call.from_user.id, *selected))).fetchall()
        if len(rows) != len(selected): return await call.answer("Список площадок изменился. Повтори выбор.", show_alert=True)
        cur = await con.execute("""INSERT INTO campaigns(owner_id,body,media_type,file_id,button_text,button_url,interval_minutes,active,next_run,created_at)
            VALUES(?,?,?,?,?,?,?,?,?,?)""", (call.from_user.id, data["body"], data.get("media_type"), data.get("file_id"),
            data.get("button_text"), data.get("button_url"), data["interval"], 1, iso(utcnow()), iso(utcnow())))
        campaign_id = cur.lastrowid
        await con.executemany("INSERT INTO campaign_chats(campaign_id,chat_id) VALUES(?,?)", [(campaign_id, r["chat_id"]) for r in rows])
        await con.commit()
    await state.clear(); await call.answer("Кампания создана")
    await safe_edit(call.message, f"<b>Кампания #{campaign_id} создана</b>\nПлощадок: {len(rows)}\nПервая публикация — в ближайшем цикле планировщика.", back_kb())


@dp.callback_query(F.data == "campaign_list")
async def campaign_list(call: CallbackQuery):
    await call.answer()
    async with await connect() as con:
        rows = await (await con.execute("SELECT id,active,interval_minutes,body,last_status FROM campaigns WHERE owner_id=? ORDER BY id DESC LIMIT 30", (call.from_user.id,))).fetchall()
    b = InlineKeyboardBuilder(); lines = []
    for r in rows:
        status = "🟢 работает" if r["active"] else "⏸ остановлена"
        preview = (r["body"] or "[медиа]").replace("\n", " ")[:55]
        lines.append(f"<b>#{r['id']}</b> · {status} · {r['interval_minutes']//60} ч.\n{esc(preview)}\n<i>{esc(r['last_status'])}</i>")
        b.button(text=f"{'⏸ Пауза' if r['active'] else '▶ Запуск'} · #{r['id']}", callback_data=f"camp_toggle:{r['id']}")
        b.button(text=f"🗑 Удалить · #{r['id']}", callback_data=f"camp_delete:{r['id']}")
    b.button(text="‹ Главное меню", callback_data="home"); b.adjust(1)
    await safe_edit(call.message, "<b>Мои кампании</b>\n\n" + ("\n\n".join(lines) or "Кампаний пока нет."), b.as_markup())


@dp.callback_query(F.data.startswith("camp_toggle:"))
async def camp_toggle(call: CallbackQuery):
    try: cid = int(call.data.split(":", 1)[1])
    except ValueError: return await call.answer("Некорректный ID", show_alert=True)
    async with await connect() as con:
        cur = await con.execute("SELECT active FROM campaigns WHERE id=? AND owner_id=?", (cid, call.from_user.id)); row = await cur.fetchone()
        if not row: return await call.answer("Кампания не найдена", show_alert=True)
        if not row["active"] and not await has_access(call.from_user.id):
            return await call.answer("Для запуска нужна подписка", show_alert=True)
        await con.execute("UPDATE campaigns SET active=?,next_run=? WHERE id=? AND owner_id=?", (0 if row["active"] else 1, iso(utcnow()), cid, call.from_user.id))
        await con.commit()
    await call.answer("Статус обновлён"); await campaign_list(call)


@dp.callback_query(F.data.startswith("camp_delete:"))
async def camp_delete(call: CallbackQuery):
    try: cid = int(call.data.split(":", 1)[1])
    except ValueError: return await call.answer("Некорректный ID", show_alert=True)
    async with await connect() as con:
        await con.execute("DELETE FROM campaigns WHERE id=? AND owner_id=?", (cid, call.from_user.id)); await con.commit()
    await call.answer("Кампания удалена"); await campaign_list(call)


@dp.callback_query(F.data == "stats")
async def stats(call: CallbackQuery):
    await call.answer()
    async with await connect() as con:
        camps = await (await con.execute("SELECT COUNT(*) FROM campaigns WHERE owner_id=?", (call.from_user.id,))).fetchone()
        active = await (await con.execute("SELECT COUNT(*) FROM campaigns WHERE owner_id=? AND active=1", (call.from_user.id,))).fetchone()
        pubs = await (await con.execute("SELECT COUNT(*) FROM publication_log l JOIN campaigns c ON c.id=l.campaign_id WHERE c.owner_id=? AND l.status='ok'", (call.from_user.id,))).fetchone()
        fails = await (await con.execute("SELECT COUNT(*) FROM publication_log l JOIN campaigns c ON c.id=l.campaign_id WHERE c.owner_id=? AND l.status!='ok'", (call.from_user.id,))).fetchone()
    await safe_edit(call.message, f"<b>Статистика</b>\nКампаний: <b>{camps[0]}</b>\nАктивных: <b>{active[0]}</b>\nУспешных публикаций: <b>{pubs[0]}</b>\nОшибок публикации: <b>{fails[0]}</b>", back_kb())


@dp.callback_query(F.data == "promo")
async def promo_enter(call: CallbackQuery, state: FSMContext):
    await call.answer(); await state.set_state(Flow.waiting_promo)
    await safe_edit(call.message, "Отправь промокод одним сообщением:", back_kb())


@dp.message(Flow.waiting_promo)
async def promo_apply(message: Message, state: FSMContext):
    code = (message.text or "").strip().upper()
    if not re.fullmatch(r"[A-Z0-9_-]{3,32}", code):
        return await message.answer("Промокод должен содержать 3–32 символа A–Z, 0–9, _ или -.")
    async with await connect() as con:
        await con.execute("BEGIN IMMEDIATE")
        promo = await (await con.execute("SELECT hours,max_uses,uses,active FROM promos WHERE code=?", (code,))).fetchone()
        if not promo or not promo["active"] or promo["uses"] >= promo["max_uses"]:
            await con.rollback(); await state.clear()
            return await message.answer("Промокод недействителен или лимит использований исчерпан.", reply_markup=menu_kb(message.from_user.id))
        already = await (await con.execute("SELECT 1 FROM promo_uses WHERE code=? AND user_id=?", (code, message.from_user.id))).fetchone()
        if already:
            await con.rollback(); await state.clear()
            return await message.answer("Ты уже использовал этот промокод.", reply_markup=menu_kb(message.from_user.id))
        old = await (await con.execute("SELECT expires_at FROM subscriptions WHERE user_id=?", (message.from_user.id,))).fetchone()
        old_exp = parse_dt(old["expires_at"]) if old else None
        base = old_exp if old_exp and old_exp > utcnow() else utcnow()
        expiry = base + timedelta(hours=promo["hours"])
        await con.execute("INSERT INTO promo_uses(code,user_id,used_at) VALUES(?,?,?)", (code, message.from_user.id, iso(utcnow())))
        await con.execute("UPDATE promos SET uses=uses+1 WHERE code=?", (code,))
        await con.execute("INSERT INTO subscriptions(user_id,expires_at) VALUES(?,?) ON CONFLICT(user_id) DO UPDATE SET expires_at=excluded.expires_at", (message.from_user.id, iso(expiry)))
        await con.commit()
    await state.clear()
    await message.answer(f"Промокод принят! Доступ до <b>{expiry.astimezone().strftime('%d.%m.%Y %H:%M')}</b>.", reply_markup=menu_kb(message.from_user.id))


@dp.callback_query(F.data == "admin")
async def admin_panel(call: CallbackQuery):
    if not is_admin(call.from_user.id): return await call.answer("Нет доступа", show_alert=True)
    await call.answer()
    kb = InlineKeyboardMarkup(inline_keyboard=[
        [InlineKeyboardButton(text="📊 Общая статистика", callback_data="admin_stats")],
        [InlineKeyboardButton(text="💳 Тарифы", callback_data="admin_plans")],
        [InlineKeyboardButton(text="🎟 Создать промокод", callback_data="admin_promo")],
        [InlineKeyboardButton(text="📨 Объявление пользователям", callback_data="admin_broadcast")],
        [InlineKeyboardButton(text="‹ Главное меню", callback_data="home")],
    ])
    await safe_edit(call.message, "<b>Панель администратора</b>\nУправление тарифами, промокодами и сервисом.", kb)


@dp.callback_query(F.data == "admin_stats")
async def admin_stats(call: CallbackQuery):
    if not is_admin(call.from_user.id): return await call.answer("Нет доступа", show_alert=True)
    await call.answer()
    async with await connect() as con:
        q = {}
        for key, sql in {
            "users": "SELECT COUNT(*) FROM users", "campaigns": "SELECT COUNT(*) FROM campaigns",
            "active": "SELECT COUNT(*) FROM subscriptions WHERE expires_at>?",
            "stars": "SELECT COALESCE(SUM(stars),0) FROM payments",
            "posts": "SELECT COUNT(*) FROM publication_log WHERE status='ok'",
        }.items():
            args = (iso(utcnow()),) if key == "active" else ()
            q[key] = (await (await con.execute(sql, args)).fetchone())[0]
    await safe_edit(call.message, f"<b>Статистика сервиса</b>\nПользователей: {q['users']}\nКампаний: {q['campaigns']}\nАктивных подписок: {q['active']}\nУспешных публикаций: {q['posts']}\nПолучено звёзд: ⭐ {q['stars']}", back_kb("admin"))


@dp.callback_query(F.data == "admin_plans")
async def admin_plans(call: CallbackQuery):
    if not is_admin(call.from_user.id): return await call.answer("Нет доступа", show_alert=True)
    await call.answer()
    async with await connect() as con:
        rows = await (await con.execute("SELECT plan_id,title,stars,hours,active FROM plans ORDER BY plan_id")).fetchall()
    b = InlineKeyboardBuilder(); lines = []
    for p in rows:
        lines.append(f"{'🟢' if p['active'] else '⚪'} {esc(p['title'])} — ⭐{p['stars']} / {p['hours']} ч.")
        b.button(text=f"✏ {p['title']} ({p['stars']}⭐)", callback_data=f"plan_edit:{p['plan_id']}")
        b.button(text=f"{'Выключить' if p['active'] else 'Включить'} · {p['title']}", callback_data=f"plan_toggle:{p['plan_id']}")
    b.button(text="‹ Админ-панель", callback_data="admin"); b.adjust(1)
    await safe_edit(call.message, "<b>Тарифы</b>\n" + "\n".join(lines) + "\n\nИзменение: <code>Название | цена | часы</code>", b.as_markup())


@dp.callback_query(F.data.startswith("plan_edit:"))
async def plan_edit(call: CallbackQuery, state: FSMContext):
    if not is_admin(call.from_user.id): return await call.answer("Нет доступа", show_alert=True)
    try: pid = int(call.data.split(":", 1)[1])
    except ValueError: return await call.answer("Некорректный ID", show_alert=True)
    await state.set_state(Flow.waiting_plan_edit); await state.update_data(plan_id=pid)
    await call.answer()
    await safe_edit(call.message, "Отправь новые значения: <code>Название | цена в звёздах | часы</code>\nНапример: <code>24 часа | 17500 | 24</code>", back_kb("admin_plans"))


@dp.message(Flow.waiting_plan_edit)
async def plan_edit_save(message: Message, state: FSMContext):
    if not is_admin(message.from_user.id): return
    try:
        title, stars, hours = [x.strip() for x in (message.text or "").split("|", 2)]
        stars, hours = int(stars), int(hours)
        if not title or len(title) > 40 or not (1 <= stars <= 10_000_000 and 1 <= hours <= 8760): raise ValueError
        data = await state.get_data()
        async with await connect() as con:
            await con.execute("UPDATE plans SET title=?,stars=?,hours=? WHERE plan_id=?", (title, stars, hours, data["plan_id"]))
            await con.commit()
        await state.clear(); await message.answer("Тариф обновлён.", reply_markup=menu_kb(message.from_user.id))
    except Exception:
        await message.answer("Неверный формат. Пример: <code>24 часа | 17500 | 24</code>")


@dp.callback_query(F.data.startswith("plan_toggle:"))
async def plan_toggle(call: CallbackQuery):
    if not is_admin(call.from_user.id): return await call.answer("Нет доступа", show_alert=True)
    try: pid = int(call.data.split(":", 1)[1])
    except ValueError: return await call.answer("Некорректный ID", show_alert=True)
    async with await connect() as con:
        await con.execute("UPDATE plans SET active=1-active WHERE plan_id=?", (pid,)); await con.commit()
    await call.answer("Статус тарифа изменён"); await admin_plans(call)


@dp.callback_query(F.data == "admin_promo")
async def admin_promo(call: CallbackQuery, state: FSMContext):
    if not is_admin(call.from_user.id): return await call.answer("Нет доступа", show_alert=True)
    await call.answer(); await state.set_state(Flow.waiting_promo_create)
    await safe_edit(call.message, "Формат промокода: <code>КОД:ЧАСЫ:ЛИМИТ</code>\nПример: <code>WELCOME:24:50</code>", back_kb("admin"))


@dp.message(Flow.waiting_promo_create)
async def promo_create(message: Message, state: FSMContext):
    if not is_admin(message.from_user.id): return
    try:
        code, hours, limit = (message.text or "").strip().upper().split(":")
        hours, limit = int(hours), int(limit)
        if not re.fullmatch(r"[A-Z0-9_-]{3,32}", code) or not (1 <= hours <= 8760 and 1 <= limit <= 100000): raise ValueError
        async with await connect() as con:
            await con.execute("INSERT INTO promos(code,hours,max_uses,created_at) VALUES(?,?,?,?)", (code, hours, limit, iso(utcnow())))
            await con.commit()
        await state.clear(); await message.answer(f"Промокод <code>{code}</code> создан: {hours} ч., лимит {limit}.", reply_markup=menu_kb(message.from_user.id))
    except aiosqlite.IntegrityError:
        await message.answer("Такой промокод уже существует. Выбери другое название.")
    except Exception:
        await message.answer("Неверный формат. Пример: <code>WELCOME:24:50</code>")


@dp.callback_query(F.data == "admin_broadcast")
async def admin_broadcast(call: CallbackQuery, state: FSMContext):
    if not is_admin(call.from_user.id): return await call.answer("Нет доступа", show_alert=True)
    await call.answer(); await state.set_state(Flow.waiting_broadcast)
    await safe_edit(call.message, "Пришли текст объявления всем пользователям AutoAds. Отправка будет ограничена скоростью, заблокировавшие бота будут пропущены.", back_kb("admin"))


@dp.message(Flow.waiting_broadcast)
async def broadcast_send(message: Message, state: FSMContext):
    if not is_admin(message.from_user.id): return
    body = (message.text or "").strip()
    if not body or len(body) > 3500: return await message.answer("Текст пустой или слишком длинный (макс. 3500).")
    await state.clear()
    async with await connect() as con:
        users = await (await con.execute("SELECT user_id FROM users WHERE blocked=0")).fetchall()
    ok = 0; failed = 0
    for u in users:
        try:
            await bot.send_message(u["user_id"], body, parse_mode=None)
            ok += 1
        except TelegramRetryAfter as exc:
            await asyncio.sleep(min(float(exc.retry_after) + 1.0, 60.0))
            try:
                await bot.send_message(u["user_id"], body, parse_mode=None)
                ok += 1
            except TelegramForbiddenError:
                failed += 1
                async with await connect() as con:
                    await con.execute("UPDATE users SET blocked=1 WHERE user_id=?", (u["user_id"],)); await con.commit()
            except Exception:
                failed += 1
                log.exception("Broadcast retry failed for user %s", u["user_id"])
        except TelegramForbiddenError:
            failed += 1
            async with await connect() as con:
                await con.execute("UPDATE users SET blocked=1 WHERE user_id=?", (u["user_id"],)); await con.commit()
        except Exception:
            failed += 1
            log.exception("Broadcast failed for user %s", u["user_id"])
        await asyncio.sleep(0.06)
    await message.answer(f"Рассылка завершена. Доставлено: {ok}; не доставлено: {failed}.", reply_markup=menu_kb(message.from_user.id))


async def send_campaign_post(target: str, body: str, media_type: str | None, file_id: str | None,
                             button_text: str | None, button_url: str | None):
    markup = None
    if button_text and button_url:
        markup = InlineKeyboardMarkup(inline_keyboard=[[InlineKeyboardButton(text=button_text, url=button_url)]])
    # User-supplied ad text is sent as plain text, never parsed as HTML/Markdown.
    if media_type == "photo":
        await bot.send_photo(target, file_id, caption=body or None, reply_markup=markup, parse_mode=None)
    elif media_type == "video":
        await bot.send_video(target, file_id, caption=body or None, reply_markup=markup, parse_mode=None)
    else:
        await bot.send_message(target, body, reply_markup=markup, parse_mode=None, disable_web_page_preview=False)


async def campaign_worker():
    while True:
        try:
            # Claim due campaigns before sending. This avoids duplicate bursts after a restart;
            # a crash between claim and send may skip one cycle, which is safer than duplicate ads.
            async with await connect() as con:
                await con.execute("BEGIN IMMEDIATE")
                rows = await (await con.execute("""SELECT c.* FROM campaigns c
                    JOIN subscriptions s ON s.user_id=c.owner_id
                    WHERE c.active=1 AND c.next_run<=? AND s.expires_at>? ORDER BY c.next_run LIMIT 25""",
                    (iso(utcnow()), iso(utcnow())))).fetchall()
                for r in rows:
                    next_time = utcnow() + timedelta(minutes=r["interval_minutes"])
                    await con.execute("UPDATE campaigns SET next_run=? WHERE id=? AND next_run=?",
                                      (iso(next_time), r["id"], r["next_run"]))
                await con.commit()
            for campaign in rows:
                async with await connect() as con:
                    targets = await (await con.execute("SELECT chat_id FROM campaign_chats WHERE campaign_id=?", (campaign["id"],))).fetchall()
                success = 0; errors = 0
                for target_row in targets:
                    target = target_row["chat_id"]
                    try:
                        await send_campaign_post(target, campaign["body"], campaign["media_type"], campaign["file_id"], campaign["button_text"], campaign["button_url"])
                        status, detail = "ok", "Опубликовано"
                        success += 1
                    except TelegramRetryAfter as exc:
                        status, detail = "error", f"Ограничение частоты: повтор через {exc.retry_after} сек."
                        errors += 1
                    except (TelegramForbiddenError, TelegramBadRequest) as exc:
                        status, detail = "error", str(exc)[:300]
                        errors += 1
                    except (TelegramNetworkError, Exception) as exc:
                        status, detail = "error", str(exc)[:300]
                        errors += 1
                    async with await connect() as con:
                        await con.execute("INSERT INTO publication_log(campaign_id,chat_id,status,details,published_at) VALUES(?,?,?,?,?)",
                                          (campaign["id"], target, status, detail, iso(utcnow())))
                        await con.commit()
                    # Avoid flooding the same destination when several campaigns are due together.
                    await asyncio.sleep(1.05)
                result = f"Успешно: {success}; ошибок: {errors}"
                async with await connect() as con:
                    await con.execute("UPDATE campaigns SET last_status=? WHERE id=?", (result, campaign["id"]))
                    await con.commit()
                try:
                    await bot.send_message(campaign["owner_id"], f"📣 Кампания #{campaign['id']}: {result}.")
                except Exception:
                    pass
        except asyncio.CancelledError:
            raise
        except Exception:
            log.exception("Campaign worker failure")
        await asyncio.sleep(15)


async def main():
    await init_db()
    me = await bot.get_me()
    log.info("AutoAds started as @%s (id=%s); API=%s", me.username, me.id, API_BASE)
    worker = asyncio.create_task(campaign_worker(), name="campaign-worker")
    try:
        await dp.start_polling(bot, allowed_updates=dp.resolve_used_update_types(), polling_timeout=POLLING_TIMEOUT, close_bot_session=False)
    finally:
        worker.cancel()
        try: await worker
        except asyncio.CancelledError: pass
        await bot.session.close()


if __name__ == "__main__":
    asyncio.run(main())
