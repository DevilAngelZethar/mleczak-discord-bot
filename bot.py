# bot.py
# Bot do organizacji eventów Albion Online
# Python 3.10+ | discord.py 2.x

import asyncio
import logging
import math
import shlex
import struct
import tempfile
import threading
import wave
import csv
from datetime import datetime, timedelta, timezone
import hashlib
import io
import importlib.util
import json
import os
import re
import random
import shutil
import sqlite3
import sys
import time
import traceback
from dataclasses import asdict, dataclass, field
from pathlib import Path
from urllib.parse import urlparse, parse_qs

import aiohttp
import discord
import yt_dlp
from discord import app_commands
from discord.ext import commands, tasks
from dotenv import load_dotenv


# ── Konfiguracja ─────────────────────────────────────────────────────────────
# Wczytuje sekrety z pliku .env obok bot.py; zmienne hostingu nadal mają pierwszeństwo.
load_dotenv(dotenv_path=Path(__file__).with_name(".env"), override=False)
TOKEN = os.getenv("DISCORD_TOKEN")
if not TOKEN:
    raise RuntimeError("Ustaw DISCORD_TOKEN w pliku .env lub w zmiennych środowiskowych.")

BOT_VERSION = "v1.01.64"
ERROR_RECIPIENT_ID = 1357986195585503284
# Tylko ta osoba może publikować zapowiedzi restartu.
RESTART_ANNOUNCER_ID = 1357986195585503284
# Wpisz później ID kanału. Wartość 0 oznacza kanał użycia komendy.
RESTART_NOTICE_CHANNEL_ID = 1583582646456422481
# Wstaw tutaj ID rang, które poza organizatorem mogą używać panelu eventu.
# Przykład: EVENT_MANAGER_ROLE_IDS = {123456789012345678, 987654321098765432}
EVENT_MANAGER_ROLE_IDS: set[int] = set(1560661114512220241,1560597026293420072)
# Rangi uprawnione do publicznych raportów /raporty i historii /zvz. Wstaw tu ID rang oficerskich.
BALANCE_REPORT_ROLE_IDS: set[int] = set(1560661114512220241,1560597026293420072)

TEMPLATE_FILE = Path(__file__).with_name("saved_templates.json")
DATABASE_FILE = Path(__file__).with_name("albion_bot.sqlite3")
template_lock = asyncio.Lock()

intents = discord.Intents.default()
intents.message_content = True  # Wymagane do odczytu numerów ról w wątkach
intents.guilds = True
intents.messages = True
intents.voice_states = True
bot = commands.Bot(command_prefix=commands.when_mentioned, intents=intents)

# Błędy są grupowane i wysyłane prywatnie, żeby nie zalewać odbiorcy powtórkami.
_error_queue: list[str] = []
_error_flush_task: asyncio.Task | None = None
_error_last_sent: dict[str, float] = {}
_error_suppressed: dict[str, int] = {}
_error_last_dm_at = 0.0
_startup_errors: list[tuple[BaseException, str]] = []
_bot_online_notified = False

# Nazwy map Black Zone z katalogu stref Albion Online; podpowiedzi nie obejmują miast,
# map Królewskiego Kontynentu, Mists ani Roads of Avalon.
# Źródło listy: https://albion-online-objectives.com/docs/guides/black-zone-maps/
ALBION_MAPS = (
    'Avalanche Incline',
    'Avalanche Ravine',
    'Battlebrae Flatland',
    'Battlebrae Grassland',
    'Battlebrae Lake',
    'Battlebrae Meadow',
    'Battlebrae Peaks',
    'Battlebrae Plain',
    'Black Monastery',
    'Bleachskull Desert',
    'Bleachskull Steppe',
    'Braemore Lowland',
    'Braemore Upland',
    'Brambleshore Hinterlands',
    'Citadel of Ash',
    'Daemonium Keep',
    'Darkbough Snag',
    'Deadpine Forest',
    'Deathreach Priory',
    'Deathwisp Bog',
    'Deathwisp Sink',
    'Deepwood Copse',
    'Deepwood Dell',
    'Deepwood Gorge',
    'Deepwood Pines',
    'Driftwood Glen',
    'Driftwood Hollow',
    'Driftwood Vale',
    'Drownfield Course',
    'Drownfield Fen',
    'Drownfield Mire',
    'Drownfield Quag',
    'Drownfield Rut',
    'Drownfield Sink',
    'Drownfield Slough',
    'Drownfield Wetland',
    'Drybasin Oasis',
    'Drybasin Riverbed',
    'Drytop Pillars',
    'Drytop Riverbed',
    'Dryvein Confluence',
    'Dryvein Cross',
    'Dryvein End',
    'Dryvein Oasis',
    'Dryvein Plain',
    'Dryvein Riverbed',
    'Dryvein Steppe',
    'Eldersleep',
    'Everwinter Crossing',
    'Everwinter Expanse',
    'Everwinter Gap',
    'Everwinter Gorge',
    'Everwinter Incline',
    'Everwinter Peak',
    'Everwinter Passage',
    'Everwinter Plain',
    'Everwinter Reach',
    'Everwinter Shores',
    'Eye of the Forest',
    'Farshore Bay',
    'Farshore Cape',
    'Farshore Drylands',
    'Farshore Esker',
    'Farshore Heath',
    'Farshore Lagoon',
    'Firesink Caldera',
    'Firesink Trench',
    'Flammog Desolation',
    'Flammog Fork',
    'Flammog Valley',
    'Flatrock Cliffs',
    'Flatrock Plateau',
    'Floatshoal Bight',
    'Floatshoal Fissure',
    'Floatshoal Floe',
    'Frostbite Chasm',
    'Frostbite Mountain',
    'Frostpeak Ascent',
    'Frostpeak Vista',
    'Frostseep Crevasse',
    'Frostseep Ravine',
    'Frostspring Passage',
    'Frostspring Volcano',
    'Giantweald Copse',
    'Giantweald Dale',
    'Giantweald Edge',
    'Giantweald Glade',
    'Giantweald Roots',
    'Giantweald Woods',
    'Glacierbreak Summit',
    'Glacierfall Canyon',
    'Glacierfall Cross',
    'Glacierfall Fissure',
    'Glacierfall Pass',
    'Glacierfall Passage',
    'Glacierfall Valley',
    'Gravemound Brim',
    'Gravemound Cliffs',
    'Gravemound Hills',
    'Gravemound Knoll',
    'Gravemound Slope',
    'Greenhollow Copse',
    'Greenhollow Vale',
    'Greenshore Bay',
    'Greenshore Peninsula',
    'Hightree Borderlands',
    'Hightree Cliffs',
    'Hightree Dale',
    'Hightree Enclave',
    'Hightree Glade',
    'Hightree Hillock',
    'Hightree Isle',
    'Hightree Lake',
    'Hightree Levee',
    'Hightree Pass',
    'Hightree Steep',
    'Hightree Strand',
    'Highstone Grassland',
    'Highstone Loch',
    'Highstone Meadow',
    'Highstone Mound',
    'Highstone Plains',
    'Highstone Plateau',
    'Iceburn Cliffs',
    'Iceburn Firth',
    'Iceburn Peaks',
    'Iceburn Tundra',
    'Longfen Arms',
    'Longfen Marsh',
    'Longfen Veins',
    'Meltwater Bog',
    'Meltwater Channel',
    'Meltwater Delta',
    'Meltwater Sump',
    'Mudfoot Mounds',
    'Mudfoot Sump',
    'Munten Fell',
    'Munten Rise',
    'Munten Tundra',
    'Murdergulch Cross',
    'Murdergulch Divide',
    'Murdergulch Gap',
    'Murdergulch Ravine',
    'Murdergulch Trail',
    'Northstrand Beach',
    'Northstrand Dunes',
    'Parchsand Cliffs',
    'Parchsand Drought',
    'Razorrock Bank',
    'Razorrock Chasm',
    'Razorrock Edge',
    'Razorrock Gulch',
    'Razorrock Passage',
    'Razorrock Ravine',
    'Razorrock Valley',
    'Razorrock Verge',
    'Redtree Enclave',
    'Rivercopse Crossing',
    'Rivercopse Curve',
    'Rivercopse Fount',
    'Rivercopse Path',
    'Runnelvein Bog',
    'Runnelvein Sink',
    'Runnelvein Slough',
    'Sandmount Ascent',
    'Sandmount Desert',
    'Sandmount Esker',
    'Sandmount Strand',
    'Sandrift Coast',
    'Sandrift Dunes',
    'Sandrift Expanse',
    'Sandrift Fringe',
    'Sandrift Prairie',
    'Sandrift Shore',
    'Sandrift Steppe',
    'Scuttlesink Marsh',
    'Scuttlesink Mouth',
    'Scuttlesink Pools',
    'Shaleheath Hills',
    'Shaleheath Steep',
    'Skullmarsh Lower',
    'Skullmarsh Upper',
    'Skylake Bridge',
    'Skylake Hinterlands',
    'Skysand Plateau',
    'Skysand Ridge',
    'Slakesands Canyon',
    'Slakesands Mesa',
    'Southgrove Copse',
    'Southgrove Escarp',
    'Southgrove Thicket',
    'Springsump Basin',
    'Springsump Melt',
    'Springsump Wetland',
    'Stonelake Fields',
    'Stonelake Hillock',
    'Stonemouth Bay',
    'Stonemouth Northbluff',
    'Stonemouth Southbluff',
    'Sunfang Approach',
    'Sunfang Cliffs',
    'Sunfang Dawn',
    'Sunfang Ravine',
    'Sunfang Wasteland',
    'Sunkenbough Spring',
    'Sunkenbough Woods',
    'Sunstrand Delta',
    'Sunstrand Dunes',
    'Sunstrand Quicksands',
    'Sunstrand Shoal',
    'Swiftsands Basin',
    'Swiftsands Chaparral',
    'Swiftsands Plain',
    'Thirstwater Gully',
    'Thirstwater Steppe',
    'Thirstwater Waste',
    'Thunderrock Ascent',
    'Thunderrock Draw',
    'Thunderrock Rapids',
    'Thunderrock Upland',
    'Timberscar Copse',
    'Timberscar Dell',
    'Timberslope Dell',
    'Timberslope Grove',
    'Timberslope Bridge',
    'Timbertop Dale',
    'Timbertop Escarp',
    'Timbertop Wood',
    'Twinchannel Narrows',
    'Unhallowed Cloister',
    'Wailing Bulwark',
    'Watchwood Bluffs',
    'Watchwood Grove',
    'Watchwood Lakeside',
    'Watchwood Precipice',
    'Westweald Shore',
    'Westweald Thicket',
    'Wetgrave Bog',
    'Wetgrave Marsh',
    'Wetgrave Swale',
    'Whitebank Cross',
    'Whitebank Descent',
    'Whitebank Ridge',
    'Whitebank Shore',
    'Whitebank Stream',
    'Whitebank Wall',
    'Whitecliff Peak',
    'Whitecliff Expanse',
    'Whitepeak Ascent',
    'Whitepeak Spring',
    'Whitepeak Tundra',
    'Whitewall Pass',
    'Whitewall Ridge',
    'Widemoor Delta',
    'Widemoor End',
    'Widemoor Estuary',
    'Widemoor Fen',
    'Widemoor Flats',
    'Widemoor Hills',
    'Widemoor Pool',
    'Widemoor Shore',
    'Widemoor Woods',
    'Willowshade Icemarsh',
    'Willowshade Hills',
    'Willowshade Lake',
    'Willowshade Mire',
    'Willowshade Pools',
    'Willowshade Sink',
    'Willowshade Wetlands',
    'Windgrass Border',
    'Windgrass Coast',
    'Windgrass Fields',
    'Windgrass Gully',
    'Windgrass Precipice',
    'Windgrass Rill',
    'Windgrass Terrace',
)


async def send_status_notice(message: str) -> None:
    """Wysyła prywatne powiadomienie o zmianie stanu bota."""
    try:
        recipient = bot.get_user(ERROR_RECIPIENT_ID)
        if recipient is None:
            recipient = await bot.fetch_user(ERROR_RECIPIENT_ID)
        await recipient.send(
            message,
            allowed_mentions=discord.AllowedMentions.none(),
        )
    except Exception as exc:
        # Nie raportujemy błędów wysyłki tego powiadomienia, by uniknąć pętli.
        print(f"Nie udało się wysłać powiadomienia o stanie bota: {type(exc).__name__}: {exc}")


def _redact_error_text(value: str) -> str:
    """Usuwa typowe sekrety z treści błędu przed wysłaniem wiadomości."""
    value = re.sub(
        r"(?i)(token|authorization|password|secret)(\s*[:=]\s*)\S+",
        r"\1\2[UKRYTO]",
        value,
    )
    value = re.sub(
        r"[A-Za-z0-9_-]{20,}\.[A-Za-z0-9_-]{5,}\.[A-Za-z0-9_-]{20,}",
        "[UKRYTY TOKEN]",
        value,
    )
    return value


async def _flush_error_reports() -> None:
    """Wysyła zbiorczą wiadomość po krótkim oknie grupowania błędów."""
    global _error_flush_task, _error_last_dm_at
    await asyncio.sleep(15)
    wait_more = 60 - (asyncio.get_running_loop().time() - _error_last_dm_at)
    if wait_more > 0:
        await asyncio.sleep(wait_more)
    queued, _error_queue[:] = list(_error_queue), []
    if not queued:
        _error_flush_task = None
        return

    body = "🚨 **Raport błędów Mangowego bota**\n\n" + "\n\n".join(queued)
    if len(body) > 1850:
        body = body[:1800] + "\n\n…pozostałe wpisy skrócono, aby zmieścić raport w jednej wiadomości."

    try:
        recipient = bot.get_user(ERROR_RECIPIENT_ID)
        if recipient is None:
            recipient = await bot.fetch_user(ERROR_RECIPIENT_ID)
        await recipient.send(
            body,
            allowed_mentions=discord.AllowedMentions.none(),
        )
        _error_last_dm_at = asyncio.get_running_loop().time()
    except Exception as exc:
        _error_last_dm_at = asyncio.get_running_loop().time()
        print(f"Nie udało się wysłać raportu błędu w DM: {type(exc).__name__}: {exc}")
    finally:
        _error_flush_task = None
        if _error_queue:
            _error_flush_task = asyncio.create_task(_flush_error_reports())


async def report_error(error: BaseException, source: str) -> None:
    """Zbiera błąd, scala identyczne powtórki przez 2 minuty i raportuje go w DM."""
    global _error_flush_task
    try:
        loop = asyncio.get_running_loop()
        now = loop.time()
        safe_source = _redact_error_text(source)[:100]
        safe_message = _redact_error_text(str(error))[:300] or "(brak opisu)"
        fingerprint = hashlib.sha256(
            f"{safe_source}|{type(error).__name__}|{safe_message}".encode("utf-8", "replace")
        ).hexdigest()

        last_sent = _error_last_sent.get(fingerprint, 0.0)
        if now - last_sent < 120:
            _error_suppressed[fingerprint] = _error_suppressed.get(fingerprint, 0) + 1
            return

        repeated = _error_suppressed.pop(fingerprint, 0)
        _error_last_sent[fingerprint] = now
        for key, sent_at in list(_error_last_sent.items()):
            if now - sent_at > 3600:
                _error_last_sent.pop(key, None)
                _error_suppressed.pop(key, None)

        trace = "".join(traceback.format_exception(type(error), error, error.__traceback__))
        trace = _redact_error_text(trace)[-900:]
        repeated_text = f"\nPowtórzenia scalone w ostatnich 2 min: {repeated}." if repeated else ""
        report = (
            f"**Źródło:** `{safe_source}`\n"
            f"**Błąd:** `{type(error).__name__}: {safe_message}{repeated_text}\n"
            f"```py\n{trace}\n```"
        )
        _error_queue.append(report[:1700])
        if _error_flush_task is None or _error_flush_task.done():
            _error_flush_task = asyncio.create_task(_flush_error_reports())
    except Exception as reporter_error:
        # Reporter nie może wywoływać kolejnych raportów ani zatrzymywać bota.
        print(f"Błąd wewnętrzny raportera: {type(reporter_error).__name__}: {reporter_error}")


# ── Trwałe saldo i historia zmian ────────────────────────────────────────────
def init_database() -> None:
    """Tworzy lokalne tabele; saldo jest osobne dla każdej gildii."""
    with sqlite3.connect(DATABASE_FILE) as connection:
        connection.execute("CREATE TABLE IF NOT EXISTS persistent_events (thread_id INTEGER PRIMARY KEY, payload TEXT NOT NULL)")
        connection.execute("CREATE TABLE IF NOT EXISTS persistent_panels (message_id INTEGER PRIMARY KEY, payload TEXT NOT NULL)")
        connection.execute("CREATE TABLE IF NOT EXISTS persistent_music (guild_id INTEGER PRIMARY KEY, payload TEXT NOT NULL)")
        connection.execute(
            """CREATE TABLE IF NOT EXISTS balances (
                guild_id INTEGER NOT NULL,
                user_id INTEGER NOT NULL,
                amount INTEGER NOT NULL DEFAULT 0,
                PRIMARY KEY (guild_id, user_id)
            )"""
        )
        connection.execute(
            """CREATE TABLE IF NOT EXISTS balance_ledger (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                guild_id INTEGER NOT NULL,
                user_id INTEGER NOT NULL,
                change_amount INTEGER NOT NULL,
                balance_after INTEGER NOT NULL,
                action TEXT NOT NULL,
                note TEXT NOT NULL,
                operator_id INTEGER NOT NULL,
                event_thread_id INTEGER NOT NULL,
                created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
            )"""
        )
        connection.execute(
            """CREATE TABLE IF NOT EXISTS zvz_content_activity (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                guild_id INTEGER NOT NULL,
                thread_id INTEGER NOT NULL,
                player_id INTEGER NOT NULL,
                event_title TEXT NOT NULL,
                organizer_id INTEGER NOT NULL,
                organizer_role_ids TEXT NOT NULL DEFAULT '',
                created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
                UNIQUE(guild_id, thread_id, player_id)
            )"""
        )
        connection.execute(
            """CREATE TABLE IF NOT EXISTS timed_objectives (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                guild_id INTEGER NOT NULL,
                channel_id INTEGER NOT NULL,
                message_id INTEGER NOT NULL,
                item_name TEXT NOT NULL,
                creator_id INTEGER NOT NULL,
                expires_at INTEGER NOT NULL
            )"""
        )
        connection.execute(
            """CREATE TABLE IF NOT EXISTS objective_list_panels (
                guild_id INTEGER NOT NULL,
                channel_id INTEGER NOT NULL,
                message_id INTEGER NOT NULL,
                PRIMARY KEY (guild_id, channel_id)
            )"""
        )
        objective_columns = {
            str(row[1]) for row in connection.execute("PRAGMA table_info(timed_objectives)")
        }
        if "map_name" not in objective_columns:
            connection.execute(
                "ALTER TABLE timed_objectives ADD COLUMN map_name TEXT NOT NULL DEFAULT ''"
            )
        ledger_columns = {
            str(row[1]) for row in connection.execute("PRAGMA table_info(balance_ledger)")
        }
        if "operator_role_ids" not in ledger_columns:
            connection.execute(
                "ALTER TABLE balance_ledger ADD COLUMN operator_role_ids TEXT NOT NULL DEFAULT ''"
            )


def _get_balance(guild_id: int, user_id: int) -> int:
    with sqlite3.connect(DATABASE_FILE) as connection:
        row = connection.execute(
            "SELECT amount FROM balances WHERE guild_id = ? AND user_id = ?",
            (guild_id, user_id),
        ).fetchone()
    return int(row[0]) if row else 0


def _save_timed_objective(
    guild_id: int,
    channel_id: int,
    message_id: int,
    item_name: str,
    map_name: str,
    creator_id: int,
    expires_at: int,
) -> int:
    with sqlite3.connect(DATABASE_FILE, timeout=15) as connection:
        cursor = connection.execute(
            """INSERT INTO timed_objectives
               (guild_id, channel_id, message_id, item_name, map_name, creator_id, expires_at)
               VALUES (?, ?, ?, ?, ?, ?, ?)""",
            (guild_id, channel_id, message_id, item_name, map_name, creator_id, expires_at),
        )
        connection.commit()
        return int(cursor.lastrowid)


def _list_timed_objectives(
    guild_id: int, now: int, channel_id: int | None = None
) -> list[tuple[int, str, str, int, int]]:
    with sqlite3.connect(DATABASE_FILE) as connection:
        if channel_id is None:
            rows = connection.execute(
                """SELECT id, item_name, map_name, creator_id, expires_at
                   FROM timed_objectives WHERE guild_id = ? AND expires_at > ?
                   ORDER BY expires_at ASC""",
                (guild_id, now),
            ).fetchall()
        else:
            rows = connection.execute(
                """SELECT id, item_name, map_name, creator_id, expires_at
                   FROM timed_objectives
                   WHERE guild_id = ? AND channel_id = ? AND expires_at > ?
                   ORDER BY expires_at ASC""",
                (guild_id, channel_id, now),
            ).fetchall()
    return [(int(row[0]), str(row[1]), str(row[2]), int(row[3]), int(row[4])) for row in rows]


def _get_objective_list_panel(guild_id: int, channel_id: int) -> int | None:
    with sqlite3.connect(DATABASE_FILE) as connection:
        row = connection.execute(
            "SELECT message_id FROM objective_list_panels WHERE guild_id = ? AND channel_id = ?",
            (guild_id, channel_id),
        ).fetchone()
    return int(row[0]) if row else None


def _save_objective_list_panel(guild_id: int, channel_id: int, message_id: int) -> None:
    with sqlite3.connect(DATABASE_FILE, timeout=15) as connection:
        connection.execute(
            """INSERT INTO objective_list_panels (guild_id, channel_id, message_id)
               VALUES (?, ?, ?)
               ON CONFLICT(guild_id, channel_id) DO UPDATE SET message_id = excluded.message_id""",
            (guild_id, channel_id, message_id),
        )
        connection.commit()


def _list_objective_list_panels() -> list[tuple[int, int, int]]:
    with sqlite3.connect(DATABASE_FILE) as connection:
        rows = connection.execute(
            "SELECT guild_id, channel_id, message_id FROM objective_list_panels"
        ).fetchall()
    return [tuple(map(int, row)) for row in rows]


def _get_timed_objective(objective_id: int, guild_id: int):
    with sqlite3.connect(DATABASE_FILE) as connection:
        row = connection.execute(
            """SELECT id, channel_id, message_id, creator_id, expires_at
               FROM timed_objectives WHERE id = ? AND guild_id = ?""",
            (objective_id, guild_id),
        ).fetchone()
    return row


def _get_expired_timed_objectives(now: int) -> list[tuple[int, int, int, int]]:
    # Samonaprawa starej lub pustej bazy po wdrożeniu nowej wersji bota.
    # Zapobiega awarii zadania, jeśli tabela nie powstała podczas startu.
    init_database()
    with sqlite3.connect(DATABASE_FILE) as connection:
        rows = connection.execute(
            "SELECT id, guild_id, channel_id, message_id FROM timed_objectives WHERE expires_at <= ?",
            (now,),
        ).fetchall()
    return [tuple(map(int, row)) for row in rows]


def _delete_timed_objective(objective_id: int) -> None:
    with sqlite3.connect(DATABASE_FILE, timeout=15) as connection:
        connection.execute("DELETE FROM timed_objectives WHERE id = ?", (objective_id,))
        connection.commit()


def _apply_balance_change(
    guild_id: int,
    user_id: int,
    change_amount: int,
    action: str,
    note: str,
    operator_id: int,
    event_thread_id: int,
    operator_role_ids: tuple[int, ...] = (),
) -> int:
    """Atomowo zmienia saldo i zapisuje pozycję historii."""
    with sqlite3.connect(DATABASE_FILE, timeout=15) as connection:
        connection.execute("BEGIN IMMEDIATE")
        row = connection.execute(
            "SELECT amount FROM balances WHERE guild_id = ? AND user_id = ?",
            (guild_id, user_id),
        ).fetchone()
        new_balance = (int(row[0]) if row else 0) + change_amount
        connection.execute(
            """INSERT INTO balances(guild_id, user_id, amount) VALUES (?, ?, ?)
               ON CONFLICT(guild_id, user_id) DO UPDATE SET amount = excluded.amount""",
            (guild_id, user_id, new_balance),
        )
        connection.execute(
            """INSERT INTO balance_ledger
               (guild_id, user_id, change_amount, balance_after, action, note,
                operator_id, event_thread_id, operator_role_ids)
               VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)""",
            (
                guild_id, user_id, change_amount, new_balance, action, note,
                operator_id, event_thread_id, ",".join(map(str, operator_role_ids)),
            ),
        )
        connection.commit()
    return new_balance


def _transfer_balance(
    guild_id: int,
    sender_id: int,
    recipient_id: int,
    amount: int,
    operator_id: int,
    operator_role_ids: tuple[int, ...] = (),
) -> tuple[int, int]:
    """Przenosi kwotę atomowo i zapisuje obie strony przelewu w historii."""
    if amount <= 0 or sender_id == recipient_id:
        raise ValueError("Nieprawidłowy przelew.")
    with sqlite3.connect(DATABASE_FILE, timeout=15) as connection:
        connection.execute("BEGIN IMMEDIATE")
        balances = {
            int(user_id): int(balance)
            for user_id, balance in connection.execute(
                "SELECT user_id, amount FROM balances WHERE guild_id = ? AND user_id IN (?, ?)",
                (guild_id, sender_id, recipient_id),
            ).fetchall()
        }
        sender_balance = balances.get(sender_id, 0)
        recipient_balance = balances.get(recipient_id, 0)
        if sender_balance < amount:
            connection.rollback()
            raise ValueError("Nie masz tyle silvera na saldzie.")

        sender_after = sender_balance - amount
        recipient_after = recipient_balance + amount
        for user_id, new_balance in (
            (sender_id, sender_after),
            (recipient_id, recipient_after),
        ):
            connection.execute(
                """INSERT INTO balances(guild_id, user_id, amount) VALUES (?, ?, ?)
                   ON CONFLICT(guild_id, user_id) DO UPDATE SET amount = excluded.amount""",
                (guild_id, user_id, new_balance),
            )
        connection.executemany(
            """INSERT INTO balance_ledger
               (guild_id, user_id, change_amount, balance_after, action, note,
                operator_id, event_thread_id, operator_role_ids)
               VALUES (?, ?, ?, ?, ?, ?, ?, 0, ?)""",
            (
                (guild_id, sender_id, -amount, sender_after, "transfer_out",
                 f"Przelew do {recipient_id}", operator_id, ",".join(map(str, operator_role_ids))),
                (guild_id, recipient_id, amount, recipient_after, "transfer_in",
                 f"Przelew od {sender_id}", operator_id, ",".join(map(str, operator_role_ids))),
            ),
        )
        connection.commit()
    return sender_after, recipient_after


def _apply_balance_changes(
    guild_id: int,
    user_ids: list[int],
    change_amount: int,
    action: str,
    note: str,
    operator_id: int,
    event_thread_id: int,
    operator_role_ids: tuple[int, ...] = (),
) -> dict[int, int]:
    """Atomowo stosuje tę samą zmianę do wybranych uczestników eventu."""
    results: dict[int, int] = {}
    with sqlite3.connect(DATABASE_FILE, timeout=15) as connection:
        connection.execute("BEGIN IMMEDIATE")
        for user_id in dict.fromkeys(user_ids):
            row = connection.execute(
                "SELECT amount FROM balances WHERE guild_id = ? AND user_id = ?",
                (guild_id, user_id),
            ).fetchone()
            new_balance = (int(row[0]) if row else 0) + change_amount
            connection.execute(
                """INSERT INTO balances(guild_id, user_id, amount) VALUES (?, ?, ?)
                   ON CONFLICT(guild_id, user_id) DO UPDATE SET amount = excluded.amount""",
                (guild_id, user_id, new_balance),
            )
            connection.execute(
                """INSERT INTO balance_ledger
                   (guild_id, user_id, change_amount, balance_after, action, note,
                    operator_id, event_thread_id, operator_role_ids)
                   VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)""",
                (
                    guild_id, user_id, change_amount, new_balance, action, note,
                    operator_id, event_thread_id, ",".join(map(str, operator_role_ids)),
                ),
            )
            results[user_id] = new_balance
        connection.commit()
    return results


def _get_balance_ledger_rows(
    guild_id: int,
    start_epoch: int | None = None,
    end_epoch: int | None = None,
    player_id: int | None = None,
) -> list[tuple]:
    """Pobiera wpisy historii do CSV; zakres końcowy jest wyłączny."""
    clauses = ["guild_id = ?"]
    params: list[object] = [guild_id]
    if start_epoch is not None:
        clauses.append("created_at >= ?")
        params.append(datetime.fromtimestamp(start_epoch, timezone.utc).strftime("%Y-%m-%d %H:%M:%S"))
    if end_epoch is not None:
        clauses.append("created_at < ?")
        params.append(datetime.fromtimestamp(end_epoch, timezone.utc).strftime("%Y-%m-%d %H:%M:%S"))
    if player_id is not None:
        clauses.append("user_id = ?")
        params.append(player_id)
    with sqlite3.connect(DATABASE_FILE) as connection:
        rows = connection.execute(
            """SELECT id, user_id, change_amount, balance_after, action, note,
                      operator_id, event_thread_id, operator_role_ids, created_at
               FROM balance_ledger WHERE """ + " AND ".join(clauses)
            + " ORDER BY created_at DESC, id DESC",
            params,
        ).fetchall()
    return [tuple(row) for row in rows]


def _record_zvz_content_activity(
    guild_id: int,
    thread_id: int,
    player_ids: tuple[int, ...],
    event_title: str,
    organizer_id: int,
    organizer_role_ids: tuple[int, ...],
) -> int:
    """Zapisuje obecność uczestników ZvZ tylko raz na dany content."""
    if not player_ids:
        return 0
    with sqlite3.connect(DATABASE_FILE, timeout=15) as connection:
        cursor = connection.executemany(
            """INSERT OR IGNORE INTO zvz_content_activity
               (guild_id, thread_id, player_id, event_title, organizer_id, organizer_role_ids)
               VALUES (?, ?, ?, ?, ?, ?)""",
            (
                (guild_id, thread_id, player_id, event_title, organizer_id,
                 ",".join(map(str, organizer_role_ids)))
                for player_id in dict.fromkeys(player_ids)
            ),
        )
        connection.commit()
        return cursor.rowcount


def _get_zvz_activity_rows(
    guild_id: int,
    start_epoch: int | None = None,
    end_epoch: int | None = None,
    player_id: int | None = None,
    limit: int | None = None,
    offset: int = 0,
) -> list[tuple]:
    clauses = ["guild_id = ?"]
    params: list[object] = [guild_id]
    if start_epoch is not None:
        clauses.append("created_at >= ?")
        params.append(datetime.fromtimestamp(start_epoch, timezone.utc).strftime("%Y-%m-%d %H:%M:%S"))
    if end_epoch is not None:
        clauses.append("created_at < ?")
        params.append(datetime.fromtimestamp(end_epoch, timezone.utc).strftime("%Y-%m-%d %H:%M:%S"))
    if player_id is not None:
        clauses.append("player_id = ?")
        params.append(player_id)
    limit_clause = " LIMIT ? OFFSET ?" if limit is not None else ""
    if limit is not None:
        params.extend((limit, offset))
    with sqlite3.connect(DATABASE_FILE) as connection:
        rows = connection.execute(
            """SELECT id, player_id, event_title, organizer_id, organizer_role_ids,
                      thread_id, created_at
               FROM zvz_content_activity WHERE """ + " AND ".join(clauses)
            + " ORDER BY created_at DESC, id DESC" + limit_clause,
            params,
        ).fetchall()
    return [
        (f"ZvZ-{row[0]}", int(row[1]), 0, 0, "zvz_attendance", str(row[2]),
         int(row[3]), int(row[5]), str(row[4] or ""), str(row[6]))
        for row in rows
    ]


def _count_zvz_activity(guild_id: int, player_id: int | None = None) -> int:
    query = "SELECT COUNT(*) FROM zvz_content_activity WHERE guild_id = ?"
    params: tuple[int, ...] = (guild_id,)
    if player_id is not None:
        query += " AND player_id = ?"
        params = (guild_id, player_id)
    with sqlite3.connect(DATABASE_FILE) as connection:
        row = connection.execute(query, params).fetchone()
    return int(row[0]) if row else 0


def _get_zvz_cta_counts(guild_id: int, player_id: int | None, limit: int, offset: int, recent_only: bool = True) -> list[tuple[int, int, str]]:
    """Zlicza unikalne zakończone CTA dla każdego gracza."""
    query = "SELECT player_id, COUNT(DISTINCT thread_id) AS cta_count, strftime('%d.%m.%Y', MAX(created_at)) AS last_date FROM zvz_content_activity WHERE guild_id = ?"
    params = [guild_id]
    if player_id is not None:
        query += " AND player_id = ?"
        params.append(player_id)
    if recent_only:
        query += " AND created_at >= datetime('now', '-14 days') AND created_at <= datetime('now')"
    query += " GROUP BY player_id ORDER BY cta_count DESC, player_id ASC LIMIT ? OFFSET ?"
    params.extend((limit, offset))
    with sqlite3.connect(DATABASE_FILE) as connection:
        return [(int(uid), int(count), str(last_date or "brak danych")) for uid, count, last_date in connection.execute(query, params).fetchall()]


def _count_zvz_players(guild_id: int, player_id: int | None = None, recent_only: bool = True) -> int:
    query = "SELECT COUNT(DISTINCT player_id) FROM zvz_content_activity WHERE guild_id = ?"
    params = [guild_id]
    if player_id is not None:
        query += " AND player_id = ?"
        params.append(player_id)
    if recent_only:
        query += " AND created_at >= datetime('now', '-14 days') AND created_at <= datetime('now')"
    with sqlite3.connect(DATABASE_FILE) as connection:
        return int(connection.execute(query, params).fetchone()[0])


def _get_first_ledger_timestamp(guild_id: int) -> int | None:
    with sqlite3.connect(DATABASE_FILE) as connection:
        row = connection.execute(
            "SELECT MIN(created_at) FROM balance_ledger WHERE guild_id = ?",
            (guild_id,),
        ).fetchone()
    if not row or not row[0]:
        return None
    return int(datetime.strptime(str(row[0]), "%Y-%m-%d %H:%M:%S").replace(tzinfo=timezone.utc).timestamp())


def _get_member_display_name(guild: discord.Guild, user_id: int) -> str:
    member = guild.get_member(user_id)
    return member.display_name if member else f"Użytkownik {user_id}"


async def _filter_report_rows_for_officers(
    guild: discord.Guild, rows: list[tuple]
) -> list[tuple]:
    """Uwzględnia snapshot ról z chwili operacji, z fallbackiem dla starych logów."""
    if not BALANCE_REPORT_ROLE_IDS:
        return rows
    member_cache: dict[int, discord.Member | None] = {}
    allowed_rows = []
    for row in rows:
        operator_id = int(row[6])
        try:
            recorded_roles = {int(role_id) for role_id in str(row[8] or "").split(",") if role_id}
        except ValueError:
            recorded_roles = set()
        if recorded_roles:
            if recorded_roles & BALANCE_REPORT_ROLE_IDS:
                allowed_rows.append(row)
            continue

        # Wcześniejsze wersje nie zapisywały rang. Sprawdzamy bieżącą rangę takiej osoby.
        if operator_id not in member_cache:
            member = guild.get_member(operator_id)
            if member is None:
                try:
                    member = await guild.fetch_member(operator_id)
                except (discord.NotFound, discord.Forbidden, discord.HTTPException):
                    member = None
            member_cache[operator_id] = member
        member = member_cache[operator_id]
        if member and any(role.id in BALANCE_REPORT_ROLE_IDS for role in member.roles):
            allowed_rows.append(row)
    return allowed_rows


def _format_ledger_csv(
    guild: discord.Guild,
    rows: list[tuple],
    *,
    test_mode: bool = False,
    display_names: dict[int, str] | None = None,
) -> bytes:
    """Tworzy arkusz przyjazny Excelowi; pierwsze kolumny to oficer, gracz, operacja, kwota."""
    operation_names = {
        "manual_add": "Ręczne dodanie salda",
        "manual_remove": "Ręczne odjęcie salda",
        "rozliczenie_uczestnika": "Rozliczenie uczestnika contentu",
        "rozliczenie_spoza": "Rozliczenie osoby spoza contentu",
        "rozliczenie_wszyscy_zapisani": "Równe rozliczenie contentu",
        "transfer_out": "Przelew wysłany",
        "transfer_in": "Przelew odebrany",
    }
    stream = io.StringIO(newline="")
    writer = csv.writer(stream, delimiter=";")
    writer.writerow((
        "oficer", "gracz", "operacja", "kwota_silver", "data_utc",
        "opis", "saldo_po", "oficer_id", "gracz_id", "event_thread_id", "test",
    ))
    for row in rows:
        (_entry_id, user_id, change_amount, balance_after, action, note,
         operator_id, event_thread_id, _role_ids, created_at) = row
        signed_amount = f"{int(change_amount):+d}"
        writer.writerow((
            (display_names or {}).get(int(operator_id), _get_member_display_name(guild, int(operator_id))),
            (display_names or {}).get(int(user_id), _get_member_display_name(guild, int(user_id))),
            operation_names.get(str(action), str(action)),
            signed_amount,
            str(created_at),
            str(note or ""),
            int(balance_after),
            int(operator_id),
            int(user_id),
            int(event_thread_id),
            "TEST" if test_mode else "",
        ))
    return ("\ufeff" + stream.getvalue()).encode("utf-8")


REPORT_FORTNIGHT_ANCHOR = datetime(1970, 1, 5, tzinfo=timezone.utc)
REPORT_FORTNIGHT_SECONDS = 14 * 24 * 60 * 60
REPORT_PERIOD_PAGE_SIZE = 24


def _fortnight_index(timestamp: int) -> int:
    return (timestamp - int(REPORT_FORTNIGHT_ANCHOR.timestamp())) // REPORT_FORTNIGHT_SECONDS


def _fortnight_bounds(index: int) -> tuple[int, int]:
    start = int(REPORT_FORTNIGHT_ANCHOR.timestamp()) + index * REPORT_FORTNIGHT_SECONDS
    return start, start + REPORT_FORTNIGHT_SECONDS


try:
    init_database()
except sqlite3.Error as exc:
    print(f"Nie udało się zainicjalizować bazy sald: {exc}")
    _startup_errors.append((exc, "startup:init_database"))


def format_silver(amount: int) -> str:
    """Formatuje kwotę silvera z separatorami tysięcy."""
    return f"{amount:,}".replace(",", " ")


def balance_meaning(amount: int) -> str:
    if amount > 0:
        return "do wypłaty"
    if amount < 0:
        return "do uregulowania"
    return "rozliczone"


def parse_silver(raw: str) -> int:
    """Akceptuje pełne kwoty, także zapisane ze spacjami lub separatorami tysięcy."""
    compact = raw.strip().replace(" ", "").replace("\u00a0", "")
    match = re.fullmatch(r"([+-]?)(\d+|\d{1,3}(?:[.,]\d{3})+)", compact)
    if not match:
        raise ValueError("Wpisz pełną kwotę silvera, np. 150000 albo 150 000.")
    sign, digits = match.groups()
    amount = int(re.sub(r"[.,]", "", digits))
    if amount == 0:
        raise ValueError("Kwota musi być większa od zera.")
    return -amount if sign == "-" else amount


# ──  szablony ról  ───────────────────────────────────────
def load_templates() -> dict[str, dict[str, list[tuple[str, str]]]]:
    if not TEMPLATE_FILE.exists():
        return {}
    try:
        data = json.loads(TEMPLATE_FILE.read_text(encoding="utf-8"))
        return {
            str(guild_id): {
                str(name): [(str(category), str(role)) for category, role in roles]
                for name, roles in templates.items()
            }
            for guild_id, templates in data.items()
        }
    except (OSError, json.JSONDecodeError, AttributeError, TypeError, ValueError) as exc:
        print(f"Nie udało się wczytać zapisanych szablonów: {exc}")
        _startup_errors.append((exc, "startup:load_templates"))
        return {}


saved_templates = load_templates()


def write_templates() -> None:
    temporary_file = TEMPLATE_FILE.with_suffix(".tmp")
    payload = {
        guild_id: {name: roles for name, roles in templates.items()}
        for guild_id, templates in saved_templates.items()
    }
    temporary_file.write_text(
        json.dumps(payload, ensure_ascii=False, indent=2), encoding="utf-8"
    )
    temporary_file.replace(TEMPLATE_FILE)


def parse_roles(raw: str) -> list[tuple[str, str]]:
    """Czyta role z osobnych linii; kategorie można wpisać jako nagłówki."""
    roles: list[tuple[str, str]] = []
    current_category = "Role"

    for raw_line in raw.splitlines():
        line = raw_line.strip()
        if not line:
            continue
        header = re.fullmatch(r"\[([^\]]+)\]|([^:|]{1,30}):", line)
        if header:
            current_category = (header.group(1) or header.group(2)).strip()
            continue
        if "|" in line:
            category, role_name = line.split("|", 1)
            category, role_name = category.strip() or current_category, role_name.strip()
        else:
            line = re.sub(r"^\s*\d{1,3}[.)\-:]\s*", "", line)
            categorized = re.fullmatch(r"([^:]{1,30}):\s*(.+)", line)
            if categorized:
                category, role_name = categorized.group(1).strip(), categorized.group(2).strip()
            else:
                category, role_name = current_category, line
        if not role_name:
            continue
        if len(role_name) > 60:
            raise ValueError("Nazwa każdej roli może mieć maksymalnie 60 znaków.")
        if len(category) > 30:
            raise ValueError("Nazwa kategorii może mieć maksymalnie 30 znaków.")
        roles.append((category, role_name))

    if not roles:
        raise ValueError("Wpisz role albo wybierz zapisany szablon.")
    if len(roles) > 200:
        raise ValueError("Maksymalnie 200 miejsc, czyli 10 party po 20 osób.")
    if len({category for category, _ in roles}) > 15:
        raise ValueError("Użyj maksymalnie 15 kategorii ról.")
    return roles


# ── Dane eventów ─────────────────────────────────────────────────────────────
@dataclass
class EventData:
    guild_id: int
    channel_id: int
    thread_id: int
    message_ids: list[int]
    title: str
    footer: str
    author_id: int
    roles: list[tuple[str, str]]
    signups: dict[int, int] = field(default_factory=dict)
    signup_names: dict[int, str] = field(default_factory=dict)
    ended: bool = False
    is_zvz: bool = False
    allow_settlement: bool = True
    template_message_id: int = 0
    ended_by_id: int = 0
    ended_by_role_ids: tuple[int, ...] = ()


active_events: dict[int, EventData] = {}
signup_lock = asyncio.Lock()


def _save_event_state(event: EventData) -> None:
    """Zapisuje stan eventu po każdej zmianie."""
    with sqlite3.connect(DATABASE_FILE, timeout=15) as connection:
        connection.execute(
            "INSERT OR REPLACE INTO persistent_events (thread_id, payload) VALUES (?, ?)",
            (event.thread_id, json.dumps(asdict(event), ensure_ascii=False)),
        )


def _load_event_states() -> list[EventData]:
    events = []
    with sqlite3.connect(DATABASE_FILE, timeout=15) as connection:
        rows = connection.execute("SELECT payload FROM persistent_events").fetchall()
    for (payload,) in rows:
        try:
            data = json.loads(payload)
            data["roles"] = [tuple(role) for role in data["roles"]]
            for key in ("signups", "signup_names"):
                data[key] = {int(uid): value for uid, value in data.get(key, {}).items()}
            event = EventData(**data)
            if event.thread_id and event.message_ids:
                events.append(event)
        except (ValueError, TypeError, KeyError) as error:
            print(f"Nie można odczytać zapisu eventu: {error}")
    return events


def make_embeds(event: EventData) -> list[discord.Embed]:
    """Dzieli skład na embedy-party po maksymalnie 20 miejsc."""
    party_count = max(1, (len(event.roles) + 19) // 20)
    embeds: list[discord.Embed] = []

    for party_index in range(party_count):
        start = party_index * 20
        end = min(start + 20, len(event.roles))
        # Nazwę contentu pokazujemy raz; kolejne embedy kontynuują numerację bez tytułu.
        embed = discord.Embed(
            title=event.title[:256] if party_index == 0 else None,
            color=discord.Color.gold(),
        )

        # Jedna prosta numerowana lista na party; numery biegną dalej w kolejnym embedzie.
        lines: list[str] = []
        for role_index in range(start, end):
            number = role_index + 1
            category, role_name = event.roles[role_index]
            user_id = next(
                (uid for uid, selected in event.signups.items() if selected == number),
                None,
            )
            role_label = f"**{category} ·** {role_name}" if category != "Role" else role_name
            signup = f"<@{user_id}>" if user_id else "_wolne_"
            lines.append(f"**{number}.** {role_label}: {signup}")
        organizer_line = f"👤 **Organizator:** <@{event.author_id}>\n\n" if party_index == 0 else ""
        embed.description = organizer_line + "\n".join(lines)

        # Własna stopka jest widocznym blokiem POD składem ostatniej party.
        # Gdy formularzowe pole jest puste, blok nie powstaje.
        if party_index == party_count - 1 and event.footer.strip():
            embed.add_field(
                name="📣 DODATKOWE INFORMACJE",
                value=f"**{event.footer.strip()}**",
                inline=False,
            )

        if event.ended:
            embed.add_field(name="Status", value="🏁 Content zakończony", inline=False)
        embeds.append(embed)
    return embeds


async def update_event_message(event: EventData) -> None:
    channel = bot.get_channel(event.channel_id)
    if channel is None:
        channel = await bot.fetch_channel(event.channel_id)
    embeds = make_embeds(event)
    for page_index, message_id in enumerate(event.message_ids):
        message = await channel.fetch_message(message_id)
        page_embeds = embeds[page_index * 10 : (page_index + 1) * 10]
        await message.edit(embeds=page_embeds)


async def get_event_thread(event: EventData) -> discord.Thread | None:
    thread = bot.get_channel(event.thread_id)
    if thread is None:
        try:
            thread = await bot.fetch_channel(event.thread_id)
        except (discord.NotFound, discord.Forbidden, discord.HTTPException) as exc:
            await report_error(exc, "fetch_event_thread")
            return None
    return thread if isinstance(thread, discord.Thread) else None


async def send_temporary(thread: discord.Thread, text: str) -> None:
    try:
        await thread.send(text, delete_after=5)
    except (discord.Forbidden, discord.HTTPException) as exc:
        await report_error(exc, "send_temporary_thread_notice")


async def send_public_interaction_message(
    interaction: discord.Interaction, text: str
) -> None:
    if interaction.response.is_done():
        await interaction.followup.send(text, ephemeral=False)
    else:
        await interaction.response.send_message(text, ephemeral=False)


class ErrorReportingModal(discord.ui.Modal):
    async def on_error(
        self, interaction: discord.Interaction, error: Exception
    ) -> None:
        await report_error(error, f"modal:{type(self).__name__}")
        try:
            await send_public_interaction_message(
                interaction, "Wystąpił błąd. Zgłosiłem go administratorowi bota."
            )
        except discord.HTTPException:
            pass


class ErrorReportingView(discord.ui.View):
    async def on_error(
        self,
        interaction: discord.Interaction,
        error: Exception,
        item: discord.ui.Item,
    ) -> None:
        await report_error(error, f"view:{type(self).__name__}.{type(item).__name__}")
        try:
            await send_public_interaction_message(
                interaction, "Wystąpił błąd. Zgłosiłem go administratorowi bota."
            )
        except discord.HTTPException:
            pass


def can_manage_event(interaction: discord.Interaction, event: EventData) -> bool:
    if interaction.user.id == event.author_id:
        return True
    member_roles = getattr(interaction.user, "roles", ())
    return any(role.id in EVENT_MANAGER_ROLE_IDS for role in member_roles)


def get_selected_user(select: discord.ui.UserSelect) -> discord.abc.User | None:
    values = select.values
    return values[0] if values else None


async def finish_event_on_settlement(event: EventData, actor: discord.Member) -> bool:
    """Udane rozliczenie zamyka zapisy i utrwala obecność CTA."""
    async with signup_lock:
        was_ended = event.ended
        old_actor, old_roles = event.ended_by_id, event.ended_by_role_ids
        if not was_ended:
            event.ended = True
            event.ended_by_id = actor.id
            event.ended_by_role_ids = tuple(role.id for role in actor.roles)
            try:
                await asyncio.to_thread(_save_event_state, event)
            except sqlite3.Error as error:
                event.ended = False
                event.ended_by_id, event.ended_by_role_ids = old_actor, old_roles
                await report_error(error, "event:settlement_close")
                return False
        if event.is_zvz:
            try:
                # Unikalność gildii, wątku i gracza zapobiega podwójnemu naliczeniu.
                await asyncio.to_thread(
                    _record_zvz_content_activity, event.guild_id, event.thread_id,
                    tuple(event.signups), event.title, event.ended_by_id or actor.id,
                    tuple(event.ended_by_role_ids),
                )
            except sqlite3.Error as error:
                await report_error(error, "zvz:settlement_attendance")
                return False

    if not was_ended:
        try:
            channel = bot.get_channel(event.channel_id) or await bot.fetch_channel(event.channel_id)
            message = await channel.fetch_message(event.message_ids[0])
            await message.edit(view=EventControlPanel(event, allow_settlement=event.allow_settlement))
            await update_event_message(event)
        except (discord.HTTPException, discord.ClientException, IndexError) as error:
            await report_error(error, "event:settlement_update")
    return True


# ── Formularze rozliczeń ─────────────────────────────────────────────────────
class SettlementModal(ErrorReportingModal):
    """Formularz kwoty dla uczestnika, osoby spoza albo wszystkich zapisanych."""

    def __init__(
        self,
        event: EventData,
        scope: str,
        target_id: int | None = None,
    ):
        title = {
            "participant": "Rozlicz uczestnika contentu",
            "outsider": "Rozlicz osobę spoza contentu",
            "all": "Równe rozliczenie contentu",
        }[scope]
        super().__init__(title=title, timeout=300)
        self.event = event
        self.scope = scope
        self.target_id = target_id

        amount_placeholder = (
            "Ta sama kwota dla każdego, np. +150000 lub -25000"
            if scope == "all"
            else "+150000 do wypłaty, -25000 potrącenia"
        )
        self.amount_input = discord.ui.TextInput(
            placeholder=amount_placeholder,
            max_length=30,
        )
        self.add_item(
            discord.ui.Label(text="Zmiana salda (silver +/-)", component=self.amount_input)
        )
        self.note_input = discord.ui.TextInput(
            placeholder="Np. udział w lootcie, koszt albo korekta",
            style=discord.TextStyle.paragraph,
            required=False,
            max_length=800,
        )
        self.add_item(discord.ui.Label(text="Opis (opcjonalnie)", component=self.note_input))

    async def on_submit(self, interaction: discord.Interaction) -> None:
        if not can_manage_event(interaction, self.event):
            await interaction.response.send_message(
                "Rozliczać może organizator lub skonfigurowana ranga.", ephemeral=False
            )
            return
        if interaction.guild is None:
            await interaction.response.send_message("Ta akcja działa tylko na serwerze.", ephemeral=False)
            return
        try:
            amount = parse_silver(self.amount_input.value)
        except ValueError as exc:
            await interaction.response.send_message(str(exc), ephemeral=False)
            return

        if self.scope == "all":
            # Pobieramy aktualnych zapisanych dopiero przy zatwierdzeniu formularza.
            targets = sorted(event_user_id for event_user_id in self.event.signups)
            if not targets:
                await interaction.response.send_message(
                    "Na tym contencie nie ma zapisanych graczy do rozliczenia.", ephemeral=False
                )
                return
        elif self.target_id is not None:
            is_signed_up = self.target_id in self.event.signups
            if self.scope == "participant" and not is_signed_up:
                await interaction.response.send_message(
                    "Ta osoba nie jest już zapisana na content. Otwórz listę ponownie.",
                    ephemeral=False,
                )
                return
            if self.scope == "outsider" and is_signed_up:
                await interaction.response.send_message(
                    "Ta osoba jest zapisana na content. Wybierz ją z listy uczestników.",
                    ephemeral=False,
                )
                return
            targets = [self.target_id]
        else:
            await interaction.response.send_message("Wybierz osobę do rozliczenia.", ephemeral=False)
            return

        thread = await get_event_thread(self.event)
        if thread is None:
            await interaction.response.send_message(
                "Nie mogę znaleźć wątku tego eventu.", ephemeral=False
            )
            return

        await interaction.response.defer(ephemeral=False, thinking=True)
        note = self.note_input.value.strip()
        action = {
            "participant": "rozliczenie_uczestnika",
            "outsider": "rozliczenie_spoza",
            "all": "rozliczenie_wszyscy_zapisani",
        }[self.scope]
        try:
            balances = await asyncio.to_thread(
                _apply_balance_changes,
                interaction.guild.id,
                targets,
                amount,
                action,
                note,
                interaction.user.id,
                self.event.thread_id,
                tuple(role.id for role in interaction.user.roles),
            )
        except sqlite3.Error as exc:
            print(f"Błąd zapisu rozliczenia: {exc}")
            await report_error(exc, "database:settlement")
            await interaction.followup.send(
                "Nie udało się zapisać rozliczenia.", ephemeral=False
            )
            return

        # Salda są już zapisane. Zamykamy content również przy rozliczeniu.
        if not await finish_event_on_settlement(self.event, interaction.user):
            await interaction.followup.send(
                "Salda zapisano, ale nie udało się utrwalić zakończenia lub obecności CTA. Nie ponawiaj rozliczenia sald.",
                ephemeral=False,
            )

        if self.scope == "all":
            by_party: dict[int, list[str]] = {}
            for user_id in targets:
                role_number = self.event.signups[user_id]
                party_number = (role_number - 1) // 20 + 1
                display_name = self.event.signup_names.get(user_id, f"Gracz {user_id}")
                by_party.setdefault(party_number, []).append(
                    f"<@{user_id}> ({display_name}), saldo: **{format_silver(balances[user_id])} silvera**"
                )
            report_embeds: list[discord.Embed] = []
            for index, (party_number, lines) in enumerate(sorted(by_party.items())):
                heading = (
                    "👥 Rozliczenie wszystkich zapisanych"
                    if index == 0
                    else f"Party {party_number}: rozliczenie"
                )
                embed = discord.Embed(
                    title=heading,
                    description=(
                        f"Każdy z {len(targets)} zapisanych otrzymał zmianę "
                        f"**{format_silver(amount)} silvera**.\n\n"
                        + "\n".join(lines)
                    ),
                    color=discord.Color.green(),
                )
                if note:
                    embed.add_field(name="Opis", value=note, inline=False)
                report_embeds.append(embed)
            try:
                await thread.send(
                    embeds=report_embeds,
                    allowed_mentions=discord.AllowedMentions.none(),
                )
            except (discord.Forbidden, discord.HTTPException) as exc:
                await report_error(exc, "post_bulk_settlement_report")
                await interaction.followup.send(
                    f"Salda {len(targets)} graczy zapisano, ale raportu nie udało się wysłać do wątku.",
                    ephemeral=False,
                )
                return
            await interaction.followup.send(
                f"Rozliczono **{len(targets)} zapisanych graczy**. Każdy: "
                f"**{format_silver(amount)} silvera**.",
                ephemeral=False,
            )
            return

        target_id = targets[0]
        member = interaction.guild.get_member(target_id)
        display_name = (
            member.display_name if member else self.event.signup_names.get(target_id, f"Gracz {target_id}")
        )
        category = "🌐 Spoza contentu" if self.scope == "outsider" else "👥 Uczestnik contentu"
        embed = discord.Embed(
            title=f"🧾 Rozliczenie: {category}",
            color=discord.Color.orange() if self.scope == "outsider" else discord.Color.green(),
        )
        embed.add_field(name="Gracz", value=f"<@{target_id}> ({display_name})", inline=False)
        embed.add_field(name="Zmiana", value=f"**{format_silver(amount)} silvera**", inline=True)
        embed.add_field(
            name="Saldo po zmianie",
            value=f"**{format_silver(balances[target_id])} silvera**\n{balance_meaning(balances[target_id])}",
            inline=True,
        )
        if note:
            embed.add_field(name="Opis", value=note, inline=False)
        embed.set_footer(text=f"Dodał(a): {interaction.user.display_name}")
        try:
            await thread.send(embed=embed, allowed_mentions=discord.AllowedMentions.none())
        except (discord.Forbidden, discord.HTTPException) as exc:
            await report_error(exc, "post_single_settlement_report")
            await interaction.followup.send(
                f"Saldo gracza {display_name} zapisano, ale raportu nie udało się wysłać.",
                ephemeral=False,
            )
            return
        await interaction.followup.send(
            f"Zapisano saldo {display_name}: **{format_silver(balances[target_id])} silvera**.",
            ephemeral=False,
        )


class SettlementPickerView(ErrorReportingView):
    """Pokazuje tylko zapisanych, osobno wybór osoby spoza i równy podział."""

    PAGE_SIZE = 24

    def __init__(self, event: EventData):
        super().__init__(timeout=300)
        self.event = event
        self.page = 0

        self.participant_select = discord.ui.Select(
            placeholder="Wybierz uczestnika contentu",
            min_values=1,
            max_values=1,
            row=0,
            options=self._participant_options(),
            disabled=not bool(event.signups),
        )
        self.participant_select.callback = self._choose_participant
        self.add_item(self.participant_select)

        self.outsider_select = discord.ui.UserSelect(
            placeholder="Wybierz osobę spoza contentu",
            min_values=1,
            max_values=1,
            row=1,
        )
        self.outsider_select.callback = self._choose_outsider
        self.add_item(self.outsider_select)

    def _ordered_participants(self) -> list[tuple[int, int]]:
        return sorted(self.event.signups.items(), key=lambda item: item[1])

    def _participant_options(self) -> list[discord.SelectOption]:
        participants = self._ordered_participants()
        start = self.page * self.PAGE_SIZE
        page_members = participants[start : start + self.PAGE_SIZE]
        if not page_members:
            return [discord.SelectOption(label="Brak zapisanych uczestników", value="__none__")]
        options = []
        for user_id, role_number in page_members:
            name = self.event.signup_names.get(user_id, f"Gracz {user_id}")
            party_number = (role_number - 1) // 20 + 1
            party_slot = (role_number - 1) % 20 + 1
            options.append(
                discord.SelectOption(
                    label=name[:100],
                    value=str(user_id),
                    description=f"Party {party_number}, miejsce {party_slot}",
                )
            )
        return options

    def _page_text(self) -> str:
        page_count = max(1, (len(self.event.signups) + self.PAGE_SIZE - 1) // self.PAGE_SIZE)
        return (
            "**Rozliczenie contentu**\n"
            "• Lista 1 zawiera wyłącznie osoby zapisane na ten content.\n"
            "• Pole „Spoza contentu” służy do dodania osoby niezapisanej.\n"
            "• `@everyone` rozlicza wszystkich zapisanych tą samą kwotą na osobę.\n"
            f"Strona {self.page + 1}/{page_count}."
        )

    async def interaction_check(self, interaction: discord.Interaction) -> bool:
        if can_manage_event(interaction, self.event):
            return True
        await interaction.response.send_message(
            "Rozliczać może organizator lub skonfigurowana ranga.", ephemeral=False
        )
        return False

    async def _choose_participant(self, interaction: discord.Interaction) -> None:
        selected = self.participant_select.values[0]
        if selected == "__none__":
            await interaction.response.send_message(
                "Na tym contencie nie ma zapisanych graczy.", ephemeral=False
            )
            return
        target_id = int(selected)
        if target_id not in self.event.signups:
            await interaction.response.send_message(
                "Ta osoba nie jest już zapisana. Otwórz listę ponownie.", ephemeral=False
            )
            return
        await interaction.response.send_modal(
            SettlementModal(self.event, scope="participant", target_id=target_id)
        )

    async def _choose_outsider(self, interaction: discord.Interaction) -> None:
        selected = self.outsider_select.values[0]
        if selected.id in self.event.signups:
            await interaction.response.send_message(
                "Ta osoba jest zapisana na content. Wybierz ją z listy uczestników.",
                ephemeral=False,
            )
            return
        await interaction.response.send_modal(
            SettlementModal(self.event, scope="outsider", target_id=selected.id)
        )

    @discord.ui.button(
        label="Równa kwota dla zapisanych",
        style=discord.ButtonStyle.success,
        emoji="👥",
        row=2,
    )
    async def settle_everyone(
        self, interaction: discord.Interaction, button: discord.ui.Button
    ) -> None:
        if not self.event.signups:
            await interaction.response.send_message(
                "Na tym contencie nie ma zapisanych graczy.", ephemeral=False
            )
            return
        await interaction.response.send_modal(
            SettlementModal(self.event, scope="all")
        )

    @discord.ui.button(label="◀ Poprzedni", style=discord.ButtonStyle.secondary, row=3)
    async def previous_page(
        self, interaction: discord.Interaction, button: discord.ui.Button
    ) -> None:
        self.page = max(0, self.page - 1)
        self.participant_select.options = self._participant_options()
        page_count = max(1, (len(self.event.signups) + self.PAGE_SIZE - 1) // self.PAGE_SIZE)
        self.previous_page.disabled = self.page == 0
        self.next_page.disabled = self.page >= page_count - 1
        await interaction.response.edit_message(content=self._page_text(), view=self)

    @discord.ui.button(label="Następny ▶", style=discord.ButtonStyle.secondary, row=3)
    async def next_page(
        self, interaction: discord.Interaction, button: discord.ui.Button
    ) -> None:
        page_count = max(1, (len(self.event.signups) + self.PAGE_SIZE - 1) // self.PAGE_SIZE)
        self.page = min(page_count - 1, self.page + 1)
        self.participant_select.options = self._participant_options()
        self.previous_page.disabled = self.page == 0
        self.next_page.disabled = self.page >= page_count - 1
        await interaction.response.edit_message(content=self._page_text(), view=self)


# ── Szablon zapisywany przez użytkownika ─────────────────────────────────────
class SaveTemplateModal(ErrorReportingModal):
    def __init__(self, event: EventData):
        super().__init__(title="Zapisz własny układ ról", timeout=300)
        self.event = event
        self.name_input = discord.ui.TextInput(
            placeholder="Np. ZvZ main zerg",
            max_length=80,
        )
        self.add_item(discord.ui.Label(text="Nazwa szablonu", component=self.name_input))

    async def on_submit(self, interaction: discord.Interaction) -> None:
        if not can_manage_event(interaction, self.event):
            await interaction.response.send_message(
                "Zapisywać układy może organizator lub skonfigurowana ranga.",
                ephemeral=False,
            )
            return
        if interaction.guild is None:
            await interaction.response.send_message("Ta akcja działa tylko na serwerze.", ephemeral=False)
            return

        name = self.name_input.value.strip()
        if not name:
            await interaction.response.send_message("Podaj nazwę układu.", ephemeral=False)
            return
        guild_key = str(interaction.guild.id)
        async with template_lock:
            guild_templates = saved_templates.setdefault(guild_key, {})
            existing = next(
                (saved for saved in guild_templates if saved.casefold() == name.casefold()),
                None,
            )
            if existing is not None:
                del guild_templates[existing]
            guild_templates[name] = self.event.roles
            try:
                await asyncio.to_thread(write_templates)
            except OSError as exc:
                print(f"Nie udało się zapisać układu: {exc}")
                await report_error(exc, "template:save_to_disk")
                await interaction.response.send_message(
                    "Nie udało się zapisać szablonu na dysku.", ephemeral=False
                )
                return
        await interaction.response.send_message(
            f"Zapisano układ **{name}**. Będzie dostępny w formularzu eventu.",
            ephemeral=False,
        )


class SaveTemplateView(ErrorReportingView):
    def __init__(self, event: EventData):
        super().__init__(timeout=None)
        self.event = event

    async def interaction_check(self, interaction: discord.Interaction) -> bool:
        if can_manage_event(interaction, self.event):
            return True
        await interaction.response.send_message(
            "Tylko organizator lub skonfigurowana ranga może zapisać układ.",
            ephemeral=False,
        )
        return False

    @discord.ui.button(label="Zapisz role jako template", style=discord.ButtonStyle.secondary, emoji="💾", custom_id="mangowy:template:save")
    async def save_template(
        self, interaction: discord.Interaction, button: discord.ui.Button
    ) -> None:
        await interaction.response.send_modal(SaveTemplateModal(self.event))


# ── Panel organizatora ───────────────────────────────────────────────────────
class EventControlPanel(ErrorReportingView):
    """Przyciski umieszczone bezpośrednio pod głównym embedem eventu."""

    def __init__(self, event: EventData, *, allow_settlement: bool = True):
        super().__init__(timeout=None)
        self.event = event
        self.allow_settlement = allow_settlement
        if event.ended:
            for item in self.children:
                if isinstance(item, discord.ui.Button) and item.label == "Zakończ content":
                    item.disabled = True
        if not allow_settlement:
            for item in tuple(self.children):
                if isinstance(item, discord.ui.Button) and item.label == "Rozliczenie contentu":
                    self.remove_item(item)

    async def interaction_check(self, interaction: discord.Interaction) -> bool:
        if can_manage_event(interaction, self.event):
            return True
        await interaction.response.send_message(
            "Panel jest dostępny tylko dla organizatora i skonfigurowanych rang.",
            ephemeral=False,
        )
        return False

    @discord.ui.button(label="Zakończ content", style=discord.ButtonStyle.danger, emoji="🏁", custom_id="mangowy:event:end")
    async def end_content(
        self, interaction: discord.Interaction, button: discord.ui.Button
    ) -> None:
        if self.event.ended:
            await interaction.response.send_message("Content jest już zakończony.", ephemeral=False)
            return
        async with signup_lock:
            if self.event.ended:
                await interaction.response.send_message("Content jest już zakończony.", ephemeral=False)
                return
            self.event.ended = True
            self.event.ended_by_id = interaction.user.id
            self.event.ended_by_role_ids = tuple(role.id for role in interaction.user.roles)
            try:
                await asyncio.to_thread(_save_event_state, self.event)
            except sqlite3.Error as error:
                self.event.ended = False
                self.event.ended_by_id = 0
                self.event.ended_by_role_ids = ()
                await report_error(error, "event:save_end")
                await interaction.response.send_message("Nie udało się zapisać zakończenia contentu.", ephemeral=False)
                return
        button.disabled = True
        try:
            if self.event.is_zvz and interaction.guild is not None:
                try:
                    count = await asyncio.to_thread(
                        _record_zvz_content_activity,
                        self.event.guild_id,
                        self.event.thread_id,
                        tuple(self.event.signups),
                        self.event.title,
                        interaction.user.id,
                        tuple(role.id for role in interaction.user.roles),
                    )
                    print(
                        f"Zapisano aktywność ZvZ dla {count} uczestników "
                        f"(wątek {self.event.thread_id})."
                    )
                except sqlite3.Error as exc:
                    await report_error(exc, "zvz:record_attendance")
            await update_event_message(self.event)
            await interaction.response.edit_message(view=self)
            thread = await get_event_thread(self.event)
            if thread:
                await thread.send(
                    f"🏁 Content zakończony przez {interaction.user.mention}.",
                    allowed_mentions=discord.AllowedMentions.none(),
                )
        except discord.Forbidden as exc:
            await report_error(exc, "event:end_content")
            await send_public_interaction_message(
                interaction, "Nie udało się zakończyć contentu. Sprawdź uprawnienia bota."
            )
        except discord.HTTPException as exc:
            await report_error(exc, "event:end_content")
            await send_public_interaction_message(
                interaction, "Discord zwrócił błąd podczas kończenia contentu."
            )

    @discord.ui.button(
        label="Rozliczenie contentu", style=discord.ButtonStyle.success, emoji="🧾", custom_id="mangowy:event:settlement"
    )
    async def settlement(
        self, interaction: discord.Interaction, button: discord.ui.Button
    ) -> None:
        picker = SettlementPickerView(self.event)
        await interaction.response.send_message(
            content=picker._page_text(), ephemeral=False, view=picker
        )


# ── Formularz tworzenia eventu i wybór szablonu ──────────────────────────────
class EventModal(ErrorReportingModal):
    def __init__(
        self,
        author_id: int,
        guild_id: int,
        *,
        templates_enabled: bool = True,
    ):
        super().__init__(
            title="Create party" if templates_enabled else "Utwórz content",
            timeout=300,
        )
        self.author_id = author_id
        self.guild_id = guild_id
        self.templates_enabled = templates_enabled

        if templates_enabled:
            self.template_select = discord.ui.Select(
                placeholder="Wybierz zapisany układ albo wpisz role ręcznie",
                min_values=1,
                max_values=1,
                options=[
                    discord.SelectOption(
                        label="Bez szablonu (wpiszę role ręcznie)",
                        value="__manual__",
                        default=True,
                    )
                ],
            )
            guild_templates = saved_templates.get(str(guild_id), {})
            for name, roles in list(guild_templates.items())[:24]:
                self.template_select.add_option(
                    label=name[:100],
                    value=name[:100],
                    description=f"{len(roles)} ról",
                )
            self.add_item(
                discord.ui.Label(text="Saved template (opcjonalnie)", component=self.template_select)
            )

        self.header_input = discord.ui.TextInput(
            placeholder=(
                "Np. Ava Martlock, dziś 20:00"
                if not templates_enabled
                else "Np. ZvZ Martlock, dziś 20:00"
            ),
            style=discord.TextStyle.paragraph,
            max_length=256,
        )
        self.add_item(
            discord.ui.Label(
                text=("Content Header (nazwa i czas)" if not templates_enabled else "Party Header (nazwa i czas)"),
                component=self.header_input,
            )
        )

        self.roles_input = discord.ui.TextInput(
            placeholder=(
                "Po jednej roli w linii, np. Tanki: Main Tank"
                if not templates_enabled
                else "Po jednej roli w linii (np. Tanki: Main Tank). Puste pole = szablon."
            ),
            style=discord.TextStyle.paragraph,
            required=not templates_enabled,
            max_length=4000,
        )
        self.add_item(
            discord.ui.Label(
                text=("Content Roles" if not templates_enabled else "Party Roles"),
                component=self.roles_input,
            )
        )

        self.footer_input = discord.ui.TextInput(
            placeholder="Dodatkowa informacja na dole embeda (opcjonalnie)",
            required=False,
            max_length=500,
        )
        self.add_item(discord.ui.Label(text="Party footer", component=self.footer_input))

        self.thread_name_input = discord.ui.TextInput(
            placeholder="Puste = Zapisy: nazwa kontentu",
            required=False,
            max_length=100,
        )
        self.add_item(discord.ui.Label(text="Thread name", component=self.thread_name_input))

    async def on_submit(self, interaction: discord.Interaction) -> None:
        if interaction.guild is None or not isinstance(interaction.channel, discord.TextChannel):
            await interaction.response.send_message(
                "Utwórz party w zwykłym kanale tekstowym serwera.", ephemeral=False
            )
            return

        title = self.header_input.value.strip()
        ping_requested = "@everyone" in title.casefold()
        if ping_requested:
            # @everyone musi trafić w treść wiadomości, nie tylko do embeda.
            title = re.sub(r"@everyone", "", title, flags=re.IGNORECASE).strip(" \t-–—|,")
        footer = self.footer_input.value.strip()
        roles_text = self.roles_input.value.strip()
        thread_name = self.thread_name_input.value.strip()
        if not title:
            await interaction.response.send_message("Wpisz nagłówek party.", ephemeral=False)
            return
        if not self.templates_enabled and re.search(r"\bzvz\b", title, flags=re.IGNORECASE):
            await interaction.response.send_message(
                "Contenty ZvZ twórz komendą `/event`.", ephemeral=False
            )
            return

        selected = (
            self.template_select.values[0]
            if self.templates_enabled and self.template_select.values
            else "__manual__"
        )
        if roles_text:
            try:
                roles = parse_roles(roles_text)
            except ValueError as exc:
                await interaction.response.send_message(str(exc), ephemeral=False)
                return
        elif self.templates_enabled and selected != "__manual__":
            roles = saved_templates.get(str(interaction.guild.id), {}).get(selected)
            if roles is None:
                await interaction.response.send_message(
                    "Wybrany szablon już nie istnieje. Otwórz formularz ponownie.",
                    ephemeral=False,
                )
                return
        else:
            await interaction.response.send_message(
                "Wpisz role po jednej w każdej linii.", ephemeral=False
            )
            return

        if not thread_name:
            thread_name = f"Zapisy: {title}"
        thread_name = thread_name[:100]
        await interaction.response.defer(ephemeral=False, thinking=True)

        event = EventData(
            guild_id=interaction.guild.id,
            channel_id=interaction.channel.id,
            thread_id=0,
            message_ids=[],
            title=title,
            footer=footer,
            author_id=self.author_id,
            roles=roles,
            allow_settlement=self.templates_enabled,
            # /event zawsze trafia do historii ZvZ po zakończeniu.
            is_zvz=self.templates_enabled,
        )

        try:
            embeds = make_embeds(event)
            pages = [embeds[index : index + 10] for index in range(0, len(embeds), 10)]
            bot_member = interaction.guild.me
            can_ping_everyone = bool(
                bot_member
                and interaction.channel.permissions_for(bot_member).mention_everyone
            )
            will_ping_everyone = ping_requested and can_ping_everyone
            allowed_mentions = discord.AllowedMentions(
                everyone=will_ping_everyone,
                users=False,
                roles=False,
                replied_user=False,
            )

            messages: list[discord.Message] = []
            for page_index, page_embeds in enumerate(pages):
                message = await interaction.channel.send(
                    content="@everyone" if page_index == 0 and will_ping_everyone else None,
                    embeds=page_embeds,
                    allowed_mentions=allowed_mentions,
                )
                messages.append(message)
                event.message_ids.append(message.id)

            message = messages[0]
            thread = await message.create_thread(
                name=thread_name, auto_archive_duration=1440
            )
            event.thread_id = thread.id
            active_events[thread.id] = event
            await asyncio.to_thread(_save_event_state, event)
            await thread.send(
                "Wpisz numer roli (np. 12), aby się zapisać. "
                "Wpisz `0` lub `-`, aby zrezygnować."
            )
            # Panel jest pod głównym embedem w kanale, a nie jako osobna wiadomość w wątku.
            await message.edit(
                view=EventControlPanel(event, allow_settlement=self.templates_enabled)
            )
            confirmation = (
                f"Utworzono event: {message.jump_url}"
                if self.templates_enabled
                else f"Utworzono content: {message.jump_url}"
            )
            if self.templates_enabled:
                confirmation += "\nMożesz zapisać ten układ ról na później."
            if ping_requested and not can_ping_everyone:
                confirmation += "\n⚠️ Ping @everyone nie poszedł: bot nie ma uprawnienia **Wzmianka @everyone** na tym kanale."
            if self.templates_enabled:
                confirmation_message = await interaction.followup.send(
                    confirmation, ephemeral=False, view=SaveTemplateView(event), wait=True
                )
            else:
                confirmation_message = await interaction.followup.send(
                    confirmation, ephemeral=False, wait=True
                )
            if self.templates_enabled:
                event.template_message_id = confirmation_message.id
                await asyncio.to_thread(_save_event_state, event)
        except discord.Forbidden as exc:
            await report_error(exc, "event:create")
            await interaction.followup.send(
                "Brak uprawnień do publikacji eventu lub utworzenia wątku.", ephemeral=False
            )
        except discord.HTTPException as exc:
            print(f"Błąd Discord API podczas tworzenia party: {exc}")
            await report_error(exc, "event:create")
            await interaction.followup.send(
                "Discord zwrócił błąd podczas tworzenia party.", ephemeral=False
            )


# ── Komendy slash ────────────────────────────────────────────────────────────
@bot.tree.command(name="event", description="Otwórz formularz tworzenia party/eventu")
async def event_command(interaction: discord.Interaction) -> None:
    if interaction.guild is None:
        await interaction.response.send_message(
            "Tej komendy można użyć tylko na serwerze.", ephemeral=False
        )
        return
    await interaction.response.send_modal(
        EventModal(author_id=interaction.user.id, guild_id=interaction.guild.id)
    )


@bot.tree.command(name="content", description="Rozpisz content bez szablonów i rozliczeń")
@app_commands.guild_only()
async def content_command(interaction: discord.Interaction) -> None:
    if interaction.guild is None:
        await interaction.response.send_message(
            "Tej komendy można użyć tylko na serwerze.", ephemeral=False
        )
        return
    await interaction.response.send_modal(
        EventModal(
            author_id=interaction.user.id,
            guild_id=interaction.guild.id,
            templates_enabled=False,
        )
    )


@bot.tree.command(name="restart-info", description="Opublikuj zapowiedź planowanego restartu")
@app_commands.guild_only()
@app_commands.describe(kiedy="Np. dziś o 20:00 UTC lub za 10 minut", powod="Opcjonalny powód restartu")
async def restart_info(
    interaction: discord.Interaction,
    kiedy: app_commands.Range[str, 1, 150],
    powod: app_commands.Range[str, 1, 500] | None = None,
) -> None:
    if interaction.user.id != RESTART_ANNOUNCER_ID:
        await interaction.response.send_message("Ta komenda jest dostępna tylko dla właściciela powiadomień.")
        return
    if interaction.guild is None:
        await interaction.response.send_message("Użyj komendy na serwerze.")
        return

    embed = discord.Embed(title="Planowany restart bota", color=discord.Color.orange())
    embed.description = f"Restart Mangowego bota planowany jest **{discord.utils.escape_markdown(kiedy)}**."
    if powod and powod.strip():
        embed.add_field(name="Powód", value=discord.utils.escape_markdown(powod.strip()), inline=False)
    mentions = discord.AllowedMentions.none()

    # Zapowiedzi trafiają wyłącznie na skonfigurowany kanał.
    channel = bot.get_channel(RESTART_NOTICE_CHANNEL_ID)
    if channel is None:
        try:
            channel = await bot.fetch_channel(RESTART_NOTICE_CHANNEL_ID)
        except discord.HTTPException:
            channel = None
    if not isinstance(channel, (discord.TextChannel, discord.Thread)) or channel.guild.id != interaction.guild.id:
        await interaction.response.send_message("Nie mogę znaleźć kanału powiadomień na tym serwerze.")
        return

    if channel.id == interaction.channel_id:
        await interaction.response.send_message(embed=embed, allowed_mentions=mentions)
        return
    await interaction.response.defer(thinking=True)
    try:
        await channel.send(embed=embed, allowed_mentions=mentions)
    except discord.HTTPException as error:
        await report_error(error, "restart:announcement")
        await interaction.followup.send("Nie udało się wysłać zapowiedzi. Sprawdź uprawnienia bota na kanale.")
        return
    await interaction.followup.send(f"Zapowiedź wysłana na <#{channel.id}>.", allowed_mentions=mentions)


@bot.tree.command(name="bal", description="Sprawdź saldo silvera na tym serwerze")
@app_commands.describe(nick="Opcjonalnie wybierz członka serwera, którego saldo sprawdzasz")
async def balance_command(
    interaction: discord.Interaction,
    nick: discord.Member | None = None,
) -> None:
    """Każdy członek serwera może prywatnie sprawdzić saldo swoje lub wybranej osoby."""
    if interaction.guild is None:
        await interaction.response.send_message(
            "Komendy /bal można użyć na serwerze.", ephemeral=False
        )
        return

    target = nick or interaction.user
    amount = await asyncio.to_thread(_get_balance, interaction.guild.id, target.id)
    embed = discord.Embed(
        title=f"💰 Saldo: {target.display_name}",
        color=(
            discord.Color.green()
            if amount > 0
            else discord.Color.red() if amount < 0 else discord.Color.blurple()
        ),
    )
    embed.add_field(name="Kwota", value=f"**{format_silver(amount)} silvera**", inline=True)
    embed.add_field(name="Status", value=balance_meaning(amount), inline=True)
    embed.set_thumbnail(url=target.display_avatar.url)
    embed.set_footer(text=f"Saldo na serwerze: {interaction.guild.name}")
    await interaction.response.send_message(
        embed=embed,
        ephemeral=False,
    )


def can_manage_balances(interaction: discord.Interaction) -> bool:
    if interaction.guild is None:
        return False
    member = interaction.user
    if member.id == ERROR_RECIPIENT_ID or member.guild_permissions.manage_guild:
        return True
    return any(role.id in EVENT_MANAGER_ROLE_IDS for role in member.roles)


async def change_balance_manually(
    interaction: discord.Interaction,
    target: discord.Member,
    amount: int,
    note: str | None,
    *,
    add: bool,
) -> None:
    if interaction.guild is None:
        await interaction.response.send_message("Tej komendy można użyć na serwerze.", ephemeral=False)
        return
    if not can_manage_balances(interaction):
        await interaction.response.send_message(
            "Tę komendę może użyć administrator lub skonfigurowana ranga.", ephemeral=False
        )
        return
    if amount <= 0 or amount > 1_000_000_000_000:
        await interaction.response.send_message(
            "Podaj kwotę od 1 do 1 000 000 000 000 silvera.", ephemeral=False
        )
        return

    change = amount if add else -amount
    action = "manual_add" if add else "manual_remove"
    await interaction.response.defer(thinking=True)
    try:
        new_balance = await asyncio.to_thread(
            _apply_balance_change,
            interaction.guild.id,
            target.id,
            change,
            action,
            (note or "Ręczna korekta salda").strip(),
            interaction.user.id,
            0,
            tuple(role.id for role in interaction.user.roles),
        )
    except sqlite3.Error as error:
        await report_error(error, "balance:manual_update")
        await interaction.edit_original_response(content="Nie udało się zapisać zmiany salda.")
        return

    embed = discord.Embed(
        title="Saldo zaktualizowane",
        color=discord.Color.green() if add else discord.Color.orange(),
    )
    embed.add_field(name="Gracz", value=f"<@{target.id}>", inline=True)
    embed.add_field(name="Zmiana", value=f"**{format_silver(change)} silvera**", inline=True)
    embed.add_field(
        name="Saldo po zmianie",
        value=f"**{format_silver(new_balance)} silvera**\n{balance_meaning(new_balance)}",
        inline=False,
    )
    if note and note.strip():
        embed.add_field(name="Opis", value=note.strip()[:1000], inline=False)
    embed.set_footer(text=f"Dodał(a): {interaction.user.display_name}")
    await interaction.edit_original_response(
        content=None,
        embed=embed,
        allowed_mentions=discord.AllowedMentions.none(),
    )


@bot.tree.command(name="bal-dodaj", description="Dodaj silvera do salda gracza")
@app_commands.describe(
    gracz="Wybierz gracza",
    kwota="Dodatnia liczba silvera do dodania",
    opis="Za co dodajesz kwotę, np. wypłata lootu",
)
async def balance_add_command(
    interaction: discord.Interaction,
    gracz: discord.Member,
    kwota: int,
    opis: str | None = None,
) -> None:
    await change_balance_manually(interaction, gracz, kwota, opis, add=True)


@bot.tree.command(name="bal-odejmij", description="Odejmij silvera od salda gracza")
@app_commands.describe(
    gracz="Wybierz gracza",
    kwota="Dodatnia liczba silvera do odjęcia",
    opis="Powód potrącenia",
)
async def balance_remove_command(
    interaction: discord.Interaction,
    gracz: discord.Member,
    kwota: int,
    opis: str | None = None,
) -> None:
    await change_balance_manually(interaction, gracz, kwota, opis, add=False)


@bot.tree.command(name="pay", description="Przelej silver ze swojego salda innemu graczowi")
@app_commands.guild_only()
@app_commands.describe(
    gracz="Wybierz odbiorcę przelewu",
    kwota="Dodatnia liczba silvera do przelania",
)
async def pay_command(
    interaction: discord.Interaction,
    gracz: discord.Member,
    kwota: int,
) -> None:
    if interaction.guild is None:
        await interaction.response.send_message("Tej komendy można użyć na serwerze.", ephemeral=False)
        return
    if gracz.id == interaction.user.id:
        await interaction.response.send_message("Nie możesz przelać silvera samemu sobie.", ephemeral=False)
        return
    if gracz.bot:
        await interaction.response.send_message("Przelewy są tylko między graczami.", ephemeral=False)
        return
    if kwota <= 0 or kwota > 1_000_000_000_000:
        await interaction.response.send_message(
            "Podaj kwotę od 1 do 1 000 000 000 000 silvera.", ephemeral=False
        )
        return

    await interaction.response.defer(ephemeral=False, thinking=True)
    try:
        sender_after, recipient_after = await asyncio.to_thread(
            _transfer_balance,
            interaction.guild.id,
            interaction.user.id,
            gracz.id,
            kwota,
            interaction.user.id,
            tuple(role.id for role in interaction.user.roles),
        )
    except ValueError as error:
        await interaction.edit_original_response(content=str(error))
        return
    except sqlite3.Error as error:
        await report_error(error, "balance:transfer")
        await interaction.edit_original_response(content="Nie udało się wykonać przelewu.")
        return

    await interaction.edit_original_response(
        content=(
            f"Przelano **{format_silver(kwota)} silvera** graczowi {gracz.mention}. "
            f"Twoje saldo: **{format_silver(sender_after)} silvera**."
        ),
        allowed_mentions=discord.AllowedMentions.none(),
    )
    if interaction.channel is not None:
        try:
            await interaction.channel.send(
                f"💸 {interaction.user.mention} przelał(a) **{format_silver(kwota)} silvera** "
                f"graczowi {gracz.mention}.",
                allowed_mentions=discord.AllowedMentions.none(),
            )
        except discord.HTTPException as error:
            await report_error(error, "balance:transfer_notice")


def can_view_balance_reports(interaction: discord.Interaction) -> bool:
    """Raporty są dostępne tylko rangom wpisanym w BALANCE_REPORT_ROLE_IDS."""
    if interaction.guild is None or not BALANCE_REPORT_ROLE_IDS:
        return False
    return any(role.id in BALANCE_REPORT_ROLE_IDS for role in interaction.user.roles)


def can_view_zvz_history(interaction: discord.Interaction) -> bool:
    """Historia ZvZ jest dostępna dla administratorów i rang oficerskich."""
    if interaction.guild is None:
        return False
    permissions = getattr(interaction.user, "guild_permissions", None)
    return bool(getattr(permissions, "administrator", False)) or can_view_balance_reports(interaction)


def _report_period_choices(view: "OfficerReportsView") -> list[discord.SelectOption]:
    first_index = max(view.first_period_index, view.current_period_index - view.page * REPORT_PERIOD_PAGE_SIZE)
    last_index = max(view.first_period_index, first_index - REPORT_PERIOD_PAGE_SIZE + 1)
    options = []
    for index in range(first_index, last_index - 1, -1):
        start, end = _fortnight_bounds(index)
        start_dt = datetime.fromtimestamp(start, timezone.utc)
        end_dt = datetime.fromtimestamp(end - 1, timezone.utc)
        label = f"{start_dt:%d.%m.%Y} – {end_dt:%d.%m.%Y}"
        options.append(discord.SelectOption(
            label=label[:100], value=str(index), description="Raport dwutygodniowy UTC",
            default=index == view.selected_period_index,
        ))
    return options


class ReportPlayerSelect(discord.ui.UserSelect):
    def __init__(self):
        super().__init__(
            custom_id="mangowy:reports:player",
            placeholder="Wyszukaj gracza (puste = wszyscy)",
            min_values=1,
            max_values=1,
            row=0,
        )

    async def callback(self, interaction: discord.Interaction) -> None:
        view = self.view
        if not isinstance(view, OfficerReportsView):
            return
        view.selected_player_id = self.values[0].id
        _save_history_panel(view, interaction.message.id)
        await interaction.response.edit_message(embed=view.make_embed(), view=view)


class ReportPeriodSelect(discord.ui.Select):
    def __init__(self, view: "OfficerReportsView"):
        options = _report_period_choices(view)
        super().__init__(
            custom_id="mangowy:reports:period",
            placeholder="Wybierz dwutygodniowy okres rozliczeniowy",
            min_values=1,
            max_values=1,
            options=options or [discord.SelectOption(label="Brak okresów", value="0")],
            row=1,
        )

    async def callback(self, interaction: discord.Interaction) -> None:
        view = self.view
        if not isinstance(view, OfficerReportsView):
            return
        view.selected_period_index = int(self.values[0])
        _save_history_panel(view, interaction.message.id)
        await interaction.response.edit_message(embed=view.make_embed(), view=view)


class OfficerReportsView(discord.ui.View):
    """Publiczny panel eksportu dostępny dla skonfigurowanych rang."""

    def __init__(self, guild: discord.Guild, requester_id: int, first_period_index: int):
        super().__init__(timeout=None)
        self.guild = guild
        self.requester_id = requester_id
        self.selected_player_id: int | None = None
        self.current_period_index = _fortnight_index(int(time.time()))
        self.first_period_index = min(first_period_index, self.current_period_index)
        self.page = 0
        self.selected_period_index = self.current_period_index
        self.player_select = ReportPlayerSelect()
        self.period_select = ReportPeriodSelect(self)
        self.add_item(self.player_select)
        self.add_item(self.period_select)

        self.older_button = discord.ui.Button(custom_id="mangowy:reports:older", label="◀ Starsze", style=discord.ButtonStyle.secondary, row=2)
        self.newer_button = discord.ui.Button(custom_id="mangowy:reports:newer", label="Nowsze ▶", style=discord.ButtonStyle.secondary, row=2)
        self.selected_button = discord.ui.Button(custom_id="mangowy:reports:selected", label="CSV: 2 tygodnie", style=discord.ButtonStyle.primary, row=2)
        self.all_players_button = discord.ui.Button(custom_id="mangowy:reports:all", label="Wszyscy gracze", style=discord.ButtonStyle.secondary, row=2)
        self.week_button = discord.ui.Button(custom_id="mangowy:reports:week", label="CSV: 7 dni", style=discord.ButtonStyle.secondary, row=3)
        self.month_button = discord.ui.Button(custom_id="mangowy:reports:month", label="CSV: 30 dni", style=discord.ButtonStyle.secondary, row=3)
        self.history_button = discord.ui.Button(custom_id="mangowy:reports:history", label="CSV: cała historia", style=discord.ButtonStyle.secondary, row=3)
        self.test_button = discord.ui.Button(custom_id="mangowy:reports:test", label="Podgląd testowy", style=discord.ButtonStyle.success, row=3)
        self.older_button.callback = self.go_older
        self.newer_button.callback = self.go_newer
        self.selected_button.callback = self.export_selected_period
        self.all_players_button.callback = self.clear_player
        self.week_button.callback = self.export_week
        self.month_button.callback = self.export_month
        self.history_button.callback = self.export_history
        self.test_button.callback = self.export_test
        for item in (
            self.older_button, self.newer_button, self.selected_button, self.all_players_button,
            self.week_button, self.month_button, self.history_button, self.test_button,
        ):
            self.add_item(item)
        self._update_page_buttons()

    def _page_count(self) -> int:
        count = self.current_period_index - self.first_period_index + 1
        return max(1, (count + REPORT_PERIOD_PAGE_SIZE - 1) // REPORT_PERIOD_PAGE_SIZE)

    def _update_page_buttons(self) -> None:
        self.older_button.disabled = self.page >= self._page_count() - 1
        self.newer_button.disabled = self.page <= 0

    def _replace_period_select(self) -> None:
        self.remove_item(self.period_select)
        self.period_select = ReportPeriodSelect(self)
        self.add_item(self.period_select)
        self._update_page_buttons()

    def make_embed(self) -> discord.Embed:
        start, end = _fortnight_bounds(self.selected_period_index)
        start_text = datetime.fromtimestamp(start, timezone.utc).strftime("%d.%m.%Y")
        end_text = datetime.fromtimestamp(end - 1, timezone.utc).strftime("%d.%m.%Y")
        player_text = (
            _get_member_display_name(self.guild, self.selected_player_id)
            if self.selected_player_id is not None else "Wszyscy gracze"
        )
        embed = discord.Embed(
            title="📊 Raporty rozliczeń",
            description=(
                "Panel i pobrane CSV są widoczne na kanale dla osób z uprawnieniami. "
                "Wybierz gracza z wyszukiwarki albo zostaw filtr pusty, aby pobrać wszystkich.\n\n"
                f"**Gracz:** {player_text}\n"
                f"**Okres:** {start_text} – {end_text} UTC\n\n"
                "Raport obejmuje wyłącznie rozliczenia contentów, ręczne korekty salda i przelewy."
            ),
            color=discord.Color.blurple(),
        )
        return embed

    async def interaction_check(self, interaction: discord.Interaction) -> bool:
        if can_view_balance_reports(interaction):
            return True
        await interaction.response.send_message("Panel raportów jest dostępny tylko dla uprawnionych rang.", ephemeral=False)
        return False

    async def go_older(self, interaction: discord.Interaction) -> None:
        self.page = min(self.page + 1, self._page_count() - 1)
        # Po przejściu na starszą stronę zaznaczamy najnowszy okres na tej stronie.
        self.selected_period_index = max(
            self.first_period_index,
            self.current_period_index - self.page * REPORT_PERIOD_PAGE_SIZE,
        )
        self._replace_period_select()
        _save_history_panel(self, interaction.message.id)
        await interaction.response.edit_message(embed=self.make_embed(), view=self)

    async def go_newer(self, interaction: discord.Interaction) -> None:
        self.page = max(0, self.page - 1)
        self.selected_period_index = max(
            self.first_period_index,
            self.current_period_index - self.page * REPORT_PERIOD_PAGE_SIZE,
        )
        self._replace_period_select()
        _save_history_panel(self, interaction.message.id)
        await interaction.response.edit_message(embed=self.make_embed(), view=self)

    async def clear_player(self, interaction: discord.Interaction) -> None:
        self.selected_player_id = None
        _save_history_panel(self, interaction.message.id)
        await interaction.response.edit_message(embed=self.make_embed(), view=self)

    async def _send_csv(self, interaction: discord.Interaction, mode: str) -> None:
        await interaction.response.defer(ephemeral=False, thinking=True)
        now = int(time.time())
        player_id = self.selected_player_id
        if mode == "fortnight":
            start, end = _fortnight_bounds(self.selected_period_index)
            filename = f"raport_2_tygodnie_{datetime.fromtimestamp(start, timezone.utc):%Y%m%d}.csv"
        elif mode == "week":
            start, end = now - 7 * 86400, now + 1
            filename = "raport_ostatnie_7_dni.csv"
        elif mode == "month":
            start, end = now - 30 * 86400, now + 1
            filename = "raport_ostatnie_30_dni.csv"
        else:
            start, end = None, None
            filename = "raport_cala_historia.csv"

        try:
            rows = await asyncio.to_thread(
                _get_balance_ledger_rows, self.guild.id, start, end, player_id
            )
            rows = await _filter_report_rows_for_officers(self.guild, rows)
        except (sqlite3.Error, discord.HTTPException) as error:
            await report_error(error, "reports:csv_export")
            await interaction.followup.send("Nie udało się przygotować CSV.", ephemeral=False)
            return
        if not rows:
            await interaction.followup.send("Brak zapisanych operacji w tym okresie.", ephemeral=False)
            return
        data = _format_ledger_csv(self.guild, rows)
        await interaction.followup.send(
            content=f"Raport CSV · **{len(rows)}** wpisów.",
            file=discord.File(io.BytesIO(data), filename=filename),
            ephemeral=False,
            allowed_mentions=discord.AllowedMentions.none(),
        )

    async def _send_test_csv(self, interaction: discord.Interaction) -> None:
        await interaction.response.defer(ephemeral=False, thinking=True)
        start, end = _fortnight_bounds(self.selected_period_index)
        end = min(end, int(time.time()))
        if end <= start:
            start, end = int(time.time()) - 14 * 86400, int(time.time())
        members = [member for member in self.guild.members if not member.bot]
        officers = [
            member for member in members
            if any(role.id in BALANCE_REPORT_ROLE_IDS for role in member.roles)
        ] or [self.guild.get_member(self.requester_id)]
        officers = [member for member in officers if member is not None]
        players = members or []
        if self.selected_player_id is not None:
            selected = self.guild.get_member(self.selected_player_id)
            if selected is None:
                try:
                    selected = await self.guild.fetch_member(self.selected_player_id)
                except (discord.NotFound, discord.Forbidden, discord.HTTPException):
                    selected = None
            players = [selected] if selected else []
        rng = random.SystemRandom()
        fake_actions = [
            ("manual_add", "Przykładowa wypłata"),
            ("manual_remove", "Przykładowy koszt contentu"),
            ("rozliczenie_uczestnika", "Przykładowe rozliczenie contentu"),
            ("rozliczenie_spoza", "Przykładowe rozliczenie osoby spoza"),
            ("transfer_out", "Przykładowy przelew"),
        ]
        fake_rows = []
        display_names: dict[int, str] = {}
        for index in range(1, 16):
            officer = rng.choice(officers) if officers else None
            player = rng.choice(players) if players else None
            action, note = rng.choice(fake_actions)
            amount = rng.choice((25_000, 75_000, 125_000, 250_000, 500_000))
            if action in {"manual_remove", "transfer_out"}:
                amount = -amount
            timestamp = rng.randint(start, max(start, end - 1))
            created_at = datetime.fromtimestamp(timestamp, timezone.utc).strftime("%Y-%m-%d %H:%M:%S")
            player_id = player.id if player else 900000000000000000 + index
            officer_id = officer.id if officer else self.requester_id
            if player is None:
                display_names[player_id] = f"Gracz testowy {index}"
            if officer is None:
                display_names[officer_id] = "Oficer testowy"
            fake_rows.append((
                f"TEST-{index:03}", player_id, amount, amount, action, note,
                officer_id, 0, "", created_at,
            ))
        data = _format_ledger_csv(
            self.guild, fake_rows, test_mode=True, display_names=display_names
        )
        await interaction.followup.send(
            content=(
                "Przykładowy raport testowy za dwa tygodnie. Dane są losowe i nie zmieniają "
                "prawdziwych sald ani historii."
            ),
            file=discord.File(io.BytesIO(data), filename="raport_testowy_2_tygodnie.csv"),
            ephemeral=False,
            allowed_mentions=discord.AllowedMentions.none(),
        )

    async def export_selected_period(self, interaction: discord.Interaction) -> None:
        await self._send_csv(interaction, "fortnight")

    async def export_week(self, interaction: discord.Interaction) -> None:
        await self._send_csv(interaction, "week")

    async def export_month(self, interaction: discord.Interaction) -> None:
        await self._send_csv(interaction, "month")

    async def export_history(self, interaction: discord.Interaction) -> None:
        await self._send_csv(interaction, "all")

    async def export_test(self, interaction: discord.Interaction) -> None:
        await self._send_test_csv(interaction)


@bot.tree.command(name="raporty", description="Publiczne raporty CSV dla uprawnionych rang")
@app_commands.guild_only()
async def balance_reports_command(interaction: discord.Interaction) -> None:
    if interaction.guild is None:
        await interaction.response.send_message("Tej komendy można użyć na serwerze.", ephemeral=False)
        return
    if not can_view_balance_reports(interaction):
        await interaction.response.send_message(
            "Raporty są dostępne wyłącznie dla rang oficerskich.", ephemeral=False
        )
        return
    now = int(time.time())
    current_period = _fortnight_index(now)
    try:
        first_timestamp = await asyncio.to_thread(_get_first_ledger_timestamp, interaction.guild.id)
    except sqlite3.Error as error:
        await report_error(error, "reports:first_period")
        await interaction.response.send_message("Nie udało się odczytać historii rozliczeń.", ephemeral=False)
        return
    first_period = _fortnight_index(first_timestamp) if first_timestamp is not None else current_period
    view = OfficerReportsView(interaction.guild, interaction.user.id, first_period)
    await interaction.response.send_message(
        embed=view.make_embed(), view=view, ephemeral=False,
        allowed_mentions=discord.AllowedMentions.none(),
    )
    _save_history_panel(view, (await interaction.original_response()).id)


class ZvzHistoryPlayerSelect(discord.ui.UserSelect):
    def __init__(self):
        super().__init__(
            custom_id="mangowy:zvz:player",
            placeholder="Wyszukaj gracza, aby zobaczyć jego historię",
            min_values=1,
            max_values=1,
            row=0,
        )

    async def callback(self, interaction: discord.Interaction) -> None:
        view = self.view
        if not isinstance(view, ZvzHistoryView):
            return
        view.player_id = self.values[0].id
        view.page = 0
        await view.update(interaction)


class ZvzHistoryView(discord.ui.View):
    """Publiczna historia obecności; dostępna tylko dla uprawnionych rang."""

    PAGE_SIZE = 10

    def __init__(self, guild: discord.Guild):
        super().__init__(timeout=None)
        self.guild = guild
        self.player_id: int | None = None
        self.page = 0
        self.recent_only = True
        self.add_item(ZvzHistoryPlayerSelect())
        self.previous_button = discord.ui.Button(
            custom_id="mangowy:zvz:older", label="◀ Starsze wpisy", style=discord.ButtonStyle.secondary, row=1
        )
        self.all_button = discord.ui.Button(
            custom_id="mangowy:zvz:all", label="Wszyscy gracze", style=discord.ButtonStyle.secondary, row=1
        )
        self.next_button = discord.ui.Button(
            custom_id="mangowy:zvz:newer", label="Nowsze wpisy ▶", style=discord.ButtonStyle.secondary, row=1
        )
        self.previous_button.callback = self.previous_page
        self.all_button.callback = self.show_all_players
        self.next_button.callback = self.next_page
        self.add_item(self.previous_button)
        self.add_item(self.all_button)
        self.add_item(self.next_button)
        self.period_button = discord.ui.Button(
            custom_id="mangowy:zvz:period", label="Cała historia", style=discord.ButtonStyle.secondary, row=1
        )
        self.period_button.callback = self.toggle_period
        self.add_item(self.period_button)

    async def interaction_check(self, interaction: discord.Interaction) -> bool:
        if can_view_zvz_history(interaction):
            return True
        await interaction.response.send_message(
            "Historia ZvZ jest dostępna tylko dla uprawnionych rang.", ephemeral=False
        )
        return False

    async def make_embed(self) -> discord.Embed:
        try:
            total = await asyncio.to_thread(
                _count_zvz_players, self.guild.id, self.player_id, self.recent_only
            )
            self.page = min(self.page, max(0, (total - 1) // self.PAGE_SIZE))
            rows = await asyncio.to_thread(
                _get_zvz_cta_counts, self.guild.id, self.player_id,
                self.PAGE_SIZE, self.page * self.PAGE_SIZE, self.recent_only,
            )
        except sqlite3.Error as error:
            await report_error(error, "zvz:history_load")
            return discord.Embed(
                title="Historia ZvZ",
                description="Nie udało się wczytać zestawienia CTA.",
                color=discord.Color.red(),
            )

        page_count = max(1, (total + self.PAGE_SIZE - 1) // self.PAGE_SIZE)
        self.previous_button.disabled = self.page <= 0
        self.next_button.disabled = self.page >= page_count - 1
        self.period_button.label = "Cała historia" if self.recent_only else "Ostatnie 14 dni"
        if self.player_id is not None and not rows:
            description = f"<@{self.player_id}> · **0 CTA** · ostatnia obecność: brak"
        elif not rows:
            description = "Brak obecności w ostatnich 14 dniach." if self.recent_only else "Brak zapisów na zakończone CTA."
        else:
            description = "\n".join(
                f"<@{uid}> · **{count} CTA** · ostatnia obecność: {last_date}"
                for uid, count, last_date in rows
            )

        selected = (
            _get_member_display_name(self.guild, self.player_id)
            if self.player_id is not None else "Wszyscy gracze"
        )
        embed = discord.Embed(
            title="⚔️ CTA · ZvZ",
            description=description,
            color=discord.Color.orange(),
        )
        embed.set_footer(
            text=(
                f"{'Ostatnie 14 dni' if self.recent_only else 'Cała historia'} · {selected} · graczy: {total} · strona {self.page + 1}/{page_count}"
            )
        )
        return embed

    async def update(self, interaction: discord.Interaction) -> None:
        _save_history_panel(self, interaction.message.id)
        await interaction.response.edit_message(embed=await self.make_embed(), view=self)

    async def previous_page(self, interaction: discord.Interaction) -> None:
        self.page = max(0, self.page - 1)
        await self.update(interaction)

    async def show_all_players(self, interaction: discord.Interaction) -> None:
        self.player_id = None
        self.page = 0
        await self.update(interaction)

    async def toggle_period(self, interaction: discord.Interaction) -> None:
        self.recent_only = not self.recent_only
        self.page = 0
        await self.update(interaction)

    async def next_page(self, interaction: discord.Interaction) -> None:
        total = await asyncio.to_thread(_count_zvz_players, self.guild.id, self.player_id, self.recent_only)
        page_count = max(1, (total + self.PAGE_SIZE - 1) // self.PAGE_SIZE)
        self.page = min(page_count - 1, self.page + 1)
        await self.update(interaction)


@bot.tree.command(name="zvz", description="Pokaż liczbę CTA na gracza")
@app_commands.guild_only()
async def zvz_history_command(interaction: discord.Interaction) -> None:
    if interaction.guild is None:
        await interaction.response.send_message(
            "Tej komendy można użyć na serwerze.", ephemeral=False
        )
        return
    if not can_view_zvz_history(interaction):
        await interaction.response.send_message(
            "Historia ZvZ jest dostępna wyłącznie dla uprawnionych rang.", ephemeral=False
        )
        return
    view = ZvzHistoryView(interaction.guild)
    await interaction.response.send_message(
        embed=await view.make_embed(),
        view=view,
        ephemeral=False,
        allowed_mentions=discord.AllowedMentions.none(),
    )
    _save_history_panel(view, (await interaction.original_response()).id)


obiekty = app_commands.Group(
    name="obiekty",
    description="Dodawaj i przeglądaj czasowe wpisy gildii",
)


@obiekty.command(name="dodaj", description="Dodaj wpis z obowiązkową mapą Black Zone i czasem wygaśnięcia UTC")
@app_commands.guild_only()
@app_commands.describe(
    nazwa="Np. Witułka 8.4",
    mapa="Wybierz mapę Black Zone z podpowiedzi",
    czas_utc="Ile zostało, np. 2m 15s, albo data UTC: 2026-12-17 20:30",
)
async def obiekt_dodaj(
    interaction: discord.Interaction,
    nazwa: str,
    mapa: str,
    czas_utc: str,
) -> None:
    if interaction.guild is None or interaction.channel is None:
        await interaction.response.send_message("Tej komendy można użyć na serwerze.", ephemeral=False)
        return
    item_name = " ".join(nazwa.split())
    if not item_name or len(item_name) > 100:
        await interaction.response.send_message(
            "Wpisz nazwę od 1 do 100 znaków, np. `Witułka 8.4`.", ephemeral=False
        )
        return

    map_name = " ".join(mapa.split())
    if not map_name:
        await interaction.response.send_message("Wybierz mapę Black Zone. Mapa jest wymagana.", ephemeral=False)
        return
    if len(map_name) > 100:
        await interaction.response.send_message("Nazwa mapy może mieć maksymalnie 100 znaków.", ephemeral=False)
        return
    if map_name.casefold() not in {name.casefold() for name in ALBION_MAPS}:
        await interaction.response.send_message("Wybierz mapę z podpowiedzi. Przyjmujemy wyłącznie mapy Black Zone.", ephemeral=False)
        return
    try:
        # Przyjmujemy ręczny czas do wygaśnięcia albo konkretny termin UTC.
        raw_time = czas_utc.strip()
        try:
            expires_datetime = datetime.strptime(raw_time, "%Y-%m-%d %H:%M").replace(tzinfo=timezone.utc)
        except ValueError:
            duration_match = re.fullmatch(
                r"(?:(\d+)\s*d)?\s*(?:(\d+)\s*h)?\s*(?:(\d+)\s*m)?\s*(?:(\d+)\s*s)?",
                raw_time.casefold(),
            )
            if not duration_match or not any(duration_match.groups()):
                raise ValueError("Niepoprawny czas")
            days, hours, minutes, seconds = (int(value or 0) for value in duration_match.groups())
            duration = timedelta(days=days, hours=hours, minutes=minutes, seconds=seconds)
            if duration <= timedelta(0) or duration > timedelta(days=365):
                raise ValueError("Czas musi być większy od zera i krótszy niż rok")
            expires_datetime = datetime.now(timezone.utc) + duration
    except ValueError:
        await interaction.response.send_message(
            "Wpisz ile zostało, np. `2m 15s`, albo termin UTC w formacie `RRRR-MM-DD GG:MM`.",
            ephemeral=False,
        )
        return
    expires_at = int(expires_datetime.timestamp())
    if expires_at <= int(time.time()):
        await interaction.response.send_message("Podany czas UTC już minął.", ephemeral=False)
        return

    embed = discord.Embed(title=f"📦 {item_name}", color=discord.Color.gold())
    if map_name:
        embed.add_field(name="Mapa", value=map_name, inline=True)
    utc_label = expires_datetime.strftime("%Y-%m-%d %H:%M UTC")
    embed.add_field(
        name="Odliczanie",
        value=f"`{format_objective_countdown(expires_at, int(time.time()))}`\n"
        f"Koniec: {utc_label} · <t:{expires_at}:R>",
        inline=True,
    )
    embed.add_field(name="Dodał(a)", value=f"<@{interaction.user.id}>", inline=True)
    await interaction.response.send_message(
        embed=embed,
        allowed_mentions=discord.AllowedMentions.none(),
    )
    message = await interaction.original_response()
    try:
        objective_id = await asyncio.to_thread(
            _save_timed_objective,
            interaction.guild.id,
            interaction.channel.id,
            message.id,
            item_name,
            map_name,
            interaction.user.id,
            expires_at,
        )
    except sqlite3.Error as error:
        await report_error(error, "objectives:save")
        try:
            await message.delete()
        except discord.HTTPException:
            pass
        await interaction.followup.send("Nie udało się zapisać wpisu.", ephemeral=False)
        return

    embed.set_footer(text=f"Wpis #{objective_id}")
    await interaction.edit_original_response(embed=embed)
    await refresh_objective_list_message(interaction.guild.id, interaction.channel.id)


OBJECTIVE_RESOURCES = ("Witułka", "Ruda", "Skóra", "Drewno", "Kamień")
OBJECTIVE_RESOURCE_TIERS = tuple(
    f"{tier}.{enchantment}"
    for tier in range(8, 3, -1)
    for enchantment in range(4, -1, -1)
)
OBJECTIVE_NAME_SUGGESTIONS = tuple(
    f"{resource} {tier}"
    for tier in OBJECTIVE_RESOURCE_TIERS
    for resource in OBJECTIVE_RESOURCES
)


@obiekt_dodaj.autocomplete("nazwa")
async def objective_name_autocomplete(
    interaction: discord.Interaction, current: str
) -> list[app_commands.Choice[str]]:
    query = current.casefold().strip()
    choices = [name for name in OBJECTIVE_NAME_SUGGESTIONS if query in name.casefold()]
    return [app_commands.Choice(name=name, value=name) for name in choices[:25]]


@obiekt_dodaj.autocomplete("mapa")
async def albion_map_autocomplete(
    interaction: discord.Interaction, current: str
) -> list[app_commands.Choice[str]]:
    """Podpowiada wyłącznie nazwy map ze stref Black Zone."""
    query = current.casefold().strip()
    if not query:
        matches = list(ALBION_MAPS[:25])
    else:
        starts = [name for name in ALBION_MAPS if name.casefold().startswith(query)]
        contains = [
            name for name in ALBION_MAPS
            if query in name.casefold() and name not in starts
        ]
        matches = (starts + contains)[:25]
    return [app_commands.Choice(name=name, value=name) for name in matches]


def format_objective_countdown(expires_at: int, now: int) -> str:
    """Formatuje czas pozostały w dniach oraz HH:MM:SS."""
    remaining = max(0, expires_at - now)
    days, remaining = divmod(remaining, 86_400)
    hours, remaining = divmod(remaining, 3_600)
    minutes, seconds = divmod(remaining, 60)
    clock = f"{hours:02}:{minutes:02}:{seconds:02}"
    return f"{days}d {clock}" if days else clock


def build_objective_list_message(
    entries: list[tuple[int, str, str, int, int]], now: int
) -> tuple[discord.Embed, discord.File | None]:
    """Buduje bieżący spis z dokładnym odliczaniem; pełny spis mieści w załączniku."""
    embed = discord.Embed(title="📦 Obecne obiekty", color=discord.Color.gold())
    if not entries:
        embed.description = "Brak aktywnych obiektów."
        return embed, None

    lines = [
        f"**#{objective_id} · {discord.utils.escape_markdown(item_name)}**\n"
        f"📍 {discord.utils.escape_markdown(map_name)}\n"
        f"⏳ Pozostało: `{format_objective_countdown(expires_at, now)}` · "
        f"koniec <t:{expires_at}:R> (<t:{expires_at}:t>)"
        for objective_id, item_name, map_name, _creator_id, expires_at in entries
    ]
    full_text = "\n\n".join(lines)
    if len(full_text) <= 3900:
        embed.description = full_text
        embed.set_footer(text=f"Aktywne obiekty: {len(entries)} · licznik odświeża się co 30 sekund")
        return embed, None

    embed.description = (
        f"Aktywne obiekty: **{len(entries)}**. Pełny spis i odliczanie dla każdego wpisu "
        "są w załączonym pliku."
    )
    return embed, discord.File(
        io.BytesIO(full_text.encode("utf-8")),
        filename="obecne_obiekty.txt",
    )


objective_panel_locks: dict[tuple[int, int], asyncio.Lock] = {}


async def refresh_objective_list_message(guild_id: int, channel_id: int) -> None:
    """Edytuje jeden spis w kanale, zamiast wysyłać nową listę przy każdej zmianie."""
    key = (guild_id, channel_id)
    lock = objective_panel_locks.setdefault(key, asyncio.Lock())
    async with lock:
        try:
            channel = bot.get_channel(channel_id) or await bot.fetch_channel(channel_id)
            entries = await asyncio.to_thread(
                _list_timed_objectives, guild_id, int(time.time()), channel_id
            )
            panel_id = await asyncio.to_thread(_get_objective_list_panel, guild_id, channel_id)
        except (discord.NotFound, discord.Forbidden, discord.HTTPException, sqlite3.Error) as error:
            await report_error(error, "objectives:list_panel_load")
            return

        now = int(time.time())
        embed, attachment = build_objective_list_message(entries, now)
        message = None
        if panel_id is not None:
            try:
                message = await channel.fetch_message(panel_id)
            except discord.NotFound:
                message = None
            except (discord.Forbidden, discord.HTTPException) as error:
                await report_error(error, "objectives:list_panel_fetch")
                return

        try:
            if message is None:
                send_options = {
                    "embed": embed,
                    "allowed_mentions": discord.AllowedMentions.none(),
                }
                if attachment is not None:
                    send_options["file"] = attachment
                message = await channel.send(**send_options)
                await asyncio.to_thread(
                    _save_objective_list_panel, guild_id, channel_id, message.id
                )
            else:
                await message.edit(
                    embed=embed,
                    attachments=[attachment] if attachment is not None else [],
                    allowed_mentions=discord.AllowedMentions.none(),
                )
        except (discord.Forbidden, discord.HTTPException, sqlite3.Error) as error:
            await report_error(error, "objectives:list_panel_update")


@obiekty.command(name="lista", description="Pokaż aktywne wpisy gildii")
@app_commands.guild_only()
async def obiekty_lista(interaction: discord.Interaction) -> None:
    if interaction.guild is None:
        await interaction.response.send_message("Tej komendy można użyć na serwerze.", ephemeral=False)
        return
    entries = await asyncio.to_thread(
        _list_timed_objectives, interaction.guild.id, int(time.time())
    )
    if not entries:
        await interaction.response.send_message("Nie ma teraz aktywnych wpisów.", ephemeral=False)
        return
    embed, attachment = build_objective_list_message(entries, int(time.time()))
    response_options = {
        "embed": embed,
        "ephemeral": False,
        "allowed_mentions": discord.AllowedMentions.none(),
    }
    if attachment is not None:
        response_options["file"] = attachment
    await interaction.response.send_message(**response_options)


@obiekty.command(name="usun", description="Usuń swój wpis lub wpis jako administrator")
@app_commands.guild_only()
@app_commands.describe(numer="Numer widoczny na wpisie lub w /obiekty lista")
async def obiekt_usun(interaction: discord.Interaction, numer: int) -> None:
    if interaction.guild is None:
        await interaction.response.send_message("Tej komendy można użyć na serwerze.", ephemeral=False)
        return
    row = await asyncio.to_thread(_get_timed_objective, numer, interaction.guild.id)
    if row is None:
        await interaction.response.send_message("Nie ma aktywnego wpisu o tym numerze.", ephemeral=False)
        return
    objective_id, channel_id, message_id, creator_id, _expires_at = map(int, row)
    if creator_id != interaction.user.id and not can_manage_balances(interaction):
        await interaction.response.send_message(
            "Możesz usunąć tylko swój wpis. Administrator może usunąć każdy.",
            ephemeral=False,
        )
        return

    try:
        channel = bot.get_channel(channel_id) or await bot.fetch_channel(channel_id)
        message = await channel.fetch_message(message_id)
        await message.delete()
    except discord.NotFound:
        pass
    except (discord.Forbidden, discord.HTTPException) as error:
        await report_error(error, "objectives:manual_delete")
        await interaction.response.send_message(
            "Nie udało się usunąć wiadomości. Sprawdź uprawnienia bota.", ephemeral=False
        )
        return

    await asyncio.to_thread(_delete_timed_objective, objective_id)
    await interaction.response.send_message("Wpis usunięty.", ephemeral=False)
    await refresh_objective_list_message(interaction.guild.id, channel_id)


bot.tree.add_command(obiekty)


# ── Zapisy w wątku eventu ────────────────────────────────────────────────────
async def persist_signup(event: EventData, old_signups: dict[int, int], old_names: dict[int, str], thread: discord.Thread) -> bool:
    """Cofa zmianę w pamięci, jeśli zapis do bazy się nie uda."""
    try:
        await asyncio.to_thread(_save_event_state, event)
        return True
    except sqlite3.Error as error:
        event.signups = old_signups
        event.signup_names = old_names
        await report_error(error, "signup:database")
        await send_temporary(thread, "Nie udało się zapisać zmiany. Spróbuj ponownie.")
        return False


async def handle_manager_signup(message: discord.Message, event: EventData, content: str) -> bool:
    """Obsługuje -numer oraz +numer @gracz wyłącznie dla zarządzających."""
    remove_match = re.fullmatch(r"-([0-9]{1,5})", content)
    add_match = re.fullmatch(r"\+([0-9]{1,5})\s+<@!?([0-9]{1,22})>", content)
    if not remove_match and not add_match:
        return False

    author = message.author
    if not (author.id == event.author_id or any(
        role.id in EVENT_MANAGER_ROLE_IDS for role in getattr(author, "roles", ())
    )):
        return True

    number = int((remove_match or add_match).group(1))
    target = None
    if add_match:
        target_id = int(add_match.group(2))
        target = next((user for user in message.mentions if user.id == target_id), None)
        if target is None and message.guild is not None:
            try:
                target = message.guild.get_member(target_id) or await message.guild.fetch_member(target_id)
            except (discord.NotFound, discord.Forbidden, discord.HTTPException):
                pass
        if target is None or target.bot:
            await send_temporary(message.channel, "Oznacz gracza z tego serwera.")
            return True

    async with signup_lock:
        if event.ended:
            await send_temporary(message.channel, "Content zakończony. Zapisy są zamknięte.")
            return True
        if not 1 <= number <= len(event.roles):
            await send_temporary(message.channel, f"Podaj numer od 1 do {len(event.roles)}.")
            return True
        occupant = next((uid for uid, slot in event.signups.items() if slot == number), None)
        if remove_match and occupant is None:
            await send_temporary(message.channel, "To miejsce jest wolne.")
            return True
        if add_match and occupant is not None and occupant != target.id:
            await send_temporary(message.channel, "To miejsce jest zajęte.")
            return True

        old_signups, old_names = event.signups.copy(), event.signup_names.copy()
        if remove_match:
            del event.signups[occupant]
            event.signup_names.pop(occupant, None)
        else:
            # Jedna osoba może zajmować tylko jedno miejsce.
            event.signups[target.id] = number
            event.signup_names[target.id] = target.display_name
        if not await persist_signup(event, old_signups, old_names, message.channel):
            return True
        try:
            await update_event_message(event)
            await message.add_reaction("✅")
        except discord.HTTPException as error:
            await report_error(error, "signup:manager_update")
            await send_temporary(message.channel, "Zapisano zmianę, ale nie udało się odświeżyć wiadomości.")
    return True


@bot.event
async def on_message(message: discord.Message) -> None:
    if message.author.bot:
        return
    # Odczytujemy numery ról wpisywane w wątkach zapisów.
    if not isinstance(message.channel, discord.Thread):
        return
    event = active_events.get(message.channel.id)
    if event is None:
        return

    if await handle_manager_signup(message, event, message.content.strip()):
        return
    content = message.content.strip().lower()
    if not (content.isdigit() or content in {"0", "-"}):
        return

    async with signup_lock:
        old_signups = event.signups.copy()
        old_names = event.signup_names.copy()
        if event.ended:
            await send_temporary(message.channel, "Content zakończony. Zapisy są zamknięte.")
            return
        if content in {"0", "-"}:
            if message.author.id not in event.signups:
                await send_temporary(message.channel, f"{message.author.mention}, nie masz zapisu.")
                return
            del event.signups[message.author.id]
            event.signup_names.pop(message.author.id, None)
            if not await persist_signup(event, old_signups, old_names, message.channel):
                return
            try:
                await update_event_message(event)
                await message.add_reaction("✅")
            except (discord.NotFound, discord.Forbidden, discord.HTTPException) as exc:
                await report_error(exc, "signup:remove_update")
                pass
            return

        if event.ended:
            await send_temporary(message.channel, "Content zakończony. Zapisy są zamknięte.")
            return
        role_number = int(content)
        if not 1 <= role_number <= len(event.roles):
            await send_temporary(
                message.channel, f"{message.author.mention}, nie ma roli o numerze {role_number}."
            )
            return
        occupied_by = next(
            (uid for uid, selected_role in event.signups.items() if selected_role == role_number),
            None,
        )
        if occupied_by is not None and occupied_by != message.author.id:
            await send_temporary(message.channel, f"{message.author.mention}, ta rola jest zajęta.")
            return

        event.signups[message.author.id] = role_number
        event.signup_names[message.author.id] = message.author.display_name
        if not await persist_signup(event, old_signups, old_names, message.channel):
            return
        try:
            await update_event_message(event)
            await message.add_reaction("✅")
        except (discord.NotFound, discord.Forbidden, discord.HTTPException) as exc:
            await report_error(exc, "signup:add_update")
            await send_temporary(message.channel, "Nie udało się zaktualizować listy zapisów.")


# ── Odtwarzacz muzyki ────────────────────────────────────────────────────────

YOUTUBE_COOKIES_FILE = os.getenv("YOUTUBE_COOKIES_FILE", "").strip()
YTDL_OPTIONS = {
    "format": "bestaudio/best",
    "noplaylist": True,
    "quiet": True,
    "no_warnings": True,
    # Domyślne wyszukiwanie SoundCloud, tak jak w bot2.
    "default_search": "scsearch1",
}
for _runtime_name in ("deno", "node"):
    _runtime_env_path = os.getenv(f"{_runtime_name.upper()}_PATH", "").strip()
    _runtime_path = (
        _runtime_env_path
        if _runtime_env_path and Path(_runtime_env_path).is_file()
        else shutil.which(_runtime_name)
    )
    if not _runtime_path:
        _runtime_candidates = (
            Path(__file__).with_name(_runtime_name),
            Path.home() / ".deno" / "bin" / _runtime_name,
        )
        _local_runtime = next((candidate for candidate in _runtime_candidates if candidate.is_file()), None)
        if _local_runtime is not None:
            _runtime_path = str(_local_runtime)
    if _runtime_path:
        YTDL_OPTIONS.setdefault("js_runtimes", {})[_runtime_name] = {"path": _runtime_path}
        print(f"[MUSIC] Runtime JavaScript: {_runtime_name} ({_runtime_path})")
if not YTDL_OPTIONS.get("js_runtimes"):
    print("[MUSIC] Brak runtime JavaScript (Deno/Node); yt-dlp może nie rozwiązać części wyzwań YouTube.")
if YOUTUBE_COOKIES_FILE and os.path.isfile(YOUTUBE_COOKIES_FILE):
    YTDL_OPTIONS["cookiefile"] = YOUTUBE_COOKIES_FILE
    print("[MUSIC] Plik cookies YouTube został znaleziony.")
elif YOUTUBE_COOKIES_FILE:
    print("[MUSIC] YOUTUBE_COOKIES_FILE wskazuje nieistniejący plik.")
else:
    print("[MUSIC] Brak cookies YouTube; wyszukiwanie YouTube może być blokowane na hostingu.")

FFMPEG_OPTIONS = {
    "before_options": "-reconnect 1 -reconnect_streamed 1 -reconnect_delay_max 5",
    "options": "-vn",
}
DIRECT_AUDIO_EXTENSIONS = (".mp3", ".m4a", ".aac", ".ogg", ".opus", ".wav", ".flac", ".m3u8", ".aacp")
music_states = {}


def music_state(guild_id):
    return music_states.setdefault(guild_id, {
        "queue": [],
        "current": None,
        "loop": False,
        "skip_requested": False,
        "lock": asyncio.Lock(),
        "text_channel": None,
        "voice_channel_id": None,
        "paused": False,
        "disconnected": False,
        "playback_token": None,
    })


def _save_music_state(guild_id: int) -> None:
    """Zapisuje kolejkę bez obiektów Discorda i procesów FFmpeg."""
    state = music_state(guild_id)
    channel = state.get("text_channel")
    payload = {
        "queue": state["queue"], "current": state["current"], "loop": state["loop"],
        "text_channel_id": getattr(channel, "id", None),
        "voice_channel_id": state["voice_channel_id"], "paused": state["paused"],
    }
    with sqlite3.connect(DATABASE_FILE, timeout=15) as connection:
        connection.execute("INSERT OR REPLACE INTO persistent_music (guild_id, payload) VALUES (?, ?)",
                           (guild_id, json.dumps(payload, ensure_ascii=False)))


def _delete_music_state(guild_id: int) -> None:
    with sqlite3.connect(DATABASE_FILE, timeout=15) as connection:
        connection.execute("DELETE FROM persistent_music WHERE guild_id = ?", (guild_id,))


# Statystyki prób nadawania audio. Discord nie potwierdza odbioru przez słuchaczy.
_voice_metrics = threading.local()


class VoiceDropCounter(logging.Filter):
    def filter(self, record):
        if record.levelno == logging.DEBUG:
            if str(record.msg).startswith("A packet has been dropped"):
                client = getattr(_voice_metrics, "client", None)
                if client is not None:
                    client.audio_packets_dropped += 1
            return False
        return True


_voice_logger = logging.getLogger("discord.voice_client")
_voice_logger.addFilter(VoiceDropCounter())
_voice_logger.setLevel(logging.DEBUG)


class MeasuredVoiceClient(discord.VoiceClient):
    """Zlicza próby nadawania i lokalne błędy zgłoszone przez discord.py."""
    def __init__(self, client, channel):
        super().__init__(client, channel)
        self.audio_packets_attempted = 0
        self.audio_packets_dropped = 0
        self.audio_send_errors = 0

    def send_audio_packet(self, data, *, encode=True):
        self.audio_packets_attempted += 1
        _voice_metrics.client = self
        try:
            return super().send_audio_packet(data, encode=encode)
        except Exception:
            self.audio_send_errors += 1
            raise
        finally:
            _voice_metrics.client = None


@bot.tree.command(name="audio-status", description="Pokaż stan nadawania audio bota")
@app_commands.guild_only()
async def audio_status(interaction: discord.Interaction):
    guild = interaction.guild
    voice = guild.voice_client if guild else None
    member = guild.me if guild else None
    state = member.voice if member else None
    if not voice or not state or not state.channel:
        await interaction.response.send_message("Bot nie jest na kanale głosowym.")
        return
    permissions = state.channel.permissions_for(member)
    attempted = getattr(voice, "audio_packets_attempted", None)
    dropped = getattr(voice, "audio_packets_dropped", None)
    errors = getattr(voice, "audio_send_errors", None)
    latency = voice.average_latency
    latency_text = f"{latency * 1000:.0f} ms" if math.isfinite(latency) else "brak danych"
    embed = discord.Embed(title="Stan audio", color=discord.Color.blurple())
    embed.add_field(name="Kanał", value=state.channel.name, inline=False)
    embed.add_field(name="Połączenie", value="Połączony" if voice.is_connected() else "Rozłączony")
    embed.add_field(name="Mówienie", value="Dozwolone" if permissions.speak and not state.mute and not state.self_mute and not state.suppress else "Zablokowane")
    embed.add_field(name="Nasłuch własny", value="Wyłączony" if state.self_deaf else "Włączony")
    embed.add_field(name="Wyłączenie dźwięku na serwerze", value="Tak" if state.deaf else "Nie")
    embed.add_field(name="Próby nadania", value=str(attempted) if attempted is not None else "Brak licznika")
    embed.add_field(name="Odrzucone lokalnie", value=str(dropped) if dropped is not None else "Brak licznika")
    embed.add_field(name="Błędy nadawania", value=str(errors) if errors is not None else "Brak licznika")
    embed.add_field(name="Opóźnienie połączenia", value=latency_text)
    embed.set_footer(text="Liczniki od ostatniego połączenia. Discord nie potwierdza odsłuchu.")
    await interaction.response.send_message(embed=embed, allowed_mentions=discord.AllowedMentions.none())


async def restore_saved_music() -> None:
    """Przywraca kolejkę; bieżący utwór zaczyna się od początku."""
    try:
        with sqlite3.connect(DATABASE_FILE, timeout=15) as connection:
            rows = connection.execute("SELECT guild_id, payload FROM persistent_music").fetchall()
        for guild_id, payload in rows:
            try:
                data = json.loads(payload)
                guild = bot.get_guild(guild_id)
                voice_channel = bot.get_channel(data.get("voice_channel_id") or 0)
                if not guild:
                    continue
                state = music_state(guild_id)
                state["queue"] = ([data["current"]] if data.get("current") else []) + data.get("queue", [])
                state["current"] = None
                state["loop"] = bool(data.get("loop"))
                state["text_channel"] = bot.get_channel(data.get("text_channel_id") or 0)
                if not isinstance(voice_channel, (discord.VoiceChannel, discord.StageChannel)):
                    continue  # Kolejka po automatycznym wyjściu czeka na /play.
                if guild.voice_client is None:
                    await voice_channel.connect(cls=MeasuredVoiceClient, self_deaf=True, self_mute=False)
                state["voice_channel_id"] = voice_channel.id
                await music_play_next(guild_id)
                if data.get("paused") and guild.voice_client and guild.voice_client.is_playing():
                    guild.voice_client.pause()
                    state["paused"] = True
                    _save_music_state(guild_id)
            except (ValueError, TypeError, discord.DiscordException, OSError, sqlite3.Error, asyncio.TimeoutError) as error:
                await report_error(error, "music:restore")
    except sqlite3.Error as error:
        await report_error(error, "music:restore_database")


def jest_linkiem_spotify(query):
    try:
        parsed = urlparse(query.strip())
    except ValueError:
        return False
    host = (parsed.hostname or "").casefold()
    return parsed.scheme in {"http", "https"} and host in {"open.spotify.com", "spotify.link"}


async def pobierz_tytul_spotify(query):
    """Use Spotify's public oEmbed metadata, then search for an audio source elsewhere."""
    timeout = aiohttp.ClientTimeout(total=12, connect=5, sock_read=8)
    async with aiohttp.ClientSession(timeout=timeout) as session:
        async with session.get(
            "https://open.spotify.com/oembed",
            params={"url": query},
            headers={"Accept": "application/json", "User-Agent": "ZethariusMusicBot/1.0"},
        ) as response:
            if response.status != 200:
                raise RuntimeError(f"Spotify nie udostępniło metadanych linku (HTTP {response.status}).")
            dane = await response.json(content_type=None)
    if not isinstance(dane, dict) or dane.get("provider_name") != "Spotify" or not dane.get("title"):
        raise RuntimeError("Spotify nie zwróciło tytułu dla tego linku. Użyj linku do pojedynczego utworu.")
    target = str(dane.get("iframe_url") or "").casefold()
    if "/track/" not in target:
        raise RuntimeError("Na razie obsługuję linki Spotify do pojedynczych utworów, nie albumy ani playlisty.")
    return str(dane["title"]).strip()


# Odczytujemy listę utworów, a audio pobieramy dopiero przy odtwarzaniu.
def is_music_playlist_url(query: str) -> bool:
    try:
        parsed = urlparse(query)
        host = (parsed.hostname or "").casefold()
        parts = [part for part in parsed.path.split("/") if part]
        if parsed.scheme not in {"http", "https"}:
            return False
        if host in {"youtube.com", "www.youtube.com", "music.youtube.com", "m.youtube.com", "youtu.be"}:
            return bool(parse_qs(parsed.query).get("list"))
        return host in {"soundcloud.com", "www.soundcloud.com"} and "sets" in parts
    except ValueError:
        return False


def read_music_playlist(query: str) -> list[dict]:
    """Odczytuje playlistę YouTube lub SoundCloud bez pobierania audio."""
    options = {**YTDL_OPTIONS, "noplaylist": False, "extract_flat": "in_playlist", "ignoreerrors": True}
    with yt_dlp.YoutubeDL(options) as ydl:
        result = ydl.extract_info(query, download=False)
        if not isinstance(result, dict) or result.get("entries") is None:
            raise RuntimeError("Nie udało się odczytać playlisty.")
        tracks = []
        for entry in result["entries"]:
            if not isinstance(entry, dict):
                continue
            url = entry.get("webpage_url") or entry.get("original_url") or entry.get("url")
            if not isinstance(url, str) or not url.startswith(("https://", "http://")):
                if entry.get("id") and "youtube" in str(entry.get("ie_key") or entry.get("extractor_key") or result.get("extractor_key") or "").casefold():
                    url = f"https://www.youtube.com/watch?v={entry['id']}"
                else:
                    continue
            tracks.append({"query": url, "requested_title": entry.get("title") or "Nieznany utwór"})
        return tracks


async def read_spotify_playlist(query: str) -> list[dict] | None:
    """Zwraca utwory playlisty Spotify lub None dla linku do innego elementu."""
    timeout = aiohttp.ClientTimeout(total=30)
    async with aiohttp.ClientSession(timeout=timeout) as session:
        parsed = urlparse(query)
        if (parsed.hostname or "").casefold() == "spotify.link":
            async with session.get(query, allow_redirects=True) as response:
                parsed = urlparse(str(response.url))
        if (parsed.hostname or "").casefold() != "open.spotify.com":
            raise RuntimeError("Nie udało się odczytać linku Spotify.")
        match = re.search(r"/playlist/([A-Za-z0-9]+)(?:/|$)", parsed.path)
        if not match:
            return None

        client_id = os.getenv("SPOTIFY_CLIENT_ID", "").strip()
        client_secret = os.getenv("SPOTIFY_CLIENT_SECRET", "").strip()
        refresh_token = os.getenv("SPOTIFY_REFRESH_TOKEN", "").strip()
        if not client_id or not client_secret:
            raise RuntimeError("Playlista Spotify wymaga ustawienia SPOTIFY_CLIENT_ID i SPOTIFY_CLIENT_SECRET na hostingu.")
        auth_data = {"grant_type": "client_credentials"}
        if refresh_token:
            auth_data = {"grant_type": "refresh_token", "refresh_token": refresh_token}
        async with session.post(
            "https://accounts.spotify.com/api/token",
            data=auth_data,
            auth=aiohttp.BasicAuth(client_id, client_secret),
        ) as response:
            if response.status != 200:
                raise RuntimeError("Spotify odrzuciło dane aplikacji. Sprawdź ustawienia Spotify na hostingu.")
            token_data = await response.json()
        token = token_data.get("access_token")
        if not token:
            raise RuntimeError("Spotify nie zwróciło tokenu dostępu.")

        tracks = []
        offset = 0
        while True:
            async with session.get(
                f"https://api.spotify.com/v1/playlists/{match.group(1)}/items",
                params={"limit": 50, "offset": offset},
                headers={"Authorization": f"Bearer {token}"},
            ) as response:
                if response.status in (403, 404):
                    raise RuntimeError("Spotify nie udostępnia tej playlisty dla podanych danych dostępu.")
                if response.status == 429:
                    raise RuntimeError("Spotify ograniczyło liczbę zapytań. Spróbuj ponownie później.")
                if response.status != 200:
                    raise RuntimeError(f"Nie udało się odczytać playlisty Spotify (HTTP {response.status}).")
                page = await response.json()
            items = page.get("items") or []
            for entry in items:
                if not isinstance(entry, dict):
                    continue
                track = entry.get("item") or entry.get("track")
                if not isinstance(track, dict) or track.get("type") != "track" or track.get("is_local") or entry.get("is_local"):
                    continue
                title = str(track.get("name") or "").strip()
                artists = ", ".join(str(a.get("name") or "") for a in track.get("artists", []) if isinstance(a, dict)).strip(", ")
                if title and artists:
                    tracks.append({"query": f"sc: {artists} - {title}", "requested_title": f"{artists} - {title}"})
            if not items or not page.get("next"):
                break
            offset += len(items)
        return tracks


async def add_music_playlist(guild_id: int, channel, requester_id: int, tracks: list[dict]) -> None:
    """Dodaje całą listę jednym zapisem i uruchamia kolejkę, jeśli jest bezczynna."""
    state = music_state(guild_id)
    guild = bot.get_guild(guild_id)
    state["text_channel"] = channel
    state["voice_channel_id"] = guild.voice_client.channel.id if guild and guild.voice_client and guild.voice_client.channel else None
    state["disconnected"] = False
    state["queue"].extend({**track, "requester_id": requester_id} for track in tracks)
    _save_music_state(guild_id)
    await music_play_next(guild_id)


def extract_audio(query):
    query = query.strip()
    if not query:
        raise ValueError("Podaj tytuł albo link do audio.")

    requested_provider = "SoundCloud"
    normalized_query = query
    if query[:3].casefold() == "yt:":
        requested_provider = "YouTube"
        normalized_query = query[3:].strip()
        if not normalized_query:
            raise ValueError("Po `yt:` podaj tytuł albo link YouTube.")
    elif query[:3].casefold() == "sc:":
        normalized_query = query[3:].strip()
        if not normalized_query:
            raise ValueError("Po `sc:` podaj tytuł albo link SoundCloud.")

    is_url = normalized_query.startswith(("https://", "http://"))
    if is_url:
        path = normalized_query.split("?", 1)[0].lower()
        if path.endswith(DIRECT_AUDIO_EXTENSIONS):
            return {
                "url": normalized_query,
                "title": normalized_query.split("?", 1)[0].rsplit("/", 1)[-1] or "Audio stream",
                "provider": "bezpośredni strumień audio",
            }
        source = normalized_query
    else:
        prefix = "ytsearch1:" if requested_provider == "YouTube" else "scsearch1:"
        source = f"{prefix}{normalized_query}"

    def extract_one(source_query):
        with yt_dlp.YoutubeDL(YTDL_OPTIONS) as ydl:
            result = ydl.extract_info(source_query, download=False)
        if isinstance(result, dict) and result.get("entries") is not None:
            result = next((entry for entry in result["entries"] if entry), None)
        if not isinstance(result, dict) or not result.get("url"):
            raise ValueError("Nie znaleziono odtwarzalnego audio.")
        return result

    try:
        info = extract_one(source)
    except Exception as error:
        # Normalize curly apostrophes from YouTube's localized anti-bot error.
        normalized_error = str(error).casefold().replace("’", "'")
        if requested_provider == "YouTube" and any(marker in normalized_error for marker in (
            "sign in to confirm you're not a bot",
            "confirm you're not a bot",
        )):
            raise RuntimeError(
                "YouTube wymaga weryfikacji/logowania na tym hostingu. Wyszukiwanie tytułów "
                "działa przez SoundCloud; możesz też podać bezpośredni link do audio."
            ) from error
        raise

    return {
        "url": info["url"],
        "title": info.get("title") or "Nieznany utwór",
        "provider": info.get("extractor_key") or requested_provider,
        "http_headers": info.get("http_headers") or {},
    }


def search_audio_candidates(query, limit=25):
    query = query.strip()
    provider = "SoundCloud"
    if query[:3].casefold() == "yt:":
        provider = "YouTube"
        query = query[3:].strip()
    elif query[:3].casefold() == "sc:":
        query = query[3:].strip()
    if not query:
        raise ValueError("Wpisz tytuł utworu do wyszukania.")

    search_prefix = "ytsearch" if provider == "YouTube" else "scsearch"
    options = {**YTDL_OPTIONS, "extract_flat": "in_playlist", "playlistend": limit}
    with yt_dlp.YoutubeDL(options) as ydl:
        result = ydl.extract_info(f"{search_prefix}{limit}:{query}", download=False)
    entries = result.get("entries", []) if isinstance(result, dict) else []

    candidates = []
    for entry in entries:
        if not isinstance(entry, dict):
            continue
        url = entry.get("webpage_url") or entry.get("original_url") or entry.get("url")
        if url and not str(url).startswith(("http://", "https://")):
            if provider == "YouTube" and entry.get("id"):
                url = f"https://www.youtube.com/watch?v={entry['id']}"
            else:
                continue
        if not url:
            continue
        candidates.append({
            "url": str(url),
            "title": str(entry.get("title") or "Nieznany utwór"),
            "artist": str(entry.get("uploader") or entry.get("channel") or entry.get("artist") or "Nieznany wykonawca"),
            "duration": entry.get("duration"),
            "provider": provider,
        })
    return candidates


def czas_utworu(dlugosc):
    if not isinstance(dlugosc, (int, float)) or dlugosc <= 0:
        return "czas nieznany"
    sekundy = int(dlugosc)
    return f"{sekundy // 60}:{sekundy % 60:02d}"


class MusicTrackSelect(discord.ui.Select):
    def __init__(self, candidates, offset=0, page_size=5):
        options = []
        for index, track in enumerate(candidates[offset:offset + page_size], start=offset):
            options.append(discord.SelectOption(
                label=track["title"][:100],
                description=f"{track['artist']} · {czas_utworu(track.get('duration'))}"[:100],
                value=str(index),
            ))
        super().__init__(placeholder="Wybierz utwór", min_values=1, max_values=1, options=options)

    async def callback(self, interaction: discord.Interaction):
        view = self.view
        if interaction.user.id != view.requester_id:
            await interaction.response.send_message("To wyszukiwanie rozpoczęła inna osoba.", ephemeral=False)
            return
        await view.choose(interaction, int(self.values[0]))


class MusicTrackPageButton(discord.ui.Button):
    def __init__(self, direction, disabled=False):
        self.direction = direction
        label = "‹ Poprzednia" if direction < 0 else "Następna ›"
        super().__init__(label=label, style=discord.ButtonStyle.secondary, disabled=disabled, row=0)

    async def callback(self, interaction: discord.Interaction):
        view = self.view
        if interaction.user.id != view.requester_id:
            await interaction.response.send_message("To wyszukiwanie rozpoczęła inna osoba.", ephemeral=False)
            return
        view.page += self.direction
        view.odswiez_komponenty()
        await interaction.response.edit_message(embed=view.zbuduj_embed(), view=view)


class MusicTrackSelectView(ErrorReportingView):
    PAGE_SIZE = 5

    def __init__(self, guild_id, channel, requester_id, candidates, search_term):
        super().__init__(timeout=90)
        self.guild_id = guild_id
        self.channel = channel
        self.requester_id = requester_id
        self.candidates = candidates
        self.search_term = search_term
        self.page = 0
        self.message = None
        self.odswiez_komponenty()

    @property
    def page_count(self):
        return max(1, (len(self.candidates) + self.PAGE_SIZE - 1) // self.PAGE_SIZE)

    def odswiez_komponenty(self):
        self.clear_items()
        if self.page_count > 1:
            self.add_item(MusicTrackPageButton(-1, disabled=self.page <= 0))
            self.add_item(MusicTrackPageButton(1, disabled=self.page >= self.page_count - 1))
        self.add_item(MusicTrackSelect(
            self.candidates, offset=self.page * self.PAGE_SIZE, page_size=self.PAGE_SIZE
        ))

    def zbuduj_embed(self):
        start = self.page * self.PAGE_SIZE
        tracks = self.candidates[start:start + self.PAGE_SIZE]
        lines = [
            f"**{index + 1}. {track['title'][:85]}**\n"
            f"{track['artist'][:70]} · {czas_utworu(track.get('duration'))}"
            for index, track in enumerate(tracks, start=start)
        ]
        embed = discord.Embed(
            title="🎵 Wybierz utwór",
            description=f"Wyniki dla: **{self.search_term[:180]}**\n\n" + "\n".join(lines),
            color=discord.Color.blurple(),
        )
        embed.set_footer(text=f"Strona {self.page + 1} z {self.page_count}. Wybierz utwór z listy.")
        return embed

    async def choose(self, interaction: discord.Interaction, index: int):
        track = self.candidates[index]
        embed = discord.Embed(
            title="🎵 Dodano do kolejki",
            description=f"**{track['title']}**\n{track['artist']} · {czas_utworu(track.get('duration'))}",
            color=discord.Color.green(),
        )
        await interaction.response.edit_message(embed=embed, view=None)
        self.stop()
        await dodaj_utwor_do_kolejki(
            self.guild_id, self.channel, self.requester_id, track["url"], track["title"]
        )

    async def on_timeout(self):
        if self.message:
            try:
                await self.message.edit(content="Wyszukiwanie wygasło. Użyj /play, aby spróbować ponownie.", view=None)
            except discord.HTTPException:
                pass


async def dodaj_utwor_do_kolejki(guild_id: int, channel, requester_id: int, query: str, nazwa: str | None = None):
    state = music_state(guild_id)
    state["text_channel"] = channel
    guild = bot.get_guild(guild_id)
    state["voice_channel_id"] = getattr(getattr(guild, "voice_client", None), "channel", None).id if guild and guild.voice_client and guild.voice_client.channel else None
    state["disconnected"] = False
    state["queue"].append({
        "query": query,
        "requester_id": requester_id,
        "requested_title": nazwa,
    })
    _save_music_state(guild_id)
    position = len(state["queue"]) + (1 if state["current"] else 0)
    if state["current"]:
        await channel.send(f"🎵 Dodano do kolejki na miejsce **{position}**: **{nazwa or query}**")
    await music_play_next(guild_id)


class TrackedOpusSource(discord.AudioSource):
    """Liczy ramki audio i zachowuje krótką diagnozę FFmpeg bez adresów strumieni."""
    def __init__(self, source, stderr_file):
        self.source = source
        self.stderr_file = stderr_file
        self.frames = 0
        self.first_frame = threading.Event()
        self.done = threading.Event()
        self._cleanup_lock = threading.Lock()
        self.failure_hint = ""

    def read(self):
        frame = self.source.read()
        if frame:
            self.frames += 1
            self.first_frame.set()
        return frame

    def is_opus(self):
        return True

    def cleanup(self):
        # Discord może zamknąć źródło po odtwarzaniu i ponownie przy usuwaniu obiektu.
        with self._cleanup_lock:
            if self.done.is_set():
                return
            try:
                self.source.cleanup()
            except (OSError, ValueError):
                pass
            finally:
                try:
                    if not self.stderr_file.closed:
                        self.stderr_file.seek(0)
                        text = self.stderr_file.read(8192).decode("utf-8", "replace").casefold()
                        if "403" in text or "forbidden" in text:
                            self.failure_hint = "Źródło audio odrzuciło połączenie (HTTP 403)."
                        elif "429" in text:
                            self.failure_hint = "Źródło audio ograniczyło liczbę połączeń (HTTP 429)."
                        elif "404" in text:
                            self.failure_hint = "Źródło audio jest niedostępne (HTTP 404)."
                        elif "unknown encoder" in text or "error initializing" in text:
                            self.failure_hint = "FFmpeg nie może zakodować audio do Opus."
                        elif "invalid data" in text or "could not find codec" in text:
                            self.failure_hint = "FFmpeg nie rozpoznał formatu audio."
                        elif text:
                            self.failure_hint = "FFmpeg nie dostarczył ramek audio. Spróbuj innego źródła."
                except (OSError, ValueError):
                    pass
                finally:
                    self.stderr_file.close()
                    self.done.set()


def music_bitrate_kbps(channel) -> int:
    """Dopasowuje bitrate do ustawień kanału głosowego."""
    rate = getattr(channel, "bitrate", None)
    return max(8, min(256, int(rate) // 1000)) if rate else 128


def make_opus_source(source, headers=None, *, pipe=False, bitrate=128):
    """Przekazuje FFmpeg nagłówki potrzebne do odczytu strumienia."""
    before = "" if pipe else FFMPEG_OPTIONS["before_options"]
    if not pipe and isinstance(source, str) and source.startswith(("https://", "http://")):
        allowed = {"user-agent", "referer", "origin", "accept", "accept-language", "cookie"}
        lines = []
        for key, value in (headers or {}).items():
            if str(key).casefold() in allowed and isinstance(value, str) and "\r" not in value and "\n" not in value:
                lines.append(f"{key}: {value}\r\n")
        if lines:
            before += " -headers " + shlex.quote("".join(lines))
    stderr_file = tempfile.TemporaryFile()
    try:
        # Domyślne kodowanie FFmpegOpusAudio używa libopus. Nie ustawiamy codec='opus',
        # ponieważ w discord.py oznaczałoby to kopiowanie istniejącego strumienia.
        audio = discord.FFmpegOpusAudio(
            source, pipe=pipe, bitrate=max(8, min(256, int(bitrate))),
            before_options=before or None,
            options="-vn -application audio -compression_level 10 -vbr on -frame_duration 20 -packet_loss 5",
            stderr=stderr_file
        )
        return TrackedOpusSource(audio, stderr_file)
    except Exception:
        stderr_file.close()
        raise


def voice_block_reason(guild):
    member = guild.me
    voice = member.voice if member else None
    if not voice or not voice.channel:
        return "Bot nie jest połączony z kanałem głosowym."
    if voice.mute or voice.self_mute:
        return "Bot jest wyciszony na serwerze. Wyłącz wyciszenie bota na kanale."
    if voice.suppress:
        return "Bot nie ma możliwości mówienia na kanale typu scena. Użyj zwykłego kanału głosowego."
    if not voice.channel.permissions_for(member).speak:
        return "Bot nie ma uprawnienia Mów na tym kanale."
    return None


async def announce_audio_start(guild_id, source, track, channel, announcement):
    await asyncio.to_thread(source.first_frame.wait, 8)
    if source.frames and music_state(guild_id).get("current") is track and channel:
        try:
            await channel.send(announcement, allowed_mentions=discord.AllowedMentions.none())
        except discord.HTTPException as error:
            await report_error(error, "music:announce")


def make_test_tone():
    """Trzysekundowy cichy ton testowy, bez pobierania muzyki."""
    rate = 48000
    samples = bytearray()
    for i in range(rate * 3):
        value = int(3000 * math.sin(2 * math.pi * 440 * i / rate))
        samples.extend(struct.pack("<h", value))
    data = io.BytesIO()
    with wave.open(data, "wb") as wav:
        wav.setnchannels(1)
        wav.setsampwidth(2)
        wav.setframerate(rate)
        wav.writeframes(samples)
    data.seek(0)
    return data


async def finish_audio_test(guild_id, source, channel, error, voice, initial_counts, listener):
    await asyncio.to_thread(source.done.wait, 3)
    if channel:
        current = (
            getattr(voice, "audio_packets_attempted", None),
            getattr(voice, "audio_packets_dropped", None),
            getattr(voice, "audio_send_errors", None),
        )
        embed = discord.Embed(title="Wynik testu audio", color=discord.Color.blurple())
        embed.add_field(name="Ramki FFmpeg", value=str(source.frames))
        labels = ("Próby nadania", "Odrzucone lokalnie", "Błędy nadawania")
        for label, before, after in zip(labels, initial_counts, current):
            embed.add_field(name=label, value=str(after - before) if before is not None and after is not None else "Brak danych")
        if error or not source.frames:
            embed.description = source.failure_hint or "Odtwarzacz zgłosił błąd lub nie dostarczył ramek."
            embed.color = discord.Color.red()
        elif any(a is not None and b is not None and a > b for a, b in zip(current[1:], initial_counts[1:])):
            embed.description = "Wystąpiły lokalne błędy nadawania. Sprawdź połączenie głosowe hostingu."
            embed.color = discord.Color.orange()
        else:
            embed.description = "Brak wykrytych lokalnych błędów. Discord nie potwierdza, czy słuchacze usłyszeli ton."
        guild = bot.get_guild(guild_id)
        bot_voice = guild.me.voice if guild and guild.me else None
        listener_voice = listener.voice
        def yes_no(value):
            return "tak" if value else "nie"
        if bot_voice and bot_voice.channel:
            can_speak = bot_voice.channel.permissions_for(guild.me).speak
            embed.add_field(name="Mówienie bota", value=(
                f"Uprawnienie: {yes_no(can_speak)}\n"
                f"Wyciszenie serwera: {yes_no(bot_voice.mute)}\n"
                f"Wyciszenie własne: {yes_no(bot_voice.self_mute)}\n"
                f"Scena zablokowana: {yes_no(bot_voice.suppress)}"
            ), inline=False)
            embed.add_field(name="Nasłuch bota", value=(
                f"Własny wyłączony: {yes_no(bot_voice.self_deaf)}\n"
                f"Serwerowo wyłączony: {yes_no(bot_voice.deaf)}"
            ), inline=False)
        else:
            embed.add_field(name="Stan głosu bota", value="Brak danych", inline=False)
        if listener_voice:
            embed.add_field(name="Odsłuch osoby testującej", value=(
                f"Własny wyłączony: {yes_no(listener_voice.self_deaf)}\n"
                f"Serwerowo wyłączony: {yes_no(listener_voice.deaf)}"
            ), inline=False)
        embed.set_footer(text="Diagnostyka audio 2")
        try:
            await channel.send(embed=embed, allowed_mentions=discord.AllowedMentions.none())
        except discord.HTTPException as send_error:
            await report_error(send_error, "music:test_notice")
    await music_play_next(guild_id)


@bot.tree.command(name="audio-test", description="Odtwórz krótki ton i sprawdź przesyłanie audio")
@app_commands.guild_only()
async def audio_test(interaction: discord.Interaction):
    await interaction.response.defer(thinking=True)
    guild, member = interaction.guild, interaction.user
    if not guild or not isinstance(member, discord.Member) or not member.voice or not member.voice.channel:
        await interaction.edit_original_response(content="Najpierw wejdź na kanał głosowy.")
        return
    if member.voice.deaf or member.voice.self_deaf:
        await interaction.edit_original_response(content="Masz wyłączony odsłuch na kanale. Włącz go i uruchom test ponownie.")
        return
    if not shutil.which("ffmpeg"):
        await interaction.edit_original_response(content="Na hostingu brakuje FFmpeg.")
        return
    voice = guild.voice_client
    if voice and (voice.is_playing() or voice.is_paused()):
        await interaction.edit_original_response(content="Najpierw zatrzymaj odtwarzanie przez /stop.")
        return
    if voice and voice.channel != member.voice.channel:
        await interaction.edit_original_response(content="Wejdź na kanał głosowy, na którym jest bot.")
        return
    try:
        # Test zaczynamy od nowego połączenia głosowego, gdy bot jest bezczynny.
        if voice is not None:
            await voice.disconnect(force=True)
            voice = None
        if voice is None:
            voice = await member.voice.channel.connect(cls=MeasuredVoiceClient, self_deaf=True, self_mute=False)
        await ustaw_brak_nasluchu(guild, voice.channel)
        reason = voice_block_reason(guild)
        if reason:
            await interaction.edit_original_response(content=reason)
            return
        initial_counts = (
            getattr(voice, "audio_packets_attempted", None),
            getattr(voice, "audio_packets_dropped", None),
            getattr(voice, "audio_send_errors", None),
        )
        tone = await asyncio.to_thread(make_test_tone)
        source = make_opus_source(tone, pipe=True)
        loop = asyncio.get_running_loop()

        def after_test(error):
            loop.call_soon_threadsafe(
                lambda: asyncio.create_task(finish_audio_test(guild.id, source, interaction.channel, error, voice, initial_counts, member))
            )

        try:
            voice.play(source, after=after_test)
        except Exception:
            source.cleanup()
            raise
    except (discord.DiscordException, OSError, asyncio.TimeoutError) as error:
        await report_error(error, "music:audio_test")
        await interaction.edit_original_response(content="Nie udało się uruchomić testu audio.")
        return
    await interaction.edit_original_response(content="Odtwarzam ton testowy przez 3 sekundy.")


async def music_play_next(guild_id: int):
    state = music_state(guild_id)
    announce = None
    failure = None
    async with state["lock"]:
        guild = bot.get_guild(guild_id)
        voice = guild.voice_client if guild else None
        if voice is None or not voice.is_connected() or voice.is_playing() or voice.is_paused():
            return
        reason = voice_block_reason(guild)
        if reason:
            channel = state.get("text_channel")
            if channel:
                await channel.send(reason, allowed_mentions=discord.AllowedMentions.none())
            return
        if not state["queue"]:
            state["current"] = None
            _save_music_state(guild_id)
            return

        request = state["queue"].pop(0)
        try:
            query = request["query"]
            if jest_linkiem_spotify(query):
                query = f"sc: {await pobierz_tytul_spotify(query)}"
            info = await asyncio.to_thread(extract_audio, query)
            source = make_opus_source(
                info["url"], info.get("http_headers"), bitrate=music_bitrate_kbps(voice.channel)
            )
            track = {**request, "title": info["title"]}
            state["current"] = track
            event_loop = asyncio.get_running_loop()

            token = object()
            state["playback_token"] = token

            def after_playback(error):
                event_loop.call_soon_threadsafe(
                    lambda: asyncio.create_task(music_finished(guild_id, error, source, token))
                )

            try:
                voice.play(source, after=after_playback)
                if guild_id in voice_idle_timers:
                    voice_idle_timers[guild_id]["silent_since"] = None
            except Exception:
                source.cleanup()
                raise
            state["paused"] = False
            try:
                _save_music_state(guild_id)
            except sqlite3.Error as error:
                await report_error(error, "music:save_playing")
            provider = info.get("provider")
            suffix = f" · źródło: {provider}" if provider else ""
            announce = f"▶️ Teraz odtwarzam: **{track['title']}**{suffix}"
        except Exception as error:
            state["current"] = None
            _save_music_state(guild_id)
            failure = str(error)
            await report_error(error, "music:playback")

    channel = state.get("text_channel")
    if failure is not None and channel:
        lowered = failure.casefold()
        if "drm protected" in lowered or "protected by drm" in lowered:
            message = "Tego utworu nie da się odtworzyć z tego źródła. Spróbuj innego linku."
        elif "sign in to confirm you're not a bot" in lowered or "confirm you're not a bot" in lowered:
            message = "YouTube odrzucił połączenie. Spróbuj później albo podaj link z innego źródła."
        else:
            message = "Nie udało się odtworzyć utworu. Spróbuj innego tytułu albo linku."
        await channel.send(message)
        if state["queue"]:
            asyncio.create_task(music_play_next(guild_id))
        return
    if announce:
        asyncio.create_task(announce_audio_start(guild_id, source, track, channel, announce))


async def music_finished(guild_id: int, error, source=None, token=None):
    if source is not None:
        await asyncio.to_thread(source.done.wait, 3)
    state = music_state(guild_id)
    if state["disconnected"] or (token is not None and state["playback_token"] is not token):
        return
    current = state.get("current")
    if source is not None and not source.frames and not state["skip_requested"]:
        channel = state.get("text_channel")
        if channel:
            hint = source.failure_hint or "FFmpeg nie dostarczył ramek audio."
            try:
                await channel.send(hint, allowed_mentions=discord.AllowedMentions.none())
            except discord.HTTPException as send_error:
                await report_error(send_error, "music:audio_notice")
    if error:
        print("[MUSIC] Błąd odtwarzacza głosowego.")
        await report_error(RuntimeError("Błąd odtwarzacza głosowego"), "music:ffmpeg")
    if current and state["loop"] and not state["skip_requested"] and (source is None or source.frames):
        state["queue"].insert(0, {
            "query": current["query"],
            "requester_id": current["requester_id"],
            "requested_title": current.get("requested_title"),
        })
    state["current"] = None
    state["skip_requested"] = False
    state["paused"] = False
    _save_music_state(guild_id)
    await music_play_next(guild_id)


async def ustaw_brak_nasluchu(guild: discord.Guild, channel) -> None:
    """Wyłącza nasłuch własny bez wymuszania wyciszenia serwerowego."""
    member = guild.me
    voice = member.voice if member else None
    if not voice or not voice.self_deaf or voice.self_mute:
        await guild.change_voice_state(channel=channel, self_deaf=True, self_mute=False)
        return  # Czekamy na potwierdzenie własnego wyłączenia nasłuchu.
    # Starsza wersja bota ustawia serwerowe wyłączenie dźwięku.
    # Cofamy je po włączeniu własnego wyłączenia nasłuchu.
    if member and voice and voice.deaf and member.guild_permissions.deafen_members:
        try:
            await member.edit(deafen=False, reason="Bot używa własnego wyłączenia nasłuchu.")
        except discord.HTTPException as error:
            await report_error(error, "music:clear_server_deafen")


async def sprawdz_kanal_muzyczny(interaction: discord.Interaction) -> bool:
    if interaction.guild is None:
        await interaction.edit_original_response(content="Ta komenda działa na serwerze.")
        return False
    member = interaction.user
    if not isinstance(member, discord.Member) or member.voice is None or member.voice.channel is None:
        await interaction.edit_original_response(content="Najpierw wejdź na kanał głosowy.")
        return False
    return True


async def wyslij_pomoc_muzyczna(interaction: discord.Interaction):
    ffmpeg_ready = shutil.which("ffmpeg") is not None
    pynacl_ready = importlib.util.find_spec("nacl") is not None
    davey_ready = importlib.util.find_spec("davey") is not None
    status = (
        f"\\nAudio: FFmpeg {'✅' if ffmpeg_ready else '❌'} · "
        f"PyNaCl {'✅' if pynacl_ready else '❌'} · "
        f"DAVE {'✅' if davey_ready else '❌'}"
    )
    await interaction.response.send_message(
        "`/play` wyszukuje utwór albo odtwarza podany link. "
        "`/queue` pokazuje kolejkę. Pozostałe komendy: `/loop`, `/skip`, `/pause`, "
        "`/resume`, `/stop` i `/leave`. Diagnostyka: `/audio-test` i `/audio-status`." + status,
        ephemeral=False,
    )


@bot.tree.command(name="muzyka", description="Pokaż komendy muzyczne")
@app_commands.guild_only()
async def muzyka_help(interaction: discord.Interaction):
    await wyslij_pomoc_muzyczna(interaction)


@bot.tree.command(name="play", description="Wyszukaj utwór albo odtwórz link")
@app_commands.guild_only()
@app_commands.describe(query="Tytuł utworu albo link do audio")
async def music_play(interaction: discord.Interaction, query: str):
    await interaction.response.defer(ephemeral=False, thinking=True)
    query = query.strip()
    if not query:
        await interaction.edit_original_response(content="Wpisz tytuł utworu albo wklej link.")
        return
    if len(query) > 500:
        await interaction.edit_original_response(content="Tytuł albo link jest za długi.")
        return
    if not await sprawdz_kanal_muzyczny(interaction):
        return

    guild = interaction.guild
    member = interaction.user
    if not shutil.which("ffmpeg"):
        await interaction.edit_original_response(content="Na hostingu brakuje FFmpeg.")
        return
    bot_member = guild.me
    if bot_member is None:
        await interaction.edit_original_response(content="Nie mogę sprawdzić uprawnień bota na tym serwerze.")
        return
    channel_permissions = member.voice.channel.permissions_for(bot_member)
    if not channel_permissions.connect or not channel_permissions.speak:
        await interaction.edit_original_response(
            content="Bot potrzebuje uprawnień Połącz i Mów w tym kanale głosowym."
        )
        return

    try:
        voice = guild.voice_client
        if voice is None:
            voice = await member.voice.channel.connect(cls=MeasuredVoiceClient, self_deaf=True, self_mute=False)
        elif voice.channel != member.voice.channel:
            await voice.move_to(member.voice.channel)
        await ustaw_brak_nasluchu(guild, voice.channel)
    except (discord.Forbidden, discord.HTTPException, discord.ClientException) as error:
        await report_error(error, "music:voice_connect")
        await interaction.edit_original_response(
            content="Nie udało mi się połączyć z kanałem. Sprawdź uprawnienia bota."
        )
        return

    checked_query = query[3:].strip() if query[:3].casefold() in {"yt:", "sc:"} else query
    # Playlisty rozpoznajemy przed obsługą pojedynczego linku.
    if jest_linkiem_spotify(checked_query) or is_music_playlist_url(checked_query):
        try:
            if jest_linkiem_spotify(checked_query):
                tracks = await read_spotify_playlist(checked_query)
            else:
                tracks = await asyncio.to_thread(read_music_playlist, checked_query)
        except RuntimeError as error:
            await interaction.edit_original_response(content=str(error))
            return
        except (aiohttp.ClientError, asyncio.TimeoutError):
            await interaction.edit_original_response(content="Nie udało się połączyć ze źródłem playlisty. Spróbuj ponownie.")
            return
        except Exception as error:
            await report_error(error, "music:playlist")
            await interaction.edit_original_response(content="Nie udało się odczytać playlisty. Sprawdź link i spróbuj ponownie.")
            return
        if tracks is not None:
            if not tracks:
                await interaction.edit_original_response(content="Playlista nie zawiera dostępnych utworów.")
                return
            await add_music_playlist(guild.id, interaction.channel, member.id, tracks)
            await interaction.edit_original_response(content=f"Dodano **{len(tracks)}** utworów z playlisty do kolejki.")
            return
    if checked_query.startswith(("https://", "http://")) and not jest_linkiem_spotify(checked_query):
        await dodaj_utwor_do_kolejki(
            guild.id, interaction.channel, member.id, query
        )
        await interaction.edit_original_response(content="Dodano utwór do kolejki.")
        return

    search_term = query
    if jest_linkiem_spotify(query):
        try:
            search_term = await pobierz_tytul_spotify(query)
        except (aiohttp.ClientError, asyncio.TimeoutError, RuntimeError, ValueError) as error:
            await report_error(error, "music:spotify_lookup")
            await interaction.edit_original_response(
                content="Nie udało się odczytać tego linku Spotify. Wklej link do pojedynczego utworu."
            )
            return

    try:
        candidates = await asyncio.to_thread(search_audio_candidates, search_term, 25)
    except Exception as error:
        await report_error(error, "music:search")
        await interaction.edit_original_response(content="Nie udało się wyszukać utworów. Spróbuj ponownie.")
        return
    if not candidates:
        await interaction.edit_original_response(content="Nie znalazłem tego utworu. Spróbuj innego tytułu albo linku.")
        return
    if len(candidates) == 1:
        await dodaj_utwor_do_kolejki(
            guild.id, interaction.channel, member.id, candidates[0]["url"], candidates[0]["title"]
        )
        await interaction.edit_original_response(content="Dodano utwór do kolejki.")
        return

    view = MusicTrackSelectView(
        guild.id, interaction.channel, member.id, candidates, search_term
    )
    await interaction.edit_original_response(embed=view.zbuduj_embed(), content=None, view=view)
    view.message = await interaction.original_response()


@bot.tree.command(name="queue", description="Pokaż kolejkę muzyczną")
@app_commands.guild_only()
async def music_queue(interaction: discord.Interaction):
    state = music_state(interaction.guild_id)
    lines = []
    if state["current"]:
        lines.append(f"▶️ Teraz leci: **{state['current']['title']}**")
    if state["queue"]:
        lines.append("Następne:")
        lines.extend(
            f"{index}. {item.get('requested_title') or item['query']}"
            for index, item in enumerate(state["queue"][:10], 1)
        )
        if len(state["queue"]) > 10:
            lines.append(f"I jeszcze {len(state['queue']) - 10} utworów.")
    await interaction.response.send_message(
        "\n".join(lines) if lines else "Kolejka jest pusta."
    )


@bot.tree.command(name="loop", description="Włącz lub wyłącz zapętlanie utworu")
@app_commands.guild_only()
@app_commands.describe(enabled="Włącz lub wyłącz. Pominięcie przełącza stan.")
async def music_loop(interaction: discord.Interaction, enabled: bool | None = None):
    state = music_state(interaction.guild_id)
    state["loop"] = not state["loop"] if enabled is None else enabled
    _save_music_state(interaction.guild_id)
    status = "włączone" if state["loop"] else "wyłączone"
    await interaction.response.send_message(f"Zapętlanie {status}.", ephemeral=False)


@bot.tree.command(name="skip", description="Pomiń bieżący utwór")
@app_commands.guild_only()
async def music_skip(interaction: discord.Interaction):
    state = music_state(interaction.guild_id)
    voice = interaction.guild.voice_client
    if voice and (voice.is_playing() or voice.is_paused()):
        state["skip_requested"] = True
        voice.stop()
        message = "Pominięto utwór."
    elif state["queue"]:
        state["queue"].pop(0)
        _save_music_state(interaction.guild_id)
        message = "Usunięto utwór z początku kolejki."
        asyncio.create_task(music_play_next(interaction.guild_id))
    else:
        message = "Nic teraz nie gra."
    await interaction.response.send_message(message, ephemeral=False)


@bot.tree.command(name="pause", description="Wstrzymaj odtwarzanie")
@app_commands.guild_only()
async def music_pause(interaction: discord.Interaction):
    voice = interaction.guild.voice_client
    if voice and voice.is_playing():
        voice.pause()
        state = music_state(interaction.guild_id)
        state["paused"] = True
        _save_music_state(interaction.guild_id)
        message = "Wstrzymano muzykę."
    else:
        message = "Nic teraz nie gra."
    await interaction.response.send_message(message, ephemeral=False)


@bot.tree.command(name="resume", description="Wznów odtwarzanie")
@app_commands.guild_only()
async def music_resume(interaction: discord.Interaction):
    voice = interaction.guild.voice_client
    if voice and voice.is_paused():
        voice.resume()
        if interaction.guild_id in voice_idle_timers:
            voice_idle_timers[interaction.guild_id]["silent_since"] = None
        state = music_state(interaction.guild_id)
        state["paused"] = False
        _save_music_state(interaction.guild_id)
        message = "Wznowiono muzykę."
    else:
        message = "Muzyka nie jest wstrzymana."
    await interaction.response.send_message(message, ephemeral=False)


@bot.tree.command(name="stop", description="Zatrzymaj muzykę i wyczyść kolejkę")
@app_commands.guild_only()
async def music_stop(interaction: discord.Interaction):
    state = music_state(interaction.guild_id)
    state["queue"].clear()
    state["loop"] = False
    state["skip_requested"] = True
    state["current"] = None
    state["paused"] = False
    voice = interaction.guild.voice_client
    if voice and (voice.is_playing() or voice.is_paused()):
        voice.stop()
        message = "Zatrzymano muzykę i wyczyszczono kolejkę."
    else:
        state["current"] = None
        message = "Wyczyszczono kolejkę."
    _save_music_state(interaction.guild_id)
    await interaction.response.send_message(message, ephemeral=False)


@bot.tree.command(name="leave", description="Zatrzymaj muzykę i opuść kanał głosowy")
@app_commands.guild_only()
async def music_leave(interaction: discord.Interaction):
    state = music_state(interaction.guild_id)
    state["queue"].clear()
    state["loop"] = False
    state["skip_requested"] = True
    state["disconnected"] = True
    _delete_music_state(interaction.guild_id)
    voice = interaction.guild.voice_client
    if voice:
        if voice.is_playing() or voice.is_paused():
            voice.stop()
        await voice.disconnect()
        state["current"] = None
        message = "Opuściłem kanał głosowy."
    else:
        message = "Nie jestem na kanale głosowym."
    await interaction.response.send_message(message, ephemeral=False)


VOICE_IDLE_SECONDS = 20 * 60
# Czasy dotyczą konkretnego połączenia i kanału na danym serwerze.
voice_idle_timers = {}


@tasks.loop(seconds=15)
async def disconnect_idle_voice() -> None:
    """Opuszcza kanał po 20 minutach bez ludzi lub bez odtwarzania."""
    now = time.monotonic()
    connected_ids = set()
    for voice in list(bot.voice_clients):
        guild = voice.guild
        channel = voice.channel
        if not voice.is_connected() or channel is None:
            continue
        connected_ids.add(guild.id)
        key = (id(voice), channel.id)
        timer = voice_idle_timers.get(guild.id)
        if timer is None or timer["key"] != key:
            timer = {"key": key, "empty_since": None, "silent_since": None}
            voice_idle_timers[guild.id] = timer
        has_listeners = any(not member.bot for member in channel.members)
        playing = voice.is_playing()
        timer["empty_since"] = None if has_listeners else (
            timer["empty_since"] if timer["empty_since"] is not None else now
        )
        timer["silent_since"] = None if playing else (
            timer["silent_since"] if timer["silent_since"] is not None else now
        )
        expired = any(
            since is not None and now - since >= VOICE_IDLE_SECONDS
            for since in (timer["empty_since"], timer["silent_since"])
        )
        if not expired:
            continue
        state = music_state(guild.id)
        # Nie przerywamy w trakcie przygotowywania kolejnego utworu.
        if state["lock"].locked():
            continue
        async with state["lock"]:
            if guild.voice_client is not voice or voice.channel is not channel:
                continue
            # Ponownie sprawdzamy warunki tuż przed rozłączeniem.
            still_empty = timer["empty_since"] is not None and not any(
                not member.bot for member in channel.members
            )
            still_silent = timer["silent_since"] is not None and not voice.is_playing()
            if not ((still_empty and now - timer["empty_since"] >= VOICE_IDLE_SECONDS)
                    or (still_silent and now - timer["silent_since"] >= VOICE_IDLE_SECONDS)):
                continue
            state["disconnected"] = True
            state["playback_token"] = None  # Stary callback nie może zmienić nowej kolejki.
            if state["current"]:
                current = state["current"]
                state["queue"].insert(0, {
                    "query": current["query"],
                    "requester_id": current["requester_id"],
                    "requested_title": current.get("requested_title"),
                })
            state["current"] = None
            state["paused"] = False
            state["voice_channel_id"] = None
            try:
                _save_music_state(guild.id)
            except sqlite3.Error as error:
                await report_error(error, "music:idle_save")
            try:
                if voice.is_playing() or voice.is_paused():
                    voice.stop()
                await voice.disconnect(force=True)
            except (discord.DiscordException, OSError, asyncio.TimeoutError) as error:
                await report_error(error, "music:idle_disconnect")
            else:
                voice_idle_timers.pop(guild.id, None)
    for guild_id in list(voice_idle_timers):
        if guild_id not in connected_ids:
            voice_idle_timers.pop(guild_id, None)


@disconnect_idle_voice.before_loop
async def before_disconnect_idle_voice() -> None:
    await bot.wait_until_ready()


@bot.event
async def on_voice_state_update(member: discord.Member, before: discord.VoiceState, after: discord.VoiceState):
    # Nawet krótka wizyta człowieka przerywa odliczanie pustego kanału.
    timer = voice_idle_timers.get(member.guild.id)
    if timer and not member.bot and after.channel and after.channel.id == timer["key"][1]:
        timer["empty_since"] = None
    # Jeśli ktoś włączy odbiór dźwięku, bot od razu wyłącza nasłuch ponownie.
    if bot.user is None or member.id != bot.user.id or after.channel is None:
        return
    try:
        can_clear_server_deafen = bool(member.guild.me and member.guild.me.guild_permissions.deafen_members)
        if not after.self_deaf or after.self_mute or (after.deaf and can_clear_server_deafen):
            await ustaw_brak_nasluchu(member.guild, after.channel)
    except discord.HTTPException as error:
        await report_error(error, "music:restore_self_deaf")


@tasks.loop(seconds=30)
async def expire_timed_objectives() -> None:
    """Kasuje wpisy po terminie, również te które wygasły podczas restartu."""
    try:
        expired = await asyncio.to_thread(_get_expired_timed_objectives, int(time.time()))
    except sqlite3.Error as error:
        # Błąd skanowania nie może zakończyć pętli na stałe; spróbuje ponownie za 30 s.
        await report_error(error, "objectives:scan_expired")
        return
    for objective_id, _guild_id, channel_id, message_id in expired:
        try:
            channel = bot.get_channel(channel_id) or await bot.fetch_channel(channel_id)
            message = await channel.fetch_message(message_id)
            await message.delete()
        except discord.NotFound:
            pass
        except discord.Forbidden as error:
            await report_error(error, "objectives:auto_delete_forbidden")
            continue
        except discord.HTTPException as error:
            await report_error(error, "objectives:auto_delete")
            continue

        try:
            await asyncio.to_thread(_delete_timed_objective, objective_id)
        except sqlite3.Error as error:
            await report_error(error, "objectives:remove_expired_from_database")

    # Jeden utrzymywany spis w kanale pokazuje aktualny czas do końca.
    # Odświeżamy go co 30 sekund oraz po każdym dodaniu/usunięciu wpisu.
    try:
        panels = await asyncio.to_thread(_list_objective_list_panels)
    except sqlite3.Error as error:
        await report_error(error, "objectives:list_panel_scan")
        return
    for guild_id, channel_id, _message_id in panels:
        await refresh_objective_list_message(guild_id, channel_id)


@expire_timed_objectives.before_loop
async def before_expire_timed_objectives() -> None:
    await bot.wait_until_ready()



# ── Start bota ───────────────────────────────────────────────────────────────
@bot.tree.error
async def on_app_command_error(
    interaction: discord.Interaction,
    error: app_commands.AppCommandError,
) -> None:
    """Raportuje nieobsłużone błędy komend slash i odpowiada użytkownikowi."""
    original = getattr(error, "original", error)
    command_name = interaction.command.qualified_name if interaction.command else "nieznana"
    await report_error(original, f"slash:/{command_name}")
    try:
        await send_public_interaction_message(
            interaction, "Komenda napotkała błąd. Zgłosiłem go administratorowi bota."
        )
    except discord.HTTPException:
        pass


@bot.event
async def on_error(event_method: str, *args, **kwargs) -> None:
    """Raportuje nieobsłużone wyjątki z eventów discord.py."""
    error = sys.exc_info()[1]
    if error is None:
        return
    traceback.print_exc()
    await report_error(error, f"event:{event_method}")


def _save_history_panel(view, message_id: int) -> None:
    """Zapamiętuje filtry panelu historii dla konkretnej wiadomości."""
    if isinstance(view, OfficerReportsView):
        data = {"kind": "reports", "guild_id": view.guild.id, "requester_id": view.requester_id,
                "first_period_index": view.first_period_index, "page": view.page,
                "player_id": view.selected_player_id, "period": view.selected_period_index}
    else:
        data = {"kind": "zvz", "guild_id": view.guild.id, "page": view.page, "player_id": view.player_id, "recent_only": view.recent_only}
    with sqlite3.connect(DATABASE_FILE, timeout=15) as connection:
        connection.execute("INSERT OR REPLACE INTO persistent_panels (message_id, payload) VALUES (?, ?)",
                           (message_id, json.dumps(data)))


def restore_history_panels() -> None:
    with sqlite3.connect(DATABASE_FILE, timeout=15) as connection:
        rows = connection.execute("SELECT message_id, payload FROM persistent_panels").fetchall()
    for message_id, payload in rows:
        try:
            data = json.loads(payload)
            guild = bot.get_guild(data["guild_id"])
            if guild is None:
                continue
            if data["kind"] == "reports":
                view = OfficerReportsView(guild, data["requester_id"], data["first_period_index"])
                view.page = min(data["page"], view._page_count() - 1)
                view.selected_player_id = data["player_id"]
                view.selected_period_index = data["period"]
                view._replace_period_select()
            else:
                view = ZvzHistoryView(guild)
                view.page = data["page"]
                view.player_id = data["player_id"]
                view.recent_only = data.get("recent_only", True)
                view.period_button.label = "Cała historia" if view.recent_only else "Ostatnie 14 dni"
            bot.add_view(view, message_id=message_id)
        except (ValueError, KeyError, TypeError) as error:
            print(f"Nie można odtworzyć panelu {message_id}: {error}")


async def refresh_saved_event_panels() -> None:
    """Usuwa stary przycisk z wiadomości zapisanych eventów."""
    for event in list(active_events.values()):
        try:
            channel = bot.get_channel(event.channel_id) or await bot.fetch_channel(event.channel_id)
            message = await channel.fetch_message(event.message_ids[0])
            ids = {getattr(child, "custom_id", None) for row in message.components for child in getattr(row, "children", ())}
            if "mangowy:event:manage_signups" in ids:
                await message.edit(view=EventControlPanel(event, allow_settlement=event.allow_settlement))
        except (discord.HTTPException, discord.ClientException, IndexError) as error:
            await report_error(error, "event:refresh_panel")


async def restore_saved_events() -> None:
    """Odtwarza obsługę przycisków dla istniejących wiadomości."""
    for event in await asyncio.to_thread(_load_event_states):
        active_events[event.thread_id] = event
        # Starsze /event rozpoznajemy po dostępności szablonów i rozliczeń.
        if event.allow_settlement and not event.is_zvz:
            event.is_zvz = True
            try:
                await asyncio.to_thread(_save_event_state, event)
            except sqlite3.Error as error:
                await report_error(error, "zvz:migrate_event")
        if event.ended and event.is_zvz:
            try:
                # INSERT OR IGNORE uzupełnia zapis, jeśli proces przerwano podczas kończenia.
                await asyncio.to_thread(_record_zvz_content_activity, event.guild_id, event.thread_id,
                    tuple(event.signups), event.title, event.ended_by_id or event.author_id, tuple(event.ended_by_role_ids))
            except sqlite3.Error as error:
                await report_error(error, "zvz:restore_attendance")
        bot.add_view(EventControlPanel(event, allow_settlement=event.allow_settlement), message_id=event.message_ids[0])
        if event.template_message_id:
            bot.add_view(SaveTemplateView(event), message_id=event.template_message_id)


_saved_state_restored = False


@bot.event
async def on_ready() -> None:
    global _bot_online_notified, _saved_state_restored
    if not _saved_state_restored:
        await restore_saved_events()
        restore_history_panels()
        _saved_state_restored = True
        asyncio.create_task(restore_saved_music())
        asyncio.create_task(refresh_saved_event_panels())
    if not expire_timed_objectives.is_running():
        expire_timed_objectives.start()
    if not disconnect_idle_voice.is_running():
        disconnect_idle_voice.start()
    try:
        await bot.change_presence(
            activity=discord.Game(name=f"Mangowy bot • {BOT_VERSION}")
        )
        synced = await bot.tree.sync()
        guild_cleared = 0
        for guild in bot.guilds:
            guild_object = discord.Object(id=guild.id)
            # Usuwa stare kopie serwerowe; zostają wyłącznie komendy globalne.
            bot.tree.clear_commands(guild=guild_object)
            await bot.tree.sync(guild=guild_object)
            guild_cleared += 1
        print(
            f"Zalogowano jako {bot.user}. Zsynchronizowano {len(synced)} komend globalnych "
            f"i wyczyszczono kopie komend na {guild_cleared} serwerach."
        )
        # Wysyłamy tylko przy przejściu offline -> online, nie przy każdym on_ready.
        if not _bot_online_notified:
            await send_status_notice(
                f"✅ Mangowy bot jest w pełni uruchomiony i gotowy. "
                f"Wersja {BOT_VERSION}; zsynchronizowano {len(synced)} komend."
            )
            _bot_online_notified = True
    except discord.HTTPException as exc:
        print(f"Nie udało się ustawić aktywności lub zsynchronizować komend: {exc}")
        await report_error(exc, "startup:on_ready")
    finally:
        while _startup_errors:
            startup_error, source = _startup_errors.pop(0)
            await report_error(startup_error, source)


@bot.event
async def on_disconnect() -> None:
    """Powiadamia raz, gdy wcześniej gotowy bot traci połączenie z Discordem."""
    global _bot_online_notified
    if _bot_online_notified:
        await send_status_notice(
            "🔴 Mangowy bot utracił połączenie z Discordem i może być chwilowo offline. "
            "Wyślę kolejne powiadomienie, gdy ponownie będzie gotowy."
        )
        _bot_online_notified = False


if __name__ == "__main__":
    bot.run(TOKEN)









