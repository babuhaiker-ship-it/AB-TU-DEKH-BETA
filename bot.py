import os
import asyncio
import time
import uuid
import base64
import logging
from datetime import datetime, timedelta, timezone

from hydrogram import Client, filters, StopPropagation
from hydrogram.types import (
    InlineKeyboardMarkup, InlineKeyboardButton, ReplyKeyboardMarkup, KeyboardButton, Message, InputMediaVideo, CallbackQuery, WebAppInfo, User as HyUser, Chat as HyChat
)
from hydrogram.handlers import MessageHandler, CallbackQueryHandler
from hydrogram.errors import UserIsBlocked, ChatInvalid, MessageIdInvalid, MessageNotModified, FloodWait, PeerIdInvalid, RPCError, FileIdInvalid, FileReferenceExpired, ChatAdminRequired
from hydrogram.enums import ChatMemberStatus, ChatType
from pymongo import MongoClient, ASCENDING, DESCENDING, ReturnDocument, UpdateOne # Import UpdateOne for bulk operations
import aiohttp
from aiohttp import ClientTimeout
from collections import defaultdict, deque
import contextvars
from contextvars import ContextVar
import functools
import re
import html
import urllib.parse
from shortzy import Shortzy

# --- Mini App / Web Server Imports ---
import uvicorn
from fastapi import FastAPI, Request, HTTPException, Depends, Response
from fastapi.responses import RedirectResponse, JSONResponse


# --- Logging Setup ---
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)

# --- Configuration ---
class BotConfig:
    # Essential Variables (No Defaults)
    BOT_TOKEN = os.environ.get('BOT_TOKEN')
    API_ID = os.environ.get('API_ID')
    API_HASH = os.environ.get('API_HASH')
    BOT_USERNAME = os.environ.get('BOT_USERNAME')
    MONGO_URI = os.environ.get('MONGO_URI')
    MONGO_DB_NAME = os.environ.get('MONGO_DB_NAME')

    # Configuration Parameters (With Defaults) - These become INITIAL DEFAULTS only
    # Runtime values are now managed by config_manager (DB-backed, live editable)
    BUY_BOT_URL = os.environ.get('BUY_BOT_URL', 'https://t.me/ShareSins_paybot?start')
    OWNER_ID = int(os.environ.get('OWNER_ID', 6612030110))
    TUTORIAL_LINK_2 = os.environ.get('TUTORIAL_LINK_2', 'https://t.me/urlshortenertutorial')
    TOKEN_EXPIRY = int(os.environ.get('TOKEN_EXPIRY', 21600))
    NEW_USER_TOKENS = int(os.environ.get('NEW_USER_TOKENS', 1))
    REFERRAL_BONUS = int(os.environ.get('REFERRAL_BONUS', 1))
    REFRESH_BONUS = int(os.environ.get('REFRESH_BONUS', 1))
    PREMIUM_TRIAL_PRICE_INR = int(os.environ.get('PREMIUM_TRIAL_PRICE_INR', 33))
    PREMIUM_MONTH_PRICE_INR = int(os.environ.get('PREMIUM_MONTH_PRICE_INR', 99))
    FREE_USER_SAVE_LIMIT = int(os.environ.get('FREE_USER_SAVE_LIMIT', 5))
    MENU_EXPIRY_MINUTES = int(os.environ.get('MENU_EXPIRY_MINUTES', 10))
    REFRESH_TOKEN_LINK_EXPIRY_SECONDS = int(os.environ.get('REFRESH_TOKEN_LINK_EXPIRY_SECONDS', 21600))
    NEW_USER_SCROLLS = int(os.environ.get('NEW_USER_SCROLLS', 0))
    DAILY_FREE_SCROLLS = int(os.environ.get('DAILY_FREE_SCROLLS', 0))
    FREE_SCROLL_RESET_HOURS = int(os.environ.get('FREE_SCROLL_RESET_HOURS', 6))
    FREE_BATCH_LIMIT = int(os.environ.get('FREE_BATCH_LIMIT', 0))
    FREE_LIMIT_RESET_HOURS = int(os.environ.get('FREE_LIMIT_RESET_HOURS', 12))
    DAILY_FREE_VIDEOS = int(os.environ.get('DAILY_FREE_VIDEOS', 200))
    FREE_VIDEO_RESET_HOURS = int(os.environ.get('FREE_VIDEO_RESET_HOURS', 24))
    TOKEN_ACCESS_HOURS = float(os.environ.get('TOKEN_ACCESS_HOURS', 6.0))
    VERIFICATION_TOKEN_DURATION_HOURS = float(os.environ.get('VERIFICATION_TOKEN_DURATION_HOURS', 6.0))

    # Upload Configuration Defaults
    UPLOAD_DAILY_MAX = int(os.environ.get('UPLOAD_DAILY_MAX', 100))
    UPLOAD_TEMP_SCROLLS = int(os.environ.get('UPLOAD_TEMP_SCROLLS', 20))
    UPLOAD_TEMP_SCROLLS_EXPIRY_HOURS = int(os.environ.get('UPLOAD_TEMP_SCROLLS_EXPIRY_HOURS', 48))
    UPLOAD_MIN_COUNT = int(os.environ.get('UPLOAD_MIN_COUNT', 1))
    UPLOAD_MAX_PENDING = int(os.environ.get('UPLOAD_MAX_PENDING', 30))

try:
    config = BotConfig()
    # UPDATED: Removed force sub channel checks
    if not all([config.BOT_TOKEN, config.API_ID, config.API_HASH, config.MONGO_URI, config.BOT_USERNAME]):
        raise ValueError("One or more essential configuration variables are not set. Please check all config variables.")

    # Cast essential numeric variables to correct type after checking they exist
    config.API_ID = int(config.API_ID)
except Exception as e:
    raise RuntimeError(f"Failed to load bot configuration: {e}")

import copy
from html.parser import HTMLParser

# Dynamic Config Manager, Message & Gate Registry, and /setmsg & /setconfig Panels
# are defined inline below MongoDB setup in this single-file architecture.

# --- Batch Add Constants ---
BATCH_UPLOAD_LIMIT = 20
BATCH_COOLDOWN_SECONDS = 60

# --- MongoDB Setup ---
client = MongoClient(
    config.MONGO_URI,
    tz_aware=True,
    maxPoolSize=30,
    minPoolSize=2,
    maxIdleTimeMS=45000,
    serverSelectionTimeoutMS=5000
)
db = client[config.MONGO_DB_NAME]
users_collection = db['users']
tokens_collection = db['tokens']
media_collection = db['media']
history_collection = db['history']
categories_collection = db['categories']
settings_collection = db['settings']
refresh_tokens_used_collection = db['refresh_tokens_used']
video_batches_collection = db['video_batches'] # New collection for batch videos
ssrb_verifications_collection = db['ssrb_verifications'] # New collection for cross-bot verification
pending_uploads_collection = db['pending_uploads'] # New collection for user video uploads
# NEW: Collections for dynamic channel IDs
force_sub_channels_collection = db['force_sub_channels']
data_channel_collection = db['data_channel']
shortener_logs_collection = db['shortener_logs'] # New collection for token stats




# Create indexes
users_collection.create_index([("user_id", ASCENDING)], unique=True)
tokens_collection.create_index([("user_id", ASCENDING)], unique=True)
media_collection.create_index([("uuid", ASCENDING)], unique=True)
media_collection.create_index([("category", ASCENDING)])
media_collection.create_index([("file_unique_id", ASCENDING)], unique=True)
media_collection.create_index([("category", ASCENDING), ("sequence_number", ASCENDING)])
history_collection.create_index([("user_id", ASCENDING)], unique=True)
categories_collection.create_index([("name", ASCENDING)], unique=True)
refresh_tokens_used_collection.create_index([("ad_code", ASCENDING)], unique=True) # Renamed to "used url link" conceptually
video_batches_collection.create_index([("batch_id", ASCENDING)], unique=True)
ssrb_verifications_collection.create_index([("user_id", ASCENDING)], unique=True)
pending_uploads_collection.create_index([("upload_id", ASCENDING)], unique=True)
pending_uploads_collection.create_index([("user_id", ASCENDING)])
pending_uploads_collection.create_index([("file_unique_id", ASCENDING)])
pending_uploads_collection.create_index([("status", ASCENDING)])
# NEW: Indexes for new collections
force_sub_channels_collection.create_index([("channel_id", ASCENDING)], unique=True)
# FIX: Removed unique=True for _id index as it's redundant and causes an error
data_channel_collection.create_index([("_id", ASCENDING)])

# Optimization: Indexes for query performance and bottleneck elimination
media_collection.create_index([("media_group_id", ASCENDING)])
media_collection.create_index([("sequence_number", ASCENDING)])
ssrb_verifications_collection.create_index([("is_consumed_by_atdb", ASCENDING)])
shortener_logs_collection.create_index([("ad_code", ASCENDING)])
shortener_logs_collection.create_index([("user_id", ASCENDING)])
tokens_collection.create_index([("expires_at", ASCENDING)])


# --- Session Management with MongoDB ---
def get_session_string():
    """Retrieves the session string from the database."""
    session_doc = settings_collection.find_one({'_id': 'hydrogram_session'})
    return session_doc.get('session_string') if session_doc else None

def set_session_string(session_string):
    """Saves the session string to the database."""
    settings_collection.update_one(
        {'_id': 'hydrogram_session'},
        {'$set': {'session_string': session_string}},
        upsert=True
    )
    logger.info("Hydrogram session string has been saved to the database.")

# --- Hydrogram Client Proxy ---
class BotProxy:
    """
    A proxy for the Hydrogram Client that allows registering handlers
    before the actual Client is initialized within the running event loop.
    """
    def __init__(self):
        self._real_bot = None
        self._pending_handlers = []

    def initialize(self, real_bot):
        self._real_bot = real_bot
        logger.info(f"Initializing BotProxy with real client. Registering {len(self._pending_handlers)} pending handlers.")
        for handler, group in self._pending_handlers:
            self._real_bot.add_handler(handler, group)
        self._pending_handlers.clear()

    def on_message(self, filters=None, group=0):
        def decorator(func):
            if self._real_bot:
                self._real_bot.add_handler(MessageHandler(func, filters), group)
            else:
                self._pending_handlers.append((MessageHandler(func, filters), group))
            return func
        return decorator

    def on_callback_query(self, filters=None, group=0):
        def decorator(func):
            if self._real_bot:
                self._real_bot.add_handler(CallbackQueryHandler(func, filters), group)
            else:
                self._pending_handlers.append((CallbackQueryHandler(func, filters), group))
            return func
        return decorator

    def __getattr__(self, name):
        if name == "is_connected":
            return self._real_bot.is_connected if self._real_bot else False
        if self._real_bot is None:
            raise RuntimeError(f"Bot not initialized yet. Accessing '{name}' before startup.")
        return getattr(self._real_bot, name)

bot = BotProxy()

# --- FastAPI App Initialization with Lifespan ---
from contextlib import asynccontextmanager

@asynccontextmanager
async def lifespan(app: FastAPI):
    # Startup logic
    logger.info("FastAPI lifespan starting up...")
    # Initialize real bot here where we have a running event loop
    real_bot = Client(
        name="spicynyraa_session",
        api_id=config.API_ID,
        api_hash=config.API_HASH,
        bot_token=config.BOT_TOKEN,
        session_string=get_session_string(),
        in_memory=True
    )
    bot.initialize(real_bot)

    # Launch the bot background task
    create_tracked_task(run_bot_background())

    yield

    # Shutdown logic
    logger.info("FastAPI lifespan shutting down...")
    # Shutdown logic to delete all active menus
    for user_id, menu_info in list(active_video_message.items()):
        try:
            if bot.is_connected:
                if menu_info.get('is_pinned'):
                    try:
                        await bot.unpin_chat_message(menu_info['chat_id'], menu_info['message_id'])
                    except Exception:
                        pass
                await bot.delete_messages(menu_info['chat_id'], menu_info['message_id'])
                exp_text, exp_kb = await get_message("video_expired")
                await bot.send_message(
                    menu_info['chat_id'],
                    exp_text,
                    reply_markup=exp_kb
                )
        except Exception as e:
            logger.error(f"Failed to delete active menu for user {user_id} on shutdown: {e}")

    if bot.is_connected:
        await bot.stop()
    logger.info("Hydrogram client stopped.")

app = FastAPI(lifespan=lifespan)
fastapi_app = app # Alias for environments explicitly seeking 'fastapi_app'


# --- GLOBAL SET FOR TRACKING ASYNC TASKS ---
active_tasks = set()

# --- Admin State Management ---
admin_shortener_setup_state = defaultdict(dict)
admin_delete_video_state = defaultdict(bool)
batch_processing_timers = {}
admin_rename_category_state = defaultdict(dict)
admin_batch_link_state = defaultdict(list) # State for /batchvideoadd
owner_add_admin_state = defaultdict(dict) # State for /addadmin
admin_delete_user_state = defaultdict(dict) # State for /deleteuser
batch_add_state = {} # State for /batchadd
# NEW: Admin states for channel management
admin_fsub_state = defaultdict(dict)
admin_data_channel_state = defaultdict(dict)
admin_setmsg_state = defaultdict(dict)
admin_setconfig_state = defaultdict(dict)


def clear_admin_input_states(user_id: int, preserve: str = None) -> list[str]:
    """Clears active multi-step admin text input states, optionally preserving one state name."""
    state_map = [
        ("owner_add_admin", owner_add_admin_state),
        ("delete_user", admin_delete_user_state),
        ("shortener_setup", admin_shortener_setup_state),
        ("rename_category", admin_rename_category_state),
        ("fsub", admin_fsub_state),
        ("data_channel", admin_data_channel_state),
        ("setmsg", admin_setmsg_state),
        ("setconfig", admin_setconfig_state),
    ]
    cleared = []
    for name, state_dict in state_map:
        if name != preserve and user_id in state_dict:
            del state_dict[user_id]
            cleared.append(name)
    return cleared


async def safe_edit_or_send(
    client: Client,
    chat_id: int,
    text: str,
    reply_markup: InlineKeyboardMarkup = None,
    edit_message: Message = None,
):
    """Edits an admin panel message in place (ignoring MessageNotModified) or sends a new one."""
    if edit_message:
        try:
            await edit_message.edit_text(text, reply_markup=reply_markup)
        except MessageNotModified:
            pass
    else:
        await client.send_message(chat_id, text, reply_markup=reply_markup)


# --- Request-Scoped DB Cache (avoids repeat queries per single user tap) ---
_req_db_cache: ContextVar[dict | None] = ContextVar("_req_db_cache", default=None)


def _get_cached_user_doc(user_id: int) -> dict | None:
    cache = _req_db_cache.get()
    key = ("u", user_id)
    if cache is not None and key in cache:
        return cache[key]
    doc = users_collection.find_one({'user_id': user_id})
    if cache is not None:
        cache[key] = doc
    return doc


def _get_cached_tokens_doc(user_id: int) -> dict | None:
    cache = _req_db_cache.get()
    key = ("t", user_id)
    if cache is not None and key in cache:
        return cache[key]
    doc = tokens_collection.find_one({'user_id': user_id}, {'tokens': 1})
    if cache is not None:
        cache[key] = doc
    return doc


def _invalidate_req_user_cache(user_id: int, user: bool = True, tokens: bool = True):
    cache = _req_db_cache.get()
    if cache is None:
        return
    if user:
        cache.pop(("u", user_id), None)
    if tokens:
        cache.pop(("t", user_id), None)


def _with_req_cache(fn):
    """Scopes a per-click in-memory user/token cache so multiple checks reuse 1 DB fetch."""
    @functools.wraps(fn)
    async def wrapper(*args, **kwargs):
        token = _req_db_cache.set({})
        try:
            return await fn(*args, **kwargs)
        finally:
            _req_db_cache.reset(token)
    return wrapper


async def _db_to_thread(fn, *args, **kwargs):
    """Runs blocking PyMongo calls off the asyncio loop while keeping ContextVar request cache."""
    ctx = contextvars.copy_context()
    return await asyncio.to_thread(ctx.run, functools.partial(fn, *args, **kwargs))


# --- Message Tracking and Immediate Deletion ---
active_video_message = {}
_user_unlock_message = {}       # user_id -> last unlock/ad prompt message_id
_user_autodelete_notice = {}    # chat_id -> {'message_id': int, 'count': int}


async def _delete_tracked_unlock_message(client: Client, chat_id: int, user_id: int):
    """Deletes any previously tracked unlock/ad prompt for this user."""
    prev_id = _user_unlock_message.pop(user_id, None)
    if prev_id:
        try:
            await client.delete_messages(chat_id, prev_id)
        except Exception:
            pass


async def _send_tracked_unlock_message(client: Client, chat_id: int, user_id: int, text: str, reply_markup=None):
    """Deletes any previous unlock/ad message for this user before sending the new one."""
    await _delete_tracked_unlock_message(client, chat_id, user_id)
    sent = await client.send_message(chat_id, text, reply_markup=reply_markup, disable_web_page_preview=True)
    if sent:
        _user_unlock_message[user_id] = sent.id
    return sent

# --- User Upload State ---
user_upload_state = defaultdict(dict) # user_id -> {'in_upload_mode': bool, 'session_uploads': int, 'status_message_id': int}
upload_inactivity_timers = {} # user_id -> asyncio.Task
REVIEW_CHAT_ID = None
UPLOAD_CONFIG = {}

# --- Navigation Spam Control & UI Panel Tracking ---
processing_navigation_lock = set()
user_session_history = {}       # user_id -> {'category': str, 'videos': [uuid], 'position': int, 'is_get_video': bool}
_session_last_used = {}         # user_id -> monotonic ts for idle RAM pruning
_user_ui_panels = {}            # user_id -> {slot_name: (chat_id, msg_id)}
_user_cmd_last_ts = {}          # (user_id, cmd_key) -> monotonic ts
_user_cmd_locks = set()         # (user_id, cmd_key) in-flight guard


def _touch_user_session(user_id: int):
    """Records activity timestamp and trims oversized history lists to protect Render RAM."""
    _session_last_used[user_id] = time.monotonic()
    # Update last_active timestamp in user document in DB for true 24h DAU stats
    try:
        users_collection.update_one(
            {'user_id': user_id},
            {'$set': {'last_active': datetime.now(timezone.utc)}},
            upsert=True
        )
    except Exception:
        pass
    sess = user_session_history.get(user_id)
    if sess and isinstance(sess.get('videos'), list) and len(sess['videos']) > 100:
        excess = len(sess['videos']) - 100
        sess['videos'] = sess['videos'][excess:]
        sess['position'] = max(0, sess.get('position', 0) - excess)


async def _delete_ui_panel(client: Client, user_id: int, slot: str):
    """Deletes any active UI panel stored under (user_id, slot)."""
    panels = _user_ui_panels.get(user_id)
    if not panels:
        return
    entry = panels.pop(slot, None)
    if entry:
        old_chat_id, old_msg_id = entry
        try:
            await client.delete_messages(old_chat_id, old_msg_id)
        except Exception:
            pass


def _attach_close_button(reply_markup: InlineKeyboardMarkup | None, slot: str) -> InlineKeyboardMarkup:
    """Appends a clean '❌ Close' button row unless one is already present."""
    close_cb = f"close_ui_panel|{slot}"
    if isinstance(reply_markup, InlineKeyboardMarkup) and reply_markup.inline_keyboard:
        rows = [list(r) for r in reply_markup.inline_keyboard]
        has_close = any(getattr(b, "callback_data", None) == close_cb for r in rows for b in r)
        if not has_close:
            rows.append([InlineKeyboardButton("❌ Close", callback_data=close_cb)])
        return InlineKeyboardMarkup(rows)
    return InlineKeyboardMarkup([[InlineKeyboardButton("❌ Close", callback_data=close_cb)]])


async def _send_ui_panel(
    client: Client,
    chat_id: int,
    user_id: int,
    slot: str,
    text: str,
    reply_markup=None,
    add_close_btn: bool = True,
    disable_web_page_preview: bool = True,
    auto_delete_sec: int = 0,
):
    """Sends a single-slot panel after deleting the old one in that slot (no stacked clutter)."""
    await _delete_ui_panel(client, user_id, slot)
    if add_close_btn and (reply_markup is None or isinstance(reply_markup, InlineKeyboardMarkup)):
        reply_markup = _attach_close_button(reply_markup, slot)
    sent = await client.send_message(
        chat_id, text, reply_markup=reply_markup, disable_web_page_preview=disable_web_page_preview
    )
    if sent:
        _user_ui_panels.setdefault(user_id, {})[slot] = (chat_id, sent.id)
        if auto_delete_sec > 0:
            async def _auto_rm():
                await asyncio.sleep(auto_delete_sec)
                panels = _user_ui_panels.get(user_id)
                if panels and panels.get(slot) == (chat_id, sent.id):
                    panels.pop(slot, None)
                try:
                    await sent.delete()
                except Exception:
                    pass
            create_tracked_task(_auto_rm())
    return sent


async def _check_cmd_cooldown(
    client: Client,
    message: Message,
    slot: str,
    cooldown_sec: float = 2.5,
    delete_trigger: bool = True,
) -> bool:
    """
    Prevents rapid command/button spam: deletes the trigger message and ignores overlapping
    or too-fast duplicate taps without piling up warnings.
    """
    user_id = message.from_user.id
    if delete_trigger:
        try:
            await message.delete()
        except Exception:
            pass

    key = (user_id, slot)
    if key in _user_cmd_locks:
        return False

    now_mono = time.monotonic()
    effective_cd = 0.8 if is_admin(user_id) else cooldown_sec
    last_ts = _user_cmd_last_ts.get(key, 0.0)
    if (now_mono - last_ts) < effective_cd:
        return False

    _user_cmd_last_ts[key] = now_mono
    return True


def _prune_in_memory_state(max_idle_sec: int = 7200, max_entries: int = 2000):
    """Evicts idle session history & transient per-user dicts to keep 512 MB RAM flat."""
    now_mono = time.monotonic()
    stale_sess = [
        uid for uid in list(user_session_history.keys())
        if uid not in active_video_message
        and (now_mono - _session_last_used.get(uid, 0)) > max_idle_sec
    ]
    for uid in stale_sess:
        user_session_history.pop(uid, None)
        _session_last_used.pop(uid, None)

    if len(user_session_history) > max_entries:
        sorted_uids = sorted(
            user_session_history.keys(),
            key=lambda u: _session_last_used.get(u, 0)
        )
        for uid in sorted_uids[:len(sorted_uids) - int(max_entries * 0.75)]:
            if uid not in active_video_message:
                user_session_history.pop(uid, None)
                _session_last_used.pop(uid, None)

    cutoff_cd = now_mono - 300
    for key in [k for k, ts in list(_user_cmd_last_ts.items()) if ts < cutoff_cd]:
        _user_cmd_last_ts.pop(key, None)

    for d in (_user_unlock_message, _user_ui_panels, _user_autodelete_notice, _session_last_used):
        if len(d) > 3000:
            for k in list(d.keys())[:len(d) - 2000]:
                d.pop(k, None)

# --- Dynamic Admin Management ---
BOT_ADMINS = {config.OWNER_ID} # Initialize with Owner ID from config
# NEW: Global variables for dynamically loaded settings
DATA_CHANNEL_ID = None
FORCE_SUB_CHANNELS = [] # List of {'channel_id': int, 'link': str, 'name': str}
SHORTENER_DISABLED = False
TOKEN_BUTTON_DISABLED = False

async def load_admins_from_db():
    """Loads admin list from DB and ensures owner is always included."""
    global BOT_ADMINS
    settings_doc = settings_collection.find_one({'_id': 'bot_settings'})
    db_admins = settings_doc.get('admins', []) if settings_doc else []

    # Cast all loaded admin IDs to int to guarantee type safety for comparison
    valid_admins = set()
    for admin_id in db_admins:
        try:
            valid_admins.add(int(admin_id))
        except (ValueError, TypeError):
            logger.warning(f"Ignored invalid admin ID in database configuration: {admin_id}")

    BOT_ADMINS = valid_admins
    BOT_ADMINS.add(config.OWNER_ID) # Ensure owner is always an admin
    logger.info(f"Loaded admins from DB. Current admins: {BOT_ADMINS}")

async def load_data_channel_id():
    """Loads the data channel ID from the database."""
    global DATA_CHANNEL_ID
    data_doc = data_channel_collection.find_one({'_id': 'data_channel'})
    if data_doc:
        DATA_CHANNEL_ID = data_doc.get('channel_id')
        logger.info(f"Loaded data channel ID: {DATA_CHANNEL_ID}")
    else:
        DATA_CHANNEL_ID = None
        logger.warning("No data channel ID found in DB.")

async def load_force_sub_channels():
    """Loads force subscribe channels from the database."""
    global FORCE_SUB_CHANNELS
    FORCE_SUB_CHANNELS = list(force_sub_channels_collection.find({}))
    _membership_cache.clear()
    logger.info(f"Loaded {len(FORCE_SUB_CHANNELS)} force subscribe channels.")

async def load_upload_config():
    """Loads upload configuration and review chat ID from database."""
    global REVIEW_CHAT_ID, UPLOAD_CONFIG
    defaults = {
        'daily_max': config.UPLOAD_DAILY_MAX,
        'temp_scrolls_amount': config.UPLOAD_TEMP_SCROLLS,
        'temp_scrolls_expiry_hours': config.UPLOAD_TEMP_SCROLLS_EXPIRY_HOURS,
        'min_upload_count': config.UPLOAD_MIN_COUNT,
        'max_pending': config.UPLOAD_MAX_PENDING,
        'auto_give_scrolls': True,
        'reward_tokens_hours': 2.0,
        'session_limit_count': 10,
        'session_limit_minutes': 10,
        'milestones_enabled': False,
        'milestones': {}
    }
    UPLOAD_CONFIG.update(defaults)
    config_doc = settings_collection.find_one({'_id': 'upload_config'})
    if config_doc:
        UPLOAD_CONFIG.update(config_doc.get('settings', {}))
        REVIEW_CHAT_ID = config_doc.get('review_chat_id')
        logger.info(f"Loaded upload config: {UPLOAD_CONFIG}, Review Chat ID: {REVIEW_CHAT_ID}")
    else:
        logger.info("No upload config found in DB, using defaults.")

# ==============================================================================
# --- PHASE 1: DYNAMIC LIVE CONFIG MANAGER (_id: "dynamic_bot_config") ---
# ==============================================================================

DEFAULT_REFERRAL_MILESTONES = {
    "5": {"tokens": 5, "label": "5 Referrals", "enabled": True},
    "10": {"tokens": 10, "label": "10 Referrals", "enabled": True},
    "20": {"tokens": 20, "label": "20 Referrals", "enabled": True},
    "50": {"tokens": 50, "label": "50 Referrals", "enabled": True},
}


def _get_milestone_tokens(tier_data: dict) -> int:
    """Returns token reward count for a referral milestone tier (supports legacy 'days' key)."""
    try:
        return max(1, int(tier_data.get("tokens", tier_data.get("days", 1))))
    except (TypeError, ValueError):
        return 1

CONFIG_GROUPS = [
    ("tokens", "⏱️ Tokens & Access Timing"),
    ("limits", "📜 Free Limits & Scrolls"),
    ("links", "🔗 Links, Pricing & Bots"),
    ("milestones", "🏆 Referral Milestones"),
    ("protection", "🛡️ Protection & Display"),
    ("uploads", "📤 Upload System"),
]

UNLOCK_BUTTON_CHOICES = [
    ("bank", "🔋 Bank Token"),
    ("ad", "🔗 Watch Ad (Shortener)"),
    ("ssrb", "🔐 Human Verify"),
    ("upload", "📤 Upload & Earn"),
    ("vip", "🔴 Red Token (VIP)"),
    ("refer", "🔗 Refer & Earn"),
    ("refresh", "🔄 Refresh Status"),
]
UNLOCK_METHOD_IDS = {"ad", "ssrb", "vip"}
UNLOCK_EXTRA_IDS = {"bank", "upload", "refer", "refresh"}
UNLOCK_BUTTON_PRESETS = {
    "free_all": ("🆓 Free (No Token Needed)", []),
    "all": ("♻️ All Buttons", ["bank", "ad", "ssrb", "upload", "vip", "refer", "refresh"]),
    "shortener_only": ("🔗 Shortener Only", ["ad", "refresh"]),
    "ssrb_only": ("🔐 Human Verify Only", ["ssrb", "refresh"]),
    "vip_only": ("🔴 Red Token Only", ["vip"]),
    "upload_only": ("📤 Upload Only", ["upload", "refresh"]),
}
UNLOCK_SCREEN_KEYS = {
    "access_limit_reached",
    "token_earning_shortener_off",
    "token_earning_pending",
    "token_earning_info",
    "vip_upsell_message",
    "category_locked_vip",
}
_UNLOCK_BTN_ID_ALIAS = {"buy_vip": "vip", "upgrade": "vip"}

# Each entry: key -> metadata + initial default
CONFIG_SCHEMA = {
    # Group 1: Tokens & Access Timing
    "TOKEN_EXPIRY": {"group": "tokens", "type": "int", "min": 60, "default": config.TOKEN_EXPIRY, "label": "Token Expiry (sec)", "desc": "Duration of one standard token in seconds."},
    "TOKEN_ACCESS_HOURS": {"group": "tokens", "type": "float", "min": 0.1, "default": config.TOKEN_ACCESS_HOURS, "label": "Ad Unlock Hours", "desc": "Display hours shown on the ad-unlock button & text."},
    "VERIFICATION_TOKEN_DURATION_HOURS": {"group": "tokens", "type": "float", "min": 0.1, "default": config.VERIFICATION_TOKEN_DURATION_HOURS, "label": "SSRB Verify Hours", "desc": "Hours granted when human verification completes."},
    "NEW_USER_TOKEN_DAYS": {"group": "tokens", "type": "int", "min": 0, "default": 2, "label": "New User Token (days)", "desc": "Free active token days granted on first /start (set 0 so new users start with 0 tokens)."},
    "REFERRAL_BONUS": {"group": "tokens", "type": "int", "min": 0, "default": config.REFERRAL_BONUS, "label": "Referral Bonus Tokens", "desc": "Number of tokens granted per referral."},
    "REFRESH_BONUS": {"group": "tokens", "type": "int", "min": 1, "default": config.REFRESH_BONUS, "label": "Shortener Bonus Tokens", "desc": "Number of tokens granted on URL shortener completion."},
    "REFRESH_TOKEN_LINK_EXPIRY_SECONDS": {"group": "tokens", "type": "int", "min": 60, "default": config.REFRESH_TOKEN_LINK_EXPIRY_SECONDS, "label": "Refresh Link Expiry (sec)", "desc": "TTL for generated token refresh links."},
    "MENU_EXPIRY_MINUTES": {"group": "tokens", "type": "int", "min": 1, "default": config.MENU_EXPIRY_MINUTES, "label": "Menu Expiry (min)", "desc": "Minutes before an idle video menu auto-expires."},
    "DOWNLOAD_AUTO_DELETE_SECONDS": {"group": "tokens", "type": "int", "min": 10, "default": 600, "label": "Download Delete (sec)", "desc": "Seconds before a temporary downloaded video is deleted."},

    # Group 2: Free Limits & Scrolls
    "DAILY_FREE_VIDEOS": {"group": "limits", "type": "int", "min": 0, "default": config.DAILY_FREE_VIDEOS, "label": "Daily Free Videos", "desc": "Free videos allowed per reset window."},
    "FREE_VIDEO_RESET_HOURS": {"group": "limits", "type": "int", "min": 1, "default": config.FREE_VIDEO_RESET_HOURS, "label": "Free Video Reset (hrs)", "desc": "Hours until daily free video quota resets."},
    "NEW_USER_SCROLLS": {"group": "limits", "type": "int", "min": 0, "default": config.NEW_USER_SCROLLS, "label": "New User Scrolls", "desc": "Initial free scrolls counter for new users."},
    "DAILY_FREE_SCROLLS": {"group": "limits", "type": "int", "min": 0, "default": config.DAILY_FREE_SCROLLS, "label": "Daily Free Scrolls", "desc": "Daily free scroll allowance."},
    "FREE_SCROLL_RESET_HOURS": {"group": "limits", "type": "int", "min": 1, "default": config.FREE_SCROLL_RESET_HOURS, "label": "Free Scroll Reset (hrs)", "desc": "Hours until free scroll usage resets."},
    "FREE_BATCH_LIMIT": {"group": "limits", "type": "int", "min": 0, "default": config.FREE_BATCH_LIMIT, "label": "Free Batch Limit", "desc": "Max batch claims per free reset window."},
    "FREE_LIMIT_RESET_HOURS": {"group": "limits", "type": "int", "min": 1, "default": config.FREE_LIMIT_RESET_HOURS, "label": "Batch Limit Reset (hrs)", "desc": "Hours until batch free limit resets."},
    "FREE_USER_SAVE_LIMIT": {"group": "limits", "type": "int", "min": 0, "default": config.FREE_USER_SAVE_LIMIT, "label": "Free Save Limit", "desc": "Max bookmarks for free users before unlock is required."},
    "FREE_DOWNLOADS_PER_WEEK": {"group": "limits", "type": "int", "min": 0, "default": 0, "label": "Free Downloads / Week", "desc": "Weekly free downloads for free users (0 = unlock required)."},
    "FREE_CAT_CHANGES_PER_WEEK": {"group": "limits", "type": "int", "min": 0, "default": 0, "label": "Free Category Changes / Week", "desc": "Weekly free category switches for free users (0 = unlock required)."},
    "GETVIDEO_MIN_ACCESS_LIMIT": {"group": "limits", "type": "int", "min": 0, "default": 2, "label": "GetVideo Min Limit", "desc": "Minimum free access limit passed on Get Video / Watch More."},
    "CATEGORY_MIN_ACCESS_LIMIT": {"group": "limits", "type": "int", "min": 0, "default": 1, "label": "Category Min Limit", "desc": "Minimum free access limit passed on category browsing."},

    # Group 3: Links, Pricing & External Bots
    "BUY_BOT_URL": {"group": "links", "type": "url", "default": config.BUY_BOT_URL, "label": "VIP / Buy Bot URL", "desc": "URL opened by Red Token / Support / VIP buttons."},
    "PAYBOT_USERNAME_LABEL": {"group": "links", "type": "str", "default": "@ShareSins_paybot", "label": "Paybot Display Label", "desc": "Display username shown inside VIP prompts/buttons."},
    "TUTORIAL_LINK_2": {"group": "links", "type": "url", "default": config.TUTORIAL_LINK_2, "label": "Shortener Tutorial URL", "desc": "Tutorial link for URL shortener help."},
    "PRIVACY_POLICY_URL": {"group": "links", "type": "url", "default": "https://t.me/privacy_policy7/6", "label": "Privacy Policy URL", "desc": "URL used on the age-verification screen."},
    "VERIFICATION_BOT_USERNAME": {"group": "links", "type": "str", "default": "savefilesharebot", "label": "SSRB Verify Bot", "desc": "Bot username (without @) for human verification deep links."},
    "PREMIUM_TRIAL_PRICE_INR": {"group": "links", "type": "int", "min": 1, "default": config.PREMIUM_TRIAL_PRICE_INR, "label": "Trial Price (INR)", "desc": "VIP trial price used in {trial_price} placeholders."},
    "PREMIUM_MONTH_PRICE_INR": {"group": "links", "type": "int", "min": 1, "default": config.PREMIUM_MONTH_PRICE_INR, "label": "Monthly Price (INR)", "desc": "VIP monthly price used in {month_price} placeholders."},

    # Group 5: Protection, Rate Limits & Display
    "PROTECT_CONTENT": {"group": "protection", "type": "bool", "default": True, "label": "Protect Video Player", "desc": "Block forwarding/saving on video player messages (downloads remain savable)."},
    "AUTO_DELETE": {"group": "protection", "type": "bool", "default": True, "label": "Auto-Delete Downloads", "desc": "Automatically delete temporary downloaded videos after the Download Delete timer."},
    "PIN_ACTIVE_VIDEO": {"group": "protection", "type": "bool", "default": True, "label": "Pin Active Video", "desc": "Pin the latest video player in private chat so users never lose it."},
    "SHORTENER_DISABLED": {"group": "protection", "type": "bool", "default": False, "invert_display": True, "label": "URL Shortener (Watch Ad)", "desc": "Show Watch Ad shortener unlock links (turn OFF to hide ads and use Human Verify)."},
    "TOKEN_BUTTON_DISABLED": {"group": "protection", "type": "bool", "default": False, "invert_display": True, "label": "Show Red Token (VIP) Button", "desc": "Show 'Get Red Token' purchase button on unlock & profile screens."},
    "AGE_VERIFICATION_ENABLED": {"group": "protection", "type": "bool", "default": True, "label": "18+ Age Gate", "desc": "Require 18+ age confirmation when a new user starts the bot."},
    "SSRB_MONITOR_ENABLED": {"group": "protection", "type": "bool", "default": True, "label": "SSRB Background Check", "desc": "Poll SSRB database every 10s for Human Verification tokens (turn OFF when unused)."},
    "MEDIA_VERIFY_ENABLED": {"group": "protection", "type": "bool", "default": False, "label": "Background Media Scan", "desc": "Scan all channel videos every 6h in background (leave OFF to save DB & Telegram calls)."},
    "STRIP_HASHTAGS": {"group": "protection", "type": "bool", "default": True, "label": "Hide Caption Hashtags", "desc": "Remove '#' symbols from custom captions shown below videos."},
    "FAKE_LIKE_MIN": {"group": "protection", "type": "int", "min": 0, "max": 99, "default": 45, "label": "Fake Like Min %", "desc": "Minimum % shown in the player's '❤️ X% liked' display."},
    "FAKE_LIKE_MAX": {"group": "protection", "type": "int", "min": 1, "max": 100, "default": 95, "label": "Fake Like Max %", "desc": "Maximum % shown in the player's '❤️ X% liked' display."},
    "RATE_LIMIT_MAX": {"group": "protection", "type": "int", "min": 1, "default": 60, "label": "Rate Limit Max Req", "desc": "Max actions allowed per user inside the rate-limit window."},
    "RATE_LIMIT_WINDOW": {"group": "protection", "type": "int", "min": 5, "default": 120, "label": "Rate Limit Window (sec)", "desc": "Sliding anti-spam window duration in seconds."},
    "BYPASS_LIMIT_SECONDS": {"group": "protection", "type": "int", "min": 0, "default": 0, "label": "Anti-Bypass Timer (sec)", "desc": "Reject shortener completions faster than this many seconds (0 = off)."},
    "BATCH_PROCESSING_DELAY_SECONDS": {"group": "protection", "type": "int", "min": 1, "default": 5, "label": "Batch Add Wait (sec)", "desc": "Idle wait seconds before saving forwarded /batchadd videos."},
}
CONFIG_KEYS_LIST = list(CONFIG_SCHEMA.keys())

_DYNAMIC_CONFIG = {k: v["default"] for k, v in CONFIG_SCHEMA.items()}
_DYNAMIC_CONFIG["REFERRAL_MILESTONES"] = copy.deepcopy(DEFAULT_REFERRAL_MILESTONES)
_DYNAMIC_CONFIG["REFERRAL_MILESTONES_ENABLED"] = True
_DYNAMIC_CONFIG["UNLOCK_BUTTONS"] = list(UNLOCK_BUTTON_PRESETS["all"][1])


def _display_cfg_bool(meta: dict, raw_val: bool) -> bool:
    """Returns the user-facing ON/OFF boolean for a bool config item (handles invert_display)."""
    b = bool(raw_val)
    return (not b) if meta.get("invert_display") else b


def get_enabled_unlock_buttons() -> list[str]:
    raw = _DYNAMIC_CONFIG.get("UNLOCK_BUTTONS")
    if isinstance(raw, list):
        return raw
    return list(UNLOCK_BUTTON_PRESETS["all"][1])


def set_enabled_unlock_buttons(btn_ids: list[str]):
    valid_order = [bid for bid, _ in UNLOCK_BUTTON_CHOICES]
    cleaned = [bid for bid in valid_order if bid in btn_ids]
    set_cfg("UNLOCK_BUTTONS", cleaned)


def _is_unlock_preset_active(p_key: str, enabled: set[str]) -> bool:
    """Checks whether a preset's unlock mode is currently active (ignoring extra earn/utility buttons)."""
    if p_key == "all":
        return enabled == set(UNLOCK_BUTTON_PRESETS["all"][1])
    if p_key == "shortener_only":
        return "ad" in enabled and "ssrb" not in enabled and "vip" not in enabled
    if p_key == "ssrb_only":
        return "ssrb" in enabled and "ad" not in enabled and "vip" not in enabled
    if p_key == "vip_only":
        return "vip" in enabled and "ad" not in enabled and "ssrb" not in enabled
    if p_key == "upload_only":
        return "upload" in enabled and not (enabled & UNLOCK_METHOD_IDS)
    return enabled == set(UNLOCK_BUTTON_PRESETS.get(p_key, ("", []))[1])


def _apply_unlock_preset(p_key: str) -> list[str]:
    """
    Applies an Unlock Buttons preset without unexpectedly wiping custom extra buttons
    (bank/upload/refer/refresh) that the admin explicitly enabled.
    """
    cur = get_enabled_unlock_buttons()
    cur_set = set(cur)
    all_set = set(UNLOCK_BUTTON_PRESETS["all"][1])

    if p_key == "all":
        new_ids = list(UNLOCK_BUTTON_PRESETS["all"][1])
    elif p_key == "none":
        new_ids = []
    elif p_key in UNLOCK_BUTTON_PRESETS:
        _, preset_ids = UNLOCK_BUTTON_PRESETS[p_key]
        # Preserve extra earn/utility buttons if the user had already customized away from "All"
        if cur_set and cur_set != all_set:
            preserved_extras = [b for b in cur if b in UNLOCK_EXTRA_IDS and b not in preset_ids]
            new_ids = list(preset_ids) + preserved_extras
        else:
            new_ids = list(preset_ids)
    else:
        new_ids = cur

    set_enabled_unlock_buttons(new_ids)
    return get_enabled_unlock_buttons()


def get_unlock_buttons_summary() -> str:
    cur = get_enabled_unlock_buttons()
    cur_set = set(cur)
    for _, (label, preset_ids) in UNLOCK_BUTTON_PRESETS.items():
        if cur_set == set(preset_ids):
            return label
    if not cur_set:
        return "🚫 None"
    short_names = {
        "bank": "🔋 Bank",
        "ad": "🔗 Ad",
        "ssrb": "🔐 Verify",
        "upload": "📤 Upload",
        "vip": "🔴 VIP",
        "refer": "🔗 Refer",
        "refresh": "🔄 Refresh",
    }
    return " + ".join(short_names.get(b, b) for b in cur)


def get_cfg(key: str, default=None):
    if key in _DYNAMIC_CONFIG:
        return _DYNAMIC_CONFIG[key]
    if key in CONFIG_SCHEMA:
        return CONFIG_SCHEMA[key]["default"]
    return getattr(config, key, default)


def get_cfg_int(key: str, default: int = 0) -> int:
    try:
        return int(get_cfg(key, default))
    except (TypeError, ValueError):
        return default


def get_cfg_float(key: str, default: float = 0.0) -> float:
    try:
        return float(get_cfg(key, default))
    except (TypeError, ValueError):
        return default


def get_cfg_bool(key: str, default: bool = False) -> bool:
    val = get_cfg(key, default)
    if isinstance(val, bool):
        return val
    if isinstance(val, str):
        return val.strip().lower() in ("1", "true", "yes", "on", "enabled")
    return bool(val)


def get_cfg_str(key: str, default: str = "") -> str:
    val = get_cfg(key, default)
    return default if val is None else str(val)


def get_bot_username_clean() -> str:
    uname = get_cfg_str("BOT_USERNAME", config.BOT_USERNAME or "")
    return uname[1:] if uname.startswith("@") else uname


def get_referral_milestones() -> dict:
    if not get_cfg_bool("REFERRAL_MILESTONES_ENABLED", True):
        return {}
    raw = _DYNAMIC_CONFIG.get("REFERRAL_MILESTONES")
    if isinstance(raw, dict):
        return raw
    return DEFAULT_REFERRAL_MILESTONES


def get_all_referral_milestones_raw() -> dict:
    raw = _DYNAMIC_CONFIG.get("REFERRAL_MILESTONES")
    if isinstance(raw, dict):
        return raw
    return copy.deepcopy(DEFAULT_REFERRAL_MILESTONES)


def set_referral_milestones(milestones_dict: dict):
    _DYNAMIC_CONFIG["REFERRAL_MILESTONES"] = milestones_dict
    settings_collection.update_one(
        {'_id': 'dynamic_bot_config'},
        {'$set': {'values.REFERRAL_MILESTONES': milestones_dict, 'updated_at': datetime.now(timezone.utc)}},
        upsert=True
    )


def sync_globals():
    """Keeps legacy module-level globals & legacy DB docs aligned with dynamic config."""
    global SHORTENER_DISABLED, TOKEN_BUTTON_DISABLED, RATE_LIMIT_MAX, RATE_LIMIT_WINDOW
    SHORTENER_DISABLED = get_cfg_bool("SHORTENER_DISABLED", False)
    TOKEN_BUTTON_DISABLED = get_cfg_bool("TOKEN_BUTTON_DISABLED", False)
    RATE_LIMIT_MAX = get_cfg_int("RATE_LIMIT_MAX", 60)
    RATE_LIMIT_WINDOW = get_cfg_int("RATE_LIMIT_WINDOW", 120)


def set_cfg(key: str, value):
    """Updates a config key in memory and persists it to MongoDB + legacy mirrors."""
    _DYNAMIC_CONFIG[key] = value
    settings_collection.update_one(
        {'_id': 'dynamic_bot_config'},
        {'$set': {f'values.{key}': value, 'updated_at': datetime.now(timezone.utc)}},
        upsert=True
    )
    # Mirror legacy DB settings so older helpers and /setconfig never drift
    if key == "SHORTENER_DISABLED":
        settings_collection.update_one({'_id': 'bot_settings'}, {'$set': {'shortener_disabled': bool(value)}}, upsert=True)
    elif key == "TOKEN_BUTTON_DISABLED":
        settings_collection.update_one({'_id': 'bot_settings'}, {'$set': {'token_button_disabled': bool(value)}}, upsert=True)
    elif key == "BYPASS_LIMIT_SECONDS":
        settings_collection.update_one({'_id': 'bot_settings'}, {'$set': {'bypass_limit_seconds': int(value)}}, upsert=True)
    elif key == "PROTECT_CONTENT":
        settings_collection.update_one({'_id': 'settings'}, {'$set': {'protect_content': bool(value)}}, upsert=True)
    elif key == "AUTO_DELETE":
        settings_collection.update_one({'_id': 'settings'}, {'$set': {'auto_delete': bool(value)}}, upsert=True)
    elif key == "FREE_DOWNLOADS_PER_WEEK" and int(value or 0) <= 0:
        cur_dl_gate = get_gate_policy("on_download_click")
        if cur_dl_gate.get("requirement") in ("free", "free_quota"):
            save_gate_policy("on_download_click", {"requirement": "any_token_or_vip"})
    elif key == "FREE_CAT_CHANGES_PER_WEEK" and int(value or 0) <= 0:
        cur_cat_gate = get_gate_policy("on_category_click")
        if cur_cat_gate.get("requirement") in ("free", "free_quota"):
            save_gate_policy("on_category_click", {"requirement": "any_token_or_vip"})
    sync_globals()


def reset_cfg(key: str):
    if key == "REFERRAL_MILESTONES":
        set_referral_milestones(copy.deepcopy(DEFAULT_REFERRAL_MILESTONES))
        return
    if key == "REFERRAL_MILESTONES_ENABLED":
        set_cfg(key, True)
        return
    if key in CONFIG_SCHEMA:
        set_cfg(key, CONFIG_SCHEMA[key]["default"])


async def initialize_config(client=None):
    """Seeds missing keys into dynamic_bot_config and initializes message/gate registries."""
    doc = settings_collection.find_one({'_id': 'dynamic_bot_config'}) or {}
    stored = doc.get('values', {}) if isinstance(doc.get('values'), dict) else {}

    # Seed from legacy DB docs on very first migration so existing toggles aren't lost
    bot_settings_doc = settings_collection.find_one({'_id': 'bot_settings'}) or {}
    legacy_settings_doc = settings_collection.find_one({'_id': 'settings'}) or {}

    to_seed = {}
    for key, meta in CONFIG_SCHEMA.items():
        if key not in stored:
            val = meta["default"]
            if key == "SHORTENER_DISABLED" and "shortener_disabled" in bot_settings_doc:
                val = bool(bot_settings_doc["shortener_disabled"])
            elif key == "TOKEN_BUTTON_DISABLED" and "token_button_disabled" in bot_settings_doc:
                val = bool(bot_settings_doc["token_button_disabled"])
            elif key == "BYPASS_LIMIT_SECONDS" and "bypass_limit_seconds" in bot_settings_doc:
                val = int(bot_settings_doc["bypass_limit_seconds"] or 0)
            elif key == "PROTECT_CONTENT" and "protect_content" in legacy_settings_doc:
                val = bool(legacy_settings_doc["protect_content"])
            elif key == "AUTO_DELETE" and "auto_delete" in legacy_settings_doc:
                val = bool(legacy_settings_doc["auto_delete"])
            stored[key] = val
            to_seed[f'values.{key}'] = val

    if "REFERRAL_MILESTONES" not in stored:
        stored["REFERRAL_MILESTONES"] = copy.deepcopy(DEFAULT_REFERRAL_MILESTONES)
        to_seed["values.REFERRAL_MILESTONES"] = stored["REFERRAL_MILESTONES"]
    if "REFERRAL_MILESTONES_ENABLED" not in stored:
        stored["REFERRAL_MILESTONES_ENABLED"] = True
        to_seed["values.REFERRAL_MILESTONES_ENABLED"] = True
    if "UNLOCK_BUTTONS" not in stored:
        stored["UNLOCK_BUTTONS"] = list(UNLOCK_BUTTON_PRESETS["all"][1])
        to_seed["values.UNLOCK_BUTTONS"] = stored["UNLOCK_BUTTONS"]

    if to_seed:
        to_seed['updated_at'] = datetime.now(timezone.utc)
        settings_collection.update_one({'_id': 'dynamic_bot_config'}, {'$set': to_seed}, upsert=True)

    _DYNAMIC_CONFIG.update(stored)
    sync_globals()
    initialize_messages_and_gates()
    logger.info(f"Dynamic config initialized ({len(CONFIG_SCHEMA)} keys) and message/gate registries loaded.")


# ==============================================================================
# --- PHASE 2: DYNAMIC MESSAGE & GATE REGISTRY ---
# ==============================================================================

class SafeDict(dict):
    """Prevents KeyError if a customized message references an unknown placeholder."""
    def __missing__(self, key):
        return "{" + str(key) + "}"


def safe_format(template: str, **kwargs) -> str:
    if not template:
        return ""
    try:
        return str(template).format_map(SafeDict(**kwargs))
    except Exception as e:
        logger.warning(f"safe_format fallback due to error: {e}")
        return str(template)


class _TelegramHTMLValidator(HTMLParser):
    """Strict validator for Telegram's supported HTML subset."""
    ALLOWED_TAGS = {
        "b", "strong", "i", "em", "u", "ins", "s", "strike", "del",
        "code", "pre", "a", "tg-spoiler", "blockquote", "tg-emoji"
    }

    def __init__(self):
        super().__init__(convert_charrefs=False)
        self.stack = []
        self.errors = []

    def handle_starttag(self, tag, attrs):
        tag_l = tag.lower()
        if tag_l not in self.ALLOWED_TAGS:
            self.errors.append(f"Unsupported tag <{tag}>")
            return
        if tag_l == "a":
            attr_dict = dict(attrs)
            if not attr_dict.get("href"):
                self.errors.append("<a> tag must include an href=\"...\" attribute")
        self.stack.append(tag_l)

    def handle_startendtag(self, tag, attrs):
        self.errors.append(f"Self-closing tag <{tag}/> is not supported by Telegram HTML")

    def handle_endtag(self, tag):
        tag_l = tag.lower()
        if tag_l not in self.ALLOWED_TAGS:
            self.errors.append(f"Unsupported closing tag </{tag}>")
            return
        if not self.stack:
            self.errors.append(f"Unexpected closing tag </{tag}> with no matching opening tag")
            return
        top = self.stack.pop()
        if top != tag_l:
            self.errors.append(f"Mismatched tag: expected </{top}>, got </{tag}>")

    def validate(self, text: str) -> tuple[bool, str]:
        # Quick sanity check for unclosed '<' like '<b>hello'
        try:
            self.feed(text)
            self.close()
        except Exception as e:
            return False, f"HTML parse error: {e}"
        if self.errors:
            return False, self.errors[0]
        if self.stack:
            return False, f"Unclosed tag(s): {', '.join(f'<{t}>' for t in self.stack)}"
        return True, "OK"


def validate_template_format(template: str, sample_vars: dict = None) -> tuple[bool, str]:
    """Validates that brace placeholders in a template can be formatted without syntax errors."""
    try:
        str(template).format_map(SafeDict(**(sample_vars or {})))
        return True, "OK"
    except Exception as e:
        return False, f"Invalid placeholder syntax: {e}. Escape literal braces as '{{{{' and '}}}}'."


def validate_html_and_length(text: str, max_len: int = 4096, allow_html: bool = True) -> tuple[bool, str]:
    if not text or not text.strip():
        return False, "Message text cannot be empty."
    if len(text) > max_len:
        return False, f"Message is too long ({len(text)}/{max_len} characters)."
    if not allow_html:
        if re.search(r"<[^>]+>", text):
            return False, "Telegram alert popups do not support HTML tags. Use plain text only."
        return True, "OK"
    # Check unmatched angle brackets outside valid entities
    open_brackets = text.count("<")
    close_brackets = text.count(">")
    if open_brackets != close_brackets:
        return False, "Unbalanced '<' and '>' brackets detected. Escape literal '<' as &lt; and '>' as &gt;."
    validator = _TelegramHTMLValidator()
    ok, err = validator.validate(text)
    if not ok:
        return False, err
    return True, "OK"


MESSAGE_CATEGORIES = [
    ("onboarding", "🚀 Onboarding & Verification"),
    ("player", "🎬 Video Player & Navigation"),
    ("gates", "🔒 Gates, Tokens & Monetization"),
    ("profile", "👤 Profile, Downloads & Share"),
    ("uploads", "📤 Referrals & Uploads"),
]

# Each message entry defines: category, title, where_used, max_len, placeholders, sample_vars, default_text, buttons
def _build_unlock_buttons(include_ad: bool = True, ssrb_label: str = "🔐 Human Verify") -> list[dict]:
    """Builds the standard unlock/monetization button list for gate screens."""
    btns = [
        {"id": "bank", "label": "🔋 Activate Token ({banked_count} left)", "type": "special_bank", "value": "activate_bank_token", "row": 0, "enabled": True},
    ]
    if include_ad:
        btns.append({"id": "ad", "label": "🔓 Watch Ad ({token_access_hours}h Access)", "type": "url", "value": "{ad_url}", "row": 1, "enabled": True})
    btns.extend([
        {"id": "ssrb", "label": ssrb_label, "type": "url", "value": "{ssrb_link}", "row": 2, "enabled": True},
        {"id": "upload", "label": "📤 Upload & Earn", "type": "callback", "value": "upload_btn", "row": 2, "enabled": True},
        {"id": "refer", "label": "🔗 Refer & Earn", "type": "callback", "value": "refer_and_earn_inline", "row": 3, "enabled": True},
        {"id": "vip", "label": "🔴 Get Red Token", "type": "url", "value": "{buy_url}", "row": 3, "enabled": True},
        {"id": "refresh", "label": "🔄 Refresh Status", "type": "callback", "value": "reload_pending_content", "row": 4, "enabled": True},
        {"id": "cancel", "label": "❌ Cancel", "type": "callback", "value": "cancel_unlock_prompt", "row": 4, "enabled": True},
    ])
    return btns


MESSAGE_REGISTRY = {
    # --- A. Onboarding & Verification ---
    "age_verification": {
        "category": "onboarding",
        "title": "Age Verification (18+)",
        "where_used": "Sent on /start before age verification is completed.",
        "max_len": 4096,
        "placeholders": ["privacy_policy_url"],
        "sample_vars": {"privacy_policy_url": "https://t.me/privacy_policy7/6"},
        "default_text": (
            "🔞 <b>Age Verification &amp; Content Warning</b>\n\n"
            "This bot contains adult-oriented or mature content intended strictly for users aged <b>18 years or older</b>.\n\n"
            "By continuing, you confirm that you are <b>18+</b> and agree to our Privacy Policy.\n\n"
            "Do you confirm that you are 18 years or older?"
        ),
        "buttons": [
            {"id": "yes", "label": "✅ Yes, I am 18+", "type": "callback", "value": "age_yes", "row": 0, "enabled": True},
            {"id": "no", "label": "❌ No, Exit", "type": "callback", "value": "age_no", "row": 0, "enabled": True},
            {"id": "privacy", "label": "📄 Privacy Policy", "type": "url", "value": "{privacy_policy_url}", "row": 1, "enabled": True},
        ],
    },
    "age_denied": {
        "category": "onboarding",
        "title": "Age Denied Screen",
        "where_used": "Shown when a user taps ❌ No on age verification.",
        "max_len": 4096,
        "placeholders": [],
        "sample_vars": {},
        "default_text": (
            "🚫 <b>Access Denied</b>\n\n"
            "You must be 18 years or older to use this bot.\n\n"
            "<i>If you selected this by mistake, tap the button below to try again.</i>"
        ),
        "buttons": [
            {"id": "retry", "label": "🔄 Try Verification Again", "type": "callback", "value": "age_retry", "row": 0, "enabled": True},
        ],
    },
    "force_subscribe": {
        "category": "onboarding",
        "title": "Force Subscribe Prompt",
        "where_used": "Sent when an existing user hasn't joined required FSub channels.",
        "max_len": 4096,
        "placeholders": ["first_name"],
        "sample_vars": {"first_name": "Alex"},
        "default_text": (
            "⚠️ <b>Access Requirement</b> ⚠️\n\n"
            "To enjoy our exclusive collection, you need to join our updates channels first.\n\n"
            "Please join the channels listed below, then tap the <b>🔄 Try Again</b> button to unlock full access! 🚀"
        ),
        "buttons": [
            {"id": "try_again", "label": "🔄 Try Again", "type": "callback", "value": "check_join_status", "row": 1, "enabled": True},
        ],
    },
    "force_subscribe_new_user": {
        "category": "onboarding",
        "title": "Force Sub (New User)",
        "where_used": "Sent on /start for brand-new users who still need to join FSub channels.",
        "max_len": 4096,
        "placeholders": ["first_name", "fsub_action_note"],
        "sample_vars": {"first_name": "Alex", "fsub_action_note": "To watch the video you requested, you just need to join our updates channels first.\n\nOnce joined, tap the <b>🔄 Try Again</b> button below and I will immediately deliver your video! 🚀"},
        "default_text": (
            "✨ <b>Welcome {first_name} to our Spicy Collection!</b> 🌶️\n\n"
            "{fsub_action_note}"
        ),
        "buttons": [
            {"id": "try_again", "label": "🔄 Try Again", "type": "callback", "value": "check_join_status", "row": 1, "enabled": True},
        ],
    },
    "welcome_new_user": {
        "category": "onboarding",
        "title": "Welcome (New User)",
        "where_used": "Sent on /start for new users with no deep link.",
        "max_len": 4096,
        "placeholders": ["first_name"],
        "sample_vars": {"first_name": "Alex"},
        "default_text": (
            "✨ <b>Welcome {first_name}!</b> 🌶️\n\n"
            "Your account is ready! Tap <b>🎞️ Get Video</b> below to start watching right away."
        ),
        "buttons": [
            {"id": "watch", "label": "🎬 Watch Now", "type": "callback", "value": "get_default_video", "row": 0, "enabled": True},
        ],
    },
    "welcome_returning_user": {
        "category": "onboarding",
        "title": "Welcome (Returning User)",
        "where_used": "Sent on /start for existing users with no deep link.",
        "max_len": 4096,
        "placeholders": ["first_name"],
        "sample_vars": {"first_name": "Alex"},
        "default_text": (
            "👋 <b>Welcome back, {first_name}!</b> 🍿\n\n"
            "Ready for more? Tap <b>🎞️ Get Video</b> or pick an option below!"
        ),
        "buttons": [
            {"id": "watch", "label": "🎬 Get Video", "type": "callback", "value": "get_default_video", "row": 0, "enabled": True},
        ],
    },

    # --- B. Video Player & Navigation ---
    "video_caption_main": {
        "category": "player",
        "title": "Video Caption (Main)",
        "where_used": "Video player caption for Get Video and category browsing.",
        "max_len": 1024,
        "placeholders": ["category", "position", "total", "like_ratio", "custom_caption_block", "free_left_block"],
        "sample_vars": {
            "category": "Trending", "position": 3, "total": 120, "like_ratio": 87,
            "custom_caption_block": "📝 <i>Sample caption</i>\n",
            "free_left_block": "🎟️ <b>Free views left for today:</b> <code>2/2</code> <i>(new set every 24h • resets in 23h 59m)</i>\n",
        },
        "default_text": (
            "🎬 <b>Now Playing: {category} Collection</b>\n"
            "📦 <code>#{position}/{total}</code> • ❤️ <code>{like_ratio}% liked</code>\n"
            "{free_left_block}"
            "{custom_caption_block}"
        ),
        "buttons": [],
    },
    "video_caption_saved": {
        "category": "player",
        "title": "Video Caption (Saved)",
        "where_used": "Video player caption when browsing Saved Videos.",
        "max_len": 1024,
        "placeholders": ["category", "position", "total", "custom_caption_block"],
        "sample_vars": {"category": "Favorites", "position": 1, "total": 5, "custom_caption_block": ""},
        "default_text": (
            "🔖 <b>Saved Videos: {category} Collection</b>\n"
            "📦 <code>#{position}/{total}</code>\n"
            "{custom_caption_block}"
        ),
        "buttons": [],
    },
    "video_caption_batch": {
        "category": "player",
        "title": "Video Caption (Batch)",
        "where_used": "Video player caption for Batch Playlists and Full Collections.",
        "max_len": 1024,
        "placeholders": ["position", "total", "free_left_block", "custom_caption_block"],
        "sample_vars": {
            "position": 2,
            "total": 10,
            "free_left_block": "🎟️ <b>Free views left for today:</b> <code>2/2</code> <i>(new set every 24h • resets in 23h 59m)</i>\n",
            "custom_caption_block": "",
        },
        "default_text": (
            "🎬 <b>Batch Playlist</b>\n"
            "📦 <code>#{position}/{total}</code>\n"
            "{free_left_block}"
            "{custom_caption_block}"
        ),
        "buttons": [],
    },
    "video_caption_shared": {
        "category": "player",
        "title": "Video Caption (Shared)",
        "where_used": "Video player caption when opening a ?start=video_... link.",
        "max_len": 1024,
        "placeholders": ["free_left_block", "custom_caption_block"],
        "sample_vars": {
            "free_left_block": "🎟️ <b>Free views left for today:</b> <code>2/2</code> <i>(new set every 24h • resets in 23h 59m)</i>\n",
            "custom_caption_block": "",
        },
        "default_text": (
            "🔗 <b>Shared Video</b>\n"
            "🍿 <i>Enjoy your watch!</i>\n"
            "{free_left_block}"
            "{custom_caption_block}"
        ),
        "buttons": [],
    },
    "video_expired": {
        "category": "player",
        "title": "Video Expired Notice",
        "where_used": "Sent when MENU_EXPIRY_MINUTES passes or on bot shutdown.",
        "max_len": 4096,
        "placeholders": [],
        "sample_vars": {},
        "default_text": "⏳ Video Expired!\nTap below to get a new video.",
        "buttons": [
            {"id": "get_vid", "label": "Get Video", "type": "callback", "value": "get_default_video", "row": 0, "enabled": True},
        ],
    },
    "post_video_nudge": {
        "category": "player",
        "title": "Post-Deep-Link Nudge",
        "where_used": "Follow-up message sent after delivering a shared/batch/getvideo deep link.",
        "max_len": 4096,
        "placeholders": [],
        "sample_vars": {},
        "default_text": "🍿 <b>Enjoying the video?</b> Tap <b>'🎬 Watch Random Videos'</b> / <b>'👀 Discover More'</b> above, or tap <b>🎞️ Get Video</b> below anytime! 🚀",
        "buttons": [],
    },
    "end_of_list_popup": {
        "category": "player",
        "title": "End of List Popup",
        "where_used": "Alert popup shown when clicking Next on the last video in a menu (plain text only).",
        "max_len": 200,
        "allow_html": False,
        "placeholders": [],
        "sample_vars": {},
        "default_text": "✨ You've watched all the videos from this menu! ✨\n\nTo watch more videos like this, click 'Watch More'.",
        "buttons": [],
    },
    "main_keyboard_labels": {
        "category": "player",
        "title": "Main Keyboard Labels",
        "where_used": "Controls the 3 Reply Keyboard button labels (Get Video / Profile / Saved Videos).",
        "max_len": 4096,
        "placeholders": [],
        "sample_vars": {},
        "default_text": "🎛️ Use the buttons below to browse, check your profile, or open saved videos.",
        "buttons": [
            {"id": "kb_get_video", "label": "🎞️ Get Video", "type": "reply_label", "value": "get_video", "row": 0, "enabled": True},
            {"id": "kb_profile", "label": "👤 Profile", "type": "reply_label", "value": "profile", "row": 1, "enabled": True},
            {"id": "kb_saved", "label": "🔖 Saved Videos", "type": "reply_label", "value": "saved", "row": 1, "enabled": True},
        ],
    },

    # --- C. Gates, Tokens & Monetization ---
    "access_limit_reached": {
        "category": "gates",
        "title": "Daily Limit / Ad Unlock",
        "where_used": "Sent when daily free videos/scrolls run out and shortener is ON.",
        "max_len": 4096,
        "placeholders": ["token_access_hours"],
        "sample_vars": {"token_access_hours": 6},
        "default_text": (
            "🔒 <b>Daily Free Limit Reached!</b>\n\n"
            "Watch 1 quick ad to unlock <b>{token_access_hours} hours</b> of full access, verify as human, upload to earn, or upgrade to Red Token (VIP)! 🚀"
        ),
        "buttons": _build_unlock_buttons(include_ad=True),
    },
    "token_earning_shortener_off": {
        "category": "gates",
        "title": "Unlock Screen (Shortener OFF)",
        "where_used": "Shown in token-earning/limit screens when URL shortener is disabled.",
        "max_len": 4096,
        "placeholders": ["token_access_hours"],
        "sample_vars": {"token_access_hours": 6},
        "default_text": (
            "✨ <b>Almost there! Just one quick step...</b>\n\n"
            "Please verify you're human to instantly unlock the next video and keep watching! ❤️"
        ),
        "buttons": _build_unlock_buttons(include_ad=False, ssrb_label="✅ Verify You're Human"),
    },
    "token_earning_pending": {
        "category": "gates",
        "title": "Pending Content Locked",
        "where_used": "Shown when opening a locked shared video link without access.",
        "max_len": 4096,
        "placeholders": ["token_access_hours"],
        "sample_vars": {"token_access_hours": 6},
        "default_text": (
            "🔒 <b>Access Token Required!</b>\n\n"
            "To continue watching the video you requested, please complete human verification or watch a quick ad.\n\n"
            "👉 Once done, click the <b>🔄 Refresh Status</b> button below to instantly view your video! 🍿"
        ),
        "buttons": _build_unlock_buttons(include_ad=True),
    },
    "token_earning_info": {
        "category": "gates",
        "title": "Token Earning Info Screen",
        "where_used": "Shown when a non-token user hits a token-gated action.",
        "max_len": 4096,
        "placeholders": ["token_access_hours"],
        "sample_vars": {"token_access_hours": 6},
        "default_text": (
            "🔒 <b>Unlock Full Access</b>\n\n"
            "Your free limit is reached or your token has expired.\n\n"
            "⏳ <b>Token Duration:</b> <code>{token_access_hours} hours</code> of access per token.\n\n"
            "👇 <b>Choose any option below to unlock:</b>\n"
            "• Complete a quick link / verification, upload videos, refer friends, or upgrade to Red Token (VIP).\n\n"
            "🍎 <i>iPhone/iOS tip: Open ad links in Safari or Chrome if the in-app browser stalls.</i>"
        ),
        "buttons": _build_unlock_buttons(include_ad=True),
    },
    "vip_upsell_message": {
        "category": "gates",
        "title": "VIP Upsell Screen",
        "where_used": "Shown when a VIP-gated action (e.g. Download) is blocked.",
        "max_len": 4096,
        "placeholders": ["paybot_label", "buy_url", "trial_price", "month_price"],
        "sample_vars": {"paybot_label": "@ShareSins_paybot", "buy_url": "https://t.me/ShareSins_paybot?start", "trial_price": 33, "month_price": 99},
        "default_text": (
            "✨ <b>Unlock Red Token (VIP Access)</b> ✨\n\n"
            "Elevate your viewing experience with full unlimited access and VIP privileges:\n\n"
            "⚡ <b>Direct Video Downloads</b> — Save &amp; forward media without any restrictions.\n"
            "📂 <b>Full Category Access</b> — Browse all exclusive categories freely.\n"
            "🚫 <b>Ad-Free Streaming</b> — Enjoy non-stop viewing without ad verification.\n"
            "🔖 <b>Unlimited Bookmarks</b> — Save your favorite videos forever.\n"
            "🚀 <b>Priority High-Speed Delivery</b> — Faster loading &amp; buffer-free playback.\n\n"
            "🛒 <b>How to Upgrade:</b>\n"
            "Click the button below to purchase your VIP pass directly via <b>{paybot_label}</b>!"
        ),
        "buttons": [
            {"id": "buy_vip", "label": "💎 Purchase Red Token ({paybot_label})", "type": "url", "value": "{buy_url}", "row": 0, "enabled": True},
        ],
    },
    "category_locked_vip": {
        "category": "gates",
        "title": "Category Locked Screen",
        "where_used": "Shown when a user without category permission clicks a specific category.",
        "max_len": 4096,
        "placeholders": ["category", "paybot_label", "buy_url"],
        "sample_vars": {"category": "Trending", "paybot_label": "@ShareSins_paybot", "buy_url": "https://t.me/ShareSins_paybot?start"},
        "default_text": (
            "🔒 <b>Category Locked</b>\n\n"
            "Browsing specific categories requires an active access token.\n\n"
            "Tap <b>🔓 Unlock Access</b> below to see your unlock options, or continue watching free videos from <b>Default (All)</b> anytime! 🍿"
        ),
        "buttons": [
            {"id": "unlock_opt", "label": "🔓 Unlock Access", "type": "callback", "value": "open_unlock_options", "row": 0, "enabled": True},
            {"id": "free", "label": "🍿 Continue Watching Free Videos", "type": "callback", "value": "get_default_video", "row": 1, "enabled": True},
        ],
    },
    "token_refresh_success": {
        "category": "gates",
        "title": "Token Refresh Success",
        "where_used": "Sent when a user completes a shortener token refresh link.",
        "max_len": 4096,
        "placeholders": ["bonus"],
        "sample_vars": {"bonus": 1},
        "default_text": "🎉 <b>Success!</b> You got {bonus} token. It has been added to your bank. Activate it whenever you need access! 🏦",
        "buttons": [],
    },
    "token_bypass_detected": {
        "category": "gates",
        "title": "Shortener Bypass Detected",
        "where_used": "Sent when a user finishes the shortener faster than BYPASS_LIMIT_SECONDS.",
        "max_len": 4096,
        "placeholders": ["new_ad_url"],
        "sample_vars": {"new_ad_url": "https://example.com/ad"},
        "default_text": "⚠️ <b>Bypass detected!</b> Your access link has been blocked.\n\nPlease try again with this new link:",
        "buttons": [
            {"id": "retry_ad", "label": "🔓 Try New Link", "type": "url", "value": "{new_ad_url}", "row": 0, "enabled": True},
        ],
    },
    "ssrb_verification_success": {
        "category": "gates",
        "title": "Human Verify Success",
        "where_used": "Sent when monitor_ssrb_verifications grants an SSRB access token.",
        "max_len": 4096,
        "placeholders": ["hours"],
        "sample_vars": {"hours": 6},
        "default_text": "✅ <b>Verification Successful!</b>\n\nYou now have active access to the bot for <b>{hours} hours</b>. Enjoy your watch! 🍿",
        "buttons": [],
    },

    # --- D. Profile, Downloads, Bookmarks & Sharing ---
    "download_video_caption": {
        "category": "profile",
        "title": "Download Video Caption",
        "where_used": "Caption attached to temporary downloaded videos.",
        "max_len": 1024,
        "placeholders": ["delete_minutes", "delete_seconds"],
        "sample_vars": {"delete_minutes": 10, "delete_seconds": 600},
        "default_text": (
            "⏳ <b>Temporary Download Generated!</b>\n\n"
            "This video will be automatically deleted in <b>{delete_minutes} minutes</b> to protect privacy. "
            "Please save, download, or forward it now! 🚀"
        ),
        "buttons": [],
    },
    "download_autodelete_notice": {
        "category": "profile",
        "title": "Download Deleted Notice",
        "where_used": "Sent after a temporary downloaded video auto-deletes.",
        "max_len": 4096,
        "placeholders": ["delete_minutes"],
        "sample_vars": {"delete_minutes": 10},
        "default_text": "🗑️ <b>The downloaded video has been auto-deleted to protect content privacy.</b>",
        "buttons": [],
    },
    "share_link_message": {
        "category": "profile",
        "title": "Share & Earn Message",
        "where_used": "Sent when a user taps 📤 Share on a video.",
        "max_len": 4096,
        "placeholders": ["referral_bonus", "share_link"],
        "sample_vars": {"referral_bonus": 1, "share_link": "https://t.me/bot?start=video_demo_123"},
        "default_text": (
            "✨ <b>Share &amp; Earn Rewards!</b> 🎁\n\n"
            "Send this unique link to your friends or post it in groups! "
            "When a new user joins, you instantly get <b>{referral_bonus} Bonus Token</b> (banked until you activate it)! 🚀\n\n"
            "🔗 <code>{share_link}</code>"
        ),
        "buttons": [],
    },
    "profile_template": {
        "category": "profile",
        "title": "Profile Dashboard",
        "where_used": "Sent on /profile or 👤 Profile button.",
        "max_len": 4096,
        "placeholders": [
            "user_status", "tokens_count", "banked_tokens", "token_expiry_display",
            "daily_free_display", "total_scrolls", "save_limit_display",
            "referral_count", "next_milestone", "ref_link"
        ],
        "sample_vars": {
            "user_status": "✨ Free User", "tokens_count": 1, "banked_tokens": 0,
            "token_expiry_display": "5h 42m left",
            "daily_free_display": "2 / 2 left",
            "total_scrolls": 10, "save_limit_display": "2 / 5", "referral_count": 3,
            "next_milestone": "<code>3/5</code>",
            "ref_link": "https://t.me/bot?start=ref_123"
        },
        "default_text": (
            "👤 <b>Your Profile</b> — {user_status}\n\n"
            "🪙 <b>Tokens:</b> <code>{tokens_count}</code> active • <code>{banked_tokens}</code> banked\n"
            "⏳ <b>Access Timer:</b> <code>{token_expiry_display}</code>\n"
            "🎟️ <b>Daily Free:</b> <code>{daily_free_display}</code>\n"
            "📜 <b>Scrolls:</b> <code>{total_scrolls}</code>  |  🔖 <b>Saved:</b> <code>{save_limit_display}</code>\n"
            "👥 <b>Referrals:</b> <code>{referral_count}</code>  •  🎯 <b>Next:</b> {next_milestone}\n\n"
            "🔗 <b>Invite Link</b> <i>(tap to copy)</i>:\n"
            "<code>{ref_link}</code>"
        ),
        "buttons": [
            {"id": "bank", "label": "🔋 Activate Token ({banked_count})", "type": "special_bank", "value": "activate_bank_token", "row": 0, "enabled": True},
            {"id": "vip", "label": "🔴 Get Red Token", "type": "url", "value": "{buy_url}", "row": 1, "enabled": True},
            {"id": "upload", "label": "📤 Upload & Earn", "type": "callback", "value": "upload_btn", "row": 1, "enabled": True},
            {"id": "watch", "label": "🎬 Watch Now", "type": "callback", "value": "get_default_video", "row": 2, "enabled": True},
        ],
    },
    "saved_empty": {
        "category": "profile",
        "title": "Saved Library Empty",
        "where_used": "Sent when opening Saved Videos with no bookmarked videos.",
        "max_len": 4096,
        "placeholders": [],
        "sample_vars": {},
        "default_text": (
            "🔖 <b>Your Saved Library is Empty</b>\n\n"
            "You haven't bookmarked any videos yet!\n\n"
            "💡 <b>How to save videos:</b>\n"
            "While watching any video, tap the <b>🔖 Save Video</b> button below the video player. Your saved videos will appear right here!"
        ),
        "buttons": [
            {"id": "watch", "label": "🎬 Watch Videos Now", "type": "callback", "value": "get_default_video", "row": 0, "enabled": True},
        ],
    },
    "help_message": {
        "category": "profile",
        "title": "User /help Message",
        "where_used": "Sent on /help command.",
        "max_len": 4096,
        "placeholders": ["first_name", "buy_url"],
        "sample_vars": {"first_name": "Alex", "buy_url": "https://t.me/ShareSins_paybot?start"},
        "default_text": (
            "👋 <b>Hey {first_name}! Here's how to use the bot:</b> 📚\n\n"
            "• <b>🎞️ Get Video</b>: Browse, watch, and discover spicy content on-demand.\n"
            "• <b>👤 Profile</b>: Check your status, session tokens, scrolls remaining, and referrals.\n"
            "• <b>🔖 Saved Videos</b>: View or manage your personalized bookmark collection.\n\n"
            "💡 <i>Have any issues or questions? Click below to contact our support team. Enjoy! 🌶️</i>"
        ),
        "buttons": [
            {"id": "support", "label": "💬 Support", "type": "url", "value": "{buy_url}", "row": 0, "enabled": True},
        ],
    },

    # --- E. Referrals & Uploads ---
    "referral_bonus_notify": {
        "category": "uploads",
        "title": "Referral Bonus Notify",
        "where_used": "Sent to a referrer when a new user joins via their link.",
        "max_len": 4096,
        "placeholders": ["first_name", "referral_bonus"],
        "sample_vars": {"first_name": "Alex", "referral_bonus": 1},
        "default_text": "🎉 <b>Referral Bonus!</b> Your friend, {first_name}, joined! You've received {referral_bonus} token. 🤩",
        "buttons": [],
    },
    "referral_milestone_notify": {
        "category": "uploads",
        "title": "Referral Milestone Notify",
        "where_used": "Sent to a referrer when reaching a referral milestone tier.",
        "max_len": 4096,
        "placeholders": ["tier_label", "req_count", "tokens"],
        "sample_vars": {"tier_label": "Tier 5", "req_count": 5, "tokens": 5},
        "default_text": (
            "🏆 <b>Referral Milestone Reached!</b> ({tier_label}) 🎉\n\n"
            "Outstanding job! You have reached <b>{req_count} successful referrals</b>.\n\n"
            "🎁 As a reward, <b>{tokens} Bonus Token(s)</b> have been added to your Bank! Activate them anytime from your Profile or Unlock screen! 🔋"
        ),
        "buttons": [],
    },
    "upload_instructions": {
        "category": "uploads",
        "title": "Upload Instructions",
        "where_used": "Sent on /upload or Upload & Earn button.",
        "max_len": 4096,
        "placeholders": ["scrolls_amount"],
        "sample_vars": {"scrolls_amount": 20},
        "default_text": (
            "📤 <b>Contribute &amp; Earn!</b> 🌶️\n\n"
            "Share your videos to earn exclusive access tokens! 🎁\n\n"
            "<b>Steps:</b>\n"
            "1. Tap '📤 Send Video Now' below to pick a category.\n"
            "2. Send your video(s) directly to this chat.\n\n"
            "⚡ <b>Instant Reward:</b> You get <b>{scrolls_amount} scrolls</b> immediately for each upload! ⏳"
        ),
        "buttons": [
            {"id": "start_upl", "label": "📤 Send Video Now", "type": "callback", "value": "upl_start_cat", "row": 0, "enabled": True},
        ],
    },
    "upload_received_status": {
        "category": "uploads",
        "title": "Upload Progress Status",
        "where_used": "Live-updating status message while user submits upload videos.",
        "max_len": 4096,
        "placeholders": ["session_count", "max_session", "category", "scrolls_amount", "reward_line"],
        "sample_vars": {"session_count": 1, "max_session": 10, "category": "Default", "scrolls_amount": 20, "reward_line": "🎁 <b>Instant Reward:</b> <code>+20 Temporary Scrolls added!</code>"},
        "default_text": (
            "📤 <b>Upload Received! ({session_count}/{max_session} in this session)</b>\n\n"
            "🗂️ <b>Category:</b> <code>{category}</code>\n"
            "{reward_line}\n\n"
            "💡 <i>You can keep sending more videos directly here, or simply stop whenever you're done. We will review them shortly!</i>"
        ),
        "buttons": [],
    },
    "upload_approved": {
        "category": "uploads",
        "title": "Upload Approved Notify",
        "where_used": "Sent to the uploader when an admin approves their video.",
        "max_len": 4096,
        "placeholders": ["goal_header", "category", "reward_text", "video_share_link"],
        "sample_vars": {"goal_header": "", "category": "Trending", "reward_text": "Reward: <b>2.0 hours</b> token added!\n", "video_share_link": "https://t.me/bot?start=video_demo_123"},
        "default_text": (
            "{goal_header}"
            "🎉 <b>Good News! Your video has been approved!</b>\n\n"
            "Category: <code>{category}</code>\n"
            "{reward_text}\n"
            "🔗 <b>Your Video Link:</b>\n<code>{video_share_link}</code>\n\n"
            "💡 You can earn more by referring users with this link! 🤝\n\n"
            "Thank you for contributing to the community! ❤️"
        ),
        "buttons": [],
    },
    "upload_rejected": {
        "category": "uploads",
        "title": "Upload Rejected Notify",
        "where_used": "Sent to the uploader when an admin rejects their video.",
        "max_len": 4096,
        "placeholders": ["reason"],
        "sample_vars": {"reason": "Low Quality"},
        "default_text": (
            "❌ <b>Your video contribution was not approved.</b>\n\n"
            "Reason: <code>{reason}</code>\n"
            "Feel free to contribute other high-quality videos! ✨"
        ),
        "buttons": [],
    },
}
MESSAGE_KEYS_LIST = list(MESSAGE_REGISTRY.keys())

GATE_REQUIREMENTS = [
    ("free", "🆓 Anyone (Free)"),
    ("free_quota", "📊 Daily Free / Scrolls"),
    ("any_token_or_vip", "🪙 Any Token or VIP"),
    ("active_token_only", "⚡ Active Token or VIP"),
    ("vip_only", "🔴 VIP Only"),
    ("scroll_cost_n", "📜 Costs N Scrolls"),
]

GATE_ACTIONS = [
    ("vip_upsell", "💎 VIP Upgrade Screen"),
    ("shortener_unlock", "🔗 Ad / Unlock Screen"),
    ("human_verification", "🔐 Human Verify Screen"),
    ("upload_earn", "📤 Upload & Earn Screen"),
    ("category_locked_vip", "🔒 Category Locked Screen"),
    ("custom_message", "📝 Custom Message"),
]

# Default Gate Policies matching original bot behavior, editable live via /setmsg
GATE_POLICIES = {
    "on_download_click": {
        "title": "📥 Download Button Click",
        "desc": "Triggered when a user taps '📥 Download' on a video.",
        "requirement": "any_token_or_vip",
        "action": "shortener_unlock",
        "custom_msg_key": "access_limit_reached",
        "scroll_cost": 2,
        "alert_text": "🔒 Unlock required to download!",
    },
    "on_category_click": {
        "title": "🗂️ Specific Category Click",
        "desc": "Triggered when a user selects any non-default category.",
        "requirement": "any_token_or_vip",
        "action": "shortener_unlock",
        "custom_msg_key": "access_limit_reached",
        "scroll_cost": 1,
        "alert_text": "🔒 Unlock required to switch categories!",
    },
    "on_saved_videos_click": {
        "title": "🔖 Saved Videos Click",
        "desc": "Triggered when a user opens '🔖 Saved Videos'.",
        "requirement": "any_token_or_vip",
        "action": "shortener_unlock",
        "custom_msg_key": "token_earning_info",
        "scroll_cost": 1,
        "alert_text": "🔒 Access Token Required!",
    },
    "on_batch_next_click": {
        "title": "🎬 Batch Playlist Next",
        "desc": "Triggered when opening/browsing a Batch Playlist (uses free scrolls/views or tokens).",
        "requirement": "free_quota",
        "action": "shortener_unlock",
        "custom_msg_key": "token_earning_info",
        "scroll_cost": 1,
        "alert_text": "Human verification required! 🔐",
    },
    "on_daily_limit_hit": {
        "title": "🎞️ Video Browse / Daily Limit",
        "desc": "Triggered on Get Video / Next Video / Watch More when free quota is checked.",
        "requirement": "free_quota",
        "action": "shortener_unlock",
        "custom_msg_key": "access_limit_reached",
        "scroll_cost": 1,
        "alert_text": "Human verification required! 🔐",
    },
    "on_shared_video_click": {
        "title": "🔗 Shared Video Deep Link",
        "desc": "Triggered when opening a ?start=video_... deep link.",
        "requirement": "free_quota",
        "action": "shortener_unlock",
        "custom_msg_key": "token_earning_pending",
        "scroll_cost": 1,
        "alert_text": "🔒 Access Token Required!",
    },
}
GATE_KEYS_LIST = list(GATE_POLICIES.keys())

_DYNAMIC_MESSAGES = {}
_DYNAMIC_GATES = copy.deepcopy(GATE_POLICIES)


def initialize_messages_and_gates():
    """Loads custom message templates and feature gate overrides from MongoDB and seeds missing docs."""
    global _DYNAMIC_MESSAGES, _DYNAMIC_GATES
    now = datetime.now(timezone.utc)

    msg_doc = settings_collection.find_one({'_id': 'dynamic_messages'})
    if not msg_doc or not isinstance(msg_doc.get('messages'), dict):
        _DYNAMIC_MESSAGES = {}
        settings_collection.update_one(
            {'_id': 'dynamic_messages'},
            {'$setOnInsert': {'messages': {}, 'created_at': now}, '$set': {'updated_at': now}},
            upsert=True
        )
    else:
        _DYNAMIC_MESSAGES = msg_doc['messages']

    gate_doc = settings_collection.find_one({'_id': 'feature_gates'})
    stored_gates = gate_doc.get('gates', {}) if (gate_doc and isinstance(gate_doc.get('gates'), dict)) else {}
    _DYNAMIC_GATES = copy.deepcopy(GATE_POLICIES)
    to_seed_gates = {}
    for gk, default_policy in GATE_POLICIES.items():
        if gk in stored_gates and isinstance(stored_gates[gk], dict):
            _DYNAMIC_GATES[gk].update(stored_gates[gk])
            # Upgrade legacy batch gate requirement so batches also use free scrolls/daily views
            if gk == "on_batch_next_click" and _DYNAMIC_GATES[gk].get("requirement") in ("any_token_or_vip", "vip_only"):
                _DYNAMIC_GATES[gk]["requirement"] = "free_quota"
                to_seed_gates[f'gates.{gk}.requirement'] = "free_quota"
        else:
            to_seed_gates[f'gates.{gk}'] = copy.deepcopy(default_policy)

    if not gate_doc or to_seed_gates:
        to_seed_gates['updated_at'] = now
        settings_collection.update_one(
            {'_id': 'feature_gates'},
            {'$set': to_seed_gates, '$setOnInsert': {'created_at': now}},
            upsert=True
        )


def get_msg_entry(key: str) -> dict:
    base = copy.deepcopy(MESSAGE_REGISTRY.get(key, {}))
    base["key"] = key
    override = _DYNAMIC_MESSAGES.get(key)
    if isinstance(override, dict):
        if "text" in override and override["text"] is not None:
            base["text"] = override["text"]
        else:
            base["text"] = base.get("default_text", "")
        if "buttons" in override and isinstance(override["buttons"], list):
            # Merge button overrides by id while preserving registry order/types
            over_map = {b.get("id"): b for b in override["buttons"] if isinstance(b, dict)}
            merged_btns = []
            for btn in base.get("buttons", []):
                bid = btn.get("id")
                if bid in over_map:
                    merged_btn = dict(btn)
                    for field in ("label", "value", "enabled"):
                        if field in over_map[bid]:
                            merged_btn[field] = over_map[bid][field]
                    merged_btns.append(merged_btn)
                else:
                    merged_btns.append(btn)
            base["buttons"] = merged_btns
        base["is_customized"] = bool(override.get("text") is not None or override.get("buttons"))
    else:
        base["text"] = base.get("default_text", "")
        base["is_customized"] = False
    return base


_MAIN_KB_PREVIOUS_LABELS = [
    {"🎞️ Get Video"},
    {"👤 Profile"},
    {"🔖 Saved Videos"},
]


def _record_main_kb_previous_labels():
    labels = get_main_keyboard_labels()
    for i, lbl in enumerate(labels):
        if lbl:
            _MAIN_KB_PREVIOUS_LABELS[i].add(lbl)


def save_msg_override(key: str, text: str = None, buttons: list = None):
    if key == "main_keyboard_labels" and buttons is not None:
        _record_main_kb_previous_labels()
    current = copy.deepcopy(_DYNAMIC_MESSAGES.get(key, {}))
    if text is not None:
        current["text"] = text
    if buttons is not None:
        current["buttons"] = buttons
    _DYNAMIC_MESSAGES[key] = current
    settings_collection.update_one(
        {'_id': 'dynamic_messages'},
        {'$set': {f'messages.{key}': current, 'updated_at': datetime.now(timezone.utc)}},
        upsert=True
    )


def reset_msg_override(key: str):
    if key == "main_keyboard_labels":
        _record_main_kb_previous_labels()
    _DYNAMIC_MESSAGES.pop(key, None)
    settings_collection.update_one(
        {'_id': 'dynamic_messages'},
        {'$unset': {f'messages.{key}': ""}, '$set': {'updated_at': datetime.now(timezone.utc)}},
        upsert=True
    )


def get_gate_policy(gate_key: str) -> dict:
    return copy.deepcopy(_DYNAMIC_GATES.get(gate_key, GATE_POLICIES.get(gate_key, {})))


def save_gate_policy(gate_key: str, updates: dict):
    if gate_key not in _DYNAMIC_GATES:
        return
    _DYNAMIC_GATES[gate_key].update(updates)
    settings_collection.update_one(
        {'_id': 'feature_gates'},
        {'$set': {f'gates.{gate_key}': _DYNAMIC_GATES[gate_key], 'updated_at': datetime.now(timezone.utc)}},
        upsert=True
    )


def reset_gate_policy(gate_key: str):
    if gate_key not in GATE_POLICIES:
        return
    _DYNAMIC_GATES[gate_key] = copy.deepcopy(GATE_POLICIES[gate_key])
    settings_collection.update_one(
        {'_id': 'feature_gates'},
        {'$unset': {f'gates.{gate_key}': ""}, '$set': {'updated_at': datetime.now(timezone.utc)}},
        upsert=True
    )


def get_main_keyboard_labels() -> tuple[str, str, str]:
    entry = get_msg_entry("main_keyboard_labels")
    btns = {b["id"]: b.get("label", "") for b in entry.get("buttons", [])}
    return (
        btns.get("kb_get_video") or "🎞️ Get Video",
        btns.get("kb_profile") or "👤 Profile",
        btns.get("kb_saved") or "🔖 Saved Videos",
    )


def build_buttons_from_entry(entry: dict, **kwargs) -> InlineKeyboardMarkup | None:
    """Builds an InlineKeyboardMarkup from a MESSAGE_REGISTRY entry, respecting enabled flags."""
    rows = defaultdict(list)
    user_id = kwargs.get("user_id")
    entry_key = entry.get("key")
    is_unlock_screen = entry_key in UNLOCK_SCREEN_KEYS
    is_token_prompt_screen = entry_key in (
        "access_limit_reached",
        "token_earning_shortener_off",
        "token_earning_pending",
        "token_earning_info",
    )
    allowed_unlock = set(get_enabled_unlock_buttons()) if is_unlock_screen else None
    unlock_choice_ids = {c for c, _ in UNLOCK_BUTTON_CHOICES}
    unlock_slots: dict[str, list[InlineKeyboardButton]] = {"bank": [], "ad": [], "mid": [], "footer": []}
    has_cancel = False

    for btn in entry.get("buttons", []):
        btype = btn.get("type")
        if btype == "reply_label":
            continue
        raw_bid = btn.get("id")
        canon_bid = _UNLOCK_BTN_ID_ALIAS.get(raw_bid, raw_bid)
        if allowed_unlock is not None and canon_bid in unlock_choice_ids:
            # Global /settings -> Unlock Buttons is authoritative over stale per-screen toggles
            if canon_bid not in allowed_unlock:
                continue
        elif not btn.get("enabled", True):
            continue

        built_btn = None
        if btype == "special_bank":
            if not user_id:
                continue
            banked_count = get_banked_tokens_count(user_id)
            if banked_count <= 0:
                continue
            label = safe_format(btn.get("label", ""), banked_count=banked_count, **kwargs)
            built_btn = InlineKeyboardButton(label, callback_data=btn.get("value", "activate_bank_token"))
        else:
            # Hide VIP button globally when TOKEN_BUTTON_DISABLED is True
            if raw_bid in ("vip", "buy_vip", "upgrade") and get_cfg_bool("TOKEN_BUTTON_DISABLED", False):
                continue
            # Hide Ad Unlock button when SHORTENER_DISABLED is True
            if raw_bid == "ad" and get_cfg_bool("SHORTENER_DISABLED", False):
                continue
            label = safe_format(btn.get("label", ""), **kwargs)
            val = safe_format(btn.get("value", ""), **kwargs)
            if raw_bid == "ad" and not (val.startswith("http://") or val.startswith("https://") or val.startswith("tg://")):
                val = str(kwargs.get("ad_url") or "")
            if btype == "url":
                if not val or not (val.startswith("http://") or val.startswith("https://") or val.startswith("tg://")):
                    continue
                built_btn = InlineKeyboardButton(label, url=val)
            else:
                built_btn = InlineKeyboardButton(label, callback_data=val)

        if canon_bid == "cancel" or getattr(built_btn, "callback_data", None) == "cancel_unlock_prompt":
            has_cancel = True

        if is_token_prompt_screen:
            if canon_bid == "bank":
                unlock_slots["bank"].append(built_btn)
            elif canon_bid == "ad":
                unlock_slots["ad"].append(built_btn)
            elif canon_bid in ("refresh", "cancel"):
                unlock_slots["footer"].append(built_btn)
            else:
                unlock_slots["mid"].append(built_btn)
        else:
            rows[btn.get("row", 0)].append(built_btn)

    if is_token_prompt_screen:
        keyboard = []
        if unlock_slots["bank"]:
            keyboard.append(unlock_slots["bank"])
        if unlock_slots["ad"]:
            keyboard.append(unlock_slots["ad"])
        # Pack secondary earn/verify/VIP methods cleanly 2 per row
        mid = unlock_slots["mid"]
        for i in range(0, len(mid), 2):
            keyboard.append(mid[i:i + 2])
        footer = list(unlock_slots["footer"])
        if not has_cancel:
            footer.append(InlineKeyboardButton("❌ Cancel", callback_data="cancel_unlock_prompt"))
        if footer:
            keyboard.append(footer)
        return InlineKeyboardMarkup(keyboard) if keyboard else None

    if is_unlock_screen and not has_cancel and rows:
        cancel_btn = InlineKeyboardButton("❌ Cancel", callback_data="cancel_unlock_prompt")
        next_row = max(rows.keys()) + 1
        rows[next_row].append(cancel_btn)

    if not rows:
        return None
    keyboard = [rows[r] for r in sorted(rows.keys()) if rows[r]]
    return InlineKeyboardMarkup(keyboard) if keyboard else None


def _is_vip_unlock_enabled() -> bool:
    """Returns True when the 'vip' unlock button is active in /settings -> Unlock Buttons."""
    enabled = set(get_enabled_unlock_buttons())
    return ("vip" in enabled) and (not get_cfg_bool("TOKEN_BUTTON_DISABLED", False))


def _build_dynamic_unlock_text(key: str, token_access_hours: int, gate_reason: str | None = None) -> str | None:
    """Builds unlock screen copy mentioning ONLY the buttons currently enabled in /settings."""
    if key == "category_locked_vip":
        cat_pol = get_gate_policy("on_category_click")
        if cat_pol.get("requirement") == "vip_only" and _is_vip_unlock_enabled():
            return (
                "🔒 <b>Category Locked (VIP Feature)</b>\n\n"
                "Selecting specific categories requires <b>Red Token (VIP)</b>.\n\n"
                "Tap <b>🔓 Unlock Access</b> to upgrade, or watch free videos from <b>Default (All)</b> anytime! 🍿"
            )
        return (
            "🔒 <b>Category Locked</b>\n\n"
            "Browsing specific categories requires an active access token.\n\n"
            "Tap <b>🔓 Unlock Access</b> below to unlock using the options set by the admin, or continue watching free videos from <b>Default (All)</b>! 🍿"
        )
    if key not in ("access_limit_reached", "token_earning_info", "token_earning_pending", "token_earning_shortener_off"):
        return None
    enabled = set(get_enabled_unlock_buttons())
    if get_cfg_bool("SHORTENER_DISABLED", False):
        enabled.discard("ad")
    if get_cfg_bool("TOKEN_BUTTON_DISABLED", False):
        enabled.discard("vip")

    bullets = []
    if "bank" in enabled:
        bullets.append("• <b>🔋 Activate Token</b> — Use a banked token you already saved.")
    if "ad" in enabled:
        bullets.append(f"• <b>🔓 Watch Ad</b> — Unlock <b>{token_access_hours} hours</b> of full access.")
    if "ssrb" in enabled:
        bullets.append("• <b>🔐 Human Verify</b> — Complete quick human verification.")
    if "upload" in enabled:
        bullets.append("• <b>📤 Upload &amp; Earn</b> — Share videos to earn scrolls &amp; tokens.")
    if "refer" in enabled:
        bullets.append("• <b>🔗 Refer &amp; Earn</b> — Invite friends to earn bonus tokens.")
    if "vip" in enabled:
        bullets.append("• <b>🔴 Red Token (VIP)</b> — Upgrade for unlimited ad-free access.")

    options_block = "\n".join(bullets) if bullets else "• Tap an option below to continue."
    refresh_note = "\n\n👉 After completing an option, tap <b>🔄 Refresh Status</b> below." if "refresh" in enabled else ""

    if key == "access_limit_reached":
        header = "🔒 <b>Daily Free Limit Reached!</b>\n\nChoose an option below to unlock access:"
    elif key == "token_earning_pending":
        header = "🔒 <b>Access Token Required!</b>\n\nTo watch the video you requested, complete one of the options below:"
    elif key == "token_earning_shortener_off":
        header = "✨ <b>Almost there! Just one quick step...</b>\n\nChoose an option below to unlock and keep watching:"
    else:
        header = (
            "🔒 <b>Unlock Full Access</b>\n\n"
            f"⏳ <b>Token Duration:</b> <code>{token_access_hours} hours</code> of access per token.\n\n"
            "👇 <b>Available ways to unlock:</b>"
        )
    saved_note = (
        "🔖 <b>Note:</b> Saved videos can only be viewed with an active access token.\n\n"
        if gate_reason == "saved_videos" else ""
    )
    return f"{header}\n\n{saved_note}{options_block}{refresh_note}"


async def get_message(key: str, **kwargs) -> tuple[str, InlineKeyboardMarkup | None]:
    """Renders a dynamic message template and its configured inline buttons safely."""
    entry = get_msg_entry(key)
    # Inject common dynamic config variables automatically
    ctx = dict(kwargs)
    ctx.setdefault("token_access_hours", int(get_cfg_float("TOKEN_ACCESS_HOURS", 6.0)))
    ctx.setdefault("paybot_label", get_cfg_str("PAYBOT_USERNAME_LABEL", "@ShareSins_paybot"))
    ctx.setdefault("buy_url", get_cfg_str("BUY_BOT_URL", config.BUY_BOT_URL))
    ctx.setdefault("privacy_policy_url", get_cfg_str("PRIVACY_POLICY_URL", "https://t.me/privacy_policy7/6"))
    ctx.setdefault("trial_price", get_cfg_int("PREMIUM_TRIAL_PRICE_INR", 33))
    ctx.setdefault("month_price", get_cfg_int("PREMIUM_MONTH_PRICE_INR", 99))
    ctx.setdefault("referral_bonus", get_cfg_int("REFERRAL_BONUS", 1))
    ctx.setdefault("bonus", get_cfg_int("REFRESH_BONUS", 1))
    ctx.setdefault("scrolls_amount", UPLOAD_CONFIG.get("temp_scrolls_amount", 20))
    if "user_id" in ctx and "ssrb_link" not in ctx:
        ssrb_bot = get_cfg_str("VERIFICATION_BOT_USERNAME", "savefilesharebot").lstrip("@")
        ctx["ssrb_link"] = f"https://t.me/{ssrb_bot}?start=verify_for_atdb_{ctx['user_id']}"

    override = _DYNAMIC_MESSAGES.get(key)
    has_custom_text = isinstance(override, dict) and override.get("text") is not None
    if not has_custom_text:
        dyn_unlock = _build_dynamic_unlock_text(
            key, int(ctx["token_access_hours"]), gate_reason=ctx.get("gate_reason")
        )
        raw_text = dyn_unlock if dyn_unlock is not None else entry.get("text", "")
    else:
        raw_text = entry.get("text", "")
        if ctx.get("gate_reason") == "saved_videos" and "saved videos" not in raw_text.lower():
            raw_text = (
                "🔖 <b>Note:</b> Saved videos can only be viewed with an active access token.\n\n"
                + raw_text
            )
    formatted = safe_format(raw_text, **ctx)

    # Validate rendered HTML before returning; fall back to default if broken
    max_len = entry.get("max_len", 4096)
    allow_html = entry.get("allow_html", True)
    ok, _ = validate_html_and_length(formatted, max_len=max_len, allow_html=allow_html)
    if not ok:
        formatted = safe_format(entry.get("default_text", raw_text), **ctx)
        if len(formatted) > max_len:
            formatted = formatted[:max_len - 3] + "..."

    if key in ("force_subscribe", "force_subscribe_new_user"):
        buttons = build_force_subscribe_buttons(entry, **ctx)
    else:
        buttons = build_buttons_from_entry(entry, **ctx)

    return formatted, buttons


def build_force_subscribe_buttons(entry: dict = None, **kwargs) -> InlineKeyboardMarkup | None:
    if not FORCE_SUB_CHANNELS:
        return None
    buttons = []
    for channel_info in FORCE_SUB_CHANNELS:
        buttons.append([InlineKeyboardButton(
            f"📢 Join {channel_info.get('name', 'Updates Channel')}",
            url=channel_info.get('link', 'https://t.me/telegram')
        )])
    try_again_label = "🔄 Try Again"
    try_again_enabled = True
    if entry:
        for b in entry.get("buttons", []):
            if b.get("id") == "try_again":
                try_again_label = safe_format(b.get("label", "🔄 Try Again"), **kwargs)
                try_again_enabled = b.get("enabled", True)
                break
    if try_again_enabled:
        buttons.append([InlineKeyboardButton(try_again_label, callback_data="check_join_status")])
    return InlineKeyboardMarkup(buttons)


def has_active_token_only(user_id: int) -> bool:
    """Checks if user already has an active (non-banked) normal or Red Token without auto-activating."""
    if is_premium_user(user_id):
        return True
    now = datetime.now(timezone.utc)
    doc = _get_cached_tokens_doc(user_id)
    if not doc or 'tokens' not in doc:
        return False
    for token in doc['tokens']:
        exp = token.get('expires_at')
        if isinstance(exp, datetime) and exp.tzinfo is None:
            exp = exp.replace(tzinfo=timezone.utc)
        if token.get('is_activated', True) and exp and exp > now:
            return True
    return False


def get_user_total_scrolls(user_id: int) -> int:
    user = _get_cached_user_doc(user_id)
    if not user:
        return 0
    now = datetime.now(timezone.utc)
    perm = user.get('permanent_scrolls', 0)
    temp = sum(
        s.get('amount', 0) for s in user.get('temp_scrolls', [])
        if s.get('amount', 0) > 0 and (s.get('expires_at') is None or s['expires_at'] > now)
    )
    return perm + temp


def consume_n_scrolls(user_id: int, cost: int) -> bool:
    """Atomically checks & consumes `cost` scrolls (permanent/temp). Returns True if paid."""
    if cost <= 0 or is_premium_user(user_id):
        return True
    if get_user_total_scrolls(user_id) < cost:
        return False
    for _ in range(cost):
        user = users_collection.find_one({'user_id': user_id})
        if not user:
            return False
        now = datetime.now(timezone.utc)
        temp_scrolls = user.get('temp_scrolls', [])
        valid_indices = [
            i for i, s in enumerate(temp_scrolls)
            if (s.get('expires_at') is None or s['expires_at'] > now) and s.get('amount', 0) > 0
        ]
        if valid_indices:
            valid_indices.sort(key=lambda i: temp_scrolls[i].get('expires_at') or datetime.max.replace(tzinfo=timezone.utc))
            idx = valid_indices[0]
            users_collection.update_one({'user_id': user_id}, {'$inc': {f'temp_scrolls.{idx}.amount': -1}})
        elif user.get('permanent_scrolls', 0) > 0:
            users_collection.update_one({'user_id': user_id}, {'$inc': {'permanent_scrolls': -1}})
        else:
            return False
    _invalidate_req_user_cache(user_id, user=True, tokens=False)
    return True


async def dispatch_gate_blocked_action(
    client: Client,
    chat_id: int,
    user_id: int,
    policy: dict,
    callback_query: CallbackQuery = None,
    message_obj: Message = None,
    pending_deep_link: str = None,
    extra_ctx: dict = None,
):
    """Executes the configured blocked screen ('Message Position') for a gate policy."""
    if pending_deep_link:
        users_collection.update_one({'user_id': user_id}, {'$set': {'pending_command': pending_deep_link}})

    alert_text = policy.get("alert_text") or "🔒 Access Required!"
    if callback_query:
        try:
            await callback_query.answer(alert_text[:200], show_alert=True)
        except Exception:
            pass
        # Close the blocked navigation/video menu so only the unlock screen remains active
        if callback_query.message:
            try:
                await callback_query.message.delete()
            except Exception:
                pass
            clear_active_video_message(user_id)

    action = policy.get("action", "shortener_unlock")
    ctx = dict(extra_ctx or {})
    ctx["user_id"] = user_id

    # Respect /settings -> Unlock Buttons if a legacy gate policy points to vip_upsell when VIP is disabled
    if action == "vip_upsell" and not _is_vip_unlock_enabled():
        action = "shortener_unlock"

    if action == "vip_upsell":
        text, kb = await get_message("vip_upsell_message", **ctx)
        await _send_tracked_unlock_message(client, chat_id, user_id, text, reply_markup=kb)
    elif action == "category_locked_vip":
        text, kb = await get_message("category_locked_vip", **ctx)
        await _send_tracked_unlock_message(client, chat_id, user_id, text, reply_markup=kb)
    elif action == "human_verification":
        ssrb_bot = get_cfg_str("VERIFICATION_BOT_USERNAME", "savefilesharebot").lstrip("@")
        ssrb_link = f"https://t.me/{ssrb_bot}?start=verify_for_atdb_{user_id}"
        text, kb = await get_message("token_earning_shortener_off", ssrb_link=ssrb_link, **ctx)
        await _send_tracked_unlock_message(client, chat_id, user_id, text, reply_markup=kb)
    elif action == "upload_earn":
        text, kb = await get_message("upload_instructions", **ctx)
        await _send_tracked_unlock_message(client, chat_id, user_id, text, reply_markup=kb)
    elif action == "custom_message":
        custom_key = policy.get("custom_msg_key") or "vip_upsell_message"
        if custom_key in ("access_limit_reached", "token_earning_pending", "token_earning_info", "token_earning_shortener_off", "token_bypass_detected"):
            ad_url = await _create_shortener_ad_url(user_id)
            ctx["ad_url"] = ad_url
            ctx["new_ad_url"] = ad_url
        text, kb = await get_message(custom_key, **ctx)
        await _send_tracked_unlock_message(client, chat_id, user_id, text, reply_markup=kb)
    else:  # shortener_unlock (default)
        if message_obj is not None:
            await send_token_earning_options(client, message_obj, is_pending_content=bool(pending_deep_link), extra_ctx=ctx)
        else:
            await send_access_limit_reached_message(client, chat_id, is_pending_content=bool(pending_deep_link), extra_ctx=ctx)


VIDEO_WATCH_GATES = {"on_batch_next_click", "on_shared_video_click", "on_daily_limit_hit"}


def _evaluate_gate_policy(
    gate_key: str,
    user_id: int,
    free_limit: int = None,
    current_video_uuid: str = None,
) -> tuple[bool, dict]:
    """Evaluates a Feature Gate policy without triggering blocked side-effects."""
    policy = get_gate_policy(gate_key)
    # If the user selected the "Free (No Token Needed)" unlock preset, override all gates to 'free'!
    cur_buttons = get_enabled_unlock_buttons()
    if not cur_buttons:
        return True, policy

    req = policy.get("requirement", "free")
    # Ensure both normal tokens and Red Tokens (VIP) grant access on gated features
    effective_req = "any_token_or_vip" if req == "vip_only" else req
    # All non-saved video watch menus use available free scrolls/daily views or tokens
    if gate_key in VIDEO_WATCH_GATES and effective_req in ("any_token_or_vip", "vip_only"):
        effective_req = "free_quota"

    passed = False
    if effective_req == "free":
        passed = True
    elif effective_req == "vip_only":
        passed = is_premium_user(user_id)
    elif effective_req == "any_token_or_vip":
        passed = user_can_access_video(user_id)
    elif effective_req == "active_token_only":
        passed = has_active_token_only(user_id)
    elif effective_req == "free_quota":
        passed = has_free_video_access(user_id, limit=free_limit, current_video_uuid=current_video_uuid)
    elif effective_req == "scroll_cost_n":
        cost = max(1, int(policy.get("scroll_cost", 1)))
        passed = user_can_access_video(user_id) or (get_user_total_scrolls(user_id) >= cost)

    return passed, policy


async def check_gate_requirement(
    gate_key: str,
    client: Client,
    user_id: int,
    chat_id: int,
    callback_query: CallbackQuery = None,
    message_obj: Message = None,
    free_limit: int = None,
    current_video_uuid: str = None,
    pending_deep_link: str = None,
    extra_ctx: dict = None,
) -> bool:
    """
    Evaluates a Feature Gate policy. Returns True if user passes; otherwise runs the
    configured blocked action ('Message Position') and returns False.
    """
    passed, policy = await _db_to_thread(
        _evaluate_gate_policy,
        gate_key, user_id, free_limit=free_limit, current_video_uuid=current_video_uuid
    )

    if passed:
        return True

    await dispatch_gate_blocked_action(
        client, chat_id, user_id, policy,
        callback_query=callback_query,
        message_obj=message_obj,
        pending_deep_link=pending_deep_link,
        extra_ctx=extra_ctx,
    )
    return False


def has_weekly_free_quota(user_id: int, field: str, limit: int) -> bool:
    """Checks if a free user still has weekly quota remaining for `field` (resets every 7 days)."""
    if limit <= 0:
        return False
    user = users_collection.find_one({'user_id': user_id}, {field: 1})
    if not user:
        return False
    now = datetime.now(timezone.utc)
    usage = user.get(field)
    reset_at = usage.get('reset_at') if isinstance(usage, dict) else None
    if reset_at and reset_at.tzinfo is None:
        reset_at = reset_at.replace(tzinfo=timezone.utc)
    if not usage or not reset_at or now > reset_at:
        users_collection.update_one(
            {'user_id': user_id},
            {'$set': {f'{field}.count': 0, f'{field}.reset_at': now + timedelta(days=7)}}
        )
        return True
    return usage.get('count', 0) < limit


def consume_weekly_free_quota(user_id: int, field: str):
    """Increments a user's weekly usage counter for `field`, initializing reset_at if missing."""
    now = datetime.now(timezone.utc)
    user = users_collection.find_one({'user_id': user_id}, {field: 1})
    usage = user.get(field) if user else None
    reset_at = usage.get('reset_at') if isinstance(usage, dict) else None
    if reset_at and reset_at.tzinfo is None:
        reset_at = reset_at.replace(tzinfo=timezone.utc)
    if not usage or not reset_at or now > reset_at:
        users_collection.update_one(
            {'user_id': user_id},
            {'$set': {f'{field}.count': 1, f'{field}.reset_at': now + timedelta(days=7)}}
        )
    else:
        users_collection.update_one({'user_id': user_id}, {'$inc': {f'{field}.count': 1}})


def record_gate_consumption(gate_key: str, user_id: int):
    """Consumes quota or N scrolls after a gated action succeeds, preventing double deduction."""
    policy = get_gate_policy(gate_key)
    req = policy.get("requirement", "free")
    if req == "scroll_cost_n":
        cost = max(1, int(policy.get("scroll_cost", 1)))
        consume_n_scrolls(user_id, cost)
    elif req == "free_quota" or (gate_key in VIDEO_WATCH_GATES and req in ("any_token_or_vip", "vip_only")):
        mark_free_video_used(user_id)

def is_admin(user_id: int) -> bool:
    """Checks if the given user ID belongs to an administrator."""
    return user_id in BOT_ADMINS

def is_owner(user_id: int) -> bool:
    """Checks if the user is the bot owner."""
    return user_id == config.OWNER_ID

# MODIFIED: Custom filter for admin commands to allow dynamic admin list
def admin_filter(_, __, message: Message):
    return bool(message.from_user and is_admin(message.from_user.id))

admin_only = filters.create(admin_filter)

def owner_filter(_, __, message: Message):
    return bool(message.from_user and is_owner(message.from_user.id))

owner_only = filters.create(owner_filter)

def non_command_filter(_, __, message: Message):
    return not bool(message.text and message.text.startswith("/"))

non_command = filters.create(non_command_filter)


def create_tracked_task(coro):
    """
    Creates an asyncio task, adds it to the global active_tasks set,
    and removes it when it finishes (successfully or with an exception).
    """
    task = asyncio.create_task(coro)
    active_tasks.add(task)
    task.add_done_callback(active_tasks.discard)
    logger.debug(f"Task {task.get_name()} created and tracked. Total active tasks: {len(active_tasks)}")
    return task

# --- Force Subscribe Check ---
MEMBERSHIP_CACHE_TTL_SECONDS = 45
_membership_cache = {}  # user_id -> monotonic expiry timestamp (caches True only)


async def check_membership(client: Client, user_id: int) -> bool:
    """
    Checks if the user is a member of ALL force subscribe channels.
    Returns True if a member of all (or admin), False otherwise.
    Caches positive membership briefly to avoid redundant Telegram API calls.
    """
    if is_admin(user_id):
        return True

    if not FORCE_SUB_CHANNELS:
        logger.info("No force subscribe channels configured. Skipping membership check.")
        return True

    now_mono = time.monotonic()
    cached_until = _membership_cache.get(user_id)
    if cached_until and now_mono < cached_until:
        return True

    async def check_channel(channel_id):
        try:
            member = await client.get_chat_member(channel_id, user_id)
            return member.status in [ChatMemberStatus.MEMBER, ChatMemberStatus.ADMINISTRATOR, ChatMemberStatus.OWNER]
        except PeerIdInvalid:
            logger.error(f"Force subscribe channel ID {channel_id} is invalid. Please check config.")
            return True # Allow access if a channel is misconfigured
        except Exception as e:
            logger.error(f"Error checking membership for user {user_id} in channel {channel_id}: {e}", exc_info=True)
            return False

    results = await asyncio.gather(*[check_channel(c['channel_id']) for c in FORCE_SUB_CHANNELS])

    is_member_of_all = all(results)
    if is_member_of_all:
        if len(_membership_cache) > 5000:
            _membership_cache.clear()
        _membership_cache[user_id] = now_mono + MEMBERSHIP_CACHE_TTL_SECONDS
        logger.info(f"User {user_id} is a member of all force sub channels.")
    else:
        _membership_cache.pop(user_id, None)
        logger.info(f"User {user_id} is NOT a member of all force sub channels. Results: {results}")

    return is_member_of_all


async def _ensure_membership_and_rate(
    client: Client,
    user_id: int,
    chat_id: int,
    callback_query: CallbackQuery = None,
    message: Message = None,
    rate_msg: str = "⚠️ Browse too quickly. Wait 1 min. ⏳",
    fsub_alert: str = None,
    check_rate: bool = True,
    notify_premium: bool = True,
) -> bool:
    """Shared handler guard: checks force-sub membership, optional premium expiry notify, and rate limit."""
    if not await check_membership(client, user_id):
        if callback_query and fsub_alert:
            await callback_query.answer(fsub_alert, show_alert=True)
        await send_force_subscribe_message(client, user_id)
        return False

    if notify_premium:
        create_tracked_task(check_premium_status_and_notify(client, user_id))

    if check_rate and await is_rate_limited(user_id):
        if callback_query:
            await callback_query.answer(rate_msg, show_alert=True)
        elif message:
            await message.reply_text(rate_msg)
        logger.warning(f"User {user_id} hit rate limit.")
        return False

    return True


async def _check_active_menu_state(
    client: Client,
    user_id: int,
    callback_query: CallbackQuery,
    check_outdated: bool = True,
    delete_on_outdated: bool = True,
) -> bool:
    """Shared handler guard: rejects expired or outdated inline video menus."""
    chat_id = callback_query.message.chat.id
    msg_id = callback_query.message.id
    current_active = active_video_message.get(user_id)
    if not current_active:
        return True

    if (
        current_active.get('message_id') == msg_id
        and datetime.now(timezone.utc) - current_active.get('timestamp', datetime.min.replace(tzinfo=timezone.utc))
        > timedelta(minutes=get_cfg_int("MENU_EXPIRY_MINUTES", 10))
    ):
        logger.warning(f"User {user_id} clicked expired menu (msg {msg_id}).")
        await callback_query.answer("Menu expired. Tap 'Get Video' for a fresh one! ⏰", show_alert=True)
        await _unpin_message_safe(client, chat_id, msg_id)
        try:
            await client.delete_messages(chat_id, msg_id)
        except MessageIdInvalid:
            pass
        except Exception as e:
            logger.warning(f"Failed to delete expired menu message for user {user_id}: {e}")
        clear_active_video_message(user_id)
        exp_text, exp_kb = await get_message("video_expired")
        await client.send_message(chat_id, exp_text, reply_markup=exp_kb)
        return False

    if check_outdated and current_active.get('message_id') != msg_id:
        logger.warning(
            f"User {user_id} clicked old menu button. Callback Message ID: {msg_id}, Active Menu ID: {current_active.get('message_id')}"
        )
        await callback_query.answer("This menu is outdated. Please use the latest pinned one. 🔄", show_alert=True)
        if delete_on_outdated:
            await _unpin_message_safe(client, chat_id, msg_id)
            try:
                await client.delete_messages(chat_id, msg_id)
            except MessageIdInvalid:
                pass
            except Exception as e:
                logger.warning(f"Failed to delete outdated menu message for user {user_id}: {e}")
        return False

    return True


async def send_force_subscribe_message(client: Client, chat_id: int, custom_text: str = None, custom_buttons: InlineKeyboardMarkup = None):
    """Sends a message prompting the user to join the force subscribe channels."""
    logger.info(f"Sending force subscribe message to user {chat_id}.")

    if not FORCE_SUB_CHANNELS:
        await client.send_message(chat_id, "⚠️ No force subscribe channels are configured. Please contact an admin.")
        return

    entry = get_msg_entry("force_subscribe")
    reply_markup = custom_buttons or build_force_subscribe_buttons(entry)
    if custom_text:
        text_to_send = custom_text
    else:
        text_to_send, _ = await get_message("force_subscribe")

    await client.send_message(
        chat_id,
        text_to_send,
        reply_markup=reply_markup
    )

# --- Utility Functions ---
def str_to_b64(string: str) -> str:
    """Encodes a string to URL-safe base64."""
    return base64.urlsafe_b64encode(string.encode('utf-8')).decode('utf-8')

def b64_to_str(b64: str) -> str:
    """Decodes a URL-safe base64 string."""
    try:
        return base64.urlsafe_b64decode(b64.encode('utf-8')).decode('utf-8')
    except Exception as e:
        logger.error(f"Failed to decode base64 string: {e}")
        return ""

def get_fake_like_ratio(video_uuid: str) -> int:
    """Generates a deterministic base like ratio between FAKE_LIKE_MIN and FAKE_LIKE_MAX based on the video UUID."""
    import random
    min_r = get_cfg_int("FAKE_LIKE_MIN", 45)
    max_r = max(min_r, get_cfg_int("FAKE_LIKE_MAX", 95))
    state = random.getstate()
    random.seed(video_uuid)
    ratio = random.randint(min_r, max_r)
    random.setstate(state)
    return ratio

def get_user_adjusted_fake_ratio(user_id: int, video_uuid: str) -> int:
    """Calculates the fake ratio adjusted dynamically by +1-2% or -1-2% if the user has liked/disliked."""
    import random
    base_ratio = get_fake_like_ratio(video_uuid)

    user_doc = users_collection.find_one({'user_id': user_id})
    user_ratings = user_doc.get('ratings', {}) if user_doc else {}
    user_rating = user_ratings.get(video_uuid)

    state = random.getstate()
    random.seed(video_uuid + str(user_id))
    adjustment = random.randint(1, 2)
    random.setstate(state)

    if user_rating == "like":
        return min(99, base_ratio + adjustment)
    elif user_rating == "dislike":
        return max(40, base_ratio - adjustment)
    return base_ratio

def strip_hashtags(text: str) -> str:
    """Removes hashtag symbols from text when STRIP_HASHTAGS is enabled."""
    if not text:
        return ""
    if not get_cfg_bool("STRIP_HASHTAGS", True):
        return text
    return text.replace('#', '')

def get_forward_info_string(message: Message) -> str or None:
    """Extracts forwarding details from a forwarded message."""
    if not message:
        return None
    if message.forward_from_chat:
        chat_name = message.forward_from_chat.title or message.forward_from_chat.username or str(message.forward_from_chat.id)
        forward_info = f"Channel: {chat_name}"
        if message.forward_from_message_id:
            forward_info += f" (Msg: {message.forward_from_message_id})"
        return forward_info
    elif message.forward_from:
        user_name = message.forward_from.first_name or "User"
        if message.forward_from.username:
            user_name += f" (@{message.forward_from.username})"
        return f"User: {user_name}"
    elif message.forward_sender_name:
        return f"Sender: {message.forward_sender_name}"
    return None

def get_channel_msg_link(channel_id, message_id):
    """Generates a t.me link for a message in a channel, handling private channels."""
    if not channel_id or not message_id:
        return None
    str_id = str(channel_id)
    if str_id.startswith("-100"):
        return f"https://t.me/c/{str_id[4:]}/{message_id}"
    return f"https://t.me/{str_id}/{message_id}"

def get_current_time() -> int:
    """Returns the current UTC timestamp as an integer."""
    return int(datetime.now(timezone.utc).timestamp())

async def get_shortener_config_and_shorten_url(long_url: str) -> str:
    """
    Shortens a given URL using the configured URL shortener service (Shortzy).
    Fetches configuration from the database. If no config or API error, returns original URL.
    """
    logger.info(f"Attempting to shorten URL: {long_url}")
    shortener_config = settings_collection.find_one({'_id': 'shortener_config'})
    logger.info(f"Retrieved shortener_config from DB: {shortener_config}")

    if not shortener_config:
        logger.warning("URL shortener configuration not found in DB. Returning original URL.")
        return long_url

    template_url = shortener_config.get('template_url')
    logger.info(f"Template URL from config: {template_url}")

    if not template_url or '{long_url}' not in template_url:
        logger.warning("Missing or invalid 'template_url' in shortener config (no {long_url} placeholder). Returning original URL.")
        return long_url

    try:
        parsed_url = urllib.parse.urlparse(template_url)
        base_site = parsed_url.netloc

        query_params = urllib.parse.parse_qs(parsed_url.query)
        api_key_list = query_params.get('api')

        if not api_key_list:
            logger.warning("No 'api' key found in the template_url query parameters. Cannot initialize Shortzy. Returning original URL.")
            return long_url

        api_key = api_key_list[0]

        if base_site.startswith("http://"):
            base_site = base_site[len("http://"):]
        elif base_site.startswith("https://"):
            base_site = base_site[len("https://"):]

        base_site = parsed_url.netloc

        shortzy_client = Shortzy(api_key=api_key, base_site=base_site)
        logger.info(f"Initialized Shortzy with base_site: {base_site}, api_key: {'*' * len(api_key)}")

        shortened_url = await shortzy_client.convert(long_url)

        if shortened_url and (shortened_url.startswith("http://") or shortened_url.startswith("https://")):
            logger.info(f"URL shortened successfully (Shortzy) to: {shortened_url}")
            return shortened_url
        else:
            logger.warning(f"Shortzy returned an invalid or non-URL string: {shortened_url}. Returning original URL.")
            return long_url

    except Exception as e:
        logger.error(f"Error using Shortzy to shorten URL {long_url}: {e}", exc_info=True)
        return long_url

# --- Token and Premium Management ---
def add_token(user_id: int, duration_seconds: int = None, is_admin_granted: bool = False, is_activated: bool = False):
    """
    Adds a new token for a user with a specified duration.
    Admin-granted tokens (Premium) are activated immediately.
    Others are banked until manually activated by the user.
    """
    if duration_seconds is None:
        duration_seconds = get_cfg_int("TOKEN_EXPIRY")
    now = datetime.now(timezone.utc)
    # Admin granted tokens or explicitly activated tokens activate immediately.
    should_activate = is_admin_granted or is_activated

    expires_at = now + timedelta(seconds=duration_seconds) if should_activate else None

    token = {
        'token_id': str(uuid.uuid4()),
        'created_at': now,
        'expires_at': expires_at,
        'duration_seconds': duration_seconds,
        'is_admin_granted': is_admin_granted,
        'is_activated': should_activate
    }
    try:
        tokens_collection.update_one(
            {'user_id': user_id},
            {'$push': {'tokens': token}},
            upsert=True
        )
        _invalidate_req_user_cache(user_id, user=False, tokens=True)
        logger.info(f"Token added for user {user_id}. Admin granted: {is_admin_granted}, Activated: {should_activate}")
        return token
    except Exception as e:
        logger.error(f"Error adding token for user {user_id}: {e}", exc_info=True)
        return None

def _evaluate_user_tokens(user_id: int, auto_activate: bool = False) -> tuple[bool, bool]:
    """Single-query token evaluator returning (has_any_active_token, is_premium)."""
    now = datetime.now(timezone.utc)
    doc = _get_cached_tokens_doc(user_id)
    if not doc or 'tokens' not in doc:
        return False, False

    has_active = False
    is_prem = False
    for token in doc['tokens']:
        exp = token.get('expires_at')
        if isinstance(exp, datetime) and exp.tzinfo is None:
            exp = exp.replace(tzinfo=timezone.utc)
        if token.get('is_activated', True) and exp and exp > now:
            has_active = True
            if token.get('is_admin_granted', False):
                is_prem = True
                break
    if has_active:
        return True, is_prem

    if not auto_activate:
        return False, False

    banked_tokens = [t for t in doc['tokens'] if not t.get('is_activated', False)]
    if banked_tokens:
        banked_tokens.sort(key=lambda x: x.get('created_at', datetime.min.replace(tzinfo=timezone.utc)))
        target_token = banked_tokens[0]
        duration = target_token.get('duration_seconds', get_cfg_int("TOKEN_EXPIRY"))
        expires_at = now + timedelta(seconds=duration)
        try:
            result = tokens_collection.update_one(
                {'user_id': user_id, 'tokens.token_id': target_token['token_id']},
                {'$set': {
                    'tokens.$.is_activated': True,
                    'tokens.$.expires_at': expires_at,
                    'tokens.$.activated_at': now
                }}
            )
            if result.modified_count > 0:
                _invalidate_req_user_cache(user_id, user=False, tokens=True)
                logger.info(f"Automatically activated banked token {target_token['token_id']} for user {user_id}.")
                return True, bool(target_token.get('is_admin_granted', False))
        except Exception as e:
            logger.error(f"Error automatically activating banked token for user {user_id}: {e}", exc_info=True)

    return False, False


def is_premium_user(user_id: int) -> bool:
    """Checks if a user is a premium user (has an active admin-granted token)."""
    return _evaluate_user_tokens(user_id, auto_activate=False)[1]


def user_has_token(user_id: int) -> bool:
    """Checks if a user has any valid tokens (admin-granted or not) for general access."""
    return _evaluate_user_tokens(user_id, auto_activate=True)[0]

def get_banked_tokens_count(user_id: int) -> int:
    """Returns the number of unactivated tokens a user has."""
    doc = tokens_collection.find_one({'user_id': user_id})
    if not doc or 'tokens' not in doc:
        return 0
    return sum(1 for t in doc['tokens'] if not t.get('is_activated', False))

async def activate_bank_token(user_id: int) -> tuple[bool, str]:
    """Activates one banked token for the user."""
    doc = tokens_collection.find_one({'user_id': user_id})
    if not doc or 'tokens' not in doc:
        return False, "You don't have any tokens to activate."

    banked_tokens = [t for t in doc['tokens'] if not t.get('is_activated', False)]
    if not banked_tokens:
        return False, "Your token bank is empty."

    # Sort by creation date to activate the oldest one first
    banked_tokens.sort(key=lambda x: x.get('created_at', datetime.min.replace(tzinfo=timezone.utc)))
    target_token = banked_tokens[0]

    now = datetime.now(timezone.utc)
    duration = target_token.get('duration_seconds', get_cfg_int("TOKEN_EXPIRY"))
    expires_at = now + timedelta(seconds=duration)

    try:
        # Atomically update the specific token in the array
        result = tokens_collection.update_one(
            {'user_id': user_id, 'tokens.token_id': target_token['token_id']},
            {'$set': {
                'tokens.$.is_activated': True,
                'tokens.$.expires_at': expires_at,
                'tokens.$.activated_at': now
            }}
        )

        if result.modified_count > 0:
            _invalidate_req_user_cache(user_id, user=False, tokens=True)
            hours = int(duration / 3600)
            return True, f"✅ **Token Activated!**\n\nYou now have **{hours} hours** of full access. Enjoy! 🍿"
        else:
            return False, "Failed to activate token. Please try again."
    except Exception as e:
        logger.error(f"Error activating token for user {user_id}: {e}", exc_info=True)
        return False, "An error occurred during activation."

def user_can_access_video(user_id: int) -> bool:
    """Checks if a user can access video content (is premium or has a token)."""
    return _evaluate_user_tokens(user_id, auto_activate=True)[0]

def has_free_video_access(user_id: int, limit: int = None, current_video_uuid: str = None) -> bool:
    """Checks if a user has daily free video access remaining, including temporary and permanent scrolls."""
    if user_can_access_video(user_id):
        return True

    # Allow interacting with the current video even if limit reached (Liking/Sharing the last allowed preview)
    active_menu = active_video_message.get(user_id)
    if current_video_uuid and active_menu and active_menu.get('video_uuid') == current_video_uuid:
        return True

    user = _get_cached_user_doc(user_id)
    if not user:
        return False

    # Check Permanent Scrolls
    if user.get('permanent_scrolls', 0) > 0:
        return True

    # Check Temporary Scrolls
    now = datetime.now(timezone.utc)
    temp_scrolls = user.get('temp_scrolls', [])
    valid_temp_scrolls = [s for s in temp_scrolls if (s.get('expires_at') is None or s['expires_at'] > now) and s.get('amount', 0) > 0]
    if valid_temp_scrolls:
        return True

    daily_free = get_cfg_int("DAILY_FREE_VIDEOS")
    if limit is None:
        effective_limit = daily_free
    elif limit == 0:
        effective_limit = 0
    else:
        effective_limit = max(limit, daily_free)

    usage = user.get('free_video_usage')
    now = datetime.now(timezone.utc)
    reset_at = usage.get('reset_at') if usage else None
    if reset_at and reset_at.tzinfo is None:
        reset_at = reset_at.replace(tzinfo=timezone.utc)

    if not usage or not reset_at or now > reset_at:
        # Atomically reset usage if expired or missing
        new_reset = now + timedelta(hours=get_cfg_int("FREE_VIDEO_RESET_HOURS", 24))
        res = users_collection.update_one(
            {'user_id': user_id, '$or': [
                {'free_video_usage': {'$exists': False}},
                {'free_video_usage.reset_at': {'$lt': now}}
            ]},
            {'$set': {
                'free_video_usage.count': 0,
                'free_video_usage.reset_at': new_reset
            }}
        )
        if res.modified_count > 0 or not usage:
            _invalidate_req_user_cache(user_id, user=True, tokens=False)
            return True

    return usage.get('count', 0) < effective_limit

def mark_free_video_used(user_id: int):
    """Consumes a scroll (permanent or temporary) or increments daily free usage."""
    if user_can_access_video(user_id):
        return

    user = _get_cached_user_doc(user_id)
    if not user:
        return

    # 1. Try consuming Permanent Scroll
    if user.get('permanent_scrolls', 0) > 0:
        users_collection.update_one({'user_id': user_id}, {'$inc': {'permanent_scrolls': -1}})
        _invalidate_req_user_cache(user_id, user=True, tokens=False)
        logger.info(f"Consumed 1 permanent scroll for user {user_id}.")
        return

    # 2. Try consuming Temporary Scroll
    now = datetime.now(timezone.utc)
    temp_scrolls = user.get('temp_scrolls', [])
    # Find oldest valid temp scroll
    valid_indices = [i for i, s in enumerate(temp_scrolls) if (s.get('expires_at') is None or s['expires_at'] > now) and s.get('amount', 0) > 0]
    if valid_indices:
        # Sort by expiry to use the one expiring soonest, with permanent scrolls used last
        valid_indices.sort(key=lambda i: temp_scrolls[i].get('expires_at') or datetime.max.replace(tzinfo=timezone.utc))
        target_idx = valid_indices[0]

        # Decrement amount
        users_collection.update_one(
            {'user_id': user_id},
            {'$inc': {f'temp_scrolls.{target_idx}.amount': -1}}
        )
        _invalidate_req_user_cache(user_id, user=True, tokens=False)
        logger.info(f"Consumed 1 temporary scroll for user {user_id}.")
        return

    # 3. Fallback to daily free usage
    users_collection.update_one(
        {'user_id': user_id},
        {'$inc': {'free_video_usage.count': 1}}
    )
    _invalidate_req_user_cache(user_id, user=True, tokens=False)


def _format_duration_left(seconds: float) -> str:
    """Formats remaining seconds cleanly into days/hours/minutes."""
    total_mins = max(1, int(seconds // 60))
    days, rem_mins = divmod(total_mins, 1440)
    hours, mins = divmod(rem_mins, 60)
    if days > 0:
        return f"{days}d {hours}h left"
    if hours > 0:
        return f"{hours}h {mins}m left"
    return f"{mins}m left"


def _get_user_access_summary(user_id: int, user_doc: dict | None = None, tokens_doc: dict | None = None) -> dict:
    """Returns active token timer and remaining daily free video quota for UI display."""
    now = datetime.now(timezone.utc)
    tokens_doc = tokens_doc if tokens_doc is not None else _get_cached_tokens_doc(user_id)
    max_expiry = None
    active_count = 0
    banked_count = 0
    is_premium = False
    if tokens_doc and 'tokens' in tokens_doc:
        for t in tokens_doc['tokens']:
            if not t.get('is_activated', False):
                banked_count += 1
            elif t.get('expires_at'):
                exp = t['expires_at']
                if exp.tzinfo is None:
                    exp = exp.replace(tzinfo=timezone.utc)
                if exp > now:
                    active_count += 1
                    if t.get('is_admin_granted', False):
                        is_premium = True
                    if max_expiry is None or exp > max_expiry:
                        max_expiry = exp

    token_expiry_display = _format_duration_left((max_expiry - now).total_seconds()) if max_expiry else "No active token"
    daily_limit = get_cfg_int("DAILY_FREE_VIDEOS")
    reset_hours = get_cfg_int("FREE_VIDEO_RESET_HOURS", 24)
    if user_doc is None:
        user_doc = _get_cached_user_doc(user_id) or {}
    usage = user_doc.get('free_video_usage') or {}
    reset_at = usage.get('reset_at')
    if reset_at and reset_at.tzinfo is None:
        reset_at = reset_at.replace(tzinfo=timezone.utc)
    used_today = 0 if (not reset_at or now > reset_at) else int(usage.get('count', 0))
    daily_left = max(0, daily_limit - used_today)
    if reset_at and now < reset_at:
        reset_in_display = _format_duration_left((reset_at - now).total_seconds()).replace(" left", "")
    else:
        reset_in_display = f"{reset_hours}h"
    perm_scrolls = int(user_doc.get('permanent_scrolls', 0) or 0)
    temp_scrolls_left = sum(
        int(s.get('amount', 0) or 0)
        for s in (user_doc.get('temp_scrolls') or [])
        if int(s.get('amount', 0) or 0) > 0 and (
            s.get('expires_at') is None
            or (s['expires_at'].replace(tzinfo=timezone.utc) if s['expires_at'].tzinfo is None else s['expires_at']) > now
        )
    )
    scrolls_left = perm_scrolls + temp_scrolls_left
    if active_count > 0:
        daily_free_display = "Unlimited (Active Token)"
    elif daily_limit <= 0:
        daily_free_display = "0 / 0 (Unlock required)"
    else:
        daily_free_display = f"{daily_left} / {daily_limit} left"

    return {
        "active_count": active_count,
        "banked_count": banked_count,
        "is_premium": is_premium,
        "token_expiry_display": token_expiry_display,
        "daily_left": daily_left,
        "daily_limit": daily_limit,
        "daily_free_display": daily_free_display,
        "reset_hours": reset_hours,
        "reset_in_display": reset_in_display,
        "scrolls_left": scrolls_left,
    }


async def _send_fresh_default_video(
    client: Client,
    chat_id: int,
    user_id: int,
    replace_msg_id: int = None,
    record_gate: bool = False,
    send_nudge: bool = False,
) -> bool:
    """Deletes any old active menu and sends a fresh pinned Get Video card at the bottom of the chat."""
    await delete_current_active_menu(client, user_id)
    video = await _db_to_thread(get_random_video)
    if not video:
        if replace_msg_id:
            try:
                await client.delete_messages(chat_id, replace_msg_id)
            except Exception:
                pass
        await client.send_message(chat_id, "😔 No videos available at the moment. Please ask an admin to add some! 🛠️")
        return False
    sent_success, sent_or_err = await send_and_replace_message(
        client,
        chat_id,
        message_id_to_edit_or_delete=replace_msg_id,
        new_message_type="video",
        video_data=video,
        reply_markup=video_nav_keyboard(video['uuid'], "default (all)", user_id),
        force_new_message=True,
    )
    if sent_success:
        def _record_default_send():
            if record_gate:
                record_gate_consumption("on_daily_limit_hit", user_id)
            save_history(user_id, video['uuid'], "default (all)")
        await _db_to_thread(_record_default_send)
        user_session_history[user_id] = {'videos': [video['uuid']], 'position': 0, 'is_get_video': True}
        _touch_user_session(user_id)
        if send_nudge:
            await _send_post_video_nudge(client, chat_id, user_id)
        return True
    await client.send_message(chat_id, sent_or_err)
    return False


async def _create_shortener_ad_url(user_id: int) -> str:
    """Generates and logs a shortener unlock URL for `user_id` unless shortener is disabled."""
    if get_cfg_bool("SHORTENER_DISABLED", False):
        return ""
    ad_code = str_to_b64(f"{user_id}:{get_current_time()}")
    shortener_logs_collection.insert_one({'ad_code': ad_code, 'user_id': user_id, 'created_at': datetime.now(timezone.utc)})
    long_url = f"https://t.me/{get_bot_username_clean()}?start=token_{ad_code}"
    shortened = await get_shortener_config_and_shorten_url(long_url)
    return shortened if (shortened and (shortened.startswith("http://") or shortened.startswith("https://"))) else long_url


async def _build_unlock_prompt(
    user_id: int, default_key: str, is_pending_content: bool = False, extra_ctx: dict = None
) -> tuple[str, InlineKeyboardMarkup]:
    """Builds the text and keyboard for unlock/gate screens via dynamic templates."""
    shortener_off = get_cfg_bool("SHORTENER_DISABLED", False)
    ad_url = await _create_shortener_ad_url(user_id) if not shortener_off else ""
    if shortener_off:
        msg_key = "token_earning_shortener_off"
    elif is_pending_content:
        msg_key = "token_earning_pending"
    else:
        msg_key = default_key
    ctx = dict(extra_ctx or {})
    ctx["user_id"] = user_id
    ctx["ad_url"] = ad_url
    text, buttons = await get_message(msg_key, **ctx)
    if not buttons:
        buttons = generate_token_earning_keyboard(ad_url, is_pending_content=is_pending_content, user_id=user_id)
    return text, buttons


# --- Access Limit Management ---
async def send_access_limit_reached_message(
    client: Client, chat_id: int, is_pending_content: bool = False, extra_ctx: dict = None
):
    """Sends a message informing the user they need a token to access content."""
    text, buttons = await _build_unlock_prompt(
        chat_id, "access_limit_reached", is_pending_content=is_pending_content, extra_ctx=extra_ctx
    )
    await _send_tracked_unlock_message(client, chat_id, chat_id, text, reply_markup=buttons)

# --- Premium Status Check and Notification ---
async def check_premium_status_and_notify(client: Client, user_id: int):
    """
    Checks user's premium status and sends a notification if they just lost premium.
    Updates the user's last_premium_check_status in DB.
    """
    user_doc = users_collection.find_one({'user_id': user_id})
    if not user_doc:
        return

    current_premium_status = is_premium_user(user_id)
    last_known_premium_status = user_doc.get('last_premium_check_status', False)

    if last_known_premium_status and not current_premium_status:
        try:
            await client.send_message(user_id, "⚠️ <b>Your Red Token Access Has Expired!</b>💔\n\nYour Red Token has expired. You are no longer a Red Token user. Enjoy regular features or get a new Red Token! 🛒")
            logger.info(f"Notified user {user_id} about Red Token expiry.")
        except (UserIsBlocked, ChatInvalid):
            logger.warning(f"Could not notify user {user_id} about premium expiry; user blocked or chat invalid.")
        except Exception as e:
            logger.error(f"Failed to send premium expiry notification to user {user_id}: {e}")

    if current_premium_status != last_known_premium_status:
        users_collection.update_one(
            {'user_id': user_id},
            {'$set': {'last_premium_check_status': current_premium_status}}
        )
        logger.info(f"Updated last_premium_check_status for user {user_id} to {current_premium_status}.")

# --- Referral System ---
def _apply_referral_reward(new_user_id: int, referrer_id: int, via_label: str = "") -> int | None:
    if referrer_id == new_user_id:
        return None
    if not users_collection.find_one({'user_id': referrer_id}, {'_id': 1}):
        return None
    add_token(referrer_id, get_cfg_int("REFERRAL_BONUS") * get_cfg_int("TOKEN_EXPIRY"), is_admin_granted=False)
    users_collection.update_one({'user_id': referrer_id}, {'$inc': {'referral_count': 1}}, upsert=True)
    users_collection.update_one({'user_id': new_user_id}, {'$set': {'referred_by': referrer_id}}, upsert=True)
    suffix = f" {via_label}" if via_label else ""
    logger.info(f"User {new_user_id} successfully referred by {referrer_id}{suffix}.")
    return referrer_id


def handle_referral(new_user_id: int, ref_code: str) -> int | None:
    """Handles a new user joining via a referral link, rewarding the referrer."""
    if ref_code.startswith('ref_'):
        try:
            return _apply_referral_reward(new_user_id, int(ref_code[4:]))
        except ValueError:
            logger.warning(f"Invalid referrer ID format in ref_code: {ref_code}")
            return None
    elif ref_code.startswith('video_'):
        try:
            parts = ref_code.rsplit('_', 1)
            if len(parts) == 2:
                referrer_id_str = parts[1]
                if referrer_id_str.isdigit() or (referrer_id_str.startswith('-') and referrer_id_str[1:].isdigit()):
                    return _apply_referral_reward(new_user_id, int(referrer_id_str), via_label="via video share")
        except (ValueError, IndexError):
            logger.warning(f"Invalid referrer ID format in video share ref_code: {ref_code}")
    return None

async def check_and_grant_referral_milestones(client: Client, referrer_id: int):
    """
    Checks if the referrer has reached a milestone and grants premium rewards.
    Milestones are now configurable via /setconfig.
    """
    try:
        user_doc = users_collection.find_one({'user_id': referrer_id})
        if not user_doc:
            return

        referral_count = user_doc.get('referral_count', 0)
        claimed_milestones = user_doc.get('claimed_referral_milestones', [])

        milestones = get_referral_milestones()

        for req_count_str, data in milestones.items():
            if not data.get("enabled", True):
                continue
            req_count = int(req_count_str)
            if referral_count >= req_count and req_count not in claimed_milestones:
                token_amount = _get_milestone_tokens(data)
                token_dur = get_cfg_int("TOKEN_EXPIRY")
                granted = 0
                for _ in range(token_amount):
                    if add_token(referrer_id, duration_seconds=token_dur, is_admin_granted=False):
                        granted += 1
                if granted > 0:
                    users_collection.update_one(
                        {'user_id': referrer_id},
                        {'$addToSet': {'claimed_referral_milestones': req_count}}
                    )
                    logger.info(f"Referrer {referrer_id} reached {req_count} referrals and won {granted} banked token(s)!")
                    try:
                        ms_text, ms_kb = await get_message(
                            "referral_milestone_notify",
                            tier_label=data.get('label', f'Tier {req_count}'),
                            req_count=req_count,
                            tokens=granted,
                            days=granted,
                        )
                        await client.send_message(referrer_id, ms_text, reply_markup=ms_kb)
                    except Exception as notify_e:
                        logger.warning(f"Could not notify referrer {referrer_id} about milestone reward: {notify_e}")
    except Exception as e:
        logger.error(f"Error checking referral milestones for {referrer_id}: {e}", exc_info=True)

# --- Category Management ---
def validate_category_name(name: str) -> tuple[bool, str]:
    """
    Validates a category name.
    Allows spaces, letters, numbers, and most Unicode characters including emojis.
    Returns (is_valid, error_message).
    """
    if not name:
        return False, "Category name cannot be empty."
    # Allowing more characters, but still limiting length
    if len(name) > 64: # Increased max length slightly for longer names/emojis
        return False, "Category name cannot be longer than 64 characters."
    return True, ""

# --- Category Cache ---
_categories_cache = None
_categories_cache_time = 0
_category_count_cache = {}  # category_name -> (total_count, monotonic_ts)
CATEGORY_COUNT_CACHE_TTL_SECONDS = 300


def invalidate_category_count_cache(category: str = None):
    if category is None:
        _category_count_cache.clear()
    else:
        _category_count_cache.pop(category, None)
        _category_count_cache.pop("default (all)", None)


def invalidate_categories_cache():
    global _categories_cache
    _categories_cache = None
    invalidate_category_count_cache()

def get_categories(for_admin_use: bool = False) -> list[str]:
    """
    Gets all category names with in-memory caching.
    Prepends 'default (all)' for user-facing lists.
    """
    global _categories_cache, _categories_cache_time
    now = time.time()
    if _categories_cache is None or (now - _categories_cache_time) > 30:
        categories = [c['name'] for c in categories_collection.find({}, {'name': 1})]
        _categories_cache = sorted(list(set(categories)))
        _categories_cache_time = now

    sorted_categories = _categories_cache
    if not for_admin_use:
        return ["default (all)"] + sorted_categories
    return sorted_categories

def add_category(name: str) -> tuple[bool, str]:
    """Adds a new category. Returns (success, message)"""
    try:
        valid, error = validate_category_name(name)
        if not valid:
            return False, error

        if categories_collection.find_one({'name': name}):
            return False, f"Category '{html.escape(name)}' already exists."

        categories_collection.insert_one({
            'name': name,
            'created_at': datetime.now(timezone.utc)
        })
        invalidate_categories_cache()
        logger.info(f"Category '{name}' added")
        return True, f"Category '{html.escape(name)}' added successfully."
    except Exception as e:
        logger.error(f"Error adding category '{name}': {e}")
        return False, "Failed to add category. Please try again."

def delete_category(name: str) -> tuple[bool, str, int]:
    """Deletes a category and its associated videos. Returns (success, message, deleted_count)"""
    if name == "default (all)":
        return False, "The 'default (all)' category cannot be deleted.", 0
    try:
        if not categories_collection.find_one({'name': name}):
            return False, f"Category '{html.escape(name)}' does not exist."

        result = media_collection.delete_many({'category': name})
        deleted_count = result.deleted_count

        categories_collection.delete_one({'name': name})
        invalidate_categories_cache()
        logger.info(f"Category '{name}' and {deleted_count} videos deleted")
        return True, f"Category '{html.escape(name)}' and {deleted_count} videos deleted.", deleted_count
    except Exception as e:
        logger.error(f"Error deleting category '{name}': {e}")
        return False, "Failed to delete category. Please try again.", 0

# --- Video Navigation ---

def get_first_video_by_sequence_number(category: str) -> dict | None:
    """
    Retrieves the first video in the specified category based on its sequence_number.
    Filters for valid, non-banned videos with a sequence number.
    """
    if category == "default (all)":
        query = {'sequence_number': {'$exists': True, '$ne': None}, 'banned': {'$ne': True}}
    else:
        query = {'category': category, 'sequence_number': {'$exists': True, '$ne': None}, 'banned': {'$ne': True}}
    video = media_collection.find_one(query, sort=[('sequence_number', ASCENDING)])
    return video

def get_video_by_uuid(uuid_: str) -> dict | None:
    """Retrieves a video by its UUID."""
    return media_collection.find_one({'uuid': uuid_})

def _get_category_total_videos(category: str, base_query: dict) -> int:
    """Returns cached non-banned video count for a category (5-min TTL) to halve DB counting."""
    now_mono = time.monotonic()
    cached = _category_count_cache.get(category)
    if cached and (now_mono - cached[1]) < CATEGORY_COUNT_CACHE_TTL_SECONDS:
        return cached[0]
    total = media_collection.count_documents(base_query)
    if len(_category_count_cache) > 200:
        _category_count_cache.clear()
    _category_count_cache[category] = (total, now_mono)
    return total


def get_video_and_position(video_uuid: str, category: str, is_saved: bool, user_id: int = None, video_data: dict = None) -> tuple[dict | None, int, int]:
    """
    Retrieves a video and its position (index + total) within its category,
    considering if it's a regular or saved video.
    Optimized with cached category totals and batched $in queries for saved videos.
    Returns (video_data, current_position, total_videos).
    """
    if is_saved and user_id is not None:
        user_doc = _get_cached_user_doc(user_id)
        bookmarked_videos = user_doc.get('bookmarked_videos', []) if user_doc else []
        uuids = [b.get('uuid') for b in bookmarked_videos if b.get('uuid')]
        if not uuids:
            return None, 0, 0

        # Single batch query instead of querying MongoDB once per bookmark
        videos_by_uuid = {
            v['uuid']: v
            for v in media_collection.find({'uuid': {'$in': uuids}, 'category': category, 'banned': {'$ne': True}})
        }
        filtered_saved_videos = [b for b in bookmarked_videos if b.get('uuid') in videos_by_uuid]
        filtered_saved_videos.sort(key=lambda x: x.get('bookmarked_at', datetime.min.replace(tzinfo=timezone.utc)))

        total_videos = len(filtered_saved_videos)
        if not total_videos:
            return None, 0, 0

        for i, entry in enumerate(filtered_saved_videos):
            if entry['uuid'] == video_uuid:
                return videos_by_uuid[video_uuid], i + 1, total_videos
        return None, 0, 0

    else: # Regular category navigation, use sequence_number for ordering
        if category == "default (all)":
            base_query = {'sequence_number': {'$exists': True, '$ne': None}, 'banned': {'$ne': True}}
        else:
            base_query = {'category': category, 'sequence_number': {'$exists': True, '$ne': None}, 'banned': {'$ne': True}}

        video = video_data if (video_data and video_data.get('uuid') == video_uuid) else media_collection.find_one({'uuid': video_uuid})
        if not video:
            return None, 0, 0

        total_videos = _get_category_total_videos(category, base_query)
        if not total_videos:
            return None, 0, 0

        curr_seq = video.get('sequence_number')
        if curr_seq is None:
            current_position = 1
        else:
            pos_query = base_query.copy()
            pos_query['sequence_number'] = {'$lte': curr_seq}
            current_position = media_collection.count_documents(pos_query)

        return video, current_position, total_videos

def get_album_videos_by_group_id(media_group_id) -> list[dict]:
    """Retrieves all non-banned videos belonging to a media_group_id, matching both string and integer IDs."""
    if not media_group_id:
        return []
    query_values = [media_group_id]
    s_val = str(media_group_id)
    if s_val not in query_values:
        query_values.append(s_val)
    if s_val.isdigit() or (s_val.startswith('-') and s_val[1:].isdigit()):
        i_val = int(s_val)
        if i_val not in query_values:
            query_values.append(i_val)

    return list(media_collection.find({'media_group_id': {'$in': query_values}, 'banned': {'$ne': True}}).sort('sequence_number', ASCENDING))

def get_video_and_position_batch(batch_id: str, current_index: int) -> tuple[dict | None, int, int]:
    """
    Retrieves a video and its position from a specific batch or media album collection.
    Returns (video_data, current_position, total_videos).
    """
    batch_doc = video_batches_collection.find_one({'batch_id': batch_id})
    if batch_doc:
        video_uuids = batch_doc.get('video_uuids', [])
    else:
        # Fallback to look up dynamic album/media_group_id collection
        album_videos = get_album_videos_by_group_id(batch_id)
        video_uuids = [v['uuid'] for v in album_videos]

    total_videos = len(video_uuids)
    if not total_videos or not (0 <= current_index < total_videos):
        return None, 0, 0

    video_uuid = video_uuids[current_index]
    video = get_video_by_uuid(video_uuid)

    return video, current_index + 1, total_videos

def get_next_video_chronological(current_uuid: str, category: str) -> dict | None:
    """
    Retrieves the video immediately after the current video in the same category,
    based on sequence_number. Loops to the first video if at the end.
    """
    current_video = media_collection.find_one({'uuid': current_uuid, 'category': category})
    if not current_video or 'sequence_number' not in current_video:
        logger.warning(f"Current video {current_uuid} not found or missing sequence_number for next chronological lookup. Attempting to get first video.")
        return get_first_video_by_sequence_number(category)

    current_sequence = current_video['sequence_number']

    # Find the next video with a sequence number strictly greater than the current one
    next_video = media_collection.find_one(
        {'category': category, 'sequence_number': {'$gt': current_sequence}, 'banned': {'$ne': True}},
        sort=[('sequence_number', ASCENDING)]
    )

    if next_video:
        logger.debug(f"Found next video {next_video['uuid']} with sequence {next_video['sequence_number']} after {current_sequence}.")
        return next_video
    else:
        logger.info(f"End of videos reached for category '{category}'. Looping to first video.")
        return get_first_video_by_sequence_number(category)

def get_previous_video_chronological(current_uuid: str, category: str) -> dict | None:
    """
    Retrieves the video immediately before the current video in the same category,
    based on sequence_number. Loops to the last video if at the beginning.
    """
    current_video = media_collection.find_one({'uuid': current_uuid, 'category': category})
    if not current_video or 'sequence_number' not in current_video:
        logger.warning(f"Current video {current_uuid} not found or missing sequence_number for previous chronological lookup. Attempting to get last video.")
        return media_collection.find_one(
            {'category': category},
            sort=[('sequence_number', DESCENDING)]
        )

    current_sequence = current_video['sequence_number']

    # Find the previous video with a sequence number strictly less than the current one
    prev_video = media_collection.find_one(
        {'category': category, 'sequence_number': {'$lt': current_sequence}, 'banned': {'$ne': True}},
        sort=[('sequence_number', DESCENDING)] # Sort descending to get the largest sequence_number less than current
    )

    if prev_video:
        logger.debug(f"Found previous video {prev_video['uuid']} with sequence {prev_video['sequence_number']} before {current_sequence}.")
        return prev_video
    else:
        logger.info(f"Beginning of videos reached for category '{category}'. Looping to last video.")
        return media_collection.find_one(
            {'category': category},
            sort=[('sequence_number', DESCENDING)]
        )

def _get_saved_videos_in_category(user_id: int, category: str) -> list[dict]:
    """Batch-fetches a user's valid saved videos in a category sorted by bookmarking time."""
    user_doc = users_collection.find_one({'user_id': user_id}, {'bookmarked_videos': 1})
    if not user_doc or not user_doc.get('bookmarked_videos'):
        return []

    bookmarks = user_doc['bookmarked_videos']
    uuids = [b['uuid'] for b in bookmarks if b.get('uuid')]
    if not uuids:
        return []

    video_map = {
        v['uuid']: v
        for v in media_collection.find({'uuid': {'$in': uuids}, 'category': category, 'banned': {'$ne': True}})
    }
    filtered = [b for b in bookmarks if b.get('uuid') in video_map]
    filtered.sort(key=lambda x: x.get('bookmarked_at', datetime.min.replace(tzinfo=timezone.utc)))
    return [video_map[b['uuid']] for b in filtered]


def get_next_saved_video_chronological(user_id: int, current_uuid: str, category: str) -> dict | None:
    """
    Retrieves the next saved video for a user in a specific category,
    based on their bookmarking order. Loops to the first if at the end.
    """
    videos = _get_saved_videos_in_category(user_id, category)
    if not videos:
        return None
    current_video_index = next((i for i, v in enumerate(videos) if v['uuid'] == current_uuid), -1)
    if current_video_index == -1:
        logger.warning(f"Current saved video {current_uuid} not found in filtered list for user {user_id}. Returning first saved video in category {category}.")
        return videos[0]
    return videos[(current_video_index + 1) % len(videos)]


def get_previous_saved_video_chronological(user_id: int, current_uuid: str, category: str) -> dict | None:
    """
    Retrieves the previous saved video for a user in a specific category,
    based on their bookmarking order. Loops to the last if at the beginning.
    """
    videos = _get_saved_videos_in_category(user_id, category)
    if not videos:
        return None
    current_video_index = next((i for i, v in enumerate(videos) if v['uuid'] == current_uuid), -1)
    if current_video_index == -1:
        logger.warning(f"Current saved video {current_uuid} not found in filtered list for user {user_id}. Returning last saved video in category {category}.")
        return videos[-1]
    return videos[(current_video_index - 1 + len(videos)) % len(videos)]


def get_random_video() -> dict | None:
    """Retrieves one random video from the entire collection (valid and non-banned only)."""
    pipeline = [
        {'$match': {'sequence_number': {'$exists': True, '$ne': None}, 'banned': {'$ne': True}}},
        {'$sample': {'size': 1}}
    ]
    random_videos = list(media_collection.aggregate(pipeline))
    if random_videos:
        return random_videos[0]
    return None

def get_random_video_from_different_category(exclude_category: str) -> dict | None:
    """Retrieves one random video from any category except the excluded one (valid and non-banned only)."""
    pipeline = [
        {'$match': {'category': {'$ne': exclude_category}, 'sequence_number': {'$exists': True, '$ne': None}, 'banned': {'$ne': True}}},
        {'$sample': {'size': 1}}
    ]
    random_videos = list(media_collection.aggregate(pipeline))
    if random_videos:
        return random_videos[0]
    # Fallback in case the only videos available are from the excluded category
    return get_random_video()


def save_history(user_id: int, video_uuid: str, category: str):
    """
    Saves a video viewing entry to a user's general history (limited to 100 entries)
    AND updates the last viewed video for the specific category.
    """
    now = datetime.now(timezone.utc)
    entry = {'video_uuid': video_uuid, 'category': category, 'viewed_at': now}
    try:
        history_collection.update_one(
            {'user_id': user_id},
            {'$push': {'history': {'$each': [entry], '$slice': -100}}},
            upsert=True
        )
        logger.info(f"General history saved for user {user_id}, video {video_uuid}. History size limited to 100.")

        if category != "default (all)":
            users_collection.update_one(
                {'user_id': user_id},
                {'$set': {f'last_viewed_per_category.{category}': video_uuid}},
                upsert=True
            )
            logger.info(f"Last viewed video for category '{category}' updated to '{video_uuid}' for user {user_id}.")

    except Exception as e:
        logger.error(f"Error saving history/last viewed for user {user_id}, video {video_uuid}: {e}", exc_info=True)

async def _pin_message_safe(client: Client, chat_id: int, message_id: int) -> bool:
    """Pins the active video menu for both sides quietly and cleans up the service notice."""
    if not get_cfg_bool("PIN_ACTIVE_VIDEO", True):
        return False
    try:
        pin_res = await client.pin_chat_message(
            chat_id,
            message_id,
            disable_notification=True,
            both_sides=True,
        )
        if isinstance(pin_res, Message):
            try:
                await pin_res.delete()
            except Exception:
                pass
        return True
    except Exception as e:
        logger.debug(f"Could not pin message {message_id} in chat {chat_id}: {e}")
        return False


async def _unpin_message_safe(client: Client, chat_id: int, message_id: int):
    """Unpins a video menu safely if it was pinned."""
    try:
        await client.unpin_chat_message(chat_id, message_id)
    except Exception:
        pass


def set_active_video_message(user_id: int, message_id: int, chat_id: int, video_uuid: str = None, is_pinned: bool = False):
    """Set the active message for a user, to be deleted on next action."""
    active_video_message[user_id] = {
        'message_id': message_id,
        'chat_id': chat_id,
        'timestamp': datetime.now(timezone.utc),
        'video_uuid': video_uuid,
        'is_pinned': is_pinned,
    }
    _touch_user_session(user_id)
    logger.info(f"Active video message set for user {user_id}: message_id={message_id}, chat_id={chat_id}, video_uuid={video_uuid}, pinned={is_pinned}")

def clear_active_video_message(user_id: int):
    """Clear a user's active message state."""
    if user_id in active_video_message:
        del active_video_message[user_id]
        logger.info(f"Active video message cleared for user {user_id}.")

async def delete_current_active_menu(client: Client, user_id: int):
    """Unpins and deletes any currently active video menu for the user to prevent duplicate menus."""
    if user_id in active_video_message:
        menu = active_video_message[user_id]
        if menu.get('is_pinned'):
            await _unpin_message_safe(client, menu['chat_id'], menu['message_id'])
        try:
            await client.delete_messages(menu['chat_id'], menu['message_id'])
        except Exception as e:
            logger.warning(f"Failed to delete active menu for user {user_id}: {e}")
        clear_active_video_message(user_id)

# --- Real-time self-healing functions ---
def rearrange_sequences_after_deletion(category: str, deleted_sequence_number: int):
    """
    Decrements sequence numbers for all videos in a category that come after a deleted video.
    This is a synchronous function for use within async contexts.
    """
    logger.info(f"Rearranging sequences for category '{category}' after deleting sequence {deleted_sequence_number}.")
    try:
        # Find all videos with sequence number greater than the deleted one
        videos_to_update = list(media_collection.find(
            {'category': category, 'sequence_number': {'$gt': deleted_sequence_number}},
            projection={'_id': 1, 'sequence_number': 1}
        ).sort('sequence_number', ASCENDING))

        if not videos_to_update:
            logger.info(f"No videos found after sequence {deleted_sequence_number} in category '{category}' to rearrange.")
            return

        operations = []
        for video_doc in videos_to_update:
            current_seq = video_doc['sequence_number']
            new_seq = current_seq - 1
            operations.append(
                UpdateOne(
                    {'_id': video_doc['_id']},
                    {'$set': {'sequence_number': new_seq}}
                )
            )
            logger.debug(f"Preparing update: video_id={video_doc['_id']}, old_seq={current_seq}, new_seq={new_seq}")

        if operations:
            result = media_collection.bulk_write(operations)
            logger.info(f"Successfully rearranged sequences for category '{category}'. Modified {result.modified_count} documents.")
        else:
            logger.info(f"No bulk write operations needed for category '{category}'.")

    except Exception as e:
        logger.error(f"Error rearranging sequences for category '{category}' after deleting sequence {deleted_sequence_number}: {e}", exc_info=True)

async def delete_broken_video_from_db_and_channel(client: Client, video_uuid: str, category: str, sequence_number: int, message_id_in_channel: int):
    """
    Deletes a video entry from MongoDB and attempts to delete its message from the channel.
    Handles sequence rearrangement and user data cleanup.
    """
    logger.info(f"Attempting to delete broken video {video_uuid} from DB and channel.")
    if not DATA_CHANNEL_ID:
        logger.error("DATA_CHANNEL_ID is not set. Cannot delete from channel.")
        return False

    try:
        # 1. Delete from media collection
        result = media_collection.delete_one({'uuid': video_uuid})
        if result.deleted_count > 0:
            invalidate_category_count_cache(category)
            logger.info(f"Successfully deleted video {video_uuid} from media_collection.")

            # 2. Rearrange sequences
            if category and sequence_number is not None:
                rearrange_sequences_after_deletion(category, sequence_number)
            else:
                logger.warning(f"Skipping sequence rearrangement for {video_uuid}: category or sequence_number missing.")

            # 3. Clean up user bookmarks
            users_collection.update_many(
                {},
                {'$pull': {'bookmarked_videos': {'uuid': video_uuid}}}
            )
            logger.info(f"Removed video {video_uuid} from all users' bookmarked_videos.")

            # 4. Clean up user history
            history_collection.update_many(
                {},
                {'$pull': {'history': {'video_uuid': video_uuid}}}
            )
            logger.info(f"Removed video {video_uuid} from all users' history.")

            # 5. Clean up last_viewed_per_category
            all_users_with_last_viewed = users_collection.find({'last_viewed_per_category': {'$exists': True}})
            for user_doc in all_users_with_last_viewed:
                user_id_to_update = user_doc['user_id']
                updated_last_viewed = {}
                changed = False
                for cat, vid_uuid_in_map in user_doc['last_viewed_per_category'].items():
                    if vid_uuid_in_map == video_uuid:
                        changed = True
                    else:
                        updated_last_viewed[cat] = vid_uuid_in_map
                if changed:
                    users_collection.update_one(
                        {'user_id': user_id_to_update},
                        {'$set': {'last_viewed_per_category': updated_last_viewed}}
                    )
                    logger.info(f"Removed video {video_uuid} from last_viewed_per_category for user {user_id_to_update}.")

            # 6. Attempt to delete from Telegram channel (only if bot has permission)
            if message_id_in_channel:
                logger.info(f"Checking bot permissions to delete message {message_id_in_channel} from channel {DATA_CHANNEL_ID}.")
                try:
                    me = await client.get_me()
                    member = await client.get_chat_member(DATA_CHANNEL_ID, me.id)

                    if member.status in [ChatMemberStatus.ADMINISTRATOR, ChatMemberStatus.OWNER] and member.can_delete_messages:
                        await client.delete_messages(DATA_CHANNEL_ID, message_id_in_channel)
                        logger.info(f"Successfully deleted message {message_id_in_channel} from channel {DATA_CHANNEL_ID}.")
                    else:
                        logger.warning(f"Bot lacks 'Delete Messages' permission in channel {DATA_CHANNEL_ID}. Cannot delete message {message_id_in_channel}. DB entry removed.")
                except MessageIdInvalid:
                    logger.warning(f"Message {message_id_in_channel} already deleted or invalid in channel {DATA_CHANNEL_ID}. DB entry removed.")
                except FloodWait as fw:
                    logger.warning(f"FloodWait deleting message {message_id_in_channel}: {fw.value}s. Skipping channel deletion for now. DB entry removed.")
                except ChatAdminRequired:
                    logger.warning(f"Bot is not admin in channel {DATA_CHANNEL_ID}. Cannot delete message {message_id_in_channel}. DB entry removed.")
                except Exception as e:
                    logger.error(f"Failed to delete channel message {message_id_in_channel} for broken video {video_uuid}: {e}", exc_info=True)
                    logger.warning(f"Channel deletion failed for {video_uuid}. DB entry removed.")
            else:
                logger.info(f"Video {video_uuid} has no message_id_in_channel. Skipping channel deletion. DB entry removed.")

            return True
        else:
            logger.warning(f"Video {video_uuid} not found in media_collection for deletion (already deleted?).")
            return False
    except Exception as e:
        logger.error(f"Failed to delete broken video {video_uuid} from DB/channel: {e}", exc_info=True)
        return False

def _build_free_left_block(user_id: int) -> str:
    """Formats remaining free views/scrolls + reset schedule for non-saved video menus."""
    try:
        # If the admin selected the "Free (No Token Needed)" preset, hide quota & scroll counters entirely
        if not get_enabled_unlock_buttons():
            return ""

        acc = _get_user_access_summary(user_id)
        if acc["active_count"] > 0:
            return ""
        reset_hrs = acc["reset_hours"]
        reset_in = acc["reset_in_display"]
        parts = []
        if acc["daily_limit"] > 0:
            window_lbl = "today" if reset_hrs == 24 else f"every {reset_hrs}h"
            parts.append(
                f"🎟️ <b>Free views left ({window_lbl}):</b> "
                f"<code>{acc['daily_left']}/{acc['daily_limit']}</code> "
                f"<i>(new set every {reset_hrs}h • resets in {reset_in})</i>"
            )
        if acc["scrolls_left"] > 0:
            parts.append(f"📜 <b>Extra free scrolls:</b> <code>{acc['scrolls_left']}</code>")
        return ("\n".join(parts) + "\n") if parts else ""
    except Exception:
        return ""


async def build_video_caption(
    chat_id: int,
    video_data: dict,
    current_position: int,
    total_videos: int,
    is_batch: bool = False,
    is_saved: bool = False,
    is_shared: bool = False,
    category_override: str = None,
) -> str:
    """Renders the dynamic video player caption using MESSAGE_REGISTRY templates."""
    custom_caption = video_data.get('custom_caption')
    if custom_caption:
        custom_caption = strip_hashtags(custom_caption)
    custom_caption_block = f"📝 <i>{html.escape(custom_caption)}</i>\n" if custom_caption else ""
    category_name = html.escape(category_override or video_data.get('category') or 'Default')

    if is_saved:
        caption, _ = await get_message(
            "video_caption_saved",
            category=category_name,
            position=current_position,
            total=total_videos,
            custom_caption_block=custom_caption_block,
        )
        return caption

    free_left_block = await _db_to_thread(_build_free_left_block, chat_id)
    if is_batch:
        caption, _ = await get_message(
            "video_caption_batch",
            position=current_position,
            total=total_videos,
            free_left_block=free_left_block,
            custom_caption_block=custom_caption_block,
        )
        return caption
    if is_shared:
        caption, _ = await get_message(
            "video_caption_shared",
            free_left_block=free_left_block,
            custom_caption_block=custom_caption_block,
        )
        return caption

    fake_ratio = await _db_to_thread(get_user_adjusted_fake_ratio, chat_id, video_data['uuid'])
    caption, _ = await get_message(
        "video_caption_main",
        category=category_name,
        position=current_position,
        total=total_videos,
        like_ratio=fake_ratio,
        free_left_block=free_left_block,
        custom_caption_block=custom_caption_block,
    )
    return caption


async def _refresh_video_file_id(client: Client, video_data: dict, context: str = "") -> str:
    """Re-fetch a video's Telegram file_id from DATA_CHANNEL_ID and persist it in media_collection."""
    message_id_in_channel = video_data.get('message_id')
    if not message_id_in_channel:
        raise ValueError(f"No message_id found in DB for self-healing{context}.")

    healed_message = await client.get_messages(DATA_CHANNEL_ID, message_id_in_channel)
    if not healed_message or not healed_message.video:
        raise ValueError(f"Failed to fetch or find video in healed message{context}.")

    new_file_id = healed_message.video.file_id
    media_collection.update_one({'uuid': video_data['uuid']}, {'$set': {'file_id': new_file_id}})
    video_data['file_id'] = new_file_id
    logger.info(f"Database updated with new file_id for video {video_data['uuid']}{context}.")
    return new_file_id


async def _send_post_video_nudge(client: Client, chat_id: int, user_id: int):
    """Send the post-video navigation nudge with fallback to the main keyboard."""
    nudge_text, nudge_kb = await get_message("post_video_nudge")
    await client.send_message(
        chat_id,
        nudge_text,
        reply_markup=nudge_kb or await get_main_keyboard(user_id)
    )


async def send_and_replace_message(
    client: Client,
    chat_id: int,
    message_id_to_edit_or_delete: int,
    new_message_type: str,
    video_data: dict = None,
    reply_markup: InlineKeyboardMarkup = None,
    text_content: str = None,
    force_new_message: bool = False,
    is_batch: bool = False,
    batch_id: str = None,
    batch_index: int = -1,
    caption_override: str = None
) -> tuple[bool, Message | str]:
    """
    [MODIFIED] Prefers editing media/text over sending new messages for a smoother experience.
    It attempts to edit an existing message. If that fails, or if forced, it deletes the old one and sends a new one.
    Returns (success: bool, sent_message: Message | error_message: str)
    """
    sent_message = None
    protect_content_for_user = get_cfg_bool("PROTECT_CONTENT", True)

    if new_message_type == "video" and not DATA_CHANNEL_ID:
        logger.error("DATA_CHANNEL_ID is not set. Cannot send videos.")
        return False, "Video storage channel is not configured. Please contact an admin."

    # --- Prepare Caption ---
    caption_text = ""
    if new_message_type == "video" and video_data:
        current_position, total_videos = 0, 0
        is_saved_from_markup = False
        is_shared_from_markup = False
        if is_batch:
            _, current_position, total_videos = await _db_to_thread(
                get_video_and_position_batch, batch_id, batch_index
            )
        else:
            if reply_markup:
                for row in reply_markup.inline_keyboard:
                    for button in row:
                        if button.callback_data == "shared_nav":
                            is_shared_from_markup = True
                        if button.callback_data and '|' in button.callback_data:
                            parts = button.callback_data.split('|')
                            if (len(parts) == 3 or len(parts) == 4) and (parts[0] == 'next' or parts[0] == 'prev'):
                                is_saved_from_markup = bool(int(parts[-1]))
                                break
                    if is_saved_from_markup:
                        break
            _, current_position, total_videos = await _db_to_thread(
                get_video_and_position,
                video_data['uuid'], video_data.get('category'), is_saved_from_markup, chat_id, video_data=video_data
            )

        caption_text = caption_override if caption_override is not None else await build_video_caption(
            chat_id=chat_id,
            video_data=video_data,
            current_position=current_position,
            total_videos=total_videos,
            is_batch=is_batch,
            is_saved=is_saved_from_markup,
            is_shared=is_shared_from_markup,
        )

    # --- Delete Old Message if Forced ---
    if force_new_message and message_id_to_edit_or_delete:
        try:
            await client.delete_messages(chat_id, message_id_to_edit_or_delete)
            logger.info(f"Deleted old message {message_id_to_edit_or_delete} in chat {chat_id} before sending new.")
        except MessageIdInvalid:
            logger.warning(f"Old message {message_id_to_edit_or_delete} for deletion was already invalid.")
        except Exception as e:
            logger.error(f"Failed to delete old message {message_id_to_edit_or_delete}: {e}")

    # --- Attempt to Send/Edit Video ---
    if new_message_type == "video" and video_data:
        # Method 1: Try to edit the existing message
        if not force_new_message and message_id_to_edit_or_delete:
            try:
                sent_message = await client.edit_message_media(
                    chat_id=chat_id,
                    message_id=message_id_to_edit_or_delete,
                    media=InputMediaVideo(media=video_data['file_id'], caption=caption_text, supports_streaming=True),
                    reply_markup=reply_markup
                )
                logger.info(f"Successfully edited message {message_id_to_edit_or_delete} with video {video_data['uuid']}.")
            except FileReferenceExpired:
                logger.warning(f"FileReferenceExpired on edit_message_media for video {video_data['uuid']}. Attempting self-healing.")
                try:
                    await _refresh_video_file_id(client, video_data)
                    sent_message = await client.edit_message_media(
                        chat_id=chat_id,
                        message_id=message_id_to_edit_or_delete,
                        media=InputMediaVideo(media=video_data['file_id'], caption=caption_text, supports_streaming=True),
                        reply_markup=reply_markup
                    )
                    logger.info(f"Successfully edited message {message_id_to_edit_or_delete} after self-healing.")
                except Exception as heal_e:
                    logger.error(f"Self-healing or retry-edit failed: {heal_e}. Will send a new message instead.")
                    sent_message = None
            except (MessageNotModified, MessageIdInvalid) as e:
                logger.debug(f"edit_message_media ignored harmless exception for {message_id_to_edit_or_delete}: {e}")
                return True, "Message not modified or already updated."
            except Exception as e:
                logger.warning(f"Editing message {message_id_to_edit_or_delete} failed with non-healable error: {e}. Will send a new message instead.")
                sent_message = None

            if not sent_message and message_id_to_edit_or_delete:
                 try:
                    await client.delete_messages(chat_id, message_id_to_edit_or_delete)
                 except Exception:
                    pass

        # Method 2: Send a new message if editing failed or was skipped
        if not sent_message:
            try:
                logger.info(f"Attempting to send video {video_data['uuid']} via copy_message from channel.")
                sent_message = await client.copy_message(
                    chat_id=chat_id,
                    from_chat_id=DATA_CHANNEL_ID,
                    message_id=video_data.get('message_id'),
                    caption=caption_text,
                    protect_content=protect_content_for_user,
                    reply_markup=reply_markup
                )
                logger.info(f"Successfully sent video {video_data['uuid']} via copy_message.")
            except ChatAdminRequired:
                logger.critical(f"Bot is not an admin in the video channel {DATA_CHANNEL_ID}. Cannot copy messages.")
                await client.send_message(chat_id, "Please wait, the bot just got restarted. The admin is adding the bot to the channel.")
                return False, "Bot is not admin in video channel."
            except MessageIdInvalid as e:
                logger.warning(f"copy_message failed for video {video_data['uuid']} (Msg ID: {video_data.get('message_id')}). Reason: {e}. Triggering deletion.")
                await client.send_message(chat_id, "Oops! This video seems to be permanently unavailable and has been removed. Trying the next one... 🔄")
                create_tracked_task(delete_broken_video_from_db_and_channel(client, video_data['uuid'], video_data.get('category'), video_data.get('sequence_number'), video_data.get('message_id')))
                return False, "Video was permanently unavailable."
            except Exception as e:
                logger.error(f"copy_message failed for video {video_data['uuid']}. Error: {e}. Falling back to send_video.", exc_info=True)
                try:
                    logger.info(f"Attempting to send video {video_data['uuid']} via send_video fallback.")
                    sent_message = await client.send_video(
                        chat_id,
                        video_data['file_id'],
                        caption=caption_text,
                        reply_markup=reply_markup,
                        protect_content=protect_content_for_user,
                        supports_streaming=True
                    )
                    logger.info(f"Successfully sent video {video_data['uuid']} via send_video fallback.")
                except FileReferenceExpired:
                    logger.warning(f"FileReferenceExpired for video {video_data['uuid']} on send_video. Attempting self-healing.")
                    try:
                        await _refresh_video_file_id(client, video_data)
                        logger.info(f"Retrying send_video with healed file_id for {video_data['uuid']}.")
                        sent_message = await client.send_video(
                            chat_id,
                            video_data['file_id'],
                            caption=caption_text,
                            reply_markup=reply_markup,
                            protect_content=protect_content_for_user,
                            supports_streaming=True
                        )
                        logger.info(f"Successfully sent video {video_data['uuid']} via send_video after self-healing.")
                    except Exception as heal_e:
                        logger.error(f"Self-healing failed for video {video_data['uuid']}: {heal_e}", exc_info=True)
                        await client.send_message(chat_id, "Oops! This video is unavailable and has been removed. Trying the next one... 🔄")
                        create_tracked_task(delete_broken_video_from_db_and_channel(client, video_data['uuid'], video_data.get('category'), video_data.get('sequence_number'), video_data.get('message_id')))
                        return False, "Video was unavailable and self-healing failed."
                except Exception as e2:
                    logger.error(f"Fallback send_video also failed for {video_data['uuid']}: {e2}. The video might be broken.", exc_info=True)
                    # Check if the error is likely due to the video file itself being missing/invalid
                    broken_video_errors = ["FILE_ID_INVALID", "FILE_REFERENCE_EXPIRED", "MESSAGE_ID_INVALID", "MEDIA_EMPTY"]
                    is_probably_broken = any(err in str(e2) for err in broken_video_errors) or isinstance(e2, (FileIdInvalid, FileReferenceExpired, MessageIdInvalid))

                    # Avoid deleting for markup errors or user-related errors
                    avoid_deletion_errors = ["BUTTON_DATA_INVALID", "REPLY_MARKUP_INVALID", "USER_IS_BLOCKED", "PEER_ID_INVALID", "CHAT_WRITE_FORBIDDEN"]
                    should_avoid = any(err in str(e2) for err in avoid_deletion_errors) or isinstance(e2, (UserIsBlocked, PeerIdInvalid))

                    if is_probably_broken and not should_avoid:
                        await client.send_message(chat_id, "Oops! This video is unavailable and has been removed. Trying the next one... 🔄")
                        create_tracked_task(delete_broken_video_from_db_and_channel(client, video_data['uuid'], video_data.get('category'), video_data.get('sequence_number'), video_data.get('message_id')))
                        return False, "Video was unavailable by all methods."
                    else:
                        return False, f"Failed to send video: {e2}"

    # --- Handle Text Message Sending/Editing ---
    elif new_message_type == "text" and text_content:
        try:
            if not force_new_message and message_id_to_edit_or_delete:
                 sent_message = await client.edit_message_text(chat_id, message_id_to_edit_or_delete, text_content, reply_markup=reply_markup)
            else:
                sent_message = await client.send_message(chat_id, text_content, reply_markup=reply_markup)
        except Exception as e:
            logger.error(f"Failed to send/edit text message: {e}. Sending new as fallback.")
            try:
                sent_message = await client.send_message(chat_id, text_content, reply_markup=reply_markup)
            except Exception as e2:
                 logger.critical(f"Total failure to send text message: {e2}")
                 return False, "Failed to send message."

    # --- Finalization ---
    if isinstance(sent_message, Message):
        v_uuid = video_data.get('uuid') if video_data else None
        prev_active = active_video_message.get(chat_id)
        was_same_pinned = bool(prev_active and prev_active.get('message_id') == sent_message.id and prev_active.get('is_pinned'))
        is_pinned = was_same_pinned
        if new_message_type == "video":
            if not was_same_pinned:
                if prev_active and prev_active.get('is_pinned') and prev_active.get('message_id') != sent_message.id:
                    await _unpin_message_safe(client, prev_active['chat_id'], prev_active['message_id'])
                is_pinned = await _pin_message_safe(client, chat_id, sent_message.id)
        elif prev_active and prev_active.get('is_pinned'):
            await _unpin_message_safe(client, prev_active['chat_id'], prev_active['message_id'])
            is_pinned = False
        set_active_video_message(chat_id, sent_message.id, chat_id, video_uuid=v_uuid, is_pinned=is_pinned)
        return True, sent_message
    else:
        error_message = "Failed to send or edit the message due to an unexpected error."
        logger.error(error_message)
        return False, error_message


# --- Keyboards ---
async def get_main_keyboard(user_id: int) -> ReplyKeyboardMarkup:
    """Main keyboard for the bot using customizable button labels."""
    lbl_get_video, lbl_profile, lbl_saved = get_main_keyboard_labels()
    buttons = [
        [KeyboardButton(lbl_get_video)],
        [KeyboardButton(lbl_profile), KeyboardButton(lbl_saved)]
    ]
    return ReplyKeyboardMarkup(buttons, resize_keyboard=True)

def generate_token_earning_keyboard(ad_url: str, is_pending_content: bool = False, user_id: int = None, remove_tutorial: bool = False) -> InlineKeyboardMarkup:
    """Generates the keyboard for token earning options using dynamic config & registry buttons."""
    msg_key = "token_earning_shortener_off" if get_cfg_bool("SHORTENER_DISABLED", False) else "access_limit_reached"
    entry = get_msg_entry(msg_key)
    ssrb_bot = get_cfg_str("VERIFICATION_BOT_USERNAME", "savefilesharebot").lstrip("@")
    ssrb_link = f"https://t.me/{ssrb_bot}?start=verify_for_atdb_{user_id}" if user_id else ""
    kb = build_buttons_from_entry(
        entry,
        user_id=user_id,
        ad_url=ad_url or "",
        ssrb_link=ssrb_link,
        buy_url=get_cfg_str("BUY_BOT_URL", config.BUY_BOT_URL),
        token_access_hours=int(get_cfg_float("TOKEN_ACCESS_HOURS", 6.0)),
    )
    return kb or InlineKeyboardMarkup([[
        InlineKeyboardButton("🔄 Refresh Status", callback_data="reload_pending_content"),
        InlineKeyboardButton("❌ Cancel", callback_data="cancel_unlock_prompt"),
    ]])

def category_keyboard(back_uuid: str = None) -> InlineKeyboardMarkup:
    """Keyboard for selecting video categories, with 3 buttons per row and optional Go Back."""
    cats = get_categories()
    if not cats:
        rows = [[InlineKeyboardButton("😔 No Categories Available", callback_data="no_cat")]]
        if back_uuid:
            rows.append([InlineKeyboardButton("🔙 Go Back", callback_data=f"back_from_share|{back_uuid}")])
        return InlineKeyboardMarkup(rows)

    buttons = []
    row = []
    for i, cat in enumerate(cats):
        # Changed: Encode category name for callback data
        row.append(InlineKeyboardButton(f"🎬 {html.escape(cat)}", callback_data=f"cat_{str_to_b64(cat)}"))
        if (i + 1) % 3 == 0:
            buttons.append(row)
            row = []
    if row:
        buttons.append(row)

    if back_uuid:
        buttons.append([InlineKeyboardButton("🔙 Go Back", callback_data=f"back_from_share|{back_uuid}")])
    return InlineKeyboardMarkup(buttons)


def _build_nav_buttons_row(
    video_uuid: str,
    category: str,
    user_id: int,
    is_saved: bool = False,
    is_batch: bool = False,
    batch_id: str = None,
    batch_index: int = -1,
    is_shared_link: bool = False,
) -> list[InlineKeyboardButton]:
    """Builds the Prev/Next navigation button row shared between full player and limit overlay."""
    if category == "default (all)":
        nav_buttons = [InlineKeyboardButton("⏩ Next Video", callback_data=f"next_default|{video_uuid}")]
        if user_id in user_session_history and user_session_history[user_id].get('position', 0) > 0:
            nav_buttons.insert(0, InlineKeyboardButton("⏪ Prev Video", callback_data=f"prev_default|{video_uuid}"))
        return nav_buttons
    if is_shared_link:
        return [InlineKeyboardButton("🎬 Watch Random Videos", callback_data="get_default_video")]
    if is_batch:
        nav_buttons = [InlineKeyboardButton("⏩ Next Video", callback_data=f"next_batch|{batch_id}|{batch_index}")]
        has_prev = batch_index > 0 or (
            user_id in user_session_history
            and str(user_session_history[user_id].get('batch_id')) == str(batch_id)
            and user_session_history[user_id].get('position', 0) > 0
        )
        if has_prev:
            nav_buttons.insert(0, InlineKeyboardButton("⏪ Prev Video", callback_data=f"prev_batch|{batch_id}|{batch_index}"))
        return nav_buttons

    cat_payload = str_to_b64(category)
    prev_cb = f"prev|{video_uuid}|{cat_payload}|{int(is_saved)}"
    next_cb = f"next|{video_uuid}|{cat_payload}|{int(is_saved)}"
    if len(prev_cb) > 64 or len(next_cb) > 64:
        prev_cb = f"prev|{video_uuid}|{int(is_saved)}"
        next_cb = f"next|{video_uuid}|{int(is_saved)}"

    nav_buttons = [InlineKeyboardButton("⏩ Next Video", callback_data=next_cb)]
    if user_id in user_session_history and user_session_history[user_id].get('category') == category and user_session_history[user_id].get('position', 0) > 0:
        nav_buttons.insert(0, InlineKeyboardButton("⏪ Prev Video", callback_data=prev_cb))
    return nav_buttons


def _build_video_gate_overlay_keyboard(
    video_uuid: str,
    category: str,
    user_id: int,
    is_saved: bool = False,
    is_batch: bool = False,
    batch_id: str = None,
    batch_index: int = -1,
    is_shared_link: bool = False,
) -> InlineKeyboardMarkup:
    """Compact overlay keyboard keeping Prev/Next plus Upgrade/Unlock & Go Back buttons."""
    nav_row = _build_nav_buttons_row(
        video_uuid, category, user_id,
        is_saved=is_saved, is_batch=is_batch,
        batch_id=batch_id, batch_index=batch_index,
        is_shared_link=is_shared_link,
    )
    action_row = [
        InlineKeyboardButton("🔓 Upgrade / Unlock", callback_data="open_unlock_options"),
        InlineKeyboardButton("🔙 Go Back", callback_data=f"back_from_share|{video_uuid}"),
    ]
    return InlineKeyboardMarkup([nav_row, action_row])


def _resolve_video_session_context(user_id: int, video_uuid: str, video_data: dict) -> tuple[str, bool, str | None, int, bool, bool]:
    """Resolves (category_name, is_batch, batch_id, batch_index, is_saved, is_shared_link) for a video."""
    session = user_session_history.get(user_id) or {}
    if session.get('is_get_video', False):
        category_name = "default (all)"
    else:
        category_name = session.get('category') or video_data.get('category') or 'Default'

    is_batch = session.get('batch_id') is not None
    batch_id = session.get('batch_id')
    batch_index = session.get('position', 1) - 1

    user_doc = users_collection.find_one({'user_id': user_id}, {'bookmarked_videos': 1})
    is_saved = any(b['uuid'] == video_uuid for b in user_doc.get('bookmarked_videos', [])) if user_doc else False
    is_shared_link = (not session) or (not session.get('is_get_video', False) and not session.get('category') and not is_batch and not is_saved)
    return category_name, is_batch, batch_id, batch_index, is_saved, is_shared_link


async def _show_video_gate_overlay(
    client: Client,
    callback_query: CallbackQuery,
    video_uuid: str | None,
    notice_text: str,
    alert_text: str,
    user_id: int | None = None,
) -> bool:
    """Keeps the video visible on feature gate hits with Prev/Next, Upgrade/Unlock, and Go Back."""
    uid = user_id or callback_query.from_user.id
    chat_id = callback_query.message.chat.id if callback_query.message else uid

    try:
        await callback_query.answer((alert_text or "🔒 Unlock required!")[:200], show_alert=True)
    except Exception:
        pass

    session = user_session_history.get(uid) or {}
    if not video_uuid:
        active_menu = active_video_message.get(uid) or {}
        video_uuid = active_menu.get("video_uuid") or session.get("browse_cat_from_uuid")
    if not video_uuid:
        return False

    video_data = get_video_by_uuid(video_uuid)
    if not video_data:
        return False

    category_name, is_batch, batch_id, batch_index, is_saved, is_shared_link = _resolve_video_session_context(
        uid, video_uuid, video_data
    )
    _, current_position, total_videos = get_video_and_position(
        video_uuid, category_name, is_saved, uid
    )
    base_caption = await build_video_caption(
        chat_id=uid,
        video_data=video_data,
        current_position=current_position,
        total_videos=total_videos,
        is_batch=is_batch,
        is_saved=is_saved,
        is_shared=(not is_batch and not is_saved and is_shared_link),
        category_override=category_name,
    )

    overlay_header = f"🔒 <b>{html.escape(notice_text)}</b>\n\n"
    overlay_caption = f"{overlay_header}{base_caption}"
    ok, _ = validate_html_and_length(overlay_caption, max_len=1024, allow_html=True)
    if not ok:
        overlay_caption = (
            f"{overlay_header}"
            f"🎬 <b>Category:</b> {html.escape(str(category_name).title())}\n\n"
            "Tap <b>🔓 Upgrade / Unlock</b> to unlock, or <b>🔙 Go Back</b> to return to all video options."
        )[:1024]

    overlay_kb = _build_video_gate_overlay_keyboard(
        video_uuid, category_name, uid,
        is_saved=is_saved, is_batch=is_batch,
        batch_id=batch_id, batch_index=batch_index,
        is_shared_link=is_shared_link,
    )

    msg = callback_query.message
    if msg and getattr(msg, "video", None):
        try:
            await client.edit_message_caption(
                chat_id=chat_id,
                message_id=msg.id,
                caption=overlay_caption,
                reply_markup=overlay_kb,
            )
            prev_pinned = bool((active_video_message.get(uid) or {}).get("is_pinned"))
            set_active_video_message(uid, msg.id, chat_id, video_uuid=video_uuid, is_pinned=prev_pinned)
            return True
        except Exception as e:
            logger.warning(f"Failed inline gate overlay edit on msg {msg.id} for user {uid}: {e}")
            return False

    if msg and session.get("browse_cat_from_uuid"):
        session.pop("browse_cat_from_uuid", None)
        sent_ok, _ = await send_and_replace_message(
            client,
            chat_id,
            message_id_to_edit_or_delete=msg.id,
            new_message_type="video",
            video_data=video_data,
            reply_markup=overlay_kb,
            force_new_message=True,
            is_batch=is_batch,
            batch_id=batch_id,
            batch_index=batch_index,
            caption_override=overlay_caption,
        )
        return bool(sent_ok)

    return False

def video_nav_keyboard(
    video_uuid: str,
    category: str,
    user_id: int,
    is_saved: bool = False,
    is_batch: bool = False,
    batch_id: str = None,
    batch_index: int = -1,
    is_shared_link: bool = False,
    media_group_id: str = None
) -> InlineKeyboardMarkup:
    """
    Keyboard for navigating videos. Handles regular, saved, batch, and shared video menus.
    """
    buttons = []

    if media_group_id is None:
        video_doc = media_collection.find_one({'uuid': video_uuid}, {'media_group_id': 1})
        if video_doc:
            media_group_id = video_doc.get('media_group_id')

    # Insert "See Full Collection" at the very top of the keyboard if part of a media group (Allowed in Saved, Shared, or Main/Get Video menus)
    if media_group_id and (is_saved or is_shared_link or (not is_batch)):
        buttons.append([InlineKeyboardButton("🖼️ See Full Collection", callback_data=f"valb_{video_uuid}")])

    # --- Row 1: Interaction (Like/Dislike) & Download ---
    if not is_saved and not is_batch and not is_shared_link:
        if category == "default (all)":
            dislike_cb = f"dislike_default|{video_uuid}"
            like_cb = f"like_default|{video_uuid}"
        else:
            cat_payload = "def" if category == "default (all)" else str_to_b64(category)
            dislike_cb = f"dislike|{video_uuid}|{cat_payload}|{int(is_saved)}"
            like_cb = f"like|{video_uuid}|{cat_payload}|{int(is_saved)}"

            if len(dislike_cb) > 64 or len(like_cb) > 64:
                dislike_cb = f"dislike|{video_uuid}|{int(is_saved)}"
                like_cb = f"like|{video_uuid}|{int(is_saved)}"

        buttons.append([
            InlineKeyboardButton("❤️ Like", callback_data=like_cb),
            InlineKeyboardButton("💔 Dislike", callback_data=dislike_cb),
            InlineKeyboardButton("📥 Download", callback_data=f"download_{video_uuid}")
        ])
    else:
        buttons.append([
            InlineKeyboardButton("📥 Download", callback_data=f"download_{video_uuid}")
        ])

    # --- Row 2: Navigation (Previous/Next) ---
    buttons.append(_build_nav_buttons_row(
        video_uuid, category, user_id,
        is_saved=is_saved, is_batch=is_batch,
        batch_id=batch_id, batch_index=batch_index,
        is_shared_link=is_shared_link,
    ))

    # --- Row 3: Action (Bookmark/Unsave), Share & Context ---
    row_3_buttons = []
    if is_saved:
        row_3_buttons.append(InlineKeyboardButton("🗑️ Unsave", callback_data=f"remove_saved_{video_uuid}"))
    else:
        row_3_buttons.append(InlineKeyboardButton("🔖 Save Video", callback_data=f"bookmark_{video_uuid}"))

    row_3_buttons.append(InlineKeyboardButton("📤 Share", callback_data=f"share_{video_uuid}"))

    if is_batch or is_shared_link:
        original_video_uuid = None
        if user_id in user_session_history:
            original_video_uuid = user_session_history[user_id].get('original_video_uuid')

        if is_batch and original_video_uuid:
            row_3_buttons.append(InlineKeyboardButton("🔙 Back to Video", callback_data=f"back_from_share|{original_video_uuid}"))
        else:
            row_3_buttons.append(InlineKeyboardButton("🍿 Watch More", callback_data="watch_more"))
    elif is_saved:
        row_3_buttons.append(InlineKeyboardButton("🔙 Go Back", callback_data="back_to_saved_cats"))
    else:
        row_3_buttons.append(InlineKeyboardButton("🗂️ Browse Categories", callback_data="change_cat"))

    buttons.append(row_3_buttons)

    return InlineKeyboardMarkup(buttons)

def referral_keyboard(ref_link: str) -> InlineKeyboardMarkup:
    """Keyboard for displaying a referral link."""
    # MODIFIED: Removed the copy button as requested
    return None

def get_premium_only_text() -> str:
    """Returns the dynamic text highlighting Red Token (VIP) benefits."""
    entry = get_msg_entry("vip_upsell_message")
    return safe_format(
        entry.get("text", ""),
        paybot_label=get_cfg_str("PAYBOT_USERNAME_LABEL", "@ShareSins_paybot"),
        buy_url=get_cfg_str("BUY_BOT_URL", config.BUY_BOT_URL),
        trial_price=get_cfg_int("PREMIUM_TRIAL_PRICE_INR", 33),
        month_price=get_cfg_int("PREMIUM_MONTH_PRICE_INR", 99),
    )

def buy_token_keyboard() -> InlineKeyboardMarkup or None:
    """Keyboard for buying tokens."""
    if get_cfg_bool("TOKEN_BUTTON_DISABLED", False):
        return None
    entry = get_msg_entry("vip_upsell_message")
    return build_buttons_from_entry(
        entry,
        paybot_label=get_cfg_str("PAYBOT_USERNAME_LABEL", "@ShareSins_paybot"),
        buy_url=get_cfg_str("BUY_BOT_URL", config.BUY_BOT_URL),
    )

def saved_category_keyboard(user_id: int) -> InlineKeyboardMarkup:
    """
    Generates an inline keyboard with categories from which the user has saved videos.
    """
    user_doc = _get_cached_user_doc(user_id)
    if not user_doc or not user_doc.get('bookmarked_videos'):
        return InlineKeyboardMarkup([[InlineKeyboardButton("😔 No Saved Videos Yet", callback_data="no_saved_videos")]])

    uuids = [b['uuid'] for b in user_doc['bookmarked_videos'] if b.get('uuid')]
    saved_categories = set()
    if uuids:
        for v in media_collection.find({'uuid': {'$in': uuids}, 'banned': {'$ne': True}}, {'category': 1}):
            if v.get('category'):
                saved_categories.add(v['category'])

    if not saved_categories:
        return InlineKeyboardMarkup([[InlineKeyboardButton("😔 No Valid Saved Videos Yet", callback_data="no_valid_saved_videos")]])

    buttons = []
    row = []
    sorted_categories = sorted(list(saved_categories))
    for i, cat in enumerate(sorted_categories):
        # Changed: Encode category name for callback data
        row.append(InlineKeyboardButton(f"🗂️ {html.escape(cat)}", callback_data=f"view_saved_cat_{str_to_b64(cat)}"))
        if (i + 1) % 2 == 0: # 2 buttons per row for saved categories
            buttons.append(row)
            row = []
    if row:
        buttons.append(row)

    buttons.append([InlineKeyboardButton("❌ Close", callback_data="close_ui_panel|saved")])
    return InlineKeyboardMarkup(buttons)

# --- Video Sharing ---
async def handle_shared_video(client: Client, user_id: int, video_uuid: str) -> tuple[bool, dict | str]:
    """
    Handles a user attempting to view a video shared via a deep link.
    Returns (success: bool, result: dict | str), where result is video data on success, or an error message on failure.
    """
    logger.info(f"Handling shared video request: user_id={user_id}, video_uuid={video_uuid}")
    video = get_video_by_uuid(video_uuid)
    if not video:
        logger.warning(f"User {user_id} attempted to view non-existent shared video. UUID requested: '{video_uuid}'")
        return False, "Oops, invalid link. Try again! 😔"

    if video.get('banned'):
        logger.warning(f"User {user_id} attempted to view banned video {video_uuid}.")
        return False, "🚫 This content is no longer available."

    return True, video

# --- Token Refresh ---
async def handle_token_refresh(user_id: int, ad_code: str) -> tuple[bool, str]:
    """Handles token refresh requests from users."""
    if SHORTENER_DISABLED:
        return False, "❌ The URL shortener service is currently disabled. Please use other methods to earn tokens. 🚫"
    try:
        if await is_rate_limited(user_id):
            return False, "⚠️ You're refreshing too quickly. Please wait a minute and try again. ⏳"

        if is_premium_user(user_id):
            logger.info(f"User {user_id} attempted token refresh but already has valid premium access.")
            return False, "💡 You already have active premium access. No need to refresh yet! Enjoy the videos! 🥳"

        # Bypass detection logic
        bypass_limit_seconds = get_cfg_int("BYPASS_LIMIT_SECONDS", 0)

        if bypass_limit_seconds > 0:
            log_entry = shortener_logs_collection.find_one({'ad_code': ad_code, 'user_id': user_id})
            if log_entry:
                time_elapsed = (datetime.now(timezone.utc) - log_entry['created_at']).total_seconds()
                if time_elapsed < bypass_limit_seconds:
                    logger.warning(f"Bypass detected for user {user_id}. Time elapsed: {time_elapsed}s, Limit: {bypass_limit_seconds}s")

                    # Invalidate the current token log
                    shortener_logs_collection.delete_one({'ad_code': ad_code})

                    # Generate a new token and link
                    new_ad_code = str_to_b64(f"{user_id}:{get_current_time()}")
                    shortener_logs_collection.insert_one({'ad_code': new_ad_code, 'user_id': user_id, 'created_at': datetime.now(timezone.utc)})
                    long_url = f"https://t.me/{get_bot_username_clean()}?start=token_{new_ad_code}"
                    new_ad_url = await get_shortener_config_and_shorten_url(long_url)

                    # Send the bypass message and the new link
                    bp_text, bp_kb = await get_message("token_bypass_detected", new_ad_url=new_ad_url)
                    await bot.send_message(user_id, bp_text, reply_markup=bp_kb)
                    return False, "" # Return False and an empty message as the messages have been sent

        decoded = b64_to_str(ad_code)
        if not decoded:
            logger.warning(f"User {user_id} provided invalid base64 for token refresh: {ad_code}")
            return False, "Oops, invalid link. Try again! 🧐"

        try:
            code_user_id_str, timestamp_str = decoded.split(':', 1)
            code_user_id = int(code_user_id_str)
            link_ts = int(timestamp_str)
        except ValueError:
            logger.error(f"User {user_id} provided invalid token refresh code format: {ad_code}")
            return False, "Invalid token refresh link format. 🐛"

        ttl_seconds = get_cfg_int("REFRESH_TOKEN_LINK_EXPIRY_SECONDS", 21600)
        if ttl_seconds > 0 and (get_current_time() - link_ts) > ttl_seconds:
            logger.warning(f"User {user_id} used expired token refresh link ({ad_code}).")
            return False, "⏳ This token refresh link has expired. Please generate a new one. 🔄"

        if code_user_id != user_id:
            logger.warning(f"User {user_id} attempted to use another user's token refresh link ({code_user_id}).")
            return False, "This Token Is Not For You 😠\n\nor maybe you are using 2 telegram apps, if yes then please uninstall this one and try again."

        if refresh_tokens_used_collection.find_one({'ad_code': ad_code}):
            logger.warning(f"User {user_id} attempted to reuse token refresh link: {ad_code}")
            return False, "This token refresh link has already been used. Please generate a new one. 🔄"

        bonus = get_cfg_int("REFRESH_BONUS", 1)
        added_token = add_token(user_id, bonus * get_cfg_int("TOKEN_EXPIRY", 21600), is_admin_granted=False)
        if added_token:
            refresh_tokens_used_collection.insert_one({'ad_code': ad_code, 'used_at': datetime.now(timezone.utc)})
            logger.info(f"Token added for user {user_id} via refresh. Token is banked.")
            succ_text, _ = await get_message("token_refresh_success", bonus=bonus)
            return True, succ_text
        else:
            return False, "❌ <b>Something went wrong!</b>\nFailed to add token. Please try again later. 🛠️"
    except Exception as e:
        logger.error(f"Token refresh failed for user {user_id}: {e}", exc_info=True)
        return False, "❌ <b>Something went wrong!</b>\nPlease try again later. 🤷‍♀️"

# --- Rate Limiting ---
RATE_LIMIT_WINDOW = 120
RATE_LIMIT_MAX = 60
_user_rate_limits = defaultdict(list)

async def is_rate_limited(user_id: int) -> bool:
    """
    Checks if a user is rate-limited based on their recent requests using in-memory sliding window.
    Eliminates redundant database round-trips for maximum efficiency.
    """
    if is_admin(user_id):
        return False

    window = get_cfg_int("RATE_LIMIT_WINDOW", 120)
    max_req = get_cfg_int("RATE_LIMIT_MAX", 60)
    now = time.time()
    cutoff = now - window

    timestamps = [t for t in _user_rate_limits[user_id] if t > cutoff]
    timestamps.append(now)
    _user_rate_limits[user_id] = timestamps

    # Periodically clean up stale keys from inactive users
    if len(_user_rate_limits) > 5000:
        stale_keys = [uid for uid, ts in list(_user_rate_limits.items()) if not ts or max(ts) < cutoff]
        for uid in stale_keys:
            _user_rate_limits.pop(uid, None)

    if len(timestamps) > max_req:
        logger.warning(f"User {user_id} is rate limited. Current requests: {len(timestamps)}, Max: {max_req}")
        return True
    return False

# --- Error Handling ---
async def handle_error(client: Client, message: Message, error: Exception):
    """Generic error handler for bot commands."""
    user_id = message.from_user.id if message.from_user else message.chat.id
    if isinstance(error, FloodWait):
        logger.warning(f"FloodWait: {error.value} seconds for user {user_id}")
        await _send_ui_panel(
            client, message.chat.id, user_id, "ratelimit",
            f"⚠️ <b>Too Many Requests!</b>\nPlease wait <b>{error.value}</b> seconds before trying again. ⏳",
            add_close_btn=False, auto_delete_sec=5,
        )
    else:
        logger.error(f"An unexpected error occurred for user {user_id}: {error}", exc_info=True)
        await client.send_message(message.chat.id, "❌ <b>An unexpected error occurred.</b>\nPlease try again later. 🥺")

@app.get("/")
@app.head("/")
async def health_check_fastapi():
    """Simple health check endpoint for Render."""
    return Response(status_code=200, content="OK")


# --- Handlers ---
@bot.on_message(filters.command("upload") & filters.private)
@_with_req_cache
async def upload_cmd(client: Client, message: Message):
    """Handles the /upload command for users to contribute videos."""
    user_id = message.from_user.id
    if not await _check_cmd_cooldown(client, message, "upload", cooldown_sec=2.5, delete_trigger=True):
        return

    lock_key = (user_id, "upload")
    _user_cmd_locks.add(lock_key)
    try:
        if not await check_membership(client, user_id):
            await send_force_subscribe_message(client, user_id)
            return

        instructions, reply_markup = await get_message(
            "upload_instructions",
            scrolls_amount=UPLOAD_CONFIG.get('temp_scrolls_amount', 20)
        )
        await _send_ui_panel(
            client, message.chat.id, user_id, "upload",
            instructions, reply_markup=reply_markup, add_close_btn=True,
        )
    finally:
        _user_cmd_locks.discard(lock_key)

@bot.on_callback_query(filters.regex(r"^upload_btn$"))
async def upload_btn_callback(client: Client, callback_query: CallbackQuery):
    """Handles the 'Upload and Earn' button from the video menu."""
    user_id = callback_query.from_user.id

    if not await check_membership(client, user_id):
        await callback_query.answer("You must join our channels first!", show_alert=True)
        await send_force_subscribe_message(client, user_id)
        return

    instructions, reply_markup = await get_message(
        "upload_instructions",
        scrolls_amount=UPLOAD_CONFIG.get('temp_scrolls_amount', 20)
    )
    await _send_ui_panel(
        client, callback_query.message.chat.id, user_id, "upload",
        instructions, reply_markup=reply_markup, add_close_btn=True,
    )
    await callback_query.answer()

def _upload_mode_keyboard(include_watch: bool = False) -> InlineKeyboardMarkup:
    """Inline controls for users while uploading videos."""
    rows = [[
        InlineKeyboardButton("✅ Done Uploading", callback_data="upl_done"),
        InlineKeyboardButton("📋 My Pending", callback_data="upl_my_pending"),
    ]]
    if include_watch:
        rows.append([InlineKeyboardButton("🎬 Watch Now", callback_data="get_default_video")])
    return InlineKeyboardMarkup(rows)


@bot.on_callback_query(filters.regex(r"^activate_bank_token$"))
async def activate_bank_token_callback(client: Client, callback_query: CallbackQuery):
    """Handles manual activation of a banked token and launches/resumes content cleanly."""
    user_id = callback_query.from_user.id
    chat_id = callback_query.message.chat.id
    success, message = await activate_bank_token(user_id)

    if not success:
        await callback_query.answer(message, show_alert=True)
        return

    await callback_query.answer(message, show_alert=True)
    msg_text = callback_query.message.text or ""
    is_profile_msg = "Your Profile" in msg_text or "Invite Link" in msg_text

    if is_profile_msg:
        profile_text, profile_kb = await _build_profile_message(user_id)
        try:
            await callback_query.message.edit_text(profile_text, reply_markup=profile_kb)
        except Exception:
            pass
        return

    # Activated from an unlock/gate screen: remove the lock screen and open content immediately
    _user_unlock_message.pop(user_id, None)
    try:
        await callback_query.message.delete()
    except Exception:
        pass

    user_doc = users_collection.find_one_and_update(
        {'user_id': user_id},
        {'$unset': {'pending_command': ""}},
        return_document=ReturnDocument.BEFORE
    )
    pending_command = user_doc.get('pending_command') if user_doc else None
    if pending_command:
        mock_message = callback_query.message
        mock_message.text = f"/start {pending_command}"
        mock_message.from_user = callback_query.from_user
        create_tracked_task(start_cmd(client, mock_message))
    else:
        await _send_fresh_default_video(client, chat_id, user_id)

@bot.on_callback_query(filters.regex(r"^upl_start_cat$"))
async def upload_start_category_callback(client: Client, callback_query: CallbackQuery):
    """Prompt user to select a category before uploading."""
    user_id = callback_query.from_user.id
    categories = get_categories(for_admin_use=True)
    if not categories:
        await callback_query.answer("😔 No categories available for upload at the moment.", show_alert=True)
        return

    buttons = []
    row = []
    for i, cat in enumerate(categories):
        row.append(InlineKeyboardButton(f"🗂️ {cat}", callback_data=f"upl_cat_{str_to_b64(cat)}"))
        if (i + 1) % 2 == 0:
            buttons.append(row)
            row = []
    if row:
        buttons.append(row)
    buttons.append([InlineKeyboardButton("❌ Cancel", callback_data="upl_done")])

    await callback_query.message.edit_text("🎬 **Select a Category for your Upload:**", reply_markup=InlineKeyboardMarkup(buttons))
    await callback_query.answer()

@bot.on_callback_query(filters.regex(r"^upl_cat_(.+)$"))
async def upload_category_selection_callback(client: Client, callback_query: CallbackQuery):
    """Handles category selection for the /upload command."""
    user_id = callback_query.from_user.id
    category = b64_to_str(callback_query.data[8:])

    user_upload_state[user_id]['in_upload_mode'] = True
    user_upload_state[user_id]['session_uploads'] = 0
    user_upload_state[user_id]['selected_category'] = category
    user_upload_state[user_id]['status_message_id'] = None

    user_doc = users_collection.find_one({'user_id': user_id}, {'upload_stats': 1}) or {}
    daily = (user_doc.get('upload_stats') or {}).get('daily_uploads') or {}
    now = datetime.now(timezone.utc)
    reset_at = daily.get('reset_at')
    if reset_at and reset_at.tzinfo is None:
        reset_at = reset_at.replace(tzinfo=timezone.utc)
    daily_used = 0 if (not reset_at or now > reset_at) else int(daily.get('count', 0))
    daily_max = UPLOAD_CONFIG.get('daily_max', 50)

    await callback_query.message.edit_text(
        f"✅ <b>Category selected:</b> <code>{html.escape(category)}</code>\n"
        f"📅 <b>Today's Uploads:</b> <code>{daily_used}/{daily_max}</code>\n\n"
        "📤 <b>Now, send your video(s) directly here!</b>\n"
        "When you finish, tap <b>✅ Done Uploading</b> below.",
        reply_markup=_upload_mode_keyboard(include_watch=False),
    )
    await callback_query.answer(f"Category set to {category}")


@bot.on_callback_query(filters.regex(r"^upl_done$"))
async def upload_done_callback(client: Client, callback_query: CallbackQuery):
    """Exits user upload mode cleanly and offers quick navigation."""
    user_id = callback_query.from_user.id
    timer = upload_inactivity_timers.pop(user_id, None)
    if timer:
        timer.cancel()
    st = user_upload_state.pop(user_id, {})
    uploaded_cnt = st.get('session_uploads', 0)
    summary = (
        f"✅ <b>Upload session finished!</b> ({uploaded_cnt} video(s) submitted)\n\n"
        "Your uploads will be reviewed shortly."
        if uploaded_cnt > 0
        else "✅ <b>Upload mode closed.</b>"
    )
    kb = InlineKeyboardMarkup([
        [InlineKeyboardButton("🎬 Watch Now", callback_data="get_default_video")],
        [InlineKeyboardButton("📋 My Pending Uploads", callback_data="upl_my_pending")],
    ])
    try:
        await callback_query.message.edit_text(summary, reply_markup=kb)
    except Exception:
        await callback_query.message.reply(summary, reply_markup=kb)
    await callback_query.answer("Upload mode closed ✅")


@bot.on_callback_query(filters.regex(r"^upl_my_pending$"))
async def upload_my_pending_callback(client: Client, callback_query: CallbackQuery):
    """Shows pending uploads inline when tapped from upload buttons."""
    await callback_query.answer()
    mock_msg = callback_query.message
    mock_msg.from_user = callback_query.from_user
    await my_uploads_cmd(client, mock_msg)

@bot.on_message(filters.command("myuploads") & filters.private)
async def my_uploads_cmd(client: Client, message: Message):
    """Shows the user their pending uploads."""
    user_id = message.from_user.id
    pending = list(pending_uploads_collection.find({"user_id": user_id, "status": "pending"}).sort("submitted_at", DESCENDING))

    if not pending:
        await message.reply("You have no pending uploads at the moment. ❤️")
        return

    text = f"📝 **Your Pending Uploads ({len(pending)})**\n\n"
    for i, up in enumerate(pending[:10]):
        text += f"{i+1}. Uploaded on {up['submitted_at'].strftime('%Y-%m-%d %H:%M')} - `Pending` ⏳\n"

    if len(pending) > 10:
        text += f"\n...and {len(pending)-10} more."

    await message.reply(text)

@bot.on_callback_query(filters.regex(r"^send_video_prompt$"))
async def send_video_prompt_callback(client: Client, callback_query: CallbackQuery):
    """Answers the prompt button for uploading."""
    await callback_query.answer("📤 Send your video(s) directly here! I'm waiting...", show_alert=True)

@bot.on_message(filters.command("start") & filters.private)
async def start_cmd(client: Client, message: Message):
    user_id = message.from_user.id
    first_name_safe = html.escape(message.from_user.first_name) if message.from_user.first_name else "there"

    try:
        args = message.text.split()
        deep_link_arg = args[1] if len(args) > 1 else None

        # --- Step 1: Handle new user registration and token grant immediately ---
        user = users_collection.find_one({'user_id': user_id})
        is_new_user = not user
        if is_new_user:
            username_safe = html.escape(message.from_user.username) if message.from_user.username else ""
            users_collection.insert_one({
                'user_id': user_id, 'username': username_safe, 'first_name': first_name_safe,
                'last_name': html.escape(message.from_user.last_name) if message.from_user.last_name else None,
                'joined_date': datetime.now(timezone.utc), 'referral_count': 0, 'bookmarked_videos': [],
                'last_premium_check_status': False, 'last_viewed_per_category': {}, 'pending_command': None,
                'new_user_scrolls_used': 0, 'has_claimed_special_token': False,
                'has_seen_free_scroll_popup': False,
                'free_scroll_usage': {'count': 0, 'reset_at': datetime.now(timezone.utc) + timedelta(hours=get_cfg_int("FREE_SCROLL_RESET_HOURS", 6))},
                'free_batch_usage': {'claimed_batches': [], 'reset_at': datetime.now(timezone.utc) + timedelta(hours=get_cfg_int("FREE_LIMIT_RESET_HOURS", 12))},
                'free_video_usage': {'count': 0, 'reset_at': datetime.now(timezone.utc) + timedelta(hours=get_cfg_int("FREE_VIDEO_RESET_HOURS", 24))},
                'temp_scrolls': [],
                'permanent_scrolls': get_cfg_int("NEW_USER_SCROLLS", 0),
                'upload_stats': {
                    'total_uploads': 0,
                    'pending_count': 0,
                    'approved_count': 0,
                    'daily_uploads': {'count': 0, 'reset_at': datetime.now(timezone.utc) + timedelta(hours=24)}
                }
            })
            # Grant 2 days active normal token to new user (configurable via NEW_USER_TOKEN_DAYS, default 2)
            new_user_token_days = get_cfg_int("NEW_USER_TOKEN_DAYS", 2)
            if new_user_token_days > 0:
                add_token(user_id, duration_seconds=new_user_token_days * 86400, is_admin_granted=False, is_activated=True)
            logger.info(f"New user registered: {user_id}, received {new_user_token_days}-day active normal token and {get_cfg_int('NEW_USER_SCROLLS')} free scrolls.")

            # Handle referral for the newly created user
            if deep_link_arg:
                referrer_id = handle_referral(user_id, deep_link_arg)
                if referrer_id:
                    try:
                        ref_text, ref_kb = await get_message(
                            "referral_bonus_notify",
                            first_name=first_name_safe,
                            referral_bonus=get_cfg_int('REFERRAL_BONUS', 1)
                        )
                        await client.send_message(referrer_id, ref_text, reply_markup=ref_kb)
                    except Exception as e:
                        logger.warning(f"Failed to notify referrer {referrer_id}: {e}")

                    # Check and grant any unlocked milestone rewards
                    create_tracked_task(check_and_grant_referral_milestones(client, referrer_id))

            user = users_collection.find_one({'user_id': user_id})

        # --- Step 1.5: Age Verification check ---
        if get_cfg_bool("AGE_VERIFICATION_ENABLED", True) and (not user or not user.get('age_verified', False)):
            if deep_link_arg:
                users_collection.update_one({'user_id': user_id}, {'$set': {'pending_command': deep_link_arg}})
            privacy_url = get_cfg_str("PRIVACY_POLICY_URL", "https://t.me/privacy_policy7/6")
            text, buttons = await get_message("age_verification", privacy_policy_url=privacy_url)
            await message.reply(text, reply_markup=buttons)
            return

        # --- Step 2: Check channel membership for ALL users ---
        has_joined = await check_membership(client, user_id)
        if not has_joined:
            if deep_link_arg:
                # User doc now exists for new users, so this is just an update
                users_collection.update_one({'user_id': user_id}, {'$set': {'pending_command': deep_link_arg}})

            # Prepare custom force-sub message based on user state
            if is_new_user:
                fsub_note = (
                    "To watch the video you requested, you just need to join our updates channels first.\n\n"
                    "Once joined, tap the <b>🔄 Try Again</b> button below and I will immediately deliver your video! 🚀"
                ) if deep_link_arg else (
                    "Please join our updates channels below to access the ultimate video library.\n\n"
                    "Once you join, tap the <b>🔄 Try Again</b> button to unlock everything! 🚀"
                )
                text, buttons = await get_message(
                    "force_subscribe_new_user",
                    first_name=first_name_safe,
                    fsub_action_note=fsub_note
                )
                await send_force_subscribe_message(client, user_id, custom_text=text, custom_buttons=buttons)
            else:
                text, buttons = await get_message("force_subscribe", first_name=first_name_safe)
                await send_force_subscribe_message(client, user_id, custom_text=text, custom_buttons=buttons)
            return

        # --- Step 3: User has joined. Handle the request. ---
        if await is_rate_limited(user_id):
            raise FloodWait(10)
        create_tracked_task(check_premium_status_and_notify(client, user_id))

        # Handle deep links first
        if deep_link_arg:
            await delete_current_active_menu(client, user_id)

            loading_msg = await message.reply("Loading your request, please wait...")
            try:
                deep_link_type, deep_link_data = None, None
                if deep_link_arg.startswith('token_'):
                    deep_link_type, deep_link_data = 'token_refresh', deep_link_arg[6:]
                elif deep_link_arg.startswith('video_'):
                    # Handle formats like video_UUID or video_UUID_REFERRERID
                    video_payload = deep_link_arg[6:]
                    if '_' in video_payload:
                        # The payload is UUID_REFERRERID or just UUID
                        # Use rsplit to correctly handle UUIDs that might contain underscores
                        p = video_payload.rsplit('_', 1)
                        if p[1].isdigit() or (p[1].startswith('-') and p[1][1:].isdigit()):
                            deep_link_data = p[0]
                        else:
                            deep_link_data = video_payload
                    else:
                        deep_link_data = video_payload
                    deep_link_type = 'video_share'
                elif deep_link_arg.startswith('ref_'): # Referral was already handled for new users
                    pass
                elif deep_link_arg.startswith('batch_'):
                    deep_link_type, deep_link_data = 'batch', deep_link_arg[6:]
                elif deep_link_arg == 'getvideo':
                    deep_link_type = 'getvideo'

                if deep_link_type == 'token_refresh':
                    success, msg = await handle_token_refresh(user_id, deep_link_data)
                    await message.reply(msg)
                    # After successful token refresh, check for pending command
                    user_doc = users_collection.find_one_and_update(
                        {'user_id': user_id},
                        {'$unset': {'pending_command': ""}},
                        return_document=ReturnDocument.BEFORE
                    )
                    pending_command = user_doc.get('pending_command') if user_doc else None
                    if pending_command:
                        await message.reply("✅ Token received! Loading your content now...")
                        mock_message = message
                        mock_message.text = f"/start {pending_command}"
                        create_tracked_task(start_cmd(client, mock_message))

                elif deep_link_type == 'video_share':
                    if not await check_gate_requirement(
                        "on_shared_video_click", client, user_id, message.chat.id,
                        message_obj=message, pending_deep_link=deep_link_arg
                    ):
                        return
                    success, result = await handle_shared_video(client, user_id, deep_link_data)
                    if not success:
                        await message.reply(result)
                    else:
                        video = result
                        sent_success, _ = await send_and_replace_message(
                            client, message.chat.id, message.id, "video", video_data=video,
                            reply_markup=video_nav_keyboard(video['uuid'], video['category'], user_id, is_shared_link=True),
                            force_new_message=True
                        )
                        if sent_success:
                            record_gate_consumption("on_shared_video_click", user_id)
                            save_history(user_id, video['uuid'], video['category'])
                            await _send_post_video_nudge(client, message.chat.id, user_id)

                elif deep_link_type == 'batch':
                    if not await check_gate_requirement(
                        "on_batch_next_click", client, user_id, message.chat.id,
                        message_obj=message, pending_deep_link=deep_link_arg
                    ):
                        return
                    batch_doc = video_batches_collection.find_one({'batch_id': deep_link_data})
                    if not batch_doc or not batch_doc.get('video_uuids'):
                        await message.reply("This batch link is invalid or has expired.😔")
                    else:
                        video = get_video_by_uuid(batch_doc['video_uuids'][0])
                        if not video:
                            await message.reply("The first video in this batch is unavailable.😔")
                        else:
                            sent_success, _ = await send_and_replace_message(
                                client, message.chat.id, message.id, "video", video_data=video,
                                reply_markup=video_nav_keyboard(video['uuid'], video['category'], user_id, is_batch=True, batch_id=deep_link_data, batch_index=0),
                                force_new_message=True, is_batch=True, batch_id=deep_link_data, batch_index=0
                            )
                            if sent_success:
                                record_gate_consumption("on_batch_next_click", user_id)
                                user_session_history[user_id] = {'category': video['category'], 'videos': [video['uuid']], 'position': 0, 'is_get_video': False, 'batch_id': deep_link_data}
                                await _send_post_video_nudge(client, message.chat.id, user_id)

                elif deep_link_type == 'getvideo':
                    if not await check_gate_requirement(
                        "on_daily_limit_hit", client, user_id, message.chat.id,
                        free_limit=get_cfg_int("GETVIDEO_MIN_ACCESS_LIMIT", 2)
                    ):
                        return
                    await _send_fresh_default_video(
                        client, message.chat.id, user_id,
                        replace_msg_id=message.id, record_gate=True, send_nudge=True,
                    )
            finally:
                if loading_msg: await loading_msg.delete()
        elif is_new_user: # New user, already joined, no deep link
            text, buttons = await get_message("welcome_new_user", first_name=first_name_safe)
            await message.reply(text, reply_markup=buttons)
            # Send small follow-up message to initialize the custom main reply keyboard
            await client.send_message(
                message.chat.id,
                "✨",
                reply_markup=await get_main_keyboard(user_id)
            )
        else: # Existing user, no deep link
            text, buttons = await get_message("welcome_returning_user", first_name=first_name_safe)
            await message.reply(text, reply_markup=buttons)
            # Send small follow-up message to initialize the custom main reply keyboard
            await client.send_message(
                message.chat.id,
                "✨",
                reply_markup=await get_main_keyboard(user_id)
            )

    except FloodWait as e:
        await handle_error(client, message, e)
    except Exception as e:
        logger.error(f"User {user_id} encountered an unexpected error in start command: {e}", exc_info=True)
        await handle_error(client, message, e)

@bot.on_callback_query(filters.regex(r"^check_join_status$"))
async def check_join_status_callback(client: Client, callback_query: CallbackQuery):
    """Handles the 'Try Again' button after a user is prompted to join channels."""
    user_id = callback_query.from_user.id
    if await check_membership(client, user_id):
        await callback_query.answer("✅ Thank you for joining! Processing your request...", show_alert=False)

        user_doc = users_collection.find_one_and_update(
            {'user_id': user_id},
            {'$unset': {'pending_command': ""}},
            return_document=ReturnDocument.BEFORE
        )

        pending_command = user_doc.get('pending_command') if user_doc else None

        try:
            await callback_query.message.delete()
        except Exception as e:
            logger.warning(f"Could not delete join message for user {user_id}: {e}")

        # Re-trigger the start command to handle deep links or show the welcome message
        mock_message = callback_query.message
        mock_message.text = f"/start {pending_command}" if pending_command else "/start"
        mock_message.from_user = callback_query.from_user
        create_tracked_task(start_cmd(client, mock_message))
    else:
        await callback_query.answer("⚠️ You still need to join all channels to proceed.", show_alert=True)

@bot.on_callback_query(filters.regex(r"^reload_pending_content$"))
async def reload_pending_content_callback(client: Client, callback_query: CallbackQuery):
    """Handles 'Refresh Status': updates lock screen in-place if locked, or launches content if unlocked."""
    user_id = callback_query.from_user.id
    chat_id = callback_query.message.chat.id

    if not await check_membership(client, user_id):
        await callback_query.answer("You must join our channels first!", show_alert=True)
        await send_force_subscribe_message(client, user_id)
        return

    if not user_can_access_video(user_id):
        info_text, reply_markup = await _build_unlock_prompt(user_id, "token_earning_info", is_pending_content=False)
        await callback_query.answer("Still locked — complete one of the options above first! ⏳", show_alert=True)
        try:
            await callback_query.message.edit_text(info_text, reply_markup=reply_markup, disable_web_page_preview=True)
            _user_unlock_message[user_id] = callback_query.message.id
        except MessageNotModified:
            pass
        except Exception:
            await _send_tracked_unlock_message(client, chat_id, user_id, info_text, reply_markup=reply_markup)
        return

    user_doc = users_collection.find_one_and_update(
        {'user_id': user_id},
        {'$unset': {'pending_command': ""}},
        return_document=ReturnDocument.BEFORE
    )
    pending_command = user_doc.get('pending_command') if user_doc else None

    _user_unlock_message.pop(user_id, None)
    try:
        await callback_query.message.delete()
    except Exception as e:
        logger.warning(f"Could not delete 'reload' message for user {user_id}: {e}")

    if not pending_command:
        await callback_query.answer("✅ Access unlocked! Opening video...")
        await _send_fresh_default_video(client, chat_id, user_id)
        return

    await callback_query.answer("Loading your content...")
    mock_message = callback_query.message
    mock_message.text = f"/start {pending_command}"
    mock_message.from_user = callback_query.from_user
    create_tracked_task(start_cmd(client, mock_message))

@bot.on_callback_query(filters.regex(r"^shared_nav$"))
async def shared_nav_callback(client: Client, callback_query: CallbackQuery):
    """Fallback for legacy shared-video Prev/Next buttons: jumps to random video discovery."""
    await get_default_video_callback(client, callback_query)

@bot.on_callback_query(filters.regex(r"^watch_more$"))
async def watch_more_callback(client: Client, callback_query: CallbackQuery):
    """Handles the 'Watch More' button to show a random video from the default category."""
    user_id = callback_query.from_user.id
    chat_id = callback_query.message.chat.id
    logger.info(f"User {user_id} clicked 'Watch More'.")

    try:
        await callback_query.answer()
        await callback_query.message.delete()
        clear_active_video_message(user_id)

        if not await _ensure_membership_and_rate(
            client, user_id, chat_id, callback_query=callback_query, check_rate=False
        ):
            return

        if await is_rate_limited(user_id):
            await client.send_message(chat_id, "⚠️ You're clicking too fast! Please wait a moment. ⏳")
            logger.warning(f"User {user_id} hit rate limit in watch_more_callback.")
            return

        users_collection.update_one({'user_id': user_id}, {'$set': {'has_seen_free_scroll_popup': False}})

        if not await check_gate_requirement(
            "on_daily_limit_hit", client, user_id, chat_id,
            callback_query=callback_query, message_obj=callback_query.message,
            free_limit=get_cfg_int("GETVIDEO_MIN_ACCESS_LIMIT", 2)
        ):
            return

        wait_msg = await client.send_message(chat_id, "Just a moment...")
        await _send_fresh_default_video(client, chat_id, user_id, replace_msg_id=wait_msg.id, record_gate=True)

    except Exception as e:
        logger.error(f"Error in watch_more_callback for user {user_id}: {e}", exc_info=True)
        try:
            await client.send_message(chat_id, "An error occurred. Please try again!")
        except Exception:
            pass

@bot.on_message(filters.command("help") & filters.private)
async def help_cmd(client: Client, message: Message):
    """Handles the /help command."""
    user_id = message.from_user.id
    if not await _check_cmd_cooldown(client, message, "help", cooldown_sec=2.5, delete_trigger=True):
        return

    if not await check_membership(client, user_id):
        await send_force_subscribe_message(client, user_id)
        return

    user_mention_safe = html.escape(message.from_user.first_name) if message.from_user.first_name else "there"
    create_tracked_task(check_premium_status_and_notify(client, user_id))

    help_text, reply_markup = await get_message("help_message", first_name=user_mention_safe)
    await _send_ui_panel(
        client, message.chat.id, user_id, "help",
        help_text, reply_markup=reply_markup, add_close_btn=True,
    )

@bot.on_message(filters.command("helpadmin") & filters.private & admin_only)
async def help_admin_cmd(client: Client, message: Message):
    """Admin command to list all admin-only commands."""
    help_text = (
        "🛠️ <b>Admin Help Menu</b> 🛠️\n\n"
        "<b>🎛️ Live Dashboards (Recommended):</b>\n"
        "• /settings (or /setconfig) — Unlock buttons, protection, limits, timers, milestones &amp; upload config\n"
        "• /setmsg — Edit bot messages, inline buttons &amp; access rules\n\n"
        "<b>👥 User Management:</b>\n"
        "• /addpremium &lt;id&gt; &lt;days&gt; — Grant VIP\n"
        "• /removepremium &lt;id&gt; — Revoke access\n"
        "• /deleteuser &lt;id&gt; — Wipe user data\n"
        "• /viewtoken / /showuserscrolls — Leaderboards\n\n"
        "<b>🎬 Content &amp; Categories:</b>\n"
        "• /addcategory &lt;name&gt; / /deletecategory / /categoryrename\n"
        "• /batchadd — Continuous video upload (end with /done)\n"
        "• /batchvideoadd / /createbatchlink — Shareable batch links\n"
        "• /deletevideo — Interactive video removal\n\n"
        "<b>🔗 Channels &amp; Shortener Setup:</b>\n"
        "• /setdata — Video storage channel\n"
        "• /setfsub — Force-subscribe channels\n"
        "• /setreviewchat — Upload review group\n"
        "• /setshortener — URL shortener API config\n"
        "• /configupload — Direct shortcut to upload rewards/limits\n\n"
        "<b>📊 Stats, Broadcast &amp; Quick Shortcuts:</b>\n"
        "• /stats / /token_stats — Users, videos &amp; shortener stats\n"
        "• /broadcast (reply) — Broadcast to all users\n"
        "• /stop / /done — Exit active admin upload/edit modes\n"
        "• <i>Legacy shortcuts (also in /settings):</i> /turnoff_shortener, /turnon_shortener, /configtokenbutton, /bypass_limit, /toggle_auto_delete, /toggle_protect\n"
    )

    if is_owner(message.from_user.id):
        help_text += (
            "\n<b>👑 Owner Commands:</b>\n"
            "• /addadmin &lt;id&gt; — Promote user\n"
            "• /removeadmin — Demote user\n"
        )

    await message.reply(help_text)


async def _build_profile_message(user_id: int) -> tuple[str, InlineKeyboardMarkup | None]:
    """Builds the formatted /profile text and inline keyboard for a user."""
    def _load_profile_snapshot():
        u = _get_cached_user_doc(user_id) or {}
        return u, _get_user_access_summary(user_id, user_doc=u)

    user, access = await _db_to_thread(_load_profile_snapshot)
    tokens_count = access["active_count"]
    banked_tokens = access["banked_count"]

    referral_count = user.get('referral_count', 0)
    bookmarked_videos = user.get('bookmarked_videos', [])
    total_scrolls = access["scrolls_left"]

    is_premium = access["is_premium"]
    if is_premium:
        user_status = "🔴 Red Token (VIP)"
    elif access["active_count"] > 0:
        user_status = "🟢 Active Token User"
    else:
        user_status = "✨ Free User"

    if is_premium or access["active_count"] > 0:
        save_limit_display = f"{len(bookmarked_videos)} / Unlimited"
    else:
        save_limit_display = f"{len(bookmarked_videos)} / {get_cfg_int('FREE_USER_SAVE_LIMIT', 5)}"

    ref_link = f"https://t.me/{get_bot_username_clean()}?start=ref_{user_id}"

    milestones_cfg = get_referral_milestones()
    milestone_tiers = sorted([int(k) for k, v in milestones_cfg.items() if v.get("enabled", True)])
    next_milestone = "All Unlocked! 🏆"
    for m in milestone_tiers:
        if referral_count < m:
            next_milestone = f"<code>{referral_count}/{m}</code>"
            break

    milestones_lines = []
    for m in milestone_tiers:
        m_data = milestones_cfg.get(str(m), {})
        t_amt = _get_milestone_tokens(m_data)
        milestones_lines.append(f"• {m} Referrals → {t_amt} Token(s)")
    milestones_list = "\n".join(milestones_lines) if milestones_lines else "• Milestones disabled"

    return await get_message(
        "profile_template",
        user_id=user_id,
        user_status=user_status,
        tokens_count=tokens_count,
        banked_tokens=banked_tokens,
        token_expiry_display=access["token_expiry_display"],
        daily_free_display=access["daily_free_display"],
        total_scrolls=total_scrolls,
        save_limit_display=save_limit_display,
        referral_count=referral_count,
        next_milestone=next_milestone,
        ref_link=html.escape(ref_link),
        milestones_list=milestones_list,
    )


@bot.on_message(filters.command("profile") & filters.private)
@_with_req_cache
async def profile_cmd(client: Client, message: Message):
    """Handles the /profile command to show user statistics without stacking duplicate panels."""
    user_id = message.from_user.id
    if not await _check_cmd_cooldown(client, message, "profile", cooldown_sec=2.5, delete_trigger=True):
        return

    lock_key = (user_id, "profile")
    _user_cmd_locks.add(lock_key)
    logger.info(f"User {user_id} requested profile.")

    try:
        if not await check_membership(client, user_id):
            await send_force_subscribe_message(client, user_id)
            return

        create_tracked_task(check_premium_status_and_notify(client, user_id))

        if await is_rate_limited(user_id):
            await handle_error(client, message, FloodWait(10))
            logger.warning(f"User {user_id} hit rate limit in profile_cmd.")
            return

        def _ensure_profile_user_sync():
            user = _get_cached_user_doc(user_id)
            if not user:
                logger.warning(f"Profile requested for non-existent user {user_id}. Attempting to re-initialize.")
                users_collection.insert_one({
                    'user_id': user_id,
                    'username': html.escape(message.from_user.username) if message.from_user and message.from_user.username else "",
                    'first_name': html.escape(message.from_user.first_name) if message.from_user and message.from_user.first_name else "User",
                    'last_name': html.escape(message.from_user.last_name) if message.from_user and message.from_user.last_name else None,
                    'joined_date': datetime.now(timezone.utc),
                    'referral_count': 0,
                    'bookmarked_videos': [],
                    'last_premium_check_status': False,
                    'last_viewed_per_category': {},
                    'pending_command': None
                })
                _invalidate_req_user_cache(user_id, user=True, tokens=False)
                if not _get_cached_user_doc(user_id):
                    raise Exception("Failed to create or retrieve user document for profile.")

        await _db_to_thread(_ensure_profile_user_sync)
        profile_text, profile_kb = await _build_profile_message(user_id)
        await _send_ui_panel(
            client, message.chat.id, user_id, "profile",
            profile_text, reply_markup=profile_kb, add_close_btn=True,
        )
        logger.info(f"User {user_id}: Profile sent successfully.")
    except Exception as e:
        logger.error(f"User {user_id} failed to send profile: {e}", exc_info=True)
        await handle_error(client, message, e)
    finally:
        _user_cmd_locks.discard(lock_key)


def _match_main_kb_label(idx: int):
    def _flt(_, __, message: Message):
        if not message.text:
            return False
        labels = get_main_keyboard_labels()
        if message.text == labels[idx]:
            return True
        # Also match previous labels so existing users' keyboards still work until /start refreshes them
        other_active = {labels[i] for i in range(len(labels)) if i != idx}
        return message.text in _MAIN_KB_PREVIOUS_LABELS[idx] and message.text not in other_active
    return filters.create(_flt)

@bot.on_message(_match_main_kb_label(0) & filters.private)
@_with_req_cache
async def get_video(client: Client, message: Message):
    """
    Handles the 'Get Video' button request by deleting any old video menu and opening a fresh pinned one at the bottom.
    """
    user_id = message.from_user.id
    chat_id = message.chat.id
    logger.info(f"User {user_id} requested Get Video.")

    if not await _check_cmd_cooldown(client, message, "getvideo", cooldown_sec=2.0, delete_trigger=True):
        return

    if user_id in processing_navigation_lock:
        return
    processing_navigation_lock.add(user_id)

    try:
        # Ensure user is a member of required channels
        if not await _ensure_membership_and_rate(
            client, user_id, chat_id, message=message, check_rate=False
        ):
            return

        # Check for rate limiting
        if await is_rate_limited(user_id):
            await handle_error(client, message, FloodWait(10))
            logger.warning(f"User {user_id} hit rate limit in get_video.")
            return

        # Fetch a random video
        if not await check_gate_requirement(
            "on_daily_limit_hit", client, user_id, chat_id,
            free_limit=get_cfg_int("GETVIDEO_MIN_ACCESS_LIMIT", 2)
        ):
            await delete_current_active_menu(client, user_id)
            return

        # Always delete/unpin any old active menu so a fresh menu opens right at the bottom
        await delete_current_active_menu(client, user_id)
        wait_msg = await client.send_message(chat_id, "Just a moment...")
        await _send_fresh_default_video(client, chat_id, user_id, replace_msg_id=wait_msg.id, record_gate=True)
    finally:
        if user_id in processing_navigation_lock:
            processing_navigation_lock.remove(user_id)

@bot.on_callback_query(filters.regex(r"^cat_(.+)$"))
@_with_req_cache
async def select_category(client: Client, callback_query: CallbackQuery):
    """Handles category selection callback (for main categories)."""
    user_id = callback_query.from_user.id
    chat_id = callback_query.message.chat.id
    # Changed: Decode category name from callback data
    category_name = b64_to_str(callback_query.data[4:])
    logger.info(f"User {user_id} selected category: {category_name}.")

    used_weekly_cat_quota = False
    if category_name != "default (all)":
        cat_policy = get_gate_policy("on_category_click")
        free_cat_limit = get_cfg_int("FREE_CAT_CHANGES_PER_WEEK", 0)
        cat_req = cat_policy.get("requirement", "any_token_or_vip")
        cat_passed, cat_eval_policy, has_access_tok, has_wk_quota = await _db_to_thread(
            lambda: (
                *_evaluate_gate_policy("on_category_click", user_id),
                user_can_access_video(user_id),
                has_weekly_free_quota(user_id, "weekly_cat_changes", free_cat_limit),
            )
        )
        if cat_req != "free" and not has_access_tok and has_wk_quota:
            used_weekly_cat_quota = True
        elif (free_cat_limit <= 0 and cat_req == "free_quota" and not has_access_tok) or not cat_passed:
            overlay_ok = await _show_video_gate_overlay(
                client, callback_query, None,
                notice_text=f"Category '{category_name}' requires an active access token.",
                alert_text=cat_eval_policy.get("alert_text") or "🔒 Unlock required to browse specific categories!",
                user_id=user_id,
            )
            if not overlay_ok:
                await dispatch_gate_blocked_action(
                    client, chat_id, user_id, cat_eval_policy,
                    callback_query=callback_query, message_obj=callback_query.message,
                    extra_ctx={"category": html.escape(category_name)}
                )
            return

    if not await check_membership(client, user_id):
        await callback_query.answer("You must join our channel first!", show_alert=True)
        await send_force_subscribe_message(client, user_id)
        return

    create_tracked_task(check_premium_status_and_notify(client, user_id))

    daily_ok, daily_pol = _evaluate_gate_policy(
        "on_daily_limit_hit", user_id, free_limit=get_cfg_int("CATEGORY_MIN_ACCESS_LIMIT", 1)
    )
    if not daily_ok:
        overlay_ok = await _show_video_gate_overlay(
            client, callback_query, None,
            notice_text="Daily free limit reached! Unlock access to browse categories.",
            alert_text=daily_pol.get("alert_text") or "🔒 Daily free limit reached!",
            user_id=user_id,
        )
        if not overlay_ok:
            await dispatch_gate_blocked_action(
                client, chat_id, user_id, daily_pol,
                callback_query=callback_query, message_obj=callback_query.message,
                extra_ctx={"category": html.escape(category_name)},
            )
        return

    if await is_rate_limited(user_id):
        await callback_query.answer("⚠️ Too many category changes. Wait 1 min. ⏳", show_alert=True)
        logger.warning(f"User {user_id} hit rate limit in select_category.")
        return

    current_active_tracked_message = active_video_message.get(user_id)
    if current_active_tracked_message and \
       current_active_tracked_message.get('message_id') == callback_query.message.id and \
       datetime.now(timezone.utc) - current_active_tracked_message.get('timestamp', datetime.min.replace(tzinfo=timezone.utc)) > timedelta(minutes=get_cfg_int("MENU_EXPIRY_MINUTES", 10)):

        logger.warning(f"User {user_id} tried to select category but menu expired. Callback Message ID: {callback_query.message.id}, Active Menu ID: {current_active_tracked_message.get('message_id')}")
        await callback_query.answer("Menu expired. Click '🎞️ Get Video' to restart. ⏰", show_alert=True)
        try:
            await client.delete_messages(callback_query.message.chat.id, callback_query.message.id)
        except MessageIdInvalid:
            pass
        except Exception as e:
            logger.warning(f"Failed to delete expired menu message for user {user_id}: {e}")
        clear_active_video_message(user_id)
        await client.send_message(chat_id, "Your menu has expired. Please click '🎞️ Get Video' to get a new one. ⏰")
        return

    if current_active_tracked_message and current_active_tracked_message.get('message_id') != callback_query.message.id:
        logger.warning(f"User {user_id} clicked old menu button. Callback Message ID: {callback_query.message.id}, Active Menu ID: {current_active_tracked_message.get('message_id')}")
        await callback_query.answer("This menu is outdated. Please use the latest one. 🔄", show_alert=True)
        # No need to delete message here, it will be handled by cleanup_expired_menus or next send_and_replace_message
        return

    # Send "Please wait" message before fetching video/menu
    temp_msg = await client.send_message(chat_id, "⏳ Please wait, almost done... ✨")

    if category_name not in get_categories():
        logger.warning(f"User {user_id} selected invalid category '{category_name}'.")
        await callback_query.answer("Category not found. Try again! 🧐", show_alert=True)
        await temp_msg.delete()
        await callback_query.message.edit_text(
            "Category not found. Try another! 🧐",
            reply_markup=category_keyboard()
        )
        return

    user_doc = users_collection.find_one({'user_id': user_id})
    last_viewed_uuid = user_doc.get('last_viewed_per_category', {}).get(category_name)

    video = None
    if category_name == "default (all)":
        video = get_random_video()
    else:
        if last_viewed_uuid:
            video = get_video_by_uuid(last_viewed_uuid)
            # Ensure the last viewed video still matches the category and is valid
            if not video or video.get('category') != category_name or video.get('banned') or not video.get('sequence_number'):
                logger.warning(f"Last viewed video {last_viewed_uuid} for user {user_id} in category {category_name} is no longer valid. Falling back.")
                video = None
                users_collection.update_one(
                    {'user_id': user_id},
                    {'$unset': {f'last_viewed_per_category.{category_name}': ""}}
                )

        if not video:
            video = get_first_video_by_sequence_number(category_name)

    if not video:
        logger.warning(f"No videos found in category '{category_name}' for user {user_id}.")
        await callback_query.answer("No videos in this category. Try another! 😔", show_alert=True)
        try:
            await temp_msg.delete()
        except Exception:
            pass
        await callback_query.message.edit_text(
            "No videos in this category. Try another! 😔",
            reply_markup=category_keyboard()
        )
        return

    sent_success, sent_message_or_error = await send_and_replace_message(
        client,
        chat_id,
        message_id_to_edit_or_delete=temp_msg.id,
        new_message_type="video",
        video_data=video,
        reply_markup=video_nav_keyboard(video['uuid'], category_name, user_id, is_saved=False), # Not from saved_videos path
        force_new_message=True # Force a new message for a clean transition from category menu
    )

    if sent_success:
        if category_name != "default (all)":
            if used_weekly_cat_quota:
                consume_weekly_free_quota(user_id, "weekly_cat_changes")
            else:
                record_gate_consumption("on_category_click", user_id)
        record_gate_consumption("on_daily_limit_hit", user_id)
        if category_name == "default (all)":
            user_session_history[user_id] = {'videos': [video['uuid']], 'position': 0, 'is_get_video': True}
        else:
            user_session_history[user_id] = {'category': category_name, 'videos': [video['uuid']], 'position': 0, 'is_get_video': False}
        save_history(user_id, video['uuid'], category_name)
        await callback_query.answer()
        # If the original message was the category selection, delete it
        if callback_query.message.id != temp_msg.id:
            try:
                await client.delete_messages(chat_id, callback_query.message.id)
            except MessageIdInvalid:
                pass
            except Exception as e:
                logger.warning(f"Failed to delete original category selection message {callback_query.message.id}: {e}")
    else:
        logger.error(f"User {user_id} failed to send video after category selection: {sent_message_or_error}. Clearing active video message.")
        await callback_query.answer("❌ Failed to load video. Please try again.😥", show_alert=True)
        clear_active_video_message(user_id)
        await temp_msg.delete()

# Rejection Reasons Mapping
REJECTION_REASONS = {
    "1": "Low Quality",
    "2": "Duplicate",
    "3": "Wrong Content",
    "4": "Broken/Short",
    "5": "Other"
}

@bot.on_callback_query(filters.regex(r"^adm_appr_(.+)$"))
async def admin_approve_callback(client: Client, callback_query: CallbackQuery):
    """Handles the initial 'Approve' click by admin, prompting for category."""
    user_id = callback_query.from_user.id
    if not is_admin(user_id):
        await callback_query.answer("❌ Not authorized.", show_alert=True)
        return

    upload_id = callback_query.data[9:]
    upload_data = pending_uploads_collection.find_one({"upload_id": upload_id})
    if not upload_data:
        await callback_query.answer("❌ Upload data not found.", show_alert=True)
        return

    if upload_data['status'] != "pending":
        await callback_query.answer(f"❌ This upload has already been {upload_data['status']}.", show_alert=True)
        return

    categories = get_categories(for_admin_use=True)
    buttons = []
    row = []
    for i, cat in enumerate(categories):
        # Prevent 64-byte limit by sending category index instead of raw base64 string
        row.append(InlineKeyboardButton(f"🗂️ {cat}", callback_data=f"apr_cat_{upload_id}_{i}"))
        if (i + 1) % 2 == 0:
            buttons.append(row)
            row = []
    if row:
        buttons.append(row)

    buttons.append([InlineKeyboardButton("❌ Cancel", callback_data=f"apr_cancel_{upload_id}")])

    await callback_query.message.edit_reply_markup(reply_markup=InlineKeyboardMarkup(buttons))
    await callback_query.answer("Select a category for this video.")

@bot.on_callback_query(filters.regex(r"^apr_cat_(.+?)_(.+)$"))
async def admin_final_approve_callback(client: Client, callback_query: CallbackQuery):
    """Finalizes approval after category selection."""
    user_id = callback_query.from_user.id
    if not is_admin(user_id):
        await callback_query.answer("❌ Not authorized.", show_alert=True)
        return

    match = re.match(r"^apr_cat_(.+?)_(.+)$", callback_query.data)
    upload_id = match.group(1)
    category_repr = match.group(2)

    categories = get_categories(for_admin_use=True)
    if category_repr.isdigit():
        idx = int(category_repr)
        if idx < len(categories):
            category = categories[idx]
        else:
            await callback_query.answer("❌ Invalid category selection.", show_alert=True)
            return
    else:
        category = b64_to_str(category_repr)

    upload_data = pending_uploads_collection.find_one({"upload_id": upload_id})
    if not upload_data or upload_data['status'] != "pending":
        await callback_query.answer("❌ Error: Already processed or not found.", show_alert=True)
        return

    # 1. Move to Main Media Collection
    if not DATA_CHANNEL_ID:
        await callback_query.answer("❌ Data channel not set. Cannot approve.", show_alert=True)
        return

    try:
        # Copy to data channel officially with robust fallback to send_video
        caption_to_use = upload_data.get('caption') or f"Category: {category}"
        if upload_data.get('forward_info'):
            caption_to_use += f"\n\n📩 Forwarded From: {upload_data['forward_info']}"
        try:
            sent_video = await client.copy_message(
                chat_id=DATA_CHANNEL_ID,
                from_chat_id=upload_data['user_id'],
                message_id=upload_data['message_id_in_user_chat'],
                caption=caption_to_use
            )
        except Exception as copy_err:
            logger.warning(f"copy_message failed for upload approval: {copy_err}. Retrying with direct send_video...")
            sent_video = await client.send_video(
                chat_id=DATA_CHANNEL_ID,
                video=upload_data['file_id'],
                caption=caption_to_use,
                supports_streaming=True
            )

        # Get next sequence number
        last_video = media_collection.find_one({'category': category}, sort=[('sequence_number', DESCENDING)])
        next_seq = (last_video['sequence_number'] + 1) if last_video and 'sequence_number' in last_video else 1

        video_uuid = str(uuid.uuid4())
        media_doc = {
            "uuid": video_uuid,
            "file_id": sent_video.video.file_id,
            "file_unique_id": upload_data['file_unique_id'],
            "category": category,
            "timestamp": get_current_time(),
            "sequence_number": next_seq,
            "message_id": sent_video.id,
            "banned": False,
            "custom_caption": upload_data.get('caption'),
            "media_group_id": upload_data.get('media_group_id'),
            "forward_info": upload_data.get('forward_info')
        }
        media_collection.insert_one(media_doc)
        invalidate_category_count_cache(category)

        # 2. Grant Reward (Token)
        # Fetch updated user stats first
        user_doc = users_collection.find_one_and_update(
            {'user_id': upload_data['user_id']},
            {'$inc': {'upload_stats.approved_count': 1}},
            return_document=ReturnDocument.AFTER
        )
        approved_count = user_doc.get('upload_stats', {}).get('approved_count', 1) if user_doc else 1

        min_req = UPLOAD_CONFIG.get('min_upload_count', 1)
        token_threshold_met = (approved_count % min_req == 0) if min_req > 0 else True

        reward_duration_hours = 0

        if token_threshold_met:
            # Check for milestone rewards first
            if UPLOAD_CONFIG.get('milestones_enabled'):
                milestones = UPLOAD_CONFIG.get('milestones', {})
                count_str = str(approved_count)
                if count_str in milestones:
                    reward_duration_hours = float(milestones[count_str])

            # Fallback to base reward if no milestone hit
            if reward_duration_hours == 0:
                reward_duration_hours = UPLOAD_CONFIG.get('reward_tokens_hours', 2.0)

            if reward_duration_hours > 0:
                reward_duration_sec = int(reward_duration_hours * 3600)
                add_token(upload_data['user_id'], duration_seconds=reward_duration_sec, is_admin_granted=False)

        # 3. Handle Temp Scrolls (Convert to Permanent)
        scroll_reward = 0
        if user_doc and 'temp_scrolls' in user_doc:
            for s in user_doc['temp_scrolls']:
                if s.get('upload_id') == upload_id:
                    scroll_reward = s.get('amount', 0)
                    break

        users_collection.update_one(
            {'user_id': upload_data['user_id']},
            {
                '$pull': {'temp_scrolls': {'upload_id': upload_id}},
                '$inc': {'upload_stats.pending_count': -1, 'permanent_scrolls': scroll_reward}
            }
        )

        # 4. Update Pending Record
        pending_uploads_collection.update_one(
            {"upload_id": upload_id},
            {"$set": {"status": "approved", "reviewed_by": user_id, "reviewed_at": datetime.now(timezone.utc), "category": category}}
        )

        # 5. Notify User
        try:
            video_share_link = f"https://t.me/{get_bot_username_clean()}?start=video_{video_uuid}_{upload_data['user_id']}"
            reward_text = ""
            goal_reached_header = ""
            if token_threshold_met and reward_duration_hours > 0:
                goal_reached_header = "🎯 <b>Goal Reached! Special Reward Unlocked!</b> 🎊\n\n"
                reward_text = f"Reward: <b>{reward_duration_hours} hours</b> of general access token added to your bank! 🎁\n"
            elif not token_threshold_met:
                more_needed = min_req - (approved_count % min_req)
                reward_text = f"Progress: <b>{approved_count}</b> total approvals. Need <b>{more_needed} more</b> videos approved to get your next reward! 🚀\n"
            elif UPLOAD_CONFIG.get('milestones_enabled'):
                reward_text = f"Progress: <b>{approved_count}</b> total approvals. Keep going to reach the next milestone! 🚀\n"

            approval_message, approval_kb = await get_message(
                "upload_approved",
                goal_header=goal_reached_header,
                category=html.escape(str(category)),
                reward_text=reward_text,
                video_share_link=html.escape(video_share_link),
            )

            try:
                await client.send_message(
                    upload_data['user_id'],
                    approval_message,
                    reply_markup=approval_kb,
                    reply_to_message_id=upload_data.get('message_id_in_user_chat')
                )
            except RPCError:
                # Fallback to direct send if user deleted original message / reply_to fails
                await client.send_message(
                    upload_data['user_id'],
                    approval_message,
                    reply_markup=approval_kb
                )

            # Update original confirmation message
            if upload_data.get('confirmation_message_id'):
                try:
                    await client.edit_message_text(
                        chat_id=upload_data['user_id'],
                        message_id=upload_data['confirmation_message_id'],
                        text="✅ **Your contribution was approved!** Thank you! ❤️"
                    )
                except Exception:
                    pass
        except Exception as e:
            logger.warning(f"Failed to notify user {upload_data['user_id']} of approval: {e}")

        await callback_query.message.edit_text(f"✅ Upload Approved!\nCategory: {category}\nReviewed by: {user_id}")
        await callback_query.answer("Upload approved successfully!")

    except Exception as e:
        logger.error(f"Approval error for upload {upload_id}: {e}", exc_info=True)
        await callback_query.answer("❌ An error occurred during approval.", show_alert=True)

@bot.on_callback_query(filters.regex(r"^adm_rejc_(.+)$"))
async def admin_reject_callback(client: Client, callback_query: CallbackQuery):
    """Handles the 'Reject' click by admin, prompting for reason."""
    user_id = callback_query.from_user.id
    if not is_admin(user_id):
        await callback_query.answer("❌ Not authorized.", show_alert=True)
        return

    upload_id = callback_query.data[9:]
    upload_data = pending_uploads_collection.find_one({"upload_id": upload_id})
    if not upload_data or upload_data['status'] != "pending":
        await callback_query.answer("❌ Already processed or not found.", show_alert=True)
        return

    buttons = []
    # Avoid 64-byte limits by mapping reasons to small numeric keys
    for k, reason_text in REJECTION_REASONS.items():
        buttons.append([InlineKeyboardButton(reason_text, callback_data=f"rej_res_{upload_id}_{k}")])

    buttons.append([InlineKeyboardButton("❌ Cancel", callback_data=f"apr_cancel_{upload_id}")])

    await callback_query.message.edit_reply_markup(reply_markup=InlineKeyboardMarkup(buttons))
    await callback_query.answer("Select a reason for rejection.")

@bot.on_callback_query(filters.regex(r"^rej_res_(.+?)_(.+)$"))
async def admin_final_reject_callback(client: Client, callback_query: CallbackQuery):
    """Finalizes rejection after reason selection."""
    user_id = callback_query.from_user.id
    if not is_admin(user_id):
        await callback_query.answer("❌ Not authorized.", show_alert=True)
        return

    match = re.match(r"^rej_res_(.+?)_(.+)$", callback_query.data)
    upload_id = match.group(1)
    reason_key = match.group(2)
    reason = REJECTION_REASONS.get(reason_key, "Other")

    upload_data = pending_uploads_collection.find_one({"upload_id": upload_id})
    if not upload_data or upload_data['status'] != "pending":
        await callback_query.answer("❌ Already processed or not found.", show_alert=True)
        return

    # 1. Update Pending Record
    pending_uploads_collection.update_one(
        {"upload_id": upload_id},
        {"$set": {"status": "rejected", "reviewed_by": user_id, "reviewed_at": datetime.now(timezone.utc), "review_reason": reason}}
    )

    # 2. Update User Stats & Remove Temp Scrolls
    users_collection.update_one(
        {'user_id': upload_data['user_id']},
        {
            '$pull': {'temp_scrolls': {'upload_id': upload_id}},
            '$inc': {'upload_stats.pending_count': -1}
        }
    )

    # 3. Notify User
    try:
        rejection_message, rejection_kb = await get_message("upload_rejected", reason=html.escape(str(reason)))
        try:
            await client.send_message(
                upload_data['user_id'],
                rejection_message,
                reply_markup=rejection_kb,
                reply_to_message_id=upload_data.get('message_id_in_user_chat')
            )
        except RPCError:
            # Fallback to direct send if user deleted original message / reply_to fails
            await client.send_message(
                upload_data['user_id'],
                rejection_message,
                reply_markup=rejection_kb
            )

        if upload_data.get('confirmation_message_id'):
            try:
                await client.edit_message_text(
                    chat_id=upload_data['user_id'],
                    message_id=upload_data['confirmation_message_id'],
                    text=f"❌ **Your contribution was not approved.** (Reason: {reason})"
                )
            except Exception:
                pass
    except Exception as e:
        logger.warning(f"Failed to notify user {upload_data['user_id']} of rejection: {e}")

    await callback_query.message.edit_text(f"❌ Upload Rejected!\nReason: {reason}\nReviewed by: {user_id}")
    await callback_query.answer("Upload rejected.")

@bot.on_callback_query(filters.regex(r"^apr_cancel_(.+)$"))
async def admin_cancel_review_callback(client: Client, callback_query: CallbackQuery):
    """Cancels the approve/reject flow and returns to main buttons."""
    user_id = callback_query.from_user.id
    if not is_admin(user_id):
        return

    upload_id = callback_query.data[11:]

    reply_markup = InlineKeyboardMarkup([
        [
            InlineKeyboardButton("✅ Approve", callback_data=f"adm_appr_{upload_id}"),
            InlineKeyboardButton("❌ Reject", callback_data=f"adm_rejc_{upload_id}")
        ]
    ])
    await callback_query.message.edit_reply_markup(reply_markup=reply_markup)
    await callback_query.answer("Cancelled.")

@bot.on_callback_query(filters.regex(r"^view_saved_cat_(.+)$"))
async def view_saved_category_callback(client: Client, callback_query: CallbackQuery):
    """Handles selection of a specific category within the 'Saved Videos' menu."""
    user_id = callback_query.from_user.id
    chat_id = callback_query.message.chat.id
    # Changed: Decode category name from callback data
    selected_category = b64_to_str(callback_query.data[15:])
    logger.info(f"User {user_id} selected saved category: {selected_category}.")

    if not await _ensure_membership_and_rate(
        client, user_id, chat_id, callback_query=callback_query,
        fsub_alert="You must join our channel first!", check_rate=False
    ):
        return

    if not await check_gate_requirement(
        "on_saved_videos_click", client, user_id, chat_id,
        callback_query=callback_query, message_obj=callback_query.message,
        free_limit=1,
        extra_ctx={"gate_reason": "saved_videos"},
    ):
        return

    if not await _ensure_membership_and_rate(
        client, user_id, chat_id, callback_query=callback_query,
        rate_msg="⚠️ Browse too quickly. Wait 1 min. ⏳", notify_premium=False
    ):
        return

    if not await _check_active_menu_state(client, user_id, callback_query, check_outdated=False):
        return

    user_doc = users_collection.find_one({'user_id': user_id})
    bookmarked_videos = user_doc.get('bookmarked_videos', [])

    # Filter bookmarks for the selected category and sort by bookmarked_at
    filtered_saved_videos = []
    for bookmark in bookmarked_videos:
        video_data = get_video_by_uuid(bookmark['uuid'])
        if video_data and video_data.get('category') == selected_category:
            filtered_saved_videos.append(bookmark)

    filtered_saved_videos.sort(key=lambda x: x.get('bookmarked_at', datetime.min.replace(tzinfo=timezone.utc)))

    if not filtered_saved_videos:
        await callback_query.answer(f"You haven't saved any videos from the '{html.escape(selected_category)}' category yet. ❤️", show_alert=True)
        # Re-show the saved categories menu
        await send_and_replace_message(
            client,
            chat_id,
            message_id_to_edit_or_delete=callback_query.message.id,
            new_message_type="text",
            text_content="🗂️ <b>Select a Category from your Saved Videos:</b>",
            reply_markup=saved_category_keyboard(user_id)
        )
        return

    # Get the first video in this specific saved category
    first_saved_video_uuid = filtered_saved_videos[0]['uuid']
    video_to_display = get_video_by_uuid(first_saved_video_uuid)

    if not video_to_display:
        await callback_query.answer("The first video in this saved category was not found. It may have been removed. 😔", show_alert=True)
        # Clean up the invalid bookmark
        users_collection.update_one(
            {'user_id': user_id},
            {'$pull': {'bookmarked_videos': {'uuid': first_saved_video_uuid}}}
        )
        # Re-show the saved categories menu
        await send_and_replace_message(
            client,
            chat_id,
            message_id_to_edit_or_delete=callback_query.message.id,
            new_message_type="text",
            text_content="🗂️ <b>Select a Category from your Saved Videos:</b>",
            reply_markup=saved_category_keyboard(user_id)
        )
        return

    # MODIFIED: Changed force_new_message to True for a robust transition
    sent_success, sent_message_or_error = await send_and_replace_message(
        client,
        chat_id,
        message_id_to_edit_or_delete=callback_query.message.id,
        new_message_type="video",
        video_data=video_to_display,
        reply_markup=video_nav_keyboard(video_to_display['uuid'], selected_category, user_id, is_saved=True),
        force_new_message=True
    )

    if sent_success:
        record_gate_consumption("on_saved_videos_click", user_id)
        user_session_history[user_id] = {'category': selected_category, 'videos': [video_to_display['uuid']], 'position': 0, 'is_get_video': False, 'is_saved': True}
        save_history(user_id, video_to_display['uuid'], selected_category)
        await callback_query.answer()
        logger.info(f"User {user_id} viewed first saved video {video_to_display['uuid']} in category {selected_category}.")
    else:
        await callback_query.answer("❌ Failed to load video. Please try again.😥", show_alert=True)
        clear_active_video_message(user_id)


async def _handle_video_reaction(
    client: Client,
    callback_query: CallbackQuery,
    video_uuid: str,
    category_override: str | None,
    is_saved: bool,
    is_like: bool,
):
    """Shared handler for Like/Dislike inline reactions across category and default menus."""
    user_id = callback_query.from_user.id
    if not await check_gate_requirement(
        "on_daily_limit_hit", client, user_id, callback_query.message.chat.id,
        callback_query=callback_query, message_obj=callback_query.message,
        current_video_uuid=video_uuid
    ):
        return

    popup = "You liked this video! ❤️" if is_like else "You disliked this video! 💔"
    try:
        users_collection.update_one(
            {'user_id': user_id},
            {'$set': {f'ratings.{video_uuid}': "like" if is_like else "dislike"}},
            upsert=True
        )
        await callback_query.answer(popup, show_alert=False)

        video_data = get_video_by_uuid(video_uuid)
        if not video_data:
            return

        category = category_override if category_override is not None else video_data.get('category')
        _, current_position, total_videos = get_video_and_position(
            video_uuid, category, is_saved, user_id
        )

        new_caption = await build_video_caption(
            chat_id=callback_query.message.chat.id,
            video_data=video_data,
            current_position=current_position,
            total_videos=total_videos,
            is_batch=False,
            is_saved=is_saved,
            is_shared=False,
        )

        await client.edit_message_caption(
            chat_id=callback_query.message.chat.id,
            message_id=callback_query.message.id,
            caption=new_caption,
            reply_markup=callback_query.message.reply_markup
        )
        raise StopPropagation
    except StopPropagation:
        raise
    except Exception as e:
        logger.error(f"User {user_id} failed in video reaction handler: {e}", exc_info=True)
        await callback_query.answer("❌ Failed to register reaction.", show_alert=True)


@bot.on_callback_query(filters.regex(r"^(dislike|like)\|(.+)\|"))
async def interaction_callback(client: Client, callback_query: CallbackQuery):
    """Handles 'Like' and 'Dislike' video callbacks in-place by adjusting rating."""
    parts = callback_query.data.split('|')
    is_saved = bool(int(parts[3])) if len(parts) >= 4 else False
    await _handle_video_reaction(
        client, callback_query, parts[1],
        category_override=None, is_saved=is_saved,
        is_like=callback_query.data.startswith("like")
    )

async def _check_nav_gate(
    client: Client,
    user_id: int,
    chat_id: int,
    callback_query: CallbackQuery,
    is_next: bool,
    current_uuid: str,
    session: dict | None,
) -> bool:
    """Shared daily/access gate check for Next and Previous video navigation."""
    limit = get_cfg_int("GETVIDEO_MIN_ACCESS_LIMIT", 2) if session and session.get('is_get_video') else get_cfg_int("CATEGORY_MIN_ACCESS_LIMIT", 1)
    if is_next:
        return await check_gate_requirement(
            "on_daily_limit_hit", client, user_id, chat_id,
            callback_query=callback_query, message_obj=callback_query.message,
            free_limit=limit
        )
    is_within_session = session and session['position'] > 0
    if is_within_session:
        return True
    return await check_gate_requirement(
        "on_daily_limit_hit", client, user_id, chat_id,
        callback_query=callback_query, message_obj=callback_query.message,
        free_limit=limit, current_video_uuid=current_uuid
    )


async def _send_and_record_nav_video(
    client: Client,
    chat_id: int,
    callback_query: CallbackQuery,
    user_id: int,
    video: dict,
    category: str,
    is_next: bool,
    session: dict | None,
    is_saved: bool = False,
) -> bool:
    """Send/replace the navigated video message and record gate + session history."""
    sent_success, _ = await send_and_replace_message(
        client,
        chat_id,
        message_id_to_edit_or_delete=callback_query.message.id,
        new_message_type="video",
        video_data=video,
        reply_markup=video_nav_keyboard(video['uuid'], category, user_id, is_saved=is_saved),
        force_new_message=False
    )
    if sent_success:
        def _record_nav_sync():
            if is_next and not is_saved:
                record_gate_consumption("on_daily_limit_hit", user_id)
            save_history(user_id, video['uuid'], category)
        await _db_to_thread(_record_nav_sync)
        if is_next and not is_saved:
            if session:
                if video['uuid'] not in session['videos']:
                    session['videos'].append(video['uuid'])
                session['position'] = session['videos'].index(video['uuid'])
        elif session:
            if is_next and video['uuid'] not in session['videos']:
                session['videos'].append(video['uuid'])
            try:
                session['position'] = session['videos'].index(video['uuid'])
            except ValueError:
                pass
        _touch_user_session(user_id)
        await callback_query.answer()
        return True
    return False


@bot.on_callback_query(filters.regex(r"^(next|prev)\|(.+)\|")) # Updated regex to capture is_saved flag
@_with_req_cache
async def navigate_video(client: Client, callback_query: CallbackQuery):
    """Handles 'Next' and 'Previous' video navigation."""
    user_id = callback_query.from_user.id

    # --- Processing Lock to prevent race conditions ---
    if user_id in processing_navigation_lock:
        await callback_query.answer("don't spam again", show_alert=True)
        return
    processing_navigation_lock.add(user_id)
    # --- End Processing Lock ---

    try:
        chat_id = callback_query.message.chat.id
        # Parse callback data: action (next/prev), current_uuid, [category], is_saved_flag
        parts = callback_query.data.split('|')

        if len(parts) == 4:
            action, current_uuid, category_payload, is_saved_flag_str = parts
            category = "default (all)" if category_payload == "def" else b64_to_str(category_payload)
            is_saved = bool(int(is_saved_flag_str))
        elif len(parts) == 3:
            action, current_uuid, is_saved_flag_str = parts
            is_saved = bool(int(is_saved_flag_str))
            # Retrieve category from database as it's no longer in the callback to save space
            video_doc = await _db_to_thread(get_video_by_uuid, current_uuid)
            if not video_doc:
                await callback_query.answer("Video not found. It might have been removed. 😔", show_alert=True)
                return
            category = video_doc.get('category')
        else:
            logger.error(f"Invalid callback data for navigate_video: {callback_query.data}")
            await callback_query.answer("Invalid request. Please try again.", show_alert=True)
            return

        logger.info(f"User {user_id} requested {action} video in category '{category}', is_saved: {is_saved}.")

        if not await _ensure_membership_and_rate(
            client, user_id, chat_id, callback_query=callback_query, check_rate=False
        ):
            return

        # Saved Videos remains strictly token-gated; non-saved videos use free scrolls/daily views or tokens
        session = user_session_history.get(user_id)
        if is_saved:
            if not await check_gate_requirement(
                "on_saved_videos_click", client, user_id, chat_id,
                callback_query=callback_query, message_obj=callback_query.message,
                current_video_uuid=current_uuid,
                extra_ctx={"gate_reason": "saved_videos"},
            ):
                return
        elif not await _check_nav_gate(client, user_id, chat_id, callback_query, action == "next", current_uuid, session):
            return

        try:
            if await is_rate_limited(user_id):
                await callback_query.answer("⚠️ Browse too quickly. Wait 1 min. ⏳", show_alert=True)
                logger.warning(f"User {user_id} hit rate limit in navigate_video.")
                return

            if not await _check_active_menu_state(client, user_id, callback_query, delete_on_outdated=False):
                return

            # --- MODIFICATION: Check for last video ---
            if action == "next":
                _, current_pos, total_videos = await _db_to_thread(
                    get_video_and_position, current_uuid, category, is_saved, user_id
                )
                if total_videos > 0 and current_pos >= total_videos:
                    popup_text, _ = await get_message("end_of_list_popup")
                    await callback_query.answer(popup_text[:200], show_alert=True)
                    return
            # --- END MODIFICATION ---

            video = None
            if action == "prev" and session and session['position'] > 0:
                # Use session history for Previous
                prev_uuid = session['videos'][session['position'] - 1]
                video = await _db_to_thread(get_video_by_uuid, prev_uuid)

            if not video:
                if is_saved:
                    if action == "next":
                        video = await _db_to_thread(get_next_saved_video_chronological, user_id, current_uuid, category)
                    elif action == "prev":
                        video = await _db_to_thread(get_previous_saved_video_chronological, user_id, current_uuid, category)

                    if not video: # This should not be hit if the check above is correct, but as a fallback.
                        await callback_query.answer("No more saved videos in this category. ❤️", show_alert=True)
                        return

                else: # Not a saved video, use regular chronological navigation based on sequence_number
                    cats_list = await _db_to_thread(get_categories)
                    if category not in cats_list:
                        logger.warning(f"User {user_id} used invalid category '{category}' for navigation (non-saved).")
                        await callback_query.answer("Category not found. Try 'Change Category'! 🧐", show_alert=True)
                        return

                    if action == "next":
                        video = await _db_to_thread(get_next_video_chronological, current_uuid, category)
                    elif action == "prev":
                        video = await _db_to_thread(get_previous_video_chronological, current_uuid, category)

                    if not video: # This case should ideally not be hit with looping logic, but as a fallback.
                        await callback_query.answer(f"No more {action} videos in this category. Try another! 😔", show_alert=True)
                        return

            # Call send_and_replace_message. It will handle broken videos and recursive retries.
            if await _send_and_record_nav_video(
                client, chat_id, callback_query, user_id, video, category,
                is_next=(action == "next"), session=session, is_saved=is_saved
            ):
                logger.info(f"User {user_id} navigated to {action} video {video['uuid']} in category {category}.")
            else:
                logger.error(f"User {user_id} failed to send {action} video. Clearing active video message.")
                await callback_query.answer(f"❌ Failed to load {action} video. Please try again. 😥", show_alert=True)
                clear_active_video_message(user_id)
        except Exception as e:
            logger.error(f"User {user_id} error in navigate_video ({action}): {e}", exc_info=True)
            await callback_query.answer(
                "An unexpected error occurred. Try again. 🤷‍♀️",
                show_alert=True
            )
    finally:
        # Ensure the lock is always released
        if user_id in processing_navigation_lock:
            processing_navigation_lock.remove(user_id)


@bot.on_callback_query(filters.regex(r"^(dislike_default|like_default)\|(.+)$"))
async def interaction_default_callback(client: Client, callback_query: CallbackQuery):
    """Handles 'Like' and 'Dislike' for default category in-place by adjusting rating."""
    video_uuid = callback_query.data.split('|')[1]
    await _handle_video_reaction(
        client, callback_query, video_uuid,
        category_override="default (all)", is_saved=False,
        is_like=callback_query.data.startswith("like_default")
    )

@bot.on_callback_query(filters.regex(r"^(next_default|prev_default)\|(.+)$"))
@_with_req_cache
async def navigate_default_category(client: Client, callback_query: CallbackQuery):
    """Handles 'Next' and 'Previous' for the 'default (all)' category."""
    user_id = callback_query.from_user.id
    action, current_uuid = callback_query.data.split('|', 1)

    if user_id in processing_navigation_lock:
        await callback_query.answer("don't spam again", show_alert=True)
        return
    processing_navigation_lock.add(user_id)

    try:
        chat_id = callback_query.message.chat.id
        logger.info(f"User {user_id} requested {action} in 'default (all)' category.")

        if not await _ensure_membership_and_rate(
            client, user_id, chat_id, callback_query=callback_query, check_rate=False, notify_premium=False
        ):
            return

        if not await _check_active_menu_state(client, user_id, callback_query, delete_on_outdated=True):
            return

        session = user_session_history.get(user_id)
        if not await _check_nav_gate(client, user_id, chat_id, callback_query, action == "next_default", current_uuid, session):
            return
        if not session:
            if action == "next_default":
                # Auto-recover in-memory Get Video session seamlessly (e.g. after bot restart)
                session = {'videos': [current_uuid], 'position': 0, 'is_get_video': True}
                user_session_history[user_id] = session
            else:
                await callback_query.answer("No previous video in this session. Tap ⏩ Next Video or '🎞️ Get Video'!", show_alert=True)
                return

        video = None
        new_pos = session['position']
        appended_uuid = None
        if action == "next_default":
            new_pos = session['position'] + 1
            if new_pos >= len(session['videos']):
                def _fetch_next_default():
                    cur_v = get_video_by_uuid(current_uuid)
                    cur_cat = cur_v.get('category') if cur_v else None
                    return get_random_video_from_different_category(cur_cat)
                new_video = await _db_to_thread(_fetch_next_default)
                if new_video:
                    appended_uuid = new_video['uuid']
                    video = new_video
                else:
                    await callback_query.answer("No more videos available.", show_alert=True)
                    return
            else:
                video = await _db_to_thread(get_video_by_uuid, session['videos'][new_pos])

        elif action == "prev_default":
            if session['position'] > 0:
                new_pos = session['position'] - 1
                video = await _db_to_thread(get_video_by_uuid, session['videos'][new_pos])
            else:
                await callback_query.answer("You are at the beginning of your history.", show_alert=True)
                return

        if not video:
            await callback_query.answer("The next video is unavailable.", show_alert=True)
            return

        if await _send_and_record_nav_video(
            client, chat_id, callback_query, user_id, video, "default (all)",
            is_next=(action == "next_default"), session=None, is_saved=False
        ):
            if appended_uuid and appended_uuid not in session['videos']:
                session['videos'].append(appended_uuid)
            session['position'] = new_pos
        else:
            await callback_query.answer()

    except Exception as e:
        logger.error(f"Error in navigate_default_category for user {user_id}: {e}", exc_info=True)
        await callback_query.answer("An error occurred.", show_alert=True)
    finally:
        if user_id in processing_navigation_lock:
            processing_navigation_lock.remove(user_id)


@bot.on_callback_query(filters.regex(r"^(next_batch|prev_batch)\|(.+)\|(\d+)$"))
@_with_req_cache
async def navigate_batch_video(client: Client, callback_query: CallbackQuery):
    """Handles 'Next' and 'Previous' for batch video menus."""
    user_id = callback_query.from_user.id
    action, batch_id, current_index_str = callback_query.data.split('|')
    current_index = int(current_index_str)

    active_menu = active_video_message.get(user_id)
    current_uuid = active_menu.get('video_uuid') if active_menu else None
    session = user_session_history.get(user_id)
    is_prev = action == "prev_batch"

    # For batches, "Next" passes through the configurable on_batch_next_click gate.
    if action == "next_batch":
        if not await check_gate_requirement(
            "on_batch_next_click", client, user_id, callback_query.message.chat.id,
            callback_query=callback_query, message_obj=callback_query.message,
            free_limit=None
        ):
            return

    # Allow "Previous" if it's within session history
    if is_prev:
        is_within_session = session and session.get('batch_id') == batch_id and current_index > 0
        if not is_within_session and not await check_gate_requirement(
            "on_batch_next_click", client, user_id, callback_query.message.chat.id,
            callback_query=callback_query, message_obj=callback_query.message,
            free_limit=None, current_video_uuid=current_uuid
        ):
            return

    if user_id in processing_navigation_lock:
        await callback_query.answer("don't spam again", show_alert=True)
        return
    processing_navigation_lock.add(user_id)

    try:
        chat_id = callback_query.message.chat.id
        action, batch_id, current_index_str = callback_query.data.split('|')
        current_index = int(current_index_str)

        logger.info(f"User {user_id} requested {action} in batch '{batch_id}'.")

        if not await check_membership(client, user_id):
            await send_force_subscribe_message(client, user_id)
            return

        def _load_batch_target_sync():
            batch_doc = video_batches_collection.find_one({'batch_id': batch_id})
            if batch_doc:
                uuids = batch_doc.get('video_uuids', [])
            else:
                album_videos = get_album_videos_by_group_id(batch_id)
                uuids = [v['uuid'] for v in album_videos]
            return uuids

        video_uuids = await _db_to_thread(_load_batch_target_sync)
        if not video_uuids:
            await callback_query.answer("This batch is no longer available.", show_alert=True)
            return
        total_videos = len(video_uuids)

        # --- MODIFICATION: End of batch reached ---
        if action == "next_batch" and current_index >= total_videos - 1:
            # Delete current player message, switch to main menu, and show popup notification
            try:
                await callback_query.message.delete()
            except Exception:
                pass
            if user_id in user_session_history:
                user_session_history.pop(user_id, None)
            if user_id in active_video_message:
                active_video_message.pop(user_id, None)

            main_kb = await get_main_keyboard(user_id)
            main_text, _ = await get_message("welcome_returning", first_name=callback_query.from_user.first_name)
            await client.send_message(chat_id, main_text, reply_markup=main_kb)
            await callback_query.answer("❌ No more videos to play in this batch. Switching to main menu.", show_alert=True)
            return
        # --- END MODIFICATION ---

        def _pick_batch_video_sync():
            if action == "next_batch":
                idx = current_index + 1
                if idx >= total_videos:
                    idx = 0
            else:
                idx = (current_index - 1 + total_videos) % total_videos
            vid = get_video_by_uuid(video_uuids[idx])
            attempts = 0
            while not vid and attempts < total_videos:
                attempts += 1
                idx = (idx + 1) % total_videos if action == "next_batch" else (idx - 1 + total_videos) % total_videos
                vid = get_video_by_uuid(video_uuids[idx])
            return idx, vid

        new_index, video = await _db_to_thread(_pick_batch_video_sync)

        if not video:
            await callback_query.answer("None of the videos in this collection are currently available.", show_alert=True)
            return

        sent_success, _ = await send_and_replace_message(
            client, chat_id, callback_query.message.id, "video", video_data=video,
            reply_markup=video_nav_keyboard(video['uuid'], video['category'], user_id, is_batch=True, batch_id=batch_id, batch_index=new_index),
            force_new_message=False, is_batch=True, batch_id=batch_id, batch_index=new_index
        )
        if sent_success:
            if action == "next_batch":
                await _db_to_thread(record_gate_consumption, "on_batch_next_click", user_id)
            if session and session.get('batch_id') == batch_id:
                if video['uuid'] not in session['videos']:
                    session['videos'].append(video['uuid'])
                session['position'] = session['videos'].index(video['uuid'])
        # DO NOT save history for batch videos
        await callback_query.answer()

    except Exception as e:
        logger.error(f"Error in navigate_batch_video for user {user_id}: {e}", exc_info=True)
        await callback_query.answer("An error occurred.", show_alert=True)
    finally:
        if user_id in processing_navigation_lock:
            processing_navigation_lock.remove(user_id)

@bot.on_callback_query(filters.regex(r"^change_cat$"))
@_with_req_cache
async def change_category(client: Client, callback_query: CallbackQuery):
    """Handles 'Change Category' request."""
    user_id = callback_query.from_user.id
    chat_id = callback_query.message.chat.id
    logger.info(f"User {user_id} requested to change category.")

    active_menu = active_video_message.get(user_id)
    current_uuid = active_menu.get('video_uuid') if active_menu else None

    daily_ok, daily_pol = await _db_to_thread(
        _evaluate_gate_policy, "on_daily_limit_hit", user_id, current_video_uuid=current_uuid
    )
    if not daily_ok:
        overlay_ok = await _show_video_gate_overlay(
            client, callback_query, current_uuid,
            notice_text="Daily free limit reached! Unlock access to browse categories.",
            alert_text=daily_pol.get("alert_text") or "🔒 Daily free limit reached!",
            user_id=user_id,
        )
        if not overlay_ok:
            await dispatch_gate_blocked_action(
                client, chat_id, user_id, daily_pol,
                callback_query=callback_query, message_obj=callback_query.message,
            )
        return

    if not await _ensure_membership_and_rate(
        client, user_id, chat_id, callback_query=callback_query, check_rate=False
    ):
        return

    try:
        if not await _check_active_menu_state(client, user_id, callback_query):
            return

        if current_uuid:
            user_session_history.setdefault(user_id, {})['browse_cat_from_uuid'] = current_uuid

        try:
            await client.delete_messages(chat_id, callback_query.message.id)
            logger.info(f"Deleted current video message {callback_query.message.id} for user {user_id} to show category menu.")
            clear_active_video_message(user_id)
        except MessageIdInvalid:
            logger.warning(f"Message {callback_query.message.id} for user {user_id} was already invalid/deleted when changing category.")
            clear_active_video_message(user_id)
        except Exception as e:
            logger.error(f"Failed to delete current video message {callback_query.message.id} for user {user_id} during change category: {e}")

        cats = get_categories()
        if not cats:
            await callback_query.answer("😔 No categories available. Please ask an admin to add some! 🛠️", show_alert=True)
            return

        sent_message = await client.send_message(
            chat_id,
            "🎬 <b>Choose a Category:</b>",
            reply_markup=category_keyboard(back_uuid=current_uuid)
        )
        set_active_video_message(user_id, sent_message.id, chat_id)
        await callback_query.answer()
        logger.info(f"User {user_id} sent new message to show change category menu.")

    except Exception as e:
        logger.error(f"User {user_id} failed to send change category menu: {e}", exc_info=True)
        await callback_query.answer("❌ Something went wrong. Please try again. 🤷‍♀️", show_alert=True)

@bot.on_message(_match_main_kb_label(1) & filters.private)
async def profile_btn(client: Client, message: Message):
    """Handles 'Profile' button click."""
    user_id = message.from_user.id
    logger.info(f"User {user_id} clicked Profile button.")
    if not await check_membership(client, user_id):
        await send_force_subscribe_message(client, user_id)
        return
    try:
        await profile_cmd(client, message)
        logger.info(f"User {user_id}: Profile command triggered from button.")
    except Exception as e:
        logger.error(f"User {user_id} failed to trigger profile command from button: {e}", exc_info=True)
        await handle_error(client, message, e)


@bot.on_callback_query(filters.regex(r"^refer_and_earn_inline$"))
async def refer_and_earn_inline_callback(client: Client, callback_query: CallbackQuery):
    """Handles the inline 'Refer & Earn' button click from token earning options."""
    user_id = callback_query.from_user.id
    logger.info(f"User {user_id} clicked inline Refer & Earn button.")

    if not await check_membership(client, user_id):
        await send_force_subscribe_message(client, user_id)
        return

    create_tracked_task(check_premium_status_and_notify(client, user_id))

    try:
        if await is_rate_limited(user_id):
            await callback_query.answer("⚠️ You're requesting too quickly. Please wait a minute and try again. ⏳", show_alert=True)
            logger.warning(f"User {user_id} hit rate limit in refer_and_earn_inline_callback.")
            return

        ref_link = f"https://t.me/{get_bot_username_clean()}?start=ref_{user_id}"
        ref_bonus = get_cfg_int("REFERRAL_BONUS", 1)
        await _send_ui_panel(
            client, callback_query.message.chat.id, user_id, "refer",
            f"🔗 <b>Share &amp; Earn!</b>\nWhen a new user joins through this link, you'll receive {ref_bonus} token. It's a win-win! 🎉\n\n<code>{html.escape(ref_link)}</code>\n\nShare this link to new users only to get the token! 📢",
            add_close_btn=True, disable_web_page_preview=True,
        )
        await callback_query.answer("Referral link sent! 🎁")
        logger.info(f"User {user_id}: Inline referral link sent successfully.")
    except Exception as e:
        logger.error(f"User {user_id} failed to send inline referral link: {e}", exc_info=True)
        await callback_query.answer("❌ Something went wrong. Please try again. 🤷‍♀️", show_alert=True)



async def send_token_earning_options(
    client: Client, message: Message, is_pending_content: bool = False, extra_ctx: dict = None
):
    """Sends messages to a user detailing how to earn tokens."""
    user_id = message.chat.id
    logger.info(f"User {user_id} is being sent token earning options.")

    if not await check_membership(client, user_id):
        await send_force_subscribe_message(client, user_id)
        return

    wait_msg = None
    try:
        wait_msg = await client.send_message(user_id, "⏳ Preparing your options, please wait...")
        create_tracked_task(check_premium_status_and_notify(client, user_id))

        if await is_rate_limited(user_id):
            await client.send_message(user_id, "⚠️ You're requesting token options too quickly. Please wait a minute and try again. ⏳")
            logger.warning(f"User {user_id} hit rate limit in send_token_earning_options.")
            if wait_msg: await wait_msg.delete()
            return

        text, reply_markup = await _build_unlock_prompt(
            user_id, "token_earning_info", is_pending_content=is_pending_content, extra_ctx=extra_ctx
        )

        await _send_tracked_unlock_message(
            client,
            user_id,
            user_id,
            text,
            reply_markup=reply_markup,
        )
        if wait_msg: await wait_msg.delete()
        logger.info(f"User {user_id}: Token earning options sent.")
    except Exception as e:
        if wait_msg:
            try: await wait_msg.delete()
            except: pass
        logger.error(f"User {user_id} failed to send token earning options: {e}", exc_info=True)
        await handle_error(client, message, e)

@bot.on_callback_query(filters.regex(r"^share_(.+)$"))
async def share_callback(client: Client, callback_query: CallbackQuery):
    """Handles 'Share' video callback to generate a shareable link with user_id."""
    user_id = callback_query.from_user.id
    video_uuid = callback_query.data.split('_', 1)[1]

    if not await check_gate_requirement(
        "on_daily_limit_hit", client, user_id, callback_query.message.chat.id,
        callback_query=callback_query, message_obj=callback_query.message,
        current_video_uuid=video_uuid
    ):
        return

    if not await check_membership(client, user_id):
        await send_force_subscribe_message(client, user_id)
        return

    create_tracked_task(check_premium_status_and_notify(client, user_id))

    try:
        try:
            uuid.UUID(video_uuid)
        except ValueError:
            logger.warning(f"User {user_id} attempted to share with invalid UUID format: {video_uuid}.")
            await callback_query.answer("❌ Invalid video ID. 🐛", show_alert=True)
            return

        share_payload = f"video_{video_uuid}_{user_id}"
        share_link = f"https://t.me/{get_bot_username_clean()}?start={share_payload}"

        await callback_query.answer("Share link generated below! 📤", show_alert=True)
        logger.info(f"User {user_id} requested share link for video {video_uuid}.")

        # Send improved share caption as a SEPARATE message so users can copy it
        share_caption, share_kb = await get_message(
            "share_link_message",
            referral_bonus=get_cfg_int("REFERRAL_BONUS", 1),
            share_link=html.escape(share_link),
        )

        await client.send_message(
            chat_id=callback_query.message.chat.id,
            text=share_caption,
            reply_markup=share_kb
        )
        logger.info(f"User {user_id}: Separate share link message sent.")
    except Exception as e:
        logger.error(f"User {user_id} failed to send separate share link message for video {video_uuid}: {e}", exc_info=True)
        await callback_query.answer("❌ Something went wrong. Please try again. 🤷‍♀️", show_alert=True)

@bot.on_callback_query(filters.regex(r"^valb_(.+)$"))
async def view_album_callback(client: Client, callback_query: CallbackQuery):
    user_id = callback_query.from_user.id
    video_uuid = callback_query.data.split('_', 1)[1]

    video = get_video_by_uuid(video_uuid)
    if not video or not video.get('media_group_id'):
        await callback_query.answer("Collection not found. 😔", show_alert=True)
        return

    media_group_id = video['media_group_id']
    album_videos = get_album_videos_by_group_id(media_group_id)
    video_uuids = [v['uuid'] for v in album_videos]

    try:
        start_index = video_uuids.index(video_uuid)
    except ValueError:
        start_index = 0

    await callback_query.answer("Opening collection... 🍿", show_alert=False)

    str_group_id = str(media_group_id)

    prev_session = user_session_history.get(user_id, {})
    prev_is_get_video = prev_session.get('is_get_video', True)
    prev_category = prev_session.get('category', "default (all)")

    # Initialize batch session in user_session_history
    user_session_history[user_id] = {
        'category': video['category'],
        'videos': video_uuids,
        'position': start_index,
        'is_get_video': False,
        'batch_id': str_group_id,
        'original_video_uuid': video_uuid,
        'original_is_get_video': prev_is_get_video,
        'original_category': prev_category
    }

    target_video = album_videos[start_index]

    await send_and_replace_message(
        client,
        callback_query.message.chat.id,
        message_id_to_edit_or_delete=callback_query.message.id,
        new_message_type="video",
        video_data=target_video,
        reply_markup=video_nav_keyboard(
            target_video['uuid'], target_video['category'], user_id,
            is_batch=True, batch_id=str_group_id, batch_index=start_index
        ),
        force_new_message=False
    )

@bot.on_callback_query(filters.regex(r"^age_yes$"))
async def age_yes_callback(client: Client, callback_query: CallbackQuery):
    """User confirmed they are 18+."""
    user_id = callback_query.from_user.id
    users_collection.update_one({'user_id': user_id}, {'$set': {'age_verified': True}})
    await callback_query.answer("Verification successful! ✅", show_alert=True)
    try:
        await callback_query.message.delete()
    except Exception:
        pass

    user_doc = users_collection.find_one({'user_id': user_id})
    pending_command = user_doc.get('pending_command') if user_doc else None

    # Re-run start command
    mock_msg = callback_query.message
    mock_msg.text = f"/start {pending_command}" if pending_command else "/start"
    mock_msg.from_user = callback_query.from_user
    create_tracked_task(start_cmd(client, mock_msg))

@bot.on_callback_query(filters.regex(r"^age_no$"))
async def age_no_callback(client: Client, callback_query: CallbackQuery):
    """User selected that they are under 18."""
    denied_text, denied_kb = await get_message("age_denied")
    await callback_query.message.edit_text(denied_text, reply_markup=denied_kb)
    await callback_query.answer("You must be 18+ to use this bot.", show_alert=True)

@bot.on_callback_query(filters.regex(r"^age_retry$"))
async def age_retry_callback(client: Client, callback_query: CallbackQuery):
    """User wants to re-attempt age verification after selecting no."""
    user_id = callback_query.from_user.id
    user_doc = users_collection.find_one({'user_id': user_id})
    pending_command = user_doc.get('pending_command') if user_doc else None

    try:
        await callback_query.message.delete()
    except Exception:
        pass

    mock_msg = callback_query.message
    mock_msg.text = f"/start {pending_command}" if pending_command else "/start"
    mock_msg.from_user = callback_query.from_user
    create_tracked_task(start_cmd(client, mock_msg))

@bot.on_callback_query(filters.regex(r"^back_from_share\|(.+)$"))
@_with_req_cache
async def back_from_share_callback(client: Client, callback_query: CallbackQuery):
    """Restores the video navigation menu and caption from share/overlay state."""
    user_id = callback_query.from_user.id
    video_uuid = callback_query.data.split('|')[1]

    if callback_query.message:
        await _delete_tracked_unlock_message(client, callback_query.message.chat.id, user_id)

    video_data = get_video_by_uuid(video_uuid)
    if not video_data:
        await callback_query.answer("Video not found.")
        return

    # Load user session
    session = user_session_history.get(user_id) or {}
    session.pop('browse_cat_from_uuid', None)

    # If they are returning from an album collection batch view, reset batch keys and session history
    if session and 'original_video_uuid' in session:
        orig_is_get_video = session.pop('original_is_get_video', True)
        orig_category = session.pop('original_category', "default (all)")
        session.pop('batch_id', None)
        session.pop('original_video_uuid', None)
        session['videos'] = [video_uuid]
        session['position'] = 0
        session['is_get_video'] = orig_is_get_video
        session['category'] = orig_category

    category_name, is_batch, batch_id, batch_index, is_saved, is_shared_link = _resolve_video_session_context(
        user_id, video_uuid, video_data
    )

    _, current_position, total_videos = get_video_and_position(
        video_uuid, category_name, is_saved, user_id
    )

    # Build back caption via shared dynamic caption builder
    new_caption = await build_video_caption(
        chat_id=user_id,
        video_data=video_data,
        current_position=current_position,
        total_videos=total_videos,
        is_batch=is_batch,
        is_saved=is_saved,
        is_shared=(not is_batch and not is_saved and is_shared_link),
        category_override=category_name,
    )

    # Restore original navigation keyboard
    back_keyboard = video_nav_keyboard(
        video_uuid, category_name, user_id,
        is_saved=is_saved, is_batch=is_batch,
        batch_id=batch_id, batch_index=batch_index,
        is_shared_link=is_shared_link
    )

    if getattr(callback_query.message, "video", None):
        await client.edit_message_caption(
            chat_id=callback_query.message.chat.id,
            message_id=callback_query.message.id,
            caption=new_caption,
            reply_markup=back_keyboard
        )
    else:
        await send_and_replace_message(
            client,
            callback_query.message.chat.id,
            message_id_to_edit_or_delete=callback_query.message.id,
            new_message_type="video",
            video_data=video_data,
            reply_markup=back_keyboard,
            force_new_message=True,
            is_batch=is_batch,
            batch_id=batch_id,
            batch_index=batch_index,
            caption_override=new_caption,
        )
    await callback_query.answer()

async def auto_delete_download(client: Client, chat_id: int, video_message: Message, info_message: Message = None):
    """Automatically deletes the downloaded video after configured delay and notifies the user."""
    delay_sec = get_cfg_int("DOWNLOAD_AUTO_DELETE_SECONDS", 600)
    await asyncio.sleep(delay_sec)
    try:
        msg_ids = [video_message.id]
        if info_message:
            msg_ids.append(info_message.id)
        await client.delete_messages(chat_id, msg_ids)
    except Exception as e:
        logger.warning(f"Failed to delete download messages in auto_delete_download: {e}")
    try:
        prev = _user_autodelete_notice.get(chat_id)
        new_count = (prev['count'] + 1) if prev else 1
        if prev and prev.get('message_id'):
            try:
                await client.delete_messages(chat_id, prev['message_id'])
            except Exception:
                pass
        notice_text, notice_kb = await get_message(
            "download_autodelete_notice",
            delete_minutes=max(1, round(delay_sec / 60)),
            count=new_count,
        )
        if new_count > 1 and "{count}" not in get_msg_entry("download_autodelete_notice").get("text", ""):
            notice_text = f"🗑️ <b>{new_count} downloaded videos have been auto-deleted to protect content privacy.</b>"
        sent_notice = await client.send_message(chat_id, notice_text, reply_markup=notice_kb)
        if sent_notice:
            _user_autodelete_notice[chat_id] = {'message_id': sent_notice.id, 'count': new_count}
    except Exception as e:
        logger.warning(f"Failed to send deletion confirmation message: {e}")

@bot.on_callback_query(filters.regex(r"^download_(.+)$"))
@_with_req_cache
async def download_video_callback(client: Client, callback_query: CallbackQuery):
    """Handles 'Download' video callback gated by the configurable on_download_click policy."""
    user_id = callback_query.from_user.id
    video_uuid = callback_query.data.split('_', 1)[1]
    chat_id = callback_query.message.chat.id

    logger.info(f"User {user_id} requested download for video {video_uuid}.")

    if not await check_membership(client, user_id):
        await send_force_subscribe_message(client, user_id)
        return

    create_tracked_task(check_premium_status_and_notify(client, user_id))

    try:
        dl_policy = get_gate_policy("on_download_click")
        free_dl_limit = get_cfg_int("FREE_DOWNLOADS_PER_WEEK", 0)
        dl_req = dl_policy.get("requirement", "any_token_or_vip")
        dl_passed, dl_eval_policy, has_access_tok, has_wk_dl = await _db_to_thread(
            lambda: (
                *_evaluate_gate_policy("on_download_click", user_id),
                user_can_access_video(user_id),
                has_weekly_free_quota(user_id, "weekly_downloads", free_dl_limit),
            )
        )
        used_weekly_dl_quota = False
        if dl_req != "free" and not has_access_tok and has_wk_dl:
            used_weekly_dl_quota = True
        elif (free_dl_limit <= 0 and dl_req == "free_quota" and not has_access_tok) or not dl_passed:
            overlay_ok = await _show_video_gate_overlay(
                client, callback_query, video_uuid,
                notice_text="Downloading videos requires an active access token.",
                alert_text=dl_eval_policy.get("alert_text") or "🔒 Unlock required to download!",
                user_id=user_id,
            )
            if not overlay_ok:
                await dispatch_gate_blocked_action(
                    client, chat_id, user_id, dl_eval_policy,
                    callback_query=callback_query, message_obj=callback_query.message,
                )
            logger.info(f"User {user_id} blocked from download for video {video_uuid} (overlay={overlay_ok}).")
            return

        video = get_video_by_uuid(video_uuid)
        if not video:
            logger.warning(f"User {user_id} requested download for non-existent video {video_uuid}.")
            await callback_query.answer("Video not found. It might have been removed. 😔", show_alert=True)
            return

        if not DATA_CHANNEL_ID:
            logger.error("DATA_CHANNEL_ID is not set. Cannot download videos.")
            await callback_query.answer("Video storage channel is not configured. Please contact an admin.", show_alert=True)
            return

        auto_delete_enabled = get_cfg_bool("AUTO_DELETE", True)
        if auto_delete_enabled:
            delay_sec = get_cfg_int("DOWNLOAD_AUTO_DELETE_SECONDS", 600)
            dl_caption, _ = await get_message(
                "download_video_caption",
                delete_minutes=max(1, round(delay_sec / 60)),
                delete_seconds=delay_sec,
            )
        else:
            dl_caption = "📥 <b>Download Ready!</b>\n\nSave or forward this video anytime. 🚀"

        file_id_to_send = video['file_id']
        for attempt in range(2):
            try:
                sent_video = await client.send_video(
                    chat_id,
                    video=file_id_to_send,
                    caption=dl_caption,
                    protect_content=False,
                    supports_streaming=True,
                )
                if auto_delete_enabled:
                    create_tracked_task(auto_delete_download(client, chat_id, sent_video))
                if used_weekly_dl_quota:
                    consume_weekly_free_quota(user_id, "weekly_downloads")
                else:
                    record_gate_consumption("on_download_click", user_id)
                await callback_query.answer("Download initiated! 🚀")
                logger.info(f"User {user_id} downloaded video {video_uuid} (attempt {attempt + 1}).")
                break
            except FileReferenceExpired:
                if attempt == 0:
                    logger.warning(f"FileReferenceExpired during download for {video['uuid']}. Attempting self-healing.")
                    try:
                        file_id_to_send = await _refresh_video_file_id(client, video, context=" during download")
                        continue
                    except Exception as heal_e:
                        logger.error(f"Self-healing failed during download for {video['uuid']}: {heal_e}", exc_info=True)
                await callback_query.answer("❌ Failed to send video for download. Please try again later. 😥", show_alert=True)
                return

    except Exception as e:
        logger.error(f"Error handling download for user {user_id}, video {video_uuid}: {e}", exc_info=True)
        await callback_query.answer("❌ Failed to send video for download. Please try again later. 😥", show_alert=True)


@bot.on_callback_query(filters.regex(r"^bookmark_(.+)$"))
@_with_req_cache
async def bookmark_video_callback(client: Client, callback_query: CallbackQuery):
    """Handles 'Bookmark' video callback."""
    user_id = callback_query.from_user.id
    video_uuid = callback_query.data.split('_', 1)[1]

    logger.info(f"User {user_id} requested to bookmark video {video_uuid}.")

    daily_ok, daily_pol = await _db_to_thread(
        _evaluate_gate_policy, "on_daily_limit_hit", user_id, current_video_uuid=video_uuid
    )
    if not daily_ok:
        overlay_ok = await _show_video_gate_overlay(
            client, callback_query, video_uuid,
            notice_text="Daily free limit reached! Unlock access to save videos.",
            alert_text=daily_pol.get("alert_text") or "🔒 Daily free limit reached!",
            user_id=user_id,
        )
        if not overlay_ok:
            await dispatch_gate_blocked_action(
                client, callback_query.message.chat.id, user_id, daily_pol,
                callback_query=callback_query, message_obj=callback_query.message,
            )
        return

    if not await check_membership(client, user_id):
        await send_force_subscribe_message(client, user_id)
        return

    create_tracked_task(check_premium_status_and_notify(client, user_id))

    try:
        user = users_collection.find_one({'user_id': user_id})
        if not user:
            await callback_query.answer("User not found. Please restart the bot.", show_alert=True)
            return

        bookmarked_videos = user.get('bookmarked_videos', [])

        if any(v['uuid'] == video_uuid for v in bookmarked_videos):
            await callback_query.answer("This video is already bookmarked! ❤️", show_alert=True)
            return

        has_unlocked_access = user_can_access_video(user_id)

        free_save_limit = get_cfg_int("FREE_USER_SAVE_LIMIT", 5)
        if not has_unlocked_access and len(bookmarked_videos) >= free_save_limit:
            alert_msg = f"🔒 Save limit reached ({free_save_limit})! Tap 🔓 Upgrade / Unlock to save more."
            overlay_ok = await _show_video_gate_overlay(
                client, callback_query, video_uuid,
                notice_text=f"Save limit reached ({free_save_limit} free saves used). Unlock access to save more videos.",
                alert_text=alert_msg,
                user_id=user_id,
            )
            if not overlay_ok:
                save_text, save_kb = await _build_unlock_prompt(user_id, "access_limit_reached")
                await _send_tracked_unlock_message(client, callback_query.message.chat.id, user_id, save_text, reply_markup=save_kb)
            return

        video_data = get_video_by_uuid(video_uuid)
        if not video_data:
            await callback_query.answer("Cannot bookmark: video not found. 😔", show_alert=True)
            return

        # Atomically push bookmark only if the UUID does not already exist
        new_bookmark = {'uuid': video_uuid, 'bookmarked_at': datetime.now(timezone.utc), 'category': video_data.get('category')}
        update_result = users_collection.update_one(
            {'user_id': user_id, 'bookmarked_videos.uuid': {'$ne': video_uuid}},
            {'$push': {'bookmarked_videos': new_bookmark}}
        )

        if update_result.modified_count == 0:
            await callback_query.answer("This video is already bookmarked! ❤️", show_alert=True)
            return

        await callback_query.answer("Video bookmarked successfully! ❤️")
        logger.info(f"User {user_id} bookmarked video {video_uuid}.")

    except Exception as e:
        logger.error(f"Error handling bookmark for user {user_id}, video {video_uuid}: {e}", exc_info=True)
        await callback_query.answer("❌ Failed to bookmark video. Please try again later. 😥", show_alert=True)

@bot.on_message(_match_main_kb_label(2) & filters.private)
@_with_req_cache
async def saved_videos_btn(client: Client, message: Message):
    """Handles 'Saved Videos' button click without stacking duplicate menus or empty cards."""
    user_id = message.from_user.id
    chat_id = message.chat.id
    if not await _check_cmd_cooldown(client, message, "saved", cooldown_sec=2.5, delete_trigger=True):
        return

    lock_key = (user_id, "saved")
    _user_cmd_locks.add(lock_key)
    logger.info(f"User {user_id} clicked Saved Videos button.")

    try:
        if not await check_membership(client, user_id):
            await send_force_subscribe_message(client, user_id)
            return

        create_tracked_task(check_premium_status_and_notify(client, user_id))

        if await is_rate_limited(user_id):
            await handle_error(client, message, FloodWait(10))
            logger.warning(f"User {user_id} hit rate limit in saved_videos_btn.")
            return

        if not await check_gate_requirement(
            "on_saved_videos_click", client, user_id, chat_id,
            message_obj=message,
            extra_ctx={"gate_reason": "saved_videos"},
        ):
            logger.info(f"User {user_id} blocked by on_saved_videos_click gate.")
            return

        await _db_to_thread(record_gate_consumption, "on_saved_videos_click", user_id)

        user, saved_cats_keyboard = await _db_to_thread(
            lambda: (_get_cached_user_doc(user_id), saved_category_keyboard(user_id))
        )
        if (
            not user
            or not user.get('bookmarked_videos')
            or saved_cats_keyboard.inline_keyboard[0][0].callback_data in ["no_saved_videos", "no_valid_saved_videos"]
        ):
            empty_text, empty_kb = await get_message("saved_empty")
            await _send_ui_panel(
                client, chat_id, user_id, "saved",
                empty_text, reply_markup=empty_kb, add_close_btn=True,
            )
            return

        await _delete_ui_panel(client, user_id, "saved")
        await delete_current_active_menu(client, user_id)
        sent_success, sent_message_or_error = await send_and_replace_message(
            client,
            chat_id,
            message_id_to_edit_or_delete=None,
            new_message_type="text",
            text_content="🗂️ <b>Select a Category from your Saved Videos:</b>",
            reply_markup=saved_cats_keyboard,
            force_new_message=True
        )
        if sent_success and hasattr(sent_message_or_error, "id"):
            _user_ui_panels.setdefault(user_id, {})["saved"] = (chat_id, sent_message_or_error.id)
        elif not sent_success:
            await client.send_message(chat_id, str(sent_message_or_error))
            logger.error(f"User {user_id} failed to send saved categories menu: {sent_message_or_error}")
    finally:
        _user_cmd_locks.discard(lock_key)


@bot.on_callback_query(filters.regex(r"^remove_saved_(.+)$"))
async def remove_saved_video_callback(client: Client, callback_query: CallbackQuery):
    user_id = callback_query.from_user.id
    # Split by '_' and then take the part after 'remove_saved_'
    video_uuid = callback_query.data.split('_', 2)[2]
    chat_id = callback_query.message.chat.id
    logger.info(f"User {user_id} requested to remove saved video {video_uuid}.")

    if not await check_gate_requirement(
        "on_saved_videos_click", client, user_id, chat_id,
        callback_query=callback_query, message_obj=callback_query.message,
        current_video_uuid=video_uuid,
        extra_ctx={"gate_reason": "saved_videos"},
    ):
        return

    if not await _ensure_membership_and_rate(
        client, user_id, chat_id, callback_query=callback_query, check_rate=False
    ):
        return

    try:
        if not await _check_active_menu_state(client, user_id, callback_query):
            return

        result = users_collection.update_one(
            {'user_id': user_id},
            {'$pull': {'bookmarked_videos': {'uuid': video_uuid}}}
        )

        if result.modified_count > 0:
            await callback_query.answer("Video removed from saved videos. 🗑️")
            user = users_collection.find_one({'user_id': user_id})
            bookmarked_videos = user.get('bookmarked_videos', [])

            existing_bookmarked_videos = []
            for bookmark in bookmarked_videos:
                if get_video_by_uuid(bookmark['uuid']):
                    existing_bookmarked_videos.append(bookmark)
                else:
                    logger.warning(f"Saved video {bookmark['uuid']} for user {user_id} not found in media_collection during remove_saved_video_callback. Removing from bookmarks.")
                    users_collection.update_one(
                        {'user_id': user_id},
                        {'$pull': {'bookmarked_videos': {'uuid': bookmark['uuid']}}}
                    )

            current_video_info = media_collection.find_one({'uuid': video_uuid})

            if current_video_info:
                current_category_of_removed_video = current_video_info.get('category')

                remaining_in_same_category = [
                    b for b in existing_bookmarked_videos
                    if get_video_by_uuid(b['uuid']) and get_video_by_uuid(b['uuid']).get('category') == current_category_of_removed_video
                ]
                remaining_in_same_category.sort(key=lambda x: x.get('bookmarked_at', datetime.min.replace(tzinfo=timezone.utc)))

                if remaining_in_same_category:
                    # Show the next video in the same category (chronologically by bookmark date)
                    # For simplicity, let's just show the first one in that category after removal
                    next_video_uuid = remaining_in_same_category[0]['uuid']
                    next_video = get_video_by_uuid(next_video_uuid)

                    if next_video:
                        sent_success, sent_message_or_error = await send_and_replace_message(
                            client,
                            chat_id,
                            message_id_to_edit_or_delete=callback_query.message.id,
                            new_message_type="video",
                            video_data=next_video,
                            reply_markup=video_nav_keyboard(next_video['uuid'], current_category_of_removed_video, user_id, is_saved=True),
                            force_new_message=False # Try to edit the existing message
                        )
                        if not sent_success:
                            await client.send_message(chat_id, "❌ Failed to load next saved video. Please try again. 😥")
                    else:
                        await client.send_message(chat_id, "The next saved video was not found. It may have been removed.😔")
                else:
                    # No more saved videos in this category, go back to saved categories menu
                    await send_and_replace_message(
                        client,
                        chat_id,
                        message_id_to_edit_or_delete=callback_query.message.id,
                        new_message_type="text",
                        text_content="You have no more saved videos in this category. ❤️ Select another category or click '🎞️ Get Video' to find new ones!",
                        reply_markup=saved_category_keyboard(user_id)
                    )
            else: # If the original video info was missing, just go back to saved categories menu
                await send_and_replace_message(
                    client,
                    chat_id,
                    message_id_to_edit_or_delete=callback_query.message.id,
                    new_message_type="text",
                    text_content="The video was removed. Select another category or click '🎞️ Get Video' to find new ones!",
                    reply_markup=saved_category_keyboard(user_id)
                )
        else:
            await callback_query.answer("Video not found in your saved videos. 🧐", show_alert=True)
    except Exception as e:
        logger.error(f"Error removing saved video for user {user_id}, video {video_uuid}: {e}", exc_info=True)
        await callback_query.answer("❌ Failed to remove video. Please try again. 😥", show_alert=True)


@bot.on_callback_query(filters.regex(r"^unavailable_(.+)$"))
async def unavailable_video_callback(client: Client, callback_query: CallbackQuery):
    """Handles clicks on unavailable videos in the saved list."""
    user_id = callback_query.from_user.id
    video_uuid = callback_query.data.split('_', 1)[1]

    if not await check_membership(client, user_id):
        await send_force_subscribe_message(client, user_id)
        return

    await callback_query.answer("This video is no longer available. It may have been removed. 😔", show_alert=True)
    users_collection.update_one(
        {'user_id': user_id},
        {'$pull': {'bookmarked_videos': {'uuid': video_uuid}}}
    )
    logger.info(f"User {user_id} clicked unavailable video {video_uuid}. Removed from bookmarks.")

@bot.on_callback_query(filters.regex(r"^confirm_clear_all_saved$"))
async def confirm_clear_all_saved_callback(client: Client, callback_query: CallbackQuery):
    """Asks for confirmation before clearing all saved videos."""
    user_id = callback_query.from_user.id
    logger.info(f"User {user_id} requested to confirm clearing all saved videos.")

    if not await check_membership(client, user_id):
        await send_force_subscribe_message(client, user_id)
        return

    reply_markup = InlineKeyboardMarkup([
        [InlineKeyboardButton("✅ Yes, Clear All", callback_data="clear_all_saved_videos")],
        [InlineKeyboardButton("❌ No, Keep Them", callback_data="cancel_clear_saved")]
    ])

    await callback_query.message.edit_text(
        "⚠️ Are you sure you want to clear ALL your saved videos? This action cannot be undone.",
        reply_markup=reply_markup
    )
    await callback_query.answer()

@bot.on_callback_query(filters.regex(r"^clear_all_saved_videos$"))
async def clear_all_saved_videos_callback(client: Client, callback_query: CallbackQuery):
    """Clears all saved videos for the user."""
    user_id = callback_query.from_user.id
    logger.info(f"User {user_id} confirmed clearing all saved videos.")

    if not await check_membership(client, user_id):
        await send_force_subscribe_message(client, user_id)
        return

    try:
        users_collection.update_one(
            {'user_id': user_id},
            {'$set': {'bookmarked_videos': []}}
        )
        await callback_query.message.edit_text("🗑️ All your saved videos have been cleared! ✨")
        await callback_query.answer("All saved videos cleared.")
        logger.info(f"User {user_id} successfully cleared all saved videos.")
    except Exception as e:
        logger.error(f"Error clearing all saved videos for user {user_id}: {e}", exc_info=True)
        await callback_query.answer("❌ Failed to clear saved videos. Please try again. 🐛", show_alert=True)
        await callback_query.message.edit_text("❌ Failed to clear saved videos. Please try again. 😥")

@bot.on_callback_query(filters.regex(r"^cancel_clear_saved$"))
async def cancel_clear_saved_callback(client: Client, callback_query: CallbackQuery):
    """Cancels clearing all saved videos."""
    user_id = callback_query.from_user.id
    logger.info(f"User {user_id} cancelled clearing all saved videos.")

    if not await check_membership(client, user_id):
        await send_force_subscribe_message(client, user_id)
        return

    await callback_query.message.edit_text("Operation cancelled. Your saved videos are safe! ✅")
    await callback_query.answer("Operation cancelled.")


@bot.on_callback_query(filters.regex(r"^back_to_saved_cats$"))
async def back_to_saved_cats_callback(client: Client, callback_query: CallbackQuery):
    """Handles the 'Back' button from a saved video to the saved categories menu."""
    user_id = callback_query.from_user.id
    chat_id = callback_query.message.chat.id
    logger.info(f"User {user_id} clicked 'Back' to saved categories menu.")

    active_menu = active_video_message.get(user_id)
    current_uuid = active_menu.get('video_uuid') if active_menu else None

    if not await check_gate_requirement(
        "on_saved_videos_click", client, user_id, chat_id,
        callback_query=callback_query, message_obj=callback_query.message,
        current_video_uuid=current_uuid,
        extra_ctx={"gate_reason": "saved_videos"},
    ):
        return

    if not await check_membership(client, user_id):
        await send_force_subscribe_message(client, user_id)
        return

    try:
        await client.delete_messages(chat_id, callback_query.message.id)
        clear_active_video_message(user_id)
    except Exception as e:
        logger.warning(f"Could not delete message on 'Back' to saved cats: {e}")

    await _delete_tracked_unlock_message(client, chat_id, user_id)

    saved_cats_keyboard = saved_category_keyboard(user_id)
    if saved_cats_keyboard.inline_keyboard[0][0].callback_data in ["no_saved_videos", "no_valid_saved_videos"]:
        empty_text, empty_kb = await get_message("saved_empty")
        await client.send_message(chat_id, empty_text, reply_markup=empty_kb)
        return

    sent_message = await client.send_message(
        chat_id,
        "🗂️ <b>Select a Category from your Saved Videos:</b>",
        reply_markup=saved_cats_keyboard
    )
    set_active_video_message(user_id, sent_message.id, chat_id)
    await callback_query.answer()

@bot.on_callback_query(filters.regex(r"^open_unlock_options$"))
async def open_unlock_options_callback(client: Client, callback_query: CallbackQuery):
    """Opens the admin-configured unlock options while keeping active video overlays intact."""
    user_id = callback_query.from_user.id
    chat_id = callback_query.message.chat.id
    await callback_query.answer()
    # Keep active video overlays intact; only delete standalone text prompts (like category_locked_vip)
    if callback_query.message and not getattr(callback_query.message, "video", None):
        try:
            await callback_query.message.delete()
        except Exception:
            pass
    enabled_btns = set(get_enabled_unlock_buttons())
    if get_cfg_bool("TOKEN_BUTTON_DISABLED", False):
        enabled_btns.discard("vip")
    if enabled_btns == {"vip"}:
        text, kb = await get_message("vip_upsell_message", user_id=user_id)
    else:
        text, kb = await _build_unlock_prompt(user_id, "token_earning_info")
    await _send_tracked_unlock_message(client, chat_id, user_id, text, reply_markup=kb)


@bot.on_callback_query(filters.regex(r"^cancel_unlock_prompt$"))
async def cancel_unlock_prompt_callback(client: Client, callback_query: CallbackQuery):
    """Closes the unlock prompt message without disturbing any active video menu."""
    user_id = callback_query.from_user.id
    chat_id = callback_query.message.chat.id if callback_query.message else user_id
    await callback_query.answer()
    msg_id = getattr(callback_query.message, "id", None)
    if _user_unlock_message.get(user_id) == msg_id:
        _user_unlock_message.pop(user_id, None)
    if callback_query.message:
        try:
            await callback_query.message.delete()
        except Exception:
            pass
    await _delete_tracked_unlock_message(client, chat_id, user_id)


@bot.on_callback_query(filters.regex(r"^close_ui_panel\|([a-z_]+)$"))
async def close_ui_panel_callback(client: Client, callback_query: CallbackQuery):
    """Closes a dismissible UI panel (Profile, Saved, Upload, Help, Refer)."""
    user_id = callback_query.from_user.id
    slot = callback_query.data.split('|', 1)[1]
    await callback_query.answer()
    panels = _user_ui_panels.get(user_id)
    msg_id = getattr(callback_query.message, "id", None)
    if panels and panels.get(slot) == (callback_query.message.chat.id, msg_id):
        panels.pop(slot, None)
    clear_active_menu = active_video_message.get(user_id)
    if clear_active_menu and clear_active_menu.get('message_id') == msg_id:
        clear_active_video_message(user_id)
    if callback_query.message:
        try:
            await callback_query.message.delete()
        except Exception:
            pass


@bot.on_callback_query(filters.regex(r"^get_default_video$"))
async def get_default_video_callback(client: Client, callback_query: CallbackQuery):
    """Handles the 'Get Video' button from the expiration message."""
    user_id = callback_query.from_user.id
    chat_id = callback_query.message.chat.id
    logger.info(f"User {user_id} clicked 'Get Video' from expiration message.")

    if not await check_membership(client, user_id):
        await callback_query.answer("You must join our channels first!", show_alert=True)
        await send_force_subscribe_message(client, user_id)
        return

    create_tracked_task(check_premium_status_and_notify(client, user_id))

    if not await check_gate_requirement(
        "on_daily_limit_hit", client, user_id, chat_id,
        callback_query=callback_query, message_obj=callback_query.message,
        free_limit=get_cfg_int("GETVIDEO_MIN_ACCESS_LIMIT", 2)
    ):
        return

    await _send_fresh_default_video(
        client, chat_id, user_id,
        replace_msg_id=callback_query.message.id, record_gate=True,
    )
    await callback_query.answer()

# --- NEW: Mini App Launch Handler ---

# --- Admin Commands ---
@bot.on_message(filters.command("broadcast") & filters.private & admin_only & filters.reply)
async def broadcast_cmd(client: Client, message: Message):
    """Admin command to broadcast a replied message to all users."""
    user_id = message.from_user.id
    replied_message = message.reply_to_message
    logger.info(f"Admin {user_id} initiated broadcast.")
    try:
        users_cursor = users_collection.find({}, {'user_id': 1})
        total_users = users_collection.count_documents({})
        broadcast_msg = await message.reply(f"📣 <b>Broadcasting</b> to <b>{total_users}</b> users... Please wait! 🚀")
        logger.info(f"Admin {user_id} initiating broadcast to {total_users} users.")

        success = 0
        blocked = 0
        failed = 0

        for user in users_cursor:
            try:
                await replied_message.copy(user['user_id'])
                success += 1
            except UserIsBlocked:
                blocked += 1
                logger.info(f"User {user['user_id']} blocked the bot during broadcast.")
            except ChatInvalid:
                failed += 1
                logger.error(f"Invalid chat for user {user['user_id']} during broadcast.")
            except FloodWait as e:
                logger.warning(f"User {user['user_id']} hit FloodWait during broadcast: {e.value} seconds. Pausing broadcast.")
                await asyncio.sleep(e.value + 1)
                try:
                    await replied_message.copy(user['user_id'])
                    success += 1
                    logger.info(f"Broadcast retry successful for user {user['user_id']}.")
                except Exception as retry_e:
                    failed += 1
                    logger.error(f"Broadcast retry failed for user {user['user_id']}: {retry_e}")
            except Exception as e:
                failed += 1
                logger.error(f"Broadcast failed for user {user['user_id']}: {e}")

            if (success + blocked + failed) % 25 == 0:
                await broadcast_msg.edit_text(
                    f"Broadcasting... 📡\n\n"
                    f"Progress: {success + blocked + failed}/{total_users}\n"
                    f"Successful: {success} ✅\n"
                    f"Blocked Users: {blocked} 🚫\n"
                    f"Unsuccessful: {failed} ❌"
                )
            await asyncio.sleep(0.5)

        await broadcast_msg.edit_text(
            f"Broadcast Completed! 🎉\n\n"
            f"Total Users: {total_users}\n"
            f"Successful: {success} ✅\n"
            f"Blocked Users: {blocked} 🚫\n"
            f"Unsuccessful: {failed} ❌"
        )
        logger.info(f"Broadcast completed by admin {user_id}. Success: {success}, Blocked: {blocked}, Failed: {failed}.")
    except Exception as e:
        logger.error(f"Admin {user_id} failed to complete broadcast: {e}", exc_info=True)
        await message.reply("❌ An error occurred during broadcast. Check logs for details. 🐛")

@bot.on_message(filters.command("addcategory") & filters.private & admin_only)
async def addcategory_cmd(client: Client, message: Message):
    """Admin command to add a new video category."""
    user_id = message.from_user.id
    logger.info(f"Admin {user_id} requested to add category.")
    try:
        args = message.text.split(maxsplit=1)
        if len(args) < 2:
            logger.warning(f"Admin {user_id} used addcategory with insufficient arguments.")
            await message.reply(
                "Usage: <code>/addcategory &lt;category_name&gt;</code>\n"
                "Category name can contain letters, numbers, spaces, underscores, hyphens, and emojis. 📝"
            )
            return

        name = args[1].strip() # Strip whitespace
        success, msg = add_category(name)
        if success:
            logger.info(f"Admin {user_id} successfully added category '{name}'.")
            await message.reply(f"✅ {msg}")
        else:
            logger.warning(f"Admin {user_id} failed to add category '{name}': {msg}")
            await message.reply(f"❌ {msg}")
    except Exception as e:
        logger.error(f"Admin {user_id} failed to add category: {e}", exc_info=True)
        await message.reply("❌ An error occurred while adding category. Please try again. 🐛")

@bot.on_message(filters.command("deletecategory") & filters.private & admin_only)
async def deletecategory_cmd(client: Client, message: Message):
    """Admin command to delete a video category."""
    user_id = message.from_user.id
    logger.info(f"Admin {user_id} requested to delete category.")
    try:
        categories = get_categories(for_admin_use=True)
        if not categories:
            logger.warning(f"Admin {user_id} tried to delete category but no categories exist.")
            await message.reply_text("😔 No categories to delete. Add some first! ➕")
            return

        buttons = []
        for category in categories:
            # Changed: Encode category name for callback data
            buttons.append([InlineKeyboardButton(f"🗑️ {html.escape(category)}", callback_data=f"confirmdelcat_{str_to_b64(category)}")])

        await message.reply_text(
            """Select a category to delete:

⚠️ All videos in the selected category will be deleted permanently. This action cannot be undone. Click on a category name below to confirm deletion.🚨""",
            reply_markup=InlineKeyboardMarkup(buttons)
        )
        logger.info(f"Admin {user_id}: Delete category options sent.")
    except Exception as e:
        logger.error(f"Admin {user_id} failed to send delete category options: {e}", exc_info=True)
        await message.reply("❌ An error occurred while preparing delete category options. Please try again. 🐛")

@bot.on_callback_query(filters.regex(r"^confirmdelcat_(.+)$"))
async def confirm_delcat_callback(client: Client, callback_query: CallbackQuery):
    """Handles confirmation for category deletion."""
    user_id = callback_query.from_user.id
    # Changed: Decode category name from callback data
    category = b64_to_str(callback_query.data[14:])
    logger.info(f"Admin {user_id} confirmed deletion of category: {category}.")
    try:
        if not is_admin(user_id):
            await callback_query.answer("❌ Not authorized. 🚫", show_alert=True)
            logger.warning(f"Non-admin user {user_id} attempted to confirm category deletion.")
            return

        logger.warning(f"Admin {user_id} is confirming deletion of category: {category}")

        success, msg, deleted_count = delete_category(category)

        if success:
            formatted_msg = f"✅ Category '<b>{html.escape(category)}</b>' deleted, and <b>{deleted_count}</b> videos removed permanently. Use /addcategory to create new categories. ✨"
            await callback_query.message.edit_text(formatted_msg)
            logger.info(f"Admin {user_id} successfully deleted category {category} with {deleted_count} videos.")
        else:
            await callback_query.answer(msg, show_alert=True)
            await callback_query.message.edit_text(f"❌ Failed to delete category: {msg}")
            logger.error(f"Admin {user_id} failed to delete category {category}: {msg}")
    except Exception as e:
        logger.error(f"Admin {user_id} failed to confirm category deletion: {e}", exc_info=True)
        await callback_query.answer("❌ An error occurred during category deletion. Please try again. 🐛", show_alert=True)

@bot.on_message(filters.command(["addtoken", "addpremium", "add_premium"]) & filters.private & admin_only)
async def addtoken_cmd(client: Client, message: Message):
    """Admin command to grant premium access to a specific user for a number of days."""
    user_id = message.from_user.id
    logger.info(f"Admin {user_id} requested to add premium access.")
    try:
        args = message.text.split()
        if len(args) < 3:
            logger.warning(f"Admin {user_id} used addpremium with insufficient arguments: {message.text}")
            await message.reply("Usage: <code>/addpremium &lt;user_id&gt; &lt;num_days&gt;</code>\nExample: /addpremium 12345678 30 (for 30 days unlimited access) 📝")
            return

        target_user_id = int(args[1])

        if target_user_id <= 0:
            logger.warning(f"Admin {user_id} provided invalid target user ID: {target_user_id}.")
            await message.reply("User ID must be a positive integer. 🔢")
            return

        num_days = int(args[2])
        if num_days <= 0:
            logger.warning(f"Admin {user_id} provided invalid number of days: {num_days}.")
            await message.reply("Number of days must be a positive integer. 🔢")
            return

        user_doc = users_collection.find_one({'user_id': target_user_id})
        if not user_doc:
            logger.warning(f"Admin {user_id} attempted to add premium to non-existent user {target_user_id}.")
            await message.reply("User not found in database. 🧐")
            return

        # Grant unlimited access for specified number of days
        duration_seconds = num_days * 86400
        add_token_info = add_token(target_user_id, duration_seconds=duration_seconds, is_admin_granted=True)

        if not add_token_info:
            await message.reply("❌ Failed to grant premium access. Please try again. 🐛")
            return

        expiry_date = add_token_info['expires_at']
        logger.info(f"Admin {user_id} granted {num_days} days of Red Token access to user {target_user_id}. Expires: {expiry_date}")
        await message.reply(f"✅ Granted <b>{num_days}</b> days of unlimited Red Token access to user <b>{target_user_id}</b>. New expiry: {expiry_date.strftime('%Y-%m-%d %H:%M:%S UTC')}. 🎉")

        try:
            await client.send_message(target_user_id, f"🎉 <b>Congratulations!</b> You have been granted <b>{num_days}</b> days of unlimited Red Token Access by an admin! Your access now expires on <b>{expiry_date.strftime('%Y-%m-%d %H:%M:%S UTC')}</b>. Enjoy exclusive features! 🔴")
            users_collection.update_one(
                {'user_id': target_user_id},
                {'$set': {'last_premium_check_status': True}}
            )
        except (UserIsBlocked, ChatInvalid):
            logger.warning(f"Could not notify user {target_user_id} about premium access; user blocked or chat invalid.")
        except Exception as notify_e:
            logger.error(f"Failed to notify user {target_user_id} about premium access: {notify_e}")

    except ValueError:
        logger.warning(f"Admin {user_id} provided invalid input for addtoken: {message.text}")
        await message.reply("User ID and duration (in days) must be valid integers. 🔢")
    except Exception as e:
        logger.error(f"Admin {user_id} error adding tokens/premium access: {e}", exc_info=True)
        await message.reply("❌ Failed to add premium access. Please try again. 🐛")

@bot.on_message(filters.command(["removetoken", "removepremium", "remove_premium"]) & filters.private & admin_only)
async def removetoken_cmd(client: Client, message: Message):
    """Admin command to remove all premium access/tokens from a user."""
    admin_user_id = message.from_user.id
    logger.info(f"Admin {admin_user_id} requested to remove premium.")
    try:
        args = message.text.split()
        if len(args) < 2:
            logger.warning(f"Admin {admin_user_id} used removepremium with insufficient arguments: {message.text}")
            await message.reply("Usage: <code>/removepremium &lt;user_id&gt;</code> 📝")
            return

        target_user_id = int(args[1])

        if target_user_id <= 0:
            logger.warning(f"Admin {admin_user_id} provided invalid target user ID: {target_user_id}.")
            await message.reply("User ID must be a positive integer. 🔢")
            return

        if is_owner(target_user_id):
            await message.reply("❌ You cannot remove the owner's access.")
            return

        user_doc = users_collection.find_one({'user_id': target_user_id})
        if not user_doc:
            logger.warning(f"Admin {admin_user_id} attempted to remove tokens from non-existent user {target_user_id}.")
            await message.reply("User not found in database. 🧐")
            return

        # Remove all tokens for the user
        result = tokens_collection.delete_one({'user_id': target_user_id})

        if result.deleted_count > 0:
            # Update the user's premium status in the users collection
            users_collection.update_one(
                {'user_id': target_user_id},
                {'$set': {'last_premium_check_status': False}}
            )
            logger.info(f"Admin {admin_user_id} removed premium access for user {target_user_id}.")
            await message.reply(f"✅ Premium access and all active tokens for user <b>{target_user_id}</b> have been revoked.")

            try:
                await client.send_message(target_user_id, "⚠️ Your Premium Access has been revoked by an administrator.")
            except (UserIsBlocked, ChatInvalid):
                logger.warning(f"Could not notify user {target_user_id} about premium removal; user blocked or chat invalid.")
            except Exception as notify_e:
                logger.error(f"Failed to notify user {target_user_id} about premium removal: {notify_e}")
        else:
            await message.reply(f"User <b>{target_user_id}</b> had no active Premium Access to remove.")
            logger.info(f"Admin {admin_user_id} attempted to remove premium, but user {target_user_id} had none.")

    except ValueError:
        logger.warning(f"Admin {admin_user_id} provided invalid input for removetoken: {message.text}")
        await message.reply("User ID must be a valid integer. 🔢")
    except Exception as e:
        logger.error(f"Admin {admin_user_id} error removing tokens: {e}", exc_info=True)
        await message.reply("❌ Failed to remove tokens. Please try again. 🐛")

@bot.on_message(filters.command("removeallnewuserfreescrolls") & filters.private & admin_only)
async def remove_all_new_user_free_scrolls_cmd(client: Client, message: Message):
    """Admin command to remove all new user free scrolls from all users."""
    admin_user_id = message.from_user.id
    logger.info(f"Admin {admin_user_id} initiated /removeallnewuserfreescrolls command.")

    try:
        # This operation updates all documents in the users_collection.
        # It sets the 'new_user_scrolls_used' field to the value of config.NEW_USER_SCROLLS.
        result = users_collection.update_many(
            {},
            {'$set': {'new_user_scrolls_used': get_cfg_int("NEW_USER_SCROLLS", 0)}}
        )

        # result.modified_count will contain the number of users that were updated.
        updated_count = result.modified_count

        await message.reply(
            f"✅ Successfully removed all new user free scrolls for <b>{updated_count}</b> users."
        )
        logger.info(f"Admin {admin_user_id} successfully removed new user free scrolls for {updated_count} users.")

    except Exception as e:
        logger.error(f"Admin {admin_user_id} failed during /removeallnewuserfreescrolls: {e}", exc_info=True)
        await message.reply("❌ An error occurred while removing new user free scrolls. Please check the logs. 🐛")

# --- Batch Add Videos ---

async def delayed_start_processing(user_id: int, client: Client):
    """Waits for configured seconds of silence before starting batch processing."""
    try:
        await asyncio.sleep(get_cfg_int("BATCH_PROCESSING_DELAY_SECONDS", 5))
        state = batch_add_state.get(user_id)
        if state and not state.get('is_processing') and state.get('video_queue'):
            state['is_processing'] = True
            await process_batch_queue(user_id, client)
    except asyncio.CancelledError:
        pass
    except Exception as e:
        logger.error(f"Error in delayed_start_processing for user {user_id}: {e}", exc_info=True)

async def process_batch_queue(user_id: int, client: Client):
    """Processes a queue of videos for batch adding, handling rate limits."""
    state = batch_add_state.get(user_id)
    if not state or not state.get('batch_mode'):
        if state: state['is_processing'] = False
        return

    logger.info(f"Starting batch processing queue for admin {user_id}.")
    queue = state['video_queue']

    if not DATA_CHANNEL_ID:
        await client.send_message(user_id, "❌ Video storage channel is not configured. Please set it using /setdata before adding videos.")
        state['is_processing'] = False
        return

    while batch_add_state.get(user_id, {}).get('batch_mode'):
        if not queue:
            state['is_processing'] = False
            # Double check to prevent race condition
            if not queue:
                break
            state['is_processing'] = True

        message = queue.popleft()
        category = state['current_category']

        try:
            file_unique_id = message.video.file_unique_id
            existing_video = media_collection.find_one({"file_unique_id": file_unique_id})
            if existing_video:
                link = get_channel_msg_link(DATA_CHANNEL_ID, existing_video.get('message_id'))
                link_text = f"\nLink: {link}" if link else ""
                await message.reply_text(f"⚠️ This video has already been added. Skipping.{link_text}")
                continue

            forward_info = get_forward_info_string(message)
            caption_to_use = message.caption or f"Category: {category}"
            if forward_info:
                caption_to_use += f"\n\n📩 Forwarded From: {forward_info}"

            sent_video_message = await client.send_video(
                chat_id=DATA_CHANNEL_ID, video=message.video.file_id,
                caption=caption_to_use,
                supports_streaming=True
            )
            if not sent_video_message or not sent_video_message.video:
                raise Exception("send_video did not return a valid video message.")

            video_uuid = str(uuid.uuid4())
            next_sequence_number = state['next_sequence']
            video_data = {
                "uuid": video_uuid, "file_id": sent_video_message.video.file_id,
                "file_unique_id": file_unique_id, "category": category,
                "timestamp": get_current_time(),
                "sequence_number": next_sequence_number, "message_id": sent_video_message.id,
                "banned": False, "custom_caption": message.caption,
                "media_group_id": message.media_group_id,
                "forward_info": forward_info
            }
            media_collection.insert_one(video_data)
            invalidate_category_count_cache(category)
            state['next_sequence'] += 1
            state['videos_this_session'] += 1
            if 'session_uuids' not in state:
                state['session_uuids'] = []
            state['session_uuids'].append(video_uuid)

            await message.reply_text(
                f"✅ File Added to <b>{html.escape(category)}</b>!\n"
                f"🔢 Sequence: {next_sequence_number}\n"
                f"Videos processed this session: <b>{state['videos_this_session']}</b>"
            )
            logger.info(f"Successfully processed video for {user_id}. Waiting 5 seconds.")
            await asyncio.sleep(5)

        except FloodWait as e:
            logger.warning(f"FloodWait encountered for admin {user_id}. Waiting for {e.value} seconds.")
            await message.reply_text(f"⏳ FloodWait from Telegram. Pausing for {e.value + 1} seconds. The bot will resume automatically.")
            queue.appendleft(message)
            await asyncio.sleep(e.value + 1)

        except Exception as e:
            logger.error(f"Admin {user_id} error adding video from queue: {e}", exc_info=True)
            await message.reply("❌ Failed to add this video due to an error. Check logs. Skipping.")

    if batch_add_state.get(user_id):
        batch_add_state[user_id]['is_processing'] = False
        if not batch_add_state[user_id]['video_queue']:
            logger.info(f"Batch processing queue for admin {user_id} is now empty.")
            session_uuids = batch_add_state[user_id].get('session_uuids', [])
            kb = None
            if session_uuids:
                kb = InlineKeyboardMarkup([[InlineKeyboardButton("🔗 Create Batch Link", callback_data="create_batch_from_add")]])
            await client.send_message(user_id, "✅ All queued videos have been processed. You can send more videos or type /done.", reply_markup=kb)
        else:
            logger.info(f"Batch processing stopped for admin {user_id}. {len(batch_add_state[user_id]['video_queue'])} videos remain in queue.")

@bot.on_callback_query(filters.regex(r"^create_batch_from_add$"))
async def create_batch_from_add_callback(client: Client, callback_query: CallbackQuery):
    user_id = callback_query.from_user.id
    try:
        if not is_admin(user_id):
            await callback_query.answer("❌ Not authorized. 🚫", show_alert=True)
            return

        state = batch_add_state.get(user_id)
        if not state or not state.get('session_uuids'):
            await callback_query.answer("❌ No videos found for this batch session.", show_alert=True)
            return

        video_uuids = state['session_uuids']
        batch_id = str(uuid.uuid4())

        video_batches_collection.insert_one({
            "batch_id": batch_id,
            "video_uuids": video_uuids,
            "created_by": user_id,
            "created_at": datetime.now(timezone.utc)
        })

        share_link = f"https://t.me/{get_bot_username_clean()}?start=batch_{batch_id}"
        await callback_query.answer("✅ Batch link created successfully!", show_alert=False)
        await callback_query.message.reply_text(
            f"🎉 <b>Batch Link Successfully Created!</b>\n\n"
            f"🔗 <b>Shareable Link:</b>\n<code>{share_link}</code>\n\n"
            f"Total videos in batch: <b>{len(video_uuids)}</b>"
        )
    except Exception as e:
        logger.error(f"Error creating batch link from add state for user {user_id}: {e}", exc_info=True)
        await callback_query.answer("❌ Error creating batch link.", show_alert=True)

@bot.on_message(filters.command("batchadd") & filters.private & admin_only)
async def batchadd_cmd(client: Client, message: Message):
    """Admin command to enter batch video adding mode and choose category."""
    user_id = message.from_user.id
    logger.info(f"Admin {user_id} initiated batch add mode.")
    try:
        if not DATA_CHANNEL_ID:
            await message.reply("❌ Video storage channel is not configured. Please set it using /setdata before adding videos.")
            return

        categories = get_categories()
        if not categories:
            await message.reply("⚠️ No categories exist. Please create at least one category using /addcategory before starting batch add. ➕")
            logger.warning(f"Admin {user_id} tried to start batch add with no categories.")
            return

        buttons = []
        for category in categories:
            buttons.append([InlineKeyboardButton(f"🗂️ {html.escape(category)}", callback_data=f"batchselcat_{str_to_b64(category)}")])

        await message.reply(
            "🎬 <b>Choose a Category for Batch Adding:</b>",
            reply_markup=InlineKeyboardMarkup(buttons)
        )
        logger.info(f"Admin {user_id}: Prompted to choose category for batch add.")
    except Exception as e:
        logger.error(f"Admin {user_id} failed to initiate batch add mode: {e}", exc_info=True)
        await message.reply("❌ An error occurred while starting batch add mode. Please try again. 🐛")

@bot.on_callback_query(filters.regex(r"^batchselcat_(.+)$"))
async def batch_select_category_callback(client: Client, callback_query: CallbackQuery):
    """Handles callback for selecting the category in batch add mode."""
    user_id = callback_query.from_user.id
    category_name = b64_to_str(callback_query.data[12:])
    logger.info(f"Admin {user_id} selected category for batch adding: {category_name}.")
    try:
        if not is_admin(user_id):
            await callback_query.answer("❌ Not authorized. 🚫", show_alert=True)
            return

        if not DATA_CHANNEL_ID:
            await callback_query.answer("❌ Video storage channel is not configured. Please set it using /setdata.", show_alert=True)
            return

        if category_name not in get_categories():
            await callback_query.answer(f"❌ Invalid category '<b>{html.escape(category_name)}</b>'. 🧐", show_alert=True)
            await callback_query.message.edit_text(
                "Category not found. Please try again! 🧐",
                reply_markup=InlineKeyboardMarkup([[InlineKeyboardButton(f"🗂️ {html.escape(cat)}", callback_data=f"batchselcat_{str_to_b64(cat)}")] for cat in get_categories()])
            )
            return

        last_video_in_category = media_collection.find_one(
            {'category': category_name},
            sort=[('sequence_number', DESCENDING)]
        )
        next_sequence_for_batch = 1
        if last_video_in_category and 'sequence_number' in last_video_in_category:
            next_sequence_for_batch = last_video_in_category['sequence_number'] + 1

        batch_add_state[user_id] = {
            'batch_mode': True,
            'current_category': category_name,
            'videos_this_session': 0,
            'session_uuids': [],
            'next_sequence': next_sequence_for_batch,
            'video_queue': deque(),
            'is_processing': False
        }

        logger.info(f"Admin {user_id} starting batch add for category '{category_name}'. Next sequence will start from: {next_sequence_for_batch}")

        await callback_query.message.edit_text(
            f"✅ You are now in batch add mode for category: <b>{html.escape(category_name)}</b>! 🎉\n"
            f"The next video will be sequence <b>{next_sequence_for_batch}</b>.\n"
            "Send me videos to add. They will be processed one by one. Type /done when finished. ✅\n"
            "You can use /category to change the current batch category without exiting batch mode. 🔄"
        )
        await callback_query.answer(f"Category set to '{html.escape(category_name)}'")
    except Exception as e:
        logger.error(f"Admin {user_id} failed to set batch category in callback: {e}", exc_info=True)
        await callback_query.answer("❌ An error occurred while setting category. Please try again. 🐛", show_alert=True)

@bot.on_message(filters.command(["stop", "done"]) & filters.private & admin_only)
async def stop_cmd(client: Client, message: Message):
    """Admin command to stop any active process (batch add, delete video, etc.)."""
    user_id = message.from_user.id
    logger.info(f"Admin {user_id} used stop/done command.")
    try:
        cleared_states = []

        if admin_delete_video_state.get(user_id):
            del admin_delete_video_state[user_id]
            cleared_states.append("Video Deletion")

        if user_id in admin_batch_link_state:
            del admin_batch_link_state[user_id]
            cleared_states.append("Batch Link Creation")

        if user_id in batch_add_state:
            state = batch_add_state[user_id]
            total_added = state.get('videos_this_session', 0)
            remaining_in_queue = len(state.get('video_queue', []))
            del batch_add_state[user_id]

            if user_id in batch_processing_timers:
                batch_processing_timers[user_id].cancel()
                del batch_processing_timers[user_id]

            msg = f"Batch Add (Added: {total_added}"
            if remaining_in_queue:
                msg += f", Remaining: {remaining_in_queue}"
            msg += ")"
            cleared_states.append(msg)

        # Clear other possible states
        if clear_admin_input_states(user_id):
            cleared_states.append("Input Flows")

        if cleared_states:
            await message.reply(f"✅ Process stopped: {', '.join(cleared_states)}")
        else:
            await message.reply("No active process to stop.")
    except Exception as e:
        logger.error(f"Admin {user_id} failed to disable batch add mode: {e}", exc_info=True)
        await message.reply("❌ An error occurred while ending batch add mode. Please try again. 🐛")

@bot.on_message(filters.video & filters.private)
async def handle_incoming_videos(client: Client, message: Message):
    """Handles incoming videos for both users (uploads) and admins (modes)."""
    user_id = message.from_user.id

    # --- Admin Mode Handling ---
    if is_admin(user_id):
        if admin_delete_video_state.get(user_id):
            logger.info(f"Admin {user_id} sent a video for deletion.")
            try:
                file_unique_id = message.video.file_unique_id
                video_to_delete = media_collection.find_one({"file_unique_id": file_unique_id})
                if not video_to_delete:
                    await message.reply_text("❌ Video not found in the database.")
                    return
                success = await delete_broken_video_from_db_and_channel(
                    client, video_to_delete['uuid'], video_to_delete.get('category'),
                    video_to_delete.get('sequence_number'), video_to_delete.get('message_id')
                )
                if success:
                    await message.reply_text(f"✅ Video (UUID: <code>{video_to_delete['uuid']}</code>) deleted.\n\nSend /stop to stop the process.")
                else:
                    await message.reply_text(f"❌ Failed to delete video (UUID: <code>{video_to_delete['uuid']}</code>).\n\nSend /stop to stop the process.")
            except Exception as e:
                logger.error(f"Admin {user_id} error deleting video: {e}", exc_info=True)
                await message.reply("❌ An error occurred while deleting the video.\n\nSend /stop to stop the process.")
            return

        if user_id in admin_batch_link_state:
            logger.info(f"Admin {user_id} sent a video for batch link creation.")
            file_unique_id = message.video.file_unique_id
            video_doc = media_collection.find_one({"file_unique_id": file_unique_id}, {"uuid": 1})
            if video_doc:
                admin_batch_link_state[user_id].append(video_doc['uuid'])
                await message.reply(f"✅ Video added to batch. Total: {len(admin_batch_link_state[user_id])}.")
            else:
                await message.reply("⚠️ This video is not in the database. Please add it first using /batchadd.")
            return

        if batch_add_state.get(user_id, {}).get('batch_mode'):
            if not DATA_CHANNEL_ID:
                await message.reply("❌ Video storage channel is not configured. Please set it using /setdata before adding videos.")
                return

            logger.info(f"Admin {user_id} queued a video for batch adding.")
            state = batch_add_state[user_id]
            state['video_queue'].append(message)

            queue_text = f"✅ Video queued for category <b>{html.escape(state['current_category'])}</b>. Position in queue: {len(state['video_queue'])}."

            if state.get('last_msg_id'):
                try:
                    await client.edit_message_text(message.chat.id, state['last_msg_id'], queue_text)
                except Exception:
                    sent = await message.reply_text(queue_text)
                    state['last_msg_id'] = sent.id
            else:
                sent = await message.reply_text(queue_text)
                state['last_msg_id'] = sent.id

            if not state.get('is_processing'):
                if user_id in batch_processing_timers:
                    batch_processing_timers[user_id].cancel()

                logger.info(f"Setting/Resetting batch processing timer for admin {user_id}.")
                batch_processing_timers[user_id] = create_tracked_task(delayed_start_processing(user_id, client))
            else:
                logger.info(f"Batch processing task for admin {user_id} is already running.")
            return

        if user_id in admin_rename_category_state and admin_rename_category_state[user_id].get('step') == 'chg_cat_await_video':
            logger.info(f"Admin {user_id} sent video for re-categorization.")
            file_unique_id = message.video.file_unique_id
            video_doc = media_collection.find_one({"file_unique_id": file_unique_id})
            if not video_doc:
                await message.reply("❌ Video not found in database. Please send a valid UUID or send a video.")
                return

            video_uuid = video_doc['uuid']
            categories = get_categories(for_admin_use=True)
            if not categories:
                await message.reply("⚠️ No categories available. Please create one using /addcategory first.")
                del admin_rename_category_state[user_id]
                return

            buttons = []
            for idx, cat in enumerate(categories):
                buttons.append([InlineKeyboardButton(f"🗂️ {cat}", callback_data=f"chg_cat_{video_uuid}_{idx}")])

            await message.reply(
                f"Select the **new category** for this video (Current: <code>{video_doc.get('category')}</code>):",
                reply_markup=InlineKeyboardMarkup(buttons)
            )
            del admin_rename_category_state[user_id]
            return

        logger.warning(f"Admin {user_id} sent video outside of any active admin mode, ignoring.")
        return

    # --- User Upload Handling ---
    if user_upload_state.get(user_id, {}).get('in_upload_mode'):
        # --- Check Session Cooldown ---
        now = datetime.now(timezone.utc)
        limit_mins = UPLOAD_CONFIG.get('session_limit_minutes', 10)
        limit_count = UPLOAD_CONFIG.get('session_limit_count', 10)

        recent_uploads = list(pending_uploads_collection.find({
            "user_id": user_id,
            "submitted_at": {"$gt": now - timedelta(minutes=limit_mins)}
        }))
        if len(recent_uploads) >= limit_count:
            await message.reply_text(f"⏳ **Slow down!** You can only upload {limit_count} videos every {limit_mins} minutes. Please wait a bit. 🛑")
            return

        await handle_user_upload(client, message)
        return

async def delayed_upload_done_notification(user_id: int, client: Client):
    """Waits for 10 seconds of silence after a user sends upload videos, then sends completion message as the last message."""
    try:
        await asyncio.sleep(10)
        state = user_upload_state.get(user_id)
        if state and state.get('in_upload_mode'):
            await client.send_message(
                user_id,
                "📋 <b>All videos have been loaded into your request list!</b>\n\nSend more videos anytime, or tap <b>✅ Done Uploading</b> when finished. ✨",
                reply_markup=_upload_mode_keyboard(include_watch=True),
            )
            # Reset status_message_id so future uploads start a fresh single status message
            state['status_message_id'] = None
    except asyncio.CancelledError:
        pass
    except Exception as e:
        logger.error(f"Error in delayed_upload_done_notification for user {user_id}: {e}", exc_info=True)
    finally:
        upload_inactivity_timers.pop(user_id, None)

async def handle_user_upload(client: Client, message: Message):
    """Processes a video uploaded by a user."""
    user_id = message.from_user.id
    file_unique_id = message.video.file_unique_id

    # 1. Membership check (redundant but safe)
    if not await check_membership(client, user_id):
        await send_force_subscribe_message(client, user_id)
        return

    # 2. Duplicate Check
    existing_in_media = media_collection.find_one({"file_unique_id": file_unique_id})
    if existing_in_media:
        await message.reply_text("🙏 **Thank you!** But this video already exists in our collection. Please send something new! ✨")
        return

    existing_in_pending = pending_uploads_collection.find_one({"file_unique_id": file_unique_id})
    if existing_in_pending:
        await message.reply_text("⏳ This video is already under review! Thank you for your patience. ❤️")
        return

    # 3. Rate Limiting Check
    user_doc = users_collection.find_one({'user_id': user_id})
    stats = user_doc.get('upload_stats', {})

    # Daily max check
    now = datetime.now(timezone.utc)
    daily = stats.get('daily_uploads', {})
    if now > daily.get('reset_at', datetime.min.replace(tzinfo=timezone.utc)):
        daily = {'count': 0, 'reset_at': now + timedelta(hours=24)}

    if daily['count'] >= UPLOAD_CONFIG['daily_max']:
        await message.reply_text(f"🛑 You've reached your daily limit of {UPLOAD_CONFIG['daily_max']} uploads. Come back tomorrow! 📅")
        return

    # Pending count check
    max_pend = UPLOAD_CONFIG.get('max_pending', 30)
    if stats.get('pending_count', 0) >= max_pend:
        await message.reply_text(f"🛑 You have {max_pend} pending uploads. Please wait for them to be reviewed before sending more! ⏳")
        return

    # 4. Store in pending_uploads
    upload_id = str(uuid.uuid4())
    category = user_upload_state[user_id].get('selected_category')
    forward_info = get_forward_info_string(message)
    pending_data = {
        "upload_id": upload_id,
        "user_id": user_id,
        "file_id": message.video.file_id,
        "file_unique_id": file_unique_id,
        "status": "pending",
        "submitted_at": now,
        "caption": message.caption,
        "message_id_in_user_chat": message.id,
        "category": category,
        "media_group_id": message.media_group_id,
        "forward_info": forward_info
    }
    pending_uploads_collection.insert_one(pending_data)

    # 5. Update User Stats & Session Count
    user_upload_state[user_id]['session_uploads'] = user_upload_state[user_id].get('session_uploads', 0) + 1
    session_count = user_upload_state[user_id]['session_uploads']
    min_req = UPLOAD_CONFIG.get('min_upload_count', 1)

    users_collection.update_one(
        {'user_id': user_id},
        {
            '$inc': {'upload_stats.total_uploads': 1, 'upload_stats.pending_count': 1, 'upload_stats.daily_uploads.count': 1},
            '$set': {'upload_stats.daily_uploads.reset_at': daily['reset_at']}
        }
    )

    # 6. Grant Reward (Temp Scrolls) immediately on every upload
    reward_granted = False
    threshold_met = (session_count % min_req == 0) if min_req > 0 else True

    if UPLOAD_CONFIG['auto_give_scrolls']:
        expiry_hours = UPLOAD_CONFIG.get('temp_scrolls_expiry_hours', 0)
        temp_scroll_expiry = (now + timedelta(hours=expiry_hours)) if expiry_hours > 0 else None
        temp_scroll_entry = {
            'amount': UPLOAD_CONFIG['temp_scrolls_amount'],
            'expires_at': temp_scroll_expiry,
            'upload_id': upload_id
        }
        users_collection.update_one(
            {'user_id': user_id},
            {'$push': {'temp_scrolls': temp_scroll_entry}}
        )
        reward_granted = True

    # 7. Cancel existing 10-second timer and set a new one
    if user_id in upload_inactivity_timers:
        upload_inactivity_timers[user_id].cancel()

    upload_inactivity_timers[user_id] = create_tracked_task(delayed_upload_done_notification(user_id, client))

    # 8. Notify User (Maintain ONE status message per upload session, and send separate scroll credit msg)
    if UPLOAD_CONFIG['auto_give_scrolls']:
        reward_line = f"🎁 <b>Instant Reward:</b> <code>+{UPLOAD_CONFIG['temp_scrolls_amount']} Temporary Scrolls added!</code>"
        try:
            await client.send_message(
                message.chat.id,
                f"🎁 <b>Free Scrolls Credited!</b>\n\n+{UPLOAD_CONFIG['temp_scrolls_amount']} Temporary Scrolls have been added to your account for your upload! ✨"
            )
        except Exception as e:
            logger.warning(f"Could not send free scrolls message to user {user_id}: {e}")
    else:
        if threshold_met:
            reward_line = ""
        else:
            more_needed = min_req - (session_count % min_req)
            reward_line = f"🚀 <b>Upload {more_needed} more video(s)</b> to receive your waiting reward!"

    cat_display = html.escape(category) if category else "Default"
    confirmation, _ = await get_message(
        "upload_received_status",
        session_count=session_count,
        max_session=UPLOAD_CONFIG.get('session_limit_count', 10),
        category=cat_display,
        scrolls_amount=UPLOAD_CONFIG.get('temp_scrolls_amount', 20),
        reward_line=reward_line,
    )

    status_msg_id = user_upload_state[user_id].get('status_message_id')
    upl_kb = _upload_mode_keyboard(include_watch=False)
    edited = False
    if status_msg_id:
        try:
            await client.edit_message_text(message.chat.id, status_msg_id, confirmation, reply_markup=upl_kb)
            edited = True
        except Exception as e:
            logger.warning(f"Could not edit status message {status_msg_id} for user {user_id}: {e}")

    if not edited:
        sent_confirmation = await message.reply_text(confirmation, reply_markup=upl_kb)
        user_upload_state[user_id]['status_message_id'] = sent_confirmation.id
        status_msg_id = sent_confirmation.id

    # Store confirmation message ID in pending_data
    pending_uploads_collection.update_one(
        {"upload_id": upload_id},
        {"$set": {"confirmation_message_id": status_msg_id}}
    )

    # 9. Notify Admins
    await notify_admins_of_upload(client, pending_data)

async def notify_admins_of_upload(client: Client, upload_data: dict):
    """Sends a notification to the review chat or admins about a new upload."""
    user_id = upload_data['user_id']
    upload_id = upload_data['upload_id']

    text = (
        "🆕 **New Video Uploaded for Review!**\n\n"
        f"👤 **User:** `{user_id}`\n"
        f"📅 **Time:** {upload_data['submitted_at'].strftime('%Y-%m-%d %H:%M:%S UTC')}\n"
        f"🗂️ **Suggested Category:** `{upload_data.get('category') or 'None'}`\n"
        f"📝 **Caption:** {upload_data.get('caption') or 'None'}\n\n"
        "Select an action below:"
    )

    # Buttons for notification
    if upload_data.get('category'):
        categories = get_categories(for_admin_use=True)
        if upload_data['category'] in categories:
            cat_idx = categories.index(upload_data['category'])
            approve_cb = f"apr_cat_{upload_id}_{cat_idx}"
        else:
            approve_cb = f"apr_cat_{upload_id}_{str_to_b64(upload_data['category'])}"

        reply_markup = InlineKeyboardMarkup([
            [
                InlineKeyboardButton("✅ Approve", callback_data=approve_cb),
                InlineKeyboardButton("❌ Reject", callback_data=f"adm_rejc_{upload_id}")
            ],
            [
                InlineKeyboardButton("🗂️ Change Category", callback_data=f"adm_appr_{upload_id}")
            ]
        ])
    else:
        reply_markup = InlineKeyboardMarkup([
            [
                InlineKeyboardButton("✅ Approve", callback_data=f"adm_appr_{upload_id}"),
                InlineKeyboardButton("❌ Reject", callback_data=f"adm_rejc_{upload_id}")
            ]
        ])

    if REVIEW_CHAT_ID:
        try:
            await client.copy_message(
                chat_id=REVIEW_CHAT_ID,
                from_chat_id=user_id,
                message_id=upload_data['message_id_in_user_chat'],
                caption=text,
                reply_markup=reply_markup
            )
            return
        except Exception as e:
            logger.error(f"Failed to forward to review chat {REVIEW_CHAT_ID}: {e}")

    # Fallback: send to all admins
    for admin_id in BOT_ADMINS:
        try:
            await client.copy_message(
                chat_id=admin_id,
                from_chat_id=user_id,
                message_id=upload_data['message_id_in_user_chat'],
                caption=text,
                reply_markup=reply_markup
            )
        except Exception as e:
            logger.warning(f"Failed to notify admin {admin_id} about upload: {e}")


@bot.on_message(filters.command("category") & filters.private & admin_only)
async def set_category_cmd(client: Client, message: Message):
    """Admin command to set the current category for batch adding."""
    user_id = message.from_user.id
    logger.info(f"Admin {user_id} requested to set category for batch add.")
    try:
        if user_id not in batch_add_state or not batch_add_state[user_id].get('batch_mode', False):
            logger.warning(f"Admin {user_id} tried to set category outside of batch add mode.")
            await message.reply_text("❌ Error: Start batch mode with /batchadd first. 🚀")
            return

        categories = get_categories()
        if not categories:
            logger.warning(f"Admin {user_id} tried to set category but no categories available.")
            await message.reply_text("⚠️ No categories available to set. Use /addcategory to create one.➕")
            return

        buttons = []
        for category in categories:
            # Changed: Encode category name for callback data
            buttons.append([InlineKeyboardButton(f"🗂️ {html.escape(category)}", callback_data=f"setcat_{str_to_b64(category)}")])

        await message.reply_text(
            "Select a category for batch adding videos: 👇",
            reply_markup=InlineKeyboardMarkup(buttons)
        )
        logger.info(f"Admin {user_id}: Set category options sent.")
    except Exception as e:
        logger.error(f"Admin {user_id} failed to send set category options: {e}", exc_info=True)
        await message.reply("❌ An error occurred while preparing set category options. Please try again. 🐛")

@bot.on_callback_query(filters.regex(r"^setcat_(.+)$"))
async def setcat_callback(client: Client, callback_query: CallbackQuery):
    """Handles callback for setting the batch add category."""
    user_id = callback_query.from_user.id
    logger.info(f"Admin {user_id} selected category for batch adding: {callback_query.data[7:]}.")
    try:
        match = re.match(r"^setcat_(.+)$", callback_query.data)
        if not match:
            await callback_query.answer("❌ Invalid category data. 🐛", show_alert=True)
            logger.warning(f"Admin {user_id} received invalid category data in setcat_callback: {callback_query.data}.")
            return
        # Changed: Decode category name from callback data
        category_name = b64_to_str(match.group(1))

        if not is_admin(user_id):
            await callback_query.answer("❌ Only admins can use this command. 🚫", show_alert=True)
            logger.warning(f"Non-admin user {user_id} attempted to set batch category.")
            return

        if user_id not in batch_add_state or not batch_add_state[user_id].get('batch_mode', False):
            await callback_query.answer("❌ Error: Batch mode not active. 🚫", show_alert=True)
            logger.warning(f"Admin {user_id} tried to set category but batch mode not active.")
            return

        if category_name not in get_categories():
            await callback_query.answer(f"❌ Invalid category '<b>{html.escape(category_name)}</b>'. 🧐", show_alert=True)
            await callback_query.message.edit_text(
                "Category not found. Please try again! 🧐",
                # Changed: Encode category name for callback data in error case
                reply_markup=InlineKeyboardMarkup([[InlineKeyboardButton(f"🗂️ {html.escape(cat)}", callback_data=f"setcat_{str_to_b64(cat)}")] for cat in get_categories()])
            )
            logger.warning(f"Admin {user_id} tried to set invalid category: '{category_name}'.")
            return

        # When changing category within batch mode, re-calculate the next sequence for the new category
        last_video_in_category = media_collection.find_one(
            {'category': category_name},
            sort=[('sequence_number', DESCENDING)]
        )
        next_sequence_for_batch = 1
        if last_video_in_category and 'sequence_number' in last_video_in_category:
            next_sequence_for_batch = last_video_in_category['sequence_number'] + 1

        batch_add_state[user_id]['current_category'] = category_name
        batch_add_state[user_id]['next_sequence'] = next_sequence_for_batch # Update next_sequence for the new category

        await callback_query.message.edit_text(
            f"✅ Category set to '<b>{html.escape(category_name)}</b>' for batch adding. 🎉\n"
            f"The next video will be sequence <b>{next_sequence_for_batch}</b>.\n"
            "Send videos now or use /done to finish. 🎥"
        )
        await callback_query.answer(f"Category set to '{html.escape(category_name)}'")
        logger.info(f"Admin {user_id} successfully set batch category to '{category_name}'. Next sequence: {next_sequence_for_batch}.")
    except Exception as e:
        logger.error(f"Admin {user_id} failed to set batch category: {e}", exc_info=True)
        await callback_query.answer("❌ An error occurred while setting category. Please try again. 🐛", show_alert=True)

async def _send_paginated_leaderboard(
    message_or_query,
    items: list,
    page: int,
    header: str,
    row_formatter,
    cb_prefix: str,
    empty_text: str,
    footer_extra: str = "",
):
    """Shared 10-per-page leaderboard renderer for Message and CallbackQuery."""
    total_items = len(items)
    if total_items == 0:
        if isinstance(message_or_query, Message):
            await message_or_query.reply(empty_text)
        else:
            await message_or_query.answer(empty_text, show_alert=True)
        return

    start_index = page * 10
    end_index = start_index + 10
    page_items = items[start_index:end_index]
    lines = [header]
    for i, item in enumerate(page_items):
        lines.append(row_formatter(start_index + i + 1, item))

    total_pages = (total_items + 9) // 10
    lines.append(f"\nPage {page + 1} of {total_pages}{footer_extra}")
    text = "\n".join(lines)

    row = []
    if page > 0:
        row.append(InlineKeyboardButton("⬅️ Previous", callback_data=f"{cb_prefix}_{page - 1}"))
    if end_index < total_items:
        row.append(InlineKeyboardButton("➡️ Next", callback_data=f"{cb_prefix}_{page + 1}"))
    reply_markup = InlineKeyboardMarkup([row]) if row else None

    if isinstance(message_or_query, Message):
        await message_or_query.reply(text, reply_markup=reply_markup)
    else:
        await message_or_query.message.edit_text(text, reply_markup=reply_markup)
        await message_or_query.answer()


@bot.on_message(filters.command("viewtoken") & filters.private & admin_only)
async def view_token_cmd(client: Client, message: Message):
    """Admin command to view users with the most tokens."""
    try:
        await view_token_page(client, message)
    except Exception as e:
        logger.error(f"Error in /viewtoken command: {e}", exc_info=True)
        await message.reply("An error occurred while fetching token stats.")


async def view_token_page(client: Client, message_or_query, page: int = 0):
    """Helper function to display a page of the token leaderboard."""
    now = datetime.now(timezone.utc)
    pipeline = [
        {"$unwind": "$tokens"},
        {"$match": {"tokens.expires_at": {"$gt": now}}},
        {"$group": {"_id": "$user_id", "token_count": {"$sum": 1}}},
        {"$sort": {"token_count": -1}}
    ]
    all_users = list(tokens_collection.aggregate(pipeline))
    page_slice = all_users[page * 10:(page + 1) * 10]
    user_ids = [u['_id'] for u in page_slice]
    user_info_map = {u['user_id']: u for u in users_collection.find({"user_id": {"$in": user_ids}})} if user_ids else {}

    def _fmt(rank, u):
        uid = u['_id']
        info = user_info_map.get(uid)
        uname = f"@{info['username']}" if info and info.get('username') else "N/A"
        return f"**{rank}.** `{uid}` ({uname}) - **{u['token_count']}** tokens"

    await _send_paginated_leaderboard(
        message_or_query, all_users, page,
        header="👑 **Top Users by Token Count** 👑\n",
        row_formatter=_fmt,
        cb_prefix="viewtoken",
        empty_text="No users with active tokens found.",
    )


@bot.on_message(filters.command("showuserscrolls") & filters.private & admin_only)
async def show_user_scrolls_cmd(client: Client, message: Message):
    """Admin command to show all users and their scrolls remaining with pagination."""
    try:
        await show_user_scrolls_page(client, message)
    except Exception as e:
        logger.error(f"Error in /showuserscrolls command: {e}", exc_info=True)
        await message.reply("An error occurred while fetching user scrolls stats.")


async def show_user_scrolls_page(client: Client, message_or_query, page: int = 0):
    """Helper function to display a page of the users and their scrolls remaining."""
    now = datetime.now(timezone.utc)
    all_users = list(users_collection.find({}, {
        "user_id": 1, "username": 1, "first_name": 1,
        "permanent_scrolls": 1, "temp_scrolls": 1
    }))
    calculated_users = []
    for user in all_users:
        perm = user.get('permanent_scrolls', 0)
        valid_temp = sum(
            s.get('amount', 0) for s in user.get('temp_scrolls', [])
            if s.get('amount', 0) > 0 and (s.get('expires_at') is None or s['expires_at'] > now)
        )
        username = f"@{user['username']}" if user.get('username') else (user.get('first_name') or "User")
        calculated_users.append({'user_id': user['user_id'], 'username': username, 'scrolls': perm + valid_temp})
    calculated_users.sort(key=lambda x: x['scrolls'], reverse=True)

    await _send_paginated_leaderboard(
        message_or_query, calculated_users, page,
        header="📜 **User Scrolls Leaderboard** 📜\n",
        row_formatter=lambda rank, u: f"**{rank}.** `{u['user_id']}` ({html.escape(u['username'])}) - **{u['scrolls']}** scrolls remaining",
        cb_prefix="showscrolls",
        empty_text="No registered users found.",
        footer_extra=f" (Total Users: {len(calculated_users)})",
    )


@bot.on_callback_query(filters.regex(r"^(viewtoken|showscrolls)_(\d+)$"))
async def leaderboard_pagination_callback(client: Client, callback_query: CallbackQuery):
    """Shared pagination callback for /viewtoken and /showuserscrolls."""
    if not is_admin(callback_query.from_user.id):
        await callback_query.answer("Not authorized.", show_alert=True)
        return
    kind, page_s = callback_query.data.split("_", 1)
    page = int(page_s)
    try:
        if kind == "viewtoken":
            await view_token_page(client, callback_query, page)
        else:
            await show_user_scrolls_page(client, callback_query, page)
    except Exception as e:
        logger.error(f"Error in {kind} pagination callback: {e}", exc_info=True)
        await callback_query.answer("An error occurred.", show_alert=True)

def _build_bot_stats_markup() -> tuple[str, InlineKeyboardMarkup]:
    """Builds the /stats message text and navigation keyboard."""
    total_users = users_collection.count_documents({})
    total_videos = media_collection.count_documents({})
    total_categories = categories_collection.count_documents({})
    pending_uploads = pending_uploads_collection.count_documents({'status': 'pending'})

    # Calculate active users (users with real activity within the last 24 hours)
    one_day_ago = datetime.now(timezone.utc) - timedelta(days=1)
    active_users_24h = users_collection.count_documents({
        'last_active': {'$gte': one_day_ago}
    })

    stats_text = (
        "📊 <b>Bot Statistics & Activity</b> 📈\n\n"
        f"<b>Total Users:</b> {total_users} 👥\n"
        f"<b>Active Users (24h):</b> {active_users_24h} 🟢\n"
        f"<b>Total Videos:</b> {total_videos} 🎞️\n"
        f"<b>Pending Uploads:</b> {pending_uploads} 📤\n"
        f"<b>Total Categories:</b> {total_categories} 🗂️\n\n"
        "<b>Videos per Category:</b>\n"
    )

    categories = get_categories()
    if categories:
        for category in categories:
            video_count_in_category = media_collection.count_documents({'category': category})
            stats_text += f"  - <b>{html.escape(category)}:</b> {video_count_in_category} videos\n"
    else:
        stats_text += "  <i>No categories found.</i>\n"

    kb = InlineKeyboardMarkup([
        [
            InlineKeyboardButton("🪙 Shortener Stats", callback_data="sc_open_token_stats"),
            InlineKeyboardButton("🔄 Refresh", callback_data="sc_open_stats"),
        ],
        [InlineKeyboardButton("🔙 Back to /settings", callback_data="sc_home")],
    ])
    return stats_text, kb


def _build_token_stats_markup() -> tuple[str, InlineKeyboardMarkup]:
    """Builds the /token_stats message text and navigation keyboard."""
    one_day_ago = datetime.now(timezone.utc) - timedelta(days=1)
    count = shortener_logs_collection.count_documents({
        '$or': [
            {'created_at': {'$gte': one_day_ago}},
            {'timestamp': {'$gte': one_day_ago}},
        ]
    })
    text = (
        "📊 <b>Token Generation Stats</b>\n\n"
        f"The URL shortener links were generated <b>{count}</b> time(s) in the last 24 hours."
    )
    kb = InlineKeyboardMarkup([
        [
            InlineKeyboardButton("📊 Bot Stats", callback_data="sc_open_stats"),
            InlineKeyboardButton("🔄 Refresh", callback_data="sc_open_token_stats"),
        ],
        [InlineKeyboardButton("🔙 Back to /settings", callback_data="sc_home")],
    ])
    return text, kb


@bot.on_message(filters.command("stats") & filters.private & admin_only)
async def stats_cmd(client: Client, message: Message):
    """Admin command to display bot statistics, including category video counts."""
    user_id = message.from_user.id
    logger.info(f"Admin {user_id} requested stats.")
    try:
        stats_text, kb = _build_bot_stats_markup()
        await message.reply(stats_text, reply_markup=kb)
    except Exception as e:
        logger.error(f"Admin {user_id} failed to retrieve stats: {e}", exc_info=True)
        await message.reply("❌ An error occurred while fetching stats. Please try again. 🐛")

@bot.on_message(filters.command("token_stats") & filters.private & admin_only)
async def token_stats_cmd(client: Client, message: Message):
    """Admin command to show URL shortener usage statistics."""
    try:
        text, kb = _build_token_stats_markup()
        await message.reply(text, reply_markup=kb)
    except Exception as e:
        logger.error(f"Error in /token_stats command: {e}", exc_info=True)
        await message.reply("An error occurred while fetching token generation stats.")


@bot.on_message(filters.command("bypass_limit") & filters.private & admin_only)
async def bypass_limit_cmd(client: Client, message: Message):
    """Admin command to set the minimum time for URL shortener completion."""
    user_id = message.from_user.id
    logger.info(f"Admin {user_id} initiated /bypass_limit command.")
    try:
        args = message.text.split(maxsplit=1)
        if len(args) < 2:
            await message.reply("Usage: `/bypass_limit <seconds>`\n\nSet the minimum time in seconds a user should take to complete the shortener. Use 0 to disable.")
            return

        seconds_str = args[1]
        if not seconds_str.isdigit():
            await message.reply("Invalid input. Please provide a non-negative integer for seconds.")
            return

        seconds = int(seconds_str)
        if seconds < 0:
            await message.reply("Invalid input. Please provide a non-negative integer for seconds.")
            return

        set_cfg("BYPASS_LIMIT_SECONDS", seconds)

        if seconds == 0:
            await message.reply(f"✅ Bypass detection has been disabled.")
            logger.info(f"Admin {user_id} disabled bypass detection.")
        else:
            await message.reply(f"✅ Bypass limit has been updated to {seconds} seconds.")
            logger.info(f"Admin {user_id} updated bypass limit to {seconds} seconds.")

    except Exception as e:
        logger.error(f"Error in /bypass_limit command: {e}", exc_info=True)
        await message.reply("An error occurred while setting the bypass limit.")

# --- New Admin Commands ---

@bot.on_message(filters.command("addadmin") & filters.private & owner_only)
async def add_admin_cmd(client: Client, message: Message):
    """Owner command to add a new admin."""
    args = message.text.split()
    if len(args) > 1:
        try:
            user_id_to_add = int(args[1])
            if user_id_to_add in BOT_ADMINS:
                await message.reply("This user is already an admin.")
                return

            BOT_ADMINS.add(user_id_to_add)
            # Persist change to DB
            settings_collection.update_one(
                {'_id': 'bot_settings'},
                {'$addToSet': {'admins': user_id_to_add}},
                upsert=True
            )
            await message.reply(f"✅ User {user_id_to_add} has been promoted to admin.")
            logger.info(f"Owner {message.from_user.id} added new admin: {user_id_to_add}")
            return
        except ValueError:
            await message.reply("Invalid User ID format. Please send a valid integer ID.")
            return
        except Exception as e:
            await message.reply(f"An error occurred: {e}")
            logger.error(f"Error in /addadmin flow: {e}")
            return

    owner_add_admin_state[message.from_user.id] = {'step': 'await_user_id'}
    await message.reply("Please send the <b>User ID</b> of the user you want to add as an admin. 📝")

@bot.on_message(filters.command("removeadmin") & filters.private & owner_only)
async def remove_admin_cmd(client: Client, message: Message):
    """Owner command to remove an admin."""
    buttons = []
    # List all admins except the owner for removal
    admins_to_list = [admin_id for admin_id in BOT_ADMINS if admin_id != config.OWNER_ID]

    if not admins_to_list:
        await message.reply("No other admins to remove.")
        return

    for admin_id in admins_to_list:
        try:
            user = await client.get_users(admin_id)
            buttons.append([InlineKeyboardButton(f"{user.first_name} ({user.id})", callback_data=f"rem_admin_{admin_id}")])
        except Exception:
            buttons.append([InlineKeyboardButton(f"ID: {admin_id}", callback_data=f"rem_admin_{admin_id}")])

    await message.reply("Select an admin to remove:", reply_markup=InlineKeyboardMarkup(buttons))

async def perform_user_deletion(client: Client, admin_user_id: int, target_user_id: int) -> str:
    """Helper function to delete a user's data from all collections."""
    if is_owner(target_user_id):
        return "❌ You cannot delete the bot owner."

    if is_admin(target_user_id) and admin_user_id != config.OWNER_ID:
        return "❌ You cannot delete another admin. Please remove them from admin status first using /removeadmin."

    try:
        user_deleted = users_collection.delete_one({'user_id': target_user_id})
        tokens_deleted = tokens_collection.delete_one({'user_id': target_user_id})
        history_deleted = history_collection.delete_one({'user_id': target_user_id})
        ssrb_deleted = ssrb_verifications_collection.delete_one({'user_id': target_user_id})
        pending_uploads_deleted = pending_uploads_collection.delete_many({'user_id': target_user_id})
        shortener_logs_deleted = shortener_logs_collection.delete_many({'user_id': target_user_id})

        if user_deleted.deleted_count > 0:
            logger.info(f"Admin {admin_user_id} successfully deleted user {target_user_id}.")
            return (f"✅ Successfully deleted user {target_user_id} from the database.\n"
                    f"- User record: {'Deleted' if user_deleted.deleted_count > 0 else 'Not Found'}\n"
                    f"- Tokens record: {'Deleted' if tokens_deleted.deleted_count > 0 else 'Not Found'}\n"
                    f"- History record: {'Deleted' if history_deleted.deleted_count > 0 else 'Not Found'}\n"
                    f"- SSRB Record: {'Deleted' if ssrb_deleted.deleted_count > 0 else 'Not Found'}\n"
                    f"- Pending Uploads: {pending_uploads_deleted.deleted_count} removed\n"
                    f"- Shortener Logs: {shortener_logs_deleted.deleted_count} removed")
        else:
            logger.warning(f"Admin {admin_user_id} tried to delete non-existent user {target_user_id}.")
            return f"🤷 User {target_user_id} not found in the database."
    except Exception as e:
        logger.error(f"Error in perform_user_deletion for {target_user_id}: {e}", exc_info=True)
        return f"❌ An error occurred during deletion: {e}"

@bot.on_message(filters.command("deleteuser") & filters.private & admin_only)
async def deleteuser_cmd(client: Client, message: Message):
    """Admin command to delete a user from the database."""
    admin_user_id = message.from_user.id
    logger.info(f"Admin {admin_user_id} initiated /deleteuser command.")

    args = message.text.split()
    if len(args) > 1:
        try:
            target_user_id = int(args[1])
            result_msg = await perform_user_deletion(client, admin_user_id, target_user_id)
            await message.reply(result_msg)
            return
        except ValueError:
            await message.reply("Invalid User ID format. Please provide a numeric ID.")
            return

    admin_delete_user_state[admin_user_id] = {'step': 'await_user_id'}
    await message.reply("Please send the <b>User ID</b> of the user you want to permanently delete from the database. 📝\n\n⚠️ This action is irreversible and will delete all their data, including tokens and history.")

@bot.on_callback_query(filters.regex(r"^rem_admin_(\d+)$"))
async def remove_admin_callback(client: Client, callback_query: CallbackQuery):
    """Callback to handle admin removal."""
    if not is_owner(callback_query.from_user.id):
        await callback_query.answer("You are not authorized to perform this action.", show_alert=True)
        return

    try:
        admin_id_to_remove = int(callback_query.data.split("_")[2])
        if admin_id_to_remove in BOT_ADMINS:
            BOT_ADMINS.remove(admin_id_to_remove)
            # Persist change to DB
            settings_collection.update_one(
                {'_id': 'bot_settings'},
                {'$pull': {'admins': admin_id_to_remove}},
                upsert=True
            )
            await callback_query.message.edit_text(f"✅ Admin {admin_id_to_remove} has been removed.")
            logger.info(f"Owner {callback_query.from_user.id} removed admin: {admin_id_to_remove}")
        else:
            await callback_query.message.edit_text("User is no longer an admin.")
    except Exception as e:
        await callback_query.message.edit_text(f"An error occurred: {e}")
        logger.error(f"Error in remove_admin_callback: {e}")

@bot.on_message(filters.command("setshortener") & filters.private & admin_only)
async def set_shortener_cmd(client: Client, message: Message):
    """Admin command to set the URL shortener API template URL."""
    user_id = message.from_user.id
    logger.info(f"Admin {user_id} initiated /setshortener command.")
    admin_shortener_setup_state[user_id]['step'] = 'await_template_url'
    await message.reply(
        "Please send the <b>full template URL</b> for your URL shortener API.\n\n"
        "It must include `http://` or `https://` and contain `{long_url}` as a placeholder for the URL to be shortened, and an `api=` parameter with your API key.\n\n"
        "<b>Example:</b> `https://get2short.com/st?api=YOUR_API_KEY&url={long_url}`\n\n"
        "If your shortener doesn't use `api=` in the URL, provide the full API endpoint URL that accepts the long URL as a parameter (e.g., `https://api.shortener.com/shorten?url={long_url}&key=YOUR_API_KEY`)."
    )

@bot.on_message(filters.command("deletevideo") & filters.private & admin_only)
async def deletevideo_cmd(client: Client, message: Message):
    """Admin command to initiate video deletion mode."""
    user_id = message.from_user.id
    logger.info(f"Admin {user_id} initiated /deletevideo command.")
    if not DATA_CHANNEL_ID:
        await message.reply("❌ Video storage channel is not configured. Please set it using /setdata first.")
        return
    admin_delete_video_state[user_id] = True
    await message.reply("Send the <b>video file from the database</b> to delete it. This must be the original video file, not a forwarded one. 🎥")

@bot.on_message(filters.command("batchvideoadd") & filters.private & admin_only)
async def batch_video_add_cmd(client: Client, message: Message):
    """Admin command to create a shareable link for a batch of videos."""
    user_id = message.from_user.id
    if not DATA_CHANNEL_ID:
        await message.reply("❌ Video storage channel is not configured. Please set it using /setdata first.")
        return
    admin_batch_link_state[user_id] = [] # Reset state
    await message.reply(
        "You are now in <b>Batch Video Link Creation Mode</b>.\n\n"
        "1. Forward videos from your database channel to me.\n"
        "2. When you are finished, send /createbatchlink to generate the shareable link."
    )

@bot.on_message(filters.command("createbatchlink") & filters.private & admin_only)
async def create_batch_link_cmd(client: Client, message: Message):
    """Admin command to finalize a batch video link."""
    user_id = message.from_user.id
    if user_id not in admin_batch_link_state or not admin_batch_link_state[user_id]:
        await message.reply("You haven't added any videos to the batch. Batch mode disabled.")
        if user_id in admin_batch_link_state:
            del admin_batch_link_state[user_id]
        return

    video_uuids = admin_batch_link_state[user_id]
    batch_id = str(uuid.uuid4())

    video_batches_collection.insert_one({
        "batch_id": batch_id,
        "video_uuids": video_uuids,
        "created_by": user_id,
        "created_at": datetime.now(timezone.utc)
    })

    share_link = f"https://t.me/{get_bot_username_clean()}?start=batch_{batch_id}"

    await message.reply(
        f"✅ Batch link created successfully for <b>{len(video_uuids)}</b> videos!\n\n"
        f"Share this link:\n`{share_link}`"
    )
    del admin_batch_link_state[user_id] # Clear state

async def perform_video_category_change(video_uuid: str, new_category: str) -> tuple[bool, str]:
    """Helper function to change a video's category in DB and cascade updates."""
    try:
        video_doc = media_collection.find_one({"uuid": video_uuid})
        if not video_doc:
            return False, "Video not found in database."

        old_category = video_doc.get('category')
        old_seq = video_doc.get('sequence_number')

        if old_category == new_category:
            return True, "Video is already in this category."

        # 1. Rearrange sequence numbers in old category
        if old_category and old_seq is not None:
            rearrange_sequences_after_deletion(old_category, old_seq)

        # 2. Get next sequence number in new category
        last_video = media_collection.find_one({'category': new_category}, sort=[('sequence_number', DESCENDING)])
        next_seq = (last_video['sequence_number'] + 1) if last_video and 'sequence_number' in last_video else 1

        # 3. Update video document
        media_collection.update_one(
            {"uuid": video_uuid},
            {"$set": {"category": new_category, "sequence_number": next_seq}}
        )

        # 4. Cascade updates to bookmarks
        users_collection.update_many(
            {'bookmarked_videos.uuid': video_uuid},
            {'$set': {'bookmarked_videos.$[elem].category': new_category}},
            array_filters=[{'elem.uuid': video_uuid}]
        )

        # 5. Cascade updates to history
        history_collection.update_many(
            {'history.video_uuid': video_uuid},
            {'$set': {'history.$[elem].category': new_category}},
            array_filters=[{'elem.video_uuid': video_uuid}]
        )

        invalidate_category_count_cache()
        return True, "Success"
    except Exception as e:
        logger.error(f"Error performing video category change for {video_uuid}: {e}", exc_info=True)
        return False, str(e)

@bot.on_message(filters.command(["changecategory", "change_category"]) & filters.private & admin_only)
async def changecategory_cmd(client: Client, message: Message):
    """Admin command to change a video's category."""
    user_id = message.from_user.id
    logger.info(f"Admin {user_id} initiated /changecategory command.")

    args = message.text.split(maxsplit=2)
    video_uuid = None
    new_category_name = None
    video_doc = None

    # Try to extract from reply message
    if message.reply_to_message and message.reply_to_message.video:
        file_unique_id = message.reply_to_message.video.file_unique_id
        video_doc = media_collection.find_one({"file_unique_id": file_unique_id})
        if video_doc:
            video_uuid = video_doc['uuid']
        if len(args) > 1:
            new_category_name = args[1].strip()

    elif len(args) > 1:
        # Check if first arg is a valid UUID
        possible_uuid = args[1].strip()
        video_doc = media_collection.find_one({"uuid": possible_uuid})
        if video_doc:
            video_uuid = video_doc['uuid']
            if len(args) > 2:
                new_category_name = args[2].strip()

    # If we have video_uuid and new_category_name, perform direct change
    if video_uuid and new_category_name:
        if new_category_name not in get_categories(for_admin_use=True):
            await message.reply(f"❌ Category '<b>{html.escape(new_category_name)}</b>' does not exist. Please create it first using /addcategory.")
            return

        success, err_or_msg = await perform_video_category_change(video_uuid, new_category_name)
        if success:
            await message.reply(f"✅ Video category changed successfully to '<b>{html.escape(new_category_name)}</b>'.")
        else:
            await message.reply(f"❌ Failed to change category: {err_or_msg}")
        return

    # Otherwise, enter interactive state or ask for input
    if not video_uuid:
        # Enter state to await video or UUID
        admin_rename_category_state[user_id] = {'step': 'chg_cat_await_video'}
        await message.reply("Please **reply to a video** with this command, or **send/forward a video**, or send the **video UUID** to change its category. 🎥")
    else:
        # We have the video, but need the category. Show category buttons!
        categories = get_categories(for_admin_use=True)
        if not categories:
            await message.reply("⚠️ No categories available. Please create one using /addcategory first.")
            return

        buttons = []
        for idx, cat in enumerate(categories):
            buttons.append([InlineKeyboardButton(f"🗂️ {cat}", callback_data=f"chg_cat_{video_uuid}_{idx}")])

        await message.reply(
            f"Select the **new category** for the video (Current: <code>{video_doc.get('category')}</code>):",
            reply_markup=InlineKeyboardMarkup(buttons)
        )

@bot.on_callback_query(filters.regex(r"^chg_cat_(.+?)_(\d+)$"))
async def chg_cat_callback(client: Client, callback_query: CallbackQuery):
    """Handles category selection in /changecategory interactive flow."""
    user_id = callback_query.from_user.id
    if not is_admin(user_id):
        await callback_query.answer("❌ Not authorized.", show_alert=True)
        return

    match = re.match(r"^chg_cat_(.+?)_(\d+)$", callback_query.data)
    video_uuid = match.group(1)
    cat_idx = int(match.group(2))

    categories = get_categories(for_admin_use=True)
    if cat_idx >= len(categories):
        await callback_query.answer("❌ Invalid category index.", show_alert=True)
        return

    new_category = categories[cat_idx]
    success, err_or_msg = await perform_video_category_change(video_uuid, new_category)

    if success:
        await callback_query.message.edit_text(f"✅ Video category changed successfully to '<b>{html.escape(new_category)}</b>'.")
        await callback_query.answer("Category updated successfully!")
    else:
        await callback_query.message.edit_text(f"❌ Failed to change category: {err_or_msg}")
        await callback_query.answer("Error updating category.", show_alert=True)

@bot.on_message(filters.command("categoryrename") & filters.private & admin_only)
async def categoryrename_cmd(client: Client, message: Message):
    """Admin command to initiate category renaming flow."""
    user_id = message.from_user.id
    logger.info(f"Admin {user_id} initiated /categoryrename command.")
    admin_rename_category_state[user_id] = {'step': 'await_old_name'}
    await message.reply("Please send the <b>current name</b> of the category you want to rename. 📝")

# NEW: Admin command for setting force subscribe channels
@bot.on_message(filters.command("setfsub") & filters.private & admin_only)
async def set_fsub_cmd(client: Client, message: Message):
    user_id = message.from_user.id
    logger.info(f"Admin {user_id} initiated /setfsub command.")

    buttons = []
    if FORCE_SUB_CHANNELS:
        for channel_info in FORCE_SUB_CHANNELS:
            buttons.append([InlineKeyboardButton(f"🔗 {html.escape(channel_info.get('name', f'Channel {channel_info['channel_id']}'))}", callback_data=f"viewfsub_{channel_info['channel_id']}")])

    buttons.append([InlineKeyboardButton("➕ Add New Channel", callback_data="addfsub_step1")])

    await message.reply(
        "<b>Force Subscribe Channels Configuration:</b>\n\n"
        "Below are the channels currently set for force subscription. Users must join these to use the bot.\n\n"
        "Click on a channel to view its details or remove it. Click '➕ Add New Channel' to add another one.",
        reply_markup=InlineKeyboardMarkup(buttons)
    )

@bot.on_callback_query(filters.regex(r"^addfsub_step1$"))
async def add_fsub_step1_callback(client: Client, callback_query: CallbackQuery):
    user_id = callback_query.from_user.id
    if not is_admin(user_id):
        await callback_query.answer("❌ Not authorized.", show_alert=True)
        return

    admin_fsub_state[user_id] = {'step': 'await_channel_id'}
    await callback_query.message.edit_text(
        "Please send the <b>Channel ID</b> (e.g., -1001234567890) or the channel's public username (e.g., @channelname).\n\n"
        "<b>Important:</b> Make sure the bot is an <b>admin</b> in the channel with 'Invite Users' permission to generate a link, and 'Delete Messages' permission for future management. 📝"
    )
    await callback_query.answer()

@bot.on_callback_query(filters.regex(r"^viewfsub_(-?\d+)$"))
async def view_fsub_callback(client: Client, callback_query: CallbackQuery):
    user_id = callback_query.from_user.id
    if not is_admin(user_id):
        await callback_query.answer("❌ Not authorized.", show_alert=True)
        return

    channel_id = int(callback_query.data.split('_')[1])
    channel_info = next((c for c in FORCE_SUB_CHANNELS if c['channel_id'] == channel_id), None)

    if not channel_info:
        await callback_query.answer("Channel not found in configuration.", show_alert=True)
        await set_fsub_cmd(client, callback_query.message) # Refresh menu
        return

    text = (
        f"<b>Force Subscribe Channel Details:</b>\n"
        f"ID: <code>{channel_info['channel_id']}</code>\n"
        f"Name: {html.escape(channel_info.get('name', 'N/A'))}\n"
        f"Link: {html.escape(channel_info.get('link', 'N/A'))}"
    )

    reply_markup = InlineKeyboardMarkup([
        [InlineKeyboardButton("🗑️ Remove Channel", callback_data=f"removefsub_{channel_id}")],
        [InlineKeyboardButton("⬅️ Back to List", callback_data="back_to_fsub_list")]
    ])

    await callback_query.message.edit_text(text, reply_markup=reply_markup)
    await callback_query.answer()

@bot.on_callback_query(filters.regex(r"^removefsub_(-?\d+)$"))
async def remove_fsub_callback(client: Client, callback_query: CallbackQuery):
    user_id = callback_query.from_user.id
    if not is_admin(user_id):
        await callback_query.answer("❌ Not authorized.", show_alert=True)
        return

    channel_id = int(callback_query.data.split('_')[1])

    result = force_sub_channels_collection.delete_one({'channel_id': channel_id})
    if result.deleted_count > 0:
        await load_force_sub_channels() # Reload global list
        await callback_query.answer("Channel removed successfully!", show_alert=True)
        await set_fsub_cmd(client, callback_query.message) # Refresh menu
        logger.info(f"Admin {user_id} removed force sub channel: {channel_id}")
    else:
        await callback_query.answer("Channel not found in database.", show_alert=True)
        await set_fsub_cmd(client, callback_query.message) # Refresh menu

@bot.on_callback_query(filters.regex(r"^back_to_fsub_list$"))
async def back_to_fsub_list_callback(client: Client, callback_query: CallbackQuery):
    user_id = callback_query.from_user.id
    if not is_admin(user_id):
        await callback_query.answer("❌ Not authorized.", show_alert=True)
        return

    await set_fsub_cmd(client, callback_query.message) # Re-send the main fsub menu
    await callback_query.answer()

# NEW: Admin command for setting data channel
def _has_setconfig_back_button(msg: Message | None) -> bool:
    """Checks if a /configupload message currently displays the Back to /settings button."""
    if not msg or not getattr(msg, "reply_markup", None):
        return False
    for row in getattr(msg.reply_markup, "inline_keyboard", []):
        for btn in row:
            if getattr(btn, "callback_data", None) == "sc_home":
                return True
    return False


@bot.on_message(filters.command("configupload") & filters.private & admin_only)
async def config_upload_cmd(client: Client, message: Message, edit_message: Message = None, show_setconfig_back: bool = False):
    """Admin command to configure upload settings."""
    milestones_str = "\n".join([f"   • {k} videos -> {v} hours" for k, v in sorted(UPLOAD_CONFIG.get('milestones', {}).items(), key=lambda x: int(x[0]))])
    if not milestones_str:
        milestones_str = "   <i>None set</i>"

    expiry_text = "Disabled (Permanent) ♾️" if UPLOAD_CONFIG.get('temp_scrolls_expiry_hours', 0) == 0 else f"{UPLOAD_CONFIG['temp_scrolls_expiry_hours']} hours"
    text = (
        "⚙️ <b>Upload Configuration</b>\n\n"
        f"🔢 <b>Min Uploads for Reward:</b> {UPLOAD_CONFIG.get('min_upload_count', 1)} videos\n"
        f"⏳ <b>Max Pending Uploads:</b> {UPLOAD_CONFIG.get('max_pending', 30)} videos\n"
        f"📅 <b>Daily Max per User:</b> {UPLOAD_CONFIG['daily_max']} videos\n"
        f"📜 <b>Auto-give Scrolls:</b> {'Enabled ✅' if UPLOAD_CONFIG['auto_give_scrolls'] else 'Disabled ❌'}\n"
        f"➕ <b>Scrolls Amount:</b> {UPLOAD_CONFIG['temp_scrolls_amount']}\n"
        f"🕒 <b>Scrolls Expiry:</b> {expiry_text}\n"
        f"🎁 <b>Base Token Reward:</b> {UPLOAD_CONFIG.get('reward_tokens_hours', 2.0)} hours\n"
        f"⏳ <b>Session Limit:</b> {UPLOAD_CONFIG.get('session_limit_count', 10)} vids / {UPLOAD_CONFIG.get('session_limit_minutes', 10)} mins\n\n"
        f"🏆 <b>Milestones:</b> {'Enabled ✅' if UPLOAD_CONFIG.get('milestones_enabled') else 'Disabled ❌'}\n"
        f"{milestones_str}\n\n"
        "Tap a button to change a setting:"
    )

    rows = [
        [InlineKeyboardButton("🔢 Min Uploads", callback_data="cfg_upl_min_count"), InlineKeyboardButton("⏳ Max Pending", callback_data="cfg_upl_max_pending")],
        [InlineKeyboardButton("📅 Daily Max", callback_data="cfg_upl_daily"), InlineKeyboardButton("📜 Toggle Scrolls", callback_data="cfg_upl_toggle_scrolls")],
        [InlineKeyboardButton("➕ Scrolls Amt", callback_data="cfg_upl_scroll_amt"), InlineKeyboardButton("🕒 Scrolls Expiry", callback_data="cfg_upl_scroll_exp"), InlineKeyboardButton("📴 Disable Expiry", callback_data="cfg_upl_disable_expiry")],
        [InlineKeyboardButton("🎁 Token Reward", callback_data="cfg_upl_reward_tokens"), InlineKeyboardButton("🏆 Milestones", callback_data="cfg_upl_toggle_milestones")],
        [InlineKeyboardButton("⏲️ Session Limit", callback_data="cfg_upl_sess_cnt"), InlineKeyboardButton("⏱️ Session Time", callback_data="cfg_upl_sess_min")],
        [InlineKeyboardButton("📝 Edit Milestones", callback_data="cfg_upl_edit_milestones")],
    ]
    if show_setconfig_back:
        rows.append([InlineKeyboardButton("🔙 Back to /settings", callback_data="sc_home")])
    reply_markup = InlineKeyboardMarkup(rows)

    if edit_message is not None:
        await safe_edit_or_send(client, edit_message.chat.id, text, reply_markup=reply_markup, edit_message=edit_message)
    else:
        await message.reply(text, reply_markup=reply_markup)

@bot.on_callback_query(filters.regex(r"^cfg_upl_(.+)$"))
async def config_upload_callback(client: Client, callback_query: CallbackQuery):
    """Handles configuration setting changes."""
    user_id = callback_query.from_user.id
    if not is_admin(user_id):
        return

    setting = callback_query.data[8:]
    has_back = _has_setconfig_back_button(callback_query.message)

    if setting == "cancel":
        admin_rename_category_state.pop(user_id, None)
        await safe_edit_or_send(client, callback_query.message.chat.id, "❌ Edit cancelled.", edit_message=callback_query.message)
        await callback_query.answer("Cancelled")
        return

    if setting == "disable_expiry":
        UPLOAD_CONFIG['temp_scrolls_expiry_hours'] = 0
        settings_collection.update_one({'_id': 'upload_config'}, {'$set': {'settings': UPLOAD_CONFIG}}, upsert=True)
        await callback_query.answer("Scrolls expiry disabled (scrolls are now permanent)!")
        await config_upload_cmd(client, callback_query.message, edit_message=callback_query.message, show_setconfig_back=has_back)
        return

    if setting == "toggle_scrolls":
        UPLOAD_CONFIG['auto_give_scrolls'] = not UPLOAD_CONFIG['auto_give_scrolls']
        settings_collection.update_one({'_id': 'upload_config'}, {'$set': {'settings': UPLOAD_CONFIG}}, upsert=True)
        await callback_query.answer(f"Auto-give scrolls: {'Enabled' if UPLOAD_CONFIG['auto_give_scrolls'] else 'Disabled'}")
        await config_upload_cmd(client, callback_query.message, edit_message=callback_query.message, show_setconfig_back=has_back)
        return

    if setting == "toggle_milestones":
        UPLOAD_CONFIG['milestones_enabled'] = not UPLOAD_CONFIG.get('milestones_enabled', False)
        settings_collection.update_one({'_id': 'upload_config'}, {'$set': {'settings': UPLOAD_CONFIG}}, upsert=True)
        await callback_query.answer(f"Milestones: {'Enabled' if UPLOAD_CONFIG['milestones_enabled'] else 'Disabled'}")
        await config_upload_cmd(client, callback_query.message, edit_message=callback_query.message, show_setconfig_back=has_back)
        return

    prompt_map = {
        "min_count": "Enter <b>minimum videos</b> user must upload to get a reward (e.g., <code>5</code>):",
        "max_pending": "Enter <b>maximum pending uploads</b> allowed per user (e.g., <code>30</code>):",
        "daily": "Enter new <b>daily maximum</b> videos per user (e.g., <code>100</code>):",
        "scroll_amt": f"Enter new <b>temporary scrolls</b> amount per upload (Current: <code>{UPLOAD_CONFIG['temp_scrolls_amount']}</code>):",
        "scroll_exp": f"Enter new <b>scrolls expiry</b> in hours (Current: <code>{UPLOAD_CONFIG['temp_scrolls_expiry_hours']}</code>):",
        "reward_tokens": f"Enter <b>token reward hours</b> for reaching min uploads (Current: <code>{UPLOAD_CONFIG.get('reward_tokens_hours', 2.0)}</code>):",
        "sess_cnt": f"Enter <b>max videos</b> allowed per session (Current: <code>{UPLOAD_CONFIG.get('session_limit_count', 10)}</code>):",
        "sess_min": f"Enter <b>session duration</b> in minutes (Current: <code>{UPLOAD_CONFIG.get('session_limit_minutes', 10)}</code>):",
        "edit_milestones": "Enter milestones in <code>count:hours</code> format, separated by commas (e.g., <code>5:2,10:4</code>), or <code>none</code>:"
    }
    if setting not in prompt_map:
        await callback_query.answer("Unknown option.", show_alert=True)
        return

    clear_admin_input_states(user_id, preserve="rename_category")
    admin_rename_category_state[user_id] = {'step': f'cfg_upl_{setting}', 'from_sc': has_back}
    cancel_kb = InlineKeyboardMarkup([[InlineKeyboardButton("❌ Cancel", callback_data="cfg_upl_cancel")]])
    await callback_query.message.reply(prompt_map[setting] + "\n\nTap <b>❌ Cancel</b> or send <code>cancel</code> to abort.", reply_markup=cancel_kb)
    await callback_query.answer()

@bot.on_message(filters.command("setreviewchat") & filters.private & admin_only)
async def set_review_chat_cmd(client: Client, message: Message):
    """Admin command to set the review chat ID."""
    user_id = message.from_user.id
    logger.info(f"Admin {user_id} initiated /setreviewchat command.")

    args = message.text.split()
    if len(args) < 2:
        # Prompt to send ID if not provided in command
        admin_data_channel_state[user_id] = {'step': 'await_review_chat_id'} # Reuse data channel state conceptually or create new
        await message.reply("Please send the **Chat ID** of the group/channel where uploads should be reviewed. 📝")
        return

    try:
        chat_id = int(args[1])
        global REVIEW_CHAT_ID
        REVIEW_CHAT_ID = chat_id
        settings_collection.update_one(
            {'_id': 'upload_config'},
            {'$set': {'review_chat_id': chat_id}},
            upsert=True
        )
        await message.reply(f"✅ Review chat ID set to ` {chat_id} `.")
        logger.info(f"Admin {user_id} set review chat ID to {chat_id}")
    except ValueError:
        await message.reply("Invalid Chat ID. Please provide a valid integer.")

@bot.on_message(filters.command("setdata") & filters.private & admin_only)
async def set_data_cmd(client: Client, message: Message):
    user_id = message.from_user.id
    logger.info(f"Admin {user_id} initiated /setdata command.")

    current_data_channel_id = DATA_CHANNEL_ID
    text = "<b>Video Storage Channel Configuration:</b>\n\n"
    buttons = []

    if current_data_channel_id:
        try:
            chat = await client.get_chat(current_data_channel_id)
            channel_name = chat.title
            text += f"Currently set to: <b>{html.escape(channel_name)}</b> (ID: <code>{current_data_channel_id}</code>)\n\n"
            buttons.append([InlineKeyboardButton("🗑️ Remove Data Channel", callback_data="removedatachannel")])
        except Exception as e:
            logger.warning(f"Could not get info for current data channel {current_data_channel_id}: {e}")
            text += f"Currently set to: <b>Invalid Channel</b> (ID: <code>{current_data_channel_id}</code>)\n\n"
    else:
        text += "No video storage channel is currently configured.\n\n"

    text += "Click '✏️ Set/Change Data Channel' to configure or update it."
    buttons.append([InlineKeyboardButton("✏️ Set/Change Data Channel", callback_data="setdatachannel_step1")])

    await message.reply(text, reply_markup=InlineKeyboardMarkup(buttons))

@bot.on_callback_query(filters.regex(r"^setdatachannel_step1$"))
async def set_data_channel_step1_callback(client: Client, callback_query: CallbackQuery):
    user_id = callback_query.from_user.id
    if not is_admin(user_id):
        await callback_query.answer("❌ Not authorized.", show_alert=True)
        return

    admin_data_channel_state[user_id] = {'step': 'await_channel_id'}
    await callback_query.message.edit_text(
        "Please send the <b>Channel ID</b> (e.g., -1001234567890) or the channel's public username (e.g., @channelname).\n\n"
        "<b>Important:</b> Make sure the bot is an <b>admin</b> in this channel with 'Post Messages' and 'Delete Messages' permissions. 📝"
    )
    await callback_query.answer()

@bot.on_callback_query(filters.regex(r"^removedatachannel$"))
async def remove_data_channel_callback(client: Client, callback_query: CallbackQuery):
    user_id = callback_query.from_user.id
    if not is_admin(user_id):
        await callback_query.answer("❌ Not authorized.", show_alert=True)
        return

    result = data_channel_collection.delete_one({'_id': 'data_channel'})
    if result.deleted_count > 0:
        await load_data_channel_id() # Reload global variable
        await callback_query.answer("Data channel removed successfully!", show_alert=True)
        await set_data_cmd(client, callback_query.message) # Refresh menu
        logger.info(f"Admin {user_id} removed data channel.")
    else:
        await callback_query.answer("No data channel found to remove.", show_alert=True)
        await set_data_cmd(client, callback_query.message) # Refresh menu


async def _handle_shortener_toggle_cmd(message: Message, disable: bool):
    """Shared wrapper for /turnoff_shortener and /turnon_shortener."""
    if message.command[0] in ("turnoff", "turnon"):
        if len(message.command) < 2 or message.command[1].lower() != "shortener":
            return
    set_cfg("SHORTENER_DISABLED", disable)
    state_txt = "turned OFF 🚫" if disable else "turned ON 🔓"
    await message.reply(f"✅ URL Shortener has been <b>{state_txt}</b>. <i>(Tip: also in /settings → Protection &amp; Display)</i>")


@bot.on_message(filters.command(["turnoff_shortener", "turnoff"]) & filters.private & admin_only)
async def turnoff_shortener_cmd(client: Client, message: Message):
    await _handle_shortener_toggle_cmd(message, disable=True)


@bot.on_message(filters.command(["turnon_shortener", "turnon"]) & filters.private & admin_only)
async def turnon_shortener_cmd(client: Client, message: Message):
    await _handle_shortener_toggle_cmd(message, disable=False)


@bot.on_message(filters.command("shortener_status") & filters.private & admin_only)
async def shortener_status_cmd(client: Client, message: Message):
    status = "Disabled 🚫" if get_cfg_bool("SHORTENER_DISABLED", False) else "Enabled 🔓"
    await message.reply(f"📊 <b>URL Shortener Status:</b> {status}")


def _token_button_panel_markup() -> tuple[str, InlineKeyboardMarkup]:
    hidden = get_cfg_bool("TOKEN_BUTTON_DISABLED", False)
    status_text = "🕵️ Invisible (Hidden)" if hidden else "👁️ Visible (Shown)"
    text = (
        "📊 <b>Red Token Button Configuration</b> ⚙️\n\n"
        f"The 'Get Red Token' button is currently: <b>{status_text}</b>\n\n"
        "Tap below to toggle, or use <code>/configtokenbutton on|off</code>:"
    )
    kb = InlineKeyboardMarkup([[
        InlineKeyboardButton("👁️ Make Visible", callback_data="cfg_tkn_btn_on"),
        InlineKeyboardButton("🕵️ Make Invisible", callback_data="cfg_tkn_btn_off"),
    ]])
    return text, kb


@bot.on_message(filters.command("configtokenbutton") & filters.private & admin_only)
async def config_token_button_cmd(client: Client, message: Message):
    """Admin command to configure the visibility of the 'Get Red Token' purchase button."""
    args = message.text.split()
    if len(args) > 1:
        action = args[1].lower()
        if action in ("on", "visible", "show", "true", "enable"):
            set_cfg("TOKEN_BUTTON_DISABLED", False)
            await message.reply("✅ 'Get Red Token' button is now <b>VISIBLE</b> to all users. 👁️")
        elif action in ("off", "invisible", "hide", "false", "disable"):
            set_cfg("TOKEN_BUTTON_DISABLED", True)
            await message.reply("✅ 'Get Red Token' button is now <b>INVISIBLE</b> (hidden) for all users. 🕵️")
        else:
            await message.reply("❌ Invalid argument. Use: <code>on</code> or <code>off</code>.")
        return
    text, kb = _token_button_panel_markup()
    await message.reply(text, reply_markup=kb)


@bot.on_callback_query(filters.regex(r"^cfg_tkn_btn_(on|off)$"))
async def config_token_button_callback(client: Client, callback_query: CallbackQuery):
    if not is_admin(callback_query.from_user.id):
        await callback_query.answer("❌ Not authorized. 🚫", show_alert=True)
        return
    disable = callback_query.data.endswith("_off")
    set_cfg("TOKEN_BUTTON_DISABLED", disable)
    await callback_query.answer("✅ 'Get Red Token' button is now " + ("invisible!" if disable else "visible!"), show_alert=True)
    text, kb = _token_button_panel_markup()
    await safe_edit_or_send(client, callback_query.message.chat.id, text, reply_markup=kb, edit_message=callback_query.message)


@bot.on_message(filters.text & filters.private & non_command)
async def handle_text_input(client: Client, message: Message):
    """Handles text input for various multi-step commands for owner and admins."""
    user_id = message.from_user.id
    text_input = message.text.strip()

    # --- Owner-only state handling ---
    if is_owner(user_id):
        if user_id in owner_add_admin_state and owner_add_admin_state[user_id].get('step') == 'await_user_id':
            try:
                user_id_to_add = int(text_input)
                if user_id_to_add in BOT_ADMINS:
                    await message.reply("This user is already an admin.")
                    return

                BOT_ADMINS.add(user_id_to_add)
                # Persist change to DB
                settings_collection.update_one(
                    {'_id': 'bot_settings'},
                    {'$addToSet': {'admins': user_id_to_add}},
                    upsert=True
                )
                await message.reply(f"✅ User {user_id_to_add} has been promoted to admin.")
                logger.info(f"Owner {user_id} added new admin: {user_id_to_add}")

            except ValueError:
                await message.reply("Invalid User ID. Please send a valid integer ID.")
            except Exception as e:
                await message.reply(f"An error occurred: {e}")
                logger.error(f"Error in /addadmin flow: {e}")
            finally:
                del owner_add_admin_state[user_id]
            return

    # --- Admin-only state handling ---
    if is_admin(user_id):
        if user_id in admin_delete_user_state and admin_delete_user_state[user_id].get('step') == 'await_user_id':
            try:
                target_user_id = int(text_input)
                result_msg = await perform_user_deletion(client, user_id, target_user_id)
                await message.reply(result_msg)
            except ValueError:
                await message.reply("Invalid User ID. Please send a valid integer ID.")
            except Exception as e:
                await message.reply(f"An error occurred: {e}")
                logger.error(f"Error in /deleteuser interactive flow: {e}")
            finally:
                del admin_delete_user_state[user_id]
            return

        if user_id in admin_shortener_setup_state and admin_shortener_setup_state[user_id].get('step') == 'await_template_url':
            template_url = text_input

            if not template_url.startswith("http://") and not template_url.startswith("https://"):
                await message.reply("Invalid URL. Please send a valid URL starting with `http://` or `https://`.")
                logger.warning(f"Admin {user_id} provided invalid template URL format for shortener: {template_url}")
                return

            if '{long_url}' not in template_url:
                await message.reply(
                    "❌ Error: The template URL must contain `{long_url}` as a placeholder for the URL to be shortened.\n\n"
                    "Please send the correct template URL. 📝"
                )
                logger.warning(f"Admin {user_id} provided template URL without {{long_url}} placeholder for shortener: {template_url}")
                return

            if 'api=' not in template_url:
                await message.reply(
                    "❌ Error: The template URL must contain an 'api=' parameter with your API key.\n\n"
                    "Example: `https://get2short.com/st?api=YOUR_API_KEY&url={long_url}`\n"
                    "Please send the correct template URL. 📝"
                )
                logger.warning(f"Admin {user_id} provided template URL without 'api=' parameter for shortener: {template_url}")
                return

            try:
                settings_collection.update_one(
                    {'_id': 'shortener_config'},
                    {'$set': {'template_url': template_url}},
                    upsert=True
                )
                del admin_shortener_setup_state[user_id]
                await message.reply("✅ Shortener API Template URL Set Successfully!")
                logger.info(f"Admin {user_id} successfully set shortener template URL: {template_url}")
            except Exception as e:
                logger.error(f"Error saving shortener template URL for admin {user_id}: {e}", exc_info=True)
                await message.reply("❌ Failed to save shortener configuration. Please try again. 🐛")
                del admin_shortener_setup_state[user_id]
            return

        if user_id in admin_rename_category_state:
            current_step = admin_rename_category_state[user_id].get('step')

            if current_step == 'chg_cat_await_video':
                video_uuid = text_input
                video_doc = media_collection.find_one({"uuid": video_uuid})
                if not video_doc:
                    await message.reply("❌ Video not found in database. Please send a valid UUID or send a video.")
                    return

                categories = get_categories(for_admin_use=True)
                if not categories:
                    await message.reply("⚠️ No categories available. Please create one using /addcategory first.")
                    del admin_rename_category_state[user_id]
                    return

                buttons = []
                for idx, cat in enumerate(categories):
                    buttons.append([InlineKeyboardButton(f"🗂️ {cat}", callback_data=f"chg_cat_{video_uuid}_{idx}")])

                await message.reply(
                    f"Select the **new category** for this video (Current: <code>{video_doc.get('category')}</code>):",
                    reply_markup=InlineKeyboardMarkup(buttons)
                )
                del admin_rename_category_state[user_id]
                return

            if current_step == 'await_old_name':
                old_name = text_input

                if old_name == "default (all)":
                    await message.reply("❌ The 'default (all)' category cannot be renamed.")
                    del admin_rename_category_state[user_id]
                    return

                valid, error = validate_category_name(old_name)
                if not valid:
                    await message.reply(f"❌ Invalid old category name: {error}. Please try again. 📝")
                    logger.warning(f"Admin {user_id} provided invalid old category name for rename: {old_name}")
                    return

                if not categories_collection.find_one({'name': old_name}):
                    await message.reply(f"❌ Category '<b>{html.escape(old_name)}</b>' does not exist. Please send an existing category name. 🧐")
                    logger.warning(f"Admin {user_id} tried to rename non-existent category: {old_name}")
                    return

                admin_rename_category_state[user_id]['old_name'] = old_name
                admin_rename_category_state[user_id]['step'] = 'await_new_name'
                await message.reply(f"Okay, the current category is '<b>{html.escape(old_name)}</b>'. Now send the <b>new name</b> for this category. 📝")
                logger.info(f"Admin {user_id} set old category name to '{old_name}'. Awaiting new name.")
                return

            elif current_step == 'await_new_name':
                new_name = text_input
                old_name = admin_rename_category_state[user_id].get('old_name')

                valid, error = validate_category_name(new_name)
                if not valid:
                    await message.reply(f"❌ Invalid new category name: {error}. Please try again. 📝")
                    logger.warning(f"Admin {user_id} provided invalid new category name for rename: {new_name}")
                    return

                if categories_collection.find_one({'name': new_name}):
                    await message.reply(f"❌ Category '<b>{html.escape(new_name)}</b>' already exists. Please choose a different new name. 🧐")
                    logger.warning(f"Admin {user_id} tried to rename to an existing category: {new_name}")
                    return

                try:
                    categories_collection.update_one({'name': old_name}, {'$set': {'name': new_name}})
                    logger.info(f"Category '{old_name}' renamed to '{new_name}' in categories_collection.")

                    media_collection.update_many({'category': old_name}, {'$set': {'category': new_name}})
                    logger.info(f"Updated media_collection documents from '{old_name}' to '{new_name}'.")

                    users_collection.update_many(
                        {'bookmarked_videos.category': old_name},
                        {'$set': {'bookmarked_videos.$[elem].category': new_name}},
                        array_filters=[{'elem.category': old_name}]
                    )
                    logger.info(f"Updated bookmarked_videos in users_collection from '{old_name}' to '{new_name}'.")

                    history_collection.update_many(
                        {'history.category': old_name},
                        {'$set': {'history.$[elem].category': new_name}},
                        array_filters=[{'elem.category': old_name}]
                    )
                    logger.info(f"Updated history in history_collection from '{old_name}' to '{new_name}'.")

                    all_users_with_last_viewed = users_collection.find({'last_viewed_per_category': {'$exists': True}})
                    for user_doc in all_users_with_last_viewed:
                        user_id_to_update = user_doc['user_id']
                        last_viewed_map = user_doc['last_viewed_per_category']
                        if old_name in last_viewed_map:
                            video_uuid_to_move = last_viewed_map.pop(old_name)
                            last_viewed_map[new_name] = video_uuid_to_move
                            users_collection.update_one(
                                {'user_id': user_id_to_update},
                                {'$set': {'last_viewed_per_category': last_viewed_map}}
                            )
                            logger.info(f"Updated last_viewed_per_category for user {user_id_to_update} from '{old_name}' to '{new_name}'.")

                    await message.reply(f"✅ Category '<b>{html.escape(old_name)}</b>' successfully renamed to '<b>{html.escape(new_name)}</b>'! 🎉")
                    logger.info(f"Admin {user_id} successfully renamed category from '{old_name}' to '{new_name}'.")

                except Exception as e:
                    logger.error(f"Error renaming category for admin {user_id}: {e}", exc_info=True)
                    await message.reply("❌ An error occurred while renaming the category. Please try again. 🐛")
                finally:
                    del admin_rename_category_state[user_id]
                return

        # NEW: Admin Fsub state handling
        if user_id in admin_fsub_state and admin_fsub_state[user_id].get('step') == 'await_channel_id':
            try:
                channel_identifier = text_input
                try:
                    # This will handle both integer IDs and string usernames (@channelname)
                    chat = await client.get_chat(channel_identifier)
                    channel_id = chat.id
                    channel_name = chat.title
                except Exception as e:
                    logger.error(f"Error getting chat info for identifier {channel_identifier}: {e}")
                    await message.reply(f"❌ Could not find the channel or bot is not a member. Please check the ID/username and try again. Error: {e}")
                    return

                if force_sub_channels_collection.find_one({'channel_id': channel_id}):
                    await message.reply("This channel is already in the force subscribe list.")
                    del admin_fsub_state[user_id]
                    return

                try:
                    invite_link = await client.export_chat_invite_link(channel_id)
                except ChatAdminRequired:
                    await message.reply("❌ Bot is not an admin in this channel or lacks 'Invite Users' permission. Please add the bot as admin and try again.")
                    return
                except Exception as e:
                    logger.error(f"Error getting invite link for channel {channel_id}: {e}")
                    await message.reply(f"An unexpected error occurred while getting the invite link: {e}")
                    return

                force_sub_channels_collection.insert_one({
                    'channel_id': channel_id,
                    'name': channel_name,
                    'link': invite_link,
                    'added_by': user_id,
                    'added_at': datetime.now(timezone.utc)
                })
                await load_force_sub_channels() # Reload global list
                await message.reply(f"✅ Channel '<b>{html.escape(channel_name)}</b>' (<code>{channel_id}</code>) added to force subscribe list.")
                logger.info(f"Admin {user_id} added force sub channel: {channel_id}")

            except Exception as e:
                await message.reply(f"An error occurred: {e}")
                logger.error(f"Error in /setfsub flow: {e}")
            finally:
                del admin_fsub_state[user_id]
            return

        # NEW: Upload Config state handling
        if user_id in admin_rename_category_state and admin_rename_category_state[user_id].get('step', '').startswith('cfg_upl_'):
            st = admin_rename_category_state[user_id]
            setting = st['step'][8:]
            from_sc = bool(st.get('from_sc'))
            if text_input.lower() == "cancel":
                del admin_rename_category_state[user_id]
                await message.reply("❌ Cancelled upload setting edit.")
                return
            try:
                if setting == "min_count":
                    val = int(text_input)
                    if val < 1:
                        await message.reply("❌ Minimum upload count must be at least 1. Try again or send <code>cancel</code>.")
                        return
                    UPLOAD_CONFIG['min_upload_count'] = val
                elif setting == "max_pending":
                    val = int(text_input)
                    if val < 1:
                        await message.reply("❌ Maximum pending count must be at least 1. Try again or send <code>cancel</code>.")
                        return
                    UPLOAD_CONFIG['max_pending'] = val
                elif setting == "daily":
                    UPLOAD_CONFIG['daily_max'] = int(text_input)
                elif setting == "scroll_amt":
                    UPLOAD_CONFIG['temp_scrolls_amount'] = int(text_input)
                elif setting == "scroll_exp":
                    UPLOAD_CONFIG['temp_scrolls_expiry_hours'] = int(text_input)
                elif setting == "reward_tokens":
                    UPLOAD_CONFIG['reward_tokens_hours'] = float(text_input)
                elif setting == "sess_cnt":
                    UPLOAD_CONFIG['session_limit_count'] = int(text_input)
                elif setting == "sess_min":
                    UPLOAD_CONFIG['session_limit_minutes'] = int(text_input)
                elif setting == "edit_milestones":
                    new_milestones = {}
                    parts = text_input.replace(" ", "").split(",")
                    for part in parts:
                        if ":" in part:
                            k, v = part.split(":", 1)
                            if k.isdigit():
                                try:
                                    new_milestones[k] = float(v)
                                except ValueError:
                                    continue
                    if not new_milestones and text_input.strip().lower() != "none":
                        await message.reply("❌ Invalid format. Use <code>count:hours</code>, e.g., <code>5:2,10:4</code>, or send <code>cancel</code>.")
                        return
                    UPLOAD_CONFIG['milestones'] = new_milestones

                settings_collection.update_one({'_id': 'upload_config'}, {'$set': {'settings': UPLOAD_CONFIG}}, upsert=True)
                del admin_rename_category_state[user_id]
                await message.reply(f"✅ Setting <b>{html.escape(setting)}</b> updated!")
                await config_upload_cmd(client, message, show_setconfig_back=from_sc)
            except ValueError:
                await message.reply("❌ Invalid input. Please provide a numeric value or send <code>cancel</code>.")
            return

        # NEW: Admin Review Chat state handling
        if user_id in admin_data_channel_state and admin_data_channel_state[user_id].get('step') == 'await_review_chat_id':
            try:
                chat_id = int(text_input)
                global REVIEW_CHAT_ID
                REVIEW_CHAT_ID = chat_id
                settings_collection.update_one(
                    {'_id': 'upload_config'},
                    {'$set': {'review_chat_id': chat_id}},
                    upsert=True
                )
                await message.reply(f"✅ Review chat ID set to ` {chat_id} `.")
                logger.info(f"Admin {user_id} set review chat ID to {chat_id}")
            except ValueError:
                await message.reply("Invalid Chat ID. Please provide a valid integer.")
            finally:
                del admin_data_channel_state[user_id]
            return

        # NEW: Admin Data Channel state handling
        if user_id in admin_data_channel_state and admin_data_channel_state[user_id].get('step') == 'await_channel_id':
            try:
                channel_identifier = text_input
                try:
                    chat = await client.get_chat(channel_identifier)
                    channel_id = chat.id
                    channel_name = chat.title
                except Exception as e:
                    logger.error(f"Error getting chat info for identifier {channel_identifier}: {e}")
                    await message.reply(f"❌ Could not find the channel or bot is not a member. Please check the ID/username and try again. Error: {e}")
                    return

                try:
                    # Check if bot has necessary permissions
                    me = await client.get_me()
                    member = await client.get_chat_member(channel_id, me.id)
                    # FIX: Access permissions via member.privileges for administrators
                    if not (member.status in [ChatMemberStatus.ADMINISTRATOR, ChatMemberStatus.OWNER] and member.privileges and member.privileges.can_post_messages and member.privileges.can_delete_messages):
                        await message.reply("❌ Bot is not an admin in this channel or lacks necessary permissions ('Post Messages' and 'Delete Messages'). Please grant them and try again.")
                        return
                except ChatAdminRequired:
                    await message.reply("❌ Bot is not an admin in this channel. Please add the bot as admin and try again.")
                    return
                except Exception as e:
                    logger.error(f"Error checking bot permissions in channel {channel_id}: {e}")
                    await message.reply(f"An unexpected error occurred while checking permissions: {e}")
                    return

                data_channel_collection.update_one(
                    {'_id': 'data_channel'},
                    {'$set': {'channel_id': channel_id, 'name': channel_name, 'set_by': user_id, 'set_at': datetime.now(timezone.utc)}},
                    upsert=True
                )
                await load_data_channel_id() # Reload global variable
                await message.reply(f"✅ Video storage channel set to '<b>{html.escape(channel_name)}</b>' (<code>{channel_id}</code>).")
                logger.info(f"Admin {user_id} set data channel: {channel_id}")

            except Exception as e:
                await message.reply(f"An error occurred: {e}")
                logger.error(f"Error in /setdata flow: {e}")
            finally:
                del admin_data_channel_state[user_id]
            return

        # --- /setmsg interactive text input ---
        if user_id in admin_setmsg_state:
            st = admin_setmsg_state[user_id]
            if text_input.lower() == "cancel":
                del admin_setmsg_state[user_id]
                await message.reply("❌ Cancelled <code>/setmsg</code> edit.")
                return
            mode = st.get("mode")
            msg_idx = st.get("msg_idx")
            msg_page = st.get("page", 0)
            msg_key = MESSAGE_KEYS_LIST[msg_idx] if (msg_idx is not None and 0 <= msg_idx < len(MESSAGE_KEYS_LIST)) else None

            if mode == "edit_text" and msg_key:
                entry = get_msg_entry(msg_key)
                max_len = entry.get("max_len", 4096)
                allow_html = entry.get("allow_html", True)
                raw_text = message.text  # preserve admin formatting/newlines
                sample_vars = dict(entry.get("sample_vars") or {})
                ok, err = validate_template_format(raw_text, sample_vars)
                if ok:
                    ok, err = validate_html_and_length(raw_text, max_len=max_len, allow_html=allow_html)
                if ok:
                    sample_rendered = safe_format(raw_text, **sample_vars)
                    ok2, err2 = validate_html_and_length(sample_rendered, max_len=max_len, allow_html=allow_html)
                    if not ok2:
                        ok, err = False, f"Rendered preview check failed: {err2}"
                if not ok:
                    await message.reply(
                        f"❌ <b>Validation Failed:</b> {html.escape(err)}\n\n"
                        f"Please fix and send again, or send <code>cancel</code> to abort."
                    )
                    return
                save_msg_override(msg_key, text=raw_text)
                del admin_setmsg_state[user_id]
                await message.reply(f"✅ Saved updated text for <b>{html.escape(entry.get('title', msg_key))}</b>!")
                await send_setmsg_detail(client, message.chat.id, msg_idx, page=msg_page)
                return

            if mode in ("edit_btn_label", "edit_btn_url") and msg_key:
                b_idx = st.get("btn_idx", 0)
                entry = get_msg_entry(msg_key)
                btns = copy.deepcopy(entry.get("buttons", []))
                if not (0 <= b_idx < len(btns)):
                    del admin_setmsg_state[user_id]
                    await message.reply("❌ Button not found.")
                    return
                if mode == "edit_btn_label":
                    if len(text_input) > 64:
                        await message.reply("❌ Button label is too long (max 64 chars). Try again or send <code>cancel</code>.")
                        return
                    ok_fmt, err_fmt = validate_template_format(text_input, entry.get("sample_vars"))
                    if not ok_fmt:
                        await message.reply(f"❌ {html.escape(err_fmt)}\n\nTry again or send <code>cancel</code>.")
                        return
                    btns[b_idx]["label"] = text_input
                else:
                    if not (text_input.startswith("http://") or text_input.startswith("https://") or text_input.startswith("tg://") or ("{" in text_input and "}" in text_input)):
                        await message.reply("❌ URL must start with <code>http://</code>, <code>https://</code>, <code>tg://</code>, or use a valid placeholder like <code>{buy_url}</code>. Try again or send <code>cancel</code>.")
                        return
                    btns[b_idx]["value"] = text_input
                save_msg_override(msg_key, buttons=btns)
                del admin_setmsg_state[user_id]
                await message.reply("✅ Button updated!")
                await send_setmsg_buttons_menu(client, message.chat.id, msg_idx, page=msg_page)
                return

            if mode == "edit_gate_scrolls":
                gate_idx = st.get("gate_idx", 0)
                if not (0 <= gate_idx < len(GATE_KEYS_LIST)):
                    del admin_setmsg_state[user_id]
                    return
                try:
                    cost = int(text_input)
                    if cost < 1 or cost > 100:
                        raise ValueError("Must be 1..100")
                except ValueError:
                    await message.reply("❌ Enter a valid integer between 1 and 100, or send <code>cancel</code>.")
                    return
                gate_key = GATE_KEYS_LIST[gate_idx]
                save_gate_policy(gate_key, {"scroll_cost": cost})
                del admin_setmsg_state[user_id]
                await message.reply(f"✅ Scroll cost updated to <b>{cost}</b>.")
                await send_setmsg_gate_detail(client, message.chat.id, gate_idx)
                return

            if mode == "edit_gate_alert":
                gate_idx = st.get("gate_idx", 0)
                if not (0 <= gate_idx < len(GATE_KEYS_LIST)):
                    del admin_setmsg_state[user_id]
                    return
                if len(text_input) > 200:
                    await message.reply("❌ Alert popup text cannot exceed 200 characters. Try again or send <code>cancel</code>.")
                    return
                gate_key = GATE_KEYS_LIST[gate_idx]
                save_gate_policy(gate_key, {"alert_text": text_input})
                del admin_setmsg_state[user_id]
                await message.reply("✅ Gate popup alert updated!")
                await send_setmsg_gate_detail(client, message.chat.id, gate_idx)
                return

        # --- /setconfig interactive text input ---
        if user_id in admin_setconfig_state:
            st = admin_setconfig_state[user_id]
            if text_input.lower() == "cancel":
                del admin_setconfig_state[user_id]
                await message.reply("❌ Cancelled <code>/setconfig</code> edit.")
                return
            mode = st.get("mode")
            if mode == "edit_key":
                key_idx = st.get("key_idx", -1)
                if not (0 <= key_idx < len(CONFIG_KEYS_LIST)):
                    del admin_setconfig_state[user_id]
                    return
                cfg_key = CONFIG_KEYS_LIST[key_idx]
                meta = CONFIG_SCHEMA[cfg_key]
                ctype = meta["type"]
                try:
                    if ctype == "int":
                        val = int(text_input)
                        if "min" in meta and val < meta["min"]:
                            raise ValueError(f"Minimum allowed is {meta['min']}")
                        if "max" in meta and val > meta["max"]:
                            raise ValueError(f"Maximum allowed is {meta['max']}")
                        if cfg_key == "FAKE_LIKE_MIN" and val > get_cfg_int("FAKE_LIKE_MAX", 95):
                            raise ValueError(f"Cannot exceed Fake Like Max % ({get_cfg_int('FAKE_LIKE_MAX', 95)})")
                        if cfg_key == "FAKE_LIKE_MAX" and val < get_cfg_int("FAKE_LIKE_MIN", 45):
                            raise ValueError(f"Cannot be less than Fake Like Min % ({get_cfg_int('FAKE_LIKE_MIN', 45)})")
                    elif ctype == "float":
                        val = float(text_input)
                        if "min" in meta and val < meta["min"]:
                            raise ValueError(f"Minimum allowed is {meta['min']}")
                    elif ctype == "url":
                        val = text_input
                        if not (val.startswith("http://") or val.startswith("https://") or val.startswith("tg://")):
                            raise ValueError("URL must start with http://, https://, or tg://")
                    else:
                        val = text_input
                        if not val:
                            raise ValueError("Value cannot be empty")
                except ValueError as ve:
                    await message.reply(f"❌ Invalid value: {html.escape(str(ve))}\n\nTry again or send <code>cancel</code>.")
                    return

                key_page = st.get("page", 0)
                set_cfg(cfg_key, val)
                del admin_setconfig_state[user_id]
                await message.reply(f"✅ Updated <b>{html.escape(meta['label'])}</b> to <code>{html.escape(str(val))}</code>.")
                await send_setconfig_detail(client, message.chat.id, key_idx, page=key_page)
                return

            if mode in ("ms_add", "ms_edit", "ms_add_refs", "ms_edit_refs", "ms_edit_tokens", "ms_edit_label"):
                ms = copy.deepcopy(get_all_referral_milestones_raw())
                old_key = st.get("old_key")
                if mode == "ms_add_refs":
                    try:
                        req_count = int(text_input)
                        if req_count < 1:
                            raise ValueError("Referral count must be >= 1.")
                    except ValueError as ve:
                        await message.reply(f"❌ {html.escape(str(ve))}\n\nSend a single number like <code>15</code> or <code>cancel</code>.")
                        return
                    ms[str(req_count)] = {"tokens": req_count, "label": f"{req_count} Referrals", "enabled": True}
                    set_referral_milestones(ms)
                    del admin_setconfig_state[user_id]
                    sorted_keys = sorted(ms.keys(), key=lambda x: int(x) if str(x).isdigit() else 999999)
                    new_idx = sorted_keys.index(str(req_count))
                    await message.reply(f"✅ Added <b>{req_count} Referrals → {req_count} Token(s)</b>! Pick a token preset below if you want to adjust it:")
                    await send_setconfig_milestone_detail(client, message.chat.id, new_idx)
                    return

                if mode == "ms_edit_refs" and old_key in ms:
                    try:
                        req_count = int(text_input)
                        if req_count < 1:
                            raise ValueError("Referral count must be >= 1.")
                    except ValueError as ve:
                        await message.reply(f"❌ {html.escape(str(ve))}\n\nSend a single number like <code>10</code> or <code>cancel</code>.")
                        return
                    tier_data = ms.pop(old_key)
                    if tier_data.get("label") == f"{old_key} Referrals":
                        tier_data["label"] = f"{req_count} Referrals"
                    ms[str(req_count)] = tier_data
                    set_referral_milestones(ms)
                    del admin_setconfig_state[user_id]
                    sorted_keys = sorted(ms.keys(), key=lambda x: int(x) if str(x).isdigit() else 999999)
                    await message.reply(f"✅ Referral requirement updated to <b>{req_count}</b>.")
                    await send_setconfig_milestone_detail(client, message.chat.id, sorted_keys.index(str(req_count)))
                    return

                if mode == "ms_edit_tokens" and old_key in ms:
                    try:
                        tok = int(text_input)
                        if tok < 1:
                            raise ValueError("Tokens must be >= 1.")
                    except ValueError as ve:
                        await message.reply(f"❌ {html.escape(str(ve))}\n\nSend a number like <code>5</code> or <code>cancel</code>.")
                        return
                    ms[old_key].pop("days", None)
                    ms[old_key]["tokens"] = tok
                    set_referral_milestones(ms)
                    del admin_setconfig_state[user_id]
                    sorted_keys = sorted(ms.keys(), key=lambda x: int(x) if str(x).isdigit() else 999999)
                    await message.reply(f"✅ Reward updated to <b>{tok} Token(s)</b>.")
                    await send_setconfig_milestone_detail(client, message.chat.id, sorted_keys.index(old_key))
                    return

                if mode == "ms_edit_label" and old_key in ms:
                    if not text_input:
                        await message.reply("❌ Label cannot be empty. Try again or send <code>cancel</code>.")
                        return
                    ms[old_key]["label"] = text_input[:40]
                    set_referral_milestones(ms)
                    del admin_setconfig_state[user_id]
                    sorted_keys = sorted(ms.keys(), key=lambda x: int(x) if str(x).isdigit() else 999999)
                    await message.reply(f"✅ Tier label updated to <b>{html.escape(ms[old_key]['label'])}</b>.")
                    await send_setconfig_milestone_detail(client, message.chat.id, sorted_keys.index(old_key))
                    return

                # Legacy colon format fallback: referrals:tokens[:label]
                parts = [p.strip() for p in text_input.split(":", 2)]
                try:
                    if len(parts) < 2:
                        raise ValueError("Use format referrals:tokens (e.g. 15:5).")
                    req_count = int(parts[0])
                    tok = int(parts[1])
                    if req_count < 1 or tok < 1:
                        raise ValueError("Both referrals and tokens must be >= 1.")
                    label = parts[2] if len(parts) == 3 and parts[2] else f"{req_count} Referrals"
                except ValueError as ve:
                    await message.reply(f"❌ {html.escape(str(ve))}\n\nTry again or send <code>cancel</code>.")
                    return
                existing_enabled = ms.get(old_key, {}).get("enabled", True) if mode == "ms_edit" and old_key else True
                if mode == "ms_edit" and old_key and old_key != str(req_count):
                    ms.pop(old_key, None)
                ms[str(req_count)] = {"tokens": tok, "label": label, "enabled": existing_enabled}
                set_referral_milestones(ms)
                del admin_setconfig_state[user_id]
                await message.reply(f"✅ Saved milestone: <b>{req_count} Referrals → {tok} Token(s)</b> ({html.escape(label)}).")
                await send_setconfig_milestones(client, message.chat.id)
                return

    logger.debug(f"User {user_id} sent text message '{message.text}' not part of any active multi-step command. Ignoring.")

# ==============================================================================
# --- PHASE 3: INTERACTIVE /setmsg ADMIN PANEL ---
# ==============================================================================

SETMSG_PAGE_SIZE = 6

def _build_setmsg_home_markup() -> tuple[str, InlineKeyboardMarkup]:
    total_msgs = len(MESSAGE_KEYS_LIST)
    total_custom = sum(1 for k in MESSAGE_KEYS_LIST if get_msg_entry(k).get("is_customized"))
    text = (
        "📝 <b>Message &amp; Access Editor</b>\n\n"
        "• <b>Categories below</b> — View, test, or edit bot texts &amp; buttons "
        f"(<code>{total_custom}/{total_msgs}</code> edited).\n"
        "• <b>🚦 Access Rules</b> — Pick who can use Download, Categories, Saved, or Batch, "
        "and what screen shows when blocked.\n\n"
        "Tap a section to begin:"
    )
    rows = []
    for idx, (cat_id, cat_label) in enumerate(MESSAGE_CATEGORIES):
        count = sum(1 for k in MESSAGE_KEYS_LIST if MESSAGE_REGISTRY[k]["category"] == cat_id)
        custom_cnt = sum(1 for k in MESSAGE_KEYS_LIST if MESSAGE_REGISTRY[k]["category"] == cat_id and get_msg_entry(k).get("is_customized"))
        badge = f" ({custom_cnt}/{count} ✏️)" if custom_cnt else f" ({count})"
        rows.append([InlineKeyboardButton(f"{cat_label}{badge}", callback_data=f"sm_pg_{idx}_0")])
    rows.append([InlineKeyboardButton("🚦 Access Rules (Who Can Use What)", callback_data="sm_gt_list")])
    rows.append([InlineKeyboardButton("⚙️ Bot Settings (/settings)", callback_data="sm_open_setconfig")])
    rows.append([
        InlineKeyboardButton("❓ How It Works", callback_data="sm_help"),
        InlineKeyboardButton("❌ Close", callback_data="sm_close"),
    ])
    return text, InlineKeyboardMarkup(rows)


async def send_setmsg_category_page(client: Client, chat_id: int, cat_idx: int, page: int = 0, edit_message: Message = None):
    cat_id, cat_label = MESSAGE_CATEGORIES[cat_idx]
    keys = [k for k in MESSAGE_KEYS_LIST if MESSAGE_REGISTRY[k]["category"] == cat_id]
    total_pages = max(1, (len(keys) + SETMSG_PAGE_SIZE - 1) // SETMSG_PAGE_SIZE)
    page = max(0, min(page, total_pages - 1))
    slice_keys = keys[page * SETMSG_PAGE_SIZE:(page + 1) * SETMSG_PAGE_SIZE]

    text = (
        f"<b>{html.escape(cat_label)}</b> (Page {page + 1}/{total_pages})\n\n"
        "Tap any message to preview, edit its text, or toggle its buttons.\n"
        "✏️ = Custom   📄 = Default"
    )
    rows = []
    for k in slice_keys:
        m_idx = MESSAGE_KEYS_LIST.index(k)
        entry = get_msg_entry(k)
        status_icon = "✏️" if entry.get("is_customized") else "📄"
        rows.append([InlineKeyboardButton(f"{status_icon} {entry['title']}", callback_data=f"sm_v_{m_idx}_{page}")])

    nav_row = []
    if page > 0:
        nav_row.append(InlineKeyboardButton("⬅️ Prev", callback_data=f"sm_pg_{cat_idx}_{page - 1}"))
    if page < total_pages - 1:
        nav_row.append(InlineKeyboardButton("Next ➡️", callback_data=f"sm_pg_{cat_idx}_{page + 1}"))
    if nav_row:
        rows.append(nav_row)
    rows.append([InlineKeyboardButton("🔙 Back to Menu", callback_data="sm_home")])

    kb = InlineKeyboardMarkup(rows)
    await safe_edit_or_send(client, chat_id, text, reply_markup=kb, edit_message=edit_message)


async def send_setmsg_detail(client: Client, chat_id: int, msg_idx: int, edit_message: Message = None, page: int = 0):
    msg_key = MESSAGE_KEYS_LIST[msg_idx]
    entry = get_msg_entry(msg_key)
    cat_idx = next((i for i, (cid, _) in enumerate(MESSAGE_CATEGORIES) if cid == entry["category"]), 0)
    placeholders = ", ".join(f"<code>{{{p}}}</code>" for p in entry.get("placeholders", []))
    preview_raw = entry.get("text", "")
    if len(preview_raw) > 550:
        preview_raw = preview_raw[:550] + "\n... [truncated]"
    status = "✏️ Custom" if entry.get("is_customized") else "📄 Default"
    btns_cnt = len(entry.get("buttons", []))

    ph_line = f"\n🏷️ <b>Variables:</b> {placeholders}" if placeholders else ""
    text = (
        f"📝 <b>{html.escape(entry['title'])}</b> ({status})\n"
        f"📍 <b>Shown:</b> {html.escape(entry.get('where_used', ''))}"
        f"{ph_line}\n\n"
        f"<b>Current Text:</b>\n<pre>{html.escape(preview_raw)}</pre>"
    )
    rows = [
        [
            InlineKeyboardButton("✏️ Edit Text", callback_data=f"sm_ed_{msg_idx}_{page}"),
            InlineKeyboardButton("👁️ Test Preview", callback_data=f"sm_prev_{msg_idx}"),
        ]
    ]
    if btns_cnt:
        rows.append([InlineKeyboardButton(f"🔘 Edit / Hide Buttons ({btns_cnt})", callback_data=f"sm_btn_{msg_idx}_{page}")])
    rows.append([
        InlineKeyboardButton("♻️ Reset Default", callback_data=f"sm_rst_{msg_idx}_{page}"),
        InlineKeyboardButton("🔙 Back", callback_data=f"sm_pg_{cat_idx}_{page}"),
    ])
    kb = InlineKeyboardMarkup(rows)
    await safe_edit_or_send(client, chat_id, text, reply_markup=kb, edit_message=edit_message)


async def send_setmsg_buttons_menu(client: Client, chat_id: int, msg_idx: int, edit_message: Message = None, page: int = 0):
    msg_key = MESSAGE_KEYS_LIST[msg_idx]
    entry = get_msg_entry(msg_key)
    btns = entry.get("buttons", [])
    lines = [
        f"🔘 <b>Buttons — {html.escape(entry['title'])}</b>\n",
        "Tap 👁️/🙈 to show or hide a button, or ✏️ to rename it:\n"
    ]
    rows = []
    is_unlock_screen = msg_key in UNLOCK_SCREEN_KEYS
    allowed_unlock = set(get_enabled_unlock_buttons()) if is_unlock_screen else None
    for b_idx, b in enumerate(btns):
        enabled = b.get("enabled", True)
        raw_bid = b.get("id")
        canon_bid = _UNLOCK_BTN_ID_ALIAS.get(raw_bid, raw_bid)
        globally_off = allowed_unlock is not None and canon_bid in {c for c, _ in UNLOCK_BUTTON_CHOICES} and canon_bid not in allowed_unlock
        state = "⛔ Off in /settings" if globally_off else ("👁️ Shown" if enabled else "🙈 Hidden")
        btype = b.get("type", "callback")
        lbl_preview = b.get("label", "").strip()
        if len(lbl_preview) > 22:
            lbl_preview = lbl_preview[:19] + "..."
        lines.append(f"• <b>{html.escape(b.get('label', ''))}</b> — {state}")
        row_btns = []
        if btype != "reply_label":
            row_btns.append(InlineKeyboardButton(f"{'🙈 Hide' if enabled else '👁️ Show'}", callback_data=f"sm_btog_{msg_idx}_{b_idx}_{page}"))
        row_btns.append(InlineKeyboardButton(f"✏️ {lbl_preview}", callback_data=f"sm_bed_{msg_idx}_{b_idx}_{page}"))
        if btype == "url":
            row_btns.append(InlineKeyboardButton("🔗 Link", callback_data=f"sm_burl_{msg_idx}_{b_idx}_{page}"))
        rows.append(row_btns)
    rows.append([InlineKeyboardButton("🔙 Back to Message", callback_data=f"sm_v_{msg_idx}_{page}")])
    text = "\n".join(lines)
    kb = InlineKeyboardMarkup(rows)
    await safe_edit_or_send(client, chat_id, text, reply_markup=kb, edit_message=edit_message)


async def send_setmsg_gates_list(client: Client, chat_id: int, edit_message: Message = None):
    req_map = dict(GATE_REQUIREMENTS)
    act_map = dict(GATE_ACTIONS)
    lines = [
        "🚦 <b>Access Rules (Who Can Use What)</b>\n",
        "Tap any action below to change who is allowed and what screen appears if blocked:\n"
    ]
    rows = []
    for g_idx, g_key in enumerate(GATE_KEYS_LIST):
        pol = get_gate_policy(g_key)
        req_lbl = req_map.get(pol.get("requirement"), pol.get("requirement"))
        act_lbl = act_map.get(pol.get("action"), pol.get("action"))
        lines.append(f"• <b>{html.escape(pol['title'])}</b>\n   Allow: {html.escape(req_lbl)} → Blocked: {html.escape(act_lbl)}")
        rows.append([InlineKeyboardButton(pol["title"], callback_data=f"sm_gt_{g_idx}")])
    rows.append([InlineKeyboardButton("🔙 Back to Menu", callback_data="sm_home")])
    kb = InlineKeyboardMarkup(rows)
    text = "\n".join(lines)
    await safe_edit_or_send(client, chat_id, text, reply_markup=kb, edit_message=edit_message)


def _get_gate_conflict_warning(pol: dict) -> str:
    """Checks if a gate's blocked screen action conflicts with current /settings flags."""
    cur_act = pol.get("action", "shortener_unlock")
    enabled_ub = set(get_enabled_unlock_buttons())
    warnings = []
    if cur_act == "shortener_unlock":
        if get_cfg_bool("SHORTENER_DISABLED", False):
            warnings.append("URL Shortener is currently OFF in /settings → Protection & Display (users will see Human Verify instead).")
        elif "ad" not in enabled_ub:
            warnings.append("'Watch Ad (Shortener)' is disabled in /settings → Unlock Buttons.")
    elif cur_act == "human_verification" and "ssrb" not in enabled_ub:
        warnings.append("'Human Verify' is disabled in /settings → Unlock Buttons.")
    elif cur_act == "vip_upsell" and get_cfg_bool("TOKEN_BUTTON_DISABLED", False):
        warnings.append("'Show Red Token (VIP) Button' is OFF in /settings → Protection & Display.")
    if not warnings:
        return ""
    return "\n⚠️ <b>Settings Conflict:</b> " + " ".join(warnings)


async def send_setmsg_gate_detail(client: Client, chat_id: int, gate_idx: int, edit_message: Message = None):
    gate_key = GATE_KEYS_LIST[gate_idx]
    pol = get_gate_policy(gate_key)
    req_map = dict(GATE_REQUIREMENTS)
    act_map = dict(GATE_ACTIONS)
    cur_req = pol.get("requirement", "free")
    cur_act = pol.get("action", "shortener_unlock")

    extra_info = ""
    if cur_req == "scroll_cost_n":
        extra_info += f"\n📜 <b>Scroll Cost:</b> <code>{pol.get('scroll_cost', 1)}</code> scroll(s)"
    if cur_act == "custom_message":
        extra_info += f"\n📝 <b>Custom Screen:</b> <code>{html.escape(pol.get('custom_msg_key', 'vip_upsell_message'))}</code>"
    conflict_warn = _get_gate_conflict_warning(pol)

    text = (
        f"🚦 <b>{html.escape(pol['title'])}</b>\n"
        f"📍 {html.escape(pol.get('desc', ''))}\n\n"
        f"<b>1️⃣ Who can pass:</b> {html.escape(req_map.get(cur_req, cur_req))}\n"
        f"<b>2️⃣ If blocked, show:</b> {html.escape(act_map.get(cur_act, cur_act))}"
        f"{extra_info}\n"
        f"💬 <b>Popup Alert:</b> <code>{html.escape(pol.get('alert_text', ''))}</code>"
        f"{conflict_warn}\n\n"
        "Tap an option below to switch:"
    )
    rows = []
    # Requirement options (2 per row)
    req_row = []
    for r_idx, (r_code, r_lbl) in enumerate(GATE_REQUIREMENTS):
        mark = "✅ " if r_code == cur_req else ""
        req_row.append(InlineKeyboardButton(f"{mark}{r_lbl}", callback_data=f"sm_greq_{gate_idx}_{r_idx}"))
        if len(req_row) == 2:
            rows.append(req_row)
            req_row = []
    if req_row:
        rows.append(req_row)

    # Action options (2 per row)
    act_row = []
    for a_idx, (a_code, a_lbl) in enumerate(GATE_ACTIONS):
        mark = "🔀 " if a_code == cur_act else ""
        act_row.append(InlineKeyboardButton(f"{mark}{a_lbl}", callback_data=f"sm_gact_{gate_idx}_{a_idx}"))
        if len(act_row) == 2:
            rows.append(act_row)
            act_row = []
    if act_row:
        rows.append(act_row)

    extra_row = [
        InlineKeyboardButton(f"📜 Scroll Cost ({pol.get('scroll_cost', 1)})", callback_data=f"sm_gscr_{gate_idx}"),
        InlineKeyboardButton("💬 Popup Text", callback_data=f"sm_galert_{gate_idx}"),
    ]
    rows.append(extra_row)
    if cur_act == "custom_message":
        rows.append([InlineKeyboardButton("📝 Choose Custom Screen", callback_data=f"sm_gcust_{gate_idx}_0")])
    rows.append([
        InlineKeyboardButton("♻️ Reset Rule", callback_data=f"sm_grst_{gate_idx}"),
        InlineKeyboardButton("🔙 All Rules", callback_data="sm_gt_list"),
    ])

    kb = InlineKeyboardMarkup(rows)
    await safe_edit_or_send(client, chat_id, text, reply_markup=kb, edit_message=edit_message)


@bot.on_message(filters.command("setmsg") & filters.private & admin_only)
async def setmsg_cmd(client: Client, message: Message):
    """Opens the interactive /setmsg editor for messages, buttons, and gate routing."""
    clear_admin_input_states(message.from_user.id)
    text, kb = _build_setmsg_home_markup()
    await message.reply(text, reply_markup=kb)


@bot.on_callback_query(filters.regex(r"^sm_"))
async def setmsg_callbacks(client: Client, callback_query: CallbackQuery):
    user_id = callback_query.from_user.id
    if not is_admin(user_id):
        await callback_query.answer("❌ Admin only.", show_alert=True)
        return

    data = callback_query.data
    chat_id = callback_query.message.chat.id

    if data == "sm_close":
        admin_setmsg_state.pop(user_id, None)
        await callback_query.message.delete()
        await callback_query.answer()
        return

    if data == "sm_home":
        admin_setmsg_state.pop(user_id, None)
        text, kb = _build_setmsg_home_markup()
        await safe_edit_or_send(client, chat_id, text, reply_markup=kb, edit_message=callback_query.message)
        await callback_query.answer()
        return

    if data == "sm_open_setconfig":
        clear_admin_input_states(user_id)
        text, kb = _build_setconfig_home_markup()
        await safe_edit_or_send(client, chat_id, text, reply_markup=kb, edit_message=callback_query.message)
        await callback_query.answer()
        return

    if data == "sm_help":
        help_text = (
            "❓ <b>How /setmsg Works</b>\n\n"
            "<b>1. Edit Messages &amp; Buttons</b>\n"
            "Pick a category → choose a message → tap <b>✏️ Edit Text</b> or <b>🔘 Edit / Hide Buttons</b>.\n"
            "• Use Telegram HTML tags: <code>&lt;b&gt;bold&lt;/b&gt;</code>, <code>&lt;i&gt;italic&lt;/i&gt;</code>, <code>&lt;code&gt;copyable&lt;/code&gt;</code>.\n"
            "• Keep variables like <code>{first_name}</code> intact — the bot fills them automatically.\n"
            "• Tap <b>👁️ Test Preview</b> anytime to see how it looks to users.\n\n"
            "<b>2. 🚦 Access Rules (Who Can Use What)</b>\n"
            "Control who can Download, open Categories, view Saved Videos, or browse Batches — "
            "and pick which screen appears if they are blocked.\n\n"
            "💡 <i>Changes save instantly. Tap ♻️ Reset Default anytime to undo.</i>"
        )
        kb = InlineKeyboardMarkup([[InlineKeyboardButton("🔙 Back to Menu", callback_data="sm_home")]])
        await safe_edit_or_send(client, chat_id, help_text, reply_markup=kb, edit_message=callback_query.message)
        await callback_query.answer()
        return

    if data == "sm_cancel_input":
        admin_setmsg_state.pop(user_id, None)
        await safe_edit_or_send(client, chat_id, "❌ Edit cancelled.", edit_message=callback_query.message)
        await callback_query.answer("Cancelled")
        return

    if data.startswith("sm_pg_"):
        _, _, cat_s, pg_s = data.split("_")
        await send_setmsg_category_page(client, chat_id, int(cat_s), int(pg_s), edit_message=callback_query.message)
        await callback_query.answer()
        return

    if data.startswith("sm_v_"):
        parts = data.split("_")
        msg_idx = int(parts[2])
        page = int(parts[3]) if len(parts) > 3 else 0
        await send_setmsg_detail(client, chat_id, msg_idx, edit_message=callback_query.message, page=page)
        await callback_query.answer()
        return

    if data.startswith("sm_ed_"):
        parts = data.split("_")
        msg_idx = int(parts[2])
        page = int(parts[3]) if len(parts) > 3 else 0
        msg_key = MESSAGE_KEYS_LIST[msg_idx]
        entry = get_msg_entry(msg_key)
        placeholders = ", ".join(f"<code>{{{p}}}</code>" for p in entry.get("placeholders", [])) or "<i>None</i>"
        clear_admin_input_states(user_id, preserve="setmsg")
        admin_setmsg_state[user_id] = {"mode": "edit_text", "msg_idx": msg_idx, "page": page}
        cancel_kb = InlineKeyboardMarkup([[InlineKeyboardButton("❌ Cancel", callback_data="sm_cancel_input")]])
        await callback_query.message.reply(
            f"✏️ <b>Editing: {html.escape(entry['title'])}</b>\n\n"
            f"Send your new message text below (max <code>{entry.get('max_len', 4096)}</code> chars).\n"
            f"• Formatting: <code>&lt;b&gt;bold&lt;/b&gt;</code>, <code>&lt;i&gt;italic&lt;/i&gt;</code>, <code>&lt;code&gt;code&lt;/code&gt;</code>\n"
            f"• Variables to keep: {placeholders}\n\n"
            f"Tap <b>❌ Cancel</b> or type <code>cancel</code> to abort.",
            reply_markup=cancel_kb,
        )
        await callback_query.answer()
        return

    if data.startswith("sm_prev_"):
        msg_idx = int(data.split("_")[2])
        msg_key = MESSAGE_KEYS_LIST[msg_idx]
        entry = get_msg_entry(msg_key)
        sample_vars = dict(entry.get("sample_vars") or {})
        sample_vars.setdefault("user_id", user_id)
        sample_vars.setdefault("ad_url", "https://example.com/ad")
        text, kb = await get_message(msg_key, **sample_vars)
        try:
            await client.send_message(chat_id, text, reply_markup=kb, disable_web_page_preview=True)
            await callback_query.answer("🧪 Test preview sent below!")
        except Exception as e:
            await callback_query.answer(f"Preview error: {str(e)[:150]}", show_alert=True)
        return

    if data.startswith("sm_rst_"):
        parts = data.split("_")
        msg_idx = int(parts[2])
        page = int(parts[3]) if len(parts) > 3 else 0
        msg_key = MESSAGE_KEYS_LIST[msg_idx]
        reset_msg_override(msg_key)
        await callback_query.answer("♻️ Reset to default!", show_alert=True)
        await send_setmsg_detail(client, chat_id, msg_idx, edit_message=callback_query.message, page=page)
        return

    if data.startswith("sm_btn_"):
        parts = data.split("_")
        msg_idx = int(parts[2])
        page = int(parts[3]) if len(parts) > 3 else 0
        await send_setmsg_buttons_menu(client, chat_id, msg_idx, edit_message=callback_query.message, page=page)
        await callback_query.answer()
        return

    if data.startswith("sm_btog_"):
        parts = data.split("_")
        msg_idx, b_idx = int(parts[2]), int(parts[3])
        page = int(parts[4]) if len(parts) > 4 else 0
        msg_key = MESSAGE_KEYS_LIST[msg_idx]
        entry = get_msg_entry(msg_key)
        btns = copy.deepcopy(entry.get("buttons", []))
        if 0 <= b_idx < len(btns):
            btns[b_idx]["enabled"] = not btns[b_idx].get("enabled", True)
            save_msg_override(msg_key, buttons=btns)
        await send_setmsg_buttons_menu(client, chat_id, msg_idx, edit_message=callback_query.message, page=page)
        await callback_query.answer("Button visibility updated!")
        return

    if data.startswith("sm_bed_") or data.startswith("sm_burl_"):
        parts = data.split("_")
        is_url = parts[1] == "burl"
        msg_idx, b_idx = int(parts[2]), int(parts[3])
        page = int(parts[4]) if len(parts) > 4 else 0
        msg_key = MESSAGE_KEYS_LIST[msg_idx]
        entry = get_msg_entry(msg_key)
        btn = entry["buttons"][b_idx]
        clear_admin_input_states(user_id, preserve="setmsg")
        admin_setmsg_state[user_id] = {
            "mode": "edit_btn_url" if is_url else "edit_btn_label",
            "msg_idx": msg_idx,
            "btn_idx": b_idx,
            "page": page,
        }
        what = "URL" if is_url else "label"
        cur_val = btn.get("value", "") if is_url else btn.get("label", "")
        cancel_kb = InlineKeyboardMarkup([[InlineKeyboardButton("❌ Cancel", callback_data="sm_cancel_input")]])
        await callback_query.message.reply(
            f"✏️ Send the new <b>{what}</b> for <b>{html.escape(btn.get('label', btn['id']))}</b>:\n"
            f"Current: <code>{html.escape(cur_val)}</code>\n\nTap <b>❌ Cancel</b> or type <code>cancel</code> to abort.",
            reply_markup=cancel_kb,
        )
        await callback_query.answer()
        return

    if data == "sm_gt_list":
        await send_setmsg_gates_list(client, chat_id, edit_message=callback_query.message)
        await callback_query.answer()
        return

    if data.startswith("sm_gt_"):
        gate_idx = int(data.split("_")[2])
        await send_setmsg_gate_detail(client, chat_id, gate_idx, edit_message=callback_query.message)
        await callback_query.answer()
        return

    if data.startswith("sm_greq_"):
        _, _, g_s, r_s = data.split("_")
        gate_idx, req_idx = int(g_s), int(r_s)
        save_gate_policy(GATE_KEYS_LIST[gate_idx], {"requirement": GATE_REQUIREMENTS[req_idx][0]})
        await callback_query.answer("✅ Requirement updated!")
        await send_setmsg_gate_detail(client, chat_id, gate_idx, edit_message=callback_query.message)
        return

    if data.startswith("sm_gact_"):
        _, _, g_s, a_s = data.split("_")
        gate_idx, act_idx = int(g_s), int(a_s)
        save_gate_policy(GATE_KEYS_LIST[gate_idx], {"action": GATE_ACTIONS[act_idx][0]})
        await callback_query.answer("🔀 Blocked screen updated!")
        await send_setmsg_gate_detail(client, chat_id, gate_idx, edit_message=callback_query.message)
        return

    if data.startswith("sm_gcust_"):
        _, _, g_s, pg_s = data.split("_")
        gate_idx, page = int(g_s), int(pg_s)
        per_page = 8
        total_pages = max(1, (len(MESSAGE_KEYS_LIST) + per_page - 1) // per_page)
        page = max(0, min(page, total_pages - 1))
        rows = []
        for m_idx in range(page * per_page, min(len(MESSAGE_KEYS_LIST), (page + 1) * per_page)):
            mk = MESSAGE_KEYS_LIST[m_idx]
            rows.append([InlineKeyboardButton(MESSAGE_REGISTRY[mk]["title"], callback_data=f"sm_gcsel_{gate_idx}_{m_idx}")])
        nav = []
        if page > 0:
            nav.append(InlineKeyboardButton("⬅️ Prev", callback_data=f"sm_gcust_{gate_idx}_{page - 1}"))
        if page < total_pages - 1:
            nav.append(InlineKeyboardButton("Next ➡️", callback_data=f"sm_gcust_{gate_idx}_{page + 1}"))
        if nav:
            rows.append(nav)
        rows.append([InlineKeyboardButton("🔙 Back to Trigger", callback_data=f"sm_gt_{gate_idx}")])
        await safe_edit_or_send(
            client, chat_id,
            "📝 <b>Select Custom Message for this Trigger:</b>",
            reply_markup=InlineKeyboardMarkup(rows),
            edit_message=callback_query.message,
        )
        await callback_query.answer()
        return

    if data.startswith("sm_gcsel_"):
        _, _, g_s, m_s = data.split("_")
        gate_idx, msg_idx = int(g_s), int(m_s)
        save_gate_policy(GATE_KEYS_LIST[gate_idx], {"action": "custom_message", "custom_msg_key": MESSAGE_KEYS_LIST[msg_idx]})
        await callback_query.answer("✅ Custom message linked!")
        await send_setmsg_gate_detail(client, chat_id, gate_idx, edit_message=callback_query.message)
        return

    if data.startswith("sm_gscr_"):
        gate_idx = int(data.split("_")[2])
        clear_admin_input_states(user_id, preserve="setmsg")
        admin_setmsg_state[user_id] = {"mode": "edit_gate_scrolls", "gate_idx": gate_idx}
        cancel_kb = InlineKeyboardMarkup([[InlineKeyboardButton("❌ Cancel", callback_data="sm_cancel_input")]])
        await callback_query.message.reply(
            "📜 How many scrolls should this action cost? Send a number (<code>1</code>–<code>100</code>):",
            reply_markup=cancel_kb,
        )
        await callback_query.answer()
        return

    if data.startswith("sm_galert_"):
        gate_idx = int(data.split("_")[2])
        clear_admin_input_states(user_id, preserve="setmsg")
        admin_setmsg_state[user_id] = {"mode": "edit_gate_alert", "gate_idx": gate_idx}
        cancel_kb = InlineKeyboardMarkup([[InlineKeyboardButton("❌ Cancel", callback_data="sm_cancel_input")]])
        await callback_query.message.reply(
            "💬 Send the short popup alert text shown when blocked (max 200 chars, plain text):",
            reply_markup=cancel_kb,
        )
        await callback_query.answer()
        return

    if data.startswith("sm_grst_"):
        gate_idx = int(data.split("_")[2])
        reset_gate_policy(GATE_KEYS_LIST[gate_idx])
        await callback_query.answer("♻️ Gate reset to default!", show_alert=True)
        await send_setmsg_gate_detail(client, chat_id, gate_idx, edit_message=callback_query.message)
        return


# ==============================================================================
# --- PHASE 4: UNIFIED /setconfig ADMIN PANEL ---
# ==============================================================================

SETCONFIG_PAGE_SIZE = 7

def _get_live_bot_stats_line() -> str:
    """Fetches lightweight live bot stats for the /settings header safely."""
    try:
        total_users = users_collection.estimated_document_count()
        total_videos = media_collection.count_documents({'banned': {'$ne': True}})
        pending_uploads = pending_uploads_collection.count_documents({'status': 'pending'})
        active_menus = len(active_video_message)
        return (
            f"👥 <b>Users:</b> <code>{total_users}</code> • "
            f"🎬 <b>Videos:</b> <code>{total_videos}</code> • "
            f"📤 <b>Pending:</b> <code>{pending_uploads}</code> • "
            f"📺 <b>Active Menus:</b> <code>{active_menus}</code>"
        )
    except Exception:
        return f"📺 <b>Active Menus:</b> <code>{len(active_video_message)}</code>"


def _build_setconfig_home_markup() -> tuple[str, InlineKeyboardMarkup]:
    ub_summary = get_unlock_buttons_summary()
    short_st = "OFF" if get_cfg_bool("SHORTENER_DISABLED", False) else "ON"
    prot_st = "ON" if get_cfg_bool("PROTECT_CONTENT", True) else "OFF"
    pin_st = "ON" if get_cfg_bool("PIN_ACTIVE_VIDEO", True) else "OFF"
    age_st = "ON" if get_cfg_bool("AGE_VERIFICATION_ENABLED", True) else "OFF"
    ms_st = "ON" if get_cfg_bool("REFERRAL_MILESTONES_ENABLED", True) else "OFF"
    hrs = get_cfg_float("TOKEN_ACCESS_HOURS", 6.0)
    hrs_disp = int(hrs) if hrs.is_integer() else hrs
    daily_free = get_cfg_int("DAILY_FREE_VIDEOS", 200)
    stats_line = _get_live_bot_stats_line()

    text = (
        "⚙️ <b>Bot Settings (/settings)</b>\n\n"
        f"<b>📈 Bot Stats:</b>\n{stats_line}\n\n"
        "<b>📊 Live Overview:</b>\n"
        f"• <b>Unlock Buttons:</b> {html.escape(ub_summary)}\n"
        f"• <b>Shortener:</b> <code>{short_st}</code> • <b>Protect:</b> <code>{prot_st}</code> • <b>Pin Player:</b> <code>{pin_st}</code>\n"
        f"• <b>18+ Gate:</b> <code>{age_st}</code> • <b>Token:</b> <code>{hrs_disp}h</code> • <b>Daily Free:</b> <code>{daily_free}</code> • <b>Milestones:</b> <code>{ms_st}</code>\n\n"
        "📖 <b>Quick Guide:</b>\n"
        "• Tap <b>🔓 Unlock Buttons</b> to choose which buttons users see when unlocking access.\n"
        "• Tap any category below to toggle features or edit values (changes apply live)."
    )
    rows = [[InlineKeyboardButton(f"🔓 Unlock Buttons ({ub_summary})", callback_data="sc_ub_menu")]]
    pair = []
    for g_idx, (g_id, g_label) in enumerate(CONFIG_GROUPS):
        cb = "sc_uploads" if g_id == "uploads" else ("sc_ms_list" if g_id == "milestones" else f"sc_grp_{g_idx}_0")
        pair.append(InlineKeyboardButton(g_label, callback_data=cb))
        if len(pair) == 2:
            rows.append(pair)
            pair = []
    if pair:
        rows.append(pair)
    rows.append([
        InlineKeyboardButton("📝 Messages & Rules", callback_data="sc_open_setmsg"),
        InlineKeyboardButton("📊 Bot Stats", callback_data="sc_open_stats"),
    ])
    rows.append([
        InlineKeyboardButton("❓ Settings Guide", callback_data="sc_help"),
        InlineKeyboardButton("❌ Close", callback_data="sc_close"),
    ])
    return text, InlineKeyboardMarkup(rows)


async def send_setconfig_unlock_buttons(client: Client, chat_id: int, edit_message: Message = None):
    enabled = set(get_enabled_unlock_buttons())
    summary = get_unlock_buttons_summary()

    if "ad" in enabled and "ssrb" not in enabled and "vip" not in enabled:
        mode_desc = "🔗 Shortener (Watch Ad)"
    elif "ssrb" in enabled and "ad" not in enabled and "vip" not in enabled:
        mode_desc = "🔐 Human Verify"
    elif "vip" in enabled and "ad" not in enabled and "ssrb" not in enabled:
        mode_desc = "🔴 Red Token (VIP)"
    elif enabled == set(UNLOCK_BUTTON_PRESETS["all"][1]):
        mode_desc = "♻️ All Unlock Methods"
    elif not enabled:
        mode_desc = "🚫 None (All Hidden)"
    else:
        mode_desc = "🎛️ Custom Mix"

    lines = [
        "🔓 <b>Global Unlock Buttons</b>\n",
        f"• <b>Unlock Mode:</b> {mode_desc}",
        f"• <b>Visible Buttons:</b> {html.escape(summary)}\n",
        "📖 <b>How It Works:</b>",
        "• Tap a <b>Quick Preset</b> to switch unlock mode (custom <i>Upload / Refer / Bank / Refresh</i> toggles are kept unless starting from All).",
        "• Tap any button below to turn it <b>✅ ON</b> or <b>⬜ OFF</b> in any combination.\n",
        "<b>⚡ Quick Mode Presets:</b>",
    ]
    rows = []
    preset_row = []
    for p_key, (p_label, _) in UNLOCK_BUTTON_PRESETS.items():
        mark = "🔘 " if _is_unlock_preset_active(p_key, enabled) else ""
        preset_row.append(InlineKeyboardButton(f"{mark}{p_label}", callback_data=f"sc_ub_pre_{p_key}"))
        if len(preset_row) == 2:
            rows.append(preset_row)
            preset_row = []
    preset_row.append(InlineKeyboardButton("🧹 Clear All", callback_data="sc_ub_pre_none"))
    rows.append(preset_row)

    tog_row = []
    for bid, blabel in UNLOCK_BUTTON_CHOICES:
        mark = "✅" if bid in enabled else "⬜"
        tog_row.append(InlineKeyboardButton(f"{mark} {blabel}", callback_data=f"sc_ub_tog_{bid}"))
        if len(tog_row) == 2:
            rows.append(tog_row)
            tog_row = []
    if tog_row:
        rows.append(tog_row)

    rows.append([InlineKeyboardButton("🔙 Back to Settings", callback_data="sc_home")])
    await safe_edit_or_send(client, chat_id, "\n".join(lines), reply_markup=InlineKeyboardMarkup(rows), edit_message=edit_message)


def _build_group_header(g_id: str, g_label: str, page: int, total_pages: int) -> list[str]:
    """Builds the header with live stats and a quick guide for a /settings group page."""
    lines = [f"<b>{html.escape(g_label)}</b> (Page {page + 1}/{total_pages})\n"]
    if g_id == "protection":
        prot = "🔒 ON" if get_cfg_bool("PROTECT_CONTENT", True) else "🔓 OFF"
        autodel = "🗑️ ON" if get_cfg_bool("AUTO_DELETE", True) else "♾️ OFF"
        pin_v = "📌 ON" if get_cfg_bool("PIN_ACTIVE_VIDEO", True) else "OFF"
        short_v = "✅ ON" if not get_cfg_bool("SHORTENER_DISABLED", False) else "🚫 OFF"
        vip_v = "👁️ Shown" if not get_cfg_bool("TOKEN_BUTTON_DISABLED", False) else "🙈 Hidden"
        age_v = "🔞 ON" if get_cfg_bool("AGE_VERIFICATION_ENABLED", True) else "OFF"
        ssrb_mon = "✅ ON" if get_cfg_bool("SSRB_MONITOR_ENABLED", True) else "🚫 OFF"
        rl_m = get_cfg_int("RATE_LIMIT_MAX", 60)
        rl_w = get_cfg_int("RATE_LIMIT_WINDOW", 120)
        anti_b = get_cfg_int("BYPASS_LIMIT_SECONDS", 0)
        anti_disp = f"{anti_b}s" if anti_b > 0 else "OFF"
        lines.extend([
            "<b>📊 Live Protection &amp; Display Stats:</b>",
            f"• Protect: <b>{prot}</b> • Auto-Delete: <b>{autodel}</b> • Pin Video: <b>{pin_v}</b>",
            f"• Shortener: <b>{short_v}</b> • VIP Button: <b>{vip_v}</b> • 18+ Gate: <b>{age_v}</b>",
            f"• SSRB Poll: <b>{ssrb_mon}</b> • Rate Limit: <code>{rl_m} req/{rl_w}s</code> • Anti-Bypass: <code>{anti_disp}</code>",
            f"• Active Menus: <code>{len(active_video_message)}</code>\n",
            "📖 <b>Guide:</b>",
            "• Tap <b>✅ / 🚫</b> to switch any setting ON or OFF immediately.",
            "• Tap <b>ℹ️</b> next to a toggle (or <b>✏️</b> on a number) to view details or reset to default.\n",
        ])
    else:
        lines.append("📖 <i>Tap ✅/🚫 to toggle, ℹ️ for details/reset, or ✏️ to edit a value:</i>\n")
    return lines


async def send_setconfig_group_page(client: Client, chat_id: int, grp_idx: int, page: int = 0, edit_message: Message = None):
    g_id, g_label = CONFIG_GROUPS[grp_idx]
    keys = [k for k in CONFIG_KEYS_LIST if CONFIG_SCHEMA[k]["group"] == g_id]
    total_pages = max(1, (len(keys) + SETCONFIG_PAGE_SIZE - 1) // SETCONFIG_PAGE_SIZE)
    page = max(0, min(page, total_pages - 1))
    slice_keys = keys[page * SETCONFIG_PAGE_SIZE:(page + 1) * SETCONFIG_PAGE_SIZE]

    lines = _build_group_header(g_id, g_label, page, total_pages)
    rows = []
    for k in slice_keys:
        k_idx = CONFIG_KEYS_LIST.index(k)
        meta = CONFIG_SCHEMA[k]
        val = get_cfg(k)
        if meta["type"] == "bool":
            disp_bool = _display_cfg_bool(meta, val)
            val_disp = "✅ ON" if disp_bool else "🚫 OFF"
            lines.append(f"• <b>{html.escape(meta['label'])}:</b> {val_disp}\n   <i>{html.escape(meta['desc'])}</i>")
            rows.append([
                InlineKeyboardButton(f"{'✅' if disp_bool else '🚫'} {meta['label']}", callback_data=f"sc_tog_{k_idx}_{grp_idx}_{page}"),
                InlineKeyboardButton("ℹ️", callback_data=f"sc_v_{k_idx}_{page}"),
            ])
        else:
            val_str = str(val)
            if len(val_str) > 30:
                val_str = val_str[:27] + "..."
            lines.append(f"• <b>{html.escape(meta['label'])}:</b> <code>{html.escape(val_str)}</code>\n   <i>{html.escape(meta['desc'])}</i>")
            rows.append([InlineKeyboardButton(f"✏️ {meta['label']}: {val_str[:16]}", callback_data=f"sc_v_{k_idx}_{page}")])

    nav = []
    if page > 0:
        nav.append(InlineKeyboardButton("⬅️ Prev", callback_data=f"sc_grp_{grp_idx}_{page - 1}"))
    if page < total_pages - 1:
        nav.append(InlineKeyboardButton("Next ➡️", callback_data=f"sc_grp_{grp_idx}_{page + 1}"))
    if nav:
        rows.append(nav)
    rows.append([InlineKeyboardButton("🔙 Back to Settings", callback_data="sc_home")])

    kb = InlineKeyboardMarkup(rows)
    text = "\n".join(lines)
    await safe_edit_or_send(client, chat_id, text, reply_markup=kb, edit_message=edit_message)


async def send_setconfig_detail(client: Client, chat_id: int, key_idx: int, edit_message: Message = None, page: int = 0):
    cfg_key = CONFIG_KEYS_LIST[key_idx]
    meta = CONFIG_SCHEMA[cfg_key]
    grp_idx = next((i for i, (gid, _) in enumerate(CONFIG_GROUPS) if gid == meta["group"]), 0)
    cur_val = get_cfg(cfg_key)
    def_val = meta["default"]

    if meta["type"] == "bool":
        cur_disp = "✅ ON" if _display_cfg_bool(meta, cur_val) else "🚫 OFF"
        def_disp = "✅ ON" if _display_cfg_bool(meta, def_val) else "🚫 OFF"
    else:
        cur_disp = f"<code>{html.escape(str(cur_val))}</code>"
        def_disp = f"<code>{html.escape(str(def_val))}</code>"

    text = (
        f"⚙️ <b>{html.escape(meta['label'])}</b>\n"
        f"ℹ️ {html.escape(meta['desc'])}\n\n"
        f"📌 <b>Current:</b> {cur_disp}\n"
        f"📄 <b>Default:</b> {def_disp}"
    )
    rows = []
    if meta["type"] == "bool":
        rows.append([InlineKeyboardButton("🔄 Toggle ON / OFF", callback_data=f"sc_tog_{key_idx}_{grp_idx}_{page}_d")])
    else:
        rows.append([InlineKeyboardButton("✏️ Change Value", callback_data=f"sc_ed_{key_idx}_{page}")])
    rows.append([
        InlineKeyboardButton("♻️ Reset Default", callback_data=f"sc_rst_{key_idx}_{page}"),
        InlineKeyboardButton("🔙 Back", callback_data=f"sc_grp_{grp_idx}_{page}"),
    ])
    kb = InlineKeyboardMarkup(rows)
    await safe_edit_or_send(client, chat_id, text, reply_markup=kb, edit_message=edit_message)


async def send_setconfig_milestones(client: Client, chat_id: int, edit_message: Message = None):
    enabled = get_cfg_bool("REFERRAL_MILESTONES_ENABLED", True)
    ms = get_all_referral_milestones_raw()
    sorted_keys = sorted(ms.keys(), key=lambda x: int(x) if str(x).isdigit() else 999999)

    lines = [
        f"🏆 <b>Referral Milestones</b> ({'✅ Enabled' if enabled else '🚫 Disabled'})\n",
        "<b>Logic:</b> When a user reaches <b>X Referrals</b>, they automatically receive <b>Y Bonus Token(s)</b> (added to their Bank).\n",
        "Tap <b>✏️ Edit</b> on any tier to change its token reward with 1-tap buttons:\n",
    ]
    rows = [
        [InlineKeyboardButton(f"{'🚫 Disable Milestones' if enabled else '✅ Enable Milestones'}", callback_data="sc_ms_glob")],
    ]
    for idx, rk in enumerate(sorted_keys):
        d = ms[rk]
        st_icon = "✅" if d.get("enabled", True) else "🚫"
        t_amt = _get_milestone_tokens(d)
        lines.append(f"• {st_icon} <b>{rk} Referrals</b> → <b>{t_amt} Token(s)</b> ({html.escape(str(d.get('label', '')))})")
        rows.append([
            InlineKeyboardButton(f"{st_icon} {rk} refs = {t_amt}🪙", callback_data=f"sc_ms_tog_{idx}"),
            InlineKeyboardButton("✏️ Edit", callback_data=f"sc_ms_ed_{idx}"),
            InlineKeyboardButton("🗑️", callback_data=f"sc_ms_del_{idx}"),
        ])
    rows.append([
        InlineKeyboardButton("➕ Add Tier", callback_data="sc_ms_add"),
        InlineKeyboardButton("♻️ Reset Defaults", callback_data="sc_ms_rst"),
    ])
    rows.append([InlineKeyboardButton("🔙 Back to Settings", callback_data="sc_home")])

    kb = InlineKeyboardMarkup(rows)
    text = "\n".join(lines)
    await safe_edit_or_send(client, chat_id, text, reply_markup=kb, edit_message=edit_message)


async def send_setconfig_milestone_detail(client: Client, chat_id: int, idx: int, edit_message: Message = None):
    ms = get_all_referral_milestones_raw()
    sorted_keys = sorted(ms.keys(), key=lambda x: int(x) if str(x).isdigit() else 999999)
    if not (0 <= idx < len(sorted_keys)):
        await send_setconfig_milestones(client, chat_id, edit_message=edit_message)
        return
    rk = sorted_keys[idx]
    d = ms[rk]
    t_amt = _get_milestone_tokens(d)
    enabled = d.get("enabled", True)
    lbl = str(d.get("label", f"{rk} Referrals"))

    text = (
        f"🏆 <b>Edit Tier: {rk} Referrals</b>\n\n"
        f"• <b>Rule:</b> <code>{rk} Referrals</code> → <code>{t_amt} Bonus Token(s)</code>\n"
        f"• <b>Label:</b> {html.escape(lbl)}\n"
        f"• <b>Status:</b> {'✅ Enabled' if enabled else '🚫 Disabled'}\n\n"
        "⚡ <b>Quick Token Reward (tap to set):</b>"
    )
    rows = [
        [
            InlineKeyboardButton(f"{'🔘 ' if t_amt == n else ''}{n} 🪙", callback_data=f"sc_ms_tok_{idx}_{n}")
            for n in (1, 2, 3, 5)
        ],
        [
            InlineKeyboardButton(f"{'🔘 ' if t_amt == n else ''}{n} 🪙", callback_data=f"sc_ms_tok_{idx}_{n}")
            for n in (10, 15, 20, 50)
        ],
        [
            InlineKeyboardButton(f"👥 Referrals ({rk})", callback_data=f"sc_ms_er_{idx}"),
            InlineKeyboardButton("🪙 Custom Tokens", callback_data=f"sc_ms_et_{idx}"),
        ],
        [
            InlineKeyboardButton("🏷️ Rename Label", callback_data=f"sc_ms_el_{idx}"),
            InlineKeyboardButton(f"{'🚫 Disable' if enabled else '✅ Enable'}", callback_data=f"sc_ms_tog_{idx}_d"),
        ],
        [
            InlineKeyboardButton("🗑️ Delete Tier", callback_data=f"sc_ms_del_{idx}"),
            InlineKeyboardButton("🔙 All Tiers", callback_data="sc_ms_list"),
        ],
    ]
    await safe_edit_or_send(client, chat_id, text, reply_markup=InlineKeyboardMarkup(rows), edit_message=edit_message)


@bot.on_message(filters.command(["setconfig", "settings"]) & filters.private & admin_only)
async def setconfig_cmd(client: Client, message: Message):
    """Opens the unified /setconfig live settings dashboard."""
    clear_admin_input_states(message.from_user.id)
    text, kb = _build_setconfig_home_markup()
    await message.reply(text, reply_markup=kb)


@bot.on_callback_query(filters.regex(r"^sc_"))
async def setconfig_callbacks(client: Client, callback_query: CallbackQuery):
    user_id = callback_query.from_user.id
    if not is_admin(user_id):
        await callback_query.answer("❌ Admin only.", show_alert=True)
        return

    data = callback_query.data
    chat_id = callback_query.message.chat.id

    if data == "sc_close":
        admin_setconfig_state.pop(user_id, None)
        await callback_query.message.delete()
        await callback_query.answer()
        return

    if data == "sc_home":
        clear_admin_input_states(user_id)
        text, kb = _build_setconfig_home_markup()
        await safe_edit_or_send(client, chat_id, text, reply_markup=kb, edit_message=callback_query.message)
        await callback_query.answer()
        return

    if data == "sc_open_setmsg":
        clear_admin_input_states(user_id)
        text, kb = _build_setmsg_home_markup()
        await safe_edit_or_send(client, chat_id, text, reply_markup=kb, edit_message=callback_query.message)
        await callback_query.answer()
        return

    if data == "sc_open_stats":
        try:
            text, kb = _build_bot_stats_markup()
            await safe_edit_or_send(client, chat_id, text, reply_markup=kb, edit_message=callback_query.message)
        except Exception as e:
            logger.error(f"Error opening stats from /settings: {e}", exc_info=True)
            await callback_query.answer("❌ Failed to load stats.", show_alert=True)
            return
        await callback_query.answer()
        return

    if data == "sc_open_token_stats":
        try:
            text, kb = _build_token_stats_markup()
            await safe_edit_or_send(client, chat_id, text, reply_markup=kb, edit_message=callback_query.message)
        except Exception as e:
            logger.error(f"Error opening token_stats from /settings: {e}", exc_info=True)
            await callback_query.answer("❌ Failed to load token stats.", show_alert=True)
            return
        await callback_query.answer()
        return

    if data == "sc_help":
        help_text = (
            "❓ <b>How /settings Works</b>\n\n"
            "• <b>🔓 Unlock Buttons</b> — Pick \"Shortener Only\", \"Red Token Only\", etc., and freely combine Upload &amp; Earn, Refer &amp; Earn, or Bank Token.\n"
            "• <b>⏱️ Tokens &amp; Access Timing</b> — How long tokens, verification, menus, and downloads last.\n"
            "• <b>📜 Free Limits &amp; Scrolls</b> — Daily free videos, scrolls, and bookmark limits.\n"
            "• <b>🔗 Links, Pricing &amp; Bots</b> — VIP buy URL, paybot label, verify bot, and prices.\n"
            "• <b>🏆 Referral Milestones</b> — Add, edit, or toggle VIP day rewards for referrals.\n"
            "• <b>🛡️ Protection &amp; Display</b> — Content protection, auto-delete downloads, pinned player, shortener, VIP button, age gate, and rate limits.\n"
            "• <b>📤 Upload System</b> — Upload rewards, daily caps, and review settings.\n\n"
            "💡 <i>Every setting shows its live description and updates immediately.</i>"
        )
        kb = InlineKeyboardMarkup([[InlineKeyboardButton("🔙 Back to Settings", callback_data="sc_home")]])
        await safe_edit_or_send(client, chat_id, help_text, reply_markup=kb, edit_message=callback_query.message)
        await callback_query.answer()
        return

    if data == "sc_ub_menu":
        await send_setconfig_unlock_buttons(client, chat_id, edit_message=callback_query.message)
        await callback_query.answer()
        return

    if data.startswith("sc_ub_pre_"):
        p_key = data[10:]
        if p_key in UNLOCK_BUTTON_PRESETS or p_key == "none":
            new_ids = _apply_unlock_preset(p_key)
            if "ad" in new_ids and get_cfg_bool("SHORTENER_DISABLED", False):
                set_cfg("SHORTENER_DISABLED", False)
            if "vip" in new_ids and get_cfg_bool("TOKEN_BUTTON_DISABLED", False):
                set_cfg("TOKEN_BUTTON_DISABLED", False)
            label = "🧹 Cleared All" if p_key == "none" else UNLOCK_BUTTON_PRESETS[p_key][0]
            await callback_query.answer(f"Applied: {label}")
            await send_setconfig_unlock_buttons(client, chat_id, edit_message=callback_query.message)
        return

    if data.startswith("sc_ub_tog_"):
        bid = data[10:]
        cur = get_enabled_unlock_buttons()
        if bid in cur:
            cur = [x for x in cur if x != bid]
        else:
            cur = cur + [bid]
            if bid == "ad" and get_cfg_bool("SHORTENER_DISABLED", False):
                set_cfg("SHORTENER_DISABLED", False)
            if bid == "vip" and get_cfg_bool("TOKEN_BUTTON_DISABLED", False):
                set_cfg("TOKEN_BUTTON_DISABLED", False)
        set_enabled_unlock_buttons(cur)
        await callback_query.answer("Unlock buttons updated!")
        await send_setconfig_unlock_buttons(client, chat_id, edit_message=callback_query.message)
        return

    if data == "sc_cancel_input":
        admin_setconfig_state.pop(user_id, None)
        await safe_edit_or_send(client, chat_id, "❌ Edit cancelled.", edit_message=callback_query.message)
        await callback_query.answer("Cancelled")
        return

    if data == "sc_uploads":
        await callback_query.answer()
        await config_upload_cmd(client, callback_query.message, edit_message=callback_query.message, show_setconfig_back=True)
        return

    if data.startswith("sc_grp_"):
        _, _, g_s, pg_s = data.split("_")
        await send_setconfig_group_page(client, chat_id, int(g_s), int(pg_s), edit_message=callback_query.message)
        await callback_query.answer()
        return

    if data.startswith("sc_v_"):
        parts = data.split("_")
        k_idx = int(parts[2])
        page = int(parts[3]) if len(parts) > 3 else 0
        await send_setconfig_detail(client, chat_id, k_idx, edit_message=callback_query.message, page=page)
        await callback_query.answer()
        return

    if data.startswith("sc_tog_"):
        parts = data.split("_")
        k_idx, g_idx, pg = int(parts[2]), int(parts[3]), int(parts[4])
        from_detail = len(parts) > 5 and parts[5] == "d"
        cfg_key = CONFIG_KEYS_LIST[k_idx]
        meta = CONFIG_SCHEMA[cfg_key]
        new_val = not get_cfg_bool(cfg_key, False)
        set_cfg(cfg_key, new_val)

        # Keep Global Unlock Buttons synced when toggling Shortener or VIP button visibility
        if cfg_key == "SHORTENER_DISABLED":
            cur_ub = get_enabled_unlock_buttons()
            if new_val and "ad" in cur_ub:
                set_enabled_unlock_buttons([x for x in cur_ub if x != "ad"])
            elif not new_val and "ad" not in cur_ub:
                set_enabled_unlock_buttons(cur_ub + ["ad"])
        elif cfg_key == "TOKEN_BUTTON_DISABLED":
            cur_ub = get_enabled_unlock_buttons()
            if new_val and "vip" in cur_ub:
                set_enabled_unlock_buttons([x for x in cur_ub if x != "vip"])
            elif not new_val and "vip" not in cur_ub:
                set_enabled_unlock_buttons(cur_ub + ["vip"])

        disp_state = "ON" if _display_cfg_bool(meta, new_val) else "OFF"
        await callback_query.answer(f"{meta['label']}: {disp_state}")
        if from_detail:
            await send_setconfig_detail(client, chat_id, k_idx, edit_message=callback_query.message, page=pg)
        else:
            await send_setconfig_group_page(client, chat_id, g_idx, pg, edit_message=callback_query.message)
        return

    if data.startswith("sc_ed_"):
        parts = data.split("_")
        k_idx = int(parts[2])
        page = int(parts[3]) if len(parts) > 3 else 0
        cfg_key = CONFIG_KEYS_LIST[k_idx]
        meta = CONFIG_SCHEMA[cfg_key]
        clear_admin_input_states(user_id, preserve="setconfig")
        admin_setconfig_state[user_id] = {"mode": "edit_key", "key_idx": k_idx, "page": page}
        cancel_kb = InlineKeyboardMarkup([[InlineKeyboardButton("❌ Cancel", callback_data="sc_cancel_input")]])
        await callback_query.message.reply(
            f"✏️ <b>{html.escape(meta['label'])}</b>\n"
            f"ℹ️ {html.escape(meta['desc'])}\n\n"
            f"Current: <code>{html.escape(str(get_cfg(cfg_key)))}</code>\n"
            f"Send the new <code>{meta['type']}</code> value below, or tap <b>❌ Cancel</b>:",
            reply_markup=cancel_kb,
        )
        await callback_query.answer()
        return

    if data.startswith("sc_rst_"):
        parts = data.split("_")
        k_idx = int(parts[2])
        page = int(parts[3]) if len(parts) > 3 else 0
        cfg_key = CONFIG_KEYS_LIST[k_idx]
        reset_cfg(cfg_key)
        await callback_query.answer("♻️ Reset to default!", show_alert=True)
        await send_setconfig_detail(client, chat_id, k_idx, edit_message=callback_query.message, page=page)
        return

    if data == "sc_ms_list":
        await send_setconfig_milestones(client, chat_id, edit_message=callback_query.message)
        await callback_query.answer()
        return

    if data == "sc_ms_glob":
        new_val = not get_cfg_bool("REFERRAL_MILESTONES_ENABLED", True)
        set_cfg("REFERRAL_MILESTONES_ENABLED", new_val)
        await callback_query.answer(f"Milestones: {'Enabled' if new_val else 'Disabled'}")
        await send_setconfig_milestones(client, chat_id, edit_message=callback_query.message)
        return

    if data == "sc_ms_rst":
        reset_cfg("REFERRAL_MILESTONES")
        set_cfg("REFERRAL_MILESTONES_ENABLED", True)
        await callback_query.answer("♻️ Milestones reset!", show_alert=True)
        await send_setconfig_milestones(client, chat_id, edit_message=callback_query.message)
        return

    if data == "sc_ms_add":
        clear_admin_input_states(user_id, preserve="setconfig")
        admin_setconfig_state[user_id] = {"mode": "ms_add_refs"}
        cancel_kb = InlineKeyboardMarkup([[InlineKeyboardButton("❌ Cancel", callback_data="sc_cancel_input")]])
        await callback_query.message.reply(
            "➕ Send the <b>referral count</b> for the new tier (e.g. <code>15</code>):",
            reply_markup=cancel_kb,
        )
        await callback_query.answer()
        return

    if data.startswith("sc_ms_tok_"):
        parts = data.split("_")
        idx, tok_amt = int(parts[3]), int(parts[4])
        ms = copy.deepcopy(get_all_referral_milestones_raw())
        sorted_keys = sorted(ms.keys(), key=lambda x: int(x) if str(x).isdigit() else 999999)
        if not (0 <= idx < len(sorted_keys)):
            await callback_query.answer("Tier not found.", show_alert=True)
            return
        rk = sorted_keys[idx]
        ms[rk].pop("days", None)
        ms[rk]["tokens"] = tok_amt
        set_referral_milestones(ms)
        await callback_query.answer(f"Set: {rk} Referrals → {tok_amt} Token(s)")
        await send_setconfig_milestone_detail(client, chat_id, idx, edit_message=callback_query.message)
        return

    if data.startswith(("sc_ms_tog_", "sc_ms_ed_", "sc_ms_del_", "sc_ms_er_", "sc_ms_et_", "sc_ms_el_")):
        parts = data.split("_")
        action = parts[2]
        idx = int(parts[3])
        from_detail = len(parts) > 4 and parts[4] == "d"
        ms = copy.deepcopy(get_all_referral_milestones_raw())
        sorted_keys = sorted(ms.keys(), key=lambda x: int(x) if str(x).isdigit() else 999999)
        if not (0 <= idx < len(sorted_keys)):
            await callback_query.answer("Tier not found.", show_alert=True)
            return
        rk = sorted_keys[idx]
        if action == "tog":
            ms[rk]["enabled"] = not ms[rk].get("enabled", True)
            set_referral_milestones(ms)
            await callback_query.answer("Tier updated!")
            if from_detail:
                await send_setconfig_milestone_detail(client, chat_id, idx, edit_message=callback_query.message)
            else:
                await send_setconfig_milestones(client, chat_id, edit_message=callback_query.message)
        elif action == "del":
            ms.pop(rk, None)
            set_referral_milestones(ms)
            await callback_query.answer("🗑️ Tier removed!")
            await send_setconfig_milestones(client, chat_id, edit_message=callback_query.message)
        elif action == "ed":
            await send_setconfig_milestone_detail(client, chat_id, idx, edit_message=callback_query.message)
            await callback_query.answer()
        elif action in ("er", "et", "el"):
            mode_map = {"er": "ms_edit_refs", "et": "ms_edit_tokens", "el": "ms_edit_label"}
            prompt_map = {
                "er": f"👥 Send the new <b>referral count</b> for this tier (current: <code>{rk}</code>):",
                "et": f"🪙 Send the new <b>token amount</b> for <b>{rk} Referrals</b> (current: <code>{_get_milestone_tokens(ms[rk])}</code>):",
                "el": f"🏷️ Send the new <b>label</b> for <b>{rk} Referrals</b> (current: <code>{html.escape(str(ms[rk].get('label', '')))}</code>):",
            }
            clear_admin_input_states(user_id, preserve="setconfig")
            admin_setconfig_state[user_id] = {"mode": mode_map[action], "old_key": rk}
            cancel_kb = InlineKeyboardMarkup([[InlineKeyboardButton("❌ Cancel", callback_data="sc_cancel_input")]])
            await callback_query.message.reply(prompt_map[action], reply_markup=cancel_kb)
            await callback_query.answer()
        return

# --- Auto-Delete & Protect Content Settings ---
async def _toggle_bool_cfg_cmd(message: Message, cfg_key: str, label: str):
    new_status = not get_cfg_bool(cfg_key, True)
    set_cfg(cfg_key, new_status)
    await message.reply(f"{label} is now {'<b>enabled</b> ✅' if new_status else '<b>disabled</b> 🚫'}. <i>(Also in /settings)</i>")


@bot.on_message(filters.command('toggle_auto_delete') & filters.private & admin_only)
async def toggle_auto_delete(client: Client, message: Message):
    await _toggle_bool_cfg_cmd(message, "AUTO_DELETE", "Auto-delete downloads")


@bot.on_message(filters.command('toggle_protect') & filters.private & admin_only)
async def toggle_protect(client: Client, message: Message):
    await _toggle_bool_cfg_cmd(message, "PROTECT_CONTENT", "Content protection")

# --- Database Cleanup ---
async def cleanup_expired_data():
    """Periodically cleans up expired tokens and handles bookmark truncation for non-premium users."""
    while True:
        try:
            now = datetime.now(timezone.utc)

            tokens_collection.update_many(
                {},
                {'$pull': {'tokens': {'expires_at': {'$lt': now}}}}
            )
            logger.info("Expired tokens cleanup completed.")

            free_save_limit = get_cfg_int("FREE_USER_SAVE_LIMIT", 5)
            over_limit_users = list(users_collection.find(
                {f'bookmarked_videos.{free_save_limit}': {'$exists': True}},
                {'user_id': 1, 'bookmarked_videos': 1}
            ))
            if over_limit_users:
                active_token_user_ids = {
                    d['user_id']
                    for d in tokens_collection.find(
                        {'tokens': {'$elemMatch': {'is_activated': True, 'expires_at': {'$gt': now}}}},
                        {'user_id': 1}
                    )
                }
                trunc_ops = []
                for user in over_limit_users:
                    uid = user['user_id']
                    if uid in active_token_user_ids:
                        continue
                    bookmarked_videos = user.get('bookmarked_videos', [])
                    if len(bookmarked_videos) > free_save_limit:
                        bookmarked_videos.sort(key=lambda x: x.get('bookmarked_at', datetime.min.replace(tzinfo=timezone.utc)), reverse=True)
                        trunc_ops.append(UpdateOne(
                            {'user_id': uid},
                            {'$set': {'bookmarked_videos': bookmarked_videos[:free_save_limit]}}
                        ))
                if trunc_ops:
                    users_collection.bulk_write(trunc_ops)
                    logger.info(f"Truncated bookmarked videos to {free_save_limit} for {len(trunc_ops)} non-premium users.")

            history_collection.delete_many({'history': {'$size': 0}})
            logger.info("Empty history documents cleanup completed.")

            tokens_collection.delete_many({'tokens': {'$size': 0}})
            logger.info("Empty token documents cleanup completed.")

            logger.info("Database cleanup cycle completed.")
        except asyncio.CancelledError:
            logger.info("cleanup_expired_data task cancelled gracefully.")
            break
        except Exception as e:
            logger.error(f"Error in database cleanup task: {e}", exc_info=True)

        await asyncio.sleep(86400)

async def cleanup_expired_menus():
    """
    Periodically checks for and deletes expired interactive menus from chats.
    A menu is considered expired if its timestamp in active_video_message is older than MENU_EXPIRY_MINUTES.
    """
    while True:
        logger.info("Starting expired menu cleanup task.")
        now = datetime.now(timezone.utc)
        menu_expiry_mins = get_cfg_int("MENU_EXPIRY_MINUTES", 10)
        expired_threshold = now - timedelta(minutes=menu_expiry_mins)

        users_to_clear = []
        for user_id, menu_info in list(active_video_message.items()):
            if menu_info.get('timestamp') and menu_info['timestamp'] < expired_threshold:
                chat_id = menu_info['chat_id']
                message_id = menu_info['message_id']

                logger.info(f"Attempting to delete expired menu for user {user_id} (msg_id: {message_id}, chat_id: {chat_id}).")
                exp_text, exp_kb = await get_message("video_expired")
                if menu_info.get('is_pinned'):
                    await _unpin_message_safe(bot, chat_id, message_id)
                try:
                    await bot.delete_messages(chat_id, message_id)
                    logger.info(f"Successfully deleted expired menu message {message_id} for user {user_id}.")
                    await bot.send_message(chat_id, exp_text, reply_markup=exp_kb)
                except MessageIdInvalid:
                    logger.info(f"Expired menu message {message_id} for user {user_id} already deleted or invalid.")
                    await bot.send_message(chat_id, exp_text, reply_markup=exp_kb)
                except Exception as e:
                    logger.error(f"Failed to delete expired menu message {message_id} for user {user_id}: {e}", exc_info=True)
                    try:
                        await bot.send_message(chat_id, exp_text, reply_markup=exp_kb)
                    except Exception as send_e:
                        logger.error(f"Failed to send expiry notification to user {user_id}: {send_e}")
                finally:
                    users_to_clear.append(user_id)

        for user_id in users_to_clear:
            clear_active_video_message(user_id)
            logger.info(f"Cleared active_video_message state for user {user_id} after menu expiry.")

        _prune_in_memory_state()

        try:
            sleep_interval = max(60, menu_expiry_mins * 60 / 2)
            await asyncio.sleep(sleep_interval)
        except asyncio.CancelledError:
            logger.info("cleanup_expired_menus task cancelled gracefully.")
            break
        except Exception as e:
            logger.error(f"Error during sleep in cleanup_expired_menus: {e}", exc_info=True)

async def _verify_media_batch(channel_id: int, batch: list[tuple[str, int]]):
    """Verifies a batch of channel message IDs in a single Telegram API call."""
    msg_ids = [mid for _, mid in batch]
    try:
        msgs = await bot.get_messages(channel_id, msg_ids)
        if not isinstance(msgs, list):
            msgs = [msgs] if msgs else []
        found_ids = {m.id for m in msgs if m and not getattr(m, "empty", False)}
        for video_uuid, mid in batch:
            if mid not in found_ids:
                logger.warning(f"Video {video_uuid} (message_id: {mid}) no longer exists in channel. (Would delete, but deletion is disabled)")
    except FloodWait as fw:
        logger.warning(f"FloodWait during media batch verification: sleeping {fw.value}s.")
        await asyncio.sleep(fw.value)
    except Exception as e:
        logger.error(f"Error verifying media batch in channel {channel_id}: {e}", exc_info=True)


async def verify_and_cleanup_media():
    """Periodically verifies if media files still exist in the channel when MEDIA_VERIFY_ENABLED is True."""
    while True:
        if not get_cfg_bool("MEDIA_VERIFY_ENABLED", False):
            await asyncio.sleep(300)
            continue
        logger.info("Starting media verification and cleanup task.")
        if not DATA_CHANNEL_ID:
            logger.warning("DATA_CHANNEL_ID is not set. Skipping media verification.")
            await asyncio.sleep(6 * 3600)
            continue

        try:
            batch = []
            cursor = media_collection.find({}, {'uuid': 1, 'message_id': 1})
            for media_item in cursor:
                video_uuid = media_item.get('uuid')
                message_id_in_channel = media_item.get('message_id')
                if not message_id_in_channel:
                    logger.warning(f"Media item {video_uuid} has no message_id in channel. (Would delete, but deletion is disabled)")
                    continue
                batch.append((video_uuid, message_id_in_channel))
                if len(batch) >= 100:
                    await _verify_media_batch(DATA_CHANNEL_ID, batch)
                    batch.clear()
                    await asyncio.sleep(0.5)
            if batch:
                await _verify_media_batch(DATA_CHANNEL_ID, batch)

            logger.info("Media verification and cleanup task completed.")
        except asyncio.CancelledError:
            logger.info("verify_and_cleanup_media task cancelled gracefully.")
            break
        except Exception as e:
            logger.error(f"Error in media verification cleanup task: {e}", exc_info=True)

        await asyncio.sleep(6 * 3600)


async def keep_alive():
    """Sends a message every 2 minutes to keep the bot alive on Render."""
    while True:
        try:
            sent_message = await bot.send_message(config.OWNER_ID, "Bot is running...")
            await sent_message.delete()
        except Exception as e:
            logger.error(f"Keep-alive task failed: {e}", exc_info=True)
        await asyncio.sleep(120) # Sleep for 2 minutes


async def health_check():
    try:
        me = await bot.get_me()
        if me and me.username and not get_cfg_str("BOT_USERNAME", ""):
            _DYNAMIC_CONFIG["BOT_USERNAME"] = me.username
        logger.info(f"Bot username: {me.username}")

        if DATA_CHANNEL_ID:
            try:
                member = await bot.get_chat_member(DATA_CHANNEL_ID, me.id)
                logger.info(f"Bot status in data channel ({DATA_CHANNEL_ID}): {member.status}")
            except Exception as e:
                logger.error(f"Health check failed for data channel {DATA_CHANNEL_ID}: {e}", exc_info=True)
        else:
            logger.warning("No data channel configured. Skipping data channel health check.")

        if FORCE_SUB_CHANNELS:
            for channel_info in FORCE_SUB_CHANNELS:
                try:
                    force_sub_member = await bot.get_chat_member(channel_info['channel_id'], me.id)
                    logger.info(f"Bot status in force subscribe channel ({channel_info['channel_id']}): {force_sub_member.status}")
                except Exception as e:
                    logger.error(f"Health check failed for force subscribe channel {channel_info['channel_id']}: {e}", exc_info=True)
        else:
            logger.warning("No force subscribe channels configured. Skipping force sub health check.")

    except Exception as e:
        logger.error(f"Overall health check failed: {e}", exc_info=True)

async def monitor_ssrb_verifications(client: Client):
    """
    Background task to monitor SSRB verifications and grant tokens in ATDB.
    Can be paused/resumed live via /settings -> Protection & Display -> SSRB Background Check.
    """
    logger.info("Starting SSRB verification monitor task...")
    while True:
        if not get_cfg_bool("SSRB_MONITOR_ENABLED", True):
            await asyncio.sleep(15)
            continue
        try:
            # Find unconsumed verifications
            unconsumed = list(ssrb_verifications_collection.find({"is_consumed_by_atdb": False}))
            for doc in unconsumed:
                user_id = doc['user_id']
                logger.info(f"Detected new SSRB verification for user {user_id}. Granting token...")

                # Grant token
                verify_hours = get_cfg_float("VERIFICATION_TOKEN_DURATION_HOURS", 6.0)
                duration = int(verify_hours * 3600)
                add_token(user_id, duration_seconds=duration, is_admin_granted=False, is_activated=True)

                # Notify user
                try:
                    ssrb_text, ssrb_kb = await get_message("ssrb_verification_success", hours=int(verify_hours) if verify_hours.is_integer() else verify_hours)
                    await client.send_message(user_id, ssrb_text, reply_markup=ssrb_kb)
                except Exception as e:
                    logger.warning(f"Failed to notify user {user_id} about ATDB token: {e}")

                # NEW: Automatically load request if pending command exists
                user_doc = users_collection.find_one_and_update(
                    {'user_id': user_id},
                    {'$unset': {'pending_command': ""}},
                    return_document=ReturnDocument.BEFORE
                )
                pending_command = user_doc.get('pending_command') if user_doc else None

                if pending_command:
                    try:
                        await client.send_message(user_id, "✅ Verification Success! Loading your content now...")
                        # Reuse start_cmd by creating a mock message
                        mock_msg = Message(
                            id=0,
                            client=client,
                            text=f"/start {pending_command}",
                            from_user=HyUser(id=user_id, is_bot=False, first_name="User"),
                            chat=HyChat(id=user_id, type=ChatType.PRIVATE),
                            date=datetime.now(timezone.utc)
                        )
                        create_tracked_task(start_cmd(client, mock_msg))
                    except Exception as e:
                        logger.error(f"Failed to auto-trigger pending command for user {user_id}: {e}")

                # Mark as consumed
                ssrb_verifications_collection.update_one(
                    {"_id": doc["_id"]},
                    {"$set": {"is_consumed_by_atdb": True}}
                )

        except Exception as e:
            logger.error(f"Error in monitor_ssrb_verifications: {e}", exc_info=True)

        await asyncio.sleep(10) # Poll every 10 seconds

async def run_bot_background():
    """
    Starts the Hydrogram client and background tasks.
    """
    try:
        logger.info("Starting Hydrogram client...")

        try:
            await bot.start()
        except RPCError as e:
            if any(err in str(e) for err in ["SESSION_REVOKED", "SESSION_EXPIRED", "USER_DEACTIVATED"]):
                logger.error(f"Session is invalid ({e}). Clearing session string and forcing container restart.")
                settings_collection.delete_one({'_id': 'hydrogram_session'})
                # Force exit to trigger container restart on hosting platforms
                os._exit(1)
            raise e
        logger.info("Hydrogram client started.")

        # If this is the first run, save the session string
        SESSION_STRING = get_session_string()
        if not SESSION_STRING:
            logger.info("Saving session string to DB for future runs...")
            new_session_string = await bot.export_session_string()
            set_session_string(new_session_string)

        # Load admins and channel settings, then initialize dynamic config + registries
        await load_admins_from_db()
        await load_data_channel_id()
        await load_force_sub_channels()
        await load_upload_config()
        await initialize_config(bot)
        await health_check()
        create_tracked_task(cleanup_expired_data())
        create_tracked_task(verify_and_cleanup_media())
        create_tracked_task(cleanup_expired_menus())
        # keep_alive() disabled: external HTTP ping on / keeps service awake without 1,440 Telegram calls/day
        create_tracked_task(monitor_ssrb_verifications(bot))
        logger.info("Bot background initialization complete. Bot is now fully operational.")
    except Exception as e:
        logger.error(f"Error during bot background initialization: {e}", exc_info=True)



if __name__ == "__main__":
    # PRIMARY DIRECTIVE: The FastAPI/Web server must bind to the port defined by the
    # PORT environment variable (defaulting to 10000).

    # ENVIRONMENT PRIORITY: Force the application to prioritize the system's PORT
    # variable over any hardcoded values to ensure it stays in sync with Render's load balancer.
    port = int(os.environ.get("PORT", 10000))

    # NON-BLOCKING: The web server listener starts immediately via uvicorn.
    # The Hydrogram client initialization has been moved to a non-blocking background
    # task in the FastAPI startup event handler.
    # We use loop='asyncio' to ensure compatibility with Python 3.14 and
    # prevent conflicts between uvloop and Hydrogram's internal logic.
    uvicorn.run(app, host="0.0.0.0", port=port, loop="asyncio")
