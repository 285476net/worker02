import io
import os
import re
import math
import time
import uuid
import socket
import random
import asyncio
from collections import deque
from datetime import datetime, timezone

try:
    import uvloop
    uvloop.install()
except ImportError:
    pass

from pymongo import AsyncMongoClient
from telethon import TelegramClient, helpers
from telethon.sessions import StringSession
from telethon.network import MTProtoSender
from telethon.tl.alltlobjects import LAYER
from telethon.tl.functions import InvokeWithLayerRequest
from telethon.tl.functions.help import GetConfigRequest
from telethon.tl.functions.auth import ExportAuthorizationRequest, ImportAuthorizationRequest
from telethon.tl.functions.upload import GetFileRequest, SaveFilePartRequest, SaveBigFilePartRequest
from telethon.tl.functions.messages import SetTypingRequest
from telethon.tl.types import (
    PeerChannel,
    InputDocumentFileLocation,
    InputFile,
    InputFileBig,
    InputMediaUploadedDocument,
    DocumentAttributeVideo,
    DocumentAttributeFilename,
    SendMessageUploadVideoAction,
    SendMessageUploadDocumentAction
)

# ==========================================
# ENVIRONMENT VARIABLES & BAN-SAFE LIMITS
# ==========================================
API_ID = int(os.environ.get("API_ID", "0"))
API_HASH = os.environ.get("API_HASH", "")
BOT_TOKEN = os.environ.get("BOT_TOKEN", "")
MONGO_URI = os.environ.get("MONGO_URI", "")
DB_NAME = os.environ.get("DB_NAME", "").strip() or "restricted_saver_db"
DUMP_CHANNEL_ID = int(os.environ.get("DUMP_CHANNEL_ID", "0"))

WORKER_REPO_NAME = os.environ.get("WORKER_REPO_NAME", "ondemand-worker").lower()
WORKER_ID = f"{WORKER_REPO_NAME.split('/')[-1]}-{os.environ.get('GITHUB_RUN_ID', uuid.uuid4().hex[:6])}"

# timeout-minutes: 35 နှင့် ကိုက်ညီအောင် ၈ မိနစ် ကြိုတင် Safety Buffer ထားထားသည်
MAX_DAEMON_LIFETIME = 1620      # ၂၇ မိနစ် (ကျော်လျှင် ကျန် Batch ကို Worker အသစ်သို့ လွှဲမည်)
MAX_NEW_TASK_TIME = 1320        # ၂၂ မိနစ်ကျော်လျှင် Task အသစ် ထပ်မယူတော့ပါ
MAX_IDLE_SECONDS = 60           # Queue ထဲ အလုပ်မရှိလျှင် စက္ကန့် ၆၀ နေပြီး ချက်ချင်းပိတ်မည်
PART_SIZE = 512 * 1024          # 512 KB
MAX_TELEGRAM_BOT_PARTS = 4000   # Telegram Bot API အမြင့်ဆုံး Limit (2000 MiB)
MAX_ACCEPTABLE_WAIT_SEC = 180   # ၃ မိနစ်ကျော် FloodWait ဖြစ်လျှင် GitHub မိနစ် မကုန်စေရန် ရပ်မည်


# ==========================================
# UI HELPERS, FLOOD DETECTION & SOCKET TUNING
# ==========================================
def make_block_bar(pct: float, length: int = 10) -> str:
    filled = min(length, max(0, int(round((pct / 100) * length))))
    bar = "█" * filled + "░" * (length - filled)
    return f"[{bar}] {int(pct)}%"


def format_eta(seconds: float) -> str:
    sec = max(1, int(seconds))
    if sec < 60:
        return f"{sec}s"
    mins, rem_s = divmod(sec, 60)
    return f"{mins}m {rem_s}s"


def extract_wait_seconds(err: Exception) -> float:
    secs = getattr(err, "seconds", None)
    if secs:
        return float(secs)
    msg = str(err)
    m1 = re.search(r"wait of (\d+) seconds", msg, re.IGNORECASE)
    if m1:
        return float(m1.group(1))
    m2 = re.search(r"FLOOD_(?:PREMIUM_)?WAIT_(\d+)", msg, re.IGNORECASE)
    if m2:
        return float(m2.group(1))
    return 0.0


def is_premium_wait_error(err: Exception) -> bool:
    cls_name = err.__class__.__name__.upper()
    msg = str(err).upper()
    return "PREMIUM" in cls_name or "FLOOD_PREMIUM_WAIT" in msg


def is_file_ref_expired(err: Exception) -> bool:
    return "FILE_REFERENCE_EXPIRED" in str(err).upper()


def tune_sender_socket(sender: MTProtoSender):
    try:
        conn = getattr(sender, "_connection", None)
        sock = getattr(conn, "socket", None)
        if sock is not None:
            raw_sock = getattr(sock, "_sock", sock)
            raw_sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
            raw_sock.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 4 * 1024 * 1024)
            raw_sock.setsockopt(socket.SOL_SOCKET, socket.SO_SNDBUF, 4 * 1024 * 1024)
    except Exception:
        pass


async def safe_download_media(client: TelegramClient, msg, **kwargs):
    for attempt in range(8):
        try:
            return await client.download_media(msg, **kwargs)
        except Exception as e:
            wait_sec = extract_wait_seconds(e)
            if wait_sec > 0:
                if wait_sec > MAX_ACCEPTABLE_WAIT_SEC:
                    raise RuntimeError(
                        f"Telegram Account ခေတ္တကန့်သတ်ခံထားရပါသည် ({format_eta(wait_sec)} နေမှ ပြန်လည်ကြိုးစားပေးပါ)။"
                    )
                await asyncio.sleep(wait_sec + 1.0)
            else:
                if attempt == 7:
                    raise
                await asyncio.sleep(1.2)


async def safe_send_file(client: TelegramClient, entity, **kwargs):
    for attempt in range(6):
        try:
            return await client.send_file(entity, **kwargs)
        except Exception as e:
            wait_sec = extract_wait_seconds(e)
            if wait_sec > 0:
                if wait_sec > MAX_ACCEPTABLE_WAIT_SEC:
                    raise RuntimeError(
                        f"Telegram Upload Limit ဖြစ်နေပါသည် ({format_eta(wait_sec)} နေမှ ပြန်လည်ကြိုးစားပေးပါ)။"
                    )
                await asyncio.sleep(wait_sec + 1.0)
            else:
                if attempt == 5:
                    raise
                await asyncio.sleep(1.0)


async def resolve_dump_channel(client: TelegramClient):
    if not DUMP_CHANNEL_ID:
        return None
    try:
        return await client.get_input_entity(DUMP_CHANNEL_ID)
    except Exception:
        raw_str = str(abs(DUMP_CHANNEL_ID))
        raw_id = int(raw_str[3:]) if raw_str.startswith("100") else abs(DUMP_CHANNEL_ID)
        return await client.get_input_entity(PeerChannel(raw_id))


async def send_chat_upload_action(bot_client: TelegramClient, chat_id: int, is_video: bool, pct: int = 50):
    try:
        action = SendMessageUploadVideoAction(progress=pct) if is_video else SendMessageUploadDocumentAction(progress=pct)
        await bot_client(SetTypingRequest(peer=chat_id, action=action))
    except Exception:
        pass


# ==========================================
# ADAPTIVE SPEED CONTROLLER (SHARED COOLDOWN + AUTO-THROTTLE)
# ==========================================
class AdaptiveSpeedController:
    """
    - ပုံမှန်အချိန်တွင် Full Turbo (0.015s gap / ~30+ MB/s) ဖြင့် အမြန်ဆုံး ဆွဲပေးမည်။
    - FLOOD_PREMIUM_WAIT / FloodWait ထိသည်နှင့် Worker အားလုံး တစ်ပြိုင်နက် ခဏရပ်ပြီး
      Eco Safe Speed သို့ အလိုအလျောက် လျှော့ချပေးမည် (Penalty ထပ်မတိုးစေရန်)။
    - Limit ထပ်မထိဘဲ စက္ကန့် ၂၂ ဆက်တိုက် ချောမွေ့သွားတိုင်း Speed ကို တစ်ဆင့်ချင်း ပြန်တင်ကာ
      Full Turbo Mode သို့ အလိုအလျောက် ပြန်ရောက်သွားမည်။
    """
    def __init__(self, workers: int):
        self.workers = workers
        self.base_gap = 0.015          # Full Turbo (~30+ MB/s)
        self.eco_start_gap = 0.080     # Eco Safe (~6 MB/s)
        self.max_gap = 0.180           # Ultra Safe (~2.8 MB/s)
        self.recovery_interval = 22.0  # စက္ကန့် ၂၂ ချောမွေ့လျှင် Speed ပြန်တင်မည်

        self.dl_gap = self.base_gap
        self.dl_pause_until = 0.0
        self.ul_pause_until = 0.0

        self.last_dl_limit_ts = 0.0
        self.last_recovery_ts = 0.0
        self.is_premium_limited = False
        self.dl_limit_hits = 0

        self.pacer_lock = asyncio.Lock()
        self.last_req_ts = 0.0
        self.notice_lock = asyncio.Lock()
        self.last_notice_ts = 0.0

    def is_eco_mode(self) -> bool:
        return self.dl_gap > (self.base_gap + 0.005)

    def get_mode_badge(self) -> str:
        if self.is_eco_mode():
            if self.is_premium_limited:
                return "🐢 Eco Safe (Account Free Limit ထိန်းနေသည်)"
            return "🐢 Eco Safe (Limit ထိန်းပြီး ပေးပို့နေသည်)"
        return f"⚡ Turbo ({self.workers}x)"

    async def wait_if_paused(self, kind: str, stop_event: asyncio.Event):
        while not stop_event.is_set():
            until = self.dl_pause_until if kind == "dl" else self.ul_pause_until
            rem = until - time.time()
            if rem <= 0:
                return
            await asyncio.sleep(min(1.0, rem))

    async def pace_download(self):
        async with self.pacer_lock:
            now = time.time()
            # Limit မထိဘဲ ချောမွေ့နေလျှင် Speed ကို တစ်ဆင့်ချင်း Turbo သို့ ပြန်တင်မည်
            if self.is_eco_mode():
                since_limit = now - self.last_dl_limit_ts
                since_rec = now - self.last_recovery_ts
                if since_limit >= self.recovery_interval and since_rec >= self.recovery_interval:
                    self.dl_gap = max(self.base_gap, self.dl_gap * 0.62)
                    self.last_recovery_ts = now
                    if self.dl_gap <= self.base_gap + 0.005:
                        self.dl_gap = self.base_gap
                        self.is_premium_limited = False

            wait_gap = self.dl_gap - (now - self.last_req_ts)
            if wait_gap > 0:
                await asyncio.sleep(wait_gap)
            self.last_req_ts = time.time()

    async def register_limit(
        self,
        kind: str,
        wait_sec: float,
        is_premium: bool,
        notify_bot: TelegramClient,
        chat_id: int,
        status_msg_id: int,
        step_counter: str,
        uploaded_bytes: int,
        file_size: int
    ):
        now = time.time()
        safe_wait = wait_sec + 1.2
        pause_until = now + safe_wait

        if kind == "dl":
            already_paused = (self.dl_pause_until > now + 1.0)
            if pause_until > self.dl_pause_until:
                self.dl_pause_until = pause_until

            # တစ်ကြိမ်တည်းတွင် Worker များ ပြိုင်ထိပါက Speed ကို ၁ ခါသာ လျှော့မည်
            if not already_paused or (now - self.last_dl_limit_ts > 5.0):
                self.dl_limit_hits += 1
                self.last_dl_limit_ts = pause_until
                self.last_recovery_ts = pause_until
                if is_premium:
                    self.is_premium_limited = True
                if not self.is_eco_mode():
                    self.dl_gap = self.eco_start_gap
                else:
                    self.dl_gap = min(self.max_gap, self.dl_gap * 1.4)
        else:
            if pause_until > self.ul_pause_until:
                self.ul_pause_until = pause_until

        # Customer ထံသို့ Limit အခြေအနေ ချက်ချင်း အသိပေးမည် (2.5s debounce)
        async with self.notice_lock:
            now_n = time.time()
            if now_n - self.last_notice_ts < 2.5:
                return
            self.last_notice_ts = now_n

            pct = min(99.0, (uploaded_bytes * 100) / max(file_size, 1))
            curr_mb = uploaded_bytes / (1024 * 1024)
            tot_mb = file_size / (1024 * 1024)
            wait_str = format_eta(safe_wait)

            if is_premium:
                title = f"⏳ **Telegram Account Limit ({wait_str} စောင့်နေပါသည်)**"
                hint = (
                    "ℹ️ **Telegram Free Account Limit** ဖြစ်နေသဖြင့် အကောင့်လုံခြုံရေးအတွက် ခေတ္တနားပြီး Safe Speed ဖြင့် ဆက်ပို့ပါမည်။\n"
                    "*(Limit မရှိဘဲ အမြန်ဆုံးသုံးလိုပါက Telegram Premium လိုအပ်ပါသည်)*"
                )
            elif kind == "ul":
                title = f"⏳ **Telegram Upload Limit ({wait_str} စောင့်နေပါသည်)**"
                hint = "ℹ️ Upload Server ခေတ္တနားပြီး အလိုအလျောက် ဆက်လက်ပေးပို့ပါမည်။"
            else:
                title = f"⏳ **Telegram Server Limit ({wait_str} စောင့်နေပါသည်)**"
                hint = "ℹ️ အကောင့်လုံခြုံရေးအတွက် ခေတ္တနားပြီး အလိုအလျောက် ဆက်လက်ပေးပို့ပါမည်။"

            try:
                await notify_bot.edit_message(
                    chat_id,
                    status_msg_id,
                    f"{title} `({step_counter})`\n"
                    f"`{make_block_bar(pct)}`\n\n"
                    f"{hint}\n"
                    f"📦 **Size:** `{curr_mb:.1f} MB` / `{tot_mb:.1f} MB`"
                )
            except Exception:
                pass


# ==========================================
# PRE-WARMED SENDER POOL
# ==========================================
class PersistentSenderPool:
    def __init__(self):
        self.dl_pools = {}
        self.ul_pools = {}

    async def get_dl_senders(self, user_client: TelegramClient, dc_id: int, count: int):
        if dc_id in self.dl_pools and len(self.dl_pools[dc_id]) >= count:
            return self.dl_pools[dc_id][:count]
        senders = await self._create_pool(user_client, dc_id, count, is_upload=False)
        self.dl_pools[dc_id] = senders
        return senders

    async def get_ul_senders(self, upload_client: TelegramClient, bot_key: int, count: int):
        if bot_key in self.ul_pools and len(self.ul_pools[bot_key]) >= count:
            return self.ul_pools[bot_key][:count]
        dc_id = upload_client.session.dc_id
        senders = await self._create_pool(upload_client, dc_id, count, is_upload=True)
        self.ul_pools[bot_key] = senders
        return senders

    async def _create_pool(self, client: TelegramClient, dc_id: int, count: int, is_upload: bool):
        dc = await client._get_dc(dc_id)
        senders = []
        auth_keys = []

        if dc_id == client.session.dc_id:
            auth_keys.append(client.session.auth_key)
        else:
            first_sender = MTProtoSender(None, loggers=client._log)
            await first_sender.connect(
                client._connection(
                    dc.ip_address, dc.port, dc.id,
                    loggers=client._log, proxy=client._proxy
                )
            )
            tune_sender_socket(first_sender)
            auth = await client(ExportAuthorizationRequest(dc_id))
            client._init_request.query = ImportAuthorizationRequest(id=auth.id, bytes=auth.bytes)
            await first_sender.send(InvokeWithLayerRequest(LAYER, client._init_request))
            auth_keys.append(first_sender.auth_key)
            senders.append(first_sender)

        if not is_upload:
            for _ in range(4):
                if len(senders) >= count:
                    break
                try:
                    ind_s = MTProtoSender(None, loggers=client._log)
                    await ind_s.connect(
                        client._connection(
                            dc.ip_address, dc.port, dc.id,
                            loggers=client._log, proxy=client._proxy
                        )
                    )
                    tune_sender_socket(ind_s)
                    auth = await client(ExportAuthorizationRequest(dc_id))
                    client._init_request.query = ImportAuthorizationRequest(id=auth.id, bytes=auth.bytes)
                    await ind_s.send(InvokeWithLayerRequest(LAYER, client._init_request))
                    auth_keys.append(ind_s.auth_key)
                    senders.append(ind_s)
                except Exception:
                    break

        remaining = count - len(senders)

        async def connect_single(idx: int):
            s = MTProtoSender(auth_keys[idx % len(auth_keys)], loggers=client._log)
            await s.connect(
                client._connection(
                    dc.ip_address, dc.port, dc.id,
                    loggers=client._log, proxy=client._proxy
                )
            )
            tune_sender_socket(s)
            client._init_request.query = GetConfigRequest()
            await s.send(InvokeWithLayerRequest(LAYER, client._init_request))
            return s

        if remaining > 0:
            extra_senders = await asyncio.gather(*(connect_single(i) for i in range(remaining)))
            senders.extend(extra_senders)

        return senders

    async def close_dl_pools(self):
        for pool in self.dl_pools.values():
            for s in pool:
                try:
                    await s.disconnect()
                except Exception:
                    pass
        self.dl_pools.clear()

    async def close_all(self):
        await self.close_dl_pools()
        for pool in self.ul_pools.values():
            for s in pool:
                try:
                    await s.disconnect()
                except Exception:
                    pass
        self.ul_pools.clear()


# ==========================================
# HIGH-SPEED + LIMIT-AWARE STREAMING ENGINE
# ==========================================
async def download_part_once(dl_sender: MTProtoSender, location, part_idx: int, file_size: int) -> bytes:
    offset = part_idx * PART_SIZE
    expected_len = min(PART_SIZE, file_size - offset)
    buf = bytearray()
    curr_off = offset

    while len(buf) < expected_len:
        res = await dl_sender.send(
            GetFileRequest(location, offset=curr_off, limit=PART_SIZE)
        )
        if not res.bytes:
            break
        buf.extend(res.bytes)
        curr_off += len(res.bytes)

    return bytes(buf[:expected_len])


async def stream_document_turbo(
    pool: PersistentSenderPool,
    controller: AdaptiveSpeedController,
    user_client: TelegramClient,
    upload_client: TelegramClient,
    upload_bot_key: int,
    notify_bot: TelegramClient,
    chat_id: int,
    status_msg_id: int,
    document,
    file_name: str,
    step_counter: str,
    worker_count: int,
    is_video: bool,
    refresh_ref_cb=None
):
    file_size = document.size
    total_parts = math.ceil(file_size / PART_SIZE)
    if total_parts > MAX_TELEGRAM_BOT_PARTS:
        raise ValueError("ဖိုင်ဆိုဒ်သည် Telegram Bot အမြင့်ဆုံး Limit (2000 MB) ထက် ကျော်လွန်နေပါသည်။")

    file_id = helpers.generate_random_long()
    is_big = file_size > 10 * 1024 * 1024

    location = InputDocumentFileLocation(
        id=document.id,
        access_hash=document.access_hash,
        file_reference=document.file_reference,
        thumb_size=""
    )

    safe_workers = max(4, min(worker_count, 16))
    dl_worker_count = min(12, safe_workers, total_parts)
    ul_worker_count = min(safe_workers, total_parts)
    ul_pipeline = 4

    dl_senders, ul_senders = await asyncio.gather(
        pool.get_dl_senders(user_client, document.dc_id, dl_worker_count),
        pool.get_ul_senders(upload_client, upload_bot_key, ul_worker_count)
    )

    part_queue = asyncio.Queue()
    for part_idx in range(total_parts):
        part_queue.put_nowait((part_idx, 0))

    # Buffer ကျယ်ထားခြင်းဖြင့် Download နှင့် Upload တစ်ဖက်နှင့်တစ်ဖက် မစောင့်ရဘဲ အမြန်ဆုံးသွားမည်
    chunk_queue = asyncio.Queue(maxsize=ul_worker_count * ul_pipeline * 3)

    remaining_dl = [total_parts]
    uploaded_bytes = 0
    start_time = time.time()
    last_edit_time = [0.0]
    speed_samples = deque([(start_time, 0)])

    stop_event = asyncio.Event()
    first_error = [None]
    ref_lock = asyncio.Lock()
    last_ref_refresh = [0.0]

    def trigger_abort(err: Exception):
        if first_error[0] is None:
            first_error[0] = err
        stop_event.set()

    async def upload_part_smart(ul_sender: MTProtoSender, part_idx: int, chunk_data: bytes):
        net_retries = 0
        while not stop_event.is_set():
            await controller.wait_if_paused("ul", stop_event)
            if stop_event.is_set():
                return 0
            try:
                if is_big:
                    await ul_sender.send(
                        SaveBigFilePartRequest(file_id, part_idx, total_parts, chunk_data)
                    )
                else:
                    await ul_sender.send(
                        SaveFilePartRequest(file_id, part_idx, chunk_data)
                    )
                return len(chunk_data)
            except asyncio.CancelledError:
                raise
            except Exception as e:
                err_str = str(e).upper()
                if "FILE_PARTS_INVALID" in err_str or "FILE_PART_TOO_BIG" in err_str:
                    raise

                wait_sec = extract_wait_seconds(e)
                if wait_sec > 0:
                    if wait_sec > MAX_ACCEPTABLE_WAIT_SEC:
                        raise RuntimeError(
                            f"Telegram Upload Limit ဖြစ်နေပါသည် ({format_eta(wait_sec)} နေမှ ပြန်လည်ကြိုးစားပေးပါ)။"
                        )
                    await controller.register_limit(
                        kind="ul",
                        wait_sec=wait_sec,
                        is_premium=False,
                        notify_bot=notify_bot,
                        chat_id=chat_id,
                        status_msg_id=status_msg_id,
                        step_counter=step_counter,
                        uploaded_bytes=uploaded_bytes,
                        file_size=file_size
                    )
                    continue

                net_retries += 1
                if net_retries >= 12:
                    raise
                await asyncio.sleep(0.5)
        return 0

    async def dl_producer(idx: int, dl_sender: MTProtoSender):
        await asyncio.sleep(idx * 0.025)
        while not stop_event.is_set():
            await controller.wait_if_paused("dl", stop_event)
            if stop_event.is_set():
                break

            try:
                item = await asyncio.wait_for(part_queue.get(), timeout=0.5)
            except asyncio.TimeoutError:
                if remaining_dl[0] <= 0 or stop_event.is_set():
                    break
                continue

            if item is None:
                break

            p_idx, net_retries = item

            await controller.wait_if_paused("dl", stop_event)
            if stop_event.is_set():
                break
            await controller.pace_download()

            try:
                c_data = await download_part_once(dl_sender, location, p_idx, file_size)
                if stop_event.is_set():
                    break
                remaining_dl[0] -= 1
                await chunk_queue.put((p_idx, c_data))
                if remaining_dl[0] <= 0:
                    for _ in range(dl_worker_count):
                        part_queue.put_nowait(None)
                    break
            except asyncio.CancelledError:
                raise
            except Exception as e:
                if stop_event.is_set():
                    break

                # ၁။ File Reference သက်တမ်းကုန်လျှင် အလိုအလျောက် Refresh လုပ်မည်
                if is_file_ref_expired(e) and refresh_ref_cb:
                    async with ref_lock:
                        if time.time() - last_ref_refresh[0] > 5.0:
                            try:
                                new_ref = await refresh_ref_cb()
                                if new_ref:
                                    location.file_reference = new_ref
                                    last_ref_refresh[0] = time.time()
                            except Exception:
                                pass
                    part_queue.put_nowait((p_idx, net_retries))
                    continue

                # ၂။ FLOOD_PREMIUM_WAIT / FloodWait (Retry Count ထဲ မနုတ်ဘဲ Shared Cooldown ဖြင့် စောင့်မည်)
                wait_sec = extract_wait_seconds(e)
                if wait_sec > 0:
                    if wait_sec > MAX_ACCEPTABLE_WAIT_SEC:
                        trigger_abort(RuntimeError(
                            f"Telegram Account ခေတ္တကန့်သတ်ခံထားရပါသည် ({format_eta(wait_sec)} နေမှ ပြန်လည်ကြိုးစားပေးပါ)။"
                        ))
                        break
                    await controller.register_limit(
                        kind="dl",
                        wait_sec=wait_sec,
                        is_premium=is_premium_wait_error(e),
                        notify_bot=notify_bot,
                        chat_id=chat_id,
                        status_msg_id=status_msg_id,
                        step_counter=step_counter,
                        uploaded_bytes=uploaded_bytes,
                        file_size=file_size
                    )
                    part_queue.put_nowait((p_idx, net_retries))
                    continue

                # ၃။ သာမန် Network Error
                if net_retries >= 15:
                    trigger_abort(e)
                    break
                await asyncio.sleep(0.5 + random.uniform(0.1, 0.3))
                if not stop_event.is_set():
                    part_queue.put_nowait((p_idx, net_retries + 1))

    async def ul_consumer(ul_sender: MTProtoSender):
        nonlocal uploaded_bytes
        while not stop_event.is_set():
            first_item = await chunk_queue.get()
            if first_item is None:
                break

            batch_items = [first_item]
            for _ in range(ul_pipeline - 1):
                try:
                    nxt = chunk_queue.get_nowait()
                    if nxt is None:
                        chunk_queue.put_nowait(None)
                        break
                    batch_items.append(nxt)
                except asyncio.QueueEmpty:
                    break

            try:
                sizes = await asyncio.gather(*(
                    upload_part_smart(ul_sender, p_idx, c_data)
                    for p_idx, c_data in batch_items
                ))
            except asyncio.CancelledError:
                raise
            except Exception as e:
                trigger_abort(e)
                break

            uploaded_bytes += sum(sizes)

            now = time.time()
            # Pause ဖြစ်နေချိန် Limit Message ကို မဖုံးမိအောင် စစ်မည်
            if now >= controller.dl_pause_until and now >= controller.ul_pause_until and (now - last_edit_time[0] >= 2.5):
                last_edit_time[0] = now

                # ၈ စက္ကန့် Rolling Speed တွက်ချက်ခြင်း (Pause ပြီး ပြန်စလျှင် Speed/ETA တိကျစေရန်)
                speed_samples.append((now, uploaded_bytes))
                while len(speed_samples) > 2 and (now - speed_samples[0][0] > 8.0):
                    speed_samples.popleft()

                dt = now - speed_samples[0][0]
                db = uploaded_bytes - speed_samples[0][1]
                if dt >= 0.5 and db > 0:
                    speed_bps = db / dt
                else:
                    speed_bps = uploaded_bytes / max(now - start_time, 0.1)

                speed_mb = speed_bps / (1024 * 1024)
                pct = min(99.0, (uploaded_bytes * 100) / file_size)
                curr_mb = uploaded_bytes / (1024 * 1024)
                tot_mb = file_size / (1024 * 1024)
                rem_sec = (file_size - uploaded_bytes) / max(speed_bps, 1)

                bar_line = make_block_bar(pct)
                mode_badge = controller.get_mode_badge()
                asyncio.create_task(send_chat_upload_action(notify_bot, chat_id, is_video, int(pct)))
                try:
                    await notify_bot.edit_message(
                        chat_id,
                        status_msg_id,
                        f"⚙️ **Processing... ({step_counter})**\n"
                        f"`{bar_line}`\n\n"
                        f"🚀 **Engine:** `{mode_badge}`\n"
                        f"📦 **Size:** `{curr_mb:.1f} MB` / `{tot_mb:.1f} MB`\n"
                        f"⚡ **Speed:** `{speed_mb:.1f} MB/s` • ⏳ `{format_eta(rem_sec)}`"
                    )
                except Exception:
                    pass

    producers = [asyncio.create_task(dl_producer(i, s)) for i, s in enumerate(dl_senders)]
    consumers = [asyncio.create_task(ul_consumer(s)) for s in ul_senders]

    async def abort_watcher():
        await stop_event.wait()
        for t in producers + consumers:
            if not t.done():
                t.cancel()

    watcher_task = asyncio.create_task(abort_watcher())

    try:
        await asyncio.gather(*producers, return_exceptions=True)
        if not stop_event.is_set():
            for _ in range(ul_worker_count):
                await chunk_queue.put(None)
        await asyncio.gather(*consumers, return_exceptions=True)
    finally:
        watcher_task.cancel()

    if first_error[0] is not None:
        raise first_error[0]

    if is_big:
        return InputFileBig(id=file_id, parts=total_parts, name=file_name)
    return InputFile(id=file_id, parts=total_parts, name=file_name, md5_checksum="")


# ==========================================
# DB CHANNEL CACHE SAVER
# ==========================================
async def save_cache_record(
    bot_client: TelegramClient,
    main_dump_entity,
    cache_col,
    dump_msg_id: int,
    user_id: int,
    source_link: str,
    peer_key: str,
    msg_id: int,
    file_name: str,
    file_size: int,
    mime_type: str
):
    if not main_dump_entity or not dump_msg_id:
        return
    try:
        real_dump_id = dump_msg_id.id if hasattr(dump_msg_id, 'id') else int(dump_msg_id)
        await bot_client.send_message(
            main_dump_entity,
            f"🗂️ **Backup Log**\n"
            f"👤 **User ID:** `{user_id}`\n"
            f"🔗 **Source:** `{source_link}` (Post `{msg_id}`)\n"
            f"📦 **Size:** `{file_size / (1024 * 1024):.2f} MB`",
            reply_to=real_dump_id
        )
        cache_key = f"{peer_key}:{msg_id}"
        await cache_col.update_one(
            {"cache_key": cache_key},
            {"$set": {
                "cache_key": cache_key,
                "peer_id": peer_key,
                "msg_id": msg_id,
                "dump_msg_id": real_dump_id,
                "file_name": file_name,
                "file_size": file_size,
                "mime_type": mime_type,
                "cached_by": user_id,
                "cached_at": time.time()
            }},
            upsert=True
        )
    except Exception as e:
        print(f"DB Cache Save Error: {e}")


# ==========================================
# SINGLE TASK EXECUTOR (CHECKPOINT + SAFE HANDOFF)
# ==========================================
async def execute_task(
    task: dict,
    boot_ts: float,
    bot_client: TelegramClient,
    main_dump_entity,
    helper_pool: dict,
    sender_pool: PersistentSenderPool,
    users_col,
    cache_col,
    queue_col
) -> str:
    task_id = task["_id"]
    user_id = int(task["user_id"])
    chat_id = int(task["chat_id"])
    status_msg_id = int(task["status_msg_id"])
    peer_str = str(task["peer_id"])
    msg_ids = [int(x) for x in task["msg_ids"]]
    total_posts = int(task.get("total_count") or len(msg_ids))
    already_done_offset = max(0, total_posts - len(msg_ids))

    max_mb = min(int(task.get("max_mb", 2000)), 2000)
    workers = max(4, min(int(task.get("workers", 12)), 16))
    source_link = str(task.get("source_link", ""))
    helper_bot_id = int(task.get("helper_bot_id", 0) or 0)

    # Batch တစ်ခုလုံးအတွက် Adaptive Speed State ကို မျှဝေထိန်းသိမ်းမည်
    controller = AdaptiveSpeedController(workers=workers)

    user_doc = await users_col.find_one({"user_id": user_id})
    if not user_doc or not user_doc.get("session_string"):
        await bot_client.edit_message(chat_id, status_msg_id, "❌ **Session မရှိတော့ပါ။** `/start` နှိပ်ပြီး ပြန်လည် Login ဝင်ပါ။")
        return "done"

    upload_client = bot_client
    upload_bot_key = 0
    use_helper_bridge = False
    helper_dump_entity = None

    if helper_bot_id and helper_bot_id in helper_pool and main_dump_entity:
        h_info = helper_pool[helper_bot_id]
        upload_client = h_info["client"]
        helper_dump_entity = h_info["dump_entity"]
        upload_bot_key = helper_bot_id
        use_helper_bridge = True

    peer = int(peer_str) if peer_str.lstrip("-").isdigit() else peer_str

    user_client = TelegramClient(StringSession(user_doc["session_string"]), API_ID, API_HASH)
    await user_client.connect()

    if not await user_client.is_user_authorized():
        await bot_client.edit_message(chat_id, status_msg_id, "❌ **သင်၏ Session သက်တမ်းကုန်သွားပါပြီ။** `/start` နှိပ်ပြီး ပြန်ဝင်ပါ။")
        await user_client.disconnect()
        return "done"

    max_allowed_bytes = max_mb * 1024 * 1024
    completed_files = 0
    completed_bytes = 0

    async def flush_user_stats():
        nonlocal completed_files, completed_bytes
        if completed_files > 0:
            today = datetime.now(timezone.utc).strftime("%Y-%m-%d")
            await users_col.update_one(
                {"user_id": user_id},
                {
                    "$inc": {
                        "daily_count": completed_files,
                        "daily_bytes": completed_bytes,
                        "total_files": completed_files,
                        "total_bytes": completed_bytes
                    },
                    "$set": {"daily_date": today}
                }
            )
            completed_files = 0
            completed_bytes = 0

    async def trigger_handoff_msg(done_count: int):
        await flush_user_stats()
        try:
            await bot_client.edit_message(
                chat_id,
                status_msg_id,
                f"🔄 **Worker အသစ်သို့ အလိုအလျောက် လွှဲပြောင်းပေးနေပါသည်... ({done_count}/{total_posts})**\n"
                f"ကျန်ရှိသော ပို့စ်များကို ခဏအတွင်း ဆက်လက်ပေးပို့ပါမည်။"
            )
        except Exception:
            pass

    try:
        for idx, msg_id in enumerate(msg_ids, start=already_done_offset + 1):
            elapsed_life = time.time() - boot_ts
            if elapsed_life >= MAX_DAEMON_LIFETIME:
                await trigger_handoff_msg(idx - 1)
                return "handoff"

            step_counter = f"{idx}/{total_posts}"
            msg = await user_client.get_messages(peer, ids=msg_id)

            if not msg:
                await bot_client.send_message(chat_id, f"⚠️ `({step_counter})` ပို့စ်နံပါတ် `{msg_id}` ကို ရှာမတွေ့ပါ။")
                await queue_col.update_one({"_id": task_id}, {"$pull": {"msg_ids": msg_id}, "$set": {"updated_at": time.time()}})
                continue

            # ၁။ စာသားသက်သက်
            if not msg.media:
                if msg.text:
                    sent_msg = await bot_client.send_message(chat_id, msg.text, formatting_entities=msg.entities)
                    if main_dump_entity:
                        d_msg = await bot_client.send_message(main_dump_entity, sent_msg)
                        await save_cache_record(
                            bot_client, main_dump_entity, cache_col, d_msg.id,
                            user_id, source_link, peer_str, msg_id, "text", 0, "text/plain"
                        )
                    completed_files += 1
                await queue_col.update_one({"_id": task_id}, {"$pull": {"msg_ids": msg_id}, "$set": {"updated_at": time.time()}})
                continue

            f_size = getattr(msg.file, "size", 0) or 0
            if f_size > max_allowed_bytes:
                await bot_client.send_message(
                    chat_id,
                    f"⚠️ `({step_counter})` ပို့စ် `{msg_id}` ၏ ဖိုင်ဆိုဒ် (`{f_size / (1024 * 1024):.1f} MB`) သည် သတ်မှတ်ထားသော Limit (`{max_mb} MB`) ထက် ကျော်လွန်နေပါသည်။"
                )
                await queue_col.update_one({"_id": task_id}, {"$pull": {"msg_ids": msg_id}, "$set": {"updated_at": time.time()}})
                continue

            # ဖိုင်ကြီး (> 500 MB) ဖြစ်ပြီး Worker သက်တမ်း ၅ မိနစ်အောက်သာ ကျန်တော့လျှင် မစမီ ကြိုလွှဲမည်
            if f_size > 500 * 1024 * 1024 and (time.time() - boot_ts) >= (MAX_DAEMON_LIFETIME - 300):
                await trigger_handoff_msg(idx - 1)
                return "handoff"

            # ၂။ ပုံအသေး သို့မဟုတ် 2MB အောက် ဖိုင်အသေးများ
            if not msg.document or f_size < 2 * 1024 * 1024:
                await bot_client.edit_message(
                    chat_id,
                    status_msg_id,
                    f"⚙️ **Processing... ({step_counter})**\n"
                    f"`{make_block_bar(85)}`\n\n"
                    f"🚀 **Engine:** `{controller.get_mode_badge()}`"
                )
                ram_file = io.BytesIO()
                await safe_download_media(user_client, msg, file=ram_file)
                ram_file.seek(0)
                f_name = getattr(msg.file, "name", None) or f"file_{msg_id}" + (getattr(msg.file, "ext", "") or ".jpg")
                ram_file.name = f_name

                sent_msg = await safe_send_file(
                    bot_client,
                    chat_id,
                    file=ram_file,
                    caption=msg.text or "",
                    formatting_entities=msg.entities
                )
                if main_dump_entity:
                    d_msg = await bot_client.send_message(main_dump_entity, sent_msg)
                    await save_cache_record(
                        bot_client, main_dump_entity, cache_col, d_msg.id,
                        user_id, source_link, peer_str, msg_id, f_name, f_size, getattr(msg.file, "mime_type", "image/jpeg")
                    )
                completed_files += 1
                completed_bytes += f_size
                await queue_col.update_one({"_id": task_id}, {"$pull": {"msg_ids": msg_id}, "$set": {"updated_at": time.time()}})
                if total_posts > 1:
                    await asyncio.sleep(0.8)
                continue

            # ၃။ 2MB အထက် ဖိုင်ကြီးများ
            doc = msg.document
            file_name = getattr(msg.file, "name", None) or f"video_{msg_id}{getattr(msg.file, 'ext', '') or '.mp4'}"
            size_mb = doc.size / (1024 * 1024)

            attributes = []
            has_filename = False
            is_video = False
            for attr in doc.attributes:
                if isinstance(attr, DocumentAttributeVideo):
                    is_video = True
                    attributes.append(DocumentAttributeVideo(
                        duration=attr.duration,
                        w=attr.w,
                        h=attr.h,
                        supports_streaming=True
                    ))
                elif isinstance(attr, DocumentAttributeFilename):
                    has_filename = True
                    attributes.append(attr)
                else:
                    attributes.append(attr)

            if not has_filename:
                attributes.append(DocumentAttributeFilename(file_name=file_name))

            asyncio.create_task(send_chat_upload_action(bot_client, chat_id, is_video, 5))
            await bot_client.edit_message(
                chat_id,
                status_msg_id,
                f"⚙️ **Processing... ({step_counter})**\n"
                f"`{make_block_bar(0)}`\n\n"
                f"🚀 **Engine:** `{controller.get_mode_badge()}`\n"
                f"📦 **Size:** `0.0 MB` / `{size_mb:.1f} MB`"
            )

            uploaded_thumb = None
            if doc.thumbs:
                try:
                    thumb_buf = io.BytesIO()
                    await safe_download_media(user_client, msg, thumb=-1, file=thumb_buf)
                    thumb_buf.seek(0)
                    thumb_buf.name = "thumb.jpg"
                    uploaded_thumb = await upload_client.upload_file(thumb_buf)
                except Exception:
                    uploaded_thumb = None

            async def refresh_file_ref():
                refreshed = await user_client.get_messages(peer, ids=msg_id)
                if refreshed and refreshed.document:
                    return refreshed.document.file_reference
                return None

            input_file = await stream_document_turbo(
                pool=sender_pool,
                controller=controller,
                user_client=user_client,
                upload_client=upload_client,
                upload_bot_key=upload_bot_key,
                notify_bot=bot_client,
                chat_id=chat_id,
                status_msg_id=status_msg_id,
                document=doc,
                file_name=file_name,
                step_counter=step_counter,
                worker_count=workers,
                is_video=is_video,
                refresh_ref_cb=refresh_file_ref
            )

            await bot_client.edit_message(
                chat_id,
                status_msg_id,
                f"⚙️ **Processing... ({step_counter})**\n"
                f"`{make_block_bar(100)}`\n\n"
                f"🚀 **Engine:** `{controller.get_mode_badge()}`\n"
                f"📦 **Size:** `{size_mb:.1f} MB` / `{size_mb:.1f} MB`\n"
                f"✨ **ပို့စ်ကို ပေးပို့နေပါသည်...**"
            )

            media = InputMediaUploadedDocument(
                file=input_file,
                mime_type=doc.mime_type or "application/octet-stream",
                attributes=attributes,
                thumb=uploaded_thumb,
                force_file=False
            )

            if use_helper_bridge and helper_dump_entity and main_dump_entity:
                helper_dump_msg = await safe_send_file(
                    upload_client,
                    helper_dump_entity,
                    file=media,
                    caption=msg.text or "",
                    formatting_entities=msg.entities
                )
                main_copy = await bot_client.get_messages(main_dump_entity, ids=helper_dump_msg.id)
                await bot_client.send_message(chat_id, main_copy)
                await save_cache_record(
                    bot_client, main_dump_entity, cache_col, helper_dump_msg.id,
                    user_id, source_link, peer_str, msg_id, file_name, doc.size, doc.mime_type or "video/mp4"
                )
            else:
                sent_msg = await safe_send_file(
                    bot_client,
                    chat_id,
                    file=media,
                    caption=msg.text or "",
                    formatting_entities=msg.entities
                )
                if main_dump_entity:
                    d_msg = await bot_client.send_message(main_dump_entity, sent_msg)
                    await save_cache_record(
                        bot_client, main_dump_entity, cache_col, d_msg.id,
                        user_id, source_link, peer_str, msg_id, file_name, doc.size, doc.mime_type or "video/mp4"
                    )

            completed_files += 1
            completed_bytes += doc.size

            await queue_col.update_one(
                {"_id": task_id},
                {"$pull": {"msg_ids": msg_id}, "$set": {"updated_at": time.time()}}
            )

            if total_posts > 1:
                await asyncio.sleep(0.8)

        await flush_user_stats()
        await bot_client.delete_messages(chat_id, status_msg_id)
        return "done"

    except Exception as e:
        await flush_user_stats()
        try:
            await bot_client.edit_message(
                chat_id,
                status_msg_id,
                f"❌ **အမှားဖြစ်ပေါ်နေပါသည်:** `{str(e)}`"
            )
        except Exception:
            pass
        return "done"
    finally:
        await sender_pool.close_dl_pools()
        await user_client.disconnect()


# ==========================================
# ON-DEMAND EPHEMERAL WORKER MAIN LOOP
# ==========================================
async def run_ondemand_worker():
    boot_ts = time.time()
    print(f"🚀 Starting On-Demand Worker: {WORKER_ID} (DB: {DB_NAME})")

    bot_client = TelegramClient(StringSession(), API_ID, API_HASH)
    await bot_client.start(bot_token=BOT_TOKEN)
    main_dump_entity = await resolve_dump_channel(bot_client)

    mongo = AsyncMongoClient(MONGO_URI)
    db = mongo[DB_NAME]
    users_col = db["users"]
    settings_col = db["settings"]
    cache_col = db["file_cache"]
    queue_col = db["task_queue"]
    nodes_col = db["worker_nodes"]

    helper_pool = {}

    async def sync_helper_bots():
        cfg_doc = await settings_col.find_one({"_id": "global_config"})
        if not cfg_doc:
            return
        for h in cfg_doc.get("helper_bots", []):
            hid = int(h["id"])
            if hid not in helper_pool:
                try:
                    h_client = TelegramClient(StringSession(), API_ID, API_HASH)
                    await h_client.start(bot_token=h["token"])
                    h_dump = await resolve_dump_channel(h_client)
                    if h_dump:
                        helper_pool[hid] = {
                            "client": h_client,
                            "dump_entity": h_dump,
                            "username": h["username"]
                        }
                        print(f"✅ Pre-warmed Helper Bot: @{h['username']}")
                except Exception as e:
                    print(f"Helper bot pre-warm warning: {e}")

    await sync_helper_bots()

    sender_pool = PersistentSenderPool()
    current_status = ["idle"]
    active_task_id = [None]
    tasks_done = [0]
    stop_signal = [False]

    async def heartbeat_reporter():
        while not stop_signal[0]:
            now_hb = time.time()
            try:
                await nodes_col.update_one(
                    {"worker_id": WORKER_ID},
                    {"$set": {
                        "worker_id": WORKER_ID,
                        "repo": WORKER_REPO_NAME,
                        "status": current_status[0],
                        "tasks_completed": tasks_done[0],
                        "started_at": boot_ts,
                        "last_heartbeat": now_hb
                    }},
                    upsert=True
                )
                if active_task_id[0] is not None:
                    await queue_col.update_one(
                        {"_id": active_task_id[0]},
                        {"$set": {"updated_at": now_hb}}
                    )
            except Exception:
                pass
            await asyncio.sleep(15)

    hb_task = asyncio.create_task(heartbeat_reporter())
    last_helper_sync = time.time()
    idle_since = None
    poll_interval = 0.5

    try:
        while time.time() - boot_ts < MAX_NEW_TASK_TIME:
            if time.time() - last_helper_sync > 180:
                await sync_helper_bots()
                last_helper_sync = time.time()

            busy_users = []
            async for b_doc in queue_col.find({"status": "processing"}, {"user_id": 1}):
                busy_users.append(b_doc["user_id"])

            now_claim = time.time()
            task = await queue_col.find_one_and_update(
                {
                    "status": "pending",
                    "user_id": {"$nin": busy_users}
                },
                {"$set": {
                    "status": "processing",
                    "worker_id": WORKER_ID,
                    "started_at": now_claim,
                    "updated_at": now_claim
                }},
                sort=[("priority", 1), ("created_at", 1)]
            )

            if not task:
                if idle_since is None:
                    idle_since = time.time()
                elif time.time() - idle_since >= MAX_IDLE_SECONDS:
                    print(f"💤 Idle for {MAX_IDLE_SECONDS}s with no pending tasks. Exiting cleanly.")
                    break
                poll_interval = min(2.5, poll_interval + 0.5)
                await asyncio.sleep(poll_interval)
                continue

            idle_since = None
            poll_interval = 0.5
            current_status[0] = "busy"
            active_task_id[0] = task["_id"]
            await nodes_col.update_one(
                {"worker_id": WORKER_ID},
                {"$set": {"status": "busy", "last_heartbeat": time.time()}}
            )

            try:
                outcome = await execute_task(
                    task=task,
                    boot_ts=boot_ts,
                    bot_client=bot_client,
                    main_dump_entity=main_dump_entity,
                    helper_pool=helper_pool,
                    sender_pool=sender_pool,
                    users_col=users_col,
                    cache_col=cache_col,
                    queue_col=queue_col
                )
                if outcome == "handoff":
                    await queue_col.update_one(
                        {"_id": task["_id"]},
                        {"$set": {"status": "pending", "worker_id": None, "updated_at": time.time()}}
                    )
                    print(f"🔄 Task {task['_id']} handed off cleanly before timeout.")
                    break
                else:
                    await queue_col.delete_one({"_id": task["_id"]})
                    tasks_done[0] += 1
            except Exception as e:
                print(f"Task execution error: {e}")
                await queue_col.update_one(
                    {"_id": task["_id"]},
                    {"$set": {"status": "failed", "error": str(e)}}
                )
            finally:
                active_task_id[0] = None
                current_status[0] = "idle"
                await nodes_col.update_one(
                    {"worker_id": WORKER_ID},
                    {"$set": {"status": "idle", "last_heartbeat": time.time()}}
                )

    finally:
        stop_signal[0] = True
        hb_task.cancel()
        try:
            await nodes_col.delete_one({"worker_id": WORKER_ID})
        except Exception:
            pass
        await sender_pool.close_all()
        for h_info in helper_pool.values():
            try:
                await h_info["client"].disconnect()
            except Exception:
                pass
        await bot_client.disconnect()
        await mongo.close()
        print(f"👋 On-Demand Worker {WORKER_ID} exited cleanly after {tasks_done[0]} tasks.")


if __name__ == "__main__":
    asyncio.run(run_ondemand_worker())
