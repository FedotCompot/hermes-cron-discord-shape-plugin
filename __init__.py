"""Cron → Discord shape on Hermes 1.0.4: flat brief, anchored reply thread, hidden until reply.

/opt/hermes is root-owned, so instead of a source edit the behaviour is applied as monkeypatches
when the plugin loads (gateway start).

Pieces mirroring upstream NousResearch/hermes-agent PR #171049 (head 94c4fce7):
1. DiscordAdapter.supports_inchannel_continuable = True, so the native D6 probe
   (_inchannel_surface_supported) accepts Discord.
2. The surface is chosen by the native config key
   ``platforms.discord.extra.cron_continuable_surface: in_channel`` through the
   unchanged native _resolve_cron_surface_mode — nothing is forced.
3. Upstream commit 3f7eb898 keeps a thread target on the thread surface under
   in_channel (``... == "in_channel" and str(thread_id) != str(chat_id)``). The 1.0.4
   scheduler lacks that line, so _prepare_target_delivery is wrapped: when
   str(thread_id) == str(chat_id) a context variable makes _resolve_cron_surface_mode
   return "thread" for the duration of that call.

Local shaping on top:
4. After a confirmed in_channel Discord delivery, _seed_live_delivery_sessions is wrapped to
   open a reply thread anchored on the delivered brief message (its id is the message id, so
   the native companion-thread seed is the session a reply in it continues).
5. The seeded flat channel session and the companion thread session are marked hidden=1 while
   they hold nothing but the cron brief.
6. _hmwa_resolve_session is wrapped so a human (non-internal) Discord message resolving to a
   hidden session unhides it.
"""
from __future__ import annotations

import asyncio
import contextvars
import logging

logger = logging.getLogger(__name__)

# Set while _prepare_target_delivery runs for a target whose thread_id == chat_id.
_FORCE_THREAD: contextvars.ContextVar[bool] = contextvars.ContextVar(
    "cron_discord_shape_force_thread", default=False)

# Native functions, captured at install time (module-level so tests can swap them).
_ORIGINAL_PREPARE = None
_ORIGINAL_RESOLVE = None
_ORIGINAL_SUPPORTED = None
_ORIGINAL_SEED = None
_ORIGINAL_HMWA_RESOLVE = None

# Bot Mode's canonical hidden chat keeps its hidden flag.
_BOT_CHAT_TITLE = "Bot Chat"

_HIDE_SQL = (
    "update sessions set hidden=1 "
    "where source='discord' and hidden=0 and ("
    "(thread_id is null and chat_id=? and chat_type in ('group','dm')) "
    "or (thread_id=? and chat_id=?)"
    ") and not exists ("
    "select 1 from messages m where m.session_id=sessions.id and ("
    "m.role='assistant' or "
    "(m.role='user' and coalesce(m.content,'') not like '[Cron delivery:%')))"
)


# --- PR #171049 pieces -------------------------------------------------------------------------

def _resolve_cron_surface_mode(pconfig, logical_platform_name):
    if _FORCE_THREAD.get():
        return "thread"
    return _ORIGINAL_RESOLVE(pconfig, logical_platform_name)


_resolve_cron_surface_mode._cron_discord_shape = True


def _prepare_target_delivery(job, target, **kwargs):
    token = None
    try:
        if str(target.get("thread_id")) == str(target.get("chat_id")):
            token = _FORCE_THREAD.set(True)
    except Exception:  # noqa: BLE001
        token = None
    try:
        return _ORIGINAL_PREPARE(job, target, **kwargs)
    finally:
        if token is not None:
            _FORCE_THREAD.reset(token)


_prepare_target_delivery._cron_discord_shape = True


def _inchannel_surface_supported(runtime_adapter, platform_name):
    """PR-equivalent capability bit: the native probe reads the adapter class attribute, but on
    1.0.4 the gateway can load DiscordAdapter under a second module path, so answer Discord
    directly the way the PR's native class attribute does."""
    if str(platform_name or "").lower() == "discord":
        return True
    return _ORIGINAL_SUPPORTED(runtime_adapter, platform_name)


_inchannel_surface_supported._cron_discord_shape = True


# --- anchored reply thread ---------------------------------------------------------------------

def _discord_client(adapter):
    """The discord.py client behind a native adapter or a transport wrapper."""
    client = getattr(adapter, "_client", None)
    if client is not None:
        return client
    for ref_name in ("_transport_adapter_ref", "_adapter_ref"):
        ref = getattr(adapter, ref_name, None)
        try:
            inner = ref() if callable(ref) else None
        except Exception:  # noqa: BLE001
            inner = None
        client = getattr(inner, "_client", None) if inner is not None else None
        if client is not None:
            return client
    return None


async def _create_message_thread(adapter, chat_id, message_id, name):
    """Open a thread anchored on an already-sent message; its id or None. Never raises."""
    try:
        client = _discord_client(adapter)
        if client is None:
            logger.warning("[cron-discord-shape] no discord client on %s", type(adapter).__name__)
            return None
        channel = client.get_channel(int(chat_id))
        if channel is None:
            channel = await client.fetch_channel(int(chat_id))
        message = await channel.fetch_message(int(message_id))
        thread = await message.create_thread(
            name=(name or "handoff").strip()[:80] or "handoff",
            auto_archive_duration=1440,
            reason="Hermes cron report",
        )
        return str(thread.id)
    except Exception as exc:  # noqa: BLE001
        logger.warning("[cron-discord-shape] anchored thread on %s failed: %s", message_id, exc)
        return None


async def _adapter_create_message_thread(self, chat_id, message_id, name):
    return await _create_message_thread(self, chat_id, message_id, name)


_adapter_create_message_thread._cron_discord_shape = True


def _thread_name(sd, job) -> str:
    try:
        display = getattr(sd, "_cron_display_name", None) if sd is not None else None
        if callable(display):
            return f"Hermes — {display(job)}"
    except Exception:  # noqa: BLE001
        pass
    return f"Hermes — {job.get('name') or job.get('id', 'cron')}"


def _open_anchored_thread(t, delivered_message_id) -> None:
    adapter = getattr(t, "runtime_adapter", None)
    loop = getattr(t, "loop", None)
    if adapter is None or loop is None:
        return
    try:
        try:
            running = asyncio.get_running_loop()
        except RuntimeError:
            running = None
        if running is loop:  # waiting here would deadlock the loop
            logger.warning("[cron-discord-shape] seeding on the adapter loop; anchored thread skipped")
            return
        try:
            import cron.scheduler_delivery as sd
        except Exception:  # noqa: BLE001
            sd = None
        from agent.async_utils import safe_schedule_threadsafe

        job = getattr(t, "job", None) or {}
        name = _thread_name(sd, job)
        future = safe_schedule_threadsafe(
            _create_message_thread(adapter, str(t.chat_id), str(delivered_message_id), name), loop,
            logger=logger, log_message="[cron-discord-shape] anchored thread not scheduled")
        if future is None:
            return
        thread_id = future.result(timeout=30)
        if thread_id:
            logger.info("[cron-discord-shape] opened reply thread %s on cron brief %s in %s (job %s)",
                        thread_id, delivered_message_id, t.chat_id, job.get("id", "?"))
    except Exception as exc:  # noqa: BLE001
        logger.warning("[cron-discord-shape] anchored thread on %s failed: %s", delivered_message_id, exc)


# --- hidden until a human reply ----------------------------------------------------------------

def _state_db_path():
    from pathlib import Path

    from hermes_constants import get_hermes_home

    return Path(get_hermes_home()) / "state.db"


def _hide_seeded_sessions(chat_id, message_id, db_path=None) -> int:
    """Hide the fresh (brief-only) flat channel and companion thread sessions. Never raises."""
    import sqlite3

    try:
        path = db_path if db_path is not None else _state_db_path()
        db = sqlite3.connect(str(path), timeout=10)
        try:
            cur = db.execute(_HIDE_SQL, (str(chat_id), str(message_id), str(message_id)))
            db.commit()
            count = cur.rowcount or 0
        finally:
            db.close()
        if count > 0:
            logger.info("[cron-discord-shape] hid %d seeded cron session(s) for %s / thread %s",
                        count, chat_id, message_id)
        return max(count, 0)
    except Exception as exc:  # noqa: BLE001
        logger.warning("[cron-discord-shape] hiding seeded sessions for %s failed: %s", chat_id, exc)
        return 0


def _seed_live_delivery_sessions(t, delivered_message_id):
    result = _ORIGINAL_SEED(t, delivered_message_id)
    try:
        if (getattr(t, "platform_name", "") == "discord"
                and getattr(t, "in_channel_surface", False)
                and delivered_message_id):
            _open_anchored_thread(t, delivered_message_id)
            _hide_seeded_sessions(str(t.chat_id), str(delivered_message_id))
    except Exception as exc:  # noqa: BLE001
        logger.warning("[cron-discord-shape] post-seed shaping failed: %s", exc)
    return result


_seed_live_delivery_sessions._cron_discord_shape = True


async def _hmwa_resolve_session(self, event, source):
    res = await _ORIGINAL_HMWA_RESOLVE(self, event, source)
    if res is None:
        return res
    try:
        from gateway.config import Platform

        if not getattr(event, "internal", False) and getattr(source, "platform", None) == Platform.DISCORD:
            entry = res[1]
            persistence = getattr(self, "persistence", None)
            if persistence is not None:
                row = await asyncio.to_thread(persistence.sessions.get, entry.session_id)
                if row and getattr(row, "hidden", False) and getattr(row, "title", None) != _BOT_CHAT_TITLE:
                    await asyncio.to_thread(persistence.sessions.set_hidden, entry.session_id, False)
                    logger.info("[cron-discord-shape] unhid session %s after reply", entry.session_id)
    except Exception as exc:  # noqa: BLE001
        logger.warning("[cron-discord-shape] unhide on reply failed: %s", exc)
    return res


_hmwa_resolve_session._cron_discord_shape = True


# --- install -----------------------------------------------------------------------------------

def _unwrap(fn):
    """The native function behind a (possibly earlier-installed) wrapper."""
    while getattr(fn, "_cron_discord_shape", False) and getattr(fn, "__wrapped__", None):
        fn = fn.__wrapped__
    return fn


def _install() -> None:
    global _ORIGINAL_PREPARE, _ORIGINAL_RESOLVE, _ORIGINAL_SUPPORTED, _ORIGINAL_SEED, _ORIGINAL_HMWA_RESOLVE

    # 1. Capability flag (upstream: class attribute on DiscordAdapter) + anchored-thread primitive.
    for modname in ("plugins.platforms.discord.adapter", "hermes_plugins.platforms__discord.adapter"):
        try:
            import importlib

            DiscordAdapter = importlib.import_module(modname).DiscordAdapter
            DiscordAdapter.supports_inchannel_continuable = True
            if not callable(getattr(DiscordAdapter, "create_message_thread", None)):
                DiscordAdapter.create_message_thread = _adapter_create_message_thread
        except Exception:  # noqa: BLE001
            logger.debug("[cron-discord-shape] %s adapter not importable", modname, exc_info=True)

    # 6. Unhide on a human reply.
    try:
        from gateway.run_turn_prepare import GatewayTurnPrepareMixin

        current = GatewayTurnPrepareMixin.__dict__.get("_hmwa_resolve_session")
        if current is not None and current is not _hmwa_resolve_session:
            _ORIGINAL_HMWA_RESOLVE = _unwrap(current)
            _hmwa_resolve_session.__wrapped__ = _ORIGINAL_HMWA_RESOLVE
            GatewayTurnPrepareMixin._hmwa_resolve_session = _hmwa_resolve_session
    except Exception:  # noqa: BLE001
        logger.warning("[cron-discord-shape] unhide-on-reply hook not installed", exc_info=True)

    # 2 + 3 + 4 + 5. Surface mode stays native; thread targets stay on the thread surface;
    # in_channel deliveries get an anchored reply thread and hidden seeds.
    try:
        import cron.scheduler_delivery as sd
    except Exception:  # noqa: BLE001
        logger.warning("[cron-discord-shape] cron.scheduler_delivery not importable", exc_info=True)
        return

    current_resolve = sd._resolve_cron_surface_mode
    if current_resolve is not _resolve_cron_surface_mode:
        _ORIGINAL_RESOLVE = _unwrap(current_resolve)
        _resolve_cron_surface_mode.__wrapped__ = _ORIGINAL_RESOLVE
        sd._resolve_cron_surface_mode = _resolve_cron_surface_mode

    current_prepare = sd._prepare_target_delivery
    if current_prepare is not _prepare_target_delivery:
        _ORIGINAL_PREPARE = _unwrap(current_prepare)
        _prepare_target_delivery.__wrapped__ = _ORIGINAL_PREPARE
        sd._prepare_target_delivery = _prepare_target_delivery

    current_supported = sd._inchannel_surface_supported
    if current_supported is not _inchannel_surface_supported:
        _ORIGINAL_SUPPORTED = _unwrap(current_supported)
        _inchannel_surface_supported.__wrapped__ = _ORIGINAL_SUPPORTED
        sd._inchannel_surface_supported = _inchannel_surface_supported

    current_seed = getattr(sd, "_seed_live_delivery_sessions", None)
    if current_seed is not None and current_seed is not _seed_live_delivery_sessions:
        _ORIGINAL_SEED = _unwrap(current_seed)
        _seed_live_delivery_sessions.__wrapped__ = _ORIGINAL_SEED
        sd._seed_live_delivery_sessions = _seed_live_delivery_sessions

    logger.info("[cron-discord-shape] installed (PR #171049 + anchored reply thread + hidden until reply)")


def register(ctx) -> None:
    try:
        _install()
    except Exception:  # noqa: BLE001
        logger.warning("[cron-discord-shape] install failed", exc_info=True)
