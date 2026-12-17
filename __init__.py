"""Cron → Discord shape on Hermes 1.0.4: flat brief, anchored reply thread, hidden until reply.

/opt/hermes is root-owned, so instead of a source edit the behaviour is applied as monkeypatches
when the plugin loads (gateway start). It mirrors upstream NousResearch/hermes-agent PR #171049
at head e38b197d:

1. Capability probe (D6). The native ``_inchannel_surface_supported`` runs first and its True
   wins (RelayAdapter's per-platform check and the class attribute stay authoritative). Only when
   it says False for Discord: an explicit ``supports_inchannel_continuable = False`` stays False,
   and an alias-loaded ``DiscordAdapter`` (the 1.0.4 gateway can import the adapter under a second
   module path, so the class attribute set here may be missing on it) gets True.
   ``DiscordAdapter.supports_inchannel_continuable = True`` and ``create_message_thread`` are set
   on both importable module paths. The surface itself comes from the native config key
   ``platforms.discord.extra.cron_continuable_surface: in_channel`` — nothing is forced.
2. Thread-target guard (upstream 94c4fce7): a target whose thread_id == chat_id (a Discord
   thread) stays on the thread surface under in_channel; ``_prepare_target_delivery`` is wrapped
   so ``_resolve_cron_surface_mode`` answers "thread" for that call.
3. Anchored reply thread: after a confirmed, continuable in_channel Discord delivery (no
   opened handoff thread, delivered message id known) a thread named ``Hermes — <job>`` opens on
   the delivered brief. Discord gives it the message's id, so the native companion-thread seed is
   the session a reply in it continues.
4. Hidden until reply: ``_seed_cron_session`` is wrapped to hide a Discord session row the seed
   CREATED (flat in_channel, companion thread, default-surface handoff thread) — never a
   pre-existing one — through ``SessionStore.set_session_hidden``. A human Discord reply unhides
   it through ``SessionStore.unhide_session_for_reply`` (never the canonical Bot Chat); both
   methods are added to the 1.0.4 SessionStore exactly as upstream defines them.
5. Native no-op: a Hermes release that already contains PR #171049 (``_open_anchored_cron_thread``
   in ``cron.scheduler_delivery``) is left untouched.
"""
from __future__ import annotations

import asyncio
import contextvars
import importlib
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
_ORIGINAL_SEED_SESSION = None
_ORIGINAL_HMWA_RESOLVE = None

_ADAPTER_MODULES = ("plugins.platforms.discord.adapter", "hermes_plugins.platforms__discord.adapter")


# --- D6 probe + thread-target guard -----------------------------------------------------------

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
    """Native probe first; for Discord only, an alias-loaded DiscordAdapter (class attribute not
    set on that copy) falls back to True unless it explicitly opts out."""
    if _ORIGINAL_SUPPORTED(runtime_adapter, platform_name):
        return True
    try:
        if str(platform_name or "").lower() != "discord":
            return False
        # Only an explicitly-set False opts a Discord adapter out. BasePlatformAdapter's
        # inherited default is also False and must not mask an alias-loaded DiscordAdapter.
        instance_vars = getattr(runtime_adapter, "__dict__", {})
        if "supports_inchannel_continuable" in instance_vars and instance_vars["supports_inchannel_continuable"] is False:
            return False
        cls = type(runtime_adapter)
        owner = next((c for c in cls.__mro__ if "supports_inchannel_continuable" in getattr(c, "__dict__", {})), None)
        if owner is not None and owner.__name__ != "BasePlatformAdapter" \
                and getattr(owner, "supports_inchannel_continuable", None) is False:
            return False
        return cls.__name__ == "DiscordAdapter"
    except Exception:  # noqa: BLE001
        return False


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
    """Open a thread anchored on an already-sent message; its id or None. Never raises.
    Logging as upstream ``DiscordAdapter.create_message_thread``: resolve failures debug,
    create failures warning."""
    client = _discord_client(adapter)
    if client is None:
        logger.debug("[cron-discord-shape] no discord client on %s", type(adapter).__name__)
        return None
    try:
        parent_id = int(chat_id)
        anchor_id = int(message_id)
    except (TypeError, ValueError):
        return None
    try:
        channel = client.get_channel(parent_id)
        if channel is None:
            channel = await client.fetch_channel(parent_id)
        message = await channel.fetch_message(anchor_id)
    except Exception as exc:  # noqa: BLE001
        logger.debug("[cron-discord-shape] cannot resolve message %s in %s: %s", message_id, chat_id, exc)
        return None
    try:
        thread = await message.create_thread(
            name=(name or "handoff").strip()[:80] or "handoff",
            auto_archive_duration=1440,
            reason="Hermes cron report",
        )
        return str(thread.id)
    except Exception as exc:  # noqa: BLE001
        logger.warning("[cron-discord-shape] create thread on message %s in %s failed: %s",
                       message_id, chat_id, exc)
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


def _open_anchored_thread(t, delivered_message_id):
    """Upstream ``_open_anchored_cron_thread``: the new thread id or None; never raises."""
    adapter = getattr(t, "runtime_adapter", None)
    loop = getattr(t, "loop", None)
    job = getattr(t, "job", None) or {}
    if adapter is None or loop is None:
        return None
    try:
        try:
            running = asyncio.get_running_loop()
        except RuntimeError:
            running = None
        if running is loop:  # waiting here would deadlock the loop
            logger.debug("[cron-discord-shape] seeding on the adapter loop; anchored thread skipped")
            return None
        try:
            import cron.scheduler_delivery as sd
        except Exception:  # noqa: BLE001
            sd = None
        from agent.async_utils import safe_schedule_threadsafe

        future = safe_schedule_threadsafe(
            _create_message_thread(adapter, str(t.chat_id), str(delivered_message_id), _thread_name(sd, job)),
            loop)
        if future is None:
            return None
        thread_id = future.result(timeout=30)
        return str(thread_id) if thread_id else None
    except Exception as exc:  # noqa: BLE001
        logger.debug("Job '%s': create_message_thread failed on %s for message %s: %s",
                     job.get("id", "?"), getattr(adapter, "name", "?"), delivered_message_id, exc)
        return None


def _ensure_adapter_primitives(adapter) -> None:
    """Install the PR's class attributes on an alias-loaded DiscordAdapter at first use."""
    cls = type(adapter)
    if cls.__name__ != "DiscordAdapter":
        return
    try:
        if not callable(getattr(adapter, "create_message_thread", None)):
            cls.create_message_thread = _adapter_create_message_thread
        if getattr(cls, "supports_inchannel_continuable", None) is not True:
            cls.supports_inchannel_continuable = True
    except Exception:  # noqa: BLE001
        pass


def _seed_live_delivery_sessions(t, delivered_message_id):
    result = _ORIGINAL_SEED(t, delivered_message_id)
    try:
        adapter = getattr(t, "runtime_adapter", None)
        if adapter is not None:
            _ensure_adapter_primitives(adapter)
        if (getattr(t, "platform_name", "") == "discord"
                and getattr(t, "in_channel_surface", False)
                and getattr(t, "inchannel_continuable", False)
                and not getattr(t, "opened_thread_id", None)
                and delivered_message_id
                and callable(getattr(adapter, "create_message_thread", None))):
            thread_id = _open_anchored_thread(t, delivered_message_id)
            if thread_id:
                job = getattr(t, "job", None) or {}
                logger.info("Job '%s': opened anchored reply thread %s on message %s (%s:%s)",
                            job.get("id", "?"), thread_id, delivered_message_id,
                            t.platform_name, t.chat_id)
    except Exception as exc:  # noqa: BLE001
        logger.debug("[cron-discord-shape] anchored thread step failed: %s", exc)
    return result


_seed_live_delivery_sessions._cron_discord_shape = True


# --- hidden until a human reply ----------------------------------------------------------------

def _seed_key_probe(adapter, platform_name, chat_id, thread_id, chat_type, user_id, user_name,
                    chat_name, scope_id, discord_keys_on_thread):
    """``(session_store, key, existed)`` for the row native ``_seed_cron_session`` will create,
    or None when it will not touch a store. Same SessionSource the native function builds."""
    from gateway.config import Platform
    from gateway.session import SessionSource

    session_store = getattr(adapter, "_session_store", None)
    if session_store is None:
        return None
    try:
        platform_enum = Platform(platform_name.lower())
    except (ValueError, KeyError):
        return None
    seed_chat_id = (
        str(thread_id)
        if discord_keys_on_thread and platform_enum == Platform.DISCORD
        else str(chat_id)
    )
    dest_source = SessionSource(
        platform=platform_enum, chat_id=seed_chat_id, chat_name=chat_name,
        chat_type=chat_type,
        user_id=user_id, user_name=user_name, thread_id=thread_id,
        scope_id=str(scope_id) if scope_id else None)
    key = session_store._generate_session_key(dest_source)
    existed = True
    try:
        lookup = getattr(session_store, "lookup_by_session_key", None)
        existed = bool(lookup(key)) if callable(lookup) else True
    except Exception as exc:  # noqa: BLE001
        logger.debug("[cron-discord-shape] cannot probe seed key %s: %s", key, exc)
    return session_store, key, existed


def _hide_created_seed(job, session_store, key) -> None:
    """Hide the row now under *key*; never raises."""
    try:
        lookup = getattr(session_store, "lookup_by_session_key", None)
        entry = lookup(key) if callable(lookup) else None
        session_id = getattr(entry, "session_id", None)
        if not session_id:
            peek = getattr(session_store, "peek_session_id", None)
            session_id = peek(key) if callable(peek) else None
        set_hidden = getattr(session_store, "set_session_hidden", None)
        if not session_id or not callable(set_hidden):
            return
        set_hidden(getattr(entry, "session_key", None) or key, session_id, True)
    except Exception as exc:  # noqa: BLE001
        job_id = job.get("id", "?") if isinstance(job, dict) else "?"
        logger.warning("Job '%s': hiding seeded session %s failed: %s", job_id, key, exc)


def _seed_cron_session(job, adapter, platform_name, chat_id, text, *, thread_id, chat_type, user_id,
                       user_name=None, chat_name, scope_id, discord_keys_on_thread=False, **extra):
    """Native seed, plus upstream ``hide_until_reply`` for Discord: a row this seed created is
    hidden; a pre-existing (live) conversation is never re-hidden."""
    probe = None
    try:
        if str(platform_name or "").lower() == "discord":
            probe = _seed_key_probe(adapter, platform_name, chat_id, thread_id, chat_type, user_id,
                                    user_name, chat_name, scope_id, discord_keys_on_thread)
    except Exception as exc:  # noqa: BLE001
        logger.debug("[cron-discord-shape] seed key probe failed: %s", exc)
        probe = None
    try:
        return _ORIGINAL_SEED_SESSION(
            job, adapter, platform_name, chat_id, text, thread_id=thread_id, chat_type=chat_type,
            user_id=user_id, user_name=user_name, chat_name=chat_name, scope_id=scope_id,
            discord_keys_on_thread=discord_keys_on_thread, **extra)
    finally:
        # Upstream hides right after get_or_create_session, before the mirror: a row exists iff
        # the create step ran, whatever the mirror then does.
        if probe is not None and not probe[2]:
            _hide_created_seed(job, probe[0], probe[1])


_seed_cron_session._cron_discord_shape = True


# Upstream gateway/session.py SessionStore methods (PR #171049), added when absent.

def _store_set_session_hidden(self, session_key: str, session_id: str, hidden: bool) -> bool:
    """Set ``hidden`` on *session_id* in the store owning *session_key*; False if unavailable."""
    persistence = self._persistence_for_key(session_key)
    if persistence is None:
        return False
    try:
        return bool(persistence.sessions.set_hidden(session_id, hidden))
    except Exception as exc:  # noqa: BLE001
        logging.getLogger("gateway.session").warning(
            "gateway.session: set_hidden(%s, %s) failed: %s", session_id, hidden, exc)
        return False


def _store_unhide_session_for_reply(self, session_key: str, session_id: str) -> bool:
    """A human reply un-hides a session seeded hidden (cron brief); never the canonical Bot Chat."""
    persistence = self._persistence_for_key(session_key)
    if persistence is None:
        return False
    from persistence.conversation.sessions import CANONICAL_BOT_CHAT_TITLE
    try:
        row = persistence.sessions.get(session_id)
        if row is None or not getattr(row, "hidden", False) \
                or getattr(row, "title", None) == CANONICAL_BOT_CHAT_TITLE:
            return False
        return bool(persistence.sessions.set_hidden(session_id, False))
    except Exception as exc:  # noqa: BLE001
        logging.getLogger("gateway.session").warning(
            "gateway.session: unhide for reply on %s failed: %s", session_id, exc)
        return False


_store_set_session_hidden.__name__ = "set_session_hidden"
_store_unhide_session_for_reply.__name__ = "unhide_session_for_reply"
_store_set_session_hidden._cron_discord_shape = True
_store_unhide_session_for_reply._cron_discord_shape = True


async def _hmwa_resolve_session(self, event, source):
    res = await _ORIGINAL_HMWA_RESOLVE(self, event, source)
    if res is None:
        return res
    try:
        from gateway.config import Platform

        res_source, session_entry, session_key = res[0], res[1], res[2]
        if not getattr(event, "internal", False) and getattr(res_source, "platform", None) == Platform.DISCORD:
            try:
                await self.async_session_store.unhide_session_for_reply(session_key, session_entry.session_id)
            except Exception:  # noqa: BLE001
                logger.debug("Failed to unhide session %s on reply", session_key, exc_info=True)
    except Exception:  # noqa: BLE001
        logger.debug("[cron-discord-shape] unhide on reply skipped", exc_info=True)
    return res


_hmwa_resolve_session._cron_discord_shape = True


# --- install -----------------------------------------------------------------------------------

def _unwrap(fn):
    """The native function behind a (possibly earlier-installed) wrapper."""
    while getattr(fn, "_cron_discord_shape", False) and getattr(fn, "__wrapped__", None):
        fn = fn.__wrapped__
    return fn


def _wrap(owner, name, wrapper, slot):
    """Install *wrapper* as ``owner.name``; capture the native into module global *slot*."""
    current = owner.__dict__.get(name) if isinstance(owner, type) else getattr(owner, name, None)
    if current is None or current is wrapper:
        return
    native = _unwrap(current)
    globals()[slot] = native
    wrapper.__wrapped__ = native
    setattr(owner, name, wrapper)


def _install() -> None:
    try:
        import cron.scheduler_delivery as sd
    except Exception:  # noqa: BLE001
        logger.warning("[cron-discord-shape] cron.scheduler_delivery not importable", exc_info=True)
        return

    # 5. A Hermes release carrying PR #171049 does all of this natively.
    native_anchor = getattr(sd, "_open_anchored_cron_thread", None)
    if callable(native_anchor) and not getattr(native_anchor, "_cron_discord_shape", False):
        logger.info("[cron-discord-shape] Hermes already ships PR #171049 "
                    "(_open_anchored_cron_thread); plugin inactive")
        return

    # 1. Capability flag + anchored-thread primitive on every importable DiscordAdapter.
    for modname in _ADAPTER_MODULES:
        try:
            DiscordAdapter = importlib.import_module(modname).DiscordAdapter
            DiscordAdapter.supports_inchannel_continuable = True
            if not callable(getattr(DiscordAdapter, "create_message_thread", None)):
                DiscordAdapter.create_message_thread = _adapter_create_message_thread
        except Exception:  # noqa: BLE001
            logger.debug("[cron-discord-shape] %s adapter not importable", modname, exc_info=True)

    # 4. SessionStore hide/unhide (upstream methods) + unhide on a human reply.
    try:
        from gateway.session import SessionStore

        for attr, fn in (("set_session_hidden", _store_set_session_hidden),
                         ("unhide_session_for_reply", _store_unhide_session_for_reply)):
            if not callable(getattr(SessionStore, attr, None)):
                setattr(SessionStore, attr, fn)
    except Exception:  # noqa: BLE001
        logger.warning("[cron-discord-shape] SessionStore hide/unhide not installed", exc_info=True)
    try:
        from gateway.run_turn_prepare import GatewayTurnPrepareMixin

        _wrap(GatewayTurnPrepareMixin, "_hmwa_resolve_session", _hmwa_resolve_session, "_ORIGINAL_HMWA_RESOLVE")
    except Exception:  # noqa: BLE001
        logger.warning("[cron-discord-shape] unhide-on-reply hook not installed", exc_info=True)

    # 1-4 in the scheduler.
    _wrap(sd, "_resolve_cron_surface_mode", _resolve_cron_surface_mode, "_ORIGINAL_RESOLVE")
    _wrap(sd, "_prepare_target_delivery", _prepare_target_delivery, "_ORIGINAL_PREPARE")
    _wrap(sd, "_inchannel_surface_supported", _inchannel_surface_supported, "_ORIGINAL_SUPPORTED")
    _wrap(sd, "_seed_cron_session", _seed_cron_session, "_ORIGINAL_SEED_SESSION")
    _wrap(sd, "_seed_live_delivery_sessions", _seed_live_delivery_sessions, "_ORIGINAL_SEED")

    logger.info("[cron-discord-shape] installed (mirrors PR #171049 @ e38b197d)")


def register(ctx) -> None:
    try:
        _install()
    except Exception:  # noqa: BLE001
        logger.warning("[cron-discord-shape] install failed", exc_info=True)
