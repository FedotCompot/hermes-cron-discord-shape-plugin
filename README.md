# cron-discord-shape

A Hermes Agent plugin for Hermes 1.0.4 that gives Discord cron deliveries the
same shape as upstream `NousResearch/hermes-agent` PR
[#171049](https://github.com/NousResearch/hermes-agent/pull/171049), plus the
presentation behaviour we asked for on top of it.

## Shape

- A cron brief is posted **flat in the Discord channel** using Discord's
  `in_channel` continuable surface (`platforms.discord.extra.cron_continuable_surface:
  in_channel`).
- A **reply thread is opened on the delivered brief message** (`Hermes — <job>`)
  for continuation. The brief stays in the channel; the thread is the
  continuation surface.
- The flat channel session and the companion thread session start **hidden**
  (`hidden=1`) while they contain only cron deliveries. The first human Discord
  reply in either session unhides it. The canonical Bot Chat is never unhidden
  and an existing conversation is never re-hidden.

## Why a plugin

The running instance uses Hermes 1.0.4, where `/opt/hermes` is read-only. The
plugin applies the upstream PR's behaviour as monkeypatches at gateway start.
It is installed at `$HERMES_HOME/plugins/cron-discord-shape` and enabled in
`config.yaml` (`plugins.enabled`). Once a Hermes release carries PR #171049,
the upstream PR code supersedes this compatibility layer.

## Files

- `__init__.py` — the plugin
- `plugin.yaml` — manifest (version 1.3.1)

## Tests run

- `python3 -m py_compile __init__.py`
- Plugin test scripts exercising the capability probe, config-driven surface,
  thread-target guard, anchored thread creation, hidden-until-reply SQL and
  unhide-on-reply hook (synthetic temp databases only).
- Upstream test suite for the PR:
  `test_discord_cron_continuable_surface.py` (10/10) and related
  Discord/Slack/relay cron tests.
- Live check on the Hermes 1.0.4 instance: cron briefs post in the channel,
  a reply thread appears under each brief, delivery-only chats stay hidden, and
  a reply in the thread makes that chat visible.
