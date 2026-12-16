"""Resume interrupted chats after a gateway restart, unpause chats a hard kill left paused, and retry
cron runs a restart interrupted.

Why a plugin and not a source edit: /opt/hermes is root-owned inside the image, so the
vendored install cannot be patched in place; everything here is a monkeypatch applied
when the plugin loads, and it lives under /opt/data, so it survives image rebuilds.

The defect (Hermes 1.0.4):
``GatewayRunner._schedule_resume_pending_sessions`` (gateway/run_startup.py) SKIPS any
session for which a canonical admission exists, so the canonical FIFO can own the
restart decision::

    if any(holds_admission(authority, entry.session_id) for authority in all_authorities(self)):
        continue

``holds_admission`` (gateway/session_authorities.py) calls ``admissions.has_pending``
WITHOUT a ``statuses`` argument, which by contract means "any row, any status"
(persistence/sqlite/authority/_admission_owner.py). Every chat session that ever
received one message therefore has a historic, terminal admission row, the skip fires
every time, and startup auto-resume never schedules a turn -- the log holds no
"Scheduled auto-resume ..." line at all, while each interrupted chat is left with
"Gateway shutting down: this turn was interrupted and will not be run again. Send your
message again once Hermes is back."

The fix: pass the pending statuses only, which is what the caller's docstring means
("Canonical admissions own restart decisions" -- i.e. work still queued, started or of
unknown outcome). ``holds_admission`` has exactly one call site, so the patch is
surgical. With it, a SIGTERM-interrupted turn is resumed on the next boot with the
gateway's own recovery note (gateway/run.py: build_resume_recovery_note), within the bounds below.

The probe lines make every boot auditable: which sessions were candidates, and how many
resume turns the scheduler started.

A hard kill (OOMKilled, exit 137) is the other half: no shutdown runs, so a turn in flight never
gets its terminal commit. The next owner's boot recovery (``admissions.recover``) fences that
started admission ``unknown``; native startup recovery
(``SessionAuthority.recover_native_sessions``, gateway/session_authority.py) then reports the chat
``unknown_execution`` and leaves its FIFO paused, and the next message the user sends gets
``pause_notice`` (gateway/session_ingress.py): "This conversation is paused ... Send /discard to drop
the lost turn and continue". Hermes pauses there on purpose, because only the sender knows whether
the lost turn should run again; for this instance the operator chose /discard's answer up front.

So right after native startup recovery returns, every session it reported ``unknown_execution`` has
its lost turns resolved the way ``/discard`` resolves them (gateway/slash_commands_session.py:
``discard_lost_turns``): ``authority.resolve_unknown_as_owner(ref, admission_id, generation)``, the
owner's fenced ``resolve_unknown`` that Desktop's Discard, the TUI and ``hermes sessions discard``
also use. The lost turn goes terminal and is NOT re-run; the resolution reschedules the FIFO, so the
messages saved behind it are answered. Only rows a previous process left are touched: status
``unknown`` with an ``owner_epoch`` other than this owner's epoch, on a session with no execution in
progress and no captured result of this process. A session that also holds an ``unknown`` row of
this process stays paused for its user.

Shutdown mark (forced and logged). The gateway marks every running session ``resume_pending`` before
the drain and again when the drain times out (``GatewayShutdownMixin._mark_running_sessions_resume_pending``),
but it skips pending sentinels and turns ``_restart_resume_skipped`` judges private, and a failed write is
logged at DEBUG only. A SIGTERM-interrupted Desktop chat (an async-delegation automation turn) was left
unmarked that way and never resumed. The wrapper runs the gateway's mark, then marks every session with a
running-turn slot that carries no auto-resume marker (``restart_timeout`` / ``shutdown_timeout``), unless the
entry is suspended, its owner profile sets ``gateway.auto_resume_interrupted: false`` (the gateway's own mark
is left as it is there) or the adapter reports a private reply lane for the running turn (Slack's slash
``response_url``: a resume would answer it in public). One INFO line per session gives the gateway's
result, the skip reasons, what the plugin did and the entry read back. Sessions marked after the drain timed
out keep the marker until the process exits: their own end-of-turn ``clear_resume_pending`` is refused,
because an interrupted turn whose result does not read as interrupted would otherwise erase it.

Boot resume of resolved lost turns. A chat whose lost turn was settled at boot (an automation turn Hermes
settles interrupted, ``settle_recovered_unattended``, or a person's turn the plugin resolves as /discard)
has no marker and no pending admission, so nothing resumed it until the user wrote again (a lost turn whose
final reply was already stored -- only its commit or delivery was lost -- is never resumed, upstream's
``lost_turn_progress``, read by the turn's identity from state.db; nor is a turn its person stopped, recorded in
``state_meta`` before the Stop is acknowledged as upstream's ``record_user_stop`` does, or a chat its person closed).
Right after
native startup recovery (i.e. after the gateway's own candidate pass) each such session is marked
``resume_pending`` with reason ``restart_interrupted`` and the gateway's resume scheduler runs for exactly
those sessions. Skipped: a session with saved messages queued behind the lost turn (its FIFO answers them;
a recovery turn on top would answer twice), one executing or already running (e.g. resumed by the first
pass), suspended or without a routing entry, one whose last activity is older than
``desktop.auto_continue.freshness_minutes``, and every session of a profile with ``gateway.auto_resume_interrupted:
false`` or ``desktop.auto_continue.enabled: false``. The
restart-loop breaker keeps the verdict this boot recorded instead of counting the boot twice. Local
(Desktop) sessions paused on a person's lost turn are still left for Desktop's Discard: only native
``unknown_execution`` sessions are resolved by the plugin.

Boot resume bounds (upstream's boot resume, #171053). Every startup resume, the gateway's own candidates and the
plugin's recovered sessions alike, is bounded by the owner profile's ``desktop.auto_continue`` -- the keys 1.0.4
already ships for the Desktop's attach-time auto-continue: ``enabled`` (default true; also needs
``gateway.auto_resume_interrupted``), ``freshness_minutes`` (default 15; the interruption stamp
``last_resume_marked_at`` or the entry's last activity must be younger; 0 admits nothing) and ``max_attempts``
(default 2: boot resumes of one interruption, counted at dispatch in ``resume_interrupted_attempts.json`` in the
process HERMES_HOME and reset when the session's turn finishes, i.e. on ``clear_resume_pending``), so a turn that
dies again on every boot stops after two resumes and waits for its person. An unreadable config.yaml means no
resume. Per process, each interruption (session id + interruption stamp) is resumed at most once, so an adapter
reconnect does not replay it, and a scheduled resume is re-checked at dispatch: skipped when the entry left
``resume_pending``, was suspended or re-marked, a person's message for it is queued behind the restore gate, or the
slot no longer holds the scheduler's pending sentinel. The restart-loop breaker records one boot per process.

Shutdown resume journal. The routing entry's ``resume_pending`` marker alone proved unreliable: a Desktop
chat whose marker both shutdown passes read back as set was loaded without it at the next boot and never
resumed. So each shutdown mark pass also writes ``resume_interrupted_journal.json`` in the process
HERMES_HOME (atomically, merged with the entries already there): every running session the gateway marked
or the plugin forced, unless suspended or its owner profile sets ``gateway.auto_resume_interrupted: false``.
At boot, the first candidate enumeration reads it and re-marks (``mark_resume_pending``, journal reason)
each journaled session that is not a candidate already, then enumerates again so the scheduler resumes it.
Dropped: entries older than the auto-continue freshness window, sessions missing from the store, suspended,
without an origin, whose reply is already owed by the delivery ledger, or of a profile with the toggle off.
A platform-scoped enumeration (adapter reconnect) only handles its own platform's entries. Consumed entries
are removed (the file is deleted when empty); one that could not be covered stays for the next boot. A
``clear_resume_pending`` of a journaled session (its turn finished, e.g. during a graceful drain) removes
its entry. A corrupt journal is deleted with a WARNING; no journal failure breaks shutdown or the resume.

Local (Desktop) startup resume. The scheduler hands each resume to ``_run_startup_resume_event``, which calls
``adapter.handle_message(event)``; the ``LocalSessionAdapter`` of a Desktop chat never gets a gateway message
handler (Desktop input enters through the session authority's FIFO), so ``BasePlatformAdapter.handle_message``
dropped the event ("no gateway message handler is installed") and no resume turn ran. For a LOCAL source (or
any adapter without a handler) the wrapper releases the scheduler's pre-claimed pending sentinel (the FIFO
drain will not claim a head while the route's slot is held), restores the local route if boot left it
unrestored (re-stamping a ``resume_pending`` that restore dropped), and admits the empty-text resume to the
authority FIFO as a local wake (``admit_route_wake``, ``local_automation_v1``). The drain runs it through
``runner._handle_message`` and the turn runner, which puts the gateway's recovery note in place of the empty
text exactly as for the messaging resume. Without a live authority route, the runner's own message handler
runs it. Other platforms keep the gateway's path unchanged.

Cron re-run after a restart (upstream's cron/restart_retry.py). A scheduled occurrence the gateway's own
shutdown sweep booked interrupted is re-run 60 s, then 300 s, then 900 s later instead of waiting for its next
occurrence, never later than that occurrence and without counting toward ``repeat``; state is kept on the job as
``restart_retry`` (``{attempt, at, expr, natural, execution_id}``) and reset by any other booking of the job. A hard
kill is not re-run (1.0.4 pauses the job on the canonical ``unknown``). See the cron section below.

Custom recovery note. ``gateway.run.build_resume_recovery_note`` builds the system note a resumed turn gets
(the startup auto-resume's empty turn, a local FIFO resume and the first message sent while a chat is
``resume_pending``) from hard-coded wording. The plugin wraps it (same signature; extra keyword arguments are
passed through) so ``gateway.resume_recovery_note`` can replace that wording; unset keeps Hermes' note exactly.
Both 1.0.4 call sites resolve the wrapper: ``_prepare_resume_pending_message`` through gateway/run.py's module
global, ``run_turn_runner._prepare_turn_message`` through a function-local ``from gateway.run import``. The stored
user row of an empty-text resume turn (the note itself) is typed ``auto_continue``, as upstream stores a boot
resume's note, so Desktop shows "resumed interrupted turn" instead of a user bubble holding the system note.

Upstream parity (hermes-agent #171053) and what stays different on 1.0.4. The config keys, their per-profile
resolution, the boot-resume bounds and the cron re-run ladder match upstream. Upstream re-queues the lost turn
itself in its FIFO place (``admissions.resume_lost``, a ``crash_resume_v1`` payload the turn runner, the managed
worker and the API server understand) and keeps a SIGTERM-interrupted turn ``started`` for that; 1.0.4 has none of
that machinery, so here the lost turn is resolved as /discard (or settled, for automation) and a fresh empty-text
recovery turn runs through the legacy ``resume_pending`` path -- only for a session with a routing entry and nothing
queued behind the lost turn (with saved messages the FIFO answers them and the lost turn is not re-run), never for an
API-server request or a managed-worker turn. The shutdown journal and the forced mark exist because 1.0.4's routing
marker proved unreliable. 1.0.4's 3-strikes stuck-loop counter is cleared on every boot (upstream #96181 fixes it);
``max_attempts`` bounds a crash loop here instead.

Config
------
``gateway.auto_resume_interrupted`` (bool, default ``true``), per profile::

    gateway:
      auto_resume_interrupted: false   # leave this profile's interrupted chats for the user

Resolved for each resume candidate as upstream resolves it: the config.yaml of the profile that owns the
session (``session_profile_home``: the pinned identity's home, else the named or routed profile's directory),
then the launch profile's, then ``true``; absent or null means "not set here". ``false`` drops the candidate
from startup auto-resume; the session stays ``resume_pending``, so the next user message still gets the
gateway's recovery note. A non-boolean is coerced like upstream (``is_truthy_value``: ``"yes"``/``"on"``/
``"1"``/``"true"`` are true, any other string false). An unreadable config.yaml on the chain, an owner that
cannot be resolved or a failing check mean OFF (logged at WARNING): the session waits for its person. The gate
never raises into the scheduler.

``gateway.auto_resolve_unknown`` (bool, default ``true``), per profile::

    gateway:
      auto_resolve_unknown: false   # keep Hermes' pause: this profile's users send /discard themselves

Read the same way (the same reader, coercion and fallbacks), for the profile whose session authority owns the
paused sessions (``authority.profile_id``), falling back to the launch profile's config.yaml.
``false`` leaves Hermes' pause and its notice untouched; so does an unreadable config.yaml. Every failure is
logged at WARNING and leaves the chat paused as Hermes left it: it never breaks startup or the gateway's own
recovery. (No upstream key: upstream re-queues such a turn instead, see the boot resume section.)

``cron.retry_interrupted`` (bool, default ``true``), per profile, upstream's key::

    cron:
      retry_interrupted: false   # an interrupted cron run waits for its next scheduled occurrence

Read the same way, for the profile whose cron store holds the job, falling back to the launch profile's
config.yaml (cached for a minute: it is read inside the job store's locked write); unlike the resume switches an
unreadable config.yaml keeps it on, as upstream. (Plugin versions before 1.3.1 read
``gateway.retry_interrupted_cron``, which no profile here sets; it is no longer read.)

``gateway.resume_recovery_note`` (string, default unset = Hermes' built-in note), per profile::

    gateway:
      resume_recovery_note: "[System note: this chat was cut off by {reason}; finish the open task.{calls}]"

Placeholders: ``{reason}`` (``a gateway restart`` for ``restart_timeout``, ``a gateway shutdown`` for
``shutdown_timeout``, ``a gateway interruption`` otherwise), ``{message}`` (the user's new message, empty for
an auto-resume) and ``{calls}`` (``unanswered_tool_calls_record(history)``: the tool calls of the interrupted
turn without a recorded result). Without ``{calls}`` a non-empty record is appended to the note; without
``{message}`` a non-empty message follows the note after a blank line, as with the built-in note. Every other
brace stays literal. Read for the profile the turn runs under (the owner), falling back to the launch
profile's config.yaml; absent or null means not set there. The first profile that sets it decides: an empty or
blank string (``resume_recovery_note: ""`` keeps the built-in note although the launch profile sets one) or a
non-string value gives the built-in note without consulting the launch profile, as upstream. Unset everywhere or
an unreadable config give the built-in note too (non-string and unreadable logged once at WARNING); it never
raises.
"""
from __future__ import annotations

import asyncio
import contextvars
import json
import logging
import os
import re
import threading
from datetime import datetime, timezone
from pathlib import Path

logger = logging.getLogger(__name__)

_PENDING_STATUSES = frozenset({"queued", "started", "unknown"})
_MARK = "_resume_interrupted_patch"
_PROBE = "_resume_interrupted_probe"
_TOGGLE = "_resume_interrupted_toggle"
_RESOLVE = "_resume_interrupted_resolve"
_SHUTDOWN_MARK = "_resume_interrupted_shutdown_mark"
_CLEAR_GUARD = "_resume_interrupted_clear_guard"
# Session keys whose resume_pending marker this process stamped AFTER the shutdown drain timed out:
# their turns are being interrupted, so a later clear_resume_pending (the turn's own end-of-turn clear,
# when its interrupted result does not read as interrupted) must not erase the marker.
_shutdown_marked: set = set()
_shutdown_lock = threading.Lock()
_BOOT_RESUME = "_resume_interrupted_boot_resume"
# Set while the plugin's own boot pass calls the resume scheduler: only these session keys are candidates,
# and the restart-loop breaker answers with the verdict this boot already recorded (no second record).
_only_keys: contextvars.ContextVar = contextvars.ContextVar("resume_interrupted_only_keys", default=None)
_boot_guard_verdict: list = []  # [bool] once this process's first candidate pass consulted the breaker (one boot)
# Set while the journal pass re-runs a candidate enumeration whose first run already consulted the
# restart-loop breaker: check_and_record answers with this verdict instead of recording the boot again.
_guard_replay: contextvars.ContextVar = contextvars.ContextVar("resume_interrupted_guard_replay", default=None)
_JOURNAL_NAME = "resume_interrupted_journal.json"
_JOURNAL_VERSION = 1
_journal_lock = threading.RLock()
_journal_keys: set | None = None  # session keys known to be in the journal file (None: not read yet)
# hermes_home_key -> session ids whose unattended (automation) lost turn Hermes settled at this boot.
_settled_unattended: dict = {}
_settled_lock = threading.Lock()
_CONFIG_SECTION, _CONFIG_FIELD = "gateway", "auto_resume_interrupted"
_CONFIG_KEY = f"{_CONFIG_SECTION}.{_CONFIG_FIELD}"
_RESOLVE_FIELD = "auto_resolve_unknown"
_RESOLVE_KEY = f"{_CONFIG_SECTION}.{_RESOLVE_FIELD}"
_MISSING = object()
_warned: set = set()


def register(context=None):  # noqa: ARG001 - plugin contract (this plugin provides no tools/hooks)
    """Nothing to register: the patches are installed at import time."""
    return None


def _install_holds_admission() -> None:
    from gateway import session_authorities as sa

    original = sa.holds_admission
    if getattr(original, _MARK, False):
        return

    def holds_admission(authority, session_id) -> bool:
        """True only when *authority* holds work still open on *session_id*.

        A terminal admission (completed, interrupted, failed) is history, not ownership:
        it must not block the gateway's startup auto-resume of a restart-interrupted turn.
        """
        from gateway.session_persistence import authority_persistence

        try:
            return authority_persistence(authority).admissions.has_pending(
                session_ids=(session_id, sa.admission_owner(authority, session_id)),
                statuses=_PENDING_STATUSES,
            )
        except Exception as exc:  # noqa: BLE001 - mirrors the original fail-closed rule
            if not getattr(authority, "retiring", False):
                raise
            logger.warning(
                "[resume-interrupted] Skipping auto-resume of %s: retained store %s cannot answer: %s",
                session_id, getattr(authority, "profile_id", "?"), exc,
            )
            return True

    holds_admission.__doc__ = original.__doc__
    setattr(holds_admission, _MARK, True)
    sa.holds_admission = holds_admission
    logger.info(
        "[resume-interrupted] installed: holds_admission counts pending admissions only (%s)",
        ",".join(sorted(_PENDING_STATUSES)),
    )


def _install_probe() -> None:
    """Log the candidate set and the scheduled count on every boot (read-only)."""
    from gateway import run_restored_delivery as rd
    from gateway.run_startup import GatewayStartupMixin

    original_candidates = rd.resume_pending_candidates
    if not getattr(original_candidates, _PROBE, False):

        def resume_pending_candidates(runner, platform=None):
            out = original_candidates(runner, platform)
            if _only_keys.get() is None:  # the plugin's own restricted pass never consumes the journal
                try:
                    out = apply_journal(runner, platform, out, original_candidates)
                except Exception:  # noqa: BLE001 - the journal must never break the resume path
                    logger.warning("[resume-interrupted] journal: boot pass failed; resuming from the gateway's "
                                   "markers only", exc_info=True)
            try:
                if out is None:
                    logger.info("[resume-interrupted] candidate enumeration failed")
                else:
                    logger.info(
                        "[resume-interrupted] %d resume candidate(s) (platform=%s): %s",
                        len(out), platform,
                        ", ".join(
                            f"{e.session_key}(reason={e.resume_reason},"
                            f"marked={e.last_resume_marked_at},suspended={e.suspended})"
                            for e in out
                        ) or "-",
                    )
            except Exception:  # noqa: BLE001 - diagnostics must never break the resume path
                logger.warning("[resume-interrupted] candidate probe failed", exc_info=True)
            return out

        setattr(resume_pending_candidates, _PROBE, True)
        rd.resume_pending_candidates = resume_pending_candidates

    original_schedule = GatewayStartupMixin._schedule_resume_pending_sessions
    if not getattr(original_schedule, _PROBE, False):

        def _schedule_resume_pending_sessions(self, platform=None) -> int:
            count = original_schedule(self, platform)
            logger.info("[resume-interrupted] scheduler started %d auto-resume turn(s)", count)
            return count

        setattr(_schedule_resume_pending_sessions, _PROBE, True)
        GatewayStartupMixin._schedule_resume_pending_sessions = _schedule_resume_pending_sessions


def _warn_once(key, msg, *args) -> None:
    if key in _warned:
        return
    _warned.add(key)
    logger.warning(msg, *args)


def _read_toggle(home: Path, field: str = _CONFIG_FIELD, section: str = _CONFIG_SECTION):
    """Raw ``<section>.<field>`` (``gateway.auto_resume_interrupted`` by default) of *home*'s own config.yaml, or
    ``_MISSING`` when it is absent or null.

    Read the way upstream reads these keys (``load_user_config_effective``: the user file, ``${VAR}`` expansion and
    the managed overlay, no ``DEFAULT_CONFIG``), fail-closed so an unreadable file raises here instead of being
    served from a last-good copy."""
    from hermes_cli.config_effective import load_user_config_effective

    loaded = load_user_config_effective(Path(home) / "config.yaml", fail_closed=True, backup=False)
    block = loaded.get(section) if isinstance(loaded, dict) else None
    if not isinstance(block, dict) or block.get(field) is None:
        return _MISSING
    return block[field]


def _launch_home() -> Path:
    """The launch profile's home for per-profile fallbacks (the pinned routing home, as upstream uses)."""
    from hermes_constants import get_routing_process_hermes_home

    return Path(get_routing_process_hermes_home())


def _same_home(a, b) -> bool:
    from hermes_constants import hermes_home_key

    return hermes_home_key(a) == hermes_home_key(b)


def session_profile_home(runner, source):
    """The home whose config governs *source*'s session (upstream's ``session_profile_home``): its pinned identity's
    runtime home, else its named (or routed) profile's directory; None for the launch profile."""
    from gateway.session_identity import identity_of
    from hermes_cli.profiles import get_profile_dir

    identity = identity_of(source)
    if identity is not None:
        return identity.runtime_home
    name = (getattr(source, "profile", None) or "").strip() or runner._profile_name_for_source(source)
    return get_profile_dir(name) if name else None


def _owner_home(runner, entry):
    """HERMES_HOME of the profile that owns *entry* (None: the launch profile)."""
    source = runner._restored_source(entry)
    if source is None:
        return None
    home = session_profile_home(runner, source)
    return Path(home) if home is not None else None


def resolve_auto_resume(runner, entry, cache=None) -> tuple[bool, str, str]:
    """``(enabled, owner profile, profile the value came from)`` for one resume candidate. An owner that cannot be
    resolved reads as off (upstream: the session waits for its person, as with the toggle off)."""
    try:
        owner = _owner_home(runner, entry)
    except Exception as exc:  # noqa: BLE001 - a bad route must not abort the boot pass
        _warn_once(("owner", entry.session_key),
                   "[resume-interrupted] %s: owner profile unresolvable (%s); %s read as false",
                   entry.session_key, exc, _CONFIG_KEY)
        return False, "?", "owner unresolved"
    return resolve_toggle(owner, _CONFIG_FIELD, cache)


def resolve_toggle(owner, field=_CONFIG_FIELD, cache=None, *, section=_CONFIG_SECTION,
                   unreadable=False) -> tuple[bool, str, str]:
    """``(enabled, owner profile, profile the value came from)`` for ``<section>.<field>``: the owner profile's
    config.yaml (*owner* is its HERMES_HOME, None for the launch profile), then the launch profile's, then ``true``
    (upstream's chain). Absent or null means "not set here"; a non-boolean is coerced the way upstream coerces it
    (``is_truthy_value``: ``"true"``/``"yes"``/``"on"``/``"1"`` are true, other strings false, numbers by value),
    logged once at WARNING; an unreadable config.yaml on the chain gives *unreadable* (off for the resume switches,
    on for the cron re-run, as upstream), logged once at WARNING."""
    from gateway.host_attach import profile_name_for_home
    from utils import is_truthy_value

    key = f"{section}.{field}"
    cache = {} if cache is None else cache
    launch_home = _launch_home()
    owner = Path(owner) if owner is not None else None
    owner_name = profile_name_for_home(owner) if owner is not None else profile_name_for_home(launch_home)
    homes = [launch_home]
    if owner is not None and not _same_home(owner, launch_home):
        homes.insert(0, owner)
    for home in homes:
        name = profile_name_for_home(home) + ("(launch)" if home is launch_home else "")
        try:
            if (home, section, field) not in cache:
                cache[(home, section, field)] = _read_toggle(home, field, section)
            value = cache[(home, section, field)]
        except Exception as exc:  # noqa: BLE001 - unreadable config: the switch's fail-safe value
            _warn_once((name, section, field, "unreadable"),
                       "[resume-interrupted] %s unreadable in profile %s (%s); treating as %s",
                       key, name, exc, str(unreadable).lower())
            return unreadable, owner_name, f"{name}:unreadable"
        if value is _MISSING:
            continue
        if isinstance(value, bool):
            return value, owner_name, name
        coerced = is_truthy_value(value, default=True)
        _warn_once((name, section, field, "type"),
                   "[resume-interrupted] %s=%r in profile %s is not a boolean; read as %s",
                   key, value, name, str(coerced).lower())
        return coerced, owner_name, f"{name}:coerced"
    return True, owner_name, "built-in default"


_AC_FRESHNESS_MINUTES_DEFAULT = 15
_AC_MAX_ATTEMPTS_DEFAULT = 2
_ATTEMPTS_NAME = "resume_interrupted_attempts.json"
_attempts_lock = threading.RLock()
_CLAIMS = "_resume_interrupted_claims"  # runner attribute: {session_key: interruption token} claimed this process
_DISPATCH = "_resume_interrupted_dispatch"  # runner attribute: {session_key: token} scheduled, not yet dispatched
_offered: contextvars.ContextVar = contextvars.ContextVar("resume_interrupted_offered", default=None)


def auto_continue_settings(home) -> tuple:
    """``(enabled, freshness window in seconds, max attempts)`` from the profile's own ``desktop.auto_continue``
    (upstream's ``auto_continue_settings``; 1.0.4 ships the same keys for the Desktop's attach-time auto-continue):
    defaults on / 15 min / 2. An unreadable config.yaml means ``(False, 0, 0)``: nothing is resumed."""
    from utils import is_truthy_value

    home = Path(home) if home is not None else _launch_home()
    try:
        from hermes_cli.config_effective import load_user_config_effective

        loaded = load_user_config_effective(home / "config.yaml", fail_closed=True, backup=False)
    except Exception as exc:  # noqa: BLE001 - one profile's bad config must not abort the boot pass
        _warn_once((str(home), "desktop.auto_continue", "unreadable"),
                   "[resume-interrupted] unreadable config.yaml in %s (%s): interrupted turns are not resumed",
                   home, exc)
        return False, 0.0, 0
    desktop = loaded.get("desktop") if isinstance(loaded, dict) else None
    cfg = desktop.get("auto_continue") if isinstance(desktop, dict) else None
    cfg = cfg if isinstance(cfg, dict) else {}
    try:
        minutes = float(cfg.get("freshness_minutes", _AC_FRESHNESS_MINUTES_DEFAULT))
    except (TypeError, ValueError):
        minutes = float(_AC_FRESHNESS_MINUTES_DEFAULT)
    try:
        attempts = max(0, int(cfg.get("max_attempts", _AC_MAX_ATTEMPTS_DEFAULT)))
    except (TypeError, ValueError):
        attempts = _AC_MAX_ATTEMPTS_DEFAULT
    return is_truthy_value(cfg.get("enabled"), default=True), max(0.0, minutes) * 60.0, attempts


def _fresh_within(value, window) -> bool:
    """*value* (an interruption stamp) is at most *window* seconds old; a zero window admits nothing (upstream's
    cutoff), an unknown stamp counts as fresh (the gateway's rule)."""
    import time

    from gateway.run import _coerce_gateway_timestamp

    if window <= 0:
        return False
    stamp = _coerce_gateway_timestamp(value)
    return stamp is None or time.time() - stamp <= window


def interruption_token(entry) -> tuple:
    """Identity of one restart interruption (upstream's ``resume_interruption_token``)."""
    stamp = entry.last_resume_marked_at or entry.updated_at
    return entry.session_id, stamp.isoformat() if hasattr(stamp, "isoformat") else str(stamp)


def attempts_path() -> Path:
    from hermes_constants import get_process_hermes_home

    return Path(get_process_hermes_home()) / _ATTEMPTS_NAME


def read_attempts() -> dict:
    """``{session_key: {"attempts": n, "at": iso}}``; a missing or corrupt file reads as empty."""
    try:
        data = json.loads(attempts_path().read_text(encoding="utf-8"))
        return {str(k): dict(v) for k, v in data.items() if isinstance(v, dict)} if isinstance(data, dict) else {}
    except FileNotFoundError:
        return {}
    except Exception:  # noqa: BLE001 - a corrupt counter file must never block a resume or a stop
        logger.warning("[resume-interrupted] attempts: %s unreadable; counters reset", attempts_path(), exc_info=True)
        return {}


def _write_attempts(data: dict) -> None:
    from utils import atomic_json_write

    path = attempts_path()
    if data:
        atomic_json_write(path, data, indent=None)
    else:
        path.unlink(missing_ok=True)


def resume_attempts(session_key) -> int:
    with _attempts_lock:
        return int((read_attempts().get(session_key) or {}).get("attempts") or 0)


def count_resume_attempt(session_key) -> int:
    """One more boot resume of *session_key*'s interrupted turn is starting; returns the new count."""
    with _attempts_lock:
        data = read_attempts()
        n = int((data.get(session_key) or {}).get("attempts") or 0) + 1
        data[session_key] = {"attempts": n, "at": _utc_now_iso()}
        _write_attempts(data)
    return n


def forget_resume_attempts(session_key) -> bool:
    """The session's turn finished (``clear_resume_pending``): its next interruption starts from zero."""
    with _attempts_lock:
        data = read_attempts()
        if data.pop(session_key, None) is None:
            return False
        _write_attempts(data)
    return True


def resume_bounds_verdict(runner, entry, cache) -> str | None:
    """Why ``desktop.auto_continue`` (owner profile) keeps *entry* from a boot resume, or None to resume: off, its
    interruption older than ``freshness_minutes``, or ``max_attempts`` resumes of this interruption already run."""
    home = _owner_home(runner, entry)
    key = ("auto_continue", str(home))
    if key not in cache:
        cache[key] = auto_continue_settings(home)
    enabled, window, max_attempts = cache[key]
    if not enabled or max_attempts <= 0:
        return "desktop.auto_continue is off (or max_attempts 0)"
    stamp = entry.last_resume_marked_at or entry.updated_at
    if not _fresh_within(stamp, window):
        return f"interrupted {stamp}, older than desktop.auto_continue.freshness_minutes ({window / 60:.0f} min)"
    attempts = resume_attempts(entry.session_key)
    if attempts >= max_attempts:
        return f"{attempts} resume(s) of this interruption already ran (desktop.auto_continue.max_attempts={max_attempts})"
    return None


def _install_toggle() -> None:
    """Drop candidates whose owning profile sets ``gateway.auto_resume_interrupted: false``."""
    from gateway.run_startup import GatewayStartupMixin

    original = GatewayStartupMixin._resume_pending_candidates
    if getattr(original, _TOGGLE, False):
        return

    def _resume_pending_candidates(self, platform=None):
        out = original(self, platform)
        only = _only_keys.get()
        if only is not None and out:
            out = [entry for entry in out if entry.session_key in only]
        if not out:
            return out
        try:
            from gateway.run import _AGENT_PENDING_SENTINEL

            cache: dict = {}
            claims = self.__dict__.get(_CLAIMS) or {}
            offered = _offered.get()
            kept = []
            for entry in out:
                token = interruption_token(entry)
                if claims.get(entry.session_key) == token:
                    # One resume per interruption per process (upstream's claims): resume_pending outlives a
                    # failed resume, so each adapter reconnect would otherwise replay it.
                    logger.info("[resume-interrupted] %s already resumed once for this interruption; not again",
                                entry.session_key)
                    continue
                try:
                    enabled, owner, source = resolve_auto_resume(self, entry, cache)
                except Exception:  # noqa: BLE001 - fail safe, as upstream: the session waits for its person
                    logger.warning("[resume-interrupted] toggle check failed for %s; not resumed",
                                   entry.session_key, exc_info=True)
                    enabled, owner, source = False, "?", "error"
                logger.info("[resume-interrupted] %s=%s for %s (owner=%s, value from %s)",
                            _CONFIG_KEY, str(enabled).lower(), entry.session_key, owner, source)
                if not enabled:
                    continue
                try:
                    why = resume_bounds_verdict(self, entry, cache)
                except Exception as exc:  # noqa: BLE001 - fail safe
                    why = f"desktop.auto_continue check failed ({type(exc).__name__}: {exc})"
                if why is not None:
                    logger.info("[resume-interrupted] %s not resumed: %s", entry.session_key, why)
                    continue
                if offered is not None:
                    state = self._peek_session_state(entry.session_key)
                    offered[entry.session_key] = (token, state is not None
                                                  and state.turn.agent is _AGENT_PENDING_SENTINEL)
                kept.append(entry)
            return kept
        except Exception:  # noqa: BLE001 - gating must never break the scheduler; fail safe (nothing resumed)
            logger.warning("[resume-interrupted] toggle gate failed; no candidate resumed this pass", exc_info=True)
            return []

    setattr(_resume_pending_candidates, _TOGGLE, True)
    GatewayStartupMixin._resume_pending_candidates = _resume_pending_candidates


def _install_resume_claims() -> None:
    """Record, per process, which interruption each startup resume claimed (the scheduler pre-claimed the slot
    with the pending sentinel), for the one-resume-per-interruption filter and the pre-dispatch re-check."""
    from gateway.run_startup import GatewayStartupMixin

    original = GatewayStartupMixin._schedule_resume_pending_sessions
    if getattr(original, _CLAIMS, False):
        return

    def _schedule_resume_pending_sessions(self, platform=None) -> int:
        offered: dict = {}
        token = _offered.set(offered)
        try:
            count = original(self, platform)
        finally:
            _offered.reset(token)
        try:
            from gateway.run import _AGENT_PENDING_SENTINEL

            claims = self.__dict__.setdefault(_CLAIMS, {})
            dispatch = self.__dict__.setdefault(_DISPATCH, {})
            for key, (claim, held_before) in offered.items():
                state = self._peek_session_state(key)
                if not held_before and state is not None and state.turn.agent is _AGENT_PENDING_SENTINEL:
                    claims[key] = dispatch[key] = claim
        except Exception:  # noqa: BLE001 - bookkeeping must never break the scheduler
            logger.warning("[resume-interrupted] recording startup resume claims failed", exc_info=True)
        return count

    _schedule_resume_pending_sessions.__doc__ = original.__doc__
    setattr(_schedule_resume_pending_sessions, _CLAIMS, True)
    # It wraps the probe: keep the probe's marker so a re-import does not stack a second probe on top.
    setattr(_schedule_resume_pending_sessions, _PROBE, getattr(original, _PROBE, False))
    GatewayStartupMixin._schedule_resume_pending_sessions = _schedule_resume_pending_sessions


def startup_resume_superseded(runner, session_key) -> bool:
    """Upstream's ``startup_resume_superseded``: True when a scheduled startup resume is no longer current at
    dispatch (scheduling and dispatch are separate event-loop turns): the entry left ``resume_pending``, was
    suspended or replaced (another interruption), a person's message for it is queued behind the restore gate, or
    the slot no longer holds our pending sentinel. A resume this process did not schedule is not checked."""
    from gateway.run import _AGENT_PENDING_SENTINEL

    token = (runner.__dict__.get(_DISPATCH) or {}).pop(session_key, None)
    if token is None:
        return False
    entry = runner.session_store.lookup_by_session_key(session_key)
    current = interruption_token(entry) if entry is not None else None
    valid = bool(entry is not None and entry.resume_pending and not entry.suspended)
    human_waiting = any(
        not getattr(queued, "internal", False) and runner._session_key_for_source(queued.source) == session_key
        for queued in list(getattr(runner, "_startup_restore_queue", None) or ()))
    state = runner._peek_session_state(session_key)
    ours = state is not None and state.turn.agent is _AGENT_PENDING_SENTINEL
    if valid and current == token and not human_waiting and ours:
        return False
    logger.info("[resume-interrupted] skipping superseded startup resume for %s (valid=%s same_interruption=%s "
                "human_waiting=%s slot_ours=%s)", session_key, valid, current == token, human_waiting, ours)
    return True


def _turn_ids(admission_id, payload) -> list:
    """The ids a turn's own user row is stored under (``platform_message_id``), as upstream's ``_turn_ids``: the
    admission id an authority turn persists, the platform's inbound message id a native turn persists, or the
    producer identity a local automation turn persists."""
    payload = payload if isinstance(payload, dict) else {}
    event = (payload.get("native_text_v1") or {}).get("event") or {}
    automation = (payload.get("local_automation_v1") or {}).get("identity")
    return [str(i) for i in (admission_id, event.get("message_id"), automation) if i]


def lost_turn_finished(store, admission_id) -> bool:
    """Upstream's ``lost_turn_progress`` ``finished`` flag, read from the profile's state.db by the turn's own
    identity (never by text): its user row reached the transcript and a final reply (an assistant row with text, no
    tool call, no display kind, not closed ``interrupted``) is the last thing stored after it. Such a turn lost only
    its commit or delivery; a recovery turn on top would answer twice."""
    holder = store.admissions._store.holder()
    with holder._read_ctx() as conn:
        row = conn.execute("SELECT target_session_id, payload_json, lineage_json FROM session_admissions "
                           "WHERE admission_id=?", (admission_id,)).fetchone()
        if row is None:
            return False
        payload = json.loads(row[1] or "{}")
        targets = sorted({row[0], *json.loads(row[2] or "[]")})
        ids = _turn_ids(admission_id, payload)
        marks = ",".join("?" * len(targets))
        first = conn.execute(f"SELECT MIN(id) FROM messages WHERE session_id IN ({marks}) AND role='user' "
                             f"AND platform_message_id IN ({','.join('?' * len(ids))})", (*targets, *ids)).fetchone()[0]
        if first is None:
            return False
        last = conn.execute(f"SELECT role, tool_calls, content, display_kind, finish_reason FROM messages "
                            f"WHERE session_id IN ({marks}) AND id > ? AND role IN ('user','assistant','tool') "
                            "ORDER BY id DESC LIMIT 1", (*targets, first)).fetchone()
    return (last is not None and last[0] == "assistant" and not last[1] and not last[3]
            and last[4] != "interrupted" and bool((last[2] or "").strip()))


def _reply_stored(store, admission_ids) -> bool:
    """True when any of *admission_ids* finished (``lost_turn_finished``); a failed read counts as not finished
    (the resume runs, as before this check), logged once at WARNING."""
    for admission_id in admission_ids:
        try:
            if lost_turn_finished(store, admission_id):
                return True
        except Exception as exc:  # noqa: BLE001 - never block the boot pass on this read
            _warn_once(("reply-stored", type(exc).__name__),
                       "[resume-interrupted] stored-reply check unavailable (%s: %s); lost turns resume as before",
                       type(exc).__name__, exc)
    return False


#: ``state_meta`` key per session: the admission its person last stopped (upstream's key, so an upstream release
#: reads the same record). Written before the Stop is acknowledged; overwritten by the next Stop.
_DECLINED_PREFIX = "crash_resume_declined:"
_STOP = "_resume_interrupted_user_stop"


async def record_user_stop(authority, ref, generation) -> None:
    """Upstream's ``record_user_stop``: durably decline the boot resume of the turn a person is stopping (only the
    claim at *generation*). A shutdown's own interrupt never calls this, so it stays resumable."""
    from gateway.session_persistence import authority_persistence

    live = authority.sessions.get(ref.session_id)
    execution = getattr(getattr(live, "event_stream", None), "execution", None) or {}
    admission_id = execution.get("admission_id")
    if not admission_id or execution.get("execution_generation") != generation:
        return
    await asyncio.to_thread(authority_persistence(authority).state_meta.set, _DECLINED_PREFIX + ref.session_id,
                            admission_id)


def declined_by_a_person(store) -> frozenset:
    """Admissions whose person stopped them (``record_user_stop``)."""
    return frozenset(entry.value for entry in store.state_meta.list_prefix(_DECLINED_PREFIX))


def closed_by_a_person(store) -> frozenset:
    """Sessions whose last viewer closed them (``/new``, a CLI or Desktop close), not a dead socket or the previous
    boot (``ORPHAN_REASONS``): that close is the person's decision on the lost turn (upstream)."""
    from gateway.session_viewer_close import ORPHAN_REASONS, _PendingClose

    return frozenset(sid for sid, record in store.runtime.viewer_closes()
                     if _PendingClose.from_record(record).reason not in ORPHAN_REASONS)


def person_decided(store) -> tuple:
    """``(declined admissions, closed sessions)``; empty sets when unreadable (logged once at WARNING)."""
    try:
        return declined_by_a_person(store), closed_by_a_person(store)
    except Exception as exc:  # noqa: BLE001 - never block the boot pass on this read
        _warn_once(("person-decided", type(exc).__name__),
                   "[resume-interrupted] stop/close records unreadable (%s: %s); lost turns resume as before",
                   type(exc).__name__, exc)
        return frozenset(), frozenset()


def _install_user_stop() -> None:
    """Record a person's Stop before it is acknowledged (``SessionAuthority.interrupt`` and the connection's
    ``interrupt``, which also covers a managed worker), as upstream does."""
    from gateway.session_authority import SessionAuthority
    from gateway.session_controls import AuthorityConnection

    original_authority = SessionAuthority.interrupt
    if getattr(original_authority, _STOP, False):
        return

    async def _record(authority, ref, generation):
        try:
            await record_user_stop(authority, ref, generation)
        except Exception:  # noqa: BLE001 - the Stop itself must go through
            logger.warning("[resume-interrupted] recording the Stop of %s failed; a crash before it settles may "
                           "resume it", getattr(ref, "session_id", "?"), exc_info=True)

    async def interrupt(self, actor, ref, generation):
        self.authorize(actor, ref, "session:control")  # an unauthorized Stop records nothing (it raises here)
        await _record(self, ref, generation)
        return await original_authority(self, actor, ref, generation)

    original_connection = AuthorityConnection.interrupt

    async def connection_interrupt(self, ref, params):
        await _record(self.authority, ref, (params or {}).get("execution_generation"))
        return await original_connection(self, ref, params)

    for fn, orig in ((interrupt, original_authority), (connection_interrupt, original_connection)):
        fn.__doc__ = orig.__doc__
        setattr(fn, "__wrapped__", orig)
        setattr(fn, _STOP, True)
    SessionAuthority.interrupt = interrupt
    AuthorityConnection.interrupt = connection_interrupt


async def resolve_boot_unknown(authority, results, resolved_sids=None) -> int:
    """Resolve, as ``/discard`` does, the lost turns of every session native startup recovery
    reported ``unknown_execution`` in *results*; returns how many sessions were unpaused and appends
    their session ids to *resolved_sids* (when given) for ``resume_recovered_sessions``.

    Only an ``unknown`` row a previous process left (``owner_epoch`` is not this owner's epoch) on a
    session with nothing executing now; the turn is never re-run, and the resolution reschedules the
    FIFO so the saved messages are answered."""
    from gateway.session_contract import SessionRef
    from gateway.session_persistence import authority_persistence
    from persistence.core.errors import AuthorityRefusal

    profile = getattr(authority, "profile_id", "?")
    paused = sorted(sid for sid, verdict in (results or {}).items() if verdict == "unknown_execution")
    if not paused:
        logger.info("[resume-interrupted] resolved lost turns on 0 of 0 paused session(s) (profile=%s)", profile)
        return 0
    try:
        enabled, _owner, source = resolve_toggle(Path(profile), _RESOLVE_FIELD)
    except Exception:  # noqa: BLE001 - fails safe, like auto_resume_interrupted's: Hermes' pause stays
        logger.warning("[resume-interrupted] %s check failed for profile %s; treating as false",
                       _RESOLVE_KEY, profile, exc_info=True)
        enabled, source = False, "error"
    if not enabled:
        logger.info("[resume-interrupted] %s=false (value from %s): %d paused session(s) of profile %s "
                    "keep Hermes' pause until /discard", _RESOLVE_KEY, source, len(paused), profile)
        return 0
    store = authority_persistence(authority)
    epoch = authority.epoch
    declined, closed = await asyncio.to_thread(person_decided, store)
    resolved = 0
    for sid in paused:
        try:
            if getattr(authority, "retiring", False) or getattr(authority.runner, "_draining", False):
                logger.info("[resume-interrupted] owner of profile %s is stopping; remaining paused "
                            "sessions are left for /discard", profile)
                break
            if sid in authority.executing or sid not in authority.sessions:
                logger.info("[resume-interrupted] %s left paused: a turn is executing or the session is not live",
                            sid)
                continue
            rows = await asyncio.to_thread(store.admissions.list, session_id=sid)
            unknown = [row for row in rows if row.status == "unknown"]
            lost = [row for row in unknown
                    if row.owner_epoch != epoch and row.admission_id not in authority.pending_results]
            if not lost or len(lost) != len(unknown):
                logger.info("[resume-interrupted] %s left paused: %d unknown admission(s), %d left by a previous "
                            "process", sid, len(unknown), len(lost))
                continue
            ref = SessionRef(authority.profile_id, sid)
            done = []
            for row in lost:
                try:
                    await authority.resolve_unknown_as_owner(ref, row.admission_id, row.generation)
                except AuthorityRefusal as exc:
                    logger.warning("[resume-interrupted] %s: lost turn %s not resolved (%s); the chat stays "
                                   "paused for /discard", sid, row.admission_id, exc.reason)
                    continue
                done.append(row)
            if done:
                resolved += 1
                # Saved messages behind the lost turn are the FIFO's to answer; a recovery turn on top of
                # them would answer twice, so only a session with nothing queued is handed on. Nor is one whose
                # lost turn already stored its final reply (upstream keeps such a turn from resuming).
                finished = await asyncio.to_thread(_reply_stored, store, [row.admission_id for row in done])
                if finished:
                    logger.info("[resume-interrupted] %s: the lost turn's final reply was already stored; not "
                                "resumed", sid)
                # A turn its person stopped, or a chat its person closed, is never resumed (upstream).
                decided = sid in closed or any(row.admission_id in declined for row in done)
                if decided:
                    logger.info("[resume-interrupted] %s: its person %s; not resumed", sid,
                                "closed the chat" if sid in closed else "stopped the lost turn")
                if (resolved_sids is not None and not finished and not decided
                        and not any(row.status == "queued" for row in rows)):
                    resolved_sids.append(sid)
                logger.info("[resume-interrupted] resolved lost turn(s) %s of session %s (profile=%s, epoch %s): "
                            "not re-run, %d saved message(s) answered next",
                            ",".join(row.admission_id for row in done), sid, profile,
                            ",".join(sorted({str(row.owner_epoch) for row in done})),
                            sum(row.status == "queued" for row in rows))
        except Exception:  # noqa: BLE001 - one session's failure leaves it paused, never the others
            logger.warning("[resume-interrupted] resolving %s failed; the chat stays paused for /discard",
                           sid, exc_info=True)
    logger.info("[resume-interrupted] resolved lost turns on %d of %d paused session(s) (profile=%s)",
                resolved, len(paused), profile)
    return resolved


def _install_unknown_resolver() -> None:
    """Resolve boot-time ``unknown_execution`` sessions right after native startup recovery."""
    from gateway.session_authority import SessionAuthority

    original = SessionAuthority.recover_native_sessions
    if getattr(original, _RESOLVE, False):
        return

    async def recover_native_sessions(self, bindings):
        results = await original(self, bindings)
        resolved_sids: list = []
        try:
            await resolve_boot_unknown(self, results, resolved_sids)
        except Exception:  # noqa: BLE001 - never break the gateway's own recovery
            logger.warning("[resume-interrupted] resolving lost turns failed; their chats stay paused for /discard",
                           exc_info=True)
        try:
            await resume_recovered_sessions(self, resolved_sids)
        except Exception:  # noqa: BLE001 - never break the gateway's own recovery
            logger.warning("[resume-interrupted] resuming recovered sessions failed; they answer on the next "
                           "message", exc_info=True)
        return results

    recover_native_sessions.__doc__ = original.__doc__
    setattr(recover_native_sessions, _RESOLVE, True)
    SessionAuthority.recover_native_sessions = recover_native_sessions
    logger.info("[resume-interrupted] installed: native startup recovery resolves lost turns of a previous "
                "process as /discard does (%s)", _RESOLVE_KEY)


# --- A: the shutdown resume mark, made inescapable and auditable -----------------------------------------


def _running_session_keys(runner) -> list:
    """Every session key holding a running-turn slot: ``_running_agents`` (pending sentinels included),
    ``_snapshot_running_agents`` and any SessionState whose ``turn.agent`` is set."""
    keys: set = set()
    views = (
        ("_running_agent_items", lambda: [key for key, _agent in runner._running_agent_items()]),
        ("_running_agents", lambda: list(dict(runner._running_agents))),
        ("_snapshot_running_agents", lambda: list(runner._snapshot_running_agents())),
    )
    for name, read in views:
        try:
            keys.update(read())
        except Exception:  # noqa: BLE001 - one view failing must not hide the others
            logger.warning("[resume-interrupted] %s unreadable during the shutdown mark", name, exc_info=True)
    return sorted(k for k in keys if k)


def _skip_reasons(runner, session_key) -> list:
    """Why the gateway's own mark skips *session_key* (its two rules), computed the same way."""
    from gateway.run import _AGENT_PENDING_SENTINEL

    reasons = []
    try:
        state = runner._peek_session_state(session_key)
        if state is not None and state.turn.agent is _AGENT_PENDING_SENTINEL:
            reasons.append("pending-sentinel")
    except Exception as exc:  # noqa: BLE001
        reasons.append(f"sentinel-check-failed:{exc}")
    try:
        if runner._restart_resume_skipped(session_key):
            reasons.append("restart_resume_skipped")
    except Exception as exc:  # noqa: BLE001
        reasons.append(f"restart_resume_skipped-check-failed:{exc}")
    return reasons


def _private_lane(runner, session_key) -> bool:
    """True when the running turn's adapter says its reply has a private lane only this process holds
    (Slack's slash ``response_url``): a resume would answer it in the public channel, so it is not forced.
    A ``_no_restart_resume`` / ``_reply_private`` verdict alone does not count; only the adapter's hook."""
    state = runner._peek_session_state(session_key)
    event = state.turn.running_event() if state is not None else None
    if event is None:
        return False
    adapter = runner._delivery_adapter_for(getattr(event, "source", None))
    check = getattr(adapter, "reply_is_private", None)
    return bool(check is not None and check(event))


def _entry_state(entry) -> str:
    if entry is None:
        return "no-entry"
    return (f"resume_pending={entry.resume_pending},reason={entry.resume_reason},"
            f"marked={entry.last_resume_marked_at},suspended={entry.suspended}")


async def force_shutdown_marks(runner, log_prefix, gateway_marked, keys, skips) -> list:
    """After the gateway's own mark: stamp ``resume_pending`` on every running session in *keys* that does
    not carry an auto-resume marker now, unless suspended, its owner profile sets
    ``gateway.auto_resume_interrupted: false`` or its reply lane is private. One INFO line per session.
    Returns the keys this pass marked."""
    reason = "restart_timeout" if getattr(runner, "_restart_requested", False) else "shutdown_timeout"
    post_timeout = not str(log_prefix).startswith("pre-drain")
    auto = getattr(runner, "_AUTO_RESUME_REASONS", frozenset())
    cache: dict = {}
    forced = []
    for key in keys:
        action = "kept"
        try:
            entry = runner.session_store.lookup_by_session_key(key)
            if entry is None:
                action = "no session entry"
            elif entry.suspended:
                action = "suspended: not marked"
            elif entry.resume_pending and entry.resume_reason in auto:
                action = "marker present"
            else:
                enabled, owner, source = True, "?", "-"
                try:
                    enabled, owner, source = resolve_auto_resume(runner, entry, cache)
                except Exception:  # noqa: BLE001 - the gate fails open like the boot gate
                    logger.warning("[resume-interrupted] %s check failed for %s; marking", _CONFIG_KEY, key,
                                   exc_info=True)
                private = False
                try:
                    private = _private_lane(runner, key)
                except Exception:  # noqa: BLE001 - an unknown lane is not private (matches the 15 Dec path)
                    logger.warning("[resume-interrupted] private-lane check failed for %s", key, exc_info=True)
                if not enabled:
                    action = f"{_CONFIG_KEY}=false (owner={owner}, value from {source}): not forced"
                elif private:
                    action = "private reply lane: not forced"
                else:
                    ok = await runner.async_session_store.mark_resume_pending(key, reason)
                    action = f"FORCED mark_resume_pending({reason})={ok}"
                    if ok:
                        forced.append(key)
                    entry = runner.session_store.lookup_by_session_key(key)
            if post_timeout and entry is not None and entry.resume_pending:
                with _shutdown_lock:
                    _shutdown_marked.add(key)
        except Exception as exc:  # noqa: BLE001 - one session's failure never stops the others or shutdown
            action = f"error: {type(exc).__name__}: {exc}"
            entry = None
        logger.info("[resume-interrupted] %s: %s gateway_marked=%s skip=%s -> %s; readback %s",
                    log_prefix, key, key in gateway_marked, ",".join(skips.get(key) or ()) or "-", action,
                    _entry_state(entry))
    return forced


def _install_shutdown_mark() -> None:
    """Wrap ``GatewayShutdownMixin._mark_running_sessions_resume_pending`` (pre-drain and post-timeout)."""
    from gateway.run_shutdown import GatewayShutdownMixin

    original = GatewayShutdownMixin._mark_running_sessions_resume_pending
    if getattr(original, _SHUTDOWN_MARK, False):
        return

    async def _mark_running_sessions_resume_pending(self, log_prefix: str) -> list:
        keys, skips = [], {}
        try:
            keys = _running_session_keys(self)
            skips = {key: _skip_reasons(self, key) for key in keys}
        except Exception:  # noqa: BLE001
            logger.warning("[resume-interrupted] %s: running-session snapshot failed", log_prefix, exc_info=True)
        marked: list = []
        try:
            marked = list(await original(self, log_prefix) or [])
        except Exception as exc:  # noqa: BLE001 - the original swallows per-session errors; this is the rest
            logger.warning("[resume-interrupted] %s: the gateway's own mark raised %s: %s", log_prefix,
                           type(exc).__name__, exc)
        try:
            keys = sorted(set(keys) | set(_running_session_keys(self)) | set(marked))
            forced = await force_shutdown_marks(self, log_prefix, set(marked), keys, skips)
        except Exception:  # noqa: BLE001 - never break shutdown
            logger.warning("[resume-interrupted] %s: forced mark failed", log_prefix, exc_info=True)
            forced = []
        try:
            journal_shutdown_marks(self, log_prefix, set(marked) | set(forced))
        except Exception:  # noqa: BLE001 - never break shutdown
            logger.warning("[resume-interrupted] journal: %s: write failed", log_prefix, exc_info=True)
        logger.info("[resume-interrupted] %s: %d running session(s), gateway marked %d, forced %d",
                    log_prefix, len(keys), len(marked), len(forced))
        # The caller's graceful-drain path clears what this returns for sessions that finished in time.
        return marked + [key for key in forced if key not in marked]

    _mark_running_sessions_resume_pending.__doc__ = original.__doc__
    setattr(_mark_running_sessions_resume_pending, _SHUTDOWN_MARK, True)
    GatewayShutdownMixin._mark_running_sessions_resume_pending = _mark_running_sessions_resume_pending
    logger.info("[resume-interrupted] installed: shutdown resume mark forced and logged per running session")


def _install_clear_guard() -> None:
    """Keep a post-timeout shutdown marker: refuse ``clear_resume_pending`` for those sessions."""
    from gateway.session import SessionStore

    original = SessionStore.clear_resume_pending
    if getattr(original, _CLEAR_GUARD, False):
        return

    def clear_resume_pending(self, session_key: str) -> bool:
        with _shutdown_lock:
            guarded = session_key in _shutdown_marked
        if guarded:
            logger.info("[resume-interrupted] kept resume_pending on %s: its turn was interrupted by the "
                        "shutdown (clear_resume_pending refused)", session_key)
            return False
        try:
            return original(self, session_key)
        finally:
            # The gateway judged this turn finished (or answered): a journal entry must not resume it.
            try:
                journal_forget(session_key, "clear_resume_pending")
            except Exception:  # noqa: BLE001 - the clear itself already ran
                logger.warning("[resume-interrupted] journal: removing %s failed", session_key, exc_info=True)
            try:
                forget_resume_attempts(session_key)
            except Exception:  # noqa: BLE001 - the clear itself already ran
                logger.warning("[resume-interrupted] attempts: resetting %s failed", session_key, exc_info=True)

    clear_resume_pending.__doc__ = original.__doc__
    setattr(clear_resume_pending, _CLEAR_GUARD, True)
    SessionStore.clear_resume_pending = clear_resume_pending


# --- D: a durable shutdown journal, so a lost routing marker cannot cost a resume -----------------------


def journal_path() -> Path:
    """``<process HERMES_HOME>/resume_interrupted_journal.json``. The process home, not a task-scoped one:
    the clear hook runs inside per-profile turn scopes and must find the same file as shutdown and boot."""
    from hermes_constants import get_process_hermes_home

    return Path(get_process_hermes_home()) / _JOURNAL_NAME


def _utc_now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


def read_journal() -> dict:
    """``{session_key: {reason, marked_at, profile, platform, phase}}``; {} when absent. A corrupt file is
    deleted with a WARNING (its entries are lost; the routing markers still stand)."""
    global _journal_keys
    path = journal_path()
    with _journal_lock:
        try:
            raw = path.read_text(encoding="utf-8")
        except FileNotFoundError:
            _journal_keys = set()
            return {}
        try:
            data = json.loads(raw)
            sessions = data.get("sessions") if isinstance(data, dict) else None
            if not isinstance(sessions, dict):
                raise ValueError("no 'sessions' mapping")
            out = {str(key): dict(item) for key, item in sessions.items() if key and isinstance(item, dict)}
        except Exception as exc:  # noqa: BLE001 - any unreadable content is corrupt
            logger.warning("[resume-interrupted] journal: %s is corrupt (%s: %s); deleted", path,
                           type(exc).__name__, exc)
            try:
                path.unlink()
            except FileNotFoundError:
                pass
            _journal_keys = set()
            return {}
        _journal_keys = set(out)
        return out


def write_journal(sessions: dict) -> None:
    """Replace the journal atomically (tmp file in the same directory, fsync, ``os.replace``); an empty
    mapping deletes the file."""
    global _journal_keys
    path = journal_path()
    with _journal_lock:
        if not sessions:
            try:
                path.unlink()
            except FileNotFoundError:
                pass
            _journal_keys = set()
            return
        path.parent.mkdir(parents=True, exist_ok=True)
        tmp = path.with_name(f".{path.name}.{os.getpid()}.tmp")
        payload = {"version": _JOURNAL_VERSION, "updated_at": _utc_now_iso(), "sessions": sessions}
        try:
            with open(tmp, "w", encoding="utf-8") as fh:
                json.dump(payload, fh, indent=1, sort_keys=True)
                fh.flush()
                os.fsync(fh.fileno())
            os.replace(tmp, path)
        finally:
            try:
                tmp.unlink()
            except FileNotFoundError:
                pass
        _journal_keys = set(sessions)


def journal_forget(session_key, why) -> bool:
    """Remove *session_key*'s journal entry (its turn finished); True when one was removed."""
    with _journal_lock:
        if _journal_keys is not None and session_key not in _journal_keys:
            return False
        sessions = read_journal()
        if session_key not in sessions:
            return False
        sessions.pop(session_key)
        write_journal(sessions)
    logger.info("[resume-interrupted] journal: dropped %s (%s: its turn finished); %d session(s) left",
                session_key, why, len(sessions))
    return True


def _platform_value(platform):
    return getattr(platform, "value", platform)


def journal_shutdown_marks(runner, log_prefix, keys) -> int:
    """Journal every session in *keys* (marked by the gateway or forced by this pass) that is not suspended
    and whose owner profile does not set ``gateway.auto_resume_interrupted: false``. Merged into the file;
    returns how many sessions this pass wrote."""
    if not keys:
        return 0
    default_reason = "restart_timeout" if getattr(runner, "_restart_requested", False) else "shutdown_timeout"
    auto = getattr(runner, "_AUTO_RESUME_REASONS", frozenset())
    now = _utc_now_iso()
    cache: dict = {}
    add = {}
    for key in sorted(keys):
        try:
            entry = runner.session_store.lookup_by_session_key(key)
            if entry is None or entry.suspended:
                continue
            try:
                enabled, owner, _source = resolve_auto_resume(runner, entry, cache)
            except Exception:  # noqa: BLE001 - fails open like the mark itself
                enabled, owner = True, "?"
            if not enabled:
                continue
            origin = getattr(entry, "origin", None)
            add[key] = {
                "reason": entry.resume_reason if entry.resume_reason in auto else default_reason,
                "marked_at": now, "profile": owner or "?", "phase": str(log_prefix),
                "platform": _platform_value(getattr(origin, "platform", None)) if origin is not None else None,
            }
        except Exception:  # noqa: BLE001 - one session's failure never stops the others
            logger.warning("[resume-interrupted] journal: %s: could not journal %s", log_prefix, key, exc_info=True)
    if not add:
        return 0
    with _journal_lock:
        sessions = read_journal()
        sessions.update(add)
        write_journal(sessions)
    logger.info("[resume-interrupted] journal: wrote %d session(s) (%s; %d in %s): %s", len(add), log_prefix,
                len(sessions), journal_path(), ", ".join(f"{k}({v['reason']})" for k, v in sorted(add.items())))
    return len(add)


def _freshness_window() -> float:
    try:
        from gateway.run import _auto_continue_freshness_window

        return float(_auto_continue_freshness_window())
    except Exception:  # noqa: BLE001 - the gateway's documented default
        return 3600.0


def _journal_fresh(marked_at, window) -> bool:
    if window <= 0:
        return True
    try:
        stamp = datetime.fromisoformat(str(marked_at))
    except (TypeError, ValueError):
        return False
    if stamp.tzinfo is None:
        stamp = stamp.replace(tzinfo=timezone.utc)
    return (datetime.now(timezone.utc) - stamp).total_seconds() <= window


def _platform_matches(runner, platform, entry_platform) -> bool:
    """The enumeration's own platform rule: equal, or fronted by the relay the call is scoped to."""
    if platform is None or entry_platform is None:
        return platform is None
    if entry_platform == platform or _platform_value(entry_platform) == _platform_value(platform):
        return True
    try:
        from gateway.config import Platform

        if platform == Platform.RELAY:
            fronts = getattr(runner._primary_adapters().get(Platform.RELAY), "fronts_platform", None)
            return bool(callable(fronts) and fronts(entry_platform))
    except Exception:  # noqa: BLE001 - unknown relay fronting: not this call's platform
        pass
    return False


def _owed_sessions() -> set:
    try:
        from gateway.delivery_ledger import ledger_enabled, pending_resume_sessions

        return set(pending_resume_sessions()) if ledger_enabled() else set()
    except Exception:  # noqa: BLE001 - the enumeration itself fails on this; nothing to add then
        logger.warning("[resume-interrupted] journal: delivery ledger unreadable; owed replies not excluded",
                       exc_info=True)
        return set()


def apply_journal(runner, platform, out, enumerate_candidates):
    """Boot side of the journal: re-mark ``resume_pending`` on every fresh journaled session the gateway's
    enumeration (*out*) missed, enumerate again so it is a candidate, and remove the covered entries.
    Returns the candidate list to use."""
    with _journal_lock:
        sessions = read_journal()
        if not sessions:
            return out
        if out is None:
            logger.info("[resume-interrupted] journal: candidate enumeration failed or the restart-loop breaker "
                        "tripped; %d journaled session(s) kept for the next boot", len(sessions))
            return out
        have = {entry.session_key for entry in out}
        window = _freshness_window()
        auto = getattr(runner, "_AUTO_RESUME_REASONS", frozenset())
        owed = None
        cache: dict = {}
        keep, marked = {}, []
        for key, item in sorted(sessions.items()):
            try:
                entry = runner.session_store.lookup_by_session_key(key)
                origin = getattr(entry, "origin", None) if entry is not None else None
                entry_platform = getattr(origin, "platform", None) if origin is not None else item.get("platform")
                if platform is not None and not _platform_matches(runner, platform, entry_platform):
                    keep[key] = item  # another platform's adapter enumerates it
                    continue
                if key in have:
                    logger.info("[resume-interrupted] journal: %s already a resume candidate; entry consumed", key)
                    continue
                drop = None
                if not _journal_fresh(item.get("marked_at"), window):
                    drop = f"marked {item.get('marked_at')}, older than the freshness window ({window:.0f}s)"
                elif entry is None:
                    drop = "no routing entry"
                elif entry.suspended:
                    drop = "suspended"
                elif origin is None:
                    drop = "no origin"
                else:
                    if owed is None:
                        owed = _owed_sessions()
                    if key in owed:
                        drop = "a saved reply is owed (recovery delivers it)"
                if drop is None:
                    try:
                        enabled, owner, source = resolve_auto_resume(runner, entry, cache)
                    except Exception:  # noqa: BLE001 - fails safe like the candidate gate
                        enabled, owner, source = False, "?", "error"
                    if not enabled:
                        drop = f"{_CONFIG_KEY}=false (owner={owner}, value from {source})"
                if drop is None and entry.resume_pending and entry.resume_reason in auto:
                    drop = f"marker already set (reason={entry.resume_reason})"
                if drop is not None:
                    logger.info("[resume-interrupted] journal: dropped %s: %s", key, drop)
                    continue
                reason = item.get("reason") if item.get("reason") in auto else "restart_interrupted"
                ok = runner.session_store.mark_resume_pending(key, reason)
                logger.info("[resume-interrupted] journal: marked %s resume_pending(%s)=%s (journaled %s, "
                            "profile=%s); readback %s", key, reason, ok, item.get("marked_at"),
                            item.get("profile", "?"), _entry_state(runner.session_store.lookup_by_session_key(key)))
                if ok:
                    marked.append(key)
                else:
                    keep[key] = item
            except Exception:  # noqa: BLE001 - one entry's failure keeps it for the next boot
                logger.warning("[resume-interrupted] journal: handling %s failed; kept for the next boot", key,
                               exc_info=True)
                keep[key] = item
        if marked:
            # The first run consulted the restart-loop breaker iff it found candidates: replay that verdict
            # (not tripped, or *out* would be None) instead of recording this boot twice.
            token = _guard_replay.set(False) if out else None
            try:
                again = enumerate_candidates(runner, platform)
            finally:
                if token is not None:
                    _guard_replay.reset(token)
            covered = {entry.session_key for entry in again or ()}
            for key in marked:
                if key not in covered:
                    keep[key] = sessions[key]
                    logger.info("[resume-interrupted] journal: %s marked but not a candidate now (%s); kept for "
                                "the next boot", key, "enumeration failed or breaker tripped" if again is None
                                else "filtered by the enumeration")
            # A failed second run must not cost the first run's candidates; with none of those, a None from
            # it is the breaker tripping on this boot, which the caller must see.
            if again is not None or not out:
                out = again
        if keep != sessions:
            write_journal(keep)
        logger.info("[resume-interrupted] journal: %d entr(ies) read, %d re-marked, %d kept for a later pass%s",
                    len(sessions), len(marked), len(keep), "" if keep else "; journal deleted")
        return out


# --- B: resume, on this boot, the chats whose lost turn was resolved -------------------------------------


def _session_key_for(authority, sid):
    """The routing key (session_key) of session *sid*: its live route, else the store entry naming it."""
    live = authority.sessions.get(sid)
    route = getattr(live, "route", None)
    if route:
        return route
    store = authority.runner.session_store
    with store._lock:
        for key, entry in store._entries.items():
            if entry.session_id == sid:
                return key
    return None


def take_settled_unattended(authority) -> set:
    """Session ids whose unattended lost turn Hermes settled when *authority*'s store booted (consumed)."""
    from gateway.session_persistence import authority_persistence

    key = authority_persistence(authority).scope.hermes_home_key
    with _settled_lock:
        return set(_settled_unattended.pop(key, ()))


def schedule_resumes(runner, keys) -> int:
    """Run the gateway's own resume scheduler for exactly *keys* (their entries carry the marker)."""
    token = _only_keys.set(frozenset(keys))
    try:
        return runner._schedule_resume_pending_sessions()
    finally:
        _only_keys.reset(token)


async def resume_recovered_sessions(authority, resolved_sids) -> int:
    """Mark ``resume_pending`` (reason ``restart_interrupted``) on each session whose lost turn this boot
    resolved -- a person's turn the plugin resolved as /discard (*resolved_sids*), or an automation turn
    Hermes settled interrupted (``settle_recovered_unattended``) -- and schedule its recovery turn now.

    Runs after native startup recovery, i.e. after the gateway's own candidate pass. Skipped: a session
    with an admission still queued/started/unknown (its FIFO answers the saved messages; a second turn
    would answer twice), one executing or already running, suspended or without a routing entry, one
    whose entry is older than the auto-continue freshness window, and every session of a profile with
    ``gateway.auto_resume_interrupted: false``. Returns how many recovery turns were scheduled."""
    from gateway.session_persistence import authority_persistence

    profile = getattr(authority, "profile_id", "?")
    settled = take_settled_unattended(authority)
    sids = sorted(set(resolved_sids or ()) | settled)
    if not sids:
        return 0
    runner = authority.runner
    if getattr(authority, "retiring", False) or getattr(runner, "_draining", False):
        logger.info("[resume-interrupted] owner of profile %s is stopping; %d recovered session(s) not resumed",
                    profile, len(sids))
        return 0
    try:
        enabled, _owner, source = resolve_toggle(Path(profile), _CONFIG_FIELD)
    except Exception:  # noqa: BLE001 - fails safe like the candidate gate
        logger.warning("[resume-interrupted] %s check failed for profile %s; treating as false", _CONFIG_KEY,
                       profile, exc_info=True)
        enabled, source = False, "error"
    if not enabled:
        logger.info("[resume-interrupted] %s=false (value from %s): %d recovered session(s) of profile %s are "
                    "not resumed", _CONFIG_KEY, source, len(sids), profile)
        return 0
    ac_enabled, window, max_attempts = auto_continue_settings(Path(profile))
    if not ac_enabled or max_attempts <= 0:
        logger.info("[resume-interrupted] desktop.auto_continue is off for profile %s: %d recovered session(s) "
                    "are not resumed", profile, len(sids))
        return 0
    store = authority_persistence(authority)
    auto = runner._AUTO_RESUME_REASONS
    keys = []
    for sid in sids:
        why = "discarded lost turn" if sid in (resolved_sids or ()) else "automation turn settled interrupted"
        try:
            open_rows = await asyncio.to_thread(store.admissions.list, session_id=sid)
            if open_rows:
                logger.info("[resume-interrupted] %s (%s) not resumed: %d admission(s) still open, its FIFO "
                            "answers them", sid, why, len(open_rows))
                continue
            if sid in authority.executing:
                logger.info("[resume-interrupted] %s (%s) not resumed: a turn is executing", sid, why)
                continue
            key = _session_key_for(authority, sid)
            entry = runner.session_store.lookup_by_session_key(key) if key else None
            if entry is None:
                logger.info("[resume-interrupted] %s (%s) not resumed: no routing entry", sid, why)
                continue
            if entry.suspended:
                logger.info("[resume-interrupted] %s (%s) not resumed: suspended", key, why)
                continue
            if runner._is_session_running(key):
                logger.info("[resume-interrupted] %s (%s) not resumed: already running", key, why)
                continue
            if entry.resume_pending and entry.resume_reason in auto:
                if _fresh_within(entry.last_resume_marked_at or entry.updated_at, window):
                    logger.info("[resume-interrupted] %s (%s): marker already set (reason=%s); scheduling",
                                key, why, entry.resume_reason)
                    keys.append(key)
                else:
                    logger.info("[resume-interrupted] %s (%s) not resumed: its marker is older than the "
                                "freshness window", key, why)
                continue
            if not _fresh_within(entry.updated_at, window):
                logger.info("[resume-interrupted] %s (%s) not resumed: last activity %s is older than "
                            "desktop.auto_continue.freshness_minutes (%.0f min)", key, why, entry.updated_at,
                            window / 60)
                continue
            ok = await runner.async_session_store.mark_resume_pending(key, "restart_interrupted")
            entry = runner.session_store.lookup_by_session_key(key)
            logger.info("[resume-interrupted] %s (%s): mark_resume_pending(restart_interrupted)=%s; readback %s",
                        key, why, ok, _entry_state(entry))
            if ok:
                keys.append(key)
        except Exception:  # noqa: BLE001 - one session's failure never stops the others
            logger.warning("[resume-interrupted] resuming %s failed; it answers on the next message", sid,
                           exc_info=True)
    if not keys:
        logger.info("[resume-interrupted] recovered sessions: 0 of %d resumed (profile=%s)", len(sids), profile)
        return 0
    scheduled = schedule_resumes(runner, keys)
    logger.info("[resume-interrupted] recovered sessions: %d marked, %d recovery turn(s) scheduled (profile=%s): %s",
                len(keys), scheduled, profile, ", ".join(keys))
    return scheduled


def _install_restart_guard_replay() -> None:
    """One process is one boot for the restart-loop breaker (upstream's ``runner._restart_loop_tripped``): the first
    candidate enumeration that consults ``check_and_record`` records this boot, and every later one -- an adapter
    reconnect, a later platform, the journal's re-enumeration, the plugin's own boot pass -- reuses that verdict
    instead of recording another boot and tripping the breaker on itself."""
    from gateway import restart_loop_guard as guard

    original = guard.check_and_record
    if getattr(original, _BOOT_RESUME, False):
        return

    def check_and_record(*args, **kwargs):
        replay = _guard_replay.get()
        if replay is not None:
            return replay
        if _boot_guard_verdict:
            return _boot_guard_verdict[0]
        verdict = original(*args, **kwargs)
        if not _boot_guard_verdict:
            _boot_guard_verdict.append(bool(verdict))
        return verdict

    check_and_record.__doc__ = original.__doc__
    setattr(check_and_record, _BOOT_RESUME, True)
    guard.check_and_record = check_and_record


def _install_unattended_capture() -> None:
    """Record which sessions' unattended lost turns Hermes settled at boot (``settle_recovered_unattended``,
    called from ``initialize_session_authority`` before any FIFO runs), for ``resume_recovered_sessions``."""
    from gateway import session_unattended_unknown as suu

    original = suu.settle_recovered_unattended
    if getattr(original, _BOOT_RESUME, False):
        return

    def settle_recovered_unattended(store, epoch):
        try:
            before = suu._unattended_unknown(store.admissions.list_unknown())
        except Exception:  # noqa: BLE001 - capture is best-effort; Hermes' own settle still runs
            logger.warning("[resume-interrupted] could not read unattended lost turns before settling",
                           exc_info=True)
            before = []
        settled = original(store, epoch)
        try:
            sids, queued, finished = set(), set(), set()
            declined, closed = person_decided(store) if before else (frozenset(), frozenset())
            for row in before:
                record = store.admissions.get(admission_id=row["admission_id"])
                if record is not None and record.status == "terminal":
                    if row["admission_id"] in declined or row["target_session_id"] in closed:
                        finished.add(row["target_session_id"])  # its person stopped it or closed the chat
                    elif _reply_stored(store, [row["admission_id"]]):
                        finished.add(row["target_session_id"])  # its reply is stored: nothing to resume
                    else:
                        sids.add(row["target_session_id"])
            if finished:
                logger.info("[resume-interrupted] %d settled automation turn(s) had stored their final reply, or were "
                            "stopped or closed by their person; not resumed: %s", len(finished),
                            ", ".join(sorted(finished)))
            sids -= finished
            for sid in sorted(sids):
                # Messages queued behind the settled turn are the FIFO's to answer: no recovery turn.
                if any(r.status == "queued" for r in store.admissions.list(session_id=sid)):
                    queued.add(sid)
            if queued:
                logger.info("[resume-interrupted] %d session(s) with an automation turn settled at boot have "
                            "queued messages; their FIFO answers them: %s", len(queued), ", ".join(sorted(queued)))
            sids -= queued
            if sids:
                with _settled_lock:
                    _settled_unattended.setdefault(store.scope.hermes_home_key, set()).update(sids)
                logger.info("[resume-interrupted] %d session(s) had an automation turn settled interrupted at "
                            "boot: %s", len(sids), ", ".join(sorted(sids)))
        except Exception:  # noqa: BLE001
            logger.warning("[resume-interrupted] could not record settled automation turns", exc_info=True)
        return settled

    settle_recovered_unattended.__doc__ = original.__doc__
    setattr(settle_recovered_unattended, _BOOT_RESUME, True)
    suu.settle_recovered_unattended = settle_recovered_unattended


# --- C: re-run a scheduled cron occurrence the gateway's stop interrupted --------------------------------
#
# Upstream's cron/restart_retry.py on 1.0.4. Covered: only a scheduled occurrence the gateway's own shutdown
# sweep booked interrupted (``mark_running_jobs_interrupted`` -> ``mark_job_run``, which advances ``next_run_at``
# past the lost occurrence). The sweep's booking is enriched from the run's dispatch snapshot, as upstream's
# ``_interrupt_booking`` does: ``execution_id`` (agent jobs; the attempt lands in ``canonical_completions``, so a
# canonical journal recovery of the same attempt books nothing a second time), ``ladder_rung`` for a re-run (its
# occurrence already counted toward ``repeat``) and the restart flag for a scheduled fire (not a run-now, not a
# ``manual_run_prompt`` fire). Inside that same locked write, ``mark_job_run`` calls
# ``cron.unreachable_retry.clear_state`` / ``plan_retry`` (late import); the wrappers there pull ``next_run_at`` to
# a short re-run instant on a bounded ladder persisted on the job (``restart_retry``), saved by the same
# ``save_jobs``. Any other booking of the job resets the ladder. Not covered, as upstream: a cancel, a timeout or
# any failure of the run's own, a run-now, one-shot jobs (their dispatch is pre-claimed), jobs disabled, paused
# or terminal, a run whose job record vanished, a run the restart-safe waiter kept alive across the restart, and a
# hard kill (no shutdown books the run; 1.0.4's canonical journal recovery fences it ``unknown`` and pauses the job,
# because whether its side effects ran is unknowable). A recovered success of the interrupted attempt drops its
# pending re-run (``cancel_for_completed``), and the interrupted run's own failure notice is held back while its
# re-run is pending.

_CRON_SECTION, _CRON_FIELD = "cron", "retry_interrupted"
_CRON_KEY = f"{_CRON_SECTION}.{_CRON_FIELD}"
_CRON_STATE_KEY = "restart_retry"
_CRON_DELAYS_SECONDS = (60, 300, 900)
_CRON_MARK = "_resume_interrupted_cron"
_CRON_TOGGLE_TTL = 60.0
_cron_tls = threading.local()
_cron_toggle_cache: dict = {}
# (in-flight key, fire owner) -> the run's dispatch snapshot (``_scheduled_instant``, ``execution_id``, ...), while
# the run holds its fire claim; the sweep reads the occurrence from it (the store record no longer names it).
_live_fires: dict = {}
_live_lock = threading.Lock()
# id() of each live dispatch snapshot the sweep booked as restart-interrupted: its own notice is held back.
_swept: set = set()


def _cron_profile_home():
    from cron import jobs as cj

    return Path(cj._current_cron_store().cron_dir).parent


def _cron_retry_enabled(home) -> tuple:
    """``cron.retry_interrupted`` for the cron store's profile, as upstream's ``retry_enabled``: its own config.yaml,
    then the launch profile's, then true; an unreadable config keeps the default (on). Cached for a minute: it is
    read under the jobs lock."""
    import time

    key = str(home)
    hit = _cron_toggle_cache.get(key)
    if hit is not None and time.monotonic() - hit[0] < _CRON_TOGGLE_TTL:
        return hit[1]
    try:
        enabled, _owner, source = resolve_toggle(Path(home), _CRON_FIELD, section=_CRON_SECTION, unreadable=True)
    except Exception:  # noqa: BLE001 - the reliability default, as upstream
        logger.warning("[resume-interrupted] %s check failed for %s; keeping the default (on)", _CRON_KEY, home,
                       exc_info=True)
        enabled, source = True, "error"
    _cron_toggle_cache[key] = (time.monotonic(), (enabled, source))
    return enabled, source


def _job_label(job):
    return job.get("name") or job.get("id", "?")


def plan_restart_retry(job, *, execution_id=None) -> bool:
    """Pull *job*'s ``next_run_at`` (already the natural next occurrence) to the next rung of the restart ladder;
    True when a re-run was parked. Mutates *job* in place; the caller saves (upstream's ``plan_retry``)."""
    from cron import jobs as cj
    from cron.constants import is_recurring
    from hermes_time import now as hermes_now

    name = _job_label(job)
    skip = None
    if job.get("enabled", True) is False:
        skip = "disabled"
    elif cj._has_pause_marker(job):
        skip = "paused"
    elif cj.is_terminal_job(job):
        skip = f"terminal (state={job.get('state')})"
    elif not is_recurring(job):
        skip = "one-shot"
    elif cj._parse_aware(job.get("next_run_at")) is None:
        skip = "no next run computed"
    if skip is None:
        enabled, source = _cron_retry_enabled(_cron_profile_home())
        if not enabled:
            skip = f"{_CRON_KEY} is off (value from {source})"
    if skip is not None:
        job.pop(_CRON_STATE_KEY, None)
        logger.info("[resume-interrupted] Job '%s': run interrupted by the gateway stopping; not re-run (%s)", name,
                    skip)
        return False
    attempt = int((job.get(_CRON_STATE_KEY) or {}).get("attempt") or 0)
    if attempt >= len(_CRON_DELAYS_SECONDS):
        job.pop(_CRON_STATE_KEY, None)
        logger.warning("[resume-interrupted] Job '%s': interrupted by the gateway stopping again after %d automatic "
                       "re-runs - waiting for the scheduled occurrence at %s", name, attempt, job.get("next_run_at"))
        return False
    delay = _CRON_DELAYS_SECONDS[attempt]
    natural = cj._parse_aware(job.get("next_run_at"))
    retry_dt = cj._seconds_after(hermes_now(), delay)
    if cj._instant_at_or_before(natural, retry_dt):
        job.pop(_CRON_STATE_KEY, None)
        logger.info("[resume-interrupted] Job '%s': run interrupted by the gateway stopping; its next scheduled "
                    "occurrence at %s comes first, so it is not re-run separately", name, job.get("next_run_at"))
        return False
    at = retry_dt.isoformat()
    job[_CRON_STATE_KEY] = {"attempt": attempt + 1, "at": at, "expr": (job.get("schedule") or {}).get("expr"),
                            "natural": job.get("next_run_at"), **({"execution_id": execution_id} if execution_id else {})}
    job["next_run_at"] = at
    job["state"] = "scheduled"
    logger.info("[resume-interrupted] Job '%s': run interrupted by the gateway stopping - automatic re-run %d/%d in "
                "%ds (at %s)", name, attempt + 1, len(_CRON_DELAYS_SECONDS), delay, at)
    return True


def _after_run_outcome(job) -> None:
    """Inside ``mark_job_run``'s locked write, after the run was recorded and the schedule advanced: park a re-run
    for a sweep-booked scheduled occurrence, reset the ladder for every other booking."""
    outcome = getattr(_cron_tls, "outcome", None)
    _cron_tls.outcome = None
    if outcome is None or outcome[0] is not job:
        return
    _job, success, extra = outcome
    booking = getattr(_cron_tls, "booking", None) or {}
    from cron import jobs as cj

    if booking.get("restart_interrupted") and not success and not extra and not cj.is_terminal_job(job):
        plan_restart_retry(job, execution_id=booking.get("execution_id"))
        return
    state = job.pop(_CRON_STATE_KEY, None)
    if state is not None:
        # A manual run keeps the pending slot: if that is still the re-run instant, give the schedule its own
        # occurrence back (a scheduled run already recomputed next_run_at).
        if job.get("next_run_at") == state.get("at") and state.get("natural"):
            job["next_run_at"] = state["natural"]
        logger.info("[resume-interrupted] Job '%s' ran (status=%s): restart re-run ladder reset", _job_label(job),
                    job.get("last_status"))


def restart_retry_pending(job) -> bool:
    """True while *job*'s ``next_run_at`` is the re-run instant the ladder parked (upstream's ``pending``)."""
    state = (job or {}).get(_CRON_STATE_KEY) or {}
    return bool(state.get("at")) and state.get("at") == (job or {}).get("next_run_at")


def is_restart_retry_fire(job, next_run) -> bool:
    state = job.get(_CRON_STATE_KEY) or {}
    return state.get("at") == next_run and state.get("expr") == (job.get("schedule") or {}).get("expr")


def is_restart_retry_run(job) -> bool:
    from cron.occurrences import scheduled_instant

    instant = job.get("_scheduled_instant")
    return instant is not None and scheduled_instant((job.get(_CRON_STATE_KEY) or {}).get("at")) == instant


def interrupt_booking(snapshot) -> dict:
    """Upstream's ``_interrupt_booking``: the extra ``mark_job_run`` kwargs (``execution_id``, ``ladder_rung``) and
    the restart flag for booking *snapshot*'s run as interrupted by the gateway stopping."""
    from cron import extra_fire
    from cron import unreachable_retry as ur

    booking: dict = {}
    if snapshot is None:
        return booking
    if snapshot.get("execution_id") and not snapshot.get("no_agent"):
        booking["execution_id"] = str(snapshot["execution_id"])
    if ur.is_retry_run(snapshot):
        booking["ladder_rung"] = True
    if snapshot.get("_scheduled_instant") and not snapshot.get("manual_run_prompt") and not extra_fire.is_extra(snapshot):
        booking["restart_interrupted"] = True
    return booking


def cancel_for_completed(job_id, execution_id) -> bool:
    """The interrupted attempt's real result was recovered as a success after all (canonical journal recovery,
    which ``mark_job_run`` answers without booking because the sweep recorded the attempt): drop its pending
    re-run and restore the natural schedule. True if changed."""
    from cron import jobs as cj
    from hermes_time import now as hermes_now

    def apply(jobs, _i, job):
        state = job.get(_CRON_STATE_KEY) or {}
        if (execution_id not in job.get("canonical_completions", []) or state.get("execution_id") != execution_id
                or not restart_retry_pending(job)):
            return False
        natural = cj.compute_next_run(job.get("schedule") or {}, hermes_now().isoformat(), timezone=job.get("timezone"))
        job.pop(_CRON_STATE_KEY, None)
        if natural:
            job["next_run_at"] = natural
        cj.save_jobs(jobs)
        logger.info("[resume-interrupted] Job '%s': the interrupted run's result was recovered as completed; dropping "
                    "its automatic re-run (next run %s)", _job_label(job), natural)
        return True

    return bool(cj._with_job(job_id, apply, missing=False))


def rerun_pending_for(job) -> bool:
    """Upstream's ``_interrupted_run_rerun_pending``: the sweep booked THIS run (*job* is its dispatch snapshot) or
    the attempt named by its ``execution_id`` as interrupted, and that re-run is still parked."""
    from cron import jobs as cj

    swept = id(job) in _swept
    execution_id = job.get("execution_id")
    if not swept and not execution_id:
        return False
    try:
        current = cj.get_job(job["id"])
    except Exception:  # noqa: BLE001 - an unreadable store must not block the notice: deliver it
        return False
    if current is None or not restart_retry_pending(current):
        return False
    return swept or (current.get(_CRON_STATE_KEY) or {}).get("execution_id") == str(execution_id)


def _install_cron_retry() -> None:
    import sys

    from cron import jobs as cj
    from cron import scheduler as cs
    from cron import unreachable_retry as ur

    if getattr(cj._record_run_outcome, _CRON_MARK, False):
        return

    original_outcome = cj._record_run_outcome

    def _record_run_outcome(job, success, error, delivery_error, status, now, *args, **kwargs):
        extra = False
        try:
            from cron import extra_fire

            extra = extra_fire.is_extra(job)
        except Exception:  # noqa: BLE001
            pass
        original_outcome(job, success, error, delivery_error, status, now, *args, **kwargs)
        _cron_tls.outcome = (job, bool(success), extra)

    def _after(job):
        try:
            _after_run_outcome(job)
        except Exception:  # noqa: BLE001 - never break mark_job_run's write
            logger.warning("[resume-interrupted] cron restart re-run planning failed for %s", job.get("id"),
                           exc_info=True)

    original_clear = ur.clear_state

    def clear_state(job):
        original_clear(job)
        _after(job)

    original_plan = ur.plan_retry

    def plan_retry(job, *args, **kwargs):
        # The model-unreachable ladder took this booking: it is not a restart interruption, the ladder resets.
        out = original_plan(job, *args, **kwargs)
        _after(job)
        return out

    original_is_retry_fire = ur.is_retry_fire

    def is_retry_fire(job, next_run):
        return original_is_retry_fire(job, next_run) or is_restart_retry_fire(job, next_run)

    original_is_retry_run = ur.is_retry_run

    def is_retry_run(job):
        return original_is_retry_run(job) or is_restart_retry_run(job)

    original_interrupted = cs.mark_running_jobs_interrupted

    def mark_running_jobs_interrupted(reason, *args, **kwargs):
        previous = getattr(_cron_tls, "sweep", False)
        _cron_tls.sweep = True
        try:
            return original_interrupted(reason, *args, **kwargs)
        finally:
            _cron_tls.sweep = previous

    original_mark = cj.mark_job_run

    def mark_job_run(job_id, success, *args, **kwargs):
        booking, snapshot = {}, None
        if getattr(_cron_tls, "sweep", False) and kwargs.get("expected_fire_owner"):
            try:
                with _live_lock:
                    snapshot = _live_fires.get((cs._inflight_key(job_id), kwargs["expected_fire_owner"]))
                booking = interrupt_booking(snapshot)
            except Exception:  # noqa: BLE001 - book the run as Hermes would
                logger.warning("[resume-interrupted] cron job %s: interrupted-run booking not enriched", job_id,
                               exc_info=True)
                booking = {}
            for name in ("execution_id", "ladder_rung"):
                if name in booking:
                    kwargs.setdefault(name, booking[name])
        previous = getattr(_cron_tls, "booking", None)
        _cron_tls.booking = booking
        try:
            out = original_mark(job_id, success, *args, **kwargs)
        finally:
            _cron_tls.booking = previous
        if out and snapshot is not None and booking.get("restart_interrupted"):
            with _live_lock:
                _swept.add(id(snapshot))
        execution_id = kwargs.get("execution_id")
        if out and success and execution_id is not None:
            try:
                cancel_for_completed(job_id, str(execution_id))
            except Exception:  # noqa: BLE001 - the booking itself already happened
                logger.warning("[resume-interrupted] cron job %s: recovered-success check failed", job_id,
                               exc_info=True)
        return out

    original_heartbeat = cs._run_with_fire_claim_heartbeat

    def _run_with_fire_claim_heartbeat(job, run):
        claim = job.get("fire_claim")
        owner = str(claim.get("by") or "") if isinstance(claim, dict) else ""
        key = None
        try:
            key = (cs._inflight_key(job["id"]), owner) if owner else None
            if key is not None:
                with _live_lock:
                    _live_fires[key] = job
        except Exception:  # noqa: BLE001 - without the snapshot the sweep books as Hermes does
            logger.warning("[resume-interrupted] cron job %s: dispatch snapshot not registered", job.get("id"),
                           exc_info=True)
        try:
            return original_heartbeat(job, run)
        finally:
            with _live_lock:
                if key is not None and _live_fires.get(key) is job:
                    _live_fires.pop(key, None)
                _swept.discard(id(job))

    original_compose = cs._compose_run_delivery

    def _compose_run_delivery(job, *args, **kwargs):
        out = original_compose(job, *args, **kwargs)
        try:
            if not kwargs.get("success", True) and rerun_pending_for(job):
                logger.info("[resume-interrupted] Job '%s': suppressing interrupted-run notice - automatic re-run "
                            "after the restart pending", job.get("id"))
                content, blocked, _silent, acked, incident = out
                return content, blocked, True, acked, incident
        except Exception:  # noqa: BLE001 - deliver the notice as Hermes would
            logger.warning("[resume-interrupted] cron job %s: re-run notice check failed", job.get("id"),
                           exc_info=True)
        return out

    for fn, orig in ((_record_run_outcome, original_outcome), (clear_state, original_clear),
                     (plan_retry, original_plan), (is_retry_fire, original_is_retry_fire),
                     (is_retry_run, original_is_retry_run), (mark_running_jobs_interrupted, original_interrupted),
                     (mark_job_run, original_mark), (_run_with_fire_claim_heartbeat, original_heartbeat),
                     (_compose_run_delivery, original_compose)):
        fn.__doc__ = orig.__doc__
        setattr(fn, "__wrapped__", orig)
        setattr(fn, _CRON_MARK, True)
    cj._record_run_outcome = _record_run_outcome
    ur.clear_state = clear_state
    ur.plan_retry = plan_retry
    ur.is_retry_fire = is_retry_fire
    ur.is_retry_run = is_retry_run
    cs.mark_running_jobs_interrupted = mark_running_jobs_interrupted
    cs._run_with_fire_claim_heartbeat = _run_with_fire_claim_heartbeat
    cs._compose_run_delivery = _compose_run_delivery
    # mark_job_run: cron.jobs and every loaded module that bound it by name (cron.scheduler, tools.cronjob_tools).
    rebound = [name for name, mod in list(sys.modules.items())
               if mod is not None and getattr(mod, "mark_job_run", None) is original_mark]
    for name in rebound:
        setattr(sys.modules[name], "mark_job_run", mark_job_run)
    logger.info("[resume-interrupted] installed: cron occurrences interrupted by a gateway stop re-run after %s (%s; "
                "mark_job_run rebound in %s)", "/".join(f"{d}s" for d in _CRON_DELAYS_SECONDS), _CRON_KEY,
                ", ".join(sorted(rebound)))


# ---------------------------------------------------------------- local (Desktop) startup resume
_LOCAL_RESUME = "_resume_interrupted_local_resume"
_LOCAL_RESUME_PRODUCER = "resume-interrupted"


def _needs_local_resume(adapter, event) -> bool:
    """The synthetic resume would be dropped by ``adapter.handle_message``: a LOCAL (Desktop) session, whose
    ``LocalSessionAdapter`` never gets a gateway message handler, or any adapter without one."""
    from gateway.config import Platform

    source = getattr(event, "source", None)
    return getattr(source, "platform", None) == Platform.LOCAL or not getattr(adapter, "_message_handler", None)


def _release_pre_claim(runner, session_key) -> bool:
    """Free the slot ``_schedule_resume_pending_sessions`` pre-claimed, only while it is still the pending
    sentinel (a real agent or another claim is never touched). The authority's drain refuses to claim a
    head while the route's running slot is held (``_classic_turn_holds`` -> pause ``session_busy``) and
    ``_handle_message`` would park an internal event behind it, so neither route may run with it held."""
    from gateway.run import _AGENT_PENDING_SENTINEL

    state = runner._peek_session_state(session_key)
    if state is not None and state.turn.agent is _AGENT_PENDING_SENTINEL:
        runner._release_running_agent_state(session_key)
        return True
    return False


async def _enter_profile_scope(stack, runner, source, session_key) -> None:
    """Enter the owner profile's runtime scope (as the primary message handler does for every inbound), so
    ``active_authority`` resolves the authority serving that profile; the launch scope otherwise."""
    try:
        from gateway.run import _async_profile_runtime_scope

        home = runner._resolve_profile_home_for_source(source)
        if home:
            await stack.enter_async_context(_async_profile_runtime_scope(Path(home)))
    except Exception as exc:  # noqa: BLE001 - unscoped code belongs to the launch profile
        logger.warning("[resume-interrupted] local resume: %s profile scope unavailable (%s: %s); using the "
                       "launch scope", session_key, type(exc).__name__, exc)


async def _restore_local_route(runner, session_key, reason) -> None:
    """Restore a local session boot left unrestored BEFORE admitting (``admit_route_wake`` would do it itself):
    a cold ``publish_local_session`` republishes the route from the receipt's entry, which carries no
    ``resume_pending`` (only ``yolo`` is kept), and the turn runner adds the recovery note only while that
    marker is set. A marker the restore dropped is stamped again (same reason)."""
    from gateway.session_local_recovery import restore_completion_route

    try:
        restore_completion_route(runner, session_key)  # no-op for a live (already restored) local session
    except Exception as exc:  # noqa: BLE001 - admit_route_wake retries it and reports its own refusal
        logger.warning("[resume-interrupted] local resume: %s route restore failed (%s: %s)", session_key,
                       type(exc).__name__, exc)
    entry = runner.session_store.lookup_by_session_key(session_key)
    if entry is not None and not entry.resume_pending:
        ok = await runner.async_session_store.mark_resume_pending(session_key, reason)
        logger.info("[resume-interrupted] local resume: %s marker dropped by the local route restore; "
                    "mark_resume_pending(%s)=%s; readback %s", session_key, reason, ok,
                    _entry_state(runner.session_store.lookup_by_session_key(session_key)))


async def local_resume(runner, adapter, event, session_key) -> str:
    """Start the startup auto-resume turn of a session whose adapter cannot take inbound (Desktop).

    The empty-text resume is admitted to the session authority's durable FIFO the way a local wake is
    (``session_automation.admit_route_wake``: ``local_automation_v1`` on the live session's own source). The
    drain runs it through ``execute_admission`` -> ``runner._handle_message`` -> the turn runner, whose
    ``_prepare_inbound_message_text`` replaces the empty text with the gateway's recovery note once (the
    routing entry is ``resume_pending``). When no authority or live local route takes it, the runner's own
    message handler (the one messaging adapters are wired with) runs it instead. Returns the route taken."""
    from contextlib import AsyncExitStack

    released = _release_pre_claim(runner, session_key)
    store = runner.session_store
    entry = store.lookup_by_session_key(session_key)
    if entry is None or not getattr(entry, "resume_pending", False):
        # The turn runner injects the note only while the marker is set: an empty turn would reach the model.
        logger.info("[resume-interrupted] local resume: %s skipped: routing entry %s (slot released=%s)",
                    session_key, _entry_state(entry), released)
        return "skipped"
    reason = getattr(entry, "resume_reason", None) or "restart_timeout"
    source = event.source
    async with AsyncExitStack() as stack:
        await _enter_profile_scope(stack, runner, source, session_key)
        await _restore_local_route(runner, session_key, reason)
        from gateway import session_automation as sauto

        admitted = await sauto.admit_route_wake(runner, adapter, source, "", _LOCAL_RESUME_PRODUCER)
        if admitted:
            logger.info("[resume-interrupted] local resume: %s admitted to the session FIFO (local_automation_v1, "
                        "empty text: the turn runner adds the recovery note; pre-claim released=%s)",
                        session_key, released)
            return "fifo"
        handler = runner._primary_message_handler()
        logger.info("[resume-interrupted] local resume: %s has no live authority route; running the turn "
                    "through the gateway message handler (pre-claim released=%s)", session_key, released)
        response = await handler(event)
        logger.info("[resume-interrupted] local resume: %s turn returned via the gateway message handler "
                    "(%d chars)", session_key, len(response) if isinstance(response, str) else 0)
        return "handler"


def _install_local_resume() -> None:
    """Wrap ``GatewayStartupMixin._run_startup_resume_event``: a LOCAL / handler-less adapter takes ``local_resume``
    instead of ``adapter.handle_message`` (which drops the event); every other adapter keeps the original."""
    from gateway.run_startup import GatewayStartupMixin

    original = GatewayStartupMixin._run_startup_resume_event
    if getattr(original, _LOCAL_RESUME, False):
        return

    async def _run_startup_resume_event(self, adapter, event, session_key):
        try:
            superseded = startup_resume_superseded(self, session_key)
        except Exception:  # noqa: BLE001 - unknown: run it, as before the check existed
            logger.warning("[resume-interrupted] superseded check failed for %s", session_key, exc_info=True)
            superseded = False
        if superseded:
            _release_pre_claim(self, session_key)
            return None
        try:
            n = count_resume_attempt(session_key)
            logger.info("[resume-interrupted] startup resume of %s: attempt %d of this interruption", session_key, n)
        except Exception:  # noqa: BLE001 - the counter must never block the resume
            logger.warning("[resume-interrupted] attempts: counting %s failed", session_key, exc_info=True)
        try:
            local = _needs_local_resume(adapter, event)
        except Exception:  # noqa: BLE001 - unknown: keep the gateway's own path
            logger.warning("[resume-interrupted] local resume check failed for %s", session_key, exc_info=True)
            local = False
        if not local:
            return await original(self, adapter, event, session_key)
        try:
            await local_resume(self, adapter, event, session_key)
        except Exception as exc:  # noqa: BLE001 - never break startup; the marker stays for the next message
            logger.warning("[resume-interrupted] local resume: %s FAILED (%s: %s); resume_pending stays set, so the "
                           "next message gets the recovery note", session_key, type(exc).__name__, exc,
                           exc_info=True)
        finally:
            try:
                _release_pre_claim(self, session_key)  # the original's finally: never leave the sentinel behind
            except Exception:  # noqa: BLE001
                logger.warning("[resume-interrupted] local resume: %s slot release failed", session_key,
                               exc_info=True)

    _run_startup_resume_event.__doc__ = original.__doc__
    setattr(_run_startup_resume_event, _LOCAL_RESUME, True)
    GatewayStartupMixin._run_startup_resume_event = _run_startup_resume_event
    logger.info("[resume-interrupted] installed: startup auto-resume of local (Desktop) sessions goes through the "
                "session FIFO")


# --- Custom resume recovery note (gateway.resume_recovery_note) -------------------------------------------------
_NOTE = "_resume_interrupted_note"
_NOTE_FIELD = "resume_recovery_note"
_NOTE_KEY = f"{_CONFIG_SECTION}.{_NOTE_FIELD}"
_NOTE_FN = "build_resume_recovery_note"
_NOTE_PLACEHOLDER = re.compile(r"\{(reason|message|calls)\}")


_RESUMED_DISPLAY_KIND = "auto_continue"  # upstream's RESUMED_DISPLAY_KIND; 1.0.4 Desktop: "resumed interrupted turn"
_NOTE_KIND = "_resume_interrupted_note_kind"
_note_built: contextvars.ContextVar = contextvars.ContextVar("resume_interrupted_note_built", default=None)


def recovery_reason_phrase(reason) -> str:
    """The reason phrase ``build_resume_recovery_note`` puts in its note (same mapping)."""
    return ("a gateway restart" if reason == "restart_timeout"
            else "a gateway shutdown" if reason == "shutdown_timeout" else "a gateway interruption")


def resolve_note_template(owner=None) -> tuple:
    """``(template or None, profile the value came from)`` for ``gateway.resume_recovery_note``, resolved as
    upstream's ``recovery_note_template``.

    *owner* is the HERMES_HOME of the profile that owns the turn; None means the active profile scope
    (``get_hermes_home()``: the turn runner runs every turn under its owner's ``_profile_runtime_scope``).
    The owner's config.yaml is read first, then the launch profile's; absent or null means "not set here".
    The first profile that sets the key decides: a non-blank string is the template, while an empty or blank
    string (``resume_recovery_note: ""``: keep the built-in note although the launch profile sets one) or a
    non-string value gives None, the built-in note, without consulting the launch profile. An unreadable
    config.yaml on the chain gives the built-in note as well. A non-string and an unreadable file are logged once
    at WARNING. Never raises for a config problem."""
    from gateway.host_attach import profile_name_for_home
    from hermes_constants import get_hermes_home

    launch_home = _launch_home()
    owner = Path(owner) if owner is not None else Path(get_hermes_home())
    homes = [launch_home]
    if not _same_home(owner, launch_home):
        homes.insert(0, owner)
    for home in homes:
        name = profile_name_for_home(home) + ("(launch)" if home is launch_home else "")
        try:
            value = _read_toggle(home, _NOTE_FIELD)
        except Exception as exc:  # noqa: BLE001 - unreadable config means unset: the built-in note
            _warn_once((name, _NOTE_FIELD, "unreadable"),
                       "[resume-interrupted] %s unreadable in profile %s (%s); using the built-in note",
                       _NOTE_KEY, name, exc)
            return None, f"{name}:unreadable"
        if value is _MISSING:
            continue
        if isinstance(value, str):
            return (value, name) if value.strip() else (None, f"{name}:empty")
        _warn_once((name, _NOTE_FIELD, "type"),
                   "[resume-interrupted] %s=%r in profile %s is not a string; using the built-in note",
                   _NOTE_KEY, value, name)
        return None, f"{name}:invalid"
    return None, "built-in"


def render_recovery_note(template: str, reason, message, history) -> str:
    """Fill *template*: ``{reason}`` -> reason phrase, ``{message}`` -> the user's new text (may be empty),
    ``{calls}`` -> ``unanswered_tool_calls_record(history)``. One pass, so text a placeholder brings in is
    never expanded again; every other brace stays literal. Without ``{calls}`` a non-empty record is
    appended; without ``{message}`` a non-empty message follows the note after a blank line, as with the
    built-in note (the model must still see the user's new words)."""
    from gateway.run_resume_evidence import unanswered_tool_calls_record

    message = message if isinstance(message, str) else ""
    calls = unanswered_tool_calls_record(history if history is not None else ())
    values = {"reason": recovery_reason_phrase(reason), "message": message, "calls": calls}
    note = _NOTE_PLACEHOLDER.sub(lambda m: values[m.group(1)], template)
    if "{calls}" not in template and calls:
        note += calls
    if "{message}" not in template and message:
        note += f"\n\n{message}"
    return note


def _wrap_recovery_note(original):
    def build_resume_recovery_note(reason, message="", *, interactive=True, history=(), **kwargs):
        """``gateway.run.build_resume_recovery_note`` with ``gateway.resume_recovery_note`` applied: the
        owner profile's template, else the launch profile's, else the built-in note exactly as Hermes builds it."""
        built = _note_built.get()
        if built is not None:
            built.append(reason)
        try:
            template, source = resolve_note_template()
        except Exception:  # noqa: BLE001 - the recovery note must always be produced
            logger.warning("[resume-interrupted] %s lookup failed; using the built-in note", _NOTE_KEY, exc_info=True)
            template, source = None, "error"
        if template is not None:
            try:
                note = render_recovery_note(template, reason, message, history)
                logger.info("[resume-interrupted] resume recovery note from %s (profile %s, reason=%s, message=%s)",
                            _NOTE_KEY, source, reason, "yes" if message else "no")
                return note
            except Exception:  # noqa: BLE001
                logger.warning("[resume-interrupted] %s from profile %s could not be rendered; using the built-in note",
                               _NOTE_KEY, source, exc_info=True)
        return original(reason, message, interactive=interactive, history=history, **kwargs)

    build_resume_recovery_note.__doc__ = original.__doc__
    setattr(build_resume_recovery_note, "__wrapped__", original)  # the built-in note, for checks and unwrapping
    setattr(build_resume_recovery_note, _NOTE, True)
    return build_resume_recovery_note


def _install_recovery_note() -> None:
    """Wrap ``gateway.run.build_resume_recovery_note``. Its callers look it up when they run: run.py's
    ``_prepare_resume_pending_message`` through the module global, ``run_turn_runner._prepare_turn_message``
    (and a newer ``session_crash_resume``) through a function-local ``from gateway.run import``. Any loaded
    ``gateway.*`` module that bound the original at import time is rebound as well."""
    import sys

    from gateway import run as gateway_run

    current = getattr(gateway_run, _NOTE_FN)
    if getattr(current, _NOTE, False):
        return
    wrapped = _wrap_recovery_note(current)
    setattr(gateway_run, _NOTE_FN, wrapped)
    rebound = [name for name, mod in list(sys.modules.items())
               if mod is not None and mod is not gateway_run and (name == "gateway" or name.startswith("gateway."))
               and getattr(mod, _NOTE_FN, None) is current]
    for name in rebound:
        setattr(sys.modules[name], _NOTE_FN, wrapped)
    logger.info("[resume-interrupted] installed: %s customises the resume recovery note%s", _NOTE_KEY,
                f" (also rebound in {', '.join(sorted(rebound))})" if rebound else "")


def _install_resumed_display_kind() -> None:
    """Type the stored user row of an empty-text resume turn (the startup auto-resume, whose stored row IS the
    recovery note) as ``auto_continue``, as upstream stores a boot resume's note: every surface then shows a quiet
    "resumed interrupted turn" line instead of a user bubble holding the system note. A resume with the person's own
    text keeps their row untouched."""
    from gateway.run_turn_runner import TurnRunner

    original = TurnRunner._prepare_turn_message
    if getattr(original, _NOTE_KIND, False):
        return

    def _prepare_turn_message(self, agent_history):
        ctx = self._ctx
        had_text = isinstance(ctx.message, str) and bool(ctx.message.strip())
        built: list = []
        token = _note_built.set(built)
        try:
            out = original(self, agent_history)
        finally:
            _note_built.reset(token)
        try:
            if (built and not had_text and isinstance(ctx.message, str) and ctx.message.strip()
                    and not getattr(ctx, "persist_user_display_kind", None)):
                ctx.persist_user_display_kind = _RESUMED_DISPLAY_KIND
                logger.info("[resume-interrupted] %s: resume turn's stored note typed %s (shown as a resume notice, "
                            "not a user message)", getattr(ctx, "session_key", "?"), _RESUMED_DISPLAY_KIND)
        except Exception:  # noqa: BLE001 - presentation only; the turn runs either way
            logger.warning("[resume-interrupted] typing the resume note row failed", exc_info=True)
        return out

    _prepare_turn_message.__doc__ = original.__doc__
    setattr(_prepare_turn_message, "__wrapped__", original)
    setattr(_prepare_turn_message, _NOTE_KIND, True)
    TurnRunner._prepare_turn_message = _prepare_turn_message


_install_holds_admission()
_install_probe()
try:
    _install_recovery_note()
except Exception:  # noqa: BLE001 - never raise at import; without it the built-in note is used
    logger.warning("[resume-interrupted] %s not installed", _NOTE_KEY, exc_info=True)
try:
    _install_resumed_display_kind()
except Exception:  # noqa: BLE001 - never raise at import; without it the note is stored as a plain user row
    logger.warning("[resume-interrupted] resume note display kind not installed", exc_info=True)
try:
    _install_local_resume()
except Exception:  # noqa: BLE001 - never raise at import; without it local chats resume on the next message
    logger.warning("[resume-interrupted] local startup resume not installed", exc_info=True)
try:
    _install_toggle()
except Exception:  # noqa: BLE001 - never raise at import; without the gate every candidate resumes
    logger.warning("[resume-interrupted] %s gate not installed", _CONFIG_KEY, exc_info=True)
try:
    _install_user_stop()
except Exception:  # noqa: BLE001 - never raise at import; without it a crash right after a Stop may resume it
    logger.warning("[resume-interrupted] Stop record not installed", exc_info=True)
try:
    _install_resume_claims()
except Exception:  # noqa: BLE001 - never raise at import; without it a reconnect may replay a resume
    logger.warning("[resume-interrupted] startup resume claims not installed", exc_info=True)
try:
    _install_unknown_resolver()
except Exception:  # noqa: BLE001 - never raise at import; without it Hermes' pause stays as it is
    logger.warning("[resume-interrupted] %s resolver not installed", _RESOLVE_KEY, exc_info=True)
try:
    _install_shutdown_mark()
    _install_clear_guard()
except Exception:  # noqa: BLE001 - never raise at import; without it the gateway's own mark stands
    logger.warning("[resume-interrupted] forced shutdown mark not installed", exc_info=True)
try:
    _install_restart_guard_replay()
    _install_unattended_capture()
    logger.info("[resume-interrupted] installed: chats whose lost turn was resolved at boot are resumed (%s)",
                _CONFIG_KEY)
except Exception:  # noqa: BLE001 - never raise at import; without it such chats answer on the next message
    logger.warning("[resume-interrupted] boot resume of resolved sessions not installed", exc_info=True)
try:
    _install_cron_retry()
except Exception:  # noqa: BLE001 - never raise at import; without it interrupted cron runs wait for their slot
    logger.warning("[resume-interrupted] %s not installed", _CRON_KEY, exc_info=True)
