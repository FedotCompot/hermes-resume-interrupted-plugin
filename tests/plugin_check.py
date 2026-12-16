"""Behavioural checks for the resume-interrupted plugin (v1.3.1), offline, against the real Hermes 1.0.4
classes under /opt/hermes, in a throwaway HERMES_HOME. Never touches /opt/data state.

Run:  PYTHONPATH=/opt/hermes /opt/hermes/.venv/bin/python plugin_check.py <path to plugin __init__.py>
"""
import asyncio
import importlib.util
import io
import json
import logging
import os
import sys
import tempfile
from datetime import timedelta
from pathlib import Path
from types import SimpleNamespace

PLUGIN = sys.argv[1] if len(sys.argv) > 1 else "/opt/data/plugins/resume-interrupted/__init__.py"
HOME = tempfile.mkdtemp(prefix="ri-home-", dir=os.environ.get("RI_TMP", "/tmp"))
os.environ["HERMES_HOME"] = HOME
assert not HOME.startswith("/opt/data"), HOME

LOG = io.StringIO()
handler = logging.StreamHandler(LOG)
handler.setLevel(logging.INFO)
logging.basicConfig(level=logging.WARNING)
logging.getLogger("hermes_plugins.resume_interrupted").setLevel(logging.INFO)
logging.getLogger("hermes_plugins.resume_interrupted").addHandler(handler)

spec = importlib.util.spec_from_file_location("hermes_plugins.resume_interrupted", PLUGIN)
ri = importlib.util.module_from_spec(spec)
sys.modules[spec.name] = ri
spec.loader.exec_module(ri)

from gateway.config import GatewayConfig, Platform  # noqa: E402
from gateway.run import GatewayRunner  # noqa: E402
from gateway.session import SessionSource, SessionStore  # noqa: E402

RESULTS = []


def check(name, cond, detail=""):
    RESULTS.append((name, bool(cond)))
    print(("PASS " if cond else "FAIL ") + name + (f"  [{detail}]" if detail and not cond else ""))


def log_has(text):
    return text in LOG.getvalue()


def make_runner(store):
    runner = object.__new__(GatewayRunner)
    runner.session_store = store
    runner._restart_requested = False
    runner._draining = True
    return runner


def make_session(store, chat_id):
    source = SessionSource(platform=Platform.LOCAL, chat_id=chat_id, chat_type="dm", user_id="u1")
    return store.get_or_create_session(source)


# ---------------------------------------------------------------- A: shutdown mark
async def check_shutdown_mark():
    store = SessionStore(Path(HOME) / "sessions", GatewayConfig())
    runner = make_runner(store)
    skipped = make_session(store, "local-skipped")
    plain = make_session(store, "local-plain")
    runner._session_state(skipped.session_key).turn.agent = object()
    runner._session_state(plain.session_key).turn.agent = object()
    # The gateway's own rule skips this one (private reply / _no_restart_resume verdict).
    runner._restart_resume_skipped = lambda key: key == skipped.session_key
    marked = await GatewayRunner._mark_running_sessions_resume_pending(runner, "mark_resume_pending")
    e1 = store.lookup_by_session_key(skipped.session_key)
    e2 = store.lookup_by_session_key(plain.session_key)
    check("A1 gateway-skipped session force-marked resume_pending",
          e1.resume_pending and e1.resume_reason == "shutdown_timeout", ri._entry_state(e1))
    check("A2 normally marked session keeps the gateway's mark", e2.resume_pending, ri._entry_state(e2))
    check("A3 forced key returned to the caller", skipped.session_key in marked and plain.session_key in marked,
          marked)
    check("A4 INFO line names skip reason and FORCED + readback",
          log_has(f"mark_resume_pending: {skipped.session_key} gateway_marked=False skip=restart_resume_skipped "
                  "-> FORCED mark_resume_pending(shutdown_timeout)=True; readback resume_pending=True"))
    check("A5 INFO line for the gateway-marked session",
          log_has(f"{plain.session_key} gateway_marked=True skip=- -> marker present"))
    # The turn's own end-of-turn clear must not erase a post-timeout shutdown marker.
    cleared = await runner.async_session_store.clear_resume_pending(skipped.session_key)
    check("A6 clear_resume_pending refused after the post-timeout mark",
          cleared is False and store.lookup_by_session_key(skipped.session_key).resume_pending)
    # Pre-drain marks are not guarded (the graceful-drain path clears sessions that finished in time).
    other = make_session(store, "local-predrain")
    runner._session_state(other.session_key).turn.agent = object()
    runner._restart_resume_skipped = lambda key: True
    keys = await GatewayRunner._mark_running_sessions_resume_pending(runner, "pre-drain mark_resume_pending")
    check("A7 pre-drain forced mark returned", other.session_key in keys, keys)
    check("A8 pre-drain mark stays clearable", store.clear_resume_pending(other.session_key) is True
          and not store.lookup_by_session_key(other.session_key).resume_pending)
    # Suspended sessions are never marked.
    susp = make_session(store, "local-suspended")
    store.suspend_session(susp.session_key)
    runner._session_state(susp.session_key).turn.agent = object()
    await GatewayRunner._mark_running_sessions_resume_pending(runner, "mark_resume_pending")
    check("A9 suspended session not marked", not store.lookup_by_session_key(susp.session_key).resume_pending)


# ---------------------------------------------------------------- B: boot resume of resolved sessions
class FakeStateDB:
    """The two state.db tables lost_turn_finished reads, in memory, behind the holder/_read_ctx accessors."""

    def __init__(self):
        import sqlite3
        from contextlib import contextmanager

        self.conn = sqlite3.connect(":memory:", check_same_thread=False)
        self.conn.row_factory = sqlite3.Row
        self.conn.executescript(
            "CREATE TABLE session_admissions (admission_id TEXT, target_session_id TEXT, payload_json TEXT, "
            "lineage_json TEXT);"
            "CREATE TABLE messages (id INTEGER PRIMARY KEY, session_id TEXT, role TEXT, content TEXT, tool_calls TEXT, "
            "display_kind TEXT, finish_reason TEXT, platform_message_id TEXT);")

        @contextmanager
        def _read_ctx():
            yield self.conn

        self.holder = lambda: SimpleNamespace(_read_ctx=_read_ctx)

    def turn(self, admission_id, sid, payload=None, lineage=()):
        self.conn.execute("INSERT INTO session_admissions VALUES (?,?,?,?)",
                          (admission_id, sid, json.dumps(payload or {}), json.dumps(list(lineage))))

    def msg(self, sid, role, content="", tool_calls=None, display_kind=None, finish_reason=None, mid=None):
        self.conn.execute("INSERT INTO messages (session_id, role, content, tool_calls, display_kind, finish_reason, "
                          "platform_message_id) VALUES (?,?,?,?,?,?,?)",
                          (sid, role, content, tool_calls, display_kind, finish_reason, mid))


class FakeAdmissions:
    def __init__(self):
        self.rows = {}  # sid -> list of rows (pending only)
        self._store = FakeStateDB()

    def list(self, *, session_id, pending_only=True):
        return [r for r in self.rows.get(session_id, []) if r.status in ("queued", "started", "unknown")]


class FakeStateMeta:
    def __init__(self):
        self.data = {}

    def set(self, key, value):
        self.data[key] = value

    def list_prefix(self, prefix):
        return tuple(SimpleNamespace(key=k, value=v) for k, v in self.data.items() if k.startswith(prefix))


def make_authority(runner, store, sessions):
    persistence = SimpleNamespace(admissions=FakeAdmissions(), scope=SimpleNamespace(hermes_home_key="hk-test"),
                                  state_meta=FakeStateMeta(), runtime=SimpleNamespace(closes=[]))
    persistence.runtime.viewer_closes = lambda: list(persistence.runtime.closes)
    resolved = []

    async def resolve_unknown_as_owner(ref, admission_id, generation):
        resolved.append(admission_id)
        rows = persistence.admissions.rows.get(ref.session_id, [])
        persistence.admissions.rows[ref.session_id] = [r for r in rows if r.admission_id != admission_id]

    auth = SimpleNamespace(profile_id=HOME, runner=runner, sessions=sessions, executing={}, pending_results={},
                           epoch=7, retiring=False, persistence=persistence,
                           resolve_unknown_as_owner=resolve_unknown_as_owner)
    return auth, resolved


async def check_boot_resume():
    store = SessionStore(Path(HOME) / "sessions-b", GatewayConfig())
    runner = make_runner(store)
    runner._draining = False
    person = make_session(store, "local-person")
    queued = make_session(store, "local-queued")
    automation = make_session(store, "local-automation")
    bystander = make_session(store, "local-bystander")  # marked by the gateway, not by this pass
    store.mark_resume_pending(bystander.session_key, "shutdown_timeout")
    sessions = {e.session_id: SimpleNamespace(route=e.session_key) for e in (person, queued, automation)}
    auth, resolved = make_authority(runner, store, sessions)
    row = lambda aid, status, epoch=3: SimpleNamespace(admission_id=aid, status=status, owner_epoch=epoch,
                                                       generation=1)
    auth.persistence.admissions.rows = {
        person.session_id: [row("a-person", "unknown")],
        queued.session_id: [row("a-lost", "unknown"), row("a-saved", "queued")],
    }
    # Hermes settled an automation turn of this store at boot (captured by the settle wrapper).
    ri._settled_unattended["hk-test"] = {automation.session_id}

    calls = []

    def scheduler():
        only = ri._only_keys.get()
        cands = GatewayRunner._resume_pending_candidates(runner)
        calls.append((only, [c.session_key for c in cands or []]))
        return len(cands or [])

    runner._schedule_resume_pending_sessions = scheduler
    # A first, gateway-owned candidate pass this boot (records one restart-loop boot).
    GatewayRunner._resume_pending_candidates(runner)
    boots_path = Path(HOME) / "gateway" / "restart_loop.json"
    boots_before = len(json.loads(boots_path.read_text())["boots"]) if boots_path.exists() else 0

    sids: list = []
    n = await ri.resolve_boot_unknown(auth, {person.session_id: "unknown_execution",
                                             queued.session_id: "unknown_execution"}, sids)
    check("B1 both paused sessions resolved as /discard", n == 2 and set(resolved) == {"a-person", "a-lost"},
          (n, resolved))
    check("B2 only the session with nothing queued is handed on", sids == [person.session_id], sids)
    scheduled = await ri.resume_recovered_sessions(auth, sids)
    ep = store.lookup_by_session_key(person.session_key)
    ea = store.lookup_by_session_key(automation.session_key)
    eq = store.lookup_by_session_key(queued.session_key)
    check("B3 resolved person session marked restart_interrupted",
          ep.resume_pending and ep.resume_reason == "restart_interrupted" and ep.last_resume_marked_at, ri._entry_state(ep))
    check("B4 settled automation session marked restart_interrupted",
          ea.resume_pending and ea.resume_reason == "restart_interrupted", ri._entry_state(ea))
    check("B5 session with saved messages left to its FIFO (not marked)", not eq.resume_pending, ri._entry_state(eq))
    check("B6 scheduler called once, restricted to the marked keys",
          len(calls) == 1 and calls[0][0] == frozenset({person.session_key, automation.session_key}), calls)
    check("B7 scheduler candidates exclude the bystander already handled by the first pass",
          sorted(calls[0][1]) == sorted([person.session_key, automation.session_key]), calls)
    check("B8 scheduled count returned", scheduled == 2, scheduled)
    boots_after = len(json.loads(boots_path.read_text())["boots"]) if boots_path.exists() else 0
    check("B9 restart-loop breaker not recorded twice in one boot", boots_after == boots_before,
          (boots_before, boots_after))
    check("B10 settled capture consumed", "hk-test" not in ri._settled_unattended)
    # A session still running (e.g. resumed by the first pass) is not scheduled again.
    running = make_session(store, "local-running")
    auth.sessions[running.session_id] = SimpleNamespace(route=running.session_key)
    runner._session_state(running.session_key).turn.agent = object()
    calls.clear()
    await ri.resume_recovered_sessions(auth, [running.session_id])
    check("B11 already-running session not marked or scheduled",
          not calls and not store.lookup_by_session_key(running.session_key).resume_pending, calls)
    # A lost turn whose final reply was already stored: resolved, never handed on for a recovery turn.
    done = make_session(store, "local-reply-stored")
    auth.sessions[done.session_id] = SimpleNamespace(route=done.session_key)
    auth.persistence.admissions.rows[done.session_id] = [row("a-done", "unknown")]
    db = auth.persistence.admissions._store
    db.turn("a-done", done.session_id)
    db.msg(done.session_id, "user", "deploy it", mid="a-done")
    db.msg(done.session_id, "assistant", "Deployed.")
    sids = []
    await ri.resolve_boot_unknown(auth, {done.session_id: "unknown_execution"}, sids)
    check("B12 lost turn whose final reply was stored: resolved, not handed on (upstream lost_turn_progress)",
          "a-done" in resolved and sids == [] and log_has(f"{done.session_id}: the lost turn's final reply was already "
                                                          "stored; not resumed"), (resolved, sids))
    # A turn its person stopped (recorded before the Stop was acknowledged) and a chat its person closed: resolved,
    # never resumed; a close a dead socket left stays resumable.
    from gateway.session_contract import SessionRef

    stopped, closed_s, orphan = (make_session(store, c) for c in ("local-stopped", "local-closed", "local-orphan"))
    for e, aid in ((stopped, "a-stopped"), (closed_s, "a-closed"), (orphan, "a-orphan")):
        auth.sessions[e.session_id] = SimpleNamespace(route=e.session_key)
        auth.persistence.admissions.rows[e.session_id] = [row(aid, "unknown")]
    auth.sessions[stopped.session_id].event_stream = SimpleNamespace(
        execution={"admission_id": "a-stopped", "execution_generation": 4})
    await ri.record_user_stop(auth, SessionRef(auth.profile_id, stopped.session_id), 3)  # stale generation
    stale = dict(auth.persistence.state_meta.data)
    await ri.record_user_stop(auth, SessionRef(auth.profile_id, stopped.session_id), 4)
    check("B13 record_user_stop: generation-fenced, keyed per session under upstream's state_meta prefix",
          stale == {} and auth.persistence.state_meta.data == {"crash_resume_declined:" + stopped.session_id: "a-stopped"},
          (stale, auth.persistence.state_meta.data))
    auth.persistence.runtime.closes = [(closed_s.session_id, json.dumps({"op": "1", "reason": "new_session"})),
                                       (orphan.session_id, json.dumps({"op": "2", "reason": "ws_orphan_reap"}))]
    sids = []
    await ri.resolve_boot_unknown(auth, {e.session_id: "unknown_execution" for e in (stopped, closed_s, orphan)}, sids)
    check("B14 stopped turn and person-closed chat resolved but not resumed; an orphan close stays resumable",
          {"a-stopped", "a-closed", "a-orphan"} <= set(resolved) and sids == [orphan.session_id]
          and log_has(f"{stopped.session_id}: its person stopped the lost turn; not resumed")
          and log_has(f"{closed_s.session_id}: its person closed the chat; not resumed"), sids)

    class Refusing:
        sessions = auth.sessions
        persistence = auth.persistence

        def authorize(self, actor, ref, scope):
            raise PermissionError("not yours")

    from gateway.session_authority import SessionAuthority

    auth.persistence.state_meta.data.clear()
    try:
        await SessionAuthority.interrupt(Refusing(), "intruder", SessionRef(auth.profile_id, stopped.session_id), 4)
        refused = False
    except PermissionError:
        refused = True
    check("B15 SessionAuthority.interrupt wrapper: an unauthorized Stop is refused before anything is recorded",
          refused and auth.persistence.state_meta.data == {}, auth.persistence.state_meta.data)


# ---------------------------------------------------------------- C: cron re-run after restart (upstream parity)
def check_cron():
    from cron import extra_fire
    from cron import jobs as cj
    from cron import scheduler as cs
    from cron import unreachable_retry as ur
    from cron.occurrences import scheduled_instant
    from hermes_time import now as hnow

    owner = "test-owner"
    reason = "Gateway shutdown (post-interrupt) killed the job's tool subprocess before the run finished."

    def job(jid):
        return cj.get_job(jid)

    def near(iso, seconds, tol=10):
        delta = (cj._parse_aware(iso) - hnow()).total_seconds()
        return abs(delta - seconds) <= tol

    def put_claim(jid, extra=False):
        def apply(jobs, _i, rec):
            rec["fire_claim"] = {"at": hnow().isoformat(), "by": owner, **({extra_fire._CLAIM_KEY: True} if extra else {})}
            cj.save_jobs(jobs)
            return True
        cj._with_job(jid, apply)

    def sweep(jid, extra=False, during=None, **snapshot_fields):
        """One in-flight fire of *jid* (the dispatch snapshot through the real _run_with_fire_claim_heartbeat)
        that the gateway's shutdown sweep books interrupted; *during(snapshot)* runs before the fire returns."""
        put_claim(jid, extra)
        rec = job(jid)
        snap = dict(rec, _scheduled_instant=None if extra else scheduled_instant(rec["next_run_at"]), **snapshot_fields)
        out = {}

        def run(_lost):
            key, token = cs._inflight_key(jid), object()
            with cs._running_lock:
                cs._running_fire_owners.setdefault(key, {})[token] = (owner, Path(HOME))
            try:
                out["marked"] = cs.mark_running_jobs_interrupted(reason)
            finally:
                with cs._running_lock:
                    cs._running_fire_owners.pop(key, None)
                    cs._interrupted_job_ids.discard(token)
            out["swept"] = id(snap) in ri._swept
            if during is not None:
                out["during"] = during(snap)
            return True

        cs._run_with_fire_claim_heartbeat(snap, run)
        out["released"] = id(snap) not in ri._swept
        return out

    j = cj.create_job("say hi", "every 2h", name="hourly-ish", repeat=10)
    jid = j["id"]

    def compose(snap):
        return cs._compose_run_delivery(snap, success=False, error="Interrupted by gateway shutdown",
                                        final_response="", output_file=None)

    r = sweep(jid, during=compose, execution_id="exec-1")
    j1 = job(jid)
    st = j1.get("restart_retry") or {}
    completed1 = (j1.get("repeat") or {}).get("completed")
    check("C1 sweep-booked scheduled occurrence: re-run 1/3 at ~60s",
          r["marked"] == [jid] and st.get("attempt") == 1 and near(j1["next_run_at"], 60), (r, j1.get("next_run_at"), st))
    check("C2 booking carries the attempt's execution_id (canonical_completions + ladder state)",
          st.get("execution_id") == "exec-1" and "exec-1" in j1.get("canonical_completions", []), st)
    check("C3 re-run instant is an authorised off-lattice fire, and a ladder rung for repeat",
          ur.is_retry_fire(j1, j1["next_run_at"])
          and ur.is_retry_run(dict(j1, _scheduled_instant=scheduled_instant(j1["next_run_at"]))))
    check("C4 the interrupted run's own failure notice is held back while the re-run is pending",
          r["during"][2] is True and r["swept"] and r["released"]
          and log_has("suppressing interrupted-run notice"), r)
    check("C5 log names the re-run as upstream does",
          log_has(f"Job 'hourly-ish': run interrupted by the gateway stopping - automatic re-run 1/3 in 60s"))
    # Canonical journal recovery of the same attempt: no second booking, a recovered success drops the re-run.
    cj.mark_job_run(jid, False, "recovered failure", execution_id="exec-1")
    check("C6 journal recovery of the interrupted attempt books nothing a second time",
          job(jid).get("restart_retry") == st and job(jid)["next_run_at"] == j1["next_run_at"])
    check("C7 the notice of a journal-recovered failure of that attempt is held back too",
          compose(dict(job(jid), execution_id="exec-1"))[2] is True)
    cj.mark_job_run(jid, True, execution_id="exec-1")
    j2 = job(jid)
    check("C8 recovered success of the interrupted attempt drops its pending re-run (natural schedule)",
          "restart_retry" not in j2 and near(j2["next_run_at"], 7200, 30) and log_has("recovered as completed"),
          (j2.get("next_run_at"), j2.get("restart_retry")))

    # Ladder: 60 / 300 / 900, then the natural occurrence; re-runs never count toward repeat.
    sweep(jid)
    sweep(jid)  # the re-run fire is interrupted again
    j3 = job(jid)
    check("C9 second interruption (of the re-run): re-run 2/3 at ~300s",
          (j3.get("restart_retry") or {}).get("attempt") == 2 and near(j3["next_run_at"], 300), j3.get("restart_retry"))
    sweep(jid)
    j4 = job(jid)
    check("C10 third interruption: re-run 3/3 at ~900s",
          (j4.get("restart_retry") or {}).get("attempt") == 3 and near(j4["next_run_at"], 900), j4.get("restart_retry"))
    sweep(jid)
    j5 = job(jid)
    check("C11 fourth interruption: ladder exhausted, natural schedule kept",
          "restart_retry" not in j5 and near(j5["next_run_at"], 7200, 30) and log_has("again after 3 automatic re-runs"),
          (j5.get("next_run_at"), j5.get("restart_retry")))
    check("C12 interrupted re-runs did not count toward repeat (only the first occurrence of each ladder did)",
          (j5.get("repeat") or {}).get("completed") == completed1 + 1, (completed1, j5.get("repeat")))

    # Only the sweep counts: a failure naming the stop outside it is a run's own failure.
    sweep(jid)
    cj.mark_job_run(jid, False, "Gateway shutting down")
    check("C13 a failure outside the sweep (even naming the stop) is not re-run and resets the ladder",
          "restart_retry" not in job(jid))
    cj.mark_job_run(jid, False, "Cancelled: user", status="cancelled")
    check("C14 a cancel is not re-run", "restart_retry" not in job(jid))
    # Skips.
    d = cj.create_job("x", "every 2h", name="disabled-one")
    cj.update_job(d["id"], {"enabled": False})
    sweep(d["id"])
    check("C15 disabled job not re-run", "restart_retry" not in job(d["id"]) and log_has("not re-run (disabled)"))
    p = cj.create_job("x", "every 2h", name="paused-one")
    cj.pause_job(p["id"], reason="test")
    sweep(p["id"])
    check("C16 paused job not re-run", "restart_retry" not in job(p["id"]))
    f = cj.create_job("x", "every 1m", name="fast-one")
    sweep(f["id"])
    check("C17 natural occurrence first: not re-run separately", "restart_retry" not in job(f["id"])
          and log_has("comes first, so it is not re-run separately"))
    m = cj.create_job("x", "every 2h", name="manual-one")
    sweep(m["id"], extra=True)
    check("C18 an interrupted run-now (extra fire) is not re-run", "restart_retry" not in job(m["id"]))
    o = cj.create_job("x", (hnow() + timedelta(hours=2)).isoformat(), name="one-shot")
    sweep(o["id"])
    check("C19 one-shot job not re-run", "restart_retry" not in (job(o["id"]) or {}))
    # Manual run while a re-run is parked: ladder reset and the natural slot restored.
    mm = cj.create_job("x", "every 2h", name="manual-two")
    sweep(mm["id"])
    parked = job(mm["id"])["restart_retry"]
    put_claim(mm["id"], extra=True)
    cj.mark_job_run(mm["id"], True)
    jm = job(mm["id"])
    check("C20 manual run resets the ladder and gives the schedule its own occurrence back",
          "restart_retry" not in jm and jm["next_run_at"] == parked["natural"], (jm.get("next_run_at"), parked))
    # Switch: upstream's cron.retry_interrupted, per profile; unreadable keeps it on.
    Path(HOME, "config.yaml").write_text("cron:\n  retry_interrupted: false\n")
    ri._cron_toggle_cache.clear()
    t = cj.create_job("x", "every 2h", name="toggle-off")
    sweep(t["id"])
    check("C21 cron.retry_interrupted=false: not re-run", "restart_retry" not in job(t["id"])
          and log_has("cron.retry_interrupted is off"))
    Path(HOME, "config.yaml").write_text("gateway:\n  retry_interrupted_cron: false\n")
    ri._cron_toggle_cache.clear()
    sweep(t["id"])
    check("C22 the pre-1.3.1 key gateway.retry_interrupted_cron is no longer read",
          (job(t["id"]).get("restart_retry") or {}).get("attempt") == 1)
    Path(HOME, "config.yaml").write_text("cron: [unclosed\n")
    ri._cron_toggle_cache.clear()
    u2 = cj.create_job("x", "every 2h", name="toggle-unreadable")
    sweep(u2["id"])
    check("C23 unreadable config.yaml keeps the re-run on (upstream default)",
          (job(u2["id"]).get("restart_retry") or {}).get("attempt") == 1)
    Path(HOME, "config.yaml").unlink()
    ri._cron_toggle_cache.clear()
    # Hard kill: not re-run (no recover_interrupted_executions hook any more).
    from cron import executions as ce
    check("C24 hard kill is not re-run: recover_interrupted_executions is Hermes' own",
          not getattr(ce.recover_interrupted_executions, ri._CRON_MARK, False)
          and not hasattr(ri, "arm_after_hard_kill"))
    check("C25 missing job tolerated", cj.mark_job_run("nope-missing", False, "Gateway shutting down") is False)


# ---------------------------------------------------------------- D: durable shutdown resume journal
def journal_file():
    return Path(HOME) / "resume_interrupted_journal.json"


def journal_sessions():
    path = journal_file()
    return json.loads(path.read_text())["sessions"] if path.exists() else None


def put_journal(sessions):
    journal_file().write_text(json.dumps({"version": 1, "sessions": sessions}))
    ri._journal_keys = None


def reset_breaker():
    """A fresh process: no boots recorded, and no verdict of this process yet (one process = one boot)."""
    (Path(HOME) / "gateway" / "restart_loop.json").unlink(missing_ok=True)
    ri._boot_guard_verdict.clear()


def boots():
    path = Path(HOME) / "gateway" / "restart_loop.json"
    return len(json.loads(path.read_text())["boots"]) if path.exists() else 0


def lose_marker(store, key):
    """What the 16 Dec boot saw: the routing entry loaded without its shutdown marker."""
    with store._lock:
        entry = store._entries[key]
        entry.resume_pending, entry.resume_reason, entry.last_resume_marked_at = False, None, None


def candidates(runner, platform=None):
    from gateway import run_restored_delivery as rd

    out = rd.resume_pending_candidates(runner, platform)
    return None if out is None else [e.session_key for e in out]


def iso_ago(seconds):
    from datetime import datetime, timezone

    return (datetime.now(timezone.utc) - timedelta(seconds=seconds)).isoformat()


async def check_journal():
    from gateway.run import _auto_continue_freshness_window

    journal_file().unlink(missing_ok=True)
    ri._journal_keys = None
    store = SessionStore(Path(HOME) / "sessions-j", GatewayConfig())
    runner = make_runner(store)
    runner._restart_resume_skipped = lambda key: False
    lost = make_session(store, "local-journal-lost")
    runner._session_state(lost.session_key).turn.agent = object()
    # Pre-drain then post-timeout pass, as the gateway's stop runs them.
    await GatewayRunner._mark_running_sessions_resume_pending(runner, "pre-drain mark_resume_pending")
    first = journal_sessions() or {}
    await GatewayRunner._mark_running_sessions_resume_pending(runner, "mark_resume_pending")
    j = journal_sessions() or {}
    item = j.get(lost.session_key) or {}
    check("D1 post-timeout pass journals the running marked session",
          item.get("reason") == "shutdown_timeout" and item.get("marked_at") and item.get("profile")
          and item.get("phase") == "mark_resume_pending", j)
    check("D2 pre-drain pass journals too; post-timeout pass merges (one entry, updated)",
          lost.session_key in first and list(j) == [lost.session_key]
          and log_has("journal: wrote 1 session(s) (pre-drain mark_resume_pending"), (first, j))
    # Next boot: the routing entry came back without the marker; the gateway's enumeration misses it.
    ri._shutdown_marked.clear()
    runner._draining = False
    runner._session_state(lost.session_key).turn.agent = None
    lose_marker(store, lost.session_key)
    reset_breaker()
    before = boots()
    got = candidates(runner)
    e = store.lookup_by_session_key(lost.session_key)
    check("D3 boot re-marks a journaled session whose marker was lost (journal reason)",
          e.resume_pending and e.resume_reason == "shutdown_timeout" and e.last_resume_marked_at,
          ri._entry_state(e))
    check("D4 the re-marked session is in the returned candidate list", got == [lost.session_key], got)
    check("D5 journal file deleted once every entry is covered", not journal_file().exists(), journal_sessions())
    check("D6 restart-loop breaker recorded once for the boot (re-enumeration replays it)",
          boots() - before == 1, (before, boots()))
    check("D7 INFO line for the journal re-mark",
          log_has(f"journal: marked {lost.session_key} resume_pending(shutdown_timeout)=True"))
    store.clear_resume_pending(lost.session_key)

    # Already a candidate: left as it is, entry consumed; a stale, a suspended, a missing and a toggle-off
    # entry are dropped; nothing remains.
    present = make_session(store, "local-journal-present")
    store.mark_resume_pending(present.session_key, "restart_timeout")
    stamp = store.lookup_by_session_key(present.session_key).last_resume_marked_at
    stale = make_session(store, "local-journal-stale")
    lost2 = make_session(store, "local-journal-lost2")  # re-marked while another candidate exists
    susp = make_session(store, "local-journal-suspended")
    store.suspend_session(susp.session_key)
    window = _auto_continue_freshness_window()
    put_journal({
        present.session_key: {"reason": "shutdown_timeout", "marked_at": iso_ago(5), "profile": "default"},
        stale.session_key: {"reason": "shutdown_timeout", "marked_at": iso_ago(window + 600), "profile": "default"},
        lost2.session_key: {"reason": "bogus_reason", "marked_at": iso_ago(5), "profile": "default"},
        susp.session_key: {"reason": "shutdown_timeout", "marked_at": iso_ago(5), "profile": "default"},
        "agent:main:local:dm:no-such-chat": {"reason": "shutdown_timeout", "marked_at": iso_ago(5)},
    })
    reset_breaker()
    before = boots()
    got = candidates(runner)
    ep = store.lookup_by_session_key(present.session_key)
    check("D8 session already among the candidates untouched (reason and stamp kept)",
          present.session_key in (got or []) and ep.resume_reason == "restart_timeout"
          and ep.last_resume_marked_at == stamp, (got, ri._entry_state(ep)))
    e2 = store.lookup_by_session_key(lost2.session_key)
    check("D8b journaled session re-marked next to an existing candidate (unknown reason -> restart_interrupted)",
          sorted(got or []) == sorted([present.session_key, lost2.session_key])
          and e2.resume_reason == "restart_interrupted", (got, ri._entry_state(e2)))
    check("D9 stale journal entry dropped (not marked)",
          not store.lookup_by_session_key(stale.session_key).resume_pending
          and log_has(f"journal: dropped {stale.session_key}: marked "))
    check("D10 suspended and missing entries dropped (not marked)",
          not store.lookup_by_session_key(susp.session_key).resume_pending
          and log_has(f"journal: dropped {susp.session_key}: suspended")
          and log_has("journal: dropped agent:main:local:dm:no-such-chat: no routing entry"))
    check("D11 journal consumed and deleted; breaker recorded once although the candidates were enumerated twice",
          not journal_file().exists() and boots() - before == 1, (journal_sessions(), before, boots()))
    store.clear_resume_pending(present.session_key)
    store.clear_resume_pending(lost2.session_key)

    # gateway.auto_resume_interrupted=false on the owner (launch fallback): dropped, not marked.
    off = make_session(store, "local-journal-toggle-off")
    put_journal({off.session_key: {"reason": "shutdown_timeout", "marked_at": iso_ago(5), "profile": "default"}})
    Path(HOME, "config.yaml").write_text("gateway:\n  auto_resume_interrupted: false\n")
    try:
        got = candidates(runner)
    finally:
        Path(HOME, "config.yaml").unlink()
    check("D12 owner profile with auto_resume_interrupted=false: dropped, not marked",
          got == [] and not store.lookup_by_session_key(off.session_key).resume_pending
          and not journal_file().exists() and log_has(f"journal: dropped {off.session_key}: "
                                                       "gateway.auto_resume_interrupted=false"), got)

    # The shutdown side skips a toggle-off owner and suspended sessions as well.
    run_off = make_session(store, "local-journal-run-off")
    runner._session_state(run_off.session_key).turn.agent = object()
    Path(HOME, "config.yaml").write_text("gateway:\n  auto_resume_interrupted: false\n")
    try:
        await GatewayRunner._mark_running_sessions_resume_pending(runner, "mark_resume_pending")
    finally:
        Path(HOME, "config.yaml").unlink()
        runner._session_state(run_off.session_key).turn.agent = None
        ri._shutdown_marked.clear()
    check("D13 shutdown does not journal a toggle-off owner's session",
          run_off.session_key not in (journal_sessions() or {}), journal_sessions())
    store.clear_resume_pending(run_off.session_key)
    journal_file().unlink(missing_ok=True)
    ri._journal_keys = None

    # Corrupt journal: tolerated, deleted with a WARNING, the gateway's candidates returned unchanged.
    journal_file().write_text("{not json")
    ri._journal_keys = None
    got = candidates(runner)
    check("D14 corrupt journal tolerated and deleted", got == [] and not journal_file().exists()
          and log_has("is corrupt"), got)

    # Platform-scoped enumeration (adapter reconnect): another platform's entry is left for its own pass.
    disc_src = SessionSource(platform=Platform.DISCORD, chat_id="9001", chat_type="thread", user_id="u1")
    disc = store.get_or_create_session(disc_src)
    loc = make_session(store, "local-journal-platform")
    put_journal({
        disc.session_key: {"reason": "restart_timeout", "marked_at": iso_ago(5), "profile": "default",
                           "platform": "discord"},
        loc.session_key: {"reason": "restart_timeout", "marked_at": iso_ago(5), "profile": "default",
                          "platform": "local"},
    })
    reset_breaker()
    got = candidates(runner, Platform.LOCAL)
    check("D15 platform-scoped pass marks only its platform's entry",
          got == [loc.session_key] and store.lookup_by_session_key(loc.session_key).resume_reason == "restart_timeout"
          and not store.lookup_by_session_key(disc.session_key).resume_pending, got)
    check("D16 the other platform's entry stays in the journal", list(journal_sessions() or {}) == [disc.session_key],
          journal_sessions())
    store.clear_resume_pending(loc.session_key)

    # A clear_resume_pending (the turn finished, e.g. during a graceful drain) removes the entry.
    store.clear_resume_pending(disc.session_key)
    check("D17 clear_resume_pending of a journaled session removes its entry", not journal_file().exists(),
          journal_sessions())
    # The plugin's own restricted boot pass never consumes the journal.
    put_journal({loc.session_key: {"reason": "restart_timeout", "marked_at": iso_ago(5)}})
    token = ri._only_keys.set(frozenset({"x"}))
    try:
        candidates(runner)
    finally:
        ri._only_keys.reset(token)
    check("D18 restricted (only-keys) pass leaves the journal alone",
          list(journal_sessions() or {}) == [loc.session_key]
          and not store.lookup_by_session_key(loc.session_key).resume_pending)
    journal_file().unlink(missing_ok=True)
    ri._journal_keys = None

    # One process is one boot (upstream): adapter reconnects re-enumerate without recording more boots.
    again = make_session(store, "local-journal-reconnect")
    store.mark_resume_pending(again.session_key, "restart_timeout")
    reset_breaker()
    for platform in (None, Platform.LOCAL, None):
        candidates(runner, platform)
    check("G1 reconnect enumerations reuse this process's restart-loop verdict (one boot recorded)", boots() == 1,
          boots())
    store.clear_resume_pending(again.session_key)


# ---------------------------------------------------------------- E: local (Desktop) startup resume
class FakeAdapter:
    """``handler=None`` is a LocalSessionAdapter as 1.0.4 builds it: no gateway message handler."""

    def __init__(self, name, handler=None):
        self.name, self._message_handler, self._session_tasks = name, handler, {}
        self.handled = []

    async def handle_message(self, event):
        self.handled.append(event)


async def check_local_resume():
    from gateway import session_automation as sauto
    from gateway.platforms.base import MessageEvent, MessageType
    from gateway.run import _AGENT_PENDING_SENTINEL
    from gateway.run_startup import GatewayStartupMixin

    store = SessionStore(Path(HOME) / "sessions-e", GatewayConfig())
    runner = make_runner(store)
    runner._draining = False
    runner._persist_active_agents = lambda: None
    runner._resolve_profile_home_for_source = lambda source: None  # launch scope (no profile scope entered)
    admitted, handled, slot_at_call = [], [], []

    async def fake_admit(run, adapter, source, text, producer, *args, **kwargs):
        key = run._session_key_for_source(source)
        slot_at_call.append(run._peek_session_state(key).turn.agent)
        admitted.append((adapter, source, text, producer))
        return fake_admit.result if not isinstance(fake_admit.result, Exception) else _raise(fake_admit.result)

    def _raise(exc):
        raise exc

    async def primary(event):
        key = runner._session_key_for_source(event.source)
        slot_at_call.append(runner._peek_session_state(key).turn.agent)
        handled.append(event)
        if primary.fail:
            raise RuntimeError("handler boom")
        return "resumed"

    runner._primary_message_handler = lambda: primary
    original_admit = sauto.admit_route_wake
    sauto.admit_route_wake = fake_admit

    def scheduled(chat_id):
        """A resume_pending local session with the scheduler's pre-claim, plus its synthetic event."""
        entry = make_session(store, chat_id)
        store.mark_resume_pending(entry.session_key, "shutdown_timeout")
        runner._session_state(entry.session_key).turn.agent = _AGENT_PENDING_SENTINEL
        event = MessageEvent(text="", message_type=MessageType.TEXT, source=runner._restored_source(entry),
                             internal=True)
        return entry.session_key, event

    def slot(key):
        state = runner._peek_session_state(key)
        return state.turn.agent if state is not None else None

    try:
        check("E0 the plugin wraps _run_startup_resume_event",
              getattr(GatewayRunner._run_startup_resume_event, ri._LOCAL_RESUME, False))
        # 1. Local adapter without a handler: the FIFO (admit_route_wake) takes it, not adapter.handle_message.
        key, event = scheduled("local-resume-fifo")
        local = FakeAdapter("Local")
        fake_admit.result, primary.fail = True, False
        await GatewayRunner._run_startup_resume_event(runner, local, event, key)
        check("E1 local resume admitted to the session FIFO, not dropped by adapter.handle_message",
              len(admitted) == 1 and not local.handled and not handled, (admitted, local.handled))
        a_adapter, a_source, a_text, a_producer = admitted[0]
        check("E2 admitted with the local adapter, the event's source, empty text and the plugin producer",
              a_adapter is local and a_source is event.source and a_text == "" and a_producer == "resume-interrupted",
              admitted[0])
        check("E3 the pre-claimed sentinel was released before the admission (the drain would pause on it)",
              slot_at_call == [None], slot_at_call)
        check("E4 slot free after the resume dispatch", slot(key) is None, slot(key))
        check("E5 INFO line names the local resume", log_has(f"local resume: {key} admitted to the session FIFO"))

        # 2. No live authority route: the runner's primary message handler runs the event.
        admitted.clear(), slot_at_call.clear()
        key, event = scheduled("local-resume-handler")
        fake_admit.result = False
        await GatewayRunner._run_startup_resume_event(runner, local, event, key)
        check("E6 fallback: the gateway message handler gets the event (sentinel released first)",
              len(admitted) == 1 and handled == [event] and slot_at_call == [None, None] and not local.handled,
              (handled, slot_at_call))
        check("E7 fallback logged", log_has(f"local resume: {key} turn returned via the gateway message handler"))

        # 3. Failures are logged, never raised, and the slot is released.
        handled.clear()
        key, event = scheduled("local-resume-admit-fails")
        fake_admit.result = RuntimeError("admit boom")
        await GatewayRunner._run_startup_resume_event(runner, local, event, key)
        check("E8 admission failure logged at WARNING, not raised; slot released",
              log_has(f"local resume: {key} FAILED (RuntimeError: admit boom)") and slot(key) is None
              and not handled, slot(key))
        key, event = scheduled("local-resume-handler-fails")
        fake_admit.result, primary.fail = False, True
        await GatewayRunner._run_startup_resume_event(runner, local, event, key)
        check("E9 fallback handler failure logged at WARNING, not raised; slot released",
              log_has(f"local resume: {key} FAILED (RuntimeError: handler boom)") and slot(key) is None)
        primary.fail = False

        # 4. Marker already cleared: no empty turn is started (the note would not be injected).
        admitted.clear(), handled.clear()
        key, event = scheduled("local-resume-cleared")
        store.clear_resume_pending(key)
        fake_admit.result = True
        await GatewayRunner._run_startup_resume_event(runner, local, event, key)
        check("E10 cleared marker: nothing admitted or handled, slot released",
              not admitted and not handled and slot(key) is None and log_has(f"local resume: {key} skipped"))

        # 5. A slot held by a real agent (not the pre-claim) is never released by the wrapper.
        key, event = scheduled("local-resume-busy")
        agent = object()
        runner._session_state(key).turn.agent = agent
        await GatewayRunner._run_startup_resume_event(runner, local, event, key)
        check("E11 a real agent's slot is left alone", slot(key) is agent, slot(key))
        runner._session_state(key).turn.agent = None

        # 6. A messaging adapter with a handler keeps the gateway's path (adapter.handle_message).
        admitted.clear(), handled.clear()
        disc_src = SessionSource(platform=Platform.DISCORD, chat_id="4242", chat_type="thread", user_id="u1")
        disc = store.get_or_create_session(disc_src)
        store.mark_resume_pending(disc.session_key, "shutdown_timeout")
        runner._session_state(disc.session_key).turn.agent = _AGENT_PENDING_SENTINEL
        devent = MessageEvent(text="", message_type=MessageType.TEXT, source=disc_src, internal=True)
        discord = FakeAdapter("Discord", handler=primary)
        await GatewayRunner._run_startup_resume_event(runner, discord, devent, disc.session_key)
        check("E12 messaging adapter: adapter.handle_message called, FIFO and handler not used",
              discord.handled == [devent] and not admitted and not handled, (discord.handled, admitted))
        check("E13 messaging adapter: the original's finally released the unadopted sentinel",
              slot(disc.session_key) is None, slot(disc.session_key))

        # 7. The route restore dropping resume_pending (cold publish_local_session) is re-stamped.
        from gateway import session_local_recovery as slr
        original_restore = slr.restore_completion_route
        admitted.clear()
        key, event = scheduled("local-resume-restore-drops")

        def dropping_restore(run, session_key):
            store.clear_resume_pending(session_key)

        slr.restore_completion_route = dropping_restore
        try:
            fake_admit.result = True
            await GatewayRunner._run_startup_resume_event(runner, local, event, key)
        finally:
            slr.restore_completion_route = original_restore
        entry = store.lookup_by_session_key(key)
        check("E14 marker dropped by the route restore is stamped again before the admission",
              entry.resume_pending and entry.resume_reason == "shutdown_timeout" and len(admitted) == 1
              and log_has(f"local resume: {key} marker dropped by the local route restore"), ri._entry_state(entry))
    finally:
        sauto.admit_route_wake = original_admit


def check_recovery_note():
    """gateway.resume_recovery_note: the wrap of gateway.run.build_resume_recovery_note (1.3.0, 1.3.1)."""
    from gateway import run as grun
    from gateway.run_resume_evidence import unanswered_tool_calls_record
    from hermes_cli.config_store import ConfigStore
    from hermes_constants import reset_hermes_home_override, set_hermes_home_override

    def configure(home, text):
        path = Path(home, "config.yaml")
        if text is None:
            path.unlink(missing_ok=True)
        else:
            path.write_text(text)
        ConfigStore.clear_all_caches()

    def note_cfg(value):
        return "gateway:\n  resume_recovery_note: " + value + "\n"

    wrapped = grun.build_resume_recovery_note
    builtin = getattr(wrapped, "__wrapped__", None)
    check("N1 build_resume_recovery_note wrapped (marker, original kept as __wrapped__)",
          getattr(wrapped, "_resume_interrupted_note", False) and callable(builtin)
          and not getattr(builtin, "_resume_interrupted_note", False))
    # The two 1.0.4 call sites: run_turn_runner imports the name inside the function at call time, and run.py's
    # _prepare_resume_pending_message reads the module global. Both must see the wrapper.
    scope = {}
    exec("from gateway.run import build_resume_recovery_note", scope)  # what _prepare_turn_message runs
    check("N2 function-local `from gateway.run import build_resume_recovery_note` resolves the wrapper",
          scope["build_resume_recovery_note"] is wrapped)
    check("N3 run.py module global (used by _prepare_resume_pending_message) is the wrapper",
          grun._prepare_resume_pending_message.__globals__["build_resume_recovery_note"] is wrapped)

    calls_hist = [
        {"role": "user", "content": "deploy it"},
        {"role": "assistant", "content": "", "tool_calls": [
            {"id": "c1", "type": "function", "function": {"name": "terminal", "arguments": "{\"command\": \"kubectl apply\"}"}}]},
    ]
    record = unanswered_tool_calls_record(calls_hist)
    assert record, "fixture must leave an unanswered call"
    shapes = [((r, m), dict(interactive=i, history=h)) for r in ("restart_timeout", "shutdown_timeout", "restart_interrupted",
                                                               None) for m in ("", "continue") for i in (True, False)
              for h in ((), calls_hist)]

    # Default: no config anywhere -> byte-identical to Hermes' note for every call shape.
    configure(HOME, None)
    same = all(wrapped(*a, **k) == builtin(*a, **k) for a, k in shapes)
    check("N4 unset: built-in note unchanged for every reason/message/interactive/history shape", same)
    check("N5 unset: positional-only call (reason, message) as old callers make it", wrapped("restart_timeout", "x")
          == builtin("restart_timeout", "x"))
    configure(HOME, note_cfg('""'))
    check("N6 empty string: built-in note", all(wrapped(*a, **k) == builtin(*a, **k) for a, k in shapes))
    configure(HOME, "gateway:\n  resume_recovery_note:\n")
    check("N7 null: built-in note", wrapped("restart_timeout", "", history=calls_hist)
          == builtin("restart_timeout", "", history=calls_hist))

    # Template with every placeholder; one pass, other braces literal.
    configure(HOME, note_cfg("'Cut off by {reason}. New: <{message}>. Open: [{calls}] {other} {}'"))
    phrases = {"restart_timeout": "a gateway restart", "shutdown_timeout": "a gateway shutdown",
               "restart_interrupted": "a gateway interruption", None: "a gateway interruption"}
    ok = all(wrapped(r, "go on", interactive=True, history=calls_hist)
             == f"Cut off by {p}. New: <go on>. Open: [{record}] {{other}} {{}}" for r, p in phrases.items())
    check("N8 template: {reason} per reason, {message}, {calls} replaced; other braces literal", ok,
          wrapped("restart_timeout", "go on", history=calls_hist))
    check("N9 template: empty message and no unanswered calls give empty placeholders",
          wrapped("shutdown_timeout", "", interactive=False, history=())
          == "Cut off by a gateway shutdown. New: <>. Open: [] {other} {}")
    check("N10 user text holding a placeholder is not expanded again",
          wrapped("restart_timeout", "{calls} {reason}", history=calls_hist)
          == f"Cut off by a gateway restart. New: <{{calls}} {{reason}}>. Open: [{record}] {{other}} {{}}")
    # Append rule: no {calls} -> a non-empty record is appended at the end; no {message} -> message after a blank line.
    configure(HOME, note_cfg("'[Resumed after {reason}: {message}]'"))
    check("N11 no {calls}: non-empty record appended at the end",
          wrapped("restart_timeout", "hi", history=calls_hist) == f"[Resumed after a gateway restart: hi]{record}")
    check("N12 no {calls}: empty record appends nothing",
          wrapped("restart_timeout", "", history=()) == "[Resumed after a gateway restart: ]")
    configure(HOME, note_cfg("'[Resumed after {reason}]'"))
    check("N13 no {message}: the user's new text follows the note after a blank line (never dropped)",
          wrapped("shutdown_timeout", "status?", history=calls_hist)
          == f"[Resumed after a gateway shutdown]{record}\n\nstatus?")
    check("N14 no {message}, auto-resume (empty text): note only", wrapped("shutdown_timeout", "", history=())
          == "[Resumed after a gateway shutdown]")
    recovery, persist = grun._prepare_resume_pending_message("restart_timeout", "", interactive=True, history=())
    check("N15 _prepare_resume_pending_message (the turn runner's path) uses the template, persists it for an "
          "auto-resume", recovery == persist == "[Resumed after a gateway restart]", (recovery, persist))
    recovery, persist = grun._prepare_resume_pending_message("restart_timeout", "hello", history=())
    check("N16 _prepare_resume_pending_message with real text: template + text sent, clean text persisted",
          recovery == "[Resumed after a gateway restart]\n\nhello" and persist == "hello", (recovery, persist))

    # Invalid / unreadable -> built-in, one WARNING each.
    for label, cfg, warn in (("integer", note_cfg("42"), "is not a string"),
                             ("list", note_cfg("[a, b]"), "is not a string"),
                             ("unreadable", "gateway: [unclosed\n", "unreadable in profile")):
        ri._warned.clear()
        configure(HOME, cfg)
        before = LOG.getvalue().count(warn)
        same = all(wrapped(*a, **k) == builtin(*a, **k) for a, k in shapes[:4])
        again = wrapped("restart_timeout", "", history=calls_hist) == builtin("restart_timeout", "", history=calls_hist)
        check(f"N17 {label} value: built-in note, never raises, WARNING logged once",
              same and again and LOG.getvalue().count(warn) - before == 1, LOG.getvalue().count(warn) - before)

    # Owner (the turn's profile scope) vs launch profile.
    work = Path(HOME, "profiles", "work")
    work.mkdir(parents=True, exist_ok=True)
    configure(HOME, note_cfg("'launch {reason}'"))
    configure(work, note_cfg("'owner {reason}'"))
    token = set_hermes_home_override(str(work))
    try:
        owner_note = wrapped("restart_timeout", "", history=())
        configure(work, "gateway:\n  auto_resume_interrupted: true\n")
        fallback = wrapped("restart_timeout", "", history=())
        configure(work, note_cfg('"  "'))
        blank = wrapped("restart_timeout", "", history=())
        configure(work, note_cfg('""'))
        empty_owner = wrapped("restart_timeout", "", history=())
        configure(work, "gateway:\n  resume_recovery_note:\n")
        null_owner = wrapped("restart_timeout", "", history=())
        configure(work, note_cfg("7"))
        ri._warned.clear()
        invalid_owner = wrapped("restart_timeout", "", history=())
        configure(HOME, None)
        configure(work, None)
        neither = wrapped("restart_timeout", "", history=())
    finally:
        reset_hermes_home_override(token)
    check("N18 owner profile's template wins over the launch profile's", owner_note == "owner a gateway restart",
          owner_note)
    check("N19 owner without the key: launch profile's template", fallback == "launch a gateway restart", fallback)
    check("N20 owner blank: built-in note (an explicit value stops the fallthrough, as upstream)",
          blank == builtin("restart_timeout", "", history=()), blank[:60])
    check("N20b owner \"\": built-in note although the launch profile sets a template",
          empty_owner == builtin("restart_timeout", "", history=()), empty_owner[:60])
    check("N20c owner null: launch profile's template (null = not set)", null_owner == "launch a gateway restart",
          null_owner)
    check("N21 owner invalid: built-in note (launch value not consulted)", invalid_owner
          == builtin("restart_timeout", "", history=()), invalid_owner[:60])
    check("N22 owner and launch unset: built-in note", neither == builtin("restart_timeout", "", history=()))
    check("N23 resolve_note_template reports where the value came from",
          ri.resolve_note_template(work) == (None, "built-in"))
    configure(HOME, None)

    # Stored row of an empty-text resume turn: typed auto_continue (upstream's resume notice), real text untouched.
    from gateway.run_turn_runner import TurnRunner

    kind_store = SessionStore(Path(HOME) / "sessions-n", GatewayConfig())
    kind_runner = make_runner(kind_store)
    pending = make_session(kind_store, "local-note-kind")
    kind_store.mark_resume_pending(pending.session_key, "restart_timeout")
    plain = make_session(kind_store, "local-note-plain")

    def prepare(key, text):
        ctx = SimpleNamespace(session_key=key, message=text, history=[], persist_user_message=None,
                              persist_user_timestamp=None, persist_user_display_kind=None, inbound_message_id=None)
        fake = SimpleNamespace(_ctx=ctx, _runner=kind_runner, _resume_note_interactive=lambda: True,
                               _prepend_pending_note=lambda name: None)
        persist, _ts = TurnRunner._prepare_turn_message(fake, [])
        return ctx, persist

    ctx, persist = prepare(pending.session_key, "")
    check("N26 empty-text resume turn: the stored note row is typed auto_continue",
          ctx.persist_user_display_kind == "auto_continue" and persist == ctx.message
          and ctx.message == builtin("restart_timeout", "", history=[]), (ctx.persist_user_display_kind, persist))
    ctx, persist = prepare(pending.session_key, "are you back?")
    check("N27 resume with the person's own text: their row is not retyped",
          ctx.persist_user_display_kind is None and persist == "are you back?", (ctx.persist_user_display_kind, persist))
    ctx, persist = prepare(plain.session_key, "")
    check("N28 an empty turn outside a resume is left alone", ctx.persist_user_display_kind is None
          and ctx.message == "", ctx.message)

    # Re-import: the marker keeps a single wrap.
    spec2 = importlib.util.spec_from_file_location("hermes_plugins.resume_interrupted_note_again", PLUGIN)
    again = importlib.util.module_from_spec(spec2)
    spec2.loader.exec_module(again)
    check("N24 re-import keeps a single wrap", grun.build_resume_recovery_note is wrapped
          and not getattr(wrapped.__wrapped__, "_resume_interrupted_note", False))
    check("N25 install INFO line logged", log_has(
        "[resume-interrupted] installed: gateway.resume_recovery_note customises the resume recovery note"))


# ---------------------------------------------------------------- R: boot resume bounds (desktop.auto_continue)
async def check_resume_bounds():
    """Startup resumes are bounded as upstream's boot resume: desktop.auto_continue (enabled, freshness_minutes,
    max_attempts), one resume per interruption per process, and a pre-dispatch re-check (1.3.1)."""
    from gateway.platforms.base import MessageEvent, MessageType
    from gateway.run import _AGENT_PENDING_SENTINEL

    store = SessionStore(Path(HOME) / "sessions-r", GatewayConfig())
    runner = make_runner(store)
    runner._draining = False
    runner.session_authorities = []
    runner._persist_active_agents = lambda: None
    runner._resume_owner_authorized = lambda key, source: True
    tasks = []
    runner._retain_background_task = lambda task: tasks.append(task) or task
    adapter = FakeAdapter("Discord", handler=lambda event: None)
    runner._delivery_adapter_for = lambda source: adapter

    def chat(chat_id):
        src = SessionSource(platform=Platform.DISCORD, chat_id=chat_id, chat_type="thread", user_id="u1")
        entry = store.get_or_create_session(src)
        store.mark_resume_pending(entry.session_key, "restart_timeout")
        return entry.session_key, src

    async def schedule():
        n = GatewayRunner._schedule_resume_pending_sessions(runner)
        await asyncio.gather(*tasks)
        tasks.clear()
        return n

    def remark(key):
        store.clear_resume_pending(key)  # also resets the attempt counter: re-stamp attempts below when needed
        store.mark_resume_pending(key, "restart_timeout")

    def cfg(text):
        path = Path(HOME, "config.yaml")
        path.unlink(missing_ok=True) if text is None else path.write_text(text)

    reset_breaker()
    key, src = chat("7001")
    n = await schedule()
    check("R1 fresh interruption resumed once; attempt counted at dispatch",
          n == 1 and len(adapter.handled) == 1 and ri.resume_attempts(key) == 1, (n, ri.read_attempts()))
    n = await schedule()  # an adapter reconnect re-enumerates: the marker is still set (the fake turn never cleared it)
    check("R2 same interruption is not resumed a second time in this process (upstream claims)",
          n == 0 and len(adapter.handled) == 1 and log_has(f"{key} already resumed once for this interruption"), n)
    store.mark_resume_pending(key, "restart_timeout")  # a new interruption moves the marker
    with store._lock:
        store._entries[key].last_resume_marked_at += timedelta(seconds=1)
    n = await schedule()
    check("R3 a new interruption is resumed again (attempt 2)", n == 1 and ri.resume_attempts(key) == 2,
          (n, ri.read_attempts()))
    runner.__dict__.pop(ri._CLAIMS, None)  # next process: claims are per process, attempts are durable
    n = await schedule()
    check("R4 desktop.auto_continue.max_attempts (2) reached: not resumed again",
          n == 0 and log_has("2 resume(s) of this interruption already ran"), n)
    remark(key)  # the turn finished (clear_resume_pending) and a later one was interrupted
    check("R5 clear_resume_pending resets the attempt counter", ri.resume_attempts(key) == 0, ri.read_attempts())
    n = await schedule()
    check("R6 after the reset the interruption is resumed", n == 1, n)

    # Pre-dispatch re-check: the marker cleared, or a person's message queued, between scheduling and dispatch.
    key2, src2 = chat("7002")
    handled = len(adapter.handled)
    GatewayRunner._schedule_resume_pending_sessions(runner)
    store.clear_resume_pending(key2)
    await asyncio.gather(*tasks)
    tasks.clear()
    state = runner._peek_session_state(key2)
    check("R7 marker cleared before dispatch: superseded, nothing run, slot released",
          len(adapter.handled) == handled and (state is None or state.turn.agent is not _AGENT_PENDING_SENTINEL)
          and log_has(f"skipping superseded startup resume for {key2} (valid=False"), adapter.handled[handled:])
    key3, src3 = chat("7003")
    GatewayRunner._schedule_resume_pending_sessions(runner)
    runner._startup_restore_queue = [MessageEvent(text="hello?", message_type=MessageType.TEXT, source=src3)]
    await asyncio.gather(*tasks)
    tasks.clear()
    runner._startup_restore_queue = []
    check("R8 a person's message queued behind the restore gate: superseded",
          len(adapter.handled) == handled and log_has(f"skipping superseded startup resume for {key3} (valid=True "
                                                      "same_interruption=True human_waiting=True"))

    # desktop.auto_continue switches (launch profile here; read per owner profile).
    key4, _src4 = chat("7004")
    for label, text, want in (
            ("enabled: false", "desktop:\n  auto_continue:\n    enabled: false\n", "desktop.auto_continue is off"),
            ("max_attempts: 0", "desktop:\n  auto_continue:\n    max_attempts: 0\n", "desktop.auto_continue is off"),
            ("unreadable", "desktop: [unclosed\n", "desktop.auto_continue is off")):
        cfg(text)
        try:
            n = await schedule()
        finally:
            cfg(None)
        check(f"R9 desktop.auto_continue {label}: not resumed", n == 0 and log_has(f"{key4} not resumed: {want}"), n)
    with store._lock:
        store._entries[key4].last_resume_marked_at -= timedelta(minutes=5)
    cfg("desktop:\n  auto_continue:\n    freshness_minutes: 1\n")
    try:
        n = await schedule()
    finally:
        cfg(None)
    check("R10 interruption older than freshness_minutes: not resumed",
          n == 0 and log_has("older than desktop.auto_continue.freshness_minutes (1 min)"), n)
    n = await schedule()
    check("R11 default freshness (15 min) admits a 5 min old interruption", n == 1, n)
    check("R12 one process is one boot: the reconnect enumerations above recorded no further restart-loop boot",
          boots() == 1, boots())
    for k in (key, key2, key3, key4):
        store.clear_resume_pending(k)


def check_reply_stored():
    """lost_turn_finished: upstream's lost_turn_progress 'finished' rule, by turn identity (1.3.1)."""
    db = FakeStateDB()
    store = SimpleNamespace(admissions=SimpleNamespace(_store=db))
    cases = []

    def case(label, want, build, payload=None, lineage=()):
        aid, sid = f"adm-{len(cases)}", f"sess-{len(cases)}"
        db.turn(aid, sid, payload, lineage)
        build(aid, sid)
        cases.append((label, ri.lost_turn_finished(store, aid), want))

    case("final reply stored", True, lambda a, s: (db.msg(s, "user", "go", mid=a), db.msg(s, "assistant", "Done.")))
    case("request never stored", False, lambda a, s: db.msg(s, "assistant", "Done."))
    case("last row a tool call", False, lambda a, s: (db.msg(s, "user", "go", mid=a),
                                                       db.msg(s, "assistant", "", tool_calls="[{}]")))
    case("last row a tool result", False, lambda a, s: (db.msg(s, "user", "go", mid=a),
                                                         db.msg(s, "assistant", "", tool_calls="[{}]"),
                                                         db.msg(s, "tool", "ok")))
    case("reply closed interrupted", False, lambda a, s: (db.msg(s, "user", "go", mid=a),
                                                           db.msg(s, "assistant", "partial", finish_reason="interrupted")))
    case("typed row (failed-turn notice)", False, lambda a, s: (db.msg(s, "user", "go", mid=a),
                                                                 db.msg(s, "assistant", "x", display_kind="failed_turn")))
    case("empty reply", False, lambda a, s: (db.msg(s, "user", "go", mid=a), db.msg(s, "assistant", "  ")))
    case("native turn by its platform message id", True,
         lambda a, s: (db.msg(s, "user", "go", mid="discord-123"), db.msg(s, "assistant", "Done.")),
         payload={"native_text_v1": {"event": {"message_id": "discord-123"}}})
    case("reply stored on a compressed-away lineage session", True,
         lambda a, s: (db.msg("old-" + s, "user", "go", mid=a), db.msg("old-" + s, "assistant", "Done.")),
         lineage=("old-sess-8",))
    case("same text, other turn (never matched by text)", False,
         lambda a, s: (db.msg(s, "user", "go", mid="someone-else"), db.msg(s, "assistant", "Done.")))
    bad = [(label, got) for label, got, want in cases if got is not want]
    check("S1 lost_turn_finished matches upstream's lost_turn_progress on every shape", not bad, bad)
    check("S2 unknown admission: not finished", ri.lost_turn_finished(store, "nope") is False)
    # The accessor path against a real 1.0.4 store (persistence.admissions._store.holder()._read_ctx()).
    from persistence_assembly import open_persistence, profile_scope

    real = open_persistence(profile_scope(home=Path(HOME)))
    check("S3 real 1.0.4 store: the accessor path resolves and answers", ri.lost_turn_finished(real, "nope") is False)


def check_toggle_truth_table():
    """gateway.auto_resume_interrupted resolved as upstream's auto_resume_interrupted(): owner > launch > true,
    null = unset, is_truthy_value coercion, unreadable = off, unresolvable owner = off (1.3.1)."""
    work = Path(HOME, "profiles", "tt-work")
    work.mkdir(parents=True, exist_ok=True)

    def cfg(home, text):
        path = Path(home, "config.yaml")
        path.unlink(missing_ok=True) if text is None else path.write_text(text)

    def value(owner_text, launch_text, **kw):
        cfg(work, owner_text)
        cfg(HOME, launch_text)
        try:
            return ri.resolve_toggle(work, **kw)[0]
        finally:
            cfg(work, None)
            cfg(HOME, None)

    gw = "gateway:\n  auto_resume_interrupted: {}\n".format
    table = [
        ("unset everywhere -> true", None, None, True),
        ("owner false", gw("false"), gw("true"), False),
        ("owner true beats launch false", gw("true"), gw("false"), True),
        ("owner unset -> launch false", None, gw("false"), False),
        ("owner null -> launch false (null = not set)", gw("null"), gw("false"), False),
        ("owner string 'false' -> false", gw("'false'"), None, False),
        ("owner string 'no' -> false", gw("'no'"), None, False),
        ("owner string 'yes' -> true", gw("'yes'"), gw("false"), True),
        ("owner 0 -> false", gw("0"), None, False),
        ("owner unreadable -> false (launch not consulted)", "gateway: [unclosed\n", gw("true"), False),
        ("launch unreadable, owner unset -> false", None, "gateway: [unclosed\n", False),
    ]
    bad = [(label, got) for label, o, l, want in table if (got := value(o, l)) is not want]
    check("T1 auto_resume_interrupted truth table matches upstream", not bad, bad)
    check("T2 unreadable config with unreadable=True (the cron switch) -> true",
          value("cron: [unclosed\n", None, field="retry_interrupted", section="cron", unreadable=True) is True)

    class Unresolvable:
        def _restored_source(self, entry):
            raise RuntimeError("route rejected")

    entry = SimpleNamespace(session_key="agent:main:local:dm:tt-unresolvable")
    check("T3 owner profile that cannot be resolved -> false", ri.resolve_auto_resume(Unresolvable(), entry)
          == (False, "?", "owner unresolved"))


async def main():
    check_toggle_truth_table()
    check_reply_stored()
    await check_shutdown_mark()
    await check_boot_resume()
    await check_journal()
    check_cron()
    await check_local_resume()
    await check_resume_bounds()
    check_recovery_note()  # last: it re-imports the plugin (single-wrap check)


asyncio.run(main())
print("--- plugin log (INFO) ---")
print(LOG.getvalue())
failed = [n for n, ok in RESULTS if not ok]
print(f"{len(RESULTS) - len(failed)}/{len(RESULTS)} checks passed; HERMES_HOME={HOME}")
sys.exit(1 if failed else 0)
