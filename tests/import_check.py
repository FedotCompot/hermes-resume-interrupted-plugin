"""Load the plugin the way the gateway loader does and assert every patch marker is installed.

Run:  PYTHONPATH=/opt/hermes HERMES_HOME=<temp> /opt/hermes/.venv/bin/python import_check.py <__init__.py>
"""
import importlib.util
import logging
import sys

logging.basicConfig(level=logging.INFO, format="%(levelname)s %(name)s: %(message)s")
path = sys.argv[1] if len(sys.argv) > 1 else "/opt/data/plugins/resume-interrupted/__init__.py"
spec = importlib.util.spec_from_file_location("hermes_plugins.resume_interrupted", path)
module = importlib.util.module_from_spec(spec)
sys.modules["hermes_plugins.resume_interrupted"] = module
spec.loader.exec_module(module)

from cron import executions as ce  # noqa: E402
from cron import jobs as cj  # noqa: E402
from cron import scheduler as cs  # noqa: E402
from cron import unreachable_retry as ur  # noqa: E402
from gateway import restart_loop_guard as guard  # noqa: E402
from gateway import run as grun  # noqa: E402
from gateway import run_restored_delivery as rd  # noqa: E402
from gateway import session_authorities as sa  # noqa: E402
from gateway import session_unattended_unknown as suu  # noqa: E402
from gateway.run import GatewayRunner  # noqa: E402
from gateway.run_shutdown import GatewayShutdownMixin  # noqa: E402
from gateway.run_startup import GatewayStartupMixin  # noqa: E402
from gateway.run_turn_runner import TurnRunner  # noqa: E402
from gateway.session import SessionStore  # noqa: E402
from gateway.session_authority import SessionAuthority  # noqa: E402
from gateway.session_controls import AuthorityConnection  # noqa: E402

checks = {
    "holds_admission (pending only)": (sa.holds_admission, "_resume_interrupted_patch"),
    "F build_resume_recovery_note (gateway.resume_recovery_note)": (grun.build_resume_recovery_note,
                                                                    "_resume_interrupted_note"),
    "F resume note row typed auto_continue": (TurnRunner._prepare_turn_message, "_resume_interrupted_note_kind"),
    "resume_pending_candidates probe": (rd.resume_pending_candidates, "_resume_interrupted_probe"),
    "scheduler probe": (GatewayStartupMixin._schedule_resume_pending_sessions, "_resume_interrupted_probe"),
    "startup resume claims (one per interruption)": (GatewayStartupMixin._schedule_resume_pending_sessions,
                                                     "_resume_interrupted_claims"),
    "E local startup resume (mixin)": (GatewayStartupMixin._run_startup_resume_event,
                                       "_resume_interrupted_local_resume"),
    "E local startup resume (as GatewayRunner sees it)": (GatewayRunner._run_startup_resume_event,
                                                          "_resume_interrupted_local_resume"),
    "auto_resume_interrupted gate": (GatewayStartupMixin._resume_pending_candidates, "_resume_interrupted_toggle"),
    "unknown resolver": (SessionAuthority.recover_native_sessions, "_resume_interrupted_resolve"),
    "B Stop recorded (authority)": (SessionAuthority.interrupt, "_resume_interrupted_user_stop"),
    "B Stop recorded (connection)": (AuthorityConnection.interrupt, "_resume_interrupted_user_stop"),
    "A shutdown mark (mixin)": (GatewayShutdownMixin._mark_running_sessions_resume_pending,
                                "_resume_interrupted_shutdown_mark"),
    "A shutdown mark (as GatewayRunner sees it)": (GatewayRunner._mark_running_sessions_resume_pending,
                                                   "_resume_interrupted_shutdown_mark"),
    "A clear guard": (SessionStore.clear_resume_pending, "_resume_interrupted_clear_guard"),
    "B restart-loop guard replay": (guard.check_and_record, "_resume_interrupted_boot_resume"),
    "B unattended capture": (suu.settle_recovered_unattended, "_resume_interrupted_boot_resume"),
    "C _record_run_outcome": (cj._record_run_outcome, "_resume_interrupted_cron"),
    "C clear_state": (ur.clear_state, "_resume_interrupted_cron"),
    "C is_retry_fire": (ur.is_retry_fire, "_resume_interrupted_cron"),
    "C is_retry_run": (ur.is_retry_run, "_resume_interrupted_cron"),
    "C plan_retry (model-unreachable ladder resets the restart ladder)": (ur.plan_retry, "_resume_interrupted_cron"),
    "C mark_running_jobs_interrupted": (cs.mark_running_jobs_interrupted, "_resume_interrupted_cron"),
    "C mark_job_run (jobs)": (cj.mark_job_run, "_resume_interrupted_cron"),
    "C mark_job_run (scheduler)": (cs.mark_job_run, "_resume_interrupted_cron"),
    "C _run_with_fire_claim_heartbeat": (cs._run_with_fire_claim_heartbeat, "_resume_interrupted_cron"),
    "C _compose_run_delivery": (cs._compose_run_delivery, "_resume_interrupted_cron"),
}
# A hard kill is not re-run (upstream): Hermes' own recovery stays unwrapped.
if getattr(ce.recover_interrupted_executions, "_resume_interrupted_cron", False):
    print("MISS recover_interrupted_executions must stay Hermes' own")
    sys.exit(1)
failed = 0
for name, (fn, marker) in checks.items():
    ok = bool(getattr(fn, marker, False))
    failed += not ok
    print(("OK   " if ok else "MISS ") + name)
print("register() present:", callable(getattr(module, "register", None)))
# A second import must be a no-op (markers guard double wrapping).
spec2 = importlib.util.spec_from_file_location("hermes_plugins.resume_interrupted_again", path)
m2 = importlib.util.module_from_spec(spec2)
spec2.loader.exec_module(m2)
single = (cj._record_run_outcome is checks["C _record_run_outcome"][0]
          and grun.build_resume_recovery_note is checks["F build_resume_recovery_note (gateway.resume_recovery_note)"][0]
          and not getattr(grun.build_resume_recovery_note.__wrapped__, "_resume_interrupted_note", False))
print("re-import keeps single wrap:", single)
sys.exit(1 if failed or not single else 0)
