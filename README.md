# hermes-resume-interrupted-plugin

A Hermes Agent **gateway plugin** that gives Hermes **1.0.4** the restart-recovery behaviour that
upstream [NousResearch/hermes-agent#171053](https://github.com/NousResearch/hermes-agent/pull/171053)
brings natively: an interrupted chat resumes on its own on the next gateway start, a cron occurrence
the gateway stop interrupted is re-run, and the recovery note is configurable.

It is what the hermes-infra instance runs on 1.0.4. It is a monkeypatch plugin (installed into
`$HERMES_HOME/plugins/resume-interrupted`, loaded at gateway import) because `/opt/hermes` is
read-only inside the image and replaced on image updates.

- **Version:** 1.3.1 (`plugin.yaml`)
- **Target:** Hermes `>= 1.0.4` (`requires_hermes`)
- **Upstream reference:** PR #171053, head `641a819cb6` (behaviour-audited and aligned against it)

## What it does

- **Startup auto-resume of interrupted chats.** Counts only PENDING admissions as owning a session,
  probes and logs candidates at boot, forces and logs the shutdown resume mark (with a readback), and
  keeps a **durable shutdown journal** (`$HERMES_HOME/resume_interrupted_journal.json`) so a chat whose
  routing `resume_pending` marker was lost across the restart is still re-marked and resumed.
- **Local (Desktop) chats resume through the session FIFO.** `LocalSessionAdapter` has no gateway
  message handler on 1.0.4, so the gateway's synthetic resume event would be dropped; the plugin
  admits an empty-text wake via `session_automation.admit_route_wake(..., 'resume-interrupted')` and
  releases the scheduler's pending sentinel first.
- **Boot resume of a lost turn** the previous process left settled or unknown — resolved the way
  `/discard` does, then a fresh recovery turn runs (only when nothing is queued behind it).
- **Upstream's safety rails:** `desktop.auto_continue` bounds (`enabled`, `freshness_minutes`,
  `max_attempts`), one resume per interruption, a pre-dispatch re-check, one restart-loop boot per
  process, and no resume of a turn its person stopped, a chat its person closed, or a turn whose final
  reply was already stored. An empty-text auto-resume stores its note as an `auto_continue` resume
  notice, not a user bubble.
- **Cron restart retry:** a scheduled occurrence the gateway's own stop interrupted is re-run on a
  bounded ladder (60 s, 300 s, 900 s), keyed on the shutdown booking with the run's dispatch snapshot,
  never past the next scheduled occurrence, not counting toward `repeat`; skips manual run-nows,
  one-shots, paused/disabled/removed jobs, and is cleared by any normal run. A recovered success
  cancels the pending re-run; the interrupted-run notice is held back while a re-run is pending.
- **Custom recovery note.** `gateway.run.build_resume_recovery_note` is wrapped so
  `gateway.resume_recovery_note` replaces the note text (placeholders `{reason}`, `{message}`,
  `{calls}`), with the same single-pass substitution and append rules as upstream.

## Configuration

All keys are read per profile: the owning profile's `config.yaml` → the launch profile's → the
built-in default. Defaults match upstream #171053.

| key | default | meaning |
|---|---|---|
| `desktop.auto_continue.enabled` | `true` | resume interrupted turns after a crash/restart; unreadable config = off (fail-closed) |
| `desktop.auto_continue.freshness_minutes` | `15` | how old an interruption may be, from the last stored message |
| `desktop.auto_continue.max_attempts` | `2` | extra executions of one turn before it stops resuming (attempts kept in `resume_interrupted_attempts.json`) |
| `gateway.auto_resume_interrupted` | `true` | per-profile opt-out of boot auto-resume (non-bool per upstream's truth table; unreadable = off) |
| `gateway.auto_resolve_unknown` | `true` | resolve boot-time lost turns automatically instead of asking for `/discard` |
| `gateway.resume_recovery_note` | unset | custom recovery note template: `{reason}` (`a gateway restart` / `a gateway shutdown` / `a gateway interruption`), `{message}`, `{calls}`; unset = built-in note; empty/blank/non-string = built-in note and stops the launch-profile fallthrough |
| `cron.retry_interrupted` | `true` | re-run a scheduled cron occurrence a gateway stop interrupted (was `gateway.retry_interrupted_cron` before 1.3.1) |

Example:

```yaml
desktop:
  auto_continue:
    enabled: true
    freshness_minutes: 15
    max_attempts: 2
gateway:
  auto_resume_interrupted: true
  resume_recovery_note: "[System note: cut off by {reason}; check what already ran before redoing anything.]"
cron:
  retry_interrupted: true
```

## What differs from upstream on 1.0.4

The plugin reads the same config keys as upstream #171053, resolved the same way per profile, and
applies the same safety rails. What differs is **how a turn is resumed**: 1.0.4 has no admission-ledger
re-queue (`resume_lost` / `crash_resume_v1`), so the lost turn is resolved as `/discard` (or left
settled, for automation) and a fresh recovery turn runs through the older `resume_pending` path. That
happens only for chats with a routing entry and nothing queued behind the lost turn, and never for
API-server requests or managed-worker turns. A durable shutdown journal and a forced shutdown mark
make up for 1.0.4's unreliable routing marker. 1.0.4's 3-strike crash-loop suspension (upstream #96181)
stays broken, so `max_attempts` bounds crash loops instead. The custom recovery note does not vary by
platform (`{interactive}` is not a placeholder).

## Install (as used on hermes-infra)

The source of truth is `clusters/keysolution/hermes-infra/plugins/resume-interrupted/` in
[hierarchy40/kube-keysolution](https://github.com/hierarchy40/kube-keysolution) (PR #929). Kustomize
ships it as the ConfigMaps `hermes-resume-interrupted-plugin` and `hermes-resume-interrupted-init`;
the pod's boot script `/etc/cont-init.d/07-resume-interrupted` copies it to
`/opt/data/plugins/resume-interrupted` when it differs and runs
`hermes plugins enable resume-interrupted`.

By hand:

```bash
cp -r . "$HERMES_HOME/plugins/resume-interrupted"
hermes plugins enable resume-interrupted
```

## Tests

Offline checks run against the real Hermes 1.0.4 gateway classes under `/opt/hermes` in a throwaway
`HERMES_HOME` (they never touch live state):

```bash
python3 -m py_compile __init__.py tests/plugin_check.py tests/import_check.py
mkdir -p /tmp/ri-home
PYTHONPATH=/opt/hermes HERMES_HOME=/tmp/ri-home /opt/hermes/.venv/bin/python tests/import_check.py __init__.py
RI_TMP="$(mktemp -d /tmp/ri-check-XXXX)" PYTHONPATH=/opt/hermes /opt/hermes/.venv/bin/python tests/plugin_check.py __init__.py
```

(The checks keep their scratch `HERMES_HOME` under `/tmp`, never under the real home.)

`tests/plugin_check.py` runs 136 behavioural checks; `tests/import_check.py` checks the loader-style
import and that a re-import keeps a single wrap per patched function.
