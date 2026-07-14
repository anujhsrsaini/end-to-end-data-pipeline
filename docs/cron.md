# Scheduling

Cron, not Airflow: the pipeline runs end-to-end in ~5 seconds against the
current data volumes (see findings/03_pipeline_complete.md), well within a
nightly batch window. A workflow orchestrator would be solving a scale/
dependency-graph problem this project doesn't have.

## Crontab entry

```
MAILTO=data-eng-alerts@example.com

0 2 * * * cd "/home/anuj/Personal/DataBuoy-Projects-Testing/End to End Pipeline" && ( .venv/bin/python -m src.main >> "logs/pipeline_$(date +\%Y\%m\%d).log" 2>&1 || echo "Pipeline FAILED at $(date) -- see logs/pipeline_$(date +\%Y\%m\%d).log on the host" >&2 )
```

Runs nightly at 02:00 (local time), after the source systems' own maintenance
windows. `%` must be backslash-escaped in a crontab (cron treats a bare `%`
as a newline) -- that's why the date format above uses `\%Y\%m\%d`.

## Failure notification

The `|| echo ... >&2` is the whole strategy, and it's deliberate:

- **On success**, `python -m src.main`'s stdout/stderr are fully redirected
  into the dated log file (`2>&1` before the redirect target). Cron sees no
  output from the job at all, so with `MAILTO` set, it stays silent --
  nobody gets a "pipeline ran fine" email every night for a year and starts
  ignoring them.
- **On failure**, `src/main.py`'s `__main__` block (see below) exits
  non-zero for anything other than a clean `"success"`, so the `||` branch
  fires. That `echo` writes to stderr, which is *not* redirected into the
  log file -- it goes straight to cron, which mails it to `MAILTO` (assuming
  a working local MTA; if there isn't one, the same line is still visible by
  tailing the log file for `FAILED`, so failure is never silent either way).
- The exit code is binary from cron's point of view (0 = success, anything
  else = alert) but `src/main.py` distinguishes `partial_success` (one
  source degraded, other tables still fresh) from `failed` (nothing usable
  extracted, transform/load skipped) in the log content and the return
  value, for whoever reads the log after the alert fires.

## Alternative considered

A `schedule`-library long-running Python process was considered and
rejected: it requires something to keep that process alive (systemd unit,
supervisor, tmux) which is more moving parts than cron for the same nightly
trigger, and cron is what most nightly batch jobs actually run on in
practice. If this pipeline needed sub-minute scheduling or dynamic
dependencies between runs, that calculus would change -- it doesn't.
