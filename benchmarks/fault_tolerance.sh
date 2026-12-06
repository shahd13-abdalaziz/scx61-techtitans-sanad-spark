#!/usr/bin/env bash
# Fault-tolerance test: SIGKILL worker2 while a Spark job is TRAINING, then verify from evidence
# (driver log + master state) that a worker really died and what Spark did about it.
#   bash benchmarks/fault_tolerance.sh [data-dir]          (use the FULL data so the job is long)
# Verdict is VALID only if: worker2 had an executor, the job was still running at kill time, and the
# driver logged the executor loss. Otherwise it says INCONCLUSIVE and why. Exit code: 0 valid, 2 inconclusive.
set -uo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")/.."

DATA="${1:-data/raw/Khaleej}"
PARTS="${PARTS:-8}"
AFTER_FIT_START="${AFTER_FIT_START:-5}"   # seconds between "fit started" and the kill
START_TIMEOUT="${START_TIMEOUT:-600}"
JOB_TIMEOUT="${JOB_TIMEOUT:-3600}"
DEAD_TIMEOUT="${DEAD_TIMEOUT:-90}"
DC="docker compose"
LOG=results/fault_tolerance.log
SUMMARY=results/fault_tolerance_summary.txt
mkdir -p results
rm -f "$LOG" "$SUMMARY" results/fault_run.csv results/fault_run_runs.csv

say() { echo "$*" | tee -a "$SUMMARY"; }
states() { $DC exec -T master python benchmarks/_worker_states.py 2>/dev/null; }

# ---- 0. preflight: 2 workers alive, find worker2's IP --------------------------------------------
W2_ID="$($DC ps -q worker2 2>/dev/null | head -n1)"
[ -n "$W2_ID" ] || { echo "worker2 container not found: run 'make up' first"; exit 1; }
W2_IP="$(docker inspect -f '{{range .NetworkSettings.Networks}}{{.IPAddress}}{{end}}' "$W2_ID")"
[ -n "$W2_IP" ] || { echo "could not get worker2 IP"; exit 1; }
ALIVE_BEFORE="$(states | grep -c '^ALIVE ' || true)"
[ "$ALIVE_BEFORE" -ge 2 ] || { echo "need 2 ALIVE workers, master reports $ALIVE_BEFORE"; exit 1; }
say "[preflight] workers alive: $ALIVE_BEFORE | worker2 ip: $W2_IP"

# ---- 1. start the job ------------------------------------------------------------------------------
$DC exec -T master spark-submit --master spark://master:7077 \
  src/extension/partition_experiment.py --data-dir "$DATA" --partitions "$PARTS" \
  --warmup 0 --repeats 3 --log-level INFO --out results/fault_run.csv > "$LOG" 2>&1 &
JOB=$!

# ---- 2. wait until training has actually started --------------------------------------------------
t=0
until grep -q '\[phase\] fit-start' "$LOG" 2>/dev/null; do
  kill -0 "$JOB" 2>/dev/null || break
  sleep 2; t=$((t + 2)); [ "$t" -ge "$START_TIMEOUT" ] && break
done
grep -q '\[phase\] fit-start' "$LOG" 2>/dev/null && FIT_STARTED=1 || FIT_STARTED=0

if grep 'Executor added' "$LOG" 2>/dev/null | grep -qF "$W2_IP"; then W2_HAD_EXEC=1; else W2_HAD_EXEC=0; fi

# ---- 3. kill worker2 mid-job (SIGKILL = a crash, not a graceful stop) ------------------------------
[ "$FIT_STARTED" -eq 1 ] && sleep "$AFTER_FIT_START"
if kill -0 "$JOB" 2>/dev/null; then RUNNING_AT_KILL=1; else RUNNING_AT_KILL=0; fi
LINES_AT_KILL="$(wc -l < "$LOG")"
T_KILL="$(date +%s)"
say "[kill] $(date +%T) SIGKILL worker2 (job running: $RUNNING_AT_KILL, fit started: $FIT_STARTED)"
$DC kill worker2 >/dev/null 2>&1

# ---- 4. wait for the job to end ---------------------------------------------------------------------
TIMED_OUT=0
while kill -0 "$JOB" 2>/dev/null; do
  sleep 5
  if [ $(( $(date +%s) - T_KILL )) -ge "$JOB_TIMEOUT" ]; then kill "$JOB" 2>/dev/null; TIMED_OUT=1; break; fi
done
wait "$JOB" 2>/dev/null; JOB_RC=$?
ELAPSED=$(( $(date +%s) - T_KILL ))

# ---- 5. collect evidence ---------------------------------------------------------------------------
AFTER="$(tail -n +"$((LINES_AT_KILL + 1))" "$LOG")"
LOST_LINES="$(echo "$AFTER" | grep -E 'Lost executor|ExecutorLostFailure' | grep -F "$W2_IP" || true)"
[ -n "$LOST_LINES" ] && LOST_SEEN=1 || LOST_SEEN=0
LOST_TASKS="$(echo "$AFTER" | grep -c 'Lost task' || true)"
RESUBMITS="$(echo "$AFTER" | grep -cE 'Resubmitted|Re-queued|resubmit' || true)"

W2_STATE="unknown"; t=0
while [ "$t" -lt "$DEAD_TIMEOUT" ]; do
  if states | grep -qF "ALIVE $W2_IP"; then sleep 5; t=$((t + 5)); else W2_STATE="not ALIVE ($(states | grep -F "$W2_IP" | head -n1 | cut -d' ' -f1))"; break; fi
done
[ "$W2_STATE" = "unknown" ] && W2_STATE="still ALIVE after ${DEAD_TIMEOUT}s"

[ "$JOB_RC" -eq 0 ] && [ -s results/fault_run.csv ] && SURVIVED=1 || SURVIVED=0

# ---- 6. verdict --------------------------------------------------------------------------------------
say ""
say "========== FAULT-TOLERANCE REPORT =========="
say "worker2 had an executor before the kill : $([ $W2_HAD_EXEC -eq 1 ] && echo yes || echo NO)"
say "training had started before the kill    : $([ $FIT_STARTED -eq 1 ] && echo yes || echo NO)"
say "job still running at kill time          : $([ $RUNNING_AT_KILL -eq 1 ] && echo yes || echo NO)"
say "driver logged executor loss on worker2  : $([ $LOST_SEEN -eq 1 ] && echo yes || echo NO)"
say "master state of worker2 after kill      : $W2_STATE"
say "'Lost task' lines / resubmit lines      : $LOST_TASKS / $RESUBMITS"
say "job exit code / finished / timed out    : $JOB_RC / $([ $SURVIVED -eq 1 ] && echo yes || echo no) / $([ $TIMED_OUT -eq 1 ] && echo yes || echo no)"
say "time from kill to job end               : ${ELAPSED}s"
say ""
VALID=0
if [ $W2_HAD_EXEC -eq 1 ] && [ $RUNNING_AT_KILL -eq 1 ] && [ $LOST_SEEN -eq 1 ]; then VALID=1; fi
if [ $VALID -eq 1 ]; then
  say "VERDICT: VALID. worker2 was killed mid-job and Spark noticed."
  [ $SURVIVED -eq 1 ] && say "RESULT : Spark RECOVERED: the job finished on the remaining worker." \
                      || say "RESULT : Spark did NOT recover: the job failed (copy the error from $LOG to FAILURE_LOG.md)."
else
  say "VERDICT: INCONCLUSIVE. This run does not prove anything. Reasons:"
  [ $W2_HAD_EXEC -eq 0 ] && say "  - worker2 never ran an executor for this job"
  [ $RUNNING_AT_KILL -eq 0 ] && say "  - the job was not running when worker2 was killed (data too small? use the full data)"
  [ $LOST_SEEN -eq 0 ] && say "  - the driver log has no executor-loss line for worker2"
fi

# ---- 7. bring worker2 back --------------------------------------------------------------------------
$DC start worker2 >/dev/null 2>&1
t=0; until [ "$(states | grep -c '^ALIVE ')" -ge 2 ] || [ "$t" -ge 60 ]; do sleep 3; t=$((t + 3)); done
say "[cleanup] worker2 restarted, alive workers: $(states | grep -c '^ALIVE ')"
say "full driver log: $LOG"
[ $VALID -eq 1 ] && exit 0 || exit 2
