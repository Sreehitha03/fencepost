#!/usr/bin/env bash
# Chaos test: two worker processes, kill -9 one mid-run, assert zero lost jobs.
# Needs: docker compose, mvn, java 17, curl. Run from anywhere.
set -euo pipefail
cd "$(dirname "$0")/.."

N=${N:-200}            # jobs
JOB_MS=${JOB_MS:-500}  # per-job duration
LEASE=${LEASE:-6}      # seconds; recovery time is roughly lease + reaper interval

docker compose up -d postgres
mvn -q -DskipTests package
JAR=target/job-scheduler-0.1.0.jar
sql() { docker compose exec -T postgres psql -U scheduler -d scheduler -tA -c "$1"; }

OPTS="--worker.lease-seconds=$LEASE --worker.reaper-interval-ms=1000 --worker.concurrency=4"
java -jar $JAR --server.port=8081 $OPTS > /tmp/worker-a.log 2>&1 & PID_A=$!
java -jar $JAR --server.port=8082 $OPTS > /tmp/worker-b.log 2>&1 & PID_B=$!
trap 'kill $PID_A $PID_B 2>/dev/null || true' EXIT

echo "waiting for workers..."
for i in $(seq 1 60); do
  curl -sf localhost:8081/jobs?limit=1 >/dev/null && curl -sf localhost:8082/jobs?limit=1 >/dev/null && break
  sleep 1
done

sql "TRUNCATE jobs" >/dev/null
sql "INSERT INTO jobs (type, payload) SELECT 'sleep', '{\"ms\": $JOB_MS}'::jsonb FROM generate_series(1, $N)" >/dev/null
echo "submitted $N jobs; letting both workers run for 3s"
sleep 3

RUNNING_A=$(sql "SELECT count(*) FROM jobs WHERE status='RUNNING'")
echo "kill -9 worker A (pid $PID_A); $RUNNING_A job(s) in flight across both workers"
kill -9 $PID_A
KILL_TS=$(date +%s)

for i in $(seq 1 180); do
  DONE=$(sql "SELECT count(*) FROM jobs WHERE status IN ('SUCCEEDED','DEAD')")
  [ "$DONE" -eq "$N" ] && break
  sleep 1
done

SUCCEEDED=$(sql "SELECT count(*) FROM jobs WHERE status='SUCCEEDED'")
DEAD=$(sql "SELECT count(*) FROM jobs WHERE status='DEAD'")
LOST=$((N - SUCCEEDED - DEAD))
RERUN=$(sql "SELECT count(*) FROM jobs WHERE attempts > 1")
END_TS=$(sql "SELECT floor(extract(epoch FROM max(finished_at)))")

echo "-----------------------------------------"
echo "jobs submitted:        $N"
echo "succeeded:             $SUCCEEDED"
echo "dead:                  $DEAD"
echo "LOST (still pending/running): $LOST"
echo "re-executed (attempts>1):     $RERUN   <- at-least-once in action"
echo "kill -> last job finished:    $((END_TS - KILL_TS))s"
echo "-----------------------------------------"
[ "$LOST" -eq 0 ] && [ "$SUCCEEDED" -eq "$N" ] && echo "PASS" || { echo "FAIL"; exit 1; }
