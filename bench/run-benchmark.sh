#!/usr/bin/env bash
# Benchmarks one design under the same load and fault schedule.
#   ./bench/run-benchmark.sh A      (or B)
# Needs: docker compose stack up, migrations applied, gateway running on :8080.
# Fault schedule: 2nd consumer joins at 40s, Redis flush at 60s, 1st consumer killed -9 at 80s.
set -euo pipefail

DESIGN="${1:?usage: run-benchmark.sh A|B}"
DURATION_S="${DURATION_S:-120}"
RATE="${RATE:-2000}"
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
SVC="$ROOT/consumer-service"
PSQL=(docker compose -f "$ROOT/docker-compose.yml" exec -T postgres psql -U ledger -d ledger -At)
LOGDIR="${LOGDIR:-/tmp/payments-bench}"
mkdir -p "$LOGDIR"

echo "== Design $DESIGN: resetting topics and ledger tables"
for t in payments.events payments.events.retry payments.events.dlq; do
  docker compose -f "$ROOT/docker-compose.yml" exec -T kafka /opt/kafka/bin/kafka-topics.sh \
    --bootstrap-server localhost:9092 --delete --topic "$t" --if-exists >/dev/null 2>&1 || true
done
sleep 3
for t in payments.events payments.events.retry payments.events.dlq; do
  docker compose -f "$ROOT/docker-compose.yml" exec -T kafka /opt/kafka/bin/kafka-topics.sh \
    --bootstrap-server localhost:9092 --create --if-not-exists --topic "$t" --partitions 6 --replication-factor 1 >/dev/null
done
"${PSQL[@]}" -c "TRUNCATE ledger, inbox, parked_events, accounts, ledger_duplicates RESTART IDENTITY" >/dev/null
docker compose -f "$ROOT/docker-compose.yml" exec -T redis redis-cli flushall >/dev/null

GROUP="bench-$DESIGN-$(date +%s)"
start_consumer() { # $1 = instance name, $2 = metrics port; writes the PID to $LOGDIR/consumer-$1.pid
  cd "$SVC"
  DESIGN="$DESIGN" KAFKA_GROUP_ID="$GROUP" METRICS_PORT="$2" LOG_LEVEL=warn KAFKAJS_NO_PARTITIONER_WARNING=1 \
    nohup node -r tsx/cjs src/main.ts </dev/null >"$LOGDIR/consumer-$DESIGN-$1.log" 2>&1 &
  echo $! >"$LOGDIR/consumer-$1.pid"
  cd - >/dev/null
}

start_consumer 1 9464; C1=$(cat "$LOGDIR/consumer-1.pid")
sleep 8
echo "== load: $RATE msg/s for ${DURATION_S}s (group $GROUP)"
docker run --rm -v "$ROOT/k6:/scripts" -e GATEWAY_URL=http://host.docker.internal:8080/events \
  -e RATE="$RATE" -e DURATION="${DURATION_S}s" grafana/k6:0.54.0 run -q /scripts/ingest-load.js \
  </dev/null >"$LOGDIR/k6-$DESIGN.log" 2>&1 &
K6=$!

sleep 40; echo "== t=40s second consumer joins (rebalance)"; start_consumer 2 9466; C2=$(cat "$LOGDIR/consumer-2.pid")
sleep 20; echo "== t=60s Redis flush"; docker compose -f "$ROOT/docker-compose.yml" exec -T redis redis-cli flushall >/dev/null
sleep 20; echo "== t=80s kill -9 first consumer (crash)"; kill -9 "$C1" 2>/dev/null || true
wait "$K6" || true
PRODUCED=$(grep -Eo 'http_reqs[^:]*: *[0-9]+' "$LOGDIR/k6-$DESIGN.log" | grep -Eo '[0-9]+$' || echo 0)
echo "== load done, produced=$PRODUCED; draining"

DRAIN_START=$(date +%s)
while :; do
  ROWS=$("${PSQL[@]}" -c "SELECT count(*) FROM ledger")
  PARKED=$("${PSQL[@]}" -c "SELECT count(*) FROM parked_events")
  if [[ "$ROWS" -ge "$PRODUCED" && "$PARKED" -eq 0 ]] || (( $(date +%s) - DRAIN_START > 300 )); then break; fi
  sleep 2
done
DRAIN_S=$(( $(date +%s) - DRAIN_START ))
kill "$C2" 2>/dev/null || true

echo "== results Design $DESIGN (drain after load: ${DRAIN_S}s)"
"${PSQL[@]}" -F ' | ' <<SQL
SELECT 'produced', $PRODUCED;
SELECT 'ledger_rows', count(*) FROM ledger;
SELECT 'duplicates', count(*) FROM (SELECT 1 FROM ledger GROUP BY account_id, event_id HAVING count(*) > 1) d;
SELECT 'out_of_order', count(*) FROM (
  SELECT seq, max(seq) OVER (PARTITION BY account_id ORDER BY id ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING) pm FROM ledger
) t WHERE seq < pm;
SELECT 'still_parked', count(*) FROM parked_events;
SELECT CASE WHEN account_id = 'merchant-001' THEN 'hot' ELSE 'cold' END AS acct,
       count(*),
       round(percentile_cont(0.50) WITHIN GROUP (ORDER BY extract(epoch FROM created_at - produced_at))::numeric * 1000) AS p50_ms,
       round(percentile_cont(0.99) WITHIN GROUP (ORDER BY extract(epoch FROM created_at - produced_at))::numeric * 1000) AS p99_ms
FROM ledger GROUP BY 1
UNION ALL
SELECT 'all', count(*),
       round(percentile_cont(0.50) WITHIN GROUP (ORDER BY extract(epoch FROM created_at - produced_at))::numeric * 1000),
       round(percentile_cont(0.99) WITHIN GROUP (ORDER BY extract(epoch FROM created_at - produced_at))::numeric * 1000)
FROM ledger;
SQL
