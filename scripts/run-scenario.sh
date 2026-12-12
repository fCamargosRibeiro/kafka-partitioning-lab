#!/usr/bin/env bash
# Roda uma rodada do experimento de particionamento e grava o resultado em docs/results (e os logs em docs/logs).
#
# Uso:
#   [GROUP_PROTOCOL=classic|consumer] [BATTERY=nome] scripts/run-scenario.sh <threads> <uniform|skewed> [segundos_para_2a_instancia]
#
# Pré-requisitos: docker compose up -d (Kafka, Prometheus, Grafana). O jar do consumer é gerado se faltar.
# Para medir o KIP-848 com o heartbeat padrão do Kafka, suba o broker com KIP848_HEARTBEAT_MS=5000.
set -u
THREADS=$1; DIST=$2; REBALANCE=${3:-}
# pwd -W (Git Bash no Windows) devolve D:/...: o java.exe não entende /d/... e o MSYS_NO_PATHCONV abaixo desliga a conversão
winpwd() { pwd -W 2>/dev/null || pwd; }
HERE=$(cd "$(dirname "$0")" && winpwd)
ROOT=$(cd "$HERE/.." && winpwd)
PROTO=${GROUP_PROTOCOL:-classic}
BATTERY=${BATTERY:-$PROTO}
SCENARIO="${THREADS}-${DIST}${REBALANCE:+-rebalance}"
RESULTS="$ROOT/docs/results/$BATTERY/$SCENARIO"
LOGS="$ROOT/docs/logs/$BATTERY/$SCENARIO"
JAR="$ROOT/consumer/build/libs/consumer-0.0.1-SNAPSHOT.jar"
mkdir -p "$RESULTS" "$LOGS"
cd "$ROOT"
export PROCESSING_COST=${PROCESSING_COST:-5ms} CONCURRENCY=$THREADS \
       GROUP_PROTOCOL=$PROTO SHUTDOWN_ENDPOINT=unrestricted MSYS_NO_PATHCONV=1

[ -f "$JAR" ] || ./gradlew -q :consumer:bootJar

# Espera a app responder (até 90 s); se ela não subir, aborta mostrando o fim do log
wait_health() {
  for i in $(seq 1 90); do curl -sf localhost:$1/actuator/health >/dev/null && return 0; sleep 1; done
  echo "a app na porta $1 não subiu; fim do log:"; tail -20 "$2"; exit 1
}

# Membros ativos nos dois groups. Uma rodada só começa com os groups vazios: consumers de um processo morto
# à força ficam no group até o session timeout (45 s) e distorcem a medição.
members() {
  local total=0
  for g in partitioning-lab.balanced partitioning-lab.by-type-status; do
    n=$(docker compose exec -T kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 \
        --describe --group "$g" --members 2>/dev/null | grep -cE "^$g ")
    total=$((total + n))
  done
  echo $total
}
for i in $(seq 1 60); do [ "$(members)" -eq 0 ] && break; sleep 2; done
echo "membros no group antes da rodada: $(members)" > "$RESULTS/producer.txt"

# 1. Pré-carga (recria os tópicos)
./gradlew -q :load-producer:bootRun --args="--events=100000 --distribution=$DIST" 2>&1 \
  | grep -E "partições usadas" | sed 's/^.*: //' >> "$RESULTS/producer.txt"

# 2. Consumers parados; 3. start dos dois braços
java -jar "$JAR" > "$LOGS/app1.log" 2>&1 &
wait_health 8080 "$LOGS/app1.log"
sleep 2
curl -s -X POST "localhost:8080/experiment/start?group=both" >/dev/null
START=$(date +%s); APP2=""
while true; do
  sleep 2
  if [ -n "$REBALANCE" ] && [ -z "$APP2" ] && [ $(( $(date +%s) - START )) -ge "$REBALANCE" ]; then
    SERVER_PORT=8081 java -jar "$JAR" > "$LOGS/app2.log" 2>&1 & APP2=started
    wait_health 8081 "$LOGS/app2.log"
    curl -s -X POST "localhost:8081/experiment/start?group=both" >/dev/null
    echo "segunda instância ligada em t+$(( $(date +%s) - START ))s" >> "$RESULTS/producer.txt"
  fi
  curl -s localhost:8080/experiment/status | grep -q '"state":"RUNNING"' || break
  [ $(( $(date +%s) - START )) -gt 600 ] && echo TIMEOUT && break
done

# Resultado: status de cada braço e mensagens processadas por thread (instância, thread, total)
curl -s localhost:8080/experiment/status > "$RESULTS/status.json"
for port in 8080 8081; do
  curl -sf localhost:$port/actuator/prometheus 2>/dev/null | grep -E '^spring_kafka_listener_seconds_count\{' \
    | sed -E 's/.*name="([^"]*)".*result="([^"]*)".* ([0-9.E]+)$/\1 \2 \3/' \
    | awk -v p=$port '$2=="success"{printf "%s %s %d\n", p, $1, $3}'
done | sort -k2,2V > "$RESULTS/threads.txt"

# Encerramento gracioso: os consumers saem do group antes de a JVM terminar
for port in 8080 8081; do curl -s -X POST localhost:$port/actuator/shutdown >/dev/null 2>&1; done
for port in 8080 8081; do while curl -s -o /dev/null localhost:$port/actuator/health; do sleep 1; done; done

echo "== $BATTERY: $SCENARIO"
cat "$RESULTS/producer.txt"
grep -oE '"group":"[^"]*"|"drainSeconds":[^,]*|"assignmentSettledSeconds":[^,]*' "$RESULTS/status.json" | sed 's/"//g' | paste -sd' '
