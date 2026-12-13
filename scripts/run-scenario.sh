#!/usr/bin/env bash
# Roda uma rodada contínua do experimento de particionamento (round-robin x by-type-status x kafka-default)
# e grava o resultado em docs/results (e os logs em docs/logs).
#
# Uso:
#   [RATE=100] [DURATION=10m] [PROCESSING_COST=500ms] [GROUP_PROTOCOL=classic|consumer] [BATTERY=nome] \
#     scripts/run-scenario.sh <threads> <uniform|skewed>
#
# RATE: eventos por segundo em cada tópico. DURATION: tempo de produção (s, m ou h, por exemplo 30s ou 10m).
# <threads>: concorrência de cada braço; a rodada da spec usa 100 (uma thread por partição).
#
# Pré-requisitos: docker compose up -d (Kafka, Prometheus, Grafana). Os jars são gerados (ou atualizados) aqui.
set -u
. "$(dirname "$0")/scenario-functions.sh"
if [ $# -gt 2 ]; then
  echo "o terceiro argumento (segunda instância e rebalance) está fora desta bateria; uso: $0 <threads> <uniform|skewed>" >&2
  exit 1
fi
if [ $# -lt 2 ]; then
  echo "uso: [RATE=100] [DURATION=10m] $0 <threads> <uniform|skewed>" >&2
  exit 1
fi
THREADS=$1; DIST=$2
RATE=${RATE:-100}
DURATION=${DURATION:-10m}

DURATION_S=$(to_seconds "$DURATION") || { echo "DURATION inválida: '$DURATION' (use s, m ou h, por exemplo 30s ou 10m)" >&2; exit 1; }
TAIL_LIMIT=$(( DURATION_S + 30 * 60 ))

# pwd -W (Git Bash no Windows) devolve D:/...: o java.exe não entende /d/... e o MSYS_NO_PATHCONV abaixo desliga a conversão
winpwd() { pwd -W 2>/dev/null || pwd; }
HERE=$(cd "$(dirname "$0")" && winpwd)
ROOT=$(cd "$HERE/.." && winpwd)
PROTO=${GROUP_PROTOCOL:-classic}
# Pasta própria: as baterias antigas (classic, consumer) em docs/results não são sobrescritas
if [ "$PROTO" = classic ]; then BATTERY=${BATTERY:-round-robin-continuo}; else BATTERY=${BATTERY:-round-robin-continuo-$PROTO}; fi
SCENARIO="${THREADS}-${DIST}"
RESULTS="$ROOT/docs/results/$BATTERY/$SCENARIO"
LOGS="$ROOT/docs/logs/$BATTERY/$SCENARIO"
JAR="$ROOT/consumer/build/libs/consumer-0.0.1-SNAPSHOT.jar"
PRODUCER_JAR="$ROOT/load-producer/build/libs/load-producer-0.0.1-SNAPSHOT.jar"
ARMS="round-robin by-type-status kafka-default"
mkdir -p "$RESULTS" "$LOGS"
rm -f "$RESULTS/lag.csv" "$RESULTS/tailSeconds.txt"
cd "$ROOT"
export PROCESSING_COST=${PROCESSING_COST:-500ms} CONCURRENCY=$THREADS \
       GROUP_PROTOCOL=$PROTO SHUTDOWN_ENDPOINT=unrestricted MSYS_NO_PATHCONV=1

# Sempre: um jar antigo ainda teria os braços de outra versão
./gradlew -q :consumer:bootJar :load-producer:bootJar || exit 1

# Espera a app responder (até 90 s); se ela não subir, aborta mostrando o fim do log
wait_health() {
  for i in $(seq 1 90); do curl -sf -m 5 localhost:$1/actuator/health >/dev/null && return 0; sleep 1; done
  echo "a app na porta $1 não subiu; fim do log:"; tail -20 "$2"; exit 1
}

kafka_groups() {
  docker compose exec -T kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 "$@" 2>/dev/null
}

# Membros ativos nos três groups. Uma rodada só começa com os groups vazios: consumers de um processo morto
# à força ficam no group até o session timeout (45 s) e distorcem a medição.
members() {
  local total=0
  for arm in $ARMS; do
    n=$(kafka_groups --describe --group "partitioning-lab.$arm" --members | grep -cE "^partitioning-lab.$arm ")
    total=$((total + n))
  done
  echo $total
}

# Partições com dono nos três groups, uma linha "group partição consumidor" por partição atribuída
assignment() {
  kafka_groups --describe --group partitioning-lab.round-robin --group partitioning-lab.by-type-status \
      --group partitioning-lab.kafka-default \
    | awk '$1 ~ /^partitioning-lab\./ && $7 != "-" && $7 != "" {print $1, $3, $7}' | sort
}

# Uma linha "braço totalLag totalEvents maxPartitionLag processed" por braço, lida do /experiment/status.
# Todo curl ao consumer tem -m (5 s; 60 s no start, que sobe os 300 listeners): um consumer que aceita a conexão e não responde travaria a espera para sempre
arm_status() {
  curl -s -m 5 localhost:8080/experiment/status | parse_arm_status
}

# Na saída, por erro ou no fim: nada desta rodada fica rodando. Um consumer esquecido na 8080 responderia
# ao wait_health da próxima rodada no lugar do novo, que não consegue abrir a porta
cleanup() {
  [ -n "${SAMPLER_PID:-}" ] && kill "$SAMPLER_PID" 2>/dev/null
  [ -n "${PRODUCER_PID:-}" ] && kill "$PRODUCER_PID" 2>/dev/null
  if [ -n "${APP_PID:-}" ] && kill -0 "$APP_PID" 2>/dev/null; then
    curl -s -m 5 -X POST localhost:8080/actuator/shutdown >/dev/null 2>&1
    for i in $(seq 1 30); do kill -0 "$APP_PID" 2>/dev/null || return 0; sleep 1; done
    kill "$APP_PID" 2>/dev/null
  fi
  return 0
}
trap cleanup EXIT

# 1. Groups vazios
for i in $(seq 1 60); do [ "$(members)" -eq 0 ] && break; sleep 2; done
echo "membros nos groups antes da rodada: $(members)" > "$RESULTS/producer.txt"

# 2. Recria os tópicos, sem publicar
java -jar "$PRODUCER_JAR" --duration=0s > "$LOGS/producer-reset.log" 2>&1 \
  || { echo "falha ao recriar os tópicos; fim do log:"; tail -20 "$LOGS/producer-reset.log"; exit 1; }

# 3. Consumer parado e start dos três braços
java -jar "$JAR" > "$LOGS/app1.log" 2>&1 &
APP_PID=$!
wait_health 8080 "$LOGS/app1.log"
curl -sf -m 60 -X POST "localhost:8080/experiment/start?group=all" >/dev/null || { echo "o start com group=all falhou"; exit 1; }

# 4. Atribuição estável: as 100 partições de cada braço com dono e sem mudança por 10 s
EXPECTED=$(( 3 * 100 )); LAST=""; SINCE=$(date +%s); ASSIGN_START=$SINCE
while true; do
  CURRENT=$(assignment)
  if [ "$CURRENT" != "$LAST" ]; then LAST=$CURRENT; SINCE=$(date +%s); fi
  if [ "$(printf '%s' "$CURRENT" | grep -c .)" -eq "$EXPECTED" ] && [ $(( $(date +%s) - SINCE )) -ge 10 ]; then break; fi
  if [ $(( $(date +%s) - ASSIGN_START )) -gt 300 ]; then
    echo "a atribuição não estabilizou em 5 min ($(printf '%s' "$CURRENT" | grep -c .)/$EXPECTED partições)" | tee -a "$RESULTS/producer.txt"
    break
  fi
  sleep 2
done
echo "atribuição estável em $(( $(date +%s) - ASSIGN_START ))s" >> "$RESULTS/producer.txt"

# 5. Produção contínua, com o lag gravado a cada 5 s em segundo plano (etapas 5 e 6)
java -jar "$PRODUCER_JAR" --reset-topics=false --rate="$RATE" --duration="$DURATION" --distribution="$DIST" \
  > "$LOGS/producer.log" 2>&1 &
PRODUCER_PID=$!
# O início da produção é a linha "Carga:" do log, depois da subida da JVM
for i in $(seq 1 60); do grep -q "Carga:" "$LOGS/producer.log" && break; sleep 0.5; done
# Sem a linha, o T0 abaixo não é o início real da produção, e o eixo do lag.csv fica deslocado
grep -q "Carga:" "$LOGS/producer.log" \
  || echo "aviso: o producer não logou 'Carga:' em 30 s; o tempo do lag.csv pode estar deslocado" | tee -a "$RESULTS/producer.txt"
T0=$(date +%s)
echo "segundos,braco,totalLag,maxPartitionLag" > "$RESULTS/lag.csv"
(
  while true; do
    NOW=$(( $(date +%s) - T0 ))
    arm_status | awk -v t="$NOW" '{printf "%d,%s,%d,%d\n", t, $1, $2, $4}' >> "$RESULTS/lag.csv"
    sleep 5
  done
) &
SAMPLER_PID=$!
wait $PRODUCER_PID; PRODUCER_EXIT=$?
PRODUCER_END=$(date +%s)
# Na mesma escala do lag.csv: o Comparativo.java marca este instante no gráfico
echo "fim da produção em $(( PRODUCER_END - T0 ))s" >> "$RESULTS/producer.txt"
grep -E "partições usadas" "$LOGS/producer.log" | sed -E 's/^.*(service-orders\.)/\1/' >> "$RESULTS/producer.txt"
[ "$PRODUCER_EXIT" -eq 0 ] || echo "producer terminou com erro (código $PRODUCER_EXIT); ver $LOGS/producer.log" >> "$RESULTS/producer.txt"

# 6. Cauda: espera cada braço zerar o lag com tudo processado, até DURATION + 30 min; 7. tempo de cauda por braço
# Contador à parte: com set -u, ${#TAIL[@]} falha enquanto o array está vazio
declare -A TAIL; DONE=0
while true; do
  ELAPSED=$(( $(date +%s) - PRODUCER_END ))
  # Sem o status, nenhum braço terminaria: com o consumer fora do ar, a espera iria até o limite sem aviso
  if ! STATUS=$(curl -sf -m 5 localhost:8080/experiment/status); then
    if ! curl -sf -m 5 localhost:8080/actuator/health >/dev/null; then
      echo "o consumer parou de responder durante a cauda (${ELAPSED}s depois da produção); ver $LOGS/app1.log" \
        | tee -a "$RESULTS/producer.txt"
      break
    fi
    STATUS=""  # falha passageira: nenhum braço termina nesta volta, e o limite continua valendo
  fi
  while read -r arm lag events _ processed; do
    [ -z "${arm:-}" ] && continue
    if [ -z "${TAIL[$arm]:-}" ] && arm_finished "$lag" "$events" "$processed"; then
      TAIL[$arm]=$ELAPSED; DONE=$((DONE + 1))
    fi
  done < <(printf '%s' "$STATUS" | parse_arm_status)
  [ "$DONE" -eq 3 ] && break
  if [ "$ELAPSED" -gt "$TAIL_LIMIT" ]; then echo TIMEOUT >> "$RESULTS/producer.txt"; break; fi
  sleep 1
done
kill $SAMPLER_PID 2>/dev/null; wait $SAMPLER_PID 2>/dev/null
# Um braço que não zerou dentro do limite fica fora do arquivo, e o TIMEOUT fica no producer.txt
for arm in $ARMS; do [ -n "${TAIL[$arm]:-}" ] && echo "$arm ${TAIL[$arm]}"; done > "$RESULTS/tailSeconds.txt"

# Resultado: status de cada braço e mensagens processadas por thread (instância, thread, total)
curl -s -m 5 localhost:8080/experiment/status > "$RESULTS/status.json"
curl -sf -m 5 localhost:8080/actuator/prometheus 2>/dev/null | grep -E '^spring_kafka_listener_seconds_count\{' \
  | sed -E 's/.*name="([^"]*)".*result="([^"]*)".* ([0-9.E]+)$/\1 \2 \3/' \
  | awk '$2=="success"{printf "8080 %s %d\n", $1, $3}' | sort -k2,2V > "$RESULTS/threads.txt"

# Encerramento gracioso: os consumers saem do group antes de a JVM terminar
curl -s -m 5 -X POST localhost:8080/actuator/shutdown >/dev/null 2>&1
while curl -s -m 5 -o /dev/null localhost:8080/actuator/health; do sleep 1; done

echo "== $BATTERY: $SCENARIO (RATE=$RATE DURATION=$DURATION PROCESSING_COST=$PROCESSING_COST)"
cat "$RESULTS/producer.txt"
echo "-- tempo para zerar o lag depois da produção (s)"
cat "$RESULTS/tailSeconds.txt"
