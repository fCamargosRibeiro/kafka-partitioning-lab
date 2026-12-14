#!/usr/bin/env bash
# Roda uma rodada do experimento de particionamento com os cenários do ARMS (scenario-functions.sh)
# e grava o resultado em docs/results (e os logs em docs/logs). Dois modos:
#
# Contínuo (padrão): produção a taxa fixa com o consumer já ligado; mede latência, fila e cauda.
#   [RATE=100] [DURATION=10m] [PROCESSING_COST=500ms] [GROUP_PROTOCOL=classic|consumer] [BATTERY=nome] \
#     scripts/run-scenario.sh <threads> <uniform|skewed>
#
# Drain: pré-carga com o consumer parado; o start mede quanto cada cenário leva para zerar o lag.
#   MODE=drain [EVENTS=100000] [PRELOAD_RATE=2000] [PROCESSING_COST=5ms] [GROUP_PROTOCOL=classic|consumer] [BATTERY=nome] \
#     scripts/run-scenario.sh <threads> <uniform|skewed> [segundos_para_2a_instancia]
#
# RATE: eventos por segundo em cada tópico. DURATION: tempo de produção (s, m ou h, por exemplo 30s ou 10m).
# EVENTS e PRELOAD_RATE: eventos por tópico e taxa da pré-carga; EVENTS precisa ser múltiplo de PRELOAD_RATE.
# <threads>: concorrência de cada cenário. O terceiro argumento (só no drain) liga uma segunda instância na 8081
# tantos segundos depois do start, para medir o rebalance.
# Para medir o KIP-848 com o heartbeat padrão do Kafka, suba o broker com KIP848_HEARTBEAT_MS=5000.
#
# Pré-requisitos: docker compose up -d (Kafka, Prometheus, Grafana). Os jars são gerados (ou atualizados) aqui.
set -u
. "$(dirname "$0")/scenario-functions.sh"
MODE=${MODE:-continuo}
case "$MODE" in
  continuo)
    if [ $# -gt 2 ]; then
      echo "o terceiro argumento (segunda instância e rebalance) só vale com MODE=drain; uso: $0 <threads> <uniform|skewed>" >&2
      exit 1
    fi ;;
  drain)
    if [ $# -gt 3 ] || { [ $# -eq 3 ] && ! [[ $3 =~ ^[0-9]+$ ]]; }; then
      echo "uso: MODE=drain $0 <threads> <uniform|skewed> [segundos_para_2a_instancia]" >&2
      exit 1
    fi ;;
  *)
    echo "MODE inválido: '$MODE' (use continuo ou drain)" >&2
    exit 1 ;;
esac
if [ $# -lt 2 ]; then
  echo "uso: [RATE=100] [DURATION=10m] $0 <threads> <uniform|skewed>" >&2
  exit 1
fi
THREADS=$1; DIST=$2; REBALANCE=${3:-}
RATE=${RATE:-100}
DURATION=${DURATION:-10m}
EVENTS=${EVENTS:-100000}
PRELOAD_RATE=${PRELOAD_RATE:-2000}

if [ "$MODE" = drain ]; then
  PRELOAD_S=$(preload_seconds "$EVENTS" "$PRELOAD_RATE") \
    || { echo "EVENTS ($EVENTS) precisa ser um múltiplo positivo de PRELOAD_RATE ($PRELOAD_RATE)" >&2; exit 1; }
  DRAIN_LIMIT=$(( 30 * 60 ))
else
  DURATION_S=$(to_seconds "$DURATION") || { echo "DURATION inválida: '$DURATION' (use s, m ou h, por exemplo 30s ou 10m)" >&2; exit 1; }
  TAIL_LIMIT=$(( DURATION_S + 30 * 60 ))
fi

# pwd -W (Git Bash no Windows) devolve D:/...: o java.exe não entende /d/... e o MSYS_NO_PATHCONV abaixo desliga a conversão
winpwd() { pwd -W 2>/dev/null || pwd; }
HERE=$(cd "$(dirname "$0")" && winpwd)
ROOT=$(cd "$HERE/.." && winpwd)
PROTO=${GROUP_PROTOCOL:-classic}
# Pasta própria: as baterias antigas em docs/results não são sobrescritas
if [ "$MODE" = drain ]; then
  BATTERY=${BATTERY:-drain-quatro-bracos-$PROTO}
  SCENARIO="${THREADS}-${DIST}${REBALANCE:+-rebalance}"
  DEFAULT_COST=5ms
else
  if [ "$PROTO" = classic ]; then BATTERY=${BATTERY:-continuo-quatro-bracos}; else BATTERY=${BATTERY:-continuo-quatro-bracos-$PROTO}; fi
  SCENARIO="${THREADS}-${DIST}"
  DEFAULT_COST=500ms
fi
RESULTS="$ROOT/docs/results/$BATTERY/$SCENARIO"
LOGS="$ROOT/docs/logs/$BATTERY/$SCENARIO"
JAR="$ROOT/consumer/build/libs/consumer-0.0.1-SNAPSHOT.jar"
PRODUCER_JAR="$ROOT/load-producer/build/libs/load-producer-0.0.1-SNAPSHOT.jar"
mkdir -p "$RESULTS" "$LOGS"
rm -f "$RESULTS/lag.csv" "$RESULTS/tailSeconds.txt"
cd "$ROOT"
export PROCESSING_COST=${PROCESSING_COST:-$DEFAULT_COST} CONCURRENCY=$THREADS \
       GROUP_PROTOCOL=$PROTO SHUTDOWN_ENDPOINT=unrestricted MSYS_NO_PATHCONV=1
# Sempre: um jar antigo ainda teria os cenários de outra versão
./gradlew -q :consumer:bootJar :load-producer:bootJar || exit 1

# Espera a app responder (até 90 s); se ela não subir, aborta mostrando o fim do log
wait_health() {
  for i in $(seq 1 90); do curl -sf -m 5 localhost:$1/actuator/health >/dev/null && return 0; sleep 1; done
  echo "a app na porta $1 não subiu; fim do log:"; tail -20 "$2"; exit 1
}

kafka_groups() {
  docker compose exec -T kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 "$@"
}

# Membros ativos nos groups dos cenários. Uma rodada só começa com os groups vazios: consumers de um processo morto
# à força ficam no group até o session timeout (45 s) e distorcem a medição. Sai com 1 se o Kafka não respondeu
members() {
  local total=0 n
  for arm in $ARMS; do
    n=$(kafka_groups --describe --group "partitioning-lab.$arm" --members 2>&1 | count_members "partitioning-lab.$arm") \
      || return 1
    total=$((total + n))
  done
  echo $total
}

# Partições com dono nos groups dos cenários, uma linha "group partição consumidor" por partição atribuída
assignment() {
  # group_args sem aspas: cada --group e cada nome viram um argumento
  kafka_groups --describe $(group_args) 2>/dev/null \
    | awk '$1 ~ /^partitioning-lab\./ && $7 != "-" && $7 != "" {print $1, $3, $7}' | sort
}

# Uma linha "cenário totalLag totalEvents maxPartitionLag processed" por cenário, lida do /experiment/status.
# Todo curl ao consumer tem -m (5 s; 60 s no start, que sobe os 400 listeners em ~9 s): um consumer que aceita a conexão e não responde travaria a espera para sempre
arm_status() {
  curl -s -m 5 localhost:8080/experiment/status | parse_arm_status
}

# Na saída, por erro ou no fim: nada desta rodada fica rodando. Um consumer esquecido na 8080 responderia
# ao wait_health da próxima rodada no lugar do novo, que não consegue abrir a porta
# Encerra de forma graciosa o consumer do PID $1 na porta $2; se ele não sair em 30 s, mata o processo
stop_app() {
  [ -n "${1:-}" ] && kill -0 "$1" 2>/dev/null || return 0
  curl -s -m 5 -X POST "localhost:$2/actuator/shutdown" >/dev/null 2>&1
  for i in $(seq 1 30); do kill -0 "$1" 2>/dev/null || return 0; sleep 1; done
  kill "$1" 2>/dev/null
}

cleanup() {
  [ -n "${SAMPLER_PID:-}" ] && kill "$SAMPLER_PID" 2>/dev/null
  [ -n "${PRODUCER_PID:-}" ] && kill "$PRODUCER_PID" 2>/dev/null
  stop_app "${APP2_PID:-}" 8081
  stop_app "${APP_PID:-}" 8080
  return 0
}
trap cleanup EXIT

# 1. Groups vazios
for i in $(seq 1 60); do
  MEMBERS=$(members) || { echo "o Kafka não respondeu à consulta dos groups; ver docker compose ps" >&2; exit 1; }
  [ "$MEMBERS" -eq 0 ] && break
  sleep 2
done
echo "membros nos groups antes da rodada: $MEMBERS" > "$RESULTS/producer.txt"

# Segunda instância (rebalance no drain): sobe na 8081 com a mesma concorrência e liga todos os cenários nela
start_second_instance() {
  SERVER_PORT=8081 java -jar "$JAR" > "$LOGS/app2.log" 2>&1 &
  APP2_PID=$!
  wait_health 8081 "$LOGS/app2.log"
  curl -sf -m 60 -X POST "localhost:8081/experiment/start?group=all" >/dev/null \
    || { echo "o start na segunda instância falhou"; exit 1; }
  echo "segunda instância ligada em t+$(( $(date +%s) - DRAIN_START ))s" >> "$RESULTS/producer.txt"
}

# Mensagens processadas por thread nas instâncias de $@ (instância, thread, total)
collect_threads() {
  for port in "$@"; do
    curl -sf -m 5 localhost:$port/actuator/prometheus 2>/dev/null | grep -E '^spring_kafka_listener_seconds_count\{' \
      | sed -E 's/.*name="([^"]*)".*result="([^"]*)".* ([0-9.E]+)$/\1 \2 \3/' \
      | awk -v p=$port '$2=="success"{printf "%s %s %d\n", p, $1, $3}'
  done | sort -k2,2V
}

if [ "$MODE" = drain ]; then
  # 2. Recria os tópicos e publica a pré-carga com o consumer parado
  java -jar "$PRODUCER_JAR" --rate="$PRELOAD_RATE" --duration="${PRELOAD_S}s" --distribution="$DIST" \
    > "$LOGS/producer.log" 2>&1 \
    || { echo "a pré-carga falhou; fim do log:"; tail -20 "$LOGS/producer.log"; exit 1; }
  echo "pré-carga: $EVENTS eventos por tópico a $PRELOAD_RATE/s" >> "$RESULTS/producer.txt"
  grep -E "partições usadas" "$LOGS/producer.log" | sed -E 's/^.*(service-orders\.)/\1/' >> "$RESULTS/producer.txt"

  # 3. Consumer parado e start de todos os cenários: o instante zero do drain
  java -jar "$JAR" > "$LOGS/app1.log" 2>&1 &
  APP_PID=$!
  wait_health 8080 "$LOGS/app1.log"
  DRAIN_START=$(date +%s)
  curl -sf -m 60 -X POST "localhost:8080/experiment/start?group=all" >/dev/null || { echo "o start com group=all falhou"; exit 1; }

  # 4. Espera os cenários drenarem, com a segunda instância no instante pedido; até 30 min
  LAST_STATUS=""; CONSUMER_DOWN=""; APP2_PID=""
  wait_drain "$RESULTS/producer.txt" "$DRAIN_START" "$DRAIN_LIMIT" "$REBALANCE" "$LOGS/app1.log"

  # Resultado: status de cada cenário e mensagens processadas por thread nas instâncias que rodaram
  if [ -n "$CONSUMER_DOWN" ]; then
    printf '%s' "$LAST_STATUS" > "$RESULTS/status.json"
  else
    curl -s -m 5 localhost:8080/experiment/status > "$RESULTS/status.json"
  fi
  collect_threads 8080 ${APP2_PID:+8081} > "$RESULTS/threads.txt"

  # Encerramento gracioso: os consumers saem do group antes de a JVM terminar
  stop_app "$APP2_PID" 8081; APP2_PID=""
  stop_app "$APP_PID" 8080; APP_PID=""

  echo "== $BATTERY: $SCENARIO (EVENTS=$EVENTS PRELOAD_RATE=$PRELOAD_RATE PROCESSING_COST=$PROCESSING_COST)"
  cat "$RESULTS/producer.txt"
  grep -oE '"group":"[^"]*"|"drainSeconds":[^,]*|"assignmentSettledSeconds":[^,]*' "$RESULTS/status.json" | sed 's/"//g' | paste -sd' '
  exit 0
fi

# 2. Recria os tópicos, sem publicar
java -jar "$PRODUCER_JAR" --duration=0s > "$LOGS/producer-reset.log" 2>&1 \
  || { echo "falha ao recriar os tópicos; fim do log:"; tail -20 "$LOGS/producer-reset.log"; exit 1; }

# 3. Consumer parado e start de todos os cenários
java -jar "$JAR" > "$LOGS/app1.log" 2>&1 &
APP_PID=$!
wait_health 8080 "$LOGS/app1.log"
START_AT=$(date +%s)
curl -sf -m 60 -X POST "localhost:8080/experiment/start?group=all" >/dev/null || { echo "o start com group=all falhou"; exit 1; }
echo "start de todos os braços em $(( $(date +%s) - START_AT ))s"

# 4. Atribuição estável: as 100 partições de cada cenário com dono e sem mudança por 10 s
EXPECTED=$(( $(arm_count) * 100 )); LAST=""; SINCE=$(date +%s); ASSIGN_START=$SINCE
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
lag_sampler "$RESULTS/lag.csv" "$T0" 5 &
SAMPLER_PID=$!
wait $PRODUCER_PID; PRODUCER_EXIT=$?
# O processo terminou: o trap de saída não deve matar outro que reuse o número
PRODUCER_PID=""
PRODUCER_END=$(date +%s)
# Na mesma escala do lag.csv: o Comparativo.java marca este instante no gráfico
echo "fim da produção em $(( PRODUCER_END - T0 ))s" >> "$RESULTS/producer.txt"
grep -E "partições usadas" "$LOGS/producer.log" | sed -E 's/^.*(service-orders\.)/\1/' >> "$RESULTS/producer.txt"
[ "$PRODUCER_EXIT" -eq 0 ] || echo "producer terminou com erro (código $PRODUCER_EXIT); ver $LOGS/producer.log" >> "$RESULTS/producer.txt"

# 6. Cauda: espera cada cenário zerar o lag com tudo processado, até DURATION + 30 min; 7. tempo de cauda por cenário
# Contador à parte (DONE, no wait_tail): com set -u, ${#TAIL[@]} falha enquanto o array está vazio
declare -A TAIL; LAST_STATUS=""; CONSUMER_DOWN=""
wait_tail "$RESULTS/producer.txt" "$PRODUCER_END" "$TAIL_LIMIT" "$LOGS/app1.log"
stop_sampler
# Um cenário que não zerou dentro do limite fica fora do arquivo, e o TIMEOUT fica no producer.txt
for arm in $ARMS; do [ -n "${TAIL[$arm]:-}" ] && echo "$arm ${TAIL[$arm]}"; done > "$RESULTS/tailSeconds.txt"

# Resultado: status de cada cenário e mensagens processadas por thread (instância, thread, total).
# Com o consumer fora do ar, o status.json fica com o último status lido na cauda, e não com uma resposta vazia
if [ -n "$CONSUMER_DOWN" ]; then
  printf '%s' "$LAST_STATUS" > "$RESULTS/status.json"
else
  curl -s -m 5 localhost:8080/experiment/status > "$RESULTS/status.json"
fi
collect_threads 8080 > "$RESULTS/threads.txt"

# Encerramento gracioso: os consumers saem do group antes de a JVM terminar
curl -s -m 5 -X POST localhost:8080/actuator/shutdown >/dev/null 2>&1
while curl -s -m 5 -o /dev/null localhost:8080/actuator/health; do sleep 1; done

echo "== $BATTERY: $SCENARIO (RATE=$RATE DURATION=$DURATION PROCESSING_COST=$PROCESSING_COST)"
cat "$RESULTS/producer.txt"
echo "-- tempo para zerar o lag depois da produção (s)"
cat "$RESULTS/tailSeconds.txt"
