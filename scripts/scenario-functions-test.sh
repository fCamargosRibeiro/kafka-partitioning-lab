#!/usr/bin/env bash
# Testes das funções do run-scenario.sh. Uso: scripts/scenario-functions-test.sh (sai com 1 se algum falhar)
set -u
. "$(dirname "$0")/scenario-functions.sh"

FAILURES=0
check() {
  local name=$1 expected=$2 actual=$3
  if [ "$expected" = "$actual" ]; then echo "ok   $name"; else echo "FALHA $name: esperado '$expected', obtido '$actual'"; FAILURES=$((FAILURES + 1)); fi
}
# Roda num subshell: um erro aritmético do bash não derruba o teste
seconds_of() { ( to_seconds "$1" ) 2>/dev/null && return 0; echo "recusada"; }

check "30s vira 30"             "30"       "$(seconds_of 30s)"
check "10m vira 600"            "600"      "$(seconds_of 10m)"
check "1h vira 3600"            "3600"     "$(seconds_of 1h)"
check "08m vira 480 (base 10)"  "480"      "$(seconds_of 08m)"
check "1m30s é recusada"        "recusada" "$(seconds_of 1m30s)"
check "500ms é recusada"        "recusada" "$(seconds_of 500ms)"
check "m sem número é recusada" "recusada" "$(seconds_of m)"
check "30 sem unidade é recusada" "recusada" "$(seconds_of 30)"
check "vazia é recusada"        "recusada" "$(seconds_of '')"

finished() { arm_finished "$@" && echo sim || echo não; }
check "lag 0 e tudo processado termina"        "sim" "$(finished 0 1000 1000)"
check "lag 0 com reentrega (processed > events) termina" "sim" "$(finished 0 1000 1003)"
check "lag 0 com processamento faltando não termina"     "não" "$(finished 0 1000 999)"
check "lag acima de 0 não termina"             "não" "$(finished 5 1000 1000)"

STATUS='[{"group":"round-robin","state":"RUNNING","totalLag":3,"totalEvents":10,"maxPartitionLag":1,"processed":7}]'
check "status válido vira uma linha por braço" "round-robin 3 10 1 7" "$(printf '%s' "$STATUS" | parse_arm_status)"
check "resposta fora do formato não vira linha" "" "$(printf '%s' '{"group":"x","erro":"oops"}' | parse_arm_status)"

# count_members: lê a saída do kafka-consumer-groups --describe --members e só conta se o broker respondeu
members_of() { printf '%s\n' "$2" | count_members "$1" || echo "erro"; }
HEADER="GROUP                        CONSUMER-ID   HOST   CLIENT-ID   #PARTITIONS"
check "dois membros são contados" "2" "$(members_of partitioning-lab.round-robin "$HEADER
partitioning-lab.round-robin c1 /1.2.3.4 c1 50
partitioning-lab.round-robin c2 /1.2.3.4 c2 50")"
check "group sem membros conta 0" "0" "$(members_of partitioning-lab.round-robin "
Consumer group 'partitioning-lab.round-robin' has no active members.

$HEADER")"
check "group inexistente conta 0" "0" \
  "$(members_of partitioning-lab.x "Error: Executing consumer group command failed due to org.apache.kafka.common.errors.GroupIdNotFoundException: Group partitioning-lab.x not found.")"
check "broker inacessível é erro, e não 0 membros" "erro" \
  "$(members_of partitioning-lab.x "[2026-12-13 15:25:10,420] WARN [AdminClient clientId=adminclient-1] Connection to node -1 (localhost/127.0.0.1:9999) could not be established.")"
check "saída vazia (docker fora do ar) é erro" "erro" "$(members_of partitioning-lab.x "")"

# Lista de cenários: um lugar só, de onde saem as contagens e os groups do script (R9)
check "a lista tem os quatro braços" "round-robin by-type-status kafka-default kafka-default-small-batch" "$ARMS"
check "a quantidade de braços sai da lista" "4" "$(arm_count)"
check "os groups do --describe saem da lista" \
  "--group partitioning-lab.round-robin --group partitioning-lab.by-type-status --group partitioning-lab.kafka-default --group partitioning-lab.kafka-default-small-batch" \
  "$(group_args)"

WORK=$(mktemp -d)

# lag_sampler e stop_sampler: depois de parar o amostrador, uma amostra em andamento não chega ao arquivo
arm_status() { sleep 1; echo "round-robin 3 10 1 7"; }
lag_sampler "$WORK/lag.csv" "$(date +%s)" 5 &
SAMPLER_PID=$!
sleep 0.3
stop_sampler
sleep 1.5
check "amostra em andamento não entra no lag.csv depois do stop" "0" "$(cat "$WORK/lag.csv" 2>/dev/null | grep -c .)"
check "stop_sampler esquece o PID" "" "${SAMPLER_PID:-}"

# wait_tail: espera cada cenário terminar, e grava TIMEOUT quando a rodada é cortada
THREE_DONE='{"group":"round-robin","totalLag":0,"totalEvents":10,"maxPartitionLag":0,"processed":10},{"group":"by-type-status","totalLag":0,"totalEvents":10,"maxPartitionLag":0,"processed":10},{"group":"kafka-default","totalLag":0,"totalEvents":10,"maxPartitionLag":0,"processed":11}'
FINISHED="[$THREE_DONE,{\"group\":\"kafka-default-small-batch\",\"totalLag\":0,\"totalEvents\":10,\"maxPartitionLag\":0,\"processed\":10}]"
LAGGING="[$THREE_DONE,{\"group\":\"kafka-default-small-batch\",\"totalLag\":4,\"totalEvents\":10,\"maxPartitionLag\":2,\"processed\":6}]"
consumer_status() { printf '%s' "$FINISHED"; }
consumer_alive() { return 0; }
: > "$WORK/producer.txt"; declare -A TAIL=(); CONSUMER_DOWN=""; LAST_STATUS=""
wait_tail "$WORK/producer.txt" "$(date +%s)" 60 app1.log > /dev/null
check "os quatro braços terminados entram no TAIL" "4" "${#TAIL[@]}"
check "rodada completa não grava TIMEOUT" "0" "$(grep -c '^TIMEOUT$' "$WORK/producer.txt")"
check "o último status lido fica guardado" "$FINISHED" "$LAST_STATUS"

# Três cenários prontos não encerram a cauda: o quarto ainda tem lag e estoura o limite (0 s)
consumer_status() { printf '%s' "$LAGGING"; }
: > "$WORK/producer.txt"; declare -A TAIL=(); CONSUMER_DOWN=""; LAST_STATUS=""
wait_tail "$WORK/producer.txt" "$(date +%s)" 0 app1.log > /dev/null
check "braço com lag não entra no TAIL" "" "${TAIL[kafka-default-small-batch]:-}"
check "três de quatro braços prontos grava TIMEOUT" "1" "$(grep -c '^TIMEOUT$' "$WORK/producer.txt")"

consumer_status() { return 1; }
consumer_alive() { return 1; }
: > "$WORK/producer.txt"; declare -A TAIL=(); CONSUMER_DOWN=""; LAST_STATUS=""
wait_tail "$WORK/producer.txt" "$(date +%s)" 60 app1.log > /dev/null
check "consumer fora do ar grava TIMEOUT" "1" "$(grep -c '^TIMEOUT$' "$WORK/producer.txt")"
check "consumer fora do ar fica marcado" "1" "$CONSUMER_DOWN"
check "consumer fora do ar é explicado no producer.txt" "1" "$(grep -c 'parou de responder' "$WORK/producer.txt")"

# Modo drain: duração da pré-carga (drain-quatro-bracos R2)
preload_of() { ( preload_seconds "$1" "$2" ) 2>/dev/null || echo "recusada"; }
check "100000 a 2000/s dura 50 s"            "50"       "$(preload_of 100000 2000)"
check "100000 a 3000/s não divide exato"     "recusada" "$(preload_of 100000 3000)"
check "taxa zero é recusada"                 "recusada" "$(preload_of 100000 0)"
check "eventos não numéricos são recusados"  "recusada" "$(preload_of muitos 2000)"

# all_drained: todos os cenários da lista em DRAINED
DRAINED_ALL='[{"group":"round-robin","state":"DRAINED"},{"group":"by-type-status","state":"DRAINED"},{"group":"kafka-default","state":"DRAINED"},{"group":"kafka-default-small-batch","state":"DRAINED"}]'
ONE_RUNNING='[{"group":"round-robin","state":"DRAINED"},{"group":"by-type-status","state":"RUNNING"},{"group":"kafka-default","state":"DRAINED"},{"group":"kafka-default-small-batch","state":"DRAINED"}]'
drained() { printf '%s' "$1" | all_drained && echo sim || echo não; }
check "quatro braços DRAINED terminam o drain"  "sim" "$(drained "$DRAINED_ALL")"
check "um braço RUNNING não termina o drain"    "não" "$(drained "$ONE_RUNNING")"
check "resposta vazia não termina o drain"      "não" "$(drained "")"

# wait_drain: espera o drain, liga a segunda instância uma vez e grava TIMEOUT no limite
SECOND_STARTS=0
start_second_instance() { SECOND_STARTS=$((SECOND_STARTS + 1)); }
consumer_alive() { return 0; }
consumer_status() { printf '%s' "$DRAINED_ALL"; }
: > "$WORK/producer.txt"; LAST_STATUS=""; CONSUMER_DOWN=""
wait_drain "$WORK/producer.txt" "$(date +%s)" 60 "" app1.log > /dev/null
check "drain completo não grava TIMEOUT" "0" "$(grep -c '^TIMEOUT$' "$WORK/producer.txt")"
check "drain completo guarda o último status" "$DRAINED_ALL" "$LAST_STATUS"
check "sem rebalance a segunda instância não sobe" "0" "$SECOND_STARTS"

# Duas leituras com um cenário RUNNING antes do drain; a contagem passa por arquivo porque o $(...) roda num subshell
echo 0 > "$WORK/reads"
consumer_status() { local n; n=$(( $(cat "$WORK/reads") + 1 )); echo "$n" > "$WORK/reads"
  if [ "$n" -le 2 ]; then printf '%s' "$ONE_RUNNING"; else printf '%s' "$DRAINED_ALL"; fi; }
: > "$WORK/producer.txt"; SECOND_STARTS=0
wait_drain "$WORK/producer.txt" "$(date +%s)" 60 0 app1.log > /dev/null
check "com rebalance a segunda instância sobe uma vez" "1" "$SECOND_STARTS"
check "rebalance com drain completo não grava TIMEOUT" "0" "$(grep -c '^TIMEOUT$' "$WORK/producer.txt")"

consumer_status() { printf '%s' "$ONE_RUNNING"; }
: > "$WORK/producer.txt"; SECOND_STARTS=0
wait_drain "$WORK/producer.txt" "$(date +%s)" 0 "" app1.log > /dev/null
check "braço sem drain no limite grava TIMEOUT" "1" "$(grep -c '^TIMEOUT$' "$WORK/producer.txt")"
check "o status do braço sem drain fica guardado" "$ONE_RUNNING" "$LAST_STATUS"

consumer_status() { return 1; }
consumer_alive() { return 1; }
: > "$WORK/producer.txt"; CONSUMER_DOWN=""
wait_drain "$WORK/producer.txt" "$(date +%s)" 60 "" app1.log > /dev/null
check "consumer fora do ar no drain grava TIMEOUT" "1" "$(grep -c '^TIMEOUT$' "$WORK/producer.txt")"
check "consumer fora do ar no drain fica marcado" "1" "$CONSUMER_DOWN"
rm -rf "$WORK"

[ "$FAILURES" -eq 0 ] && echo "todos os testes passaram" || { echo "$FAILURES teste(s) falharam"; exit 1; }
