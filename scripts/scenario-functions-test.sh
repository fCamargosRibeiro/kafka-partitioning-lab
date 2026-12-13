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

[ "$FAILURES" -eq 0 ] && echo "todos os testes passaram" || { echo "$FAILURES teste(s) falharam"; exit 1; }
