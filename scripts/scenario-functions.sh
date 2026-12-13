# Funções puras do run-scenario.sh, separadas para o scenario-functions-test.sh testar sem broker nem consumer.

# Segundos de uma duração no formato do Spring aceito aqui (30s, 10m, 1h): o limite da cauda depende dela.
# Só número e uma unidade: 1m30s e 500ms o Spring aceita, mas esta conta não.
# O 10# lê o número em base 10, e não como octal (08m)
to_seconds() {
  [[ $1 =~ ^([0-9]+)([smh])$ ]] || return 1
  local n=$(( 10#${BASH_REMATCH[1]} ))
  case "${BASH_REMATCH[2]}" in
    s) echo "$n" ;;
    m) echo $(( n * 60 )) ;;
    h) echo $(( n * 3600 )) ;;
  esac
}

# Um braço terminou a cauda quando o lag zerou e tudo o que foi publicado foi processado. O processed só cresce
# e conta as reentregas (at-least-once, ack por lote): depois de um rebalance, ele passa do totalEvents
arm_finished() {
  local lag=$1 events=$2 processed=$3
  [ "$lag" -eq 0 ] && [ "$processed" -ge "$events" ]
}

# Lê o JSON do /experiment/status na entrada e escreve "braço totalLag totalEvents maxPartitionLag processed" por braço.
# Uma linha fora do formato é descartada, e não repassada crua para as comparações numéricas
parse_arm_status() {
  tr '{' '\n' | grep '"group"' \
    | sed -nE 's/.*"group":"([^"]*)".*"totalLag":([0-9]+),"totalEvents":([0-9]+).*"maxPartitionLag":([0-9]+),"processed":([0-9]+).*/\1 \2 \3 \4 \5/p'
}
