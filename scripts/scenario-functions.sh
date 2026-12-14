# Funções puras do run-scenario.sh, separadas para o scenario-functions-test.sh testar sem broker nem consumer.

# Os cenários da rodada, num lugar só: a quantidade de cenários, de partições esperadas e os groups saem daqui
ARMS="round-robin by-type-status kafka-default kafka-default-small-batch"
arm_count() { set -- $ARMS; echo $#; }
# Argumentos do kafka-consumer-groups --describe para todos os groups do experimento
group_args() { local arm out=""; for arm in $ARMS; do out+="${out:+ }--group partitioning-lab.$arm"; done; echo "$out"; }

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

# Um cenário terminou a cauda quando o lag zerou e tudo o que foi publicado foi processado. O processed só cresce
# e conta as reentregas (at-least-once, ack por lote): depois de um rebalance, ele passa do totalEvents
arm_finished() {
  local lag=$1 events=$2 processed=$3
  [ "$lag" -eq 0 ] && [ "$processed" -ge "$events" ]
}

# Lê o JSON do /experiment/status na entrada e escreve "cenário totalLag totalEvents maxPartitionLag processed" por cenário.
# Uma linha fora do formato é descartada, e não repassada crua para as comparações numéricas
parse_arm_status() {
  tr '{' '\n' | grep '"group"' \
    | sed -nE 's/.*"group":"([^"]*)".*"totalLag":([0-9]+),"totalEvents":([0-9]+).*"maxPartitionLag":([0-9]+),"processed":([0-9]+).*/\1 \2 \3 \4 \5/p'
}

# Conta os membros do group $1 na saída do kafka-consumer-groups --describe --members (stdout e stderr) lida na entrada.
# O comando sai com 0 mesmo sem broker, então só a saída prova que ele respondeu: o cabeçalho GROUP ou o group
# inexistente. Sem isso, um Kafka fora do ar contaria como "nenhum membro" e a rodada começaria assim mesmo
count_members() {
  local out
  out=$(cat)
  printf '%s\n' "$out" | grep -qE '^GROUP |GroupIdNotFoundException' || return 1
  # O grep -c sai com 1 quando conta 0, e aqui 0 membros é resposta válida
  printf '%s\n' "$out" | grep -cE "^$1 " || true
}

# Grava em $1, a cada $3 s, uma linha "segundos,cenário,totalLag,maxPartitionLag" por cenário, contando de $2 (R22).
# A linha é montada antes e gravada pelo próprio laço: com o laço morto, um curl ainda em andamento não grava depois
lag_sampler() {
  local file=$1 t0=$2 interval=$3 now lines
  while true; do
    now=$(( $(date +%s) - t0 ))
    lines=$(arm_status | awk -v t="$now" '{printf "%d,%s,%d,%d\n", t, $1, $2, $4}')
    [ -n "$lines" ] && printf '%s\n' "$lines" >> "$file"
    sleep "$interval"
  done
}

# Para o lag_sampler e esquece o PID: o trap de saída não mata depois um processo que reusou o número
stop_sampler() {
  kill "$SAMPLER_PID" 2>/dev/null; wait "$SAMPLER_PID" 2>/dev/null
  SAMPLER_PID=""
}

# Status do consumer e prova de vida, usados na cauda
consumer_status() { curl -sf -m 5 localhost:8080/experiment/status; }
consumer_alive() { curl -sf -m 5 localhost:8080/actuator/health >/dev/null; }

# Etapa 6: espera cada cenário zerar o lag com tudo processado, até $3 s depois do fim da produção ($2, epoch).
# Preenche TAIL (cenário -> segundos, declarado com declare -A por quem chama) e LAST_STATUS, o último status lido.
# Um cenário que não terminou deixa TIMEOUT em $1 (producer.txt), também quando o consumer para de responder:
# sem a marca, a rodada cortada pareceria completa. $4 é o log do consumer, citado na mensagem
wait_tail() {
  local producer_txt=$1 end=$2 limit=$3 app_log=$4 elapsed status arm lag events processed
  DONE=0
  while true; do
    elapsed=$(( $(date +%s) - end ))
    if status=$(consumer_status); then
      LAST_STATUS=$status
    elif consumer_alive; then
      status=""  # falha passageira: nenhum braço termina nesta volta, e o limite continua valendo
    else
      echo "o consumer parou de responder durante a cauda (${elapsed}s depois da produção); ver $app_log" \
        | tee -a "$producer_txt"
      echo TIMEOUT >> "$producer_txt"
      CONSUMER_DOWN=1
      return 0
    fi
    while read -r arm lag events _ processed; do
      [ -z "${arm:-}" ] && continue
      if [ -z "${TAIL[$arm]:-}" ] && arm_finished "$lag" "$events" "$processed"; then
        TAIL[$arm]=$elapsed; DONE=$((DONE + 1))
      fi
    done < <(printf '%s' "$status" | parse_arm_status)
    [ "$DONE" -eq "$(arm_count)" ] && return 0
    if [ "$elapsed" -gt "$limit" ]; then echo TIMEOUT >> "$producer_txt"; return 0; fi
    sleep 1
  done
}

# Modo drain: segundos de pré-carga para publicar $1 eventos a $2 por segundo. Só aceita inteiros positivos
# que dividem exato: com resto, a pré-carga publicaria outro número de eventos
preload_seconds() {
  [[ $1 =~ ^[0-9]+$ && $2 =~ ^[0-9]+$ ]] || return 1
  local events=$(( 10#$1 )) rate=$(( 10#$2 ))
  [ "$events" -gt 0 ] && [ "$rate" -gt 0 ] && [ $(( events % rate )) -eq 0 ] || return 1
  echo $(( events / rate ))
}

# O JSON do /experiment/status, lido na entrada, tem todos os cenários da lista em DRAINED
all_drained() {
  local drained
  drained=$(grep -o '"state":"DRAINED"' | grep -c .)
  [ "$drained" -eq "$(arm_count)" ]
}

# Modo drain: espera todos os cenários em DRAINED, até $3 s depois do start ($2, epoch). Com $4 (segundos), chama
# start_second_instance uma vez quando o tempo do start passa de $4 (rebalance). Preenche LAST_STATUS.
# Um cenário sem drain no limite, ou o consumer fora do ar, deixa TIMEOUT em $1 (producer.txt); $5 é o log do consumer
wait_drain() {
  local producer_txt=$1 start=$2 limit=$3 delay=$4 app_log=$5 elapsed status second=""
  while true; do
    elapsed=$(( $(date +%s) - start ))
    if [ -n "$delay" ] && [ -z "$second" ] && [ "$elapsed" -ge "$delay" ]; then
      start_second_instance; second=1
    fi
    if status=$(consumer_status); then
      LAST_STATUS=$status
      printf '%s' "$status" | all_drained && return 0
    elif ! consumer_alive; then
      echo "o consumer parou de responder durante o drain (t+${elapsed}s); ver $app_log" | tee -a "$producer_txt"
      echo TIMEOUT >> "$producer_txt"
      CONSUMER_DOWN=1
      return 0
    fi
    if [ "$elapsed" -ge "$limit" ]; then echo TIMEOUT >> "$producer_txt"; return 0; fi
    sleep 1
  done
}
