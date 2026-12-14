#!/usr/bin/env bash
# Testes do Comparativo.java, executado sobre a pasta de exemplo em scripts/testdata/comparativo e sobre variações
# dela. Uso: scripts/comparativo-test.sh (sai com 1 se algum falhar)
set -u
HERE=$(cd "$(dirname "$0")" && pwd)
GENERATOR="$HERE/Comparativo.java"
EXAMPLE="$HERE/testdata/comparativo/100-uniform"
EXPECTED="$HERE/testdata/comparativo/comparativo-esperado.md"
WORK=$(mktemp -d)
trap 'rm -rf "$WORK"' EXIT

FAILURES=0
pass() { echo "ok   $1"; }
fail() { echo "FALHA $1: $2"; FAILURES=$((FAILURES + 1)); }

# Copia o exemplo para uma pasta nova com o mesmo nome (o título da tabela usa o nome da pasta)
prepare() { local dir="$WORK/$1/100-uniform"; rm -rf "$WORK/$1"; mkdir -p "$dir"; cp "$EXAMPLE"/* "$dir/"; echo "$dir"; }
generate() { java "$GENERATOR" "$1" > "$WORK/out.txt" 2>&1; }

# 1. Pasta completa: a tabela esperada e um GIF animado
DIR=$(prepare completo)
if generate "$DIR"; then
  if diff -u --strip-trailing-cr "$EXPECTED" "$DIR/comparativo.md" > "$WORK/diff.txt"; then pass "tabela igual à esperada"
  else fail "tabela igual à esperada" "$(cat "$WORK/diff.txt")"; fi
  if [ "$(head -c 6 "$DIR/comparativo.gif" 2>/dev/null)" = "GIF89a" ] && grep -aq NETSCAPE2.0 "$DIR/comparativo.gif"; then
    pass "GIF animado gerado"
  else fail "GIF animado gerado" "comparativo.gif ausente ou sem animação"; fi
else
  fail "pasta completa gera o comparativo" "$(cat "$WORK/out.txt")"
fi

# 2. Cada um dos cinco arquivos ausente: encerra com erro nomeando o arquivo
for file in producer.txt threads.txt lag.csv status.json tailSeconds.txt; do
  DIR=$(prepare "sem-$file"); rm "$DIR/$file"
  if generate "$DIR"; then fail "sem $file encerra com erro" "terminou com sucesso"
  elif grep -q "$file" "$WORK/out.txt"; then pass "sem $file encerra nomeando o arquivo"
  else fail "sem $file encerra nomeando o arquivo" "$(cat "$WORK/out.txt")"; fi
done

# 3. Linha fora do formato: encerra nomeando o arquivo e a linha
invalid_line() {
  local file=$1 line=$2 content=$3 dir
  dir=$(prepare "invalida-$file")
  sed -i "${line}s/.*/$content/" "$dir/$file"
  if generate "$dir"; then fail "$file linha $line inválida encerra com erro" "terminou com sucesso"
  elif grep -q "$file" "$WORK/out.txt" && grep -q "linha $line" "$WORK/out.txt"; then
    pass "$file linha $line inválida encerra nomeando arquivo e linha"
  else fail "$file linha $line inválida encerra nomeando arquivo e linha" "$(cat "$WORK/out.txt")"; fi
}
invalid_line producer.txt 4 "service-orders.by-type-status: eventos=muitos"
invalid_line threads.txt 2 "8080 round-robin-1"
invalid_line lag.csv 3 "0,by-type-status,abc,0"
invalid_line lag.csv 1 "tempo,braco,lag"
invalid_line tailSeconds.txt 3 "kafka-default trinta"
invalid_line status.json 1 '[{"group":"round-robin","latencyP50Ms":"x"}]'

# 4. Cenário sem eventos processados: percentis nulos viram "—"
DIR=$(prepare sem-eventos)
sed -i 's/"latencyP50Ms":17300.0,"latencyP95Ms":52000.0,"latencyP99Ms":58100.0,"latencyMaxMs":60250.0/"latencyP50Ms":null,"latencyP95Ms":null,"latencyP99Ms":null,"latencyMaxMs":null/' "$DIR/status.json"
if generate "$DIR" && grep -q "^| Latência P50 | 503 ms | 1,5 s | — | 980 ms |$" "$DIR/comparativo.md" \
    && grep -q "^| Latência máxima | 655 ms | 6,3 s | — | 2,8 s |$" "$DIR/comparativo.md"; then
  pass "braço sem eventos mostra — nos percentis"
else fail "braço sem eventos mostra — nos percentis" "$(cat "$WORK/out.txt"; grep Latência "$DIR/comparativo.md" 2>/dev/null)"; fi

# 5. TIMEOUT: o cenário que não zerou o lag aparece como "> limite"
DIR=$(prepare timeout)
sed -i '/^kafka-default /d' "$DIR/tailSeconds.txt"; echo TIMEOUT >> "$DIR/producer.txt"
if generate "$DIR" && grep -q "^| Tempo para zerar o lag depois da produção | 2 s | 4 s | > limite | 3 s |$" "$DIR/comparativo.md"; then
  pass "braço com TIMEOUT mostra > limite"
else fail "braço com TIMEOUT mostra > limite" "$(cat "$WORK/out.txt"; grep zerar "$DIR/comparativo.md" 2>/dev/null)"; fi

# 6. Latência que arredonda para 1000 ms aparece em segundos, como 1000 ms
DIR=$(prepare fronteira-segundo)
sed -i 's/"latencyP99Ms":612.0/"latencyP99Ms":999.7/' "$DIR/status.json"
if generate "$DIR" && grep -q "^| Latência P99 | 1,0 s | 6,0 s | 58,1 s | 2,6 s |$" "$DIR/comparativo.md"; then
  pass "latência de 999,7 ms aparece como 1,0 s"
else fail "latência de 999,7 ms aparece como 1,0 s" "$(cat "$WORK/out.txt"; grep P99 "$DIR/comparativo.md" 2>/dev/null)"; fi

# 7. Só a amostra de t=0 e fim da produção em 0 s: o eixo X ainda tem largura e o GIF é gerado
DIR=$(prepare so-t0)
sed -i '/^[1-9]/d' "$DIR/lag.csv"; sed -i 's/^fim da produção em .*/fim da produção em 0s/' "$DIR/producer.txt"
if generate "$DIR" && [ "$(head -c 6 "$DIR/comparativo.gif" 2>/dev/null)" = "GIF89a" ]; then
  pass "rodada só com t=0 gera o GIF"
else fail "rodada só com t=0 gera o GIF" "$(cat "$WORK/out.txt")"; fi

# 8. Eventos por thread acima de mil: separador de milhar, como nas outras linhas
DIR=$(prepare milhar)
sed -i 's/^8080 by-type-status-1 38$/8080 by-type-status-1 4073/; s/^8080 kafka-default-0 0$/8080 kafka-default-0 1198/; s/^8080 kafka-default-1 76$/8080 kafka-default-1 12345/' "$DIR/threads.txt"
if generate "$DIR" && grep -q "^| Eventos por thread (mín–máx) | 6–6 | 0–4.073 | 5–12.345 | 4–17 |$" "$DIR/comparativo.md"; then
  pass "eventos por thread com separador de milhar"
else fail "eventos por thread com separador de milhar" "$(cat "$WORK/out.txt"; grep thread "$DIR/comparativo.md" 2>/dev/null)"; fi

# 9. Pasta de uma bateria antiga, com três cenários: o cenário que falta aparece com "—", e o GIF é gerado
DIR=$(prepare tres-bracos)
for file in producer.txt threads.txt lag.csv tailSeconds.txt; do sed -i '/kafka-default-small-batch/d' "$DIR/$file"; done
sed -i 's/,{"group":"kafka-default-small-batch"[^}]*}//' "$DIR/status.json"
if generate "$DIR" && grep -q "^| Partições usadas | 100/100 | 29/100 | 9/100 | — |$" "$DIR/comparativo.md" \
    && grep -q "^| Latência P95 | 541 ms | 4,9 s | 52,0 s | — |$" "$DIR/comparativo.md" \
    && grep -q "^| Tempo para zerar o lag depois da produção | 2 s | 4 s | 35 s | — |$" "$DIR/comparativo.md" \
    && [ "$(head -c 6 "$DIR/comparativo.gif" 2>/dev/null)" = "GIF89a" ]; then
  pass "pasta de três braços mostra — no braço que falta"
else fail "pasta de três braços mostra — no braço que falta" "$(cat "$WORK/out.txt"; cat "$DIR/comparativo.md" 2>/dev/null)"; fi

# 10. Pasta antiga, de três cenários, com TIMEOUT: só o cenário que rodou e não zerou mostra "> limite"; o que não
# existia na rodada continua "—"
DIR=$(prepare tres-bracos-timeout)
for file in producer.txt threads.txt lag.csv tailSeconds.txt; do sed -i '/kafka-default-small-batch/d' "$DIR/$file"; done
sed -i 's/,{"group":"kafka-default-small-batch"[^}]*}//' "$DIR/status.json"
sed -i '/^kafka-default /d' "$DIR/tailSeconds.txt"; echo TIMEOUT >> "$DIR/producer.txt"
if generate "$DIR" && grep -q "^| Tempo para zerar o lag depois da produção | 2 s | 4 s | > limite | — |$" "$DIR/comparativo.md"; then
  pass "pasta de três braços com TIMEOUT mostra — no braço que falta"
else fail "pasta de três braços com TIMEOUT mostra — no braço que falta" "$(cat "$WORK/out.txt"; grep zerar "$DIR/comparativo.md" 2>/dev/null)"; fi

# 11. Legenda do GIF só com os cenários que rodaram: na pasta de três cenários o amarelo do kafka-default-small-batch
# não aparece em nenhum pixel do primeiro quadro; na pasta completa, aparece. Tolerância para a quantização do GIF
cat > "$WORK/Amarelo.java" <<'EOF'
import javax.imageio.ImageIO;
import java.awt.image.BufferedImage;
import java.io.File;

class Amarelo {
    public static void main(String[] args) throws Exception {
        BufferedImage image = ImageIO.read(new File(args[0]));
        int count = 0;
        for (int y = 0; y < image.getHeight(); y++) {
            for (int x = 0; x < image.getWidth(); x++) {
                int rgb = image.getRGB(x, y);
                int r = rgb >> 16 & 0xff, g = rgb >> 8 & 0xff, b = rgb & 0xff;
                if (Math.abs(r - 0xf2) + Math.abs(g - 0xa6) + Math.abs(b) < 40) {
                    count++;
                }
            }
        }
        System.out.println(count);
    }
}
EOF
yellow() { java "$WORK/Amarelo.java" "$1" 2>&1; }
DIR=$(prepare legenda-tres-bracos)
for file in producer.txt threads.txt lag.csv tailSeconds.txt; do sed -i '/kafka-default-small-batch/d' "$DIR/$file"; done
sed -i 's/,{"group":"kafka-default-small-batch"[^}]*}//' "$DIR/status.json"
FULL=$(prepare legenda-quatro-bracos)
if generate "$DIR" && generate "$FULL" && [ "$(yellow "$DIR/comparativo.gif")" = "0" ] \
    && [ "$(yellow "$FULL/comparativo.gif")" -gt 0 ] 2>/dev/null; then
  pass "legenda do GIF só com os braços que rodaram"
else fail "legenda do GIF só com os braços que rodaram" \
  "pixels amarelos: três braços=$(yellow "$DIR/comparativo.gif"), quatro=$(yellow "$FULL/comparativo.gif")"; fi

[ "$FAILURES" -eq 0 ] && echo "todos os testes passaram" || { echo "$FAILURES teste(s) falharam"; exit 1; }
