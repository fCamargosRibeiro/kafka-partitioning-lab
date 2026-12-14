import javax.imageio.IIOImage;
import javax.imageio.ImageIO;
import javax.imageio.ImageTypeSpecifier;
import javax.imageio.ImageWriteParam;
import javax.imageio.ImageWriter;
import javax.imageio.metadata.IIOMetadata;
import javax.imageio.metadata.IIOMetadataNode;
import javax.imageio.stream.ImageOutputStream;
import java.awt.BasicStroke;
import java.awt.Color;
import java.awt.Font;
import java.awt.Graphics2D;
import java.awt.RenderingHints;
import java.awt.geom.Path2D;
import java.awt.image.BufferedImage;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.text.NumberFormat;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.TreeSet;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Gera o comparativo de uma rodada do scripts/run-scenario.sh: {@code comparativo.md} (tabela por cenário) e
 * {@code comparativo.gif} (o lag de cada cenário ao longo do tempo, animado, com eixos fixos).
 * <p>
 * Uso: {@code java scripts/Comparativo.java <pasta do resultado>}. Roda como arquivo-fonte, sem dependências:
 * os arquivos são lidos com expressões regulares, no formato que o script grava.
 */
public class Comparativo {

    // Mesma ordem do ExperimentTopic, que fixa a cor de cada cenário
    static final List<String> ARMS = List.of(
            "round-robin", "by-type-status", "kafka-default", "kafka-default-small-batch");
    static final String NONE = "—";
    static final Locale PT_BR = Locale.of("pt", "BR");

    public static void main(String[] args) throws IOException {
        System.setProperty("java.awt.headless", "true");
        if (args.length != 1) {
            System.err.println("uso: java scripts/Comparativo.java <pasta do resultado>");
            System.exit(1);
        }
        Path folder = Path.of(args[0]);
        try {
            Run run = Run.read(folder);
            Files.writeString(folder.resolve("comparativo.md"), Table.render(folder.getFileName().toString(), run),
                    StandardCharsets.UTF_8);
            LagChart.write(run, folder.getFileName().toString(), folder.resolve("comparativo.gif"));
            System.out.println("gerados " + folder.resolve("comparativo.md") + " e " + folder.resolve("comparativo.gif"));
        } catch (InvalidInput e) {
            System.err.println(e.getMessage());
            System.exit(1);
        }
    }

    /** Entrada ausente ou fora do formato: a mensagem nomeia o arquivo e, quando houver, a linha. */
    static class InvalidInput extends RuntimeException {
        InvalidInput(String message) {
            super(message);
        }

        static InvalidInput at(String file, int line, String expected, String content) {
            return new InvalidInput("%s, linha %d fora do formato (esperado: %s): %s"
                    .formatted(file, line, expected, content));
        }
    }

    record ProducerArm(String usedPartitions, String factor) {
    }

    record Latency(Double p50, Double p95, Double p99, Double max) {
    }

    record ArmStatus(Latency latency, long maxPartitionLagPeak) {
    }

    record LagPoint(int seconds, long totalLag) {
    }

    record Run(Map<String, ProducerArm> producer,
               boolean timeout,
               int productionEndSeconds,
               Map<String, long[]> threadMinMax,
               Map<String, List<LagPoint>> lag,
               Map<String, ArmStatus> status,
               Map<String, Integer> tailSeconds) {

        static Run read(Path folder) throws IOException {
            List<String> producerLines = lines(folder, "producer.txt");
            List<String> threadLines = lines(folder, "threads.txt");
            List<String> lagLines = lines(folder, "lag.csv");
            List<String> statusLines = lines(folder, "status.json");
            List<String> tailLines = lines(folder, "tailSeconds.txt");

            Producer producer = Producer.parse(producerLines);
            return new Run(producer.arms(), producer.timeout(), producer.productionEndSeconds(),
                    parseThreads(threadLines), parseLag(lagLines), parseStatus(statusLines), parseTail(tailLines));
        }

        private static List<String> lines(Path folder, String file) throws IOException {
            Path path = folder.resolve(file);
            if (!Files.isRegularFile(path)) {
                throw new InvalidInput("falta o arquivo " + file + " em " + folder);
            }
            return Files.readAllLines(path, StandardCharsets.UTF_8).stream().map(String::strip).toList();
        }
    }

    record Producer(Map<String, ProducerArm> arms, boolean timeout, int productionEndSeconds) {

        static final String FILE = "producer.txt";
        static final Pattern TOPIC = Pattern.compile(
                "service-orders\\.([a-z-]+): eventos=\\d+, partições usadas=(\\d+/\\d+), mín=\\d+, máx=\\d+, "
                        + "média=[\\d.,]+, fator máx/média=([\\d.,]+)(, maior atraso=.*)?");
        static final Pattern END = Pattern.compile("fim da produção em (\\d+)s");

        // As outras linhas (membros, atribuição, erro do producer) são informativas e ficam de fora
        static Producer parse(List<String> lines) {
            Map<String, ProducerArm> arms = new HashMap<>();
            boolean timeout = false;
            Integer end = null;
            for (int i = 0; i < lines.size(); i++) {
                String line = lines.get(i);
                if (line.startsWith("service-orders.")) {
                    Matcher m = TOPIC.matcher(line);
                    if (!m.matches()) {
                        throw InvalidInput.at(FILE, i + 1, "o resumo por tópico do log do producer", line);
                    }
                    arms.put(m.group(1), new ProducerArm(m.group(2), m.group(3)));
                } else if (line.startsWith("fim da produção")) {
                    Matcher m = END.matcher(line);
                    if (!m.matches()) {
                        throw InvalidInput.at(FILE, i + 1, "fim da produção em <segundos>s", line);
                    }
                    end = Integer.parseInt(m.group(1));
                } else if (line.equals("TIMEOUT")) {
                    timeout = true;
                }
            }
            if (end == null) {
                throw new InvalidInput(FILE + ": falta a linha 'fim da produção em <segundos>s', gravada pelo run-scenario.sh");
            }
            return new Producer(arms, timeout, end);
        }
    }

    // "porta thread total": a thread é "<cenário>-<índice>"
    static Map<String, long[]> parseThreads(List<String> lines) {
        Pattern pattern = Pattern.compile("\\d+ ([a-z-]+)-\\d+ (\\d+)");
        Map<String, long[]> minMax = new HashMap<>();
        for (int i = 0; i < lines.size(); i++) {
            Matcher m = pattern.matcher(lines.get(i));
            if (!m.matches()) {
                throw InvalidInput.at("threads.txt", i + 1, "porta thread total", lines.get(i));
            }
            long total = Long.parseLong(m.group(2));
            minMax.merge(m.group(1), new long[]{total, total},
                    (a, b) -> new long[]{Math.min(a[0], b[0]), Math.max(a[1], b[1])});
        }
        return minMax;
    }

    static Map<String, List<LagPoint>> parseLag(List<String> lines) {
        String file = "lag.csv";
        String header = "segundos,braco,totalLag,maxPartitionLag";
        if (lines.isEmpty() || !lines.getFirst().equals(header)) {
            throw InvalidInput.at(file, 1, header, lines.isEmpty() ? "" : lines.getFirst());
        }
        Pattern pattern = Pattern.compile("(\\d+),([a-z-]+),(\\d+),(\\d+)");
        Map<String, List<LagPoint>> lag = new HashMap<>();
        for (int i = 1; i < lines.size(); i++) {
            Matcher m = pattern.matcher(lines.get(i));
            if (!m.matches()) {
                throw InvalidInput.at(file, i + 1, "segundos,braço,totalLag,maxPartitionLag", lines.get(i));
            }
            lag.computeIfAbsent(m.group(2), arm -> new ArrayList<>())
                    .add(new LagPoint(Integer.parseInt(m.group(1)), Long.parseLong(m.group(3))));
        }
        return lag;
    }

    // A resposta do /experiment/status: um array de objetos sem aninhamento, um por cenário
    static Map<String, ArmStatus> parseStatus(List<String> lines) {
        String file = "status.json";
        Pattern object = Pattern.compile("\\{[^{}]*}");
        Pattern group = Pattern.compile("\"group\":\"([^\"]*)\"");
        Map<String, ArmStatus> status = new HashMap<>();
        for (int i = 0; i < lines.size(); i++) {
            Matcher objects = object.matcher(lines.get(i));
            while (objects.find()) {
                String json = objects.group();
                int line = i + 1;
                Matcher g = group.matcher(json);
                if (!g.find()) {
                    throw InvalidInput.at(file, line, "objeto com \"group\"", json);
                }
                Latency latency = new Latency(latencyField(json, "latencyP50Ms", line), latencyField(json, "latencyP95Ms", line),
                        latencyField(json, "latencyP99Ms", line), latencyField(json, "latencyMaxMs", line));
                Matcher peak = Pattern.compile("\"maxPartitionLagPeak\":(\\d+)").matcher(json);
                if (!peak.find()) {
                    throw InvalidInput.at(file, line, "\"maxPartitionLagPeak\" com um número", json);
                }
                status.put(g.group(1), new ArmStatus(latency, Long.parseLong(peak.group(1))));
            }
        }
        if (status.isEmpty()) {
            throw new InvalidInput(file + " sem nenhum braço: o consumer respondeu ao /experiment/status?");
        }
        return status;
    }

    private static Double latencyField(String json, String field, int line) {
        Matcher m = Pattern.compile("\"" + field + "\":(null|-?\\d+(?:\\.\\d+)?(?:E-?\\d+)?)[,}]").matcher(json);
        if (!m.find()) {
            throw InvalidInput.at("status.json", line, "\"" + field + "\" com um número ou null", json);
        }
        return m.group(1).equals("null") ? null : Double.valueOf(m.group(1));
    }

    static Map<String, Integer> parseTail(List<String> lines) {
        Pattern pattern = Pattern.compile("([a-z-]+) (\\d+)");
        Map<String, Integer> tail = new HashMap<>();
        for (int i = 0; i < lines.size(); i++) {
            Matcher m = pattern.matcher(lines.get(i));
            if (!m.matches()) {
                throw InvalidInput.at("tailSeconds.txt", i + 1, "braço segundos", lines.get(i));
            }
            tail.put(m.group(1), Integer.parseInt(m.group(2)));
        }
        return tail;
    }

    static class Table {

        static String render(String title, Run run) {
            Map<String, java.util.function.Function<String, String>> rows = new LinkedHashMap<>();
            rows.put("Partições usadas", arm -> producer(run, arm, ProducerArm::usedPartitions));
            rows.put("Fator máx/média", arm -> producer(run, arm, ProducerArm::factor));
            rows.put("Eventos por thread (mín–máx)", arm -> {
                long[] minMax = run.threadMinMax().get(arm);
                return minMax == null ? NONE : integer(minMax[0]) + "–" + integer(minMax[1]);
            });
            rows.put("Maior fila numa partição", arm -> status(run, arm, s -> integer(s.maxPartitionLagPeak())));
            rows.put("Latência P50", arm -> status(run, arm, s -> latency(s.latency().p50())));
            rows.put("Latência P95", arm -> status(run, arm, s -> latency(s.latency().p95())));
            rows.put("Latência P99", arm -> status(run, arm, s -> latency(s.latency().p99())));
            rows.put("Latência máxima", arm -> status(run, arm, s -> latency(s.latency().max())));
            rows.put("Tempo para zerar o lag depois da produção", arm -> {
                Integer seconds = run.tailSeconds().get(arm);
                if (seconds != null) {
                    return integer(seconds) + " s";
                }
                // Só o cenário que rodou e não zerou estourou o limite; o que não existia na rodada fica sem dado
                boolean ran = run.status().containsKey(arm) || run.lag().containsKey(arm);
                return run.timeout() && ran ? "> limite" : NONE;
            });

            StringBuilder md = new StringBuilder("# Comparativo: ").append(title).append("\n\n");
            md.append("| | ").append(String.join(" | ", ARMS)).append(" |\n");
            md.append("|---").append("|---".repeat(ARMS.size())).append("|\n");
            rows.forEach((name, cell) -> {
                md.append("| ").append(name);
                ARMS.forEach(arm -> md.append(" | ").append(cell.apply(arm)));
                md.append(" |\n");
            });
            md.append("\nLatência: do timestamp do registro no Kafka ao fim do processamento, em todas as mensagens ")
                    .append("desde o start do braço. Maior fila: o maior lag que uma única partição teve na rodada.\n");
            md.append("\n![Lag total por braço ao longo da rodada](comparativo.gif)\n");
            return md.toString();
        }

        private static String producer(Run run, String arm, java.util.function.Function<ProducerArm, String> field) {
            ProducerArm producerArm = run.producer().get(arm);
            return producerArm == null ? NONE : field.apply(producerArm);
        }

        private static String status(Run run, String arm, java.util.function.Function<ArmStatus, String> field) {
            ArmStatus armStatus = run.status().get(arm);
            return armStatus == null ? NONE : field.apply(armStatus);
        }

        // Abaixo de 1 s em ms; acima, em segundos com uma casa: as latências vão de centenas de ms a minutos
        static String latency(Double ms) {
            if (ms == null) {
                return NONE;
            }
            // Compara depois de arredondar: 999,7 ms viraria "1.000 ms" em vez de "1,0 s"
            long rounded = Math.round(ms);
            if (rounded < 1000) {
                return integer(rounded) + " ms";
            }
            return String.format(PT_BR, "%,.1f s", ms / 1000);
        }

        static String integer(long value) {
            return NumberFormat.getIntegerInstance(PT_BR).format(value);
        }
    }

    /** O lag total de cada cenário ao longo da rodada, num GIF animado em que só as linhas crescem. */
    static class LagChart {

        static final int WIDTH = 960;
        static final int HEIGHT = 540;
        static final int LEFT = 84;
        // Espaço para o rótulo direto mais longo (kafka-default-small-batch) à direita da ponta da linha
        static final int RIGHT = 220;
        static final int TOP = 112;
        static final int BOTTOM = 64;
        static final int MAX_FRAMES = 120;
        static final int FRAME_DELAY_CS = 10;
        static final int LAST_FRAME_DELAY_CS = 400;

        // Paleta categórica da skill de visualização (tema claro), em ordem fixa: azul, laranja, água, amarelo.
        // O amarelo tem contraste abaixo de 3:1 no branco: por isso a legenda e os rótulos diretos ficam na cor do
        // texto, e a cor da série aparece só na linha e na marquinha ao lado do nome
        static final Map<String, Color> SERIES = Map.of(
                "round-robin", new Color(0x257de0),
                "by-type-status", new Color(0xf47230),
                "kafka-default", new Color(0x00b894),
                "kafka-default-small-batch", new Color(0xf2a600));
        static final Color SURFACE = Color.WHITE;
        static final Color TEXT_PRIMARY = new Color(0x191919);
        static final Color TEXT_SECONDARY = new Color(0x666666);
        static final Color GRID = new Color(0xe6e6e6);
        static final Color AXIS = new Color(0xbdbdbd);

        static void write(Run run, String title, Path gif) throws IOException {
            TreeSet<Integer> times = new TreeSet<>();
            long maxLag = 0;
            for (String arm : ARMS) {
                for (LagPoint p : run.lag().getOrDefault(arm, List.of())) {
                    times.add(p.seconds());
                    maxLag = Math.max(maxLag, p.totalLag());
                }
            }
            if (times.isEmpty()) {
                throw new InvalidInput("lag.csv sem nenhuma amostra dos braços " + ARMS);
            }
            List<Integer> instants = new ArrayList<>(times);
            // Pelo menos 1 s: uma rodada só com a amostra de t=0 deixaria o eixo X sem largura
            int maxSeconds = Math.max(1, Math.max(instants.getLast(), run.productionEndSeconds()));
            Axes axes = new Axes(maxSeconds, niceStep(Math.max(maxLag, 1), 5));

            int frames = Math.min(instants.size(), MAX_FRAMES);
            ImageWriter writer = ImageIO.getImageWritersByFormatName("gif").next();
            Files.deleteIfExists(gif);
            try (ImageOutputStream out = ImageIO.createImageOutputStream(gif.toFile())) {
                writer.setOutput(out);
                writer.prepareWriteSequence(null);
                for (int f = 0; f < frames; f++) {
                    int cutoff = instants.get((int) Math.ceil((f + 1.0) * instants.size() / frames) - 1);
                    BufferedImage image = frame(run, title, axes, cutoff);
                    boolean last = f == frames - 1;
                    writer.writeToSequence(new IIOImage(image, null,
                            metadata(writer, image, last ? LAST_FRAME_DELAY_CS : FRAME_DELAY_CS, f == 0)), null);
                }
                writer.endWriteSequence();
            } finally {
                writer.dispose();
            }
        }

        record Axes(int maxSeconds, long[] yTicks) {
            // Com 0, x() divide por zero e todas as coordenadas viram NaN: o gráfico sairia vazio, sem erro
            Axes {
                if (maxSeconds <= 0) {
                    throw new IllegalArgumentException("eixo X sem largura: maxSeconds=" + maxSeconds);
                }
            }

            long maxLag() {
                return yTicks[yTicks.length - 1];
            }

            double x(int seconds) {
                return LEFT + (double) seconds / maxSeconds * (WIDTH - LEFT - RIGHT);
            }

            double y(long lag) {
                return HEIGHT - BOTTOM - (double) lag / maxLag() * (HEIGHT - TOP - BOTTOM);
            }
        }

        // Ticks de 0 até o primeiro múltiplo de 1, 2 ou 5 × 10^k que cobre o máximo, em cerca de 5 passos
        static long[] niceStep(long max, int steps) {
            double raw = (double) max / steps;
            double magnitude = Math.pow(10, Math.floor(Math.log10(raw)));
            long step = Math.max(1, (long) (magnitude * (raw / magnitude <= 1 ? 1 : raw / magnitude <= 2 ? 2 : raw / magnitude <= 5 ? 5 : 10)));
            int count = (int) Math.ceil((double) max / step);
            long[] ticks = new long[count + 1];
            for (int i = 0; i <= count; i++) {
                ticks[i] = i * step;
            }
            return ticks;
        }

        static BufferedImage frame(Run run, String title, Axes axes, int cutoff) {
            BufferedImage image = new BufferedImage(WIDTH, HEIGHT, BufferedImage.TYPE_INT_RGB);
            Graphics2D g = image.createGraphics();
            g.setRenderingHint(RenderingHints.KEY_ANTIALIASING, RenderingHints.VALUE_ANTIALIAS_ON);
            g.setRenderingHint(RenderingHints.KEY_TEXT_ANTIALIASING, RenderingHints.VALUE_TEXT_ANTIALIAS_ON);
            g.setColor(SURFACE);
            g.fillRect(0, 0, WIDTH, HEIGHT);

            header(g, run, title, cutoff);
            grid(g, axes);
            productionEnd(g, axes, run.productionEndSeconds());
            series(g, run, axes, cutoff);
            g.dispose();
            return image;
        }

        static void header(Graphics2D g, Run run, String title, int cutoff) {
            g.setColor(TEXT_PRIMARY);
            g.setFont(new Font(Font.SANS_SERIF, Font.BOLD, 20));
            g.drawString("Lag total por braço", LEFT, 34);
            g.setColor(TEXT_SECONDARY);
            g.setFont(new Font(Font.SANS_SERIF, Font.PLAIN, 13));
            g.drawString(title + " · mensagens aguardando processamento em cada group, a cada 5 s", LEFT, 56);
            String clock = "t = " + clock(cutoff);
            g.setFont(new Font(Font.SANS_SERIF, Font.BOLD, 14));
            g.setColor(TEXT_PRIMARY);
            g.drawString(clock, WIDTH - RIGHT + 20, 34);

            // Legenda numa linha, na ordem fixa dos cenários, só com os que têm amostra: numa rodada antiga, de três
            // cenários, o kafka-default-small-batch não aparece, como em series()
            g.setFont(new Font(Font.SANS_SERIF, Font.PLAIN, 13));
            int x = LEFT;
            for (String arm : ARMS) {
                if (run.lag().getOrDefault(arm, List.of()).isEmpty()) {
                    continue;
                }
                g.setColor(SERIES.get(arm));
                g.fillRoundRect(x, 79, 18, 4, 4, 4);
                g.setColor(TEXT_PRIMARY);
                g.drawString(arm, x + 24, 86);
                x += 24 + g.getFontMetrics().stringWidth(arm) + 28;
            }
        }

        static void grid(Graphics2D g, Axes axes) {
            g.setFont(new Font(Font.SANS_SERIF, Font.PLAIN, 12));
            g.setStroke(new BasicStroke(1));
            for (long tick : axes.yTicks()) {
                int y = (int) Math.round(axes.y(tick));
                g.setColor(tick == 0 ? AXIS : GRID);
                g.drawLine(LEFT, y, WIDTH - RIGHT, y);
                g.setColor(TEXT_SECONDARY);
                String label = Table.integer(tick);
                g.drawString(label, LEFT - 10 - g.getFontMetrics().stringWidth(label), y + 4);
            }
            int step = timeStep(axes.maxSeconds());
            for (int s = 0; s <= axes.maxSeconds(); s += step) {
                int x = (int) Math.round(axes.x(s));
                String label = clock(s);
                g.setColor(TEXT_SECONDARY);
                g.drawString(label, x - g.getFontMetrics().stringWidth(label) / 2, HEIGHT - BOTTOM + 20);
            }
            String xTitle = "tempo desde o início da produção (min:s)";
            g.drawString(xTitle, LEFT + (WIDTH - LEFT - RIGHT - g.getFontMetrics().stringWidth(xTitle)) / 2, HEIGHT - 18);
            Graphics2D rotated = (Graphics2D) g.create();
            rotated.rotate(-Math.PI / 2);
            String yTitle = "lag total (mensagens)";
            rotated.drawString(yTitle, -(TOP + (HEIGHT - TOP - BOTTOM + rotated.getFontMetrics().stringWidth(yTitle)) / 2), 20);
            rotated.dispose();
        }

        static int timeStep(int maxSeconds) {
            for (int step : new int[]{5, 10, 15, 30, 60, 120, 300, 600, 900, 1800, 3600}) {
                if (maxSeconds / step <= 10) {
                    return step;
                }
            }
            return 7200;
        }

        static void productionEnd(Graphics2D g, Axes axes, int seconds) {
            int x = (int) Math.round(axes.x(seconds));
            g.setColor(TEXT_SECONDARY);
            g.setStroke(new BasicStroke(1));
            g.drawLine(x, TOP - 6, x, HEIGHT - BOTTOM);
            g.setFont(new Font(Font.SANS_SERIF, Font.PLAIN, 12));
            g.drawString("fim da produção", x + 5, TOP + 6);
        }

        static void series(Graphics2D g, Run run, Axes axes, int cutoff) {
            record Label(String arm, double x, double y) {
            }
            List<Label> labels = new ArrayList<>();
            g.setStroke(new BasicStroke(2, BasicStroke.CAP_ROUND, BasicStroke.JOIN_ROUND));
            for (String arm : ARMS) {
                List<LagPoint> points = run.lag().getOrDefault(arm, List.of()).stream()
                        .filter(p -> p.seconds() <= cutoff).sorted(Comparator.comparingInt(LagPoint::seconds)).toList();
                if (points.isEmpty()) {
                    continue;
                }
                Path2D line = new Path2D.Double();
                line.moveTo(axes.x(points.getFirst().seconds()), axes.y(points.getFirst().totalLag()));
                points.stream().skip(1).forEach(p -> line.lineTo(axes.x(p.seconds()), axes.y(p.totalLag())));
                g.setColor(SERIES.get(arm));
                g.draw(line);
                LagPoint last = points.getLast();
                labels.add(new Label(arm, axes.x(last.seconds()), axes.y(last.totalLag())));
            }

            // Rótulos diretos na ponta de cada linha. Quando se sobrepõem, são afastados na vertical, e a pilha
            // sobe a partir da base do gráfico, para não invadir os números do eixo X
            labels.sort(Comparator.comparingDouble(Label::y));
            double gap = 17;
            double[] ys = new double[labels.size()];
            for (int i = 0; i < labels.size(); i++) {
                ys[i] = i == 0 ? labels.get(i).y() : Math.max(labels.get(i).y(), ys[i - 1] + gap);
            }
            for (int i = labels.size() - 1; i >= 0; i--) {
                double limit = i == labels.size() - 1 ? HEIGHT - BOTTOM - 6 : ys[i + 1] - gap;
                ys[i] = Math.min(ys[i], limit);
            }
            g.setFont(new Font(Font.SANS_SERIF, Font.PLAIN, 13));
            for (Label label : labels) {
                g.setColor(SURFACE);
                g.fill(new java.awt.geom.Ellipse2D.Double(label.x() - 6, label.y() - 6, 12, 12));
                g.setColor(SERIES.get(label.arm()));
                g.fill(new java.awt.geom.Ellipse2D.Double(label.x() - 4.5, label.y() - 4.5, 9, 9));
            }
            // O texto fica na cor do texto; a marquinha ao lado identifica o cenário quando as pontas coincidem
            for (int i = 0; i < labels.size(); i++) {
                Label label = labels.get(i);
                int x = (int) label.x() + 10;
                int baseline = (int) Math.round(ys[i]) + 5;
                g.setColor(SERIES.get(label.arm()));
                g.fillRoundRect(x, baseline - 6, 10, 4, 4, 4);
                g.setColor(TEXT_PRIMARY);
                g.drawString(label.arm(), x + 14, baseline);
            }
        }

        static String clock(int seconds) {
            return "%d:%02d".formatted(seconds / 60, seconds % 60);
        }

        static IIOMetadata metadata(ImageWriter writer, BufferedImage image, int delayCs, boolean first) throws IOException {
            IIOMetadata metadata = writer.getDefaultImageMetadata(ImageTypeSpecifier.createFromRenderedImage(image), null);
            String format = metadata.getNativeMetadataFormatName();
            IIOMetadataNode root = new IIOMetadataNode(format);
            IIOMetadataNode control = new IIOMetadataNode("GraphicControlExtension");
            control.setAttribute("disposalMethod", "none");
            control.setAttribute("userInputFlag", "FALSE");
            control.setAttribute("transparentColorFlag", "FALSE");
            control.setAttribute("delayTime", Integer.toString(delayCs));
            control.setAttribute("transparentColorIndex", "0");
            root.appendChild(control);
            if (first) {
                // NETSCAPE2.0 com 0 repetições: o GIF fica em loop
                IIOMetadataNode extensions = new IIOMetadataNode("ApplicationExtensions");
                IIOMetadataNode loop = new IIOMetadataNode("ApplicationExtension");
                loop.setAttribute("applicationID", "NETSCAPE");
                loop.setAttribute("authenticationCode", "2.0");
                loop.setUserObject(new byte[]{1, 0, 0});
                extensions.appendChild(loop);
                root.appendChild(extensions);
            }
            metadata.mergeTree(format, root);
            return metadata;
        }
    }
}
