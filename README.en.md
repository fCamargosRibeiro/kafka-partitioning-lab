# kafka-partitioning-lab

[Versão em português](README.md)

A Kafka experiment: **with slow processing and a continuous flow, how much does the partitioning strategy weigh on latency?**

The hypothesis came from a real case in a Pix (Brazilian instant payments) system. Each message took about 500 ms to process, and the flow was high. When several messages in a row land on the same partition, they queue up, and the last one waits much longer than the average. Switching to round-robin spreads the messages, removes the queue and brings tail latency down.

The domain is a service-order service. Each event has an id, a type (5 values) and a status (6 values). Four identical topics, each with 100 partitions and its own consumer group, receive **the same events, at the same instant**. Only the way the partition is chosen changes:

| Scenario | How the producer sends | What it shows |
|---|---|---|
| `round-robin` | no key, with the `RoundRobinPartitioner` | one message per partition, in rotation: the shortest possible queue |
| `kafka-default` | no key and no partitioner configured (uniform sticky, KIP-794) | what happens when nobody thinks about partitioning: the sticky partitioner stays on one partition until a batch closes, and messages arrive in bursts on the same partition |
| `by-type-status` | key `type:status` (key hash) | 30 keys occupy at most 29 of the 100 partitions (two keys collide), and the other 71 never get a message |
| `kafka-default-small-batch` | like `kafka-default`, with `batch.size=1024` (the default is 16 KB) | the same sticky partitioner with smaller batches: it switches partition every ~7 events of ~150 bytes instead of every ~100, and the bursts shrink |

The load is continuous: the producer publishes at a fixed rate (`RATE`, default 100 events/s per topic) for a fixed time (`DURATION`, default 10 min), with the consumer already running. For each message, the consumer measures the time between the Kafka record timestamp and the end of processing.

Two conditions make the effect show up:

- **One thread per partition.** Each scenario runs with `CONCURRENCY=100`, as in the Pix system, which had many pods. With 10 threads for 100 partitions, each thread merges the queues of 10 partitions and the effect disappears into the average.
- **Load below capacity.** At 500 ms per message, each thread processes 2 messages/s, and a scenario with 100 threads processes up to 200/s. A rate of 100/s uses 50% of the capacity. At this load, only the distribution explains a long queue. `by-type-status`, with 29 partitions, processes at most 58/s, and its lag grows during the whole run.

The experiment started inside the [order-service](https://github.com/fCamargosRibeiro/order-service) project (PR #1), comparing a scenario with a high-cardinality key (`balanced`) and `by-type-status` in a drain with preloaded topics. That battery is in [Previous battery](#previous-battery-drain-with-preload-balanced-x-by-type-status), with the results kept in `docs/results/`.

## Result: continuous production

One 10-minute run at 100 events/s per topic (60 thousand events in each), 100 threads per scenario, 500 ms per message, uniform distribution and the classic protocol. The files are in [`docs/results/continuo-quatro-bracos/100-uniform/`](docs/results/continuo-quatro-bracos/100-uniform/).

| | round-robin | by-type-status | kafka-default | kafka-default-small-batch |
|---|---|---|---|---|
| Partitions used | 100/100 | 29/100 | 100/100 | 100/100 |
| Max/mean factor | 1.00 | 6.79 | 2.10 | 1.18 |
| Events per thread (min–max) | 600–600 | 0–4,073 | 148–1,262 | 490–705 |
| Longest queue on one partition | 1 | 2,972 | 444 | 65 |
| P50 latency | 507 ms | 210.9 s | 30.0 s | 2.3 s |
| P95 latency | 509 ms | 419.8 s | 97.8 s | 6.6 s |
| P99 latency | 509 ms | 1,228.8 s | 128.0 s | 9.7 s |
| Max latency | 678 ms | 1,438.5 s | 179.8 s | 22.4 s |
| Time to clear the lag after production | 1 s | 1,439 s | 133 s | 9 s |

![Total lag per scenario over the run](docs/results/continuo-quatro-bracos/100-uniform/comparativo.gif)

The chart labels are in Portuguese: "Lag total por braço" is total lag per scenario, "fim da produção" marks the end of production, and the x axis is the time since production started.

**The hypothesis held.** With the same events, the same rate and the same consumer:

- **`round-robin`: no queue.** Each partition received exactly 600 events, and the longest queue on one partition was 1 message. Latency is the processing cost itself: P99 of 509 ms for a 500 ms cost. The lag cleared 1 s after production ended.
- **`kafka-default`: bursty queues, even using all 100 partitions.** The sticky partitioner sends a whole batch (16 KB, ~100 events) to the same partition. The fullest partition received 1,262 events in 600 s, more than the 1,200 a thread processes in that time. In the bursts, one partition reached 444 queued messages, and the scenario's lag stayed around 5 thousand during the run. P50 is already 30 s, and P99 128 s, **about 250 times round-robin's**.
- **`kafka-default-small-batch`: the same sticky partitioner, with smaller bursts.** With `batch.size=1024`, a batch closes at ~7 events and the sticky partitioner switches partition 14 times sooner. The distribution got close to uniform: 490 to 705 events per partition, factor 1.18. The longest queue fell from 444 to 65 messages, the scenario's lag stayed around 400, and P99 fell from 128 s to 9.7 s. That is still 19 times round-robin's: even small bursts build a queue on a partition served by a single thread.
- **`by-type-status`: the parallelism ceiling turns into backlog.** With 29 partitions in use, the scenario processes at most 58 of 100 events/s, and the lag grew for the whole run, up to ~27 thousand messages. The partition with two keys received 4,073 events, or 2,036 s of work for a single thread. Once the other partitions empty, only that one holds the lag, which is the long tail of the chart after 17 min. The lag took 24 min to clear after production ended.

The max/mean factor explains the order of the four scenarios: 1.00 for round-robin, 1.18 for kafka-default-small-batch, 2.10 for kafka-default and 6.79 for by-type-status. With one thread per partition, tail latency is set by the fullest partition, not by the average.

In this experiment, the smaller batch costs no extra requests to the broker. With `linger.ms=5` and one event every 10 ms per topic, each batch already leaves with a single event, and `batch.size` only changes when the sticky partitioner switches partition. In a higher flow, where batches fill up before `linger.ms`, a smaller `batch.size` sends more requests, and that trade-off needs to be measured. The sticky distribution also depends on the rate: in a short run at 20 events/s, `kafka-default` used only 9 of the 100 partitions (factor 12.67), because each batch takes longer to close. The numbers come from one run on a single machine and are meant for comparing scenarios, not as an absolute benchmark.

### Three-scenario run

The first continuous run, before `kafka-default-small-batch`, had the same parameters and the first three scenarios, and the four-scenario run repeated its numbers. The files are in [`docs/results/round-robin-continuo/100-uniform/`](docs/results/round-robin-continuo/100-uniform/).

## Result: drain with preload

The same question in a different setting: instead of a queue that builds up over time, a ready-made backlog. The producer publishes 100 thousand events to each topic with the consumer stopped (2,000 events/s for 50 s), and start measures how long each scenario takes to clear the lag. Each message costs 5 ms. These are the configurations of the [previous battery](#previous-battery-drain-with-preload-balanced-x-by-type-status), now with the four scenarios: 15 runs, one per configuration, on a single machine. The files are in `docs/results/drain-quatro-bracos-classic/`, `drain-quatro-bracos-kip848-heartbeat-1s/` and `drain-quatro-bracos-kip848-heartbeat-5s/`.

In a drain, each scenario's floor is the busiest thread × 5 ms: a thread processes at most 200 messages/s. Settle goes from start to the last change of partition assignment (`assignmentSettledSeconds`).

**1. Classic protocol** (`CooperativeStickyAssignor`). Drain in seconds, with the settle time in parentheses:

| Threads | Distribution | round-robin | by-type-status | kafka-default | kafka-default-small-batch |
|---|---|---|---|---|---|
| 10 | uniform | 53.6 (0.3) | 88.7 (0.3) | 62.9 (6.6) | 55.0 (0.3) |
| 10 | skewed | 53.2 (0.4) | 100.6 (0.3) | 60.9 (0.3) | 54.6 (0.3) |
| 50 | uniform | 12.4 (1.2) | 37.8 (1.6) | 24.3 (7.7) | 13.5 (1.2) |
| 50 | skewed | 12.2 (1.1) | 76.5 (7.7) | 19.2 (1.2) | 13.6 (1.3) |

Messages on the busiest thread, with idle threads in parentheses:

| Threads | Distribution | round-robin | by-type-status | kafka-default | kafka-default-small-batch |
|---|---|---|---|---|---|
| 10 | uniform | 10,000 (0) | 16,812 (0) | 11,370 (0) | 10,415 (0) |
| 10 | skewed | 10,000 (0) | 19,038 (0) | 11,486 (0) | 10,314 (0) |
| 50 | uniform | 2,000 (0) | 6,766 (25) | 3,059 (0) | 2,294 (0) |
| 50 | skewed | 2,000 (0) | 12,998 (24) | 3,309 (0) | 2,278 (0) |

- **`round-robin`: exactly the floor.** Each partition has 1,000 messages, and each thread gets exactly 100/N partitions: 10,000 messages with 10 threads (50 s floor) and 2,000 with 50 (10 s floor). The drain is 6 to 24% above the floor. These are the same numbers as `balanced` in the previous battery (53.7 / 53.3 / 12.3 / 12.3 s): in a drain, spreading without a key or with a high-cardinality key amounts to the same thing.
- **`kafka-default-small-batch`: almost the floor.** In the preload, the max/mean factor stayed between 1.17 and 1.30. The busiest thread got 3 to 15% more than in round-robin, and the drain was just over 1 s above it.
- **`kafka-default`: the bursts weigh more with more threads.** At 2,000 events/s, the sticky partitioner used all 100 partitions, but with a factor between 1.71 and 2.28. With 10 threads, each thread adds up 10 partitions and the differences even out: drain 14 to 17% above round-robin. With 50 threads, each thread has 2 partitions, the fullest one weighs in, and the drain was 1.6 to 2.0 times round-robin's.
- **`by-type-status`: the parallelism ceiling.** With 29 occupied partitions, half of the 50 threads get nothing, and the drain never goes below the fullest partition: 6,731 messages (~34 s) with the uniform distribution and 12,133 (~61 s) with the skewed one, with any number of threads.

**2. KIP-848 protocol** (`GROUP_PROTOCOL=consumer`, the broker's `uniform` assignor), with the broker's default heartbeat (5 s) and with 1 s. Drain in seconds, heartbeat 5 s → 1 s:

| Threads | Distribution | round-robin | by-type-status | kafka-default | kafka-default-small-batch |
|---|---|---|---|---|---|
| 10 | uniform | 68.5 → 57.8 | 121.5 → 75.5 | 76.0 → 64.0 | 70.6 → 59.1 |
| 10 | skewed | 63.6 → 57.4 | 136.5 → 145.5 | 74.7 → 65.5 | 70.9 → 58.5 |
| 50 | uniform | 27.1 → 16.8 | 53.4 → 60.0 | 27.5 → 21.3 | 29.8 → 17.0 |
| 50 | skewed | 28.3 → 16.8 | 139.2 → 90.7 | 35.4 → 22.2 | 31.1 → 19.4 |

Settle in seconds, heartbeat 5 s → 1 s:

| Threads | Distribution | round-robin | by-type-status | kafka-default | kafka-default-small-batch |
|---|---|---|---|---|---|
| 10 | uniform | 10.8 → 4.0 | 10.7 → 3.9 | 11.0 → 4.9 | 10.5 → 3.3 |
| 10 | skewed | 5.6 → 3.5 | 10.6 → 5.1 | 10.4 → 3.4 | 10.5 → 3.3 |
| 50 | uniform | 12.8 → 6.4 | 13.8 → 7.3 | 9.6 → 6.5 | 16.2 → 4.9 |
| 50 | skewed | 15.5 → 4.8 | 17.6 → 6.6 | 13.1 → 6.7 | 15.3 → 8.7 |

Messages on the busiest `by-type-status` thread, heartbeat 5 s / 1 s: 20,022 / 13,382 (10 threads, uniform), 22,778 / 26,906 (10, skewed), 6,731 / 10,101 (50, uniform) and 23,853 / 16,017 (50, skewed). In the other three scenarios, the busiest thread stayed close to classic.

The pattern of the previous battery repeats with the four scenarios. The assignment advances with each heartbeat: with 5 s, the groups took ~6–18 s to settle; with 1 s, ~3–9 s. That time goes straight into the drain of the well-distributed scenarios: with 50 threads, round-robin dropped from ~28 s to 16.8 s and stays above classic's ~12 s, which settles in ~1 s. In `by-type-status`, the outcome depends on the luck of the broker's assignor, which does not know the partitions' load: with a 1 s heartbeat and 10 threads skewed, it put 26,906 messages on one thread, and the drain took 145.5 s, worse than with 5 s.

**3. Rebalance in the middle of the drain.** 10 threads, uniform distribution, and a second instance (10 more threads on each scenario) started at t+25 s:

| Protocol | Scenario | Without the 2nd instance (s) | With the 2nd instance (s) | Messages 8080 / 8081 |
|---|---|---|---|---|
| classic | `round-robin` | 53.6 | 54.2 | 50,000 / 50,000 |
| classic | `by-type-status` | 88.7 | 71.9 | 57,699 / 42,301 |
| classic | `kafka-default` | 62.9 | 60.9 | 53,135 / 46,865 |
| classic | `kafka-default-small-batch` | 55.0 | 55.1 | 49,977 / 50,023 |
| KIP-848, heartbeat 5 s | `round-robin` | 68.5 | 60.1 | 56,000 / 44,000 |
| KIP-848, heartbeat 5 s | `by-type-status` | 121.5 | 86.9 | 65,743 / 34,257 |
| KIP-848, heartbeat 5 s | `kafka-default` | 76.0 | 66.5 | 54,726 / 45,274 |
| KIP-848, heartbeat 5 s | `kafka-default-small-batch` | 70.6 | 61.1 | 55,780 / 44,220 |
| KIP-848, heartbeat 1 s | `round-robin` | 57.8 | 55.2 | 64,000 / 36,000 |
| KIP-848, heartbeat 1 s | `by-type-status` | 75.5 | 96.0 | 71,790 / 28,210 |
| KIP-848, heartbeat 1 s | `kafka-default` | 64.0 | 56.2 | 65,746 / 34,254 |
| KIP-848, heartbeat 1 s | `kafka-default-small-batch` | 59.1 | 54.9 | 65,629 / 34,371 |

In classic, `round-robin` and `kafka-default-small-batch` **gained nothing**, like `balanced` in the previous battery, and `kafka-default` gained only 2 s. In `round-robin`, the new instance did exactly half of the messages, and the drain stayed the same (53.6 s → 54.2 s). `CooperativeStickyAssignor` leaves each old consumer with half of the partitions it had, and the ones it keeps were already drained: the whole backlog goes to the new instance, and total capacity does not change. `by-type-status` gained because the hot partitions spread over 20 threads (the busiest fell from 16,812 to 10,151 messages). In KIP-848, the new instance took 28 to 45% of the messages, and almost every scenario gained a few seconds. The exception was `by-type-status` with a 1 s heartbeat, which got worse: the assignor put 17,117 messages on one thread.

Caveats: each configuration ran once, and between identical runs the drain varied up to ~10% in the previous battery. Classic settling sometimes takes 6 to 8 s in one of the groups, with no preference for a scenario (here, `kafka-default` with 10 and 50 threads uniform and `by-type-status` with 50 threads skewed). The sticky distribution depends on the rate: the preload ran at 2,000 events/s, not at the continuous run's 100 events/s.

## When round-robin does not fit

Round-robin won here because the events are independent: any thread can process any event, in any order. When order matters, it does not fit.

- **Kafka only guarantees order within a partition.** Two messages on the same partition are read in the order they were written. Across partitions there is no order at all.
- **Without a key, the events of one entity are scattered.** In `round-robin`, `kafka-default` and `kafka-default-small-batch`, the events of one service order (`OPEN`, then `PROCESSING`, then `DONE`) land on different partitions and are processed by different threads at the same time. `DONE` can finish before `OPEN`. Smaller batches do not change that: they only shorten the bursts.
- **When per-entity order matters, the key is the entity id.** With a high-cardinality key, all events of one order go to the same partition, in order, and the thousands of different orders spread over the 100 partitions. This is the `balanced` scenario of the [previous battery](#previous-battery-drain-with-preload-balanced-x-by-type-status), which used 100 of 100 partitions and scaled with the threads. A partition's queue then becomes the sum of the orders that land on it, not a burst from the producer.
- **A low-cardinality key, such as `type:status`, does not solve it.** It gives order per category, which is rarely what you want: the same order changes key when it changes status. And it caps parallelism at the number of keys, as `by-type-status` shows.

In short: round-robin for independent events, where only latency matters; a key with the entity id when per-entity order is a requirement.

## Stack

- Java 25, Spring Boot 4.1, Spring Kafka 4.1
- Gradle 9 with Kotlin DSL and a convention plugin in `buildSrc` (toolchain, repositories and test suites)
- Apache Kafka 4.1 in KRaft mode (1 broker), classic or KIP-848 consumer group protocol
- Micrometer (timer with histogram), HdrHistogram (status percentiles), Prometheus and Grafana, with a provisioned dashboard
- JUnit 6, Mockito, AssertJ, Testcontainers (Kafka)

## Structure

```text
kafka-partitioning-lab/
├── buildSrc/         # Gradle convention plugin: toolchain, repositories and test suites
├── event-contract/   # contract (package serviceorder.api): ServiceOrderEvent, topics and each scenario's strategy
│                     #   src/test-commons: ServiceOrderEventProvider, shared by the other modules' tests
├── load-producer/    # CLI (load component): recreates the topics and publishes the continuous load to all of them, by rate and duration
├── consumer/         # serviceorder components (one @KafkaListener per scenario, started stopped; processors, metrics, latency)
│                     #   and experiment (POST /experiment/start, status, lag monitor); one uses the other only through api/
├── observability/    # Prometheus and Grafana
├── scripts/          # run-scenario.sh (one end-to-end run), Comparativo.java (table and GIF) and their tests
├── specs/            # specs and tasks for each change (Spec-Driven Development, see AGENTS.md)
├── docs/             # results of each run, consolidated CSV, log evidence, timeline
└── compose.yaml      # Kafka, Prometheus, Grafana
```

In the consumer, `POST /experiment/start` starts the listeners and marks time zero. A monitor reads the offsets through the AdminClient every 500 ms and keeps each scenario's lag and the largest lag a single partition reached. Each message's latency goes to a timer with a histogram (Prometheus) and to an HdrHistogram per scenario, which gives the status percentiles.

## How to run

Prerequisites: Docker. JDK 25 is downloaded by Gradle (toolchain) if it is not installed.

A full run with the script, which writes the result to `docs/results/` and the logs to `docs/logs/`:

```bash
docker compose up -d
RATE=100 DURATION=10m scripts/run-scenario.sh 100 uniform     # the run in the result above (~35 min in total)
java scripts/Comparativo.java docs/results/continuo-quatro-bracos/100-uniform   # comparativo.md and comparativo.gif

MODE=drain scripts/run-scenario.sh 10 uniform              # drain with preload, classic protocol (~3 min)
MODE=drain scripts/run-scenario.sh 10 uniform 20           # the same, with a second instance started at t+20 s
```

The script builds the jars, waits for the groups to be empty, recreates the topics, starts the consumer and calls start with `group=all`. Then it waits for the 400 partitions to have an owner and stay stable for 10 s, runs the producer and waits for the lag of every scenario to clear, up to `DURATION` + 30 min. The list of scenarios lives in `scripts/scenario-functions.sh`. Finally, it collects the results and shuts the consumer down gracefully.

With `MODE=drain`, the script recreates the topics and publishes the preload with the consumer stopped, starts the consumer, calls start with `group=all` and waits for every scenario to reach `DRAINED`, up to 30 min. The optional third argument starts a second consumer instance on port 8081 that many seconds after start, to measure the rebalance; both are shut down gracefully. The drain writes only `producer.txt`, `status.json` and `threads.txt`, the latter with the threads of both instances. For KIP-848 with Kafka's default heartbeat, recreate the broker with `KIP848_HEARTBEAT_MS=5000 docker compose up -d kafka` and go back with `docker compose up -d kafka`.

Script variables:
- `RATE` (default 100): events per second on each topic.
- `DURATION` (default `10m`): production time, as a number and one unit (`30s`, `10m`, `1h`).
- `MODE` (default `continuo`): `continuo` (continuous) or `drain`.
- `EVENTS` (default 100000) and `PRELOAD_RATE` (default 2000), drain only: events per topic and preload rate; `EVENTS` must be a multiple of `PRELOAD_RATE`.
- `PROCESSING_COST` (default `500ms` in continuous mode and `5ms` in drain mode).
- `GROUP_PROTOCOL` (`classic` or `consumer`) and `BATTERY` (folder name; default `continuo-quatro-bracos` in continuous mode, with the protocol suffix outside classic, and `drain-quatro-bracos-<protocol>` in drain mode).
- Arguments: `<threads>` (the continuous run uses 100), `<uniform|skewed>` and, in drain mode only, the seconds until the second instance starts. In continuous mode, the third argument is rejected.

Files of each run, in `docs/results/<battery>/<threads>-<distribution>/`:
- `producer.txt`: members in the groups before the run, time until the assignment settled, partition occupancy of each topic, the instant production ended and, if any, `TIMEOUT`.
- `lag.csv`: every 5 s, `segundos,braco,totalLag,maxPartitionLag` (seconds, scenario, total lag, max partition lag), counted from the start of production.
- `tailSeconds.txt`: `scenario seconds` between the end of production and the lag clearing. A scenario that did not clear within the limit is left out.
- `status.json`: the `GET /experiment/status` response at the end of the run.
- `threads.txt`: messages processed per consumer thread, in the format `instance thread total`.
- `comparativo.md` and `comparativo.gif`: generated by `Comparativo.java`. In the comparison, a scenario without events shows "—" in the percentiles, and a scenario that hit the limit shows "> limite" (over the limit).

You can also run the parts by hand:

```bash
# 1. Consumer (the listeners start stopped)
CONCURRENCY=100 PROCESSING_COST=500ms ./gradlew :consumer:bootRun

# 2. Start every scenario and follow along
curl -X POST "localhost:8080/experiment/start?group=all"
curl -s localhost:8080/experiment/status

# 3. Continuous load (recreates the topics first; use --reset-topics=false with the consumer already running)
./gradlew :load-producer:bootRun --args="--rate=100 --duration=10m --reset-topics=false"
```

`group` accepts `round-robin`, `by-type-status`, `kafka-default`, `kafka-default-small-batch` or `all` (default). With any other value, the response is `400` with an `application/problem+json` body (RFC 9457) whose `detail` lists the accepted values, and no listener is started.

`/experiment/status` returns, per scenario: `group`, `topic`, `groupProtocol`, `state`, `startedAt`, `drainSeconds`, `assignmentSettledSeconds`, `stableDrainSeconds`, `totalLag`, `totalEvents`, `emptyPartitions`, `maxPartitionLag` and `processed`, plus the fields of this battery:
- `latencyP50Ms`, `latencyP95Ms`, `latencyP99Ms` and `latencyMaxMs`: from the Kafka record timestamp to the end of processing, over all messages since the scenario started, with a relative error of up to 1%. They are `null` before the first processed message.
- `maxPartitionLagPeak`: the largest `maxPartitionLag` seen since start, that is, the longest queue a single partition reached.

With continuous production, the lag can reach zero in the middle of the run; then `state` becomes `DRAINED` and `drainSeconds` is filled early. In this battery, the script marks the end of the run, not these fields.

Follow along on the dashboard at http://localhost:3000/d/partitioning-experiment: total and per-partition lag, throughput per scenario and per thread, messages processed per partition and P50/P95/P99 latency per scenario.

Producer parameters: `--rate` (default 100, events per second on each topic), `--duration` (default `10m`; `0s` only recreates the topics), `--distribution=uniform|skewed`, `--target=all|round-robin|by-type-status|kafka-default|kafka-default-small-batch` (default `all`), `--reset-topics` (default `true`) and `--seed` (default 42). The `skewed` distribution draws 60% `OPEN`, 20% `PROCESSING` and 5% for each of the other statuses. The type is always uniform. At the end, the log shows, per topic, the events published, the partition occupancy and the largest send delay relative to the schedule.

Consumer parameters:
- `CONCURRENCY` (default 10; the script passes the first argument).
- `PROCESSING_COST` (default `5ms` in the application; the script passes `500ms` in continuous mode and `5ms` in drain mode).
- `GROUP_PROTOCOL`: `classic` (default, `CooperativeStickyAssignor`) or `consumer`, the KIP-848 protocol.
- `KAFKA_BOOTSTRAP_SERVERS` (default `localhost:9092`).
- `SHUTDOWN_ENDPOINT=unrestricted`: enables `POST /actuator/shutdown`.

The compose Kafka starts with a 1 s heartbeat for the KIP-848 protocol (Kafka's default is 5 s). `KIP848_HEARTBEAT_MS=5000 docker compose up -d kafka` goes back to the default. The classic protocol is not affected.

**Shut the consumer down gracefully between runs.** Use Ctrl+C or `/actuator/shutdown`, never a forced kill. A process killed by force does not take its consumers out of the group, and they stay as "ghost" members until `session.timeout` (45 s), holding partitions. The script already does this and checks that the groups are empty before each run:

```bash
docker compose exec kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 \
  --describe --group partitioning-lab.round-robin --members
```

## Tests

```bash
./gradlew check           # every suite of every module
./gradlew test            # unit tests only (src/test): no Spring, no Docker
./gradlew testIntegration # integration (src/test-integration): endpoints with @WebMvcTest, no Kafka, no Docker
./gradlew testComponent   # component (src/test-component): the four scenarios end to end with Kafka in Testcontainers, under both protocols

bash scripts/scenario-functions-test.sh   # run-scenario.sh functions
bash scripts/comparativo-test.sh          # Comparativo.java over the example folder in scripts/testdata
```

The component tests need Docker. Without Docker they are skipped, and `check` passes without running them. The two bash tests are outside `check`. On Windows, use `gradlew.bat` and run the bash tests from Git Bash.

## Previous battery: drain with preload (`balanced` x `by-type-status`)

Before continuous production, the experiment compared two scenarios in a drain: the producer published 100 thousand events with the consumer stopped, and start measured how long each group took to clear the lag. The `balanced` scenario used the order id as the key (high cardinality, 100 of 100 partitions). It left the experiment, and the commands of this battery (`--events` and `group=both`) no longer exist; the script's current drain mode ([drain with preload](#result-drain-with-preload)) reruns the same scenarios with the four scenarios. The results and the evidence remain in `docs/results/` and `docs/evidence/`, and the text below is the record of that battery.

The handler paid 5 ms per message (`PROCESSING_COST=5ms`), with `max.poll.records=100` and `BATCH` ack on both scenarios.

### Scenarios

Each configuration ran once, on the same machine, with both scenarios at the same time in the same JVM, 100 thousand events and 5 ms per message. Between two identical runs, the drain varied up to ~10% (99.7 s and 88.4 s for `by-type-status`, classic protocol, 10 threads, uniform). The numbers are meant for comparing scenarios and protocols, not as an absolute benchmark.

The "settle" column goes from start to the last change of partition assignment on this instance. It is recorded by a rebalance listener and shows up as `assignmentSettledSeconds` in `/experiment/status`.

**1. Drain with preload, classic protocol** (`CooperativeStickyAssignor`):

| Threads | Distribution | Drain `balanced` (s) | Drain `by-type-status` (s) | Settle `balanced` / `by-type-status` (s) | Busiest thread `balanced` / `by-type-status` | Idle threads `by-type-status` |
|---|---|---|---|---|---|---|
| 10 | uniform | 53.7 | 88.4 | 0.4 / 6.6 | 10,082 / 16,794 | 0 of 10 |
| 10 | skewed | 53.3 | 100.2 | 0.3 / 0.2 | 10,082 / 19,038 | 0 of 10 |
| 50 | uniform | 12.3 | 43.6 | 0.8 / 8.5 | 2,113 / 6,756 | 22 of 50 |
| 50 | skewed | 12.3 | 70.0 | 0.8 / 1.0 | 2,113 / 13,177 | 25 of 50 |

The floor calculation (cost × messages of the busiest thread) explains the numbers:

- `balanced`: each thread gets 100/N partitions with about 1,000 messages each. The floor is ~50 s with 10 threads and ~10.6 s with 50, and the measured drain is 5 to 15% above it.
- `by-type-status` uniform: each key has about 3,300 messages, and the partition with two keys has 6,731. Since a partition is served by a single thread, **the floor is ~34 s with any number of threads.**
- `by-type-status` skewed: the fullest `type:OPEN` key has 12,133 messages. **The floor is ~61 s with any number of threads.**

With 10 threads, `by-type-status` stays above that floor because some threads add up several hot partitions: the busiest received 16,794 messages, against ~10 thousand per thread in `balanced`. With 50 threads, `balanced` drops from 53 s to 12 s. `by-type-status` drops only down to the fullest partition, and half of the threads get no message at all.

**2. Drain with preload, KIP-848 protocol** (`GROUP_PROTOCOL=consumer`, the broker's `uniform` assignor). I ran it twice: with the broker's default heartbeat (5 s) and with 1 s. `compose.yaml` starts with 1 s; to reproduce the default, use `KIP848_HEARTBEAT_MS=5000 docker compose up -d kafka`.

| Threads | Distribution | Drain `balanced` (s), heartbeat 5 s → 1 s | Drain `by-type-status` (s), heartbeat 5 s → 1 s | Settle (s), heartbeat 5 s → 1 s | Busiest thread `by-type-status` (5 s / 1 s) | Idle threads `by-type-status` (1 s) |
|---|---|---|---|---|---|---|
| 10 | uniform | 68.8 → 58.2 | 118.8 → 92.9 | 10.3 → 3.8 | 19,805 / 16,730 | 0 of 10 |
| 10 | skewed | 68.8 → 58.8 | 155.6 → 137.0 | 10.4 → 3.7 | 26,906 / 25,127 | 0 of 10 |
| 50 | uniform | 27.1 → 16.0 | 69.4 → 57.8 | 11.4 → 5.2 | 10,101 / 10,101 | 27 of 50 |
| 50 | skewed | 26.9 → 16.4 | 100.7 → 89.0 | 11.2 → 6.8 | 16,017 / 15,947 | 25 of 50 |

In the new protocol, the first consumer to join gets all 100 partitions, and the broker redistributes them gradually. The assignment reaches the client in the heartbeat response, and moving a partition takes at least two cycles: revoke from the old owner and assign to the new one. With the 5 s default (`group.consumer.heartbeat.interval.ms` and `group.consumer.min.heartbeat.interval.ms`), the group always took ~10–11 s to settle. With 1 s, it took 3.7 to 6.8 s. Every second of settling shows up in the `balanced` drain: with 50 threads it fell from 27.1 s to 16.0 s, but stays above classic's 12.3 s, which settles in under 1 s.

`by-type-status` was worse than in classic under both configurations, because the broker's assignor does not know the partitions' load either. The pattern repeated in both batteries: with 50 threads and a uniform distribution, the busiest thread received 10,101 messages in both. With these 29 occupied partitions, the `uniform` assignor puts hot partitions on the same thread more often than `CooperativeStickyAssignor`: 25,127 messages on the busiest thread with 10 threads and a skewed distribution, against 19,038 in classic.

**3. Rebalance in the middle of the drain.** During the run, start a second instance and start the listeners on it:

```bash
SERVER_PORT=8081 CONCURRENCY=10 ./gradlew :consumer:bootRun
curl -X POST "localhost:8081/experiment/start?group=both"
```

Prometheus already scrapes port 8081. The drain time is the one measured by instance 8080, which marked time zero. Result with 10 threads, uniform distribution and the second instance (10 more threads) started at t+26–27 s:

| Protocol | Scenario | Without the 2nd instance (s) | With the 2nd instance (s) | Messages 8080 / 8081 |
|---|---|---|---|---|
| classic | `balanced` | 53.7 | 55.2 | 54,000 / 46,000 |
| classic | `by-type-status` | 88.4 | 71.2 | 60,632 / 39,368 |
| KIP-848, heartbeat 5 s | `balanced` | 68.8 | 63.5 | 69,474 / 30,526 |
| KIP-848, heartbeat 5 s | `by-type-status` | 118.8 | 94.7 | 68,643 / 31,357 |
| KIP-848, heartbeat 1 s | `balanced` | 58.2 | 54.5 | 66,820 / 33,180 |
| KIP-848, heartbeat 1 s | `by-type-status` | 92.9 | 79.0 | 69,043 / 30,957 |

In classic, `balanced` **gained nothing**. According to Prometheus, instance 8080 stopped processing right after the rebalance, with exactly 54,000 messages, and 8081 alone did the remaining 46,000. The reason is in the log. `CooperativeStickyAssignor` left each 8080 consumer with half the partitions it already had (for example, consumer 1 kept 0, 10, 20, 30 and 40) and handed the other half to the new instance. But the assignor does not look at lag: a consumer drains its partitions more or less one at a time, and the ones it kept were already empty. The whole backlog went to the new instance, and total capacity did not change. `by-type-status` gained because the hot partitions spread over 20 threads (the busiest thread fell from 16,794 to 10,151 messages).

In KIP-848, the second instance got less work (~30% of the messages), and both scenarios gained a little under both heartbeat configurations. Even so, with 20 threads `balanced` only matched classic with 10 (54.5 s against 53.7 s).

### Validation in the lab

The batteries above were measured when the experiment still lived in order-service, with Postgres, JPA and the ViaCEP client in the same JVM. After the extraction, the classic battery was repeated in this project with the same script (`docs/results/lab-validation-classic/`):

| Scenario | order-service: drain `balanced` / `by-type-status` (s) | lab: drain `balanced` / `by-type-status` (s) | Busiest thread `by-type-status` (order-service / lab) |
|---|---|---|---|
| 10 threads, uniform | 53.7 / 88.4 | 53.3 / 88.0 | 16,794 / 16,774 |
| 10 threads, skewed | 53.3 / 100.2 | 53.0 / 99.4 | 19,038 / 19,038 |
| 50 threads, uniform | 12.3 / 43.6 | 18.7 / 36.3 | 6,756 / 6,766 |
| 50 threads, skewed | 12.3 / 70.0 | 12.0 / 69.7 | 13,177 / 13,177 |
| 10 threads, uniform, rebalance | 55.2 / 71.2 | 54.5 / 71.0 | 10,151 / 10,151 |

The load per thread is practically the same, and the drains are within 1 s of each other, with one exception: 50 threads, uniform. There, the group settle time switched scenarios. In order-service, `by-type-status` took 8.5 s to settle and `balanced` 0.8 s. In the lab it was the opposite: 7.2 s for `balanced` and 0.9 s for `by-type-status`. Discounting the settle time, both drains stay at the same level. In the classic protocol, every now and then one of the groups takes 6 to 8 s to settle, with no preference for either scenario; keep that in mind when comparing isolated runs.

The rebalance repeated the pattern: instance 8080 stopped at 49,940 messages right after the second instance joined (t+24 s), and the `balanced` drain did not improve.

### Conclusion

1. **A low-cardinality key wastes partitions, and threads do not fix the waste.** Type+status yields 30 keys, which occupy 29 of the 100 partitions. With 50 threads, half get no message at all. In the classic protocol, the `by-type-status` drain was 1.6 to 1.9 times `balanced`'s with 10 threads, and 3.5 to 5.7 times with 50 threads (43.6 s and 70.0 s against 12.3 s).
2. **The floor is the fullest partition.** A partition is served by a single thread. At 5 ms per message, the partition with two keys (6,731 messages) holds the uniform drain at ~34 s, and the fullest `type:OPEN` key (12,133 messages) holds the skewed one at ~61 s, with any number of threads. With a real distribution, which is skewed, the low-cardinality key becomes a hot partition.
3. **With a high-cardinality key, parallelism scales.** `balanced` dropped from 53 s to 12 s when going from 10 to 50 threads, close to the theoretical floor.
4. **No assignor looks at lag or load.** In the classic rebalance, the assignor kept the already drained partitions on the old instance and passed the whole backlog to the new one: the balanced scenario did not speed up. The broker's assignor, in KIP-848, also distributes partitions without knowing which ones are hot.
5. **KIP-848 was slower than classic in this experiment, and the broker heartbeat is the lever.** In the new protocol, the assignment advances with each heartbeat. With the 5 s default, the group took ~10 s to form. With 1 s, it took ~4–7 s, and the `balanced` drain with 50 threads fell from 27.1 s to 16.0 s. It still trailed classic's 12.3 s, which settles in under 1 s. The gains of the new protocol (rebalance without a global barrier, less impact on large groups that change often) do not show up in a small group that forms once for a short drain. A shorter heartbeat also means more requests to the group coordinator, so lowering it is a cost decision, not a default to copy without thinking.
6. **In practice:** use a high-cardinality key (such as the entity id) when you only need per-entity order, which is the case for service orders. A key per category (type, status) is only justified if per-category order is a requirement, and it sets a parallelism ceiling equal to the number of categories. The type+status key also does not guarantee order per service order, because the same order changes key when it changes status.

**Method error corrected:** the first version of these results shut the application down with a forced kill between runs. The "ghost" consumers held the group until the session timeout, and the 50-thread runs measured 23 to 28 s of "group formation", which led to a wrong conclusion about the cost of many consumers. All the numbers above were redone with graceful shutdown and with the groups checked empty before each run.
