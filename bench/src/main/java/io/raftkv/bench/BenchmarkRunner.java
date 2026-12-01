package io.raftkv.bench;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.raftkv.server.ClientCallFailure;
import io.raftkv.server.ClientResponse;
import io.raftkv.server.RaftKvClient;

import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.UUID;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.LongAdder;

public final class BenchmarkRunner {
    private static final ObjectMapper JSON = new ObjectMapper();
    private static final Path RESULTS = Path.of("docs", "results", "bench");

    private BenchmarkRunner() {}

    public static void main(String[] args) throws Exception {
        if (args.length == 0) usage();
        switch (args[0]) {
            case "load" -> runLoad(LoadConfig.parse(args));
            case "failover" -> runFailover(FailoverConfig.parse(args));
            default -> usage();
        }
    }

    private static void runLoad(LoadConfig config) throws Exception {
        List<String> endpoints = split(config.endpoints());
        Map<String, String> targets = targets(endpoints);
        Files.createDirectories(RESULTS);
        List<Run> runs = new ArrayList<>();
        String invocationId = UUID.randomUUID().toString();
        System.out.printf("LOAD_START scenario=%s nodes=%d clients=%d warmup=%ds "
                + "duration=%ds runs=%d values=100B%n",
            config.scenario(), endpoints.size(), config.clients(),
            config.warmupSeconds(), config.durationSeconds(), config.runs());
        for (int run = 1; run <= config.runs(); run++) {
            try (RaftKvClient client = new RaftKvClient(
                    targets, Duration.ofMillis(750), 5)) {
                System.out.printf("RUN %d warmup discarded for %d seconds%n",
                    run, config.warmupSeconds());
                runInterval(client, config, config.warmupSeconds(), false, run, invocationId);
                Run measured = runInterval(
                    client, config, config.durationSeconds(), true, run, invocationId);
                runs.add(measured);
                System.out.printf("RUN_RESULT run=%d seconds=%.3f operations=%d "
                        + "errors=%d unknown=%d causes=%s ops_per_second=%.2f "
                        + "p50_ms=%.3f p95_ms=%.3f p99_ms=%.3f%n",
                    run, measured.seconds(), measured.operations(), measured.errors(),
                    measured.unknownOutcomes(), measured.errorBreakdown(),
                    measured.operations() / measured.seconds(),
                    measured.p50Millis(), measured.p95Millis(), measured.p99Millis());
            }
        }
        List<Double> throughputs = runs.stream()
            .map(run -> run.operations() / run.seconds()).sorted().toList();
        List<Double> p50Values = runs.stream().map(Run::p50Millis).sorted().toList();
        List<Double> p95Values = runs.stream().map(Run::p95Millis).sorted().toList();
        List<Double> p99Values = runs.stream().map(Run::p99Millis).sorted().toList();
        Map<String, Object> report = new LinkedHashMap<>();
        report.put("generatedAt", Instant.now().toString());
        report.put("scenario", config.scenario());
        report.put("endpoints", endpoints);
        report.put("clients", config.clients());
        report.put("warmupSecondsDiscardedPerRun", config.warmupSeconds());
        report.put("durationSecondsPerRun", config.durationSeconds());
        report.put("runs", runs);
        report.put("summary", Map.of(
            "throughputOpsPerSecond", statistics(throughputs),
            "p50LatencyMs", statistics(p50Values),
            "p95LatencyMs", statistics(p95Values),
            "p99LatencyMs", statistics(p99Values)));
        String stem = "load-" + config.scenario() + "-" + endpoints.size() + "nodes-"
            + config.clients() + "clients-" + Instant.now().toEpochMilli();
        Path jsonPath = RESULTS.resolve(stem + ".json");
        Path markdownPath = RESULTS.resolve(stem + ".md");
        JSON.writerWithDefaultPrettyPrinter().writeValue(jsonPath.toFile(), report);
        Files.writeString(markdownPath, loadMarkdown(report, runs, throughputs,
            p50Values, p95Values, p99Values), StandardCharsets.UTF_8);
        System.out.println("LOAD_REPORT " + markdownPath.toAbsolutePath());
        System.out.println("LOAD_JSON " + jsonPath.toAbsolutePath());
    }

    private static Run runInterval(RaftKvClient client, LoadConfig config,
                                   int seconds, boolean collect, int runNumber,
                                   String invocationId) throws Exception {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(seconds);
        LongAdder operations = new LongAdder();
        LongAdder errors = new LongAdder();
        LongAdder unknownOutcomes = new LongAdder();
        ConcurrentHashMap<String, LongAdder> errorBreakdown = new ConcurrentHashMap<>();
        ConcurrentLinkedQueue<Double> latencies = new ConcurrentLinkedQueue<>();
        CountDownLatch start = new CountDownLatch(1);
        ExecutorService workers = Executors.newFixedThreadPool(config.clients());
        List<java.util.concurrent.Future<?>> tasks = new ArrayList<>();
        for (int thread = 0; thread < config.clients(); thread++) {
            int threadId = thread;
            tasks.add(workers.submit(() -> {
                Random random = new Random(config.seed() + threadId * 31L);
                String phase = collect ? "measure" : "warmup";
                String clientId = "bench-" + invocationId + "-" + runNumber
                    + "-" + phase + "-" + threadId;
                long sequence = 0;
                start.await();
                while (System.nanoTime() < deadline) {
                    boolean read = switch (config.scenario()) {
                        case "read-only" -> true;
                        case "write-only" -> false;
                        case "read-heavy" -> random.nextInt(100) < 80;
                        case "write-heavy" -> random.nextInt(100) < 5;
                        default -> random.nextBoolean();
                    };
                    String key = "bench-key-" + random.nextInt(100);
                    long started = System.nanoTime();
                    try {
                        ClientResponse response = read
                            ? client.get(key)
                            : client.put(clientId, ++sequence, key, "x".repeat(100));
                        if (response.status() != ClientResponse.Status.OK) {
                            errors.increment();
                            increment(errorBreakdown, response.status().name());
                            if (response.status() == ClientResponse.Status.TIMEOUT) {
                                unknownOutcomes.increment();
                            }
                        } else {
                            operations.increment();
                            if (collect) latencies.add(
                                (System.nanoTime() - started) / 1_000_000.0);
                        }
                    } catch (ClientCallFailure failure) {
                        errors.increment();
                        increment(errorBreakdown, failure.category().name());
                        if (failure.outcomeUnknown()) unknownOutcomes.increment();
                    }
                }
                return null;
            }));
        }
        long intervalStarted = System.nanoTime();
        start.countDown();
        workers.shutdown();
        if (!workers.awaitTermination(seconds + 30L, TimeUnit.SECONDS)) {
            workers.shutdownNow();
            throw new IllegalStateException("Load workers exceeded duration plus 30 seconds");
        }
        for (var task : tasks) task.get();
        double actualSeconds = (System.nanoTime() - intervalStarted) / 1_000_000_000.0;
        List<Double> sorted = latencies.stream().sorted().toList();
        Map<String, Long> causes = new java.util.TreeMap<>();
        errorBreakdown.forEach((cause, count) -> causes.put(cause, count.sum()));
        return new Run(actualSeconds, operations.sum(), errors.sum(), unknownOutcomes.sum(),
            Map.copyOf(causes),
            percentile(sorted, 0.50), percentile(sorted, 0.95), percentile(sorted, 0.99));
    }

    private static void increment(ConcurrentHashMap<String, LongAdder> counters, String key) {
        counters.computeIfAbsent(key, ignored -> new LongAdder()).increment();
    }

    private static void runFailover(FailoverConfig config) throws Exception {
        if (config.iterations() != 100) {
            throw new IllegalArgumentException("The failover benchmark requires exactly 100 iterations");
        }
        List<String> raftTargets = split(config.endpoints());
        List<String> statusUrls = raftTargets.stream().map(BenchmarkRunner::statusUrl).toList();
        Map<String, String> targets = targets(raftTargets);
        List<Double> samples = new ArrayList<>(100);
        Files.createDirectories(RESULTS);
        System.out.printf("FAILOVER_START iterations=100 project=%s%n", config.project());
        String clientId = "failover-bench-" + UUID.randomUUID();
        try (RaftKvClient client = new RaftKvClient(targets, Duration.ofMillis(250), 8)) {
            for (int iteration = 1; iteration <= config.iterations(); iteration++) {
                String leader = awaitLeader(statusUrls, Duration.ofSeconds(30));
                String container = composeContainer(config.project(), leader);
                long started = System.nanoTime();
                System.out.printf("FAILOVER_KILL iteration=%d leader=%s%n", iteration, leader);
                try {
                    docker(List.of("docker", "kill", "--signal=KILL", container));
                    awaitSuccessfulWrite(client, clientId, iteration,
                        "failover-key", Long.toString(iteration), Duration.ofSeconds(30));
                    double milliseconds = (System.nanoTime() - started) / 1_000_000.0;
                    samples.add(milliseconds);
                    System.out.printf("FAILOVER_SAMPLE iteration=%d leader=%s ms=%.3f%n",
                        iteration, leader, milliseconds);
                } finally {
                    if (!isContainerRunning(container)) {
                        docker(List.of("docker", "start", container));
                    }
                    awaitContainerReady(statusUrls, Duration.ofSeconds(30));
                }
            }
        }
        Collections.sort(samples);
        Map<String, Object> result = Map.of(
            "generatedAt", Instant.now().toString(),
            "iterations", samples.size(),
            "method", "SIGKILL current leader, retry the same identified PUT until first OK",
            "p50Ms", percentile(samples, 0.50),
            "p99Ms", percentile(samples, 0.99),
            "samplesMs", samples);
        String stem = "failover-100-" + Instant.now().toEpochMilli();
        Path jsonPath = RESULTS.resolve(stem + ".json");
        Path markdownPath = RESULTS.resolve(stem + ".md");
        JSON.writerWithDefaultPrettyPrinter().writeValue(jsonPath.toFile(), result);
        Files.writeString(markdownPath, "# 100-kill failover benchmark\n\n"
            + "- Generated: " + result.get("generatedAt") + "\n"
            + "- Samples: " + samples.size() + "\n"
            + "- p50 time to first successful write: " + result.get("p50Ms") + " ms\n"
            + "- p99 time to first successful write: " + result.get("p99Ms") + " ms\n"
            + "- Raw samples: [" + jsonPath.getFileName() + "]("
            + jsonPath.getFileName() + ")\n", StandardCharsets.UTF_8);
        System.out.printf("FAILOVER_RESULT samples=%d p50_ms=%.3f p99_ms=%.3f%n",
            samples.size(), percentile(samples, 0.50), percentile(samples, 0.99));
        System.out.println("FAILOVER_REPORT " + markdownPath.toAbsolutePath());
        System.out.println("FAILOVER_JSON " + jsonPath.toAbsolutePath());
    }

    private static void awaitSuccessfulWrite(RaftKvClient client, String clientId,
                                             long sequence, String key, String value,
                                             Duration timeout) throws InterruptedException {
        long deadline = System.nanoTime() + timeout.toNanos();
        while (System.nanoTime() < deadline) {
            try {
                ClientResponse response = client.put(clientId, sequence, key, value);
                if (response.status() == ClientResponse.Status.OK) return;
            } catch (ClientCallFailure unavailable) {
                if (unavailable.outcomeUnknown()
                    && unavailable.category() == ClientCallFailure.Category.OTHER) {
                    throw unavailable;
                }
            }
            Thread.sleep(25);
        }
        throw new IllegalStateException("No successful write within " + timeout);
    }

    private static String awaitLeader(List<String> statusUrls, Duration timeout)
        throws Exception {
        long deadline = System.nanoTime() + timeout.toNanos();
        HttpClient http = HttpClient.newHttpClient();
        while (System.nanoTime() < deadline) {
            for (String url : statusUrls) {
                try {
                    HttpResponse<String> response = http.send(
                        HttpRequest.newBuilder(URI.create(url)).timeout(Duration.ofSeconds(1))
                            .GET().build(), HttpResponse.BodyHandlers.ofString());
                    if (response.statusCode() != 200) continue;
                    var state = JSON.readTree(response.body());
                    if ("LEADER".equals(state.path("role").asText())
                        && "UP".equals(state.path("status").asText())) {
                        return state.path("nodeId").asText();
                    }
                } catch (IOException ignored) {
                    // A node may be unreachable during leader discovery.
                }
            }
            Thread.sleep(100);
        }
        throw new IllegalStateException("No reachable leader discovered within " + timeout);
    }

    private static void awaitContainerReady(List<String> statusUrls, Duration timeout)
        throws Exception {
        long deadline = System.nanoTime() + timeout.toNanos();
        HttpClient http = HttpClient.newHttpClient();
        while (System.nanoTime() < deadline) {
            boolean everyNodeUp = true;
            for (String url : statusUrls) {
                try {
                    HttpResponse<String> response = http.send(
                        HttpRequest.newBuilder(URI.create(url)).timeout(Duration.ofSeconds(1))
                            .GET().build(), HttpResponse.BodyHandlers.ofString());
                    if (response.statusCode() != 200
                        || !"UP".equals(JSON.readTree(response.body()).path("status").asText())) {
                        everyNodeUp = false;
                        break;
                    }
                } catch (IOException error) {
                    everyNodeUp = false;
                    break;
                }
            }
            if (everyNodeUp) {
                awaitLeader(statusUrls, Duration.ofSeconds(2));
                return;
            }
            Thread.sleep(100);
        }
        throw new IllegalStateException("Cluster did not recover within " + timeout);
    }

    private static String composeContainer(String project, String node) throws Exception {
        String id = new String(docker(List.of("docker", "compose", "-p", project,
            "-f", "deploy/docker-compose.yml", "ps", "-q", node)),
            StandardCharsets.UTF_8).trim();
        if (id.isEmpty()) throw new IllegalStateException("Compose has no container for " + node);
        return id;
    }

    private static boolean isContainerRunning(String container) throws Exception {
        String state = new String(docker(List.of("docker", "inspect", "--format",
            "{{.State.Running}}", container)), StandardCharsets.UTF_8).trim();
        return Boolean.parseBoolean(state);
    }

    private static byte[] docker(List<String> command) throws Exception {
        Process process = new ProcessBuilder(command).redirectErrorStream(true).start();
        byte[] output = process.getInputStream().readAllBytes();
        if (!process.waitFor(30, TimeUnit.SECONDS)) {
            process.destroyForcibly();
            throw new IllegalStateException("Command timed out: " + command);
        }
        if (process.exitValue() != 0) {
            throw new IllegalStateException("Command failed (" + process.exitValue()
                + "): " + command + "\n" + new String(output, StandardCharsets.UTF_8));
        }
        return output;
    }

    private static List<String> split(String value) {
        return List.of(value.split(",")).stream().map(String::trim)
            .filter(item -> !item.isEmpty()).toList();
    }

    private static Map<String, String> targets(List<String> endpoints) {
        Map<String, String> targets = new LinkedHashMap<>();
        for (int i = 0; i < endpoints.size(); i++) {
            targets.put("n" + (i + 1), endpoints.get(i));
        }
        return targets;
    }

    private static String statusUrl(String raftTarget) {
        URI target = URI.create(raftTarget.contains("://") ? raftTarget : "http://" + raftTarget);
        int port = target.getPort();
        if (port < 0) throw new IllegalArgumentException("Endpoint must include a port: " + raftTarget);
        return URI.create("http://" + target.getHost() + ":" + (port + 1000)
            + "/api/status").toString();
    }

    private static double percentile(List<Double> sorted, double percentile) {
        if (sorted.isEmpty()) return 0;
        int index = Math.max(0, Math.min(sorted.size() - 1,
            (int) Math.ceil(percentile * sorted.size()) - 1));
        return sorted.get(index);
    }

    private static Map<String, Object> statistics(List<Double> sorted) {
        return Map.of(
            "median", percentile(sorted, 0.50),
            "min", sorted.isEmpty() ? 0 : sorted.get(0),
            "max", sorted.isEmpty() ? 0 : sorted.get(sorted.size() - 1),
            "spreadMaxMinusMin", sorted.isEmpty() ? 0 : sorted.get(sorted.size() - 1) - sorted.get(0));
    }

    private static String loadMarkdown(Map<String, Object> report, List<Run> runs,
                                       List<Double> throughput, List<Double> p50,
                                       List<Double> p95, List<Double> p99) throws IOException {
        StringBuilder markdown = new StringBuilder("# Closed-loop load benchmark\n\n")
            .append("- Generated: ").append(report.get("generatedAt")).append('\n')
            .append("- Scenario: ").append(report.get("scenario")).append('\n')
            .append("- Runs: ").append(runs.size()).append("; warm-up discarded per run: ")
            .append(report.get("warmupSecondsDiscardedPerRun")).append(" s\n")
            .append("- Measured duration per run: ").append(report.get("durationSecondsPerRun"))
            .append(" s; clients: ").append(report.get("clients")).append('\n')
            .append("- Throughput ops/s (min / median / max): ")
            .append(summary(throughput)).append('\n')
            .append("- p50 latency ms (min / median / max): ").append(summary(p50)).append('\n')
            .append("- p95 latency ms (min / median / max): ").append(summary(p95)).append('\n')
            .append("- p99 latency ms (min / median / max): ").append(summary(p99)).append('\n')
            .append("\n## Per-run results\n\n| Run | Seconds | Successful operations | Errors | Unknown | Error causes | Ops/s | p50 ms | p95 ms | p99 ms |\n")
            .append("|---:|---:|---:|---:|---:|---|---:|---:|---:|---:|\n");
        for (int index = 0; index < runs.size(); index++) {
            Run run = runs.get(index);
            markdown.append('|').append(index + 1).append('|')
                .append(String.format("%.3f", run.seconds())).append('|')
                .append(run.operations()).append('|').append(run.errors()).append('|')
                .append(run.unknownOutcomes()).append('|').append(run.errorBreakdown()).append('|')
                .append(String.format("%.2f", run.operations() / run.seconds())).append('|')
                .append(String.format("%.3f", run.p50Millis())).append('|')
                .append(String.format("%.3f", run.p95Millis())).append('|')
                .append(String.format("%.3f", run.p99Millis())).append("|\n");
        }
        return markdown.toString();
    }

    private static String summary(List<Double> sorted) {
        return sorted.isEmpty() ? "no samples" : String.format("%.3f / %.3f / %.3f",
            sorted.get(0), percentile(sorted, .5), sorted.get(sorted.size() - 1));
    }

    private static void usage() {
        throw new IllegalArgumentException("Use load --scenario read-only|write-only|"
            + "read-heavy|write-heavy|mixed "
            + "--endpoints host:port,... [--clients N] [--duration SEC] [--warmup SEC] [--runs N], "
            + "or failover --project compose-project --endpoints host:port,... [--iterations 100]");
    }

    private record Run(double seconds, long operations, long errors, long unknownOutcomes,
                       Map<String, Long> errorBreakdown,
                       double p50Millis, double p95Millis, double p99Millis) {}

    private record LoadConfig(String scenario, String endpoints, int clients,
                              int durationSeconds, int warmupSeconds, int runs, long seed) {
        private static LoadConfig parse(String[] args) {
            Map<String, String> options = options(args, 1);
            String scenario = options.getOrDefault("scenario", "mixed");
            if (!List.of("read-only", "write-only", "read-heavy",
                "write-heavy", "mixed").contains(scenario)) {
                throw new IllegalArgumentException("Unsupported workload " + scenario);
            }
            int runs = integer(options, "runs", 5);
            if (runs < 5) throw new IllegalArgumentException("Benchmark runs must be at least 5");
            return new LoadConfig(scenario,
                required(options, "endpoints"),
                integer(options, "clients", 64),
                integer(options, "duration", 60),
                integer(options, "warmup", 30),
                runs,
                Long.parseLong(options.getOrDefault("seed", "90440306281302")));
        }
    }

    private record FailoverConfig(String project, String endpoints, int iterations) {
        private static FailoverConfig parse(String[] args) {
            Map<String, String> options = options(args, 1);
            return new FailoverConfig(options.getOrDefault("project", "raftkv-bench"),
                required(options, "endpoints"),
                integer(options, "iterations", 100));
        }
    }

    private static Map<String, String> options(String[] args, int start) {
        Map<String, String> options = new LinkedHashMap<>();
        for (int index = start; index < args.length; index += 2) {
            if (index + 1 >= args.length || !args[index].startsWith("--")) usage();
            options.put(args[index].substring(2), args[index + 1]);
        }
        return options;
    }

    private static String required(Map<String, String> options, String name) {
        String value = options.get(name);
        if (value == null || value.isBlank()) {
            throw new IllegalArgumentException("Missing --" + name);
        }
        return value;
    }

    private static int integer(Map<String, String> options, String name, int fallback) {
        int value = Integer.parseInt(options.getOrDefault(name, Integer.toString(fallback)));
        if (value < 1) throw new IllegalArgumentException("--" + name + " must be positive");
        return value;
    }
}
