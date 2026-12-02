package io.raftkv.chaos;

import io.raftkv.checker.HistoryOperation;
import io.raftkv.checker.LinearizabilityChecker;
import io.raftkv.server.ClientCallFailure;
import io.raftkv.server.ClientRequest;
import io.raftkv.server.ClientResponse;
import io.raftkv.server.RaftKvClient;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Collection;
import java.util.EnumMap;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.LongAdder;

public final class ChaosHarness {
    private static final List<String> NODE_IDS = List.of("n1", "n2", "n3");
    private static final Map<String, String> CONFIGURED_NODE_ADDRESSES = Map.of(
        "n1", "172.30.0.11", "n2", "172.30.0.12", "n3", "172.30.0.13");
    private static final List<String> KEYS = List.of(
        "key-0", "key-1", "key-2", "key-3", "key-4", "key-5", "key-6", "key-7");
    private static final int CLIENT_COUNT = 4;
    private static final long DEFAULT_SEED = 0x524146544b56L;

    private ChaosHarness() {}

    public static void main(String[] args) throws Exception {
        Config config = Config.parse(args);
        Path root = Path.of("").toAbsolutePath();
        Path outputDirectory = root.resolve("docs").resolve("results");
        Files.createDirectories(outputDirectory);

        DockerControl docker = new DockerControl(root, config.project());
        Map<String, String> targets = new LinkedHashMap<>();
        targets.put("n1", "127.0.0.1:7001");
        targets.put("n2", "127.0.0.1:7002");
        targets.put("n3", "127.0.0.1:7003");

        ConcurrentLinkedQueue<HistoryOperation> history = new ConcurrentLinkedQueue<>();
        ConcurrentLinkedQueue<FailedOperation> failedOperations = new ConcurrentLinkedQueue<>();
        Map<String, FailureDetail> unknownDetailsById = new ConcurrentHashMap<>();
        Map<ClientCallFailure.Category, LongAdder> unknownByCause = new EnumMap<>(
            ClientCallFailure.Category.class);
        Map<ClientCallFailure.Category, LongAdder> failuresByCause = new EnumMap<>(
            ClientCallFailure.Category.class);
        for (ClientCallFailure.Category category : ClientCallFailure.Category.values()) {
            unknownByCause.put(category, new LongAdder());
            failuresByCause.put(category, new LongAdder());
        }
        ConcurrentLinkedQueue<ChaosEvent> events = new ConcurrentLinkedQueue<>();
        Map<String, LongAdder> operationCounts = new ConcurrentHashMap<>();
        Map<String, String> observedValues = new ConcurrentHashMap<>();
        LongAdder acknowledgedWrites = new LongAdder();
        AtomicLong elapsedMillis = new AtomicLong();
        AtomicBoolean clientsRunning = new AtomicBoolean(true);
        AtomicBoolean finalReadsComplete = new AtomicBoolean(true);
        Instant startedAt = Instant.now();
        String runId = Long.toString(startedAt.toEpochMilli());
        long startNanos = System.nanoTime();
        long durationNanos = config.duration().toNanos();

        System.out.printf(
            "CHAOS_START project=%s duration=%s mutation=%s profile=%s clients=%d keys=%d seed=%d%n",
            config.project(), config.durationText(), config.mutation(), config.profile(),
            CLIENT_COUNT, KEYS.size(), config.seed());

        boolean localReadProbeDetected = false;
        try (RaftKvClient client = new RaftKvClient(targets, Duration.ofMillis(750), 3);
             StatusClients statusClients = new StatusClients(targets)) {
            awaitLeader(statusClients, Duration.ofSeconds(30));
            initializeKeys(client, history, operationCounts, startNanos,
                acknowledgedWrites, runId);
            for (String key : KEYS) observedValues.put(key, "initial-" + key);
            localReadProbeDetected = config.mutation().equals("local-read")
                && runLocalReadMutationProbe(docker, statusClients, targets, history,
                    failedOperations, unknownDetailsById, unknownByCause, failuresByCause,
                    operationCounts, acknowledgedWrites, startNanos, runId);

            long workloadStartNanos = System.nanoTime();
            long deadlineNanos = workloadStartNanos + durationNanos;
            ExecutorService workers = Executors.newFixedThreadPool(CLIENT_COUNT);
            CountDownLatch clientStart = new CountDownLatch(1);
            List<Future<?>> workerTasks = new ArrayList<>();
            for (int i = 0; i < CLIENT_COUNT; i++) {
                int clientIndex = i;
                workerTasks.add(workers.submit(() -> runClient(clientIndex, client, history,
                    failedOperations, unknownDetailsById, unknownByCause, failuresByCause,
                    runId, operationCounts, observedValues, acknowledgedWrites,
                    clientsRunning, clientStart, startNanos, deadlineNanos, config.seed())));
            }

            try (Nemesis nemesis = new Nemesis(docker, events, startNanos,
                deadlineNanos, config.seed(), config.profile())) {
                nemesis.start();
                clientStart.countDown();
                while (System.nanoTime() < deadlineNanos) {
                    Thread.sleep(100);
                }
                elapsedMillis.set(TimeUnit.NANOSECONDS.toMillis(
                    System.nanoTime() - workloadStartNanos));
                clientsRunning.set(false);
                nemesis.stop();
                workers.shutdown();
                if (!workers.awaitTermination(45, TimeUnit.SECONDS)) {
                    workers.shutdownNow();
                    throw new IllegalStateException("Client workers did not stop within 45 seconds");
                }
                for (Future<?> task : workerTasks) task.get();
                nemesis.throwIfFailed();
            } finally {
                clientsRunning.set(false);
                workers.shutdownNow();
                if (!workers.awaitTermination(10, TimeUnit.SECONDS)) {
                    throw new IllegalStateException("Client workers failed to terminate");
                }
            }

            awaitLeader(statusClients, Duration.ofSeconds(30));
            docker.assertNodesAtConfiguredAddresses();
            recordFinalReads(client, history, operationCounts, startNanos,
                failedOperations, unknownDetailsById, unknownByCause, failuresByCause,
                finalReadsComplete, runId);
        }

        List<HistoryOperation> historySnapshot = List.copyOf(history);
        List<FailedOperation> failedSnapshot = List.copyOf(failedOperations);
        List<ChaosEvent> eventSnapshot = List.copyOf(events);
        long operationCount = historySnapshot.size() + failedSnapshot.size();
        long unknownCount = historySnapshot.stream()
            .filter(HistoryOperation::outcomeUnknown).count();
        double unknownPercent = operationCount == 0 ? 0.0
            : 100.0 * unknownCount / operationCount;
        List<HistoryOperation> checkerInput = config.mutation().equals("local-read")
            ? historySnapshot.stream()
                .filter(operation -> operation.id().startsWith("local-read-probe-"))
                .toList()
            : historySnapshot;
        requireUniqueWriteValues(checkerInput);
        LinearizabilityChecker.TieredCheckResult tieredCheck =
            new LinearizabilityChecker().checkTiered(checkerInput,
                new LinearizabilityChecker.Limits(4096, 25_000, Duration.ofSeconds(10)));
        LinearizabilityChecker.CheckResult check = tieredCheck.result();
        long recordedEventCount = eventSnapshot.size();
        Map<FaultType, Long> eventCounts = countEvents(eventSnapshot);
        long completedEventCount = eventCounts.values().stream()
            .mapToLong(Long::longValue).sum();
        long minimumAcknowledgedWrites = config.minimumAcknowledgedWrites();
        List<String> acceptanceFailures = acceptanceFailures(check, finalReadsComplete.get(),
            acknowledgedWrites.sum(), minimumAcknowledgedWrites, eventCounts,
            completedEventCount, config.minimumEvents(), config.profile(),
            config.duration());
        if (config.mutation().equals("local-read") && !localReadProbeDetected) {
            acceptanceFailures = new ArrayList<>(acceptanceFailures);
            acceptanceFailures.add("local-read mutation probe did not observe a stale read");
        }
        boolean accepted = acceptanceFailures.isEmpty();
        long restartedNodes = eventCounts.getOrDefault(FaultType.KILL_RESTART, 0L)
            + 3L * eventCounts.getOrDefault(FaultType.RESTART_ALL, 0L);

        String stem = config.reportLabel();
        Path historyPath = outputDirectory.resolve(stem + "-history.csv");
        Path eventsPath = outputDirectory.resolve(stem + "-events.csv");
        Path reportPath = outputDirectory.resolve(stem + ".md");
        writeHistory(historyPath, historySnapshot, failedSnapshot, unknownDetailsById);
        writeEvents(eventsPath, eventSnapshot);
        writeReport(reportPath, config, startedAt, elapsedMillis.get(), historySnapshot,
            operationCounts, acknowledgedWrites.sum(), minimumAcknowledgedWrites,
            failedSnapshot, unknownCount, unknownPercent,
            snapshotCounts(unknownByCause), snapshotCounts(failuresByCause),
            unknownDetailsById,
            restartedNodes, finalReadsComplete.get(), tieredCheck, eventSnapshot, eventCounts,
            historyPath.getFileName().toString(), eventsPath.getFileName().toString(),
            acceptanceFailures, localReadProbeDetected);

        System.out.printf(
            "CHAOS_COMPLETE status=%s actual_chaos_ms=%d operations=%d "
                + "acknowledged_writes=%d unknown=%d unknown_pct=%.2f "
                + "definite_failures=%d nemesis_events_completed=%d "
                + "nemesis_events_recorded=%d nemesis_events_incomplete=%d "
                + "nodes_restarted=%d histories_checked=1 checker_tier=%s violations=%d%n",
            accepted ? "PASS" : "FAIL", elapsedMillis.get(), operationCount,
            acknowledgedWrites.sum(), unknownCount, unknownPercent, failedSnapshot.size(),
            completedEventCount,
            recordedEventCount, recordedEventCount - completedEventCount,
            restartedNodes, tieredCheck.tier(),
            check.outcome() == LinearizabilityChecker.Outcome.NON_LINEARIZABLE ? 1 : 0);
        System.out.println("REPORT " + reportPath.toAbsolutePath());
        System.out.println("HISTORY " + historyPath.toAbsolutePath());
        System.out.println("EVENTS " + eventsPath.toAbsolutePath());

        if (!accepted) {
            throw new IllegalStateException("Chaos acceptance criteria failed; see " + reportPath);
        }
    }

    private static void initializeKeys(RaftKvClient client, Collection<HistoryOperation> history,
                                       Map<String, LongAdder> operationCounts,
                                       long startNanos, LongAdder acknowledgedWrites,
                                       String runId) {
        String clientId = "chaos-initializer-" + runId;
        long sequence = 0;
        for (String key : KEYS) {
            sequence++;
            String value = "initial-" + key;
            long invoke = elapsed(startNanos);
            ClientResponse response = client.put(clientId, sequence, key, value);
            long returned = elapsed(startNanos);
            requireOk(response, "initial PUT " + key);
            operationCounts.computeIfAbsent("PUT", ignored -> new LongAdder()).increment();
            history.add(HistoryOperation.completed(
                "init-" + runId + "-" + key, clientId, sequence, HistoryOperation.Type.PUT,
                key, null, value, invoke, returned, HistoryOperation.Result.writeOk()));
            acknowledgedWrites.increment();
        }
    }

    private static boolean runLocalReadMutationProbe(
        DockerControl docker, StatusClients statusClients, Map<String, String> targets,
        Collection<HistoryOperation> history, Collection<FailedOperation> failedOperations,
        Map<String, FailureDetail> unknownDetailsById,
        Map<ClientCallFailure.Category, LongAdder> unknownByCause,
        Map<ClientCallFailure.Category, LongAdder> failuresByCause,
        Map<String, LongAdder> operationCounts, LongAdder acknowledgedWrites,
        long startNanos, String runId) throws Exception {
        String oldLeader = currentLeaderId(statusClients);
        String probeClientId = "local-read-probe-" + runId;
        String key = "local-read-probe";
        String before = "before-failover";
        String after = "after-failover";
        long invoke = elapsed(startNanos);
        try (RaftKvClient initialClient = new RaftKvClient(targets,
                 Duration.ofSeconds(2), 8)) {
            ClientResponse response = initialClient.put(probeClientId, 1, key, before);
            long returned = elapsed(startNanos);
            requireOk(response, "local-read probe initial PUT");
            recordProbeWrite(history, operationCounts, acknowledgedWrites,
                "local-read-probe-before-" + runId, probeClientId, 1, key, before,
                invoke, returned);
        }

        String oldContainer = docker.container(oldLeader);
        Set<String> pausedContainers = ConcurrentHashMap.newKeySet();
        boolean oldContainerStopped = false;
        boolean oldContainerStarted = false;
        try {
            docker.stop(oldContainer);
            oldContainerStopped = true;
            String newLeader = awaitMajorityLeader(
                statusClients, oldLeader, Duration.ofSeconds(30));
            Map<String, String> majorityTargets = new LinkedHashMap<>(targets);
            majorityTargets.remove(oldLeader);
            long writeInvoke = elapsed(startNanos);
            try (RaftKvClient majorityClient = new RaftKvClient(
                    majorityTargets, Duration.ofSeconds(2), 8)) {
                ClientResponse response = majorityClient.put(probeClientId, 2, key, after);
                long writeReturned = elapsed(startNanos);
                requireOk(response, "local-read probe majority PUT");
                recordProbeWrite(history, operationCounts, acknowledgedWrites,
                    "local-read-probe-after-" + runId, probeClientId, 2, key, after,
                    writeInvoke, writeReturned);
            }

            for (String node : NODE_IDS) {
                if (node.equals(oldLeader)) continue;
                String container = docker.container(node);
                docker.pause(container);
                pausedContainers.add(container);
            }
            docker.start(oldContainer);
            oldContainerStopped = false;
            oldContainerStarted = true;

            String oldTarget = targets.get(oldLeader);
            try (RaftKvClient staleReadClient = new RaftKvClient(
                    Map.of(oldLeader, oldTarget), Duration.ofSeconds(1), 1)) {
                awaitNodeAvailable(staleReadClient, Duration.ofSeconds(15));
                long readInvoke = elapsed(startNanos);
                operationCounts.computeIfAbsent("GET", ignored -> new LongAdder()).increment();
                try {
                    ClientResponse response = staleReadClient.get(key);
                    long readReturned = elapsed(startNanos);
                    if (response.status() != ClientResponse.Status.OK) {
                        failedOperations.add(new FailedOperation(
                            "local-read-probe-get-" + runId, probeClientId, 0,
                            HistoryOperation.Type.GET, key, null, null, readInvoke,
                            readReturned, ClientCallFailure.Category.OTHER));
                        failuresByCause.get(ClientCallFailure.Category.OTHER).increment();
                        return false;
                    }
                    history.add(HistoryOperation.completed(
                        "local-read-probe-get-" + runId, probeClientId, 0,
                        HistoryOperation.Type.GET, key, null, null, readInvoke, readReturned,
                        HistoryOperation.Result.read(response.value())));
                    return !after.equals(response.value());
                } catch (ClientCallFailure error) {
                    long failedAt = Math.max(readInvoke, elapsed(startNanos));
                    if (error.outcomeUnknown()) {
                        String id = "local-read-probe-get-" + runId;
                        history.add(HistoryOperation.outcomeUnknown(id, probeClientId, 0,
                            HistoryOperation.Type.GET, key, null, null, readInvoke, failedAt));
                        unknownDetailsById.put(id,
                            new FailureDetail(error.category(), error.diagnostic()));
                        unknownByCause.get(error.category()).increment();
                    } else {
                        failedOperations.add(new FailedOperation(
                            "local-read-probe-get-" + runId, probeClientId, 0,
                            HistoryOperation.Type.GET, key, null, null, readInvoke,
                            failedAt, error.category()));
                        failuresByCause.get(error.category()).increment();
                    }
                    return false;
                }
            }
        } finally {
            if (oldContainerStopped && !oldContainerStarted) docker.start(oldContainer);
            for (String container : Set.copyOf(pausedContainers)) {
                docker.unpause(container);
            }
        }
    }

    private static void recordProbeWrite(Collection<HistoryOperation> history,
                                         Map<String, LongAdder> operationCounts,
                                         LongAdder acknowledgedWrites, String id,
                                         String clientId, long sequence, String key,
                                         String value, long invoke, long returned) {
        operationCounts.computeIfAbsent("PUT", ignored -> new LongAdder()).increment();
        history.add(HistoryOperation.completed(id, clientId, sequence,
            HistoryOperation.Type.PUT, key, null, value, invoke, returned,
            HistoryOperation.Result.writeOk()));
        acknowledgedWrites.increment();
    }

    private static String currentLeaderId(StatusClients clients) {
        List<String> leaders = clients.clients().entrySet().stream()
            .filter(entry -> "LEADER".equals(entry.getValue().status().role()))
            .map(Map.Entry::getKey).toList();
        if (leaders.size() != 1) {
            throw new IllegalStateException("Expected one current leader, found " + leaders);
        }
        return leaders.get(0);
    }

    private static String awaitMajorityLeader(StatusClients clients, String stoppedNode,
                                               Duration timeout) throws Exception {
        long deadline = System.nanoTime() + timeout.toNanos();
        String stableLeader = null;
        int stableObservations = 0;
        while (System.nanoTime() < deadline) {
            Map<String, ClientResponse> responses = new LinkedHashMap<>();
            for (Map.Entry<String, RaftKvClient> entry : clients.clients().entrySet()) {
                if (entry.getKey().equals(stoppedNode)) continue;
                try {
                    responses.put(entry.getKey(), entry.getValue().status());
                } catch (ClientCallFailure unavailable) {
                    responses.clear();
                    break;
                }
            }
            List<ClientResponse> leaders = responses.values().stream()
                .filter(status -> "LEADER".equals(status.role())).toList();
            if (responses.size() == NODE_IDS.size() - 1 && leaders.size() == 1) {
                ClientResponse leader = leaders.get(0);
                boolean converged = responses.values().stream().allMatch(status ->
                    status.status() == ClientResponse.Status.OK
                        && status.term() == leader.term()
                        && leader.nodeId().equals(status.leaderId()));
                String observation = leader.nodeId() + ":" + leader.term();
                if (converged && observation.equals(stableLeader)) stableObservations++;
                else if (converged) stableObservations = 1;
                else stableObservations = 0;
                stableLeader = converged ? observation : null;
                if (stableObservations >= 3) return leader.nodeId();
            } else {
                stableLeader = null;
                stableObservations = 0;
            }
            Thread.sleep(100);
        }
        throw new IllegalStateException(
            "No stable majority-side leader found after stopping " + stoppedNode);
    }

    private static void awaitNodeAvailable(RaftKvClient client, Duration timeout)
        throws InterruptedException {
        long deadline = System.nanoTime() + timeout.toNanos();
        ClientCallFailure lastFailure = null;
        while (System.nanoTime() < deadline) {
            try {
                client.status();
                return;
            } catch (ClientCallFailure unavailable) {
                lastFailure = unavailable;
                Thread.sleep(100);
            }
        }
        throw new IllegalStateException("Restarted node did not become available", lastFailure);
    }

    private static void runClient(int clientIndex, RaftKvClient client,
                                  Collection<HistoryOperation> history,
                                  Collection<FailedOperation> failedOperations,
                                  Map<String, FailureDetail> unknownDetailsById,
                                  Map<ClientCallFailure.Category, LongAdder> unknownByCause,
                                  Map<ClientCallFailure.Category, LongAdder> failuresByCause,
                                  String runId,
                                  Map<String, LongAdder> operationCounts,
                                  Map<String, String> observedValues,
                                  LongAdder acknowledgedWrites, AtomicBoolean running,
                                  CountDownLatch startGate, long startNanos,
                                  long deadlineNanos, long seed) {
        try {
            startGate.await();
            Random random = new Random(seed ^ (0x9e3779b97f4a7c15L * (clientIndex + 1L)));
            String clientId = "chaos-client-" + runId + "-" + clientIndex;
            long sequence = 0;
            long operationId = 0;
            while (running.get() && System.nanoTime() < deadlineNanos) {
                operationId++;
                String key = KEYS.get(random.nextInt(KEYS.size()));
                int choice = random.nextInt(100);
                HistoryOperation.Type type = choice < 45
                    ? HistoryOperation.Type.GET
                    : choice < 82 ? HistoryOperation.Type.PUT
                    : HistoryOperation.Type.CAS;
                long writeSequence = type == HistoryOperation.Type.GET ? 0 : ++sequence;
                String value = type == HistoryOperation.Type.PUT || type == HistoryOperation.Type.CAS
                    ? clientId + "-" + writeSequence + "-" + random.nextInt(1_000_000)
                    : null;
                String expected = type == HistoryOperation.Type.CAS
                    ? (random.nextBoolean() ? observedValues.get(key)
                        : "unmatched-" + random.nextInt(1_000_000))
                    : null;
                long invoke = elapsed(startNanos);
                String id = clientId + "-" + operationId;
                operationCounts.computeIfAbsent(type.name(), ignored -> new LongAdder()).increment();
                try {
                    ClientResponse response = switch (type) {
                        case GET -> client.get(key);
                        case PUT -> client.put(clientId, writeSequence, key, value);
                        case CAS -> client.cas(clientId, writeSequence, key, expected, value);
                        case DELETE -> client.delete(clientId, writeSequence, key);
                    };
                    long returned = elapsed(startNanos);
                    if (response.status() == ClientResponse.Status.INVALID_ARGUMENT) {
                        failedOperations.add(new FailedOperation(id, clientId, writeSequence,
                            type, key, expected, value, invoke, returned,
                            ClientCallFailure.Category.OTHER));
                        failuresByCause.get(ClientCallFailure.Category.OTHER).increment();
                    } else {
                        requireOk(response, type + " " + key);
                        HistoryOperation.Result result = switch (type) {
                            case GET -> HistoryOperation.Result.read(response.value());
                            case PUT, DELETE -> HistoryOperation.Result.writeOk();
                            case CAS -> HistoryOperation.Result.cas(
                                response.casSuccess(), response.value());
                        };
                        history.add(HistoryOperation.completed(id, clientId, writeSequence,
                            type, key, expected, value, invoke, returned, result));
                        if (type != HistoryOperation.Type.GET) acknowledgedWrites.increment();
                        if (type == HistoryOperation.Type.PUT) observedValues.put(key, value);
                        else if (type == HistoryOperation.Type.GET
                            || type == HistoryOperation.Type.CAS) {
                            observedValues.put(key, response.value());
                        }
                    }
                } catch (ClientCallFailure error) {
                    long observedAt = Math.max(invoke, elapsed(startNanos));
                    if (error.outcomeUnknown()) {
                        history.add(HistoryOperation.outcomeUnknown(id, clientId, writeSequence,
                            type, key, expected, value, invoke, observedAt));
                        unknownDetailsById.put(id,
                            new FailureDetail(error.category(), error.diagnostic()));
                        unknownByCause.get(error.category()).increment();
                    } else {
                        failedOperations.add(new FailedOperation(id, clientId, writeSequence,
                            type, key, expected, value, invoke, observedAt, error.category()));
                        failuresByCause.get(error.category()).increment();
                    }
                }
                Thread.sleep(800 + random.nextInt(1_201));
            }
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
        }
    }

    private static void recordFinalReads(RaftKvClient client, Collection<HistoryOperation> history,
                                         Map<String, LongAdder> operationCounts,
                                         long startNanos,
                                         Collection<FailedOperation> failedOperations,
                                         Map<String, FailureDetail> unknownDetailsById,
                                         Map<ClientCallFailure.Category, LongAdder> unknownByCause,
                                         Map<ClientCallFailure.Category, LongAdder> failuresByCause,
                                         AtomicBoolean allReadsSucceeded, String runId) {
        long sequence = 0;
        for (String key : KEYS) {
            long invoke = elapsed(startNanos);
            String id = "final-" + runId + "-" + key;
            operationCounts.computeIfAbsent("GET", ignored -> new LongAdder()).increment();
            try {
                ClientResponse response = client.get(key);
                long returned = elapsed(startNanos);
                if (response.status() == ClientResponse.Status.INVALID_ARGUMENT) {
                    failedOperations.add(new FailedOperation(id, "chaos-final-reader-" + runId,
                        sequence++, HistoryOperation.Type.GET, key, null, null, invoke, returned,
                        ClientCallFailure.Category.OTHER));
                    failuresByCause.get(ClientCallFailure.Category.OTHER).increment();
                    allReadsSucceeded.set(false);
                    continue;
                }
                requireOk(response, "final GET " + key);
                history.add(HistoryOperation.completed(
                    id, "chaos-final-reader-" + runId, sequence++,
                    HistoryOperation.Type.GET, key, null, null, invoke, returned,
                    HistoryOperation.Result.read(response.value())));
            } catch (ClientCallFailure error) {
                long observedAt = Math.max(invoke, elapsed(startNanos));
                allReadsSucceeded.set(false);
                if (error.outcomeUnknown()) {
                    history.add(HistoryOperation.outcomeUnknown(id,
                        "chaos-final-reader-" + runId, sequence++,
                        HistoryOperation.Type.GET, key, null, null, invoke, observedAt));
                    unknownDetailsById.put(id,
                        new FailureDetail(error.category(), error.diagnostic()));
                    unknownByCause.get(error.category()).increment();
                } else {
                    failedOperations.add(new FailedOperation(id,
                        "chaos-final-reader-" + runId, sequence++,
                        HistoryOperation.Type.GET, key, null, null, invoke, observedAt,
                        error.category()));
                    failuresByCause.get(error.category()).increment();
                }
                System.err.println("Final read failed for " + key + ": " + error.getMessage());
            }
        }
    }

    private static void awaitLeader(StatusClients clients, Duration timeout) throws Exception {
        long deadline = System.nanoTime() + timeout.toNanos();
        String stableLeader = null;
        int stableObservations = 0;
        Map<String, String> lastObservation = Map.of();
        while (System.nanoTime() < deadline) {
            Map<String, ClientResponse> responses = new LinkedHashMap<>();
            Map<String, String> observation = new LinkedHashMap<>();
            for (Map.Entry<String, RaftKvClient> entry : clients.clients().entrySet()) {
                try {
                    ClientResponse status = entry.getValue().status();
                    responses.put(entry.getKey(), status);
                    observation.put(entry.getKey(), String.format(
                        "nodeId=%s status=%s role=%s term=%d leaderId=%s commit=%d applied=%d",
                        status.nodeId(), status.status(), status.role(), status.term(),
                        status.leaderId(), status.commitIndex(), status.lastApplied()));
                } catch (RuntimeException error) {
                    observation.put(entry.getKey(), "RPC_ERROR " + error);
                }
            }
            lastObservation = Map.copyOf(observation);
            List<ClientResponse> leaders = responses.values().stream()
                .filter(status -> "LEADER".equals(status.role())).toList();
            if (responses.size() == NODE_IDS.size() && leaders.size() == 1) {
                ClientResponse leader = leaders.get(0);
                boolean converged = responses.values().stream().allMatch(status ->
                    status.status() == ClientResponse.Status.OK
                        && status.term() == leader.term()
                        && leader.nodeId().equals(status.leaderId()));
                String leaderObservation = leader.nodeId() + ":" + leader.term();
                if (converged && leaderObservation.equals(stableLeader)) stableObservations++;
                else if (converged) stableObservations = 1;
                else stableObservations = 0;
                stableLeader = converged ? leaderObservation : null;
                if (stableObservations >= 3) return;
            } else {
                stableLeader = null;
                stableObservations = 0;
            }
            Thread.sleep(100);
        }
        System.err.println("LEADER_DISCOVERY_TIMEOUT timeout=" + timeout
            + " last_observation=" + lastObservation);
        throw new IllegalStateException("No stable three-node leader found within " + timeout
            + "; last observation: " + lastObservation);
    }

    static List<String> acceptanceFailures(LinearizabilityChecker.CheckResult check,
                                           boolean finalReadsComplete,
                                           long acknowledgedWrites,
                                           long minimumAcknowledgedWrites,
                                           Map<FaultType, Long> eventCounts,
                                           long totalEvents, long minimumEvents,
                                           Profile profile, Duration duration) {
        List<String> failures = new ArrayList<>();
        if (check.outcome() == LinearizabilityChecker.Outcome.NON_LINEARIZABLE) {
            failures.add("history is not linearizable");
        } else if (check.outcome() == LinearizabilityChecker.Outcome.INCONCLUSIVE) {
            failures.add("history check was inconclusive within its time/state budget");
        }
        if (!finalReadsComplete) failures.add("not all post-heal reads succeeded");
        if (acknowledgedWrites < minimumAcknowledgedWrites) {
            failures.add("acknowledged writes " + acknowledgedWrites + " below minimum "
                + minimumAcknowledgedWrites);
        }
        for (FaultType type : FaultType.values()) {
            if (eventCounts.getOrDefault(type, 0L) == 0) {
                failures.add("no completed " + type + " nemesis event");
            }
        }
        if (profile == Profile.STRESS) {
            if (totalEvents < minimumEvents) {
                failures.add("completed nemesis events " + totalEvents
                    + " below minimum " + minimumEvents);
            }
        } else {
            long scheduled = standardScheduledEvents(duration);
            long perTypeMinimum = (scheduled + FaultType.values().length - 1L)
                / FaultType.values().length;
            for (FaultType type : FaultType.values()) {
                long completed = eventCounts.getOrDefault(type, 0L);
                if (completed < perTypeMinimum) {
                    failures.add(type + " completed " + completed
                        + " below standard-profile minimum " + perTypeMinimum);
                }
            }
            long completionMinimum = (scheduled * 80L + 99L) / 100L;
            if (totalEvents < completionMinimum) {
                failures.add("completed nemesis events " + totalEvents
                    + " below standard-profile 80% scheduled minimum "
                    + completionMinimum + " (scheduled " + scheduled + ")");
            }
        }
        return List.copyOf(failures);
    }

    static long standardScheduledEvents(Duration duration) {
        return Math.max(1L, duration.toMillis() / 30_000L);
    }

    static void requireUniqueWriteValues(Collection<HistoryOperation> history) {
        Map<String, String> requestByValue = new HashMap<>();
        for (HistoryOperation operation : history) {
            if (operation.type() != HistoryOperation.Type.PUT
                && operation.type() != HistoryOperation.Type.CAS) {
                continue;
            }
            String request = operation.clientId() + "\u0000" + operation.sequence();
            String previous = requestByValue.putIfAbsent(operation.value(), request);
            if (previous != null && !previous.equals(request)) {
                throw new IllegalStateException("Write value is reused by distinct requests: "
                    + operation.value());
            }
        }
    }

    static void requireConfiguredNodeAddresses(Map<String, String> actualAddresses) {
        if (!CONFIGURED_NODE_ADDRESSES.equals(actualAddresses)) {
            throw new IllegalStateException("Docker node addresses differ from configured peers; "
                + "expected=" + CONFIGURED_NODE_ADDRESSES + ", actual=" + actualAddresses);
        }
    }

    private static void requireOk(ClientResponse response, String operation) {
        if (response.status() != ClientResponse.Status.OK) {
            throw new IllegalStateException(operation + " returned " + response.status());
        }
    }

    private static long elapsed(long startNanos) {
        return Math.max(0, TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startNanos));
    }

    static Map<FaultType, Long> countEvents(Iterable<ChaosEvent> events) {
        Map<FaultType, Long> counts = new EnumMap<>(FaultType.class);
        for (FaultType type : FaultType.values()) counts.put(type, 0L);
        for (ChaosEvent event : events) {
            if (event.result().equals("completed")) {
                counts.compute(event.type(), (ignored, count) -> count + 1);
            }
        }
        return counts;
    }

    private static Map<ClientCallFailure.Category, Long> snapshotCounts(
        Map<ClientCallFailure.Category, LongAdder> counters) {
        Map<ClientCallFailure.Category, Long> counts =
            new EnumMap<>(ClientCallFailure.Category.class);
        counters.forEach((category, count) -> counts.put(category, count.sum()));
        return counts;
    }

    static void writeHistory(Path path, Collection<HistoryOperation> input,
                             Collection<FailedOperation> failedInput,
                             Map<String, FailureDetail> unknownDetailsById)
        throws IOException {
        List<HistoryOperation> history = new ArrayList<>(input);
        history.sort(java.util.Comparator.comparingLong(HistoryOperation::invokeTime)
            .thenComparing(HistoryOperation::id));
        List<FailedOperation> failures = new ArrayList<>(failedInput);
        failures.sort(java.util.Comparator.comparingLong(FailedOperation::invokeTime)
            .thenComparing(FailedOperation::id));
        try (var writer = Files.newBufferedWriter(path, StandardCharsets.UTF_8)) {
            writer.write("id,client_id,sequence,op,key,expected,value,invoke_ms,return_ms,"
                + "timeout_observed_ms,outcome,value_result,cas_success,failure_cause,"
                + "exception_class,grpc_status,grpc_status_description,root_cause_class,"
                + "cause_chain");
            writer.newLine();
            for (HistoryOperation operation : history) {
                HistoryOperation.Result result = operation.result();
                writeCsvRow(writer, List.of(
                    operation.id(), operation.clientId(), Long.toString(operation.sequence()),
                    operation.type().name(), operation.key(), nullToEmpty(operation.expected()),
                    nullToEmpty(operation.value()), Long.toString(operation.invokeTime()),
                    nullableLong(operation.returnTime()),
                    nullableLong(operation.timeoutObservedAt()),
                    operation.outcomeUnknown() ? "unknown" : "completed",
                    result == null ? "" : nullToEmpty(result.value()),
                    result == null || result.casSuccess() == null
                        ? "" : result.casSuccess().toString(),
                    operation.outcomeUnknown()
                        ? unknownDetailsById.getOrDefault(operation.id(),
                            FailureDetail.other()).category().name() : "",
                    operation.outcomeUnknown()
                        ? unknownDetailsById.getOrDefault(operation.id(),
                            FailureDetail.other()).diagnostic().exceptionClass() : "",
                    operation.outcomeUnknown()
                        ? unknownDetailsById.getOrDefault(operation.id(),
                            FailureDetail.other()).diagnostic().grpcStatusCode() : "",
                    operation.outcomeUnknown()
                        ? unknownDetailsById.getOrDefault(operation.id(),
                            FailureDetail.other()).diagnostic().grpcStatusDescription() : "",
                    operation.outcomeUnknown()
                        ? unknownDetailsById.getOrDefault(operation.id(),
                            FailureDetail.other()).diagnostic().rootCauseClass() : "",
                    operation.outcomeUnknown()
                        ? unknownDetailsById.getOrDefault(operation.id(),
                            FailureDetail.other()).diagnostic().causeChain() : ""));
            }
            for (FailedOperation failure : failures) {
                writeCsvRow(writer, List.of(
                    failure.id(), failure.clientId(), Long.toString(failure.sequence()),
                    failure.type().name(), failure.key(), nullToEmpty(failure.expected()),
                    nullToEmpty(failure.value()), Long.toString(failure.invokeTime()),
                    Long.toString(failure.failedAt()), "", "failed", "", "",
                    failure.category().name(), "", "", "", "", ""));
            }
        }
    }

    private static void writeEvents(Path path, Iterable<ChaosEvent> events) throws IOException {
        try (var writer = Files.newBufferedWriter(path, StandardCharsets.UTF_8)) {
            writer.write("started_ms,finished_ms,action,target,result");
            writer.newLine();
            for (ChaosEvent event : events) {
                writeCsvRow(writer, List.of(Long.toString(event.startedMs()),
                    Long.toString(event.finishedMs()), event.type().name(),
                    event.target(), event.result()));
            }
        }
    }

    private static void writeReport(Path path, Config config, Instant startedAt,
                                    long actualDurationMillis,
                                    Collection<HistoryOperation> history,
                                    Map<String, LongAdder> operationCounts,
                                    long acknowledgedWrites, long minimumAcknowledgedWrites,
                                    Collection<FailedOperation> failedOperations,
                                    long unknownOutcomes, double unknownPercent,
                                    Map<ClientCallFailure.Category, Long> unknownByCause,
                                    Map<ClientCallFailure.Category, Long> failuresByCause,
                                    Map<String, FailureDetail> unknownDetailsById,
                                    long restartedNodes, boolean finalReadsComplete,
                                    LinearizabilityChecker.TieredCheckResult tieredCheck,
                                    Collection<ChaosEvent> events,
                                    Map<FaultType, Long> eventCounts,
                                    String historyFile, String eventsFile,
                                    List<String> acceptanceFailures,
                                    boolean localReadProbeDetected) throws IOException {
        LinearizabilityChecker.CheckResult check = tieredCheck.result();
        long completed = history.stream().filter(operation -> !operation.outcomeUnknown()).count();
        long unknown = unknownOutcomes;
        long definiteFailures = failedOperations.size();
        long attemptedOperations = history.size() + definiteFailures;
        long completedEvents = eventCounts.values().stream().mapToLong(Long::longValue).sum();
        long incompleteEvents = events.size() - completedEvents;
        StringBuilder report = new StringBuilder();
        report.append("# RaftKV Chaos Run\n\n")
            .append("- Started: ").append(startedAt).append('\n')
            .append("- Requested duration: ").append(config.durationText()).append('\n')
            .append("- Nemesis profile: ").append(config.profile()).append('\n')
            .append("- Mutation: ").append(config.mutation()).append('\n')
            .append("- Local-read mutation stale-read probe: ")
            .append(config.mutation().equals("local-read")
                ? (localReadProbeDetected ? "detected" : "not detected") : "not run")
            .append('\n')
            .append("- Actual chaos duration: ").append(actualDurationMillis).append(" ms\n")
            .append("- Seed: ").append(config.seed()).append('\n')
            .append("- Nodes: 3 (n1, n2, n3); concurrent clients: ")
            .append(CLIENT_COUNT).append("; keys: ").append(KEYS.size()).append('\n')
            .append("- Acknowledged writes: ").append(acknowledgedWrites).append('\n')
            .append("- Minimum acknowledged writes required: ")
            .append(minimumAcknowledgedWrites).append('\n')
            .append("- Client operations: ").append(attemptedOperations).append(" total (")
            .append(completed).append(" completed, ").append(unknown)
            .append(" unknown, ").append(definiteFailures).append(" definitely failed)\n")
            .append("- Unknown outcomes: ").append(unknown).append(" (")
            .append(String.format(Locale.ROOT, "%.2f", unknownPercent))
            .append("% of attempted operations)\n")
            .append("- Unknown outcomes by cause:\n");
        for (ClientCallFailure.Category category : ClientCallFailure.Category.values()) {
            report.append("  - ").append(category).append(": ")
                .append(unknownByCause.getOrDefault(category, 0L)).append('\n');
        }
        Map<String, Long> otherUnknownDiagnostics = new java.util.TreeMap<>();
        unknownDetailsById.values().stream()
            .filter(detail -> detail.category() == ClientCallFailure.Category.OTHER)
            .forEach(detail -> {
                ClientCallFailure.Diagnostic diagnostic = detail.diagnostic();
                String label = diagnostic.exceptionClass() + " | "
                    + diagnostic.grpcStatusCode() + " | description="
                    + diagnostic.grpcStatusDescription() + " | root="
                    + diagnostic.rootCauseClass() + " | causes=" + diagnostic.causeChain();
                otherUnknownDiagnostics.merge(label, 1L, Long::sum);
            });
        report.append("- OTHER unknowns by exception class / gRPC status description / cause chain:\n");
        if (otherUnknownDiagnostics.isEmpty()) {
            report.append("  - none\n");
        } else {
            otherUnknownDiagnostics.forEach((label, count) ->
                report.append("  - ").append(label).append(": ")
                    .append(count).append(" (ambiguous; could have applied)\n"));
        }
        report.append("- Definitely failed operations by cause:\n");
        for (ClientCallFailure.Category category : ClientCallFailure.Category.values()) {
            report.append("  - ").append(category).append(": ")
                .append(failuresByCause.getOrDefault(category, 0L)).append('\n');
        }
        report
            .append("- Final post-heal reads: ").append(finalReadsComplete ? "8/8 passed" : "incomplete")
            .append('\n')
            .append("- Acknowledged writes lost: ")
            .append(acceptanceFailures.isEmpty() ? "0"
                : "not established (run failed acceptance)")
            .append(" (history checker and post-heal reads)\n")
            .append("- Linearizability checker scope: ")
            .append(config.mutation().equals("local-read")
                ? "the deterministic failover/read probe; random workload operations were recorded "
                    + "but excluded after isolating the mutation witness"
                : "the complete recorded history")
            .append('\n')
            .append("- Workload write values: unique across distinct requests (asserted)\n")
            .append("- Linearizability-checker inputs: ").append(check.operationCount())
            .append(" operations in the deciding tier; original history size: ")
            .append(tieredCheck.originalOperationCount())
            .append("; unobserved unknown writes removed in tier 1: ")
            .append(tieredCheck.removedUnknownWrites())
            .append("; tier 1 result: ").append(tieredCheck.reducedOutcome())
            .append(" after ").append(tieredCheck.reducedExploredStates())
            .append(" states; deciding tier: ").append(tieredCheck.tier())
            .append(". Definite failures were excluded because they were known not to apply.\n")
            .append("- Linearizability: ").append(check.outcome())
            .append("; histories submitted: 1; violations: ")
            .append(check.outcome() == LinearizabilityChecker.Outcome.NON_LINEARIZABLE ? 1 : 0)
            .append("; inconclusive: ")
            .append(check.outcome() == LinearizabilityChecker.Outcome.INCONCLUSIVE ? 1 : 0)
            .append("; partitions: ").append(check.keyPartitions())
            .append("; explored states: ").append(check.exploredStates())
            .append("; limits: 4096 operations/key, 25000 states, 10 seconds\n")
            .append("- Nemesis events: ").append(completedEvents).append(" completed, ")
            .append(events.size()).append(" recorded (").append(incompleteEvents)
            .append(" incomplete");
        if (config.profile() == Profile.STRESS) {
            report.append("; required completed minimum: ").append(config.minimumEvents());
        } else {
            long scheduled = standardScheduledEvents(config.duration());
            long perType = (scheduled + FaultType.values().length - 1L)
                / FaultType.values().length;
            long completionMinimum = (scheduled * 80L + 99L) / 100L;
            report.append("; standard schedule: ").append(scheduled)
                .append(" nominal events, ").append(perType)
                .append(" minimum/type, ").append(completionMinimum)
                .append(" minimum completions (80%)");
        }
        report.append(")\n")
            .append("- Nodes restarted: ").append(restartedNodes).append('\n')
            .append("- Nemesis action counts:\n");
        for (FaultType type : FaultType.values()) {
            report.append("  - ").append(type).append(": ")
                .append(eventCounts.getOrDefault(type, 0L)).append('\n');
        }
        report.append("- Operation counts:\n");
        operationCounts.entrySet().stream().sorted(Map.Entry.comparingByKey())
            .forEach(entry -> report.append("  - ").append(entry.getKey()).append(": ")
                .append(entry.getValue().sum()).append('\n'));
        report.append("- Acceptance failures:\n");
        if (acceptanceFailures.isEmpty()) {
            report.append("  - none\n");
        } else {
            acceptanceFailures.forEach(failure ->
                report.append("  - ").append(failure).append('\n'));
        }
        report.append("- Events recorded: ").append(events.size()).append(" (")
            .append(completedEvents).append(" completed, ")
            .append(incompleteEvents).append(" incomplete)")
            .append('\n')
            .append("- Result: ").append(acceptanceFailures.isEmpty() ? "PASS" : "FAIL").append('\n')
            .append("- History CSV: [").append(historyFile).append("](./")
            .append(historyFile).append(")\n")
            .append("- Nemesis CSV: [").append(eventsFile).append("](./")
            .append(eventsFile).append(")\n");
        Files.writeString(path, report, StandardCharsets.UTF_8);
    }

    private static void writeCsvRow(java.io.BufferedWriter writer, List<String> fields)
        throws IOException {
        for (int i = 0; i < fields.size(); i++) {
            if (i > 0) writer.write(',');
            String field = fields.get(i);
            writer.write('"');
            writer.write(field.replace("\"", "\"\""));
            writer.write('"');
        }
        writer.newLine();
    }

    private static String nullToEmpty(String value) {
        return value == null ? "" : value;
    }

    private static String nullableLong(Long value) {
        return value == null ? "" : value.toString();
    }

    private static String safeLabel(String value) {
        return value.replaceAll("[^A-Za-z0-9-]", "");
    }

    record ChaosEvent(long startedMs, long finishedMs, FaultType type,
                      String target, String result) {}

    record FailedOperation(String id, String clientId, long sequence,
                           HistoryOperation.Type type, String key, String expected,
                           String value, long invokeTime, long failedAt,
                           ClientCallFailure.Category category) {}

    record FailureDetail(ClientCallFailure.Category category,
                         ClientCallFailure.Diagnostic diagnostic) {
        static FailureDetail other() {
            return new FailureDetail(ClientCallFailure.Category.OTHER,
                ClientCallFailure.Diagnostic.from(null));
        }
    }

    enum FaultType {
        KILL_RESTART, PAUSE_RESUME, PARTITION_HEAL, LATENCY, PACKET_LOSS, RESTART_ALL
    }

    enum Profile { STRESS, STANDARD }

    record Config(Duration duration, String durationText, String project,
                  long seed, long minimumEvents, String reportLabel, String mutation,
                  Profile profile) {
        static Config parse(String[] args) {
            String durationValue = null;
            String project = "raftkv-chaos";
            String reportLabel = null;
            String mutation = "none";
            Profile profile = Profile.STRESS;
            long seed = DEFAULT_SEED;
            Long requestedMinimum = null;
            for (int i = 0; i < args.length; i++) {
                switch (args[i]) {
                    case "--duration" -> durationValue = requireValue(args, ++i, "--duration");
                    case "--project" -> project = requireValue(args, ++i, "--project");
                    case "--report-label" -> reportLabel =
                        requireValue(args, ++i, "--report-label");
                    case "--mutation" -> mutation = requireValue(args, ++i, "--mutation");
                    case "--profile" -> profile = parseProfile(
                        requireValue(args, ++i, "--profile"));
                    case "--seed" -> seed = Long.parseLong(requireValue(args, ++i, "--seed"));
                    case "--min-events" -> requestedMinimum =
                        Long.parseLong(requireValue(args, ++i, "--min-events"));
                    default -> throw new IllegalArgumentException("Unknown argument: " + args[i]);
                }
            }
            if (durationValue == null) {
                throw new IllegalArgumentException("usage: --duration <time> [--project name]");
            }
            Duration duration = parseDuration(durationValue);
            if (duration.isZero() || duration.isNegative()) {
                throw new IllegalArgumentException("duration must be positive");
            }
            if (!project.matches("[A-Za-z0-9][A-Za-z0-9_-]*")) {
                throw new IllegalArgumentException("invalid Compose project name: " + project);
            }
            if (!mutation.equals("none") && !mutation.equals("local-read")) {
                throw new IllegalArgumentException("unsupported mutation: " + mutation);
            }
            if (reportLabel == null) {
                reportLabel = mutation.equals("none")
                    ? "phase7d-chaos-" + profile.name().toLowerCase(Locale.ROOT) + "-"
                        + safeLabel(durationValue)
                    : "phase7d-chaos-mutated-" + mutation;
            }
            if (!reportLabel.matches("[A-Za-z0-9][A-Za-z0-9_-]*")) {
                throw new IllegalArgumentException("invalid report label: " + reportLabel);
            }
            long minimumEvents = requestedMinimum != null ? requestedMinimum
                : duration.compareTo(Duration.ofMinutes(1)) > 0 ? 200
                    : FaultType.values().length;
            if (minimumEvents < 1) {
                throw new IllegalArgumentException("minimum event count must be positive");
            }
            return new Config(duration, durationValue, project, seed, minimumEvents,
                reportLabel, mutation, profile);
        }

        private static Profile parseProfile(String value) {
            return switch (value) {
                case "stress" -> Profile.STRESS;
                case "standard" -> Profile.STANDARD;
                default -> throw new IllegalArgumentException("unsupported profile: " + value);
            };
        }

        long minimumAcknowledgedWrites() {
            return Math.max(20, (duration.toSeconds() + 1) / 2);
        }

        private static String requireValue(String[] args, int index, String option) {
            if (index >= args.length) throw new IllegalArgumentException("missing value for " + option);
            return args[index];
        }

        static Duration parseDuration(String text) {
            if (!text.matches("[1-9][0-9]*[smh]")) {
                throw new IllegalArgumentException("duration must look like 30s, 5m or 2h");
            }
            long amount = Long.parseLong(text.substring(0, text.length() - 1));
            return switch (text.charAt(text.length() - 1)) {
                case 's' -> Duration.ofSeconds(amount);
                case 'm' -> Duration.ofMinutes(amount);
                case 'h' -> Duration.ofHours(amount);
                default -> throw new IllegalArgumentException("unsupported duration unit");
            };
        }
    }

    static List<String> dockerNetworkConnectCommand(String network, String container,
                                                    String address, String alias) {
        return List.of("docker", "network", "connect", "--ip", address,
            "--alias", alias, network, container);
    }

    static String dockerInspectAddressTemplate(String network) {
        return "{{with index .NetworkSettings.Networks `" + network
            + "`}}{{.IPAddress}}{{end}}";
    }

    private static final class StatusClients implements AutoCloseable {
        private final Map<String, RaftKvClient> clients = new LinkedHashMap<>();

        private StatusClients(Map<String, String> targets) {
            targets.forEach((id, target) -> clients.put(id, new RaftKvClient(
                Map.of(id, target), Duration.ofMillis(500), 1)));
        }

        private Map<String, RaftKvClient> clients() {
            return clients;
        }

        @Override
        public void close() {
            clients.values().forEach(RaftKvClient::close);
        }
    }

    interface FaultActions {
        String container(String node) throws Exception;
        void kill(String container) throws Exception;
        void start(String container) throws Exception;
        void pause(String container) throws Exception;
        void unpause(String container) throws Exception;
        void disconnect(String container) throws Exception;
        void connect(String container) throws Exception;
        void setNetem(String container, String... rule) throws Exception;
        void clearNetem(String container) throws Exception;
        void restartAll() throws Exception;
    }

    @FunctionalInterface
    interface FaultDelay {
        void await(long millis) throws InterruptedException;
    }

    static final class Nemesis implements AutoCloseable {
        private static final long MIN_FAULT_MILLIS = 250;
        private static final long FAULT_VARIANCE_MILLIS = 351;
        private final FaultActions docker;
        private final ConcurrentLinkedQueue<ChaosEvent> events;
        private final long startNanos;
        private final long deadlineNanos;
        private final Random random;
        private final Profile profile;
        private final FaultDelay faultDelay;
        private final AtomicBoolean running = new AtomicBoolean();
        private final Set<String> paused = ConcurrentHashMap.newKeySet();
        private final Set<String> killed = ConcurrentHashMap.newKeySet();
        private final Set<String> disconnected = ConcurrentHashMap.newKeySet();
        private final Set<String> impaired = ConcurrentHashMap.newKeySet();
        private final java.util.concurrent.atomic.AtomicReference<Throwable> failure =
            new java.util.concurrent.atomic.AtomicReference<>();
        private Thread thread;
        private List<FaultType> cycle;
        private int cycleIndex;

        Nemesis(FaultActions docker, ConcurrentLinkedQueue<ChaosEvent> events,
                long startNanos, long deadlineNanos, long seed, Profile profile) {
            this(docker, events, startNanos, deadlineNanos, seed, profile, Thread::sleep);
        }

        Nemesis(FaultActions docker, ConcurrentLinkedQueue<ChaosEvent> events,
                long startNanos, long deadlineNanos, long seed, Profile profile,
                FaultDelay faultDelay) {
            this.docker = docker;
            this.events = events;
            this.startNanos = startNanos;
            this.deadlineNanos = deadlineNanos;
            this.random = new Random(seed ^ 0x6a09e667f3bcc909L);
            this.profile = profile;
            this.faultDelay = faultDelay;
        }

        private void start() {
            if (!running.compareAndSet(false, true)) {
                throw new IllegalStateException("nemesis already started");
            }
            thread = new Thread(this::run, "raftkv-chaos-nemesis");
            thread.setDaemon(false);
            thread.start();
        }

        private void run() {
            try {
                while (running.get() && System.nanoTime() < deadlineNanos) {
                    FaultType type = nextType();
                    String target = type == FaultType.RESTART_ALL
                        ? "n1,n2,n3" : NODE_IDS.get(random.nextInt(NODE_IDS.size()));
                    perform(type, target);
                    Thread.sleep(profile == Profile.STANDARD
                        ? 10_000 + random.nextInt(10_001)
                        : 200 + random.nextInt(601));
                }
            } catch (InterruptedException interrupted) {
                if (running.get()) failure.compareAndSet(null, interrupted);
                Thread.currentThread().interrupt();
            } catch (Throwable error) {
                failure.compareAndSet(null, error);
                running.set(false);
            } finally {
                running.set(false);
                restoreAll();
            }
        }

        private FaultType nextType() {
            if (cycle == null || cycleIndex == cycle.size()) {
                cycle = new ArrayList<>(List.of(FaultType.values()));
                Collections.shuffle(cycle, random);
                cycleIndex = 0;
            }
            return cycle.get(cycleIndex++);
        }

        void perform(FaultType type, String target) throws InterruptedException {
            long started = elapsed(startNanos);
            String result = "completed";
            try {
                switch (type) {
                    case KILL_RESTART -> killAndRestart(target);
                    case PAUSE_RESUME -> pauseAndResume(target);
                    case PARTITION_HEAL -> partitionAndHeal(target);
                    case LATENCY -> impairAndHeal(target, "delay", "120ms", "30ms");
                    case PACKET_LOSS -> impairAndHeal(target, "loss", "8%");
                    case RESTART_ALL -> restartAll();
                }
            } catch (InterruptedException interrupted) {
                result = "interrupted";
                throw interrupted;
            } catch (Exception error) {
                result = "failed: " + error.getMessage();
                throw new IllegalStateException(type + " failed for " + target, error);
            } finally {
                events.add(new ChaosEvent(started, elapsed(startNanos), type, target, result));
            }
        }

        void killAndRestart(String node) throws Exception {
            String container = docker.container(node);
            killed.add(container);
            try {
                docker.kill(container);
                faultDelay();
            } finally {
                if (killed.contains(container)) {
                    docker.start(container);
                    killed.remove(container);
                }
            }
        }

        void pauseAndResume(String node) throws Exception {
            String container = docker.container(node);
            paused.add(container);
            try {
                docker.pause(container);
                faultDelay();
            } finally {
                if (paused.contains(container)) {
                    docker.unpause(container);
                    paused.remove(container);
                }
            }
        }

        void partitionAndHeal(String node) throws Exception {
            String container = docker.container(node);
            disconnected.add(container);
            try {
                docker.disconnect(container);
                faultDelay();
            } finally {
                if (disconnected.contains(container)) {
                    docker.connect(container);
                    disconnected.remove(container);
                }
            }
        }

        void impairAndHeal(String node, String... impairment) throws Exception {
            String container = docker.container(node);
            impaired.add(container);
            try {
                docker.setNetem(container, impairment);
                faultDelay();
            } finally {
                if (impaired.contains(container)) {
                    docker.clearNetem(container);
                    impaired.remove(container);
                }
            }
        }

        private void faultDelay() throws InterruptedException {
            long delay = profile == Profile.STANDARD ? 10_000
                : MIN_FAULT_MILLIS + random.nextInt((int) FAULT_VARIANCE_MILLIS);
            faultDelay.await(delay);
        }

        private void restartAll() throws Exception {
            if (profile == Profile.STANDARD) {
                for (String node : NODE_IDS) killAndRestart(node);
            } else {
                docker.restartAll();
            }
        }

        private void stop() throws InterruptedException {
            running.set(false);
            if (thread != null) {
                thread.interrupt();
                thread.join(TimeUnit.SECONDS.toMillis(30));
                if (thread.isAlive()) throw new IllegalStateException("nemesis did not stop");
            }
            restoreAll();
        }

        private void throwIfFailed() {
            Throwable error = failure.get();
            if (error != null) throw new IllegalStateException("nemesis worker failed", error);
        }

        void restoreAll() {
            for (String container : Set.copyOf(paused)) {
                try {
                    docker.unpause(container);
                    paused.remove(container);
                } catch (Exception error) {
                    failure.compareAndSet(null, error);
                }
            }
            for (String container : Set.copyOf(killed)) {
                try {
                    docker.start(container);
                    killed.remove(container);
                } catch (Exception error) {
                    failure.compareAndSet(null, error);
                }
            }
            for (String container : Set.copyOf(disconnected)) {
                try {
                    docker.connect(container);
                    disconnected.remove(container);
                } catch (Exception error) {
                    failure.compareAndSet(null, error);
                }
            }
            for (String container : Set.copyOf(impaired)) {
                try {
                    docker.clearNetem(container);
                    impaired.remove(container);
                } catch (Exception error) {
                    failure.compareAndSet(null, error);
                }
            }
        }

        @Override
        public void close() throws InterruptedException {
            stop();
        }
    }

    private static final class DockerControl implements FaultActions {
        private final Path root;
        private final List<String> compose;
        private final Map<String, String> containers = new ConcurrentHashMap<>();
        private final Map<String, String> aliasesByContainer = new ConcurrentHashMap<>();
        private final Map<String, String> disconnectedAddresses = new ConcurrentHashMap<>();
        private volatile String network;

        private DockerControl(Path root, String project) {
            this.root = root;
            this.compose = List.of("docker", "compose", "-p", project,
                "-f", "deploy/docker-compose.yml",
                "-f", "chaos/docker-compose.override.yml");
        }

        @Override
        public String container(String node) throws IOException, InterruptedException {
            return containers.computeIfAbsent(node, ignored -> {
                try {
                    String id = execute(append(compose, "ps", "-q", node)).trim();
                    if (id.isEmpty()) throw new IllegalStateException("No container for " + node);
                    aliasesByContainer.put(id, node);
                    return id;
                } catch (IOException | InterruptedException error) {
                    throw new IllegalStateException("Could not locate container for " + node, error);
                }
            });
        }

        @Override
        public void kill(String container) throws IOException, InterruptedException {
            execute(List.of("docker", "kill", "--signal=KILL", container));
        }

        private void stop(String container) throws IOException, InterruptedException {
            execute(List.of("docker", "stop", container));
        }

        @Override
        public void start(String container) throws IOException, InterruptedException {
            String running = execute(List.of("docker", "inspect", "--format",
                "{{.State.Running}}", container)).trim();
            if (!Boolean.parseBoolean(running)) {
                execute(List.of("docker", "start", container));
            }
        }

        @Override
        public void pause(String container) throws IOException, InterruptedException {
            execute(List.of("docker", "pause", container));
        }

        @Override
        public void unpause(String container) throws IOException, InterruptedException {
            String paused = execute(List.of("docker", "inspect", "--format",
                "{{.State.Paused}}", container)).trim();
            if (Boolean.parseBoolean(paused)) {
                execute(List.of("docker", "unpause", container));
            }
        }

        @Override
        public void disconnect(String container) throws IOException, InterruptedException {
            String address = execute(List.of("docker", "inspect", "--format",
                "{{range .NetworkSettings.Networks}}{{.IPAddress}}{{end}}",
                container)).trim();
            if (address.isEmpty()) {
                throw new IOException("No network IPv4 address found for " + container);
            }
            disconnectedAddresses.put(container, address);
            execute(List.of("docker", "network", "disconnect", network(), container));
        }

        @Override
        public void connect(String container) throws IOException, InterruptedException {
            String address = disconnectedAddresses.get(container);
            String alias = aliasesByContainer.get(container);
            if (address == null || alias == null) {
                throw new IllegalStateException(
                    "Missing saved network endpoint for " + container);
            }
            String currentAddress = execute(List.of("docker", "inspect", "--format",
                dockerInspectAddressTemplate(network()), container)).trim();
            if (address.equals(currentAddress)) {
                disconnectedAddresses.remove(container, address);
                return;
            }
            execute(dockerNetworkConnectCommand(network(), container, address, alias));
            disconnectedAddresses.remove(container, address);
        }

        @Override
        public void setNetem(String container, String... rule)
            throws IOException, InterruptedException {
            List<String> command = new ArrayList<>(List.of(
                "docker", "exec", container, "tc", "qdisc", "replace",
                "dev", "eth0", "root", "netem"));
            Collections.addAll(command, rule);
            execute(command);
        }

        @Override
        public void clearNetem(String container) throws IOException, InterruptedException {
            String qdiscs = execute(List.of(
                "docker", "exec", container, "tc", "qdisc", "show", "dev", "eth0"));
            if (!qdiscs.contains("qdisc netem")) return;
            execute(List.of("docker", "exec", container, "tc", "qdisc", "del",
                "dev", "eth0", "root"));
        }

        @Override
        public void restartAll() throws IOException, InterruptedException {
            execute(append(compose, "restart", "n1", "n2", "n3"));
        }

        private String network() throws IOException, InterruptedException {
            if (network == null) {
                String container = container("n1");
                String discovered = execute(List.of("docker", "inspect", "--format",
                    "{{range $name, $_ := .NetworkSettings.Networks}}{{$name}}{{end}}",
                    container)).trim();
                if (discovered.isEmpty()) throw new IllegalStateException("No Compose network found");
                network = discovered;
            }
            return network;
        }

        private void assertNodesAtConfiguredAddresses()
            throws IOException, InterruptedException {
            Map<String, String> actualAddresses = new LinkedHashMap<>();
            for (String node : NODE_IDS) {
                String address = execute(List.of("docker", "inspect", "--format",
                    dockerInspectAddressTemplate(network()), container(node))).trim();
                actualAddresses.put(node, address);
            }
            requireConfiguredNodeAddresses(actualAddresses);
        }

        private String execute(List<String> command) throws IOException, InterruptedException {
            Process process = new ProcessBuilder(command).directory(root.toFile())
                .redirectErrorStream(true).start();
            var outputFuture = java.util.concurrent.CompletableFuture.supplyAsync(() -> {
                try {
                    ByteArrayOutputStream output = new ByteArrayOutputStream();
                    process.getInputStream().transferTo(output);
                    return output.toString(StandardCharsets.UTF_8);
                } catch (IOException error) {
                    throw new java.util.concurrent.CompletionException(error);
                }
            });
            if (!process.waitFor(90, TimeUnit.SECONDS)) {
                process.destroyForcibly();
                throw new IOException("Docker command timed out: " + String.join(" ", command));
            }
            String output;
            try {
                output = outputFuture.get(10, TimeUnit.SECONDS);
            } catch (java.util.concurrent.ExecutionException error) {
                throw new IOException("Could not read Docker command output", error.getCause());
            } catch (java.util.concurrent.TimeoutException error) {
                throw new IOException("Timed out collecting Docker command output", error);
            }
            if (process.exitValue() != 0) {
                throw new IOException("Docker command failed (" + process.exitValue() + "): "
                    + String.join(" ", command) + "\n" + output.trim());
            }
            return output;
        }

        private static List<String> append(List<String> prefix, String... tail) {
            List<String> command = new ArrayList<>(prefix);
            Collections.addAll(command, tail);
            return command;
        }
    }

}
