package io.raftkv.sim;

import io.raftkv.core.CurrentTermCommitPolicy;
import io.raftkv.core.LogEntry;
import io.raftkv.core.LogFreshnessPolicy;
import io.raftkv.core.MessageTypes.RequestVote;
import io.raftkv.core.RaftNode;
import io.raftkv.core.SnapshotStateMachine;
import io.raftkv.core.VoteGrantPolicy;
import io.raftkv.checker.HistoryOperation;
import io.raftkv.checker.LinearizabilityChecker;
import io.raftkv.statemachine.KvCommand;
import io.raftkv.statemachine.KvStateMachine;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Random;
import java.util.Set;
import java.util.OptionalLong;

/** Runs a deterministic Raft simulation and checks safety after every tick and message. */
public final class ElectionSimulation {
    private static final String CLIENT_WRITE_PREFIX = "SIM_WRITE:";
    private static final String CLIENT_PREFIX = "SIM_CLIENT:";
    public static final LinearizabilityChecker.Limits CLIENT_HISTORY_LIMITS =
        new LinearizabilityChecker.Limits(4096, 5_000_000, Duration.ofSeconds(120));
    private static final long FAULTED_WORKLOAD_MILLIS = 6_000;
    private static final long RECOVERY_MILLIS = 1_500;
    private static final int WORKLOAD_TICK_MILLIS = 10;
    private static final long CLIENT_RETRY_MILLIS = 250;
    private static final long CLIENT_TIMEOUT_MILLIS = 2_000;

    private final Map<String, RaftNode> nodes = new LinkedHashMap<>();
    private final Map<String, InMemoryStorage> storages = new LinkedHashMap<>();
    private final Map<String, List<LogEntry>> appliedEntries = new LinkedHashMap<>();
    private final Map<String, SimulationStateMachine> stateMachines = new LinkedHashMap<>();
    private final SimulatedClock clock;
    private final SimulatedTransport transport;
    private final long seed;
    private final SimulationMutation mutation;
    private final boolean longIsolationProbe;
    private final List<String> eventLog = new ArrayList<>();
    private final List<HistoryOperation> clientHistory = new ArrayList<>();
    private final List<ClientCall> clientCalls = new ArrayList<>();
    private final Map<String, Map<Long, LeaderLog>> leaderLogHistory = new HashMap<>();
    private final Map<LeaderTerm, Map<Long, CommittedEntry>> committedAtLeadership =
        new LinkedHashMap<>();
    private final Set<String> invariantViolations = new LinkedHashSet<>();
    private final Map<String, String> unknownWriteProbes = new LinkedHashMap<>();
    private final Map<String, String> longIsolationWriteProbes = new LinkedHashMap<>();
    private Map<String, InvariantState> lastValidatedState = Map.of();
    private boolean workloadStarted;
    private boolean leaderChangeDuringReplication;
    private boolean partitionExercised;
    private boolean clientHistoryChecked;
    private long clientHistoryViolations;
    private LinearizabilityChecker.Limits clientHistoryLimits =
        CLIENT_HISTORY_LIMITS;
    private int requestedWrites;
    private int submittedWrites;
    private int walRecoveries;
    private int snapshotCrashRecoveries;
    private String mutationTargetNode;
    private String isolatedNodeId;
    private long isolatedLeaderTerm;
    private boolean majorityLeaderElectedDuringLongIsolation;
    private String stopAtInvariant;

    public ElectionSimulation(int size, long seed) {
        this(size, seed, SimulationMutation.NONE, false);
    }

    public ElectionSimulation(int size, long seed, SimulationMutation mutation) {
        this(size, seed, mutation, false);
    }

    public ElectionSimulation(int size, long seed, SimulationMutation mutation,
                              boolean longIsolationProbe) {
        this(size, seed, mutation, longIsolationProbe, 0, Map.of());
    }

    ElectionSimulation(int size, long seed, SimulationMutation mutation,
                       boolean longIsolationProbe, long initialTerm,
                       Map<String, List<LogEntry>> initialLogs) {
        this.mutation = Objects.requireNonNull(mutation, "mutation");
        this.longIsolationProbe = longIsolationProbe;
        this.seed = seed;
        this.clock = new SimulatedClock();
        this.transport = new SimulatedTransport(clock, seed);
        Set<String> ids = new LinkedHashSet<>();
        for (int i = 0; i < size; i++) ids.add("N" + i);
        for (String id : ids) {
            InMemoryStorage storage = new InMemoryStorage();
            if (initialTerm > 0) storage.persistTermAndVote(initialTerm, null);
            List<LogEntry> initialLog = initialLogs.get(id);
            if (initialLog != null) storage.replaceLog(initialLog);
            storages.put(id, storage);
            transport.registerStorage(id, storage);
            appliedEntries.put(id, new ArrayList<>());
        }

        for (String id : ids) nodes.put(id, createNode(id, storages.get(id)));
    }

    public void run(long milliseconds) {
        for (long elapsed = 0; elapsed < milliseconds; elapsed++) step(1);
    }

    void stopAtInvariant(String invariant) {
        stopAtInvariant = Objects.requireNonNull(invariant, "invariant");
    }

    private void stopIfRequested() {
        if (stopAtInvariant != null && invariantViolations.contains(stopAtInvariant)) {
            throw new MutationDetected(stopAtInvariant);
        }
    }

    /** Drives 20-200 unique writes while partition, crash/restart, and message faults are active. */
    public WorkloadCoverage runFaultedWorkload(int writeCount) {
        return runFaultedWorkload(writeCount, clientHistoryLimits);
    }

    /** Drives a faulted workload with explicit linearizability-search limits. */
    public WorkloadCoverage runFaultedWorkload(int writeCount,
                                               LinearizabilityChecker.Limits limits) {
        clientHistoryLimits = Objects.requireNonNull(limits, "limits");
        if (workloadStarted) throw new IllegalStateException("Workload already started");
        if (writeCount < 20 || writeCount > 200) {
            throw new IllegalArgumentException("writeCount must be between 20 and 200");
        }
        if (longIsolationProbe) {
            for (int waited = 0; waited < 3_000 && currentLeader() == null;
                 waited += WORKLOAD_TICK_MILLIS) {
                step(WORKLOAD_TICK_MILLIS);
            }
            if (currentLeader() == null) {
                throw new AssertionError("seed=" + seed
                    + " had no elected leader before long isolation probe; nodes="
                    + nodes.values().stream().map(node -> node.nodeId() + ":"
                        + node.role() + "/t" + node.currentTerm()).toList()
                    + ", traceTail=" + String.join("\n", eventLog.stream()
                        .skip(Math.max(0, eventLog.size() - 30L)).toList()));
            }
        }
        workloadStarted = true;
        requestedWrites = writeCount;
        storages.values().forEach(InMemoryStorage::armCrashAfterSnapshotDurable);

        Random workloadRandom = new Random(seed ^ 0x5EED5EEDC0FFEE1L);
        int partitionAt = (85 + workloadRandom.nextInt(66)) * WORKLOAD_TICK_MILLIS;
        int partitionDuration = longIsolationProbe
            ? 1_100 + workloadRandom.nextInt(401)
            : (50 + workloadRandom.nextInt(26)) * WORKLOAD_TICK_MILLIS;
        int crashAt = (260 + workloadRandom.nextInt(151)) * WORKLOAD_TICK_MILLIS;
        int crashDuration = (25 + workloadRandom.nextInt(36)) * WORKLOAD_TICK_MILLIS;
        List<Integer> writeTimes = new ArrayList<>(writeCount);
        for (int i = 0; i < writeCount; i++) {
            writeTimes.add((25 + workloadRandom.nextInt(551)) * WORKLOAD_TICK_MILLIS);
        }
        writeTimes.set(0, partitionAt + WORKLOAD_TICK_MILLIS);
        List<ScheduledCall> schedule = new ArrayList<>();
        int callId = 0;
        for (int i = 0; i < writeCount; i++) {
            String key = "sim-key-" + (i % 20);
            schedule.add(new ScheduledCall(writeTimes.get(i), callId++,
                HistoryOperation.Type.PUT, key, null,
                "value-" + seed + "-" + i, CLIENT_TIMEOUT_MILLIS));
            if (i % 4 == 0) {
                schedule.add(new ScheduledCall(
                    writeTimes.get(i) + workloadRandom.nextInt(101), callId++,
                    HistoryOperation.Type.GET, key, null, null,
                    CLIENT_TIMEOUT_MILLIS));
            }
            if (i % 5 == 0) {
                schedule.add(new ScheduledCall(
                    writeTimes.get(i) + workloadRandom.nextInt(101), callId++,
                    HistoryOperation.Type.CAS, key, "never-" + seed + "-" + i,
                    "cas-value-" + i, CLIENT_TIMEOUT_MILLIS));
            }
            if (i % 7 == 0) {
                schedule.add(new ScheduledCall(
                    writeTimes.get(i) + workloadRandom.nextInt(101), callId++,
                    HistoryOperation.Type.DELETE, key, null, null,
                    CLIENT_TIMEOUT_MILLIS));
            }
        }
        schedule.add(new ScheduledCall(partitionAt, callId,
            HistoryOperation.Type.GET, "sim-key-0", null, null, 1));
        callId++;
        for (HistoryOperation.Type type : List.of(
            HistoryOperation.Type.PUT, HistoryOperation.Type.CAS,
            HistoryOperation.Type.DELETE)) {
            String clientId = "SIM_UNKNOWN_PROBE:" + seed + ":" + type;
            String key = "sim-unknown-probe-" + type.name().toLowerCase();
            String value = switch (type) {
                case PUT, CAS -> "probe-value-" + type.name().toLowerCase();
                case GET, DELETE -> null;
            };
            unknownWriteProbes.put(clientId, type.name());
            schedule.add(new ScheduledCall(partitionAt + WORKLOAD_TICK_MILLIS,
                callId++, type, key, null, value, 100,
                clientId, "@isolated", false));
            schedule.add(new ScheduledCall(
                partitionAt + partitionDuration + WORKLOAD_TICK_MILLIS,
                callId++, type, key, null, value, CLIENT_TIMEOUT_MILLIS,
                clientId, null, false));
        }
        if (longIsolationProbe) {
            String clientId = "SIM_LONG_ISOLATION_PROBE:" + seed;
            longIsolationWriteProbes.put(clientId, "PUT");
            schedule.add(new ScheduledCall(partitionAt + 20, callId++,
                HistoryOperation.Type.PUT, "sim-long-isolation-probe",
                null, "unretried-probe-" + seed, 100,
                clientId, "@isolated", false));
        }
        schedule.sort(Comparator.comparingInt(ScheduledCall::scheduledAt)
            .thenComparingInt(ScheduledCall::id));
        int nextCall = 0;
        String partitionedNode = null;
        String crashedNode = null;

        for (int elapsed = 0; elapsed < FAULTED_WORKLOAD_MILLIS;
             elapsed += WORKLOAD_TICK_MILLIS) {
            if (elapsed == partitionAt) {
                if (longIsolationProbe) {
                    for (int waited = 0; waited < 500 && currentLeader() == null;
                         waited += WORKLOAD_TICK_MILLIS) {
                        step(WORKLOAD_TICK_MILLIS);
                    }
                    if (currentLeader() == null) {
                        throw new AssertionError("seed=" + seed
                            + " had no leader to isolate for long probe");
                    }
                }
                partitionedNode = isolateCurrentLeader(workloadRandom);
                isolatedNodeId = partitionedNode;
                isolatedLeaderTerm = nodes.get(partitionedNode).currentTerm();
                if (longIsolationProbe
                    && nodes.get(partitionedNode).role() != RaftNode.Role.LEADER) {
                    throw new AssertionError("seed=" + seed
                        + " did not isolate the current leader for long probe");
                }
            }
            if (elapsed == partitionAt + partitionDuration) {
                transport.heal();
                eventLog.add(clock.millis() + ":partition-healed:" + partitionedNode);
                partitionedNode = null;
                checkAllInvariants();
            }
            if (elapsed == crashAt) {
                crashedNode = randomActiveNode(workloadRandom);
                transport.crash(crashedNode);
                eventLog.add(clock.millis() + ":crash:" + crashedNode);
                checkAllInvariants();
            }
            if (elapsed == crashAt + crashDuration && crashedNode != null) {
                recoverNode(crashedNode);
                crashedNode = null;
            }

            while (nextCall < schedule.size()
                && schedule.get(nextCall).scheduledAt() <= elapsed) {
                invoke(schedule.get(nextCall++));
            }
            advanceClientCalls();
            step(WORKLOAD_TICK_MILLIS);
            if (longIsolationProbe && partitionedNode != null
                && !majorityLeaderElectedDuringLongIsolation) {
                RaftNode majorityLeader = currentLeaderExcept(partitionedNode);
                majorityLeaderElectedDuringLongIsolation = majorityLeader != null
                    && majorityLeader.currentTerm() > isolatedLeaderTerm;
            }
            advanceClientCalls();
        }

        if (partitionedNode != null) {
            transport.heal();
            eventLog.add(clock.millis() + ":partition-healed:" + partitionedNode);
        }
        if (crashedNode != null) recoverNode(crashedNode);
        transport.heal();
        transport.setFaultsEnabled(false);
        for (long elapsed = 0; elapsed < RECOVERY_MILLIS;
             elapsed += WORKLOAD_TICK_MILLIS) {
            advanceClientCalls();
            step(WORKLOAD_TICK_MILLIS);
            advanceClientCalls();
        }

        while (nextCall < schedule.size()) invoke(schedule.get(nextCall++));
        for (ClientCall call : clientCalls) {
            if (!call.finished) finishUnknown(call);
        }
        if (submittedWrites != requestedWrites) {
            throw new AssertionError("seed=" + seed + " submitted " + submittedWrites
                + " of " + requestedWrites + " scheduled writes; leaders=" + leaderCount() + ", clock="
                + clock.millis() + ", nodes=" + nodes.values().stream()
                    .map(node -> node.nodeId() + ":" + node.role() + "/t"
                        + node.currentTerm() + "/commit" + node.commitIndex()
                        + "/log" + node.log().size()).toList()
                + ", traceTail=" + String.join("\n", eventLog.stream()
                    .skip(Math.max(0, eventLog.size() - 40L)).toList()));
        }
        if (leaderCount() != 1) {
            throw new AssertionError("seed=" + seed
                + " did not quiesce to exactly one leader after faults stopped; mutation="
                + mutation + ", clock=" + clock.millis()
                + ", nodes=" + nodes.values().stream()
                    .map(node -> node.nodeId() + ":" + node.role() + "/t"
                        + node.currentTerm() + "/commit" + node.commitIndex())
                    .toList()
                + ", traceTail=" + String.join("\n", eventLog.stream()
                    .skip(Math.max(0, eventLog.size() - 40L)).toList()));
        }
        if (longIsolationProbe && !majorityLeaderElectedDuringLongIsolation) {
            throw new AssertionError("seed=" + seed
                + " failed to elect a majority-side leader before long partition healed");
        }
        if (committedClientWriteCount() == 0) {
            throw new AssertionError("seed=" + seed + " committed no client writes");
        }
        storages.values().forEach(InMemoryStorage::disarmSnapshotCrash);
        runMutationCanary();
        for (ClientCall call : clientCalls) {
            if (!call.finished) finishUnknown(call);
        }
        LinearizabilityChecker.CheckResult historyResult =
            new LinearizabilityChecker().check(clientHistory,
                clientHistoryLimits);
        clientHistoryChecked = historyResult.conclusive();
        if (historyResult.outcome() == LinearizabilityChecker.Outcome.NON_LINEARIZABLE) {
            clientHistoryViolations++;
        }
        if (historyResult.outcome() != LinearizabilityChecker.Outcome.LINEARIZABLE
            && mutation == SimulationMutation.NONE) {
            throw new AssertionError("seed=" + seed + " history check was "
                + historyResult.outcome() + " (operations=" + historyResult.operationCount()
                + ", keyPartitions=" + historyResult.keyPartitions()
                + ", exploredStates=" + historyResult.exploredStates() + ")");
        }
        return workloadCoverage();
    }

    private RaftNode createNode(String id, InMemoryStorage storage) {
        Set<String> peers = new LinkedHashSet<>(nodes.keySet());
        peers.remove(id);
        List<String> allIds = new ArrayList<>(storages.keySet());
        for (String other : allIds) {
            if (!other.equals(id)) peers.add(other);
        }
        if (storage.snapshot().lastIncludedIndex() == 0) {
            appliedEntries.get(id).clear();
        }
        SimulationStateMachine stateMachine =
            new SimulationStateMachine(id, appliedEntries.get(id));
        stateMachines.put(id, stateMachine);
        SeededRandom random = new SeededRandom(seed + id.hashCode());
        LogFreshnessPolicy freshnessPolicy =
            mutation == SimulationMutation.VOTE_FRESHNESS_INDEX_ONLY
                ? (candidateTerm, candidateIndex, localTerm, localIndex) ->
                    candidateIndex >= localIndex
                : (candidateTerm, candidateIndex, localTerm, localIndex) ->
                    candidateTerm > localTerm
                        || (candidateTerm == localTerm && candidateIndex >= localIndex);
        VoteGrantPolicy voteGrantPolicy =
            mutation == SimulationMutation.DOUBLE_VOTE_IN_TERM
                ? (previouslyVotedFor, candidateId) -> true
                : VoteGrantPolicy.oneVotePerTerm();
        CurrentTermCommitPolicy commitPolicy =
            mutation == SimulationMutation.COMMIT_PRIOR_TERM_WITHOUT_CURRENT_TERM
                ? (entryTerm, currentTerm) -> true
                : CurrentTermCommitPolicy.currentTermOnly();
        RaftNode node = new RaftNode(id, peers, clock, transport, storage, random,
            freshnessPolicy, voteGrantPolicy, commitPolicy);
        return node.attachStateMachine(stateMachine);
    }

    private void step(long elapsedMillis) {
        clock.advance(elapsedMillis);
        for (RaftNode node : nodes.values()) {
            if (transport.isDown(node.nodeId())) continue;
            RaftNode.Role beforeRole = node.role();
            long beforeTerm = node.currentTerm();
            long beforeCommit = node.commitIndex();
            if (node.role() != RaftNode.Role.LEADER
                && clock.millis() >= node.electionDeadlineMillis()) {
                long lastContact = node.lastLeaderContactMillis();
                eventLog.add(clock.millis() + ":timeout:" + node.nodeId()
                    + ":deadline=" + node.electionDeadlineMillis()
                    + ":lastLeaderContact=" + lastContact
                    + ":quietMs=" + (lastContact == Long.MIN_VALUE
                        ? "unknown" : clock.millis() - lastContact));
            }
            node.onTick();
            checkCommitAdvance(node, beforeCommit);
            recordTransition(node, beforeRole, beforeTerm);
        }
        drainTransportTrace();
        checkAllInvariants();
        stopIfRequested();

        SimulatedTransport.Envelope envelope;
        while ((envelope = transport.poll(clock.millis())) != null) {
            RaftNode target = nodes.get(envelope.to());
            if (!transport.isDown(envelope.to())) {
                RaftNode.Role beforeRole = target.role();
                long beforeTerm = target.currentTerm();
                long beforeCommit = target.commitIndex();
                target.onMessage(envelope.from(), envelope.message());
                checkCommitAdvance(target, beforeCommit);
                recordTransition(target, beforeRole, beforeTerm);
                eventLog.add(envelope.deliverAt() + ":" + envelope.from() + "->"
                    + envelope.to() + ":" + describe(envelope.message()));
            }
            drainTransportTrace();
            checkAllInvariants();
            stopIfRequested();
        }
        recoverSnapshotCrashes();
    }

    private void runMutationCanary() {
        switch (mutation) {
            case NONE -> { }
            case LOCAL_READ_WITHOUT_READ_INDEX -> exerciseStaleLocalRead();
            case DISABLE_DEDUPE -> exerciseDuplicatePutAndCas();
            case SKIP_COMMITTED_APPLY -> {
                mutationTargetNode = requireLeader().nodeId();
                runCanaryCall(HistoryOperation.Type.PUT, "mutation-skip-apply",
                    null, "committed", "mutation-skip-client", null);
                runCanaryCall(HistoryOperation.Type.GET, "mutation-skip-apply",
                    null, null, null, null);
            }
            case ACK_DELETE_WITHOUT_APPLY -> {
                mutationTargetNode = requireLeader().nodeId();
                runCanaryCall(HistoryOperation.Type.PUT, "mutation-delete",
                    null, "before-delete", "mutation-delete-put", null);
                settle(100);
                runCanaryCall(HistoryOperation.Type.DELETE, "mutation-delete",
                    null, null, "mutation-delete-client", null);
                runCanaryCall(HistoryOperation.Type.GET, "mutation-delete",
                    null, null, null, null);
            }
            case READ_BEFORE_APPLY -> {
                mutationTargetNode = requireLeader().nodeId();
                runCanaryCall(HistoryOperation.Type.PUT, "mutation-read-before-apply",
                    null, "committed", "mutation-read-client", null);
                runCanaryCall(HistoryOperation.Type.GET, "mutation-read-before-apply",
                    null, null, null, null);
            }
            case VOTE_FRESHNESS_INDEX_ONLY -> { }
            case DOUBLE_VOTE_IN_TERM, COMMIT_PRIOR_TERM_WITHOUT_CURRENT_TERM -> { }
        }
    }

    private void exerciseDuplicatePutAndCas() {
        String putClient = "mutation-put-retry:" + seed;
        runCanaryCall(HistoryOperation.Type.PUT, "mutation-put-retry",
            null, "original", putClient, null);
        runCanaryCall(HistoryOperation.Type.PUT, "mutation-put-retry",
            null, "newer", "mutation-put-newer:" + seed, null);
        runCanaryCall(HistoryOperation.Type.PUT, "mutation-put-retry",
            null, "original", putClient, null);
        runCanaryCall(HistoryOperation.Type.GET, "mutation-put-retry",
            null, null, null, null);

        String casClient = "mutation-cas-retry:" + seed;
        runCanaryCall(HistoryOperation.Type.CAS, "mutation-cas-retry",
            null, "cas-original", casClient, null);
        runCanaryCall(HistoryOperation.Type.PUT, "mutation-cas-retry",
            null, "cas-newer", "mutation-cas-newer:" + seed, null);
        runCanaryCall(HistoryOperation.Type.CAS, "mutation-cas-retry",
            null, "cas-original", casClient, null);
        runCanaryCall(HistoryOperation.Type.GET, "mutation-cas-retry",
            null, null, null, null);
    }

    private void exerciseStaleLocalRead() {
        RaftNode oldLeader = requireLeader();
        String key = "mutation-deposed-read";
        runCanaryCall(HistoryOperation.Type.PUT, key, null, "old",
            "mutation-stale-old:" + seed, null);
        for (String peer : storages.keySet()) {
            if (!peer.equals(oldLeader.nodeId())) transport.cut(oldLeader.nodeId(), peer);
        }
        isolatedNodeId = oldLeader.nodeId();
        partitionExercised = true;
        RaftNode newLeader = null;
        for (int elapsed = 0; elapsed < 10_000 && newLeader == null; elapsed += 10) {
            step(10);
            newLeader = currentLeaderExcept(oldLeader.nodeId());
        }
        if (newLeader == null) {
            transport.heal();
            throw new IllegalStateException("Mutation canary could not elect a majority leader");
        }
        runCanaryCall(HistoryOperation.Type.PUT, key, null, "new",
            "mutation-stale-new:" + seed, null);
        newLeader = currentLeaderExcept(oldLeader.nodeId());
        if (newLeader != null && newLeader.currentTerm() > oldLeader.currentTerm()) {
            long lastLogIndex = storages.get(newLeader.nodeId()).lastLogIndex();
            oldLeader.onMessage(newLeader.nodeId(), new RequestVote(
                newLeader.currentTerm(), newLeader.nodeId(),
                lastLogIndex, storages.get(newLeader.nodeId()).termAt(lastLogIndex)));
        }
        runCanaryCall(HistoryOperation.Type.GET, key, null, null,
            null, oldLeader.nodeId());
        transport.heal();
        settle(500);
    }

    private ClientCall runCanaryCall(HistoryOperation.Type type, String key,
                                     String expected, String value, String clientId,
                                     String preferredNode) {
        int id = 1_000_000 + clientCalls.size();
        ScheduledCall scheduled = new ScheduledCall(0, id, type, key, expected, value,
            CLIENT_TIMEOUT_MILLIS, clientId, preferredNode, false);
        ClientCall call = invoke(scheduled);
        awaitCall(call, CLIENT_TIMEOUT_MILLIS + 2_000);
        return call;
    }

    private void awaitCall(ClientCall call, long maximumMillis) {
        for (long elapsed = 0; elapsed < maximumMillis && !call.finished; elapsed += 10) {
            advanceClientCalls();
            if (!call.finished) step(10);
            if (!call.finished) advanceClientCalls();
        }
        if (!call.finished) finishUnknown(call);
    }

    private void settle(long milliseconds) {
        for (long elapsed = 0; elapsed < milliseconds; elapsed += 10) step(10);
    }

    private RaftNode requireLeader() {
        RaftNode leader = currentLeader();
        if (leader == null) throw new IllegalStateException("Mutation canary requires a leader");
        return leader;
    }

    private RaftNode currentLeaderExcept(String excludedNode) {
        return nodes.values().stream()
            .filter(node -> !node.nodeId().equals(excludedNode)
                && node.role() == RaftNode.Role.LEADER
                && !transport.isDown(node.nodeId()))
            .max(Comparator.comparingLong(RaftNode::currentTerm))
            .orElse(null);
    }

    private ClientCall invoke(ScheduledCall scheduled) {
        String id = "sim-" + seed + "-op-" + scheduled.id();
        String clientId = scheduled.clientIdOverride() != null
            ? scheduled.clientIdOverride()
            : scheduled.type() == HistoryOperation.Type.PUT
                ? CLIENT_WRITE_PREFIX + seed + ":" + scheduled.id()
                : CLIENT_PREFIX + seed + ":" + scheduled.id();
        ClientCall call = new ClientCall(id, clientId, scheduled, clock.millis());
        clientCalls.add(call);
        eventLog.add(clock.millis() + ":client-invoke:" + id + ":"
            + scheduled.type() + ":" + scheduled.key());
        driveClientCall(call);
        return call;
    }

    private void advanceClientCalls() {
        for (ClientCall call : clientCalls) {
            if (call.finished) continue;
            if (clock.millis() - call.invokeTime >= call.timeoutMillis) {
                finishUnknown(call);
            } else {
                driveClientCall(call);
            }
        }
    }

    private void driveClientCall(ClientCall call) {
        if (call.finished) return;
        RaftNode leader = call.preferredNode == null ? null : nodes.get(
            "@isolated".equals(call.preferredNode) ? isolatedNodeId : call.preferredNode);
        if (leader == null || (call.preferredNode == null
            && (leader.role() != RaftNode.Role.LEADER || transport.isDown(leader.nodeId())))) {
            leader = currentLeader();
        }
        if (call.type == HistoryOperation.Type.GET) {
            if (mutation == SimulationMutation.LOCAL_READ_WITHOUT_READ_INDEX) {
                if (leader != null && !transport.isDown(leader.nodeId())) {
                    finish(call, HistoryOperation.Result.read(
                        stateMachines.get(leader.nodeId()).get(call.key)));
                }
                return;
            }
            if (call.readId != null) {
                RaftNode readLeader = nodes.get(call.readNode);
                if (leader == readLeader && readLeader != null
                    && readLeader.role() == RaftNode.Role.LEADER) {
                    OptionalLong readIndex = readLeader.pollReadIndex(call.readId);
                    if (readIndex.isPresent() && readLeader.lastApplied() >= readIndex.getAsLong()) {
                        finish(call, HistoryOperation.Result.read(
                            stateMachines.get(readLeader.nodeId()).get(call.key)));
                        stateMachines.get(readLeader.nodeId()).flushDeferredApply();
                    }
                    return;
                }
                if (readLeader != null) readLeader.cancelReadIndex(call.readId);
                call.readId = null;
                call.readNode = null;
            }
            if (leader == null || clock.millis() < call.nextAttemptAt) return;
            call.readId = leader.beginReadIndex();
            call.readNode = leader.nodeId();
            call.nextAttemptAt = clock.millis() + CLIENT_RETRY_MILLIS;
            return;
        }

        if (leader == null) return;
        String appliedResult = stateMachines.get(leader.nodeId())
            .dedupeResult(call.clientId, call.sequence);
        if (appliedResult != null) {
            finish(call, resultFor(call.type, appliedResult));
            return;
        }
        if (call.submitted) {
            SimulationStateMachine submittedState = stateMachines.get(call.targetNode);
            if (submittedState != null
                && nodes.get(call.targetNode).lastApplied() >= call.targetIndex) {
                String result = submittedState.resultAt(
                    call.targetIndex, call.clientId, call.sequence);
                if (result != null) {
                    finish(call, resultFor(call.type, result));
                    return;
                }
            }
        }
        if (clock.millis() < call.nextAttemptAt) return;

        KvCommand command = switch (call.type) {
            case PUT -> KvCommand.put(call.clientId, call.sequence, call.key, call.value);
            case DELETE -> KvCommand.delete(call.clientId, call.sequence, call.key);
            case CAS -> KvCommand.cas(call.clientId, call.sequence, call.key,
                call.expected, call.value);
            case GET -> throw new IllegalStateException("GET is handled through ReadIndex");
        };
        if (leader.propose(command.encode())) {
            if (call.type == HistoryOperation.Type.PUT && call.countsWorkloadWrite
                && !call.submitted) {
                submittedWrites++;
            }
            call.submitted = true;
            call.targetNode = leader.nodeId();
            call.targetIndex = storages.get(leader.nodeId()).lastLogIndex();
            eventLog.add(clock.millis() + ":client-propose:" + leader.nodeId()
                + ":" + call.id + ":index=" + call.targetIndex);
            call.nextAttemptAt = clock.millis() + CLIENT_RETRY_MILLIS;
            checkAllInvariants();
        }
    }

    private static HistoryOperation.Result resultFor(
        HistoryOperation.Type type, String stateMachineResult) {
        if (type != HistoryOperation.Type.CAS) {
            return HistoryOperation.Result.writeOk();
        }
        if (stateMachineResult.startsWith("OK:")) {
            return HistoryOperation.Result.cas(true, stateMachineResult.substring(3));
        }
        if (stateMachineResult.startsWith("FAIL:")) {
            String value = stateMachineResult.substring(5);
            return HistoryOperation.Result.cas(false,
                "null".equals(value) ? null : value);
        }
        throw new IllegalStateException("Unexpected CAS result for " + type
            + ": " + stateMachineResult);
    }

    private void finish(ClientCall call, HistoryOperation.Result result) {
        call.finished = true;
        clientHistory.add(HistoryOperation.completed(call.id, call.clientId, call.sequence,
            call.type,
            call.key, call.expected, call.value, call.invokeTime, clock.millis(), result));
        eventLog.add(clock.millis() + ":client-return:" + call.id + ":" + result);
    }

    private void finishUnknown(ClientCall call) {
        if (call.readId != null) {
            RaftNode readLeader = nodes.get(call.readNode);
            if (readLeader != null) readLeader.cancelReadIndex(call.readId);
        }
        call.finished = true;
        clientHistory.add(HistoryOperation.outcomeUnknown(call.id, call.clientId, call.sequence,
            call.type, call.key, call.expected, call.value, call.invokeTime, clock.millis()));
        eventLog.add(clock.millis() + ":client-timeout-unknown:" + call.id);
    }

    private String isolateCurrentLeader(Random random) {
        RaftNode leader = currentLeader();
        String isolated = leader == null ? randomActiveNode(random) : leader.nodeId();
        for (String peer : storages.keySet()) {
            if (!peer.equals(isolated)) transport.cut(isolated, peer);
        }
        partitionExercised = true;
        eventLog.add(clock.millis() + ":partition-start:" + isolated);
        checkAllInvariants();
        return isolated;
    }

    private String randomActiveNode(Random random) {
        List<String> active = storages.keySet().stream()
            .filter(id -> !transport.isDown(id)).toList();
        if (active.isEmpty()) throw new IllegalStateException("No active node to crash");
        return active.get(random.nextInt(active.size()));
    }

    private void recoverNode(String id) {
        InMemoryStorage storage = storages.get(id);
        storage.recover();
        InMemoryStorage.DurableState before = storage.durableState();
        RaftNode recovered = createNode(id, storage);
        InMemoryStorage.DurableState after = storage.durableState();
        if (!before.equals(after) || recovered.currentTerm() != before.term()
            || !Objects.equals(recovered.votedFor(), before.votedFor())
            || !recovered.log().equals(before.log())) {
            throw new InvariantViolation("WAL Recovery",
                "node " + id + " did not recover its durable term, vote, and log");
        }
        nodes.put(id, recovered);
        transport.restart(id);
        walRecoveries++;
        eventLog.add(clock.millis() + ":wal-recovery:" + id
            + ":term=" + recovered.currentTerm() + ":log=" + recovered.log().size());
        checkAllInvariants();
    }

    private void recoverSnapshotCrashes() {
        for (String id : storages.keySet()) {
            InMemoryStorage storage = storages.get(id);
            if (nodes.get(id).role() == RaftNode.Role.STOPPED
                && storage.consumeSnapshotCrashInjected()) {
                snapshotCrashRecoveries++;
                eventLog.add(clock.millis() + ":snapshot-crash-recovery:" + id
                    + ":snapshot=" + storage.snapshot().lastIncludedIndex());
                recoverNode(id);
            }
        }
    }

    public void checkElectionSafety() {
        List<Leader> leaders = new ArrayList<>();
        for (RaftNode node : nodes.values()) {
            if (transport.isDown(node.nodeId()) || node.role() != RaftNode.Role.LEADER) continue;
            leaders.add(new Leader(node.nodeId(), node.currentTerm()));
        }
        checkElectionSafety(leaders);
    }

    public record Leader(String nodeId, long term) {}

    /** Fails when injected or observed state contains two leaders in the same term. */
    public static void checkElectionSafety(List<Leader> leaders) {
        Map<Long, String> leaderByTerm = new HashMap<>();
        for (Leader leader : leaders) {
            String existing = leaderByTerm.putIfAbsent(leader.term(), leader.nodeId());
            if (existing != null && !existing.equals(leader.nodeId())) {
                throw new ElectionSafetyViolation(leader.term(), existing, leader.nodeId());
            }
        }
    }

    public static void checkSnapshotDurability(long durableSnapshotIndex,
                                               long compactedThroughIndex) {
        if (compactedThroughIndex > durableSnapshotIndex) {
            throw new InvariantViolation("Snapshot Durability",
                "log prefix through " + compactedThroughIndex
                    + " was discarded before snapshot index " + durableSnapshotIndex
                    + " became durable");
        }
    }

    void truncateBeforeSnapshotForMutationTest(String nodeId, long throughIndex) {
        InMemoryStorage storage = storages.get(nodeId);
        if (storage.lastLogIndex() < throughIndex) {
            storage.appendLog(List.of(new LogEntry(storage.term() + 1, "MUTATION_ENTRY")));
        }
        storage.truncatePrefixBeforeSnapshotForMutationTest(throughIndex);
    }

    void duplicateApplyIgnoringDedupeForMutationTest(String nodeId, LogEntry entry) {
        stateMachines.get(nodeId).applyIgnoringDedupeForMutationTest(entry);
    }

    void appendUnsyncedLogForMutationTest(String nodeId, LogEntry entry) {
        storages.get(nodeId).appendLogWithoutFsyncForMutationTest(entry);
    }

    /** Injectable Log Matching check for a pair of deliberately corrupted logs. */
    public static void checkLogMatching(List<List<LogEntry>> logs) {
        for (int i = 0; i < logs.size(); i++) {
            for (int j = i + 1; j < logs.size(); j++) {
                List<LogEntry> left = logs.get(i);
                List<LogEntry> right = logs.get(j);
                int limit = Math.min(left.size(), right.size());
                for (int index = 0; index < limit; index++) {
                    if (left.get(index).term() == right.get(index).term()) {
                        for (int prefix = 0; prefix <= index; prefix++) {
                            if (!left.get(prefix).equals(right.get(prefix))) {
                                throw new InvariantViolation("Log Matching",
                                    "same index and term have different prefixes");
                            }
                        }
                    }
                }
            }
        }
    }

    public record LeaderSnapshot(String nodeId, long term, long commitIndex,
                                 List<LogEntry> log, boolean isLeader) {}

    /** Injectable Leader Completeness check for a later leader missing a committed entry. */
    public static void checkLeaderCompleteness(List<LeaderSnapshot> snapshots) {
        Map<Long, LogEntry> committed = new HashMap<>();
        for (LeaderSnapshot snapshot : snapshots) {
            for (int index = 1; index <= snapshot.commitIndex(); index++) {
                if (index <= snapshot.log().size()) {
                    committed.putIfAbsent((long) index, snapshot.log().get(index - 1));
                }
            }
        }
        for (LeaderSnapshot snapshot : snapshots) {
            if (!snapshot.isLeader()) continue;
            for (var entry : committed.entrySet()) {
                long index = entry.getKey();
                if (snapshot.term() <= entry.getValue().term()) continue;
                if (index > snapshot.log().size()
                    || !entry.getValue().equals(snapshot.log().get((int) index - 1))) {
                    throw new InvariantViolation("Leader Completeness",
                        "later leader " + snapshot.nodeId() + " (term " + snapshot.term()
                            + ") lacks committed index " + index + " from term "
                            + entry.getValue().term());
                }
            }
        }
    }

    static void checkCurrentTermCommit(long previousCommitIndex, long currentTerm,
                                      long commitIndex, List<LogEntry> log) {
        if (commitIndex <= previousCommitIndex) return;
        if (commitIndex > log.size() || commitIndex == 0
            || log.get((int) commitIndex - 1).term() != currentTerm) {
            throw new InvariantViolation("Current-Term Commit Rule",
                "leader advanced commitIndex to a prior-term or missing entry");
        }
    }

    /** Checks all five Raft invariants and persistence safety at each simulation step. */
    public void checkAllInvariants() {
        String persistenceViolation = transport.firstPersistenceViolation();
        if (persistenceViolation != null) {
            recordInvariant(new InvariantViolation(
                "Persistence Before Reply", persistenceViolation));
        }
        String voteSafetyViolation = transport.firstVoteSafetyViolation();
        if (voteSafetyViolation != null) {
            recordInvariant(new InvariantViolation("Election Safety", voteSafetyViolation));
        }
        for (InMemoryStorage storage : storages.values()) {
            runInvariant(() -> checkSnapshotDurability(
                storage.snapshot().lastIncludedIndex(), storage.compactedThroughIndex()));
        }
        for (SimulationStateMachine stateMachine : stateMachines.values()) {
            runInvariant(stateMachine::checkExactlyOnce);
        }
        Map<String, InvariantState> state = invariantState();
        // A repeated heartbeat with unchanged Raft state reuses the prior full check.
        if (state.equals(lastValidatedState)) return;
        runInvariant(this::checkElectionSafety);
        runInvariant(this::checkLeaderAppendOnly);
        runInvariant(this::checkLogMatching);
        runInvariant(this::checkLeaderCompleteness);
        runInvariant(this::checkStateMachineSafety);
        lastValidatedState = state;
    }

    private void runInvariant(Runnable check) {
        try {
            check.run();
        } catch (InvariantViolation violation) {
            recordInvariant(violation);
        }
    }

    private void recordInvariant(InvariantViolation violation) {
        if (mutation == SimulationMutation.NONE) throw violation;
        invariantViolations.add(violation.invariant());
    }

    private Map<String, InvariantState> invariantState() {
        Map<String, InvariantState> state = new LinkedHashMap<>();
        for (RaftNode node : nodes.values()) {
            state.put(node.nodeId(), new InvariantState(transport.isDown(node.nodeId()),
                node.role(), node.currentTerm(), node.votedFor(),
                storages.get(node.nodeId()).version(), node.commitIndex(), node.lastApplied(),
                storages.get(node.nodeId()).snapshot().lastIncludedIndex(),
                storages.get(node.nodeId()).compactedThroughIndex()));
        }
        return Map.copyOf(state);
    }

    private void checkCommitAdvance(RaftNode node, long previousCommit) {
        if (node.role() == RaftNode.Role.LEADER) {
            if (node.commitIndex() > previousCommit
                && storages.get(node.nodeId()).termAt(node.commitIndex())
                    != node.currentTerm()) {
                recordInvariant(new InvariantViolation("Current-Term Commit Rule",
                    "leader advanced commitIndex to a prior-term or missing entry"));
            }
        }
    }

    private void recordTransition(RaftNode node, RaftNode.Role beforeRole, long beforeTerm) {
        if (beforeRole != node.role() || beforeTerm != node.currentTerm()) {
            if (node.role() == RaftNode.Role.LEADER
                && (beforeRole != RaftNode.Role.LEADER || beforeTerm != node.currentTerm())
                && hasUncommittedClientWrite()) {
                leaderChangeDuringReplication = true;
            }
            if (node.role() == RaftNode.Role.LEADER
                && (beforeRole != RaftNode.Role.LEADER || beforeTerm != node.currentTerm())) {
                committedAtLeadership.put(
                    new LeaderTerm(node.nodeId(), node.currentTerm()),
                    committedEntriesAtLeadership());
            }
            eventLog.add(clock.millis() + ":transition:" + node.nodeId() + ":"
                + beforeRole + "->" + node.role() + ":term " + beforeTerm + "->"
                + node.currentTerm());
        }
    }

    private boolean hasUncommittedClientWrite() {
        for (RaftNode node : nodes.values()) {
            List<LogEntry> log = node.log();
            long snapshotIndex = storages.get(node.nodeId()).snapshot().lastIncludedIndex();
            for (int index = 0; index < log.size(); index++) {
                long absoluteIndex = snapshotIndex + index + 1;
                if (absoluteIndex > node.commitIndex()
                    && isSimulationClientWrite(log.get(index).command())) return true;
            }
        }
        return false;
    }

    private static boolean isSimulationClientWrite(String encoded) {
        try {
            KvCommand command = KvCommand.decode(encoded);
            return command.op() == KvCommand.Op.PUT
                && command.clientId() != null
                && command.clientId().startsWith(CLIENT_WRITE_PREFIX);
        } catch (IllegalArgumentException notAKeyValueCommand) {
            return false;
        }
    }

    private void drainTransportTrace() {
        eventLog.addAll(transport.drainTraceEvents());
    }

    private static String describe(Object message) {
        if (message instanceof io.raftkv.core.MessageTypes.AppendEntries append) {
            return (append.entries().isEmpty() ? "Heartbeat" : "AppendEntries")
                + "(term=" + append.term() + ",prev=" + append.prevLogIndex()
                + ",entries=" + append.entries().size() + ",commit="
                + append.leaderCommit() + ")";
        }
        if (message instanceof io.raftkv.core.MessageTypes.AppendEntriesReply reply) {
            return "AppendEntriesReply(term=" + reply.term() + ",success="
                + reply.success() + ",index=" + reply.conflictIndex() + ")";
        }
        return message.getClass().getSimpleName();
    }

    public long electionMessageCount() {
        return eventLog.stream()
            .filter(line -> line.endsWith(":RequestVote") || line.endsWith(":PreVote")
                || line.contains(":RequestVoteReply") || line.contains(":PreVoteReply"))
            .count();
    }

    public long leaderElectionCount() {
        return eventLog.stream()
            .filter(line -> line.contains(":transition:")
                && line.contains("->LEADER"))
            .count();
    }

    private void checkLeaderAppendOnly() {
        for (RaftNode node : nodes.values()) {
            if (transport.isDown(node.nodeId()) || node.role() != RaftNode.Role.LEADER) continue;
            Map<Long, LeaderLog> terms =
                leaderLogHistory.computeIfAbsent(node.nodeId(), ignored -> new HashMap<>());
            InMemoryStorage.DurableState durable = storages.get(node.nodeId()).durableState();
            LeaderLog current = new LeaderLog(durable.logStartIndex(), node.log());
            LeaderLog before = terms.putIfAbsent(node.currentTerm(), current);
            if (before != null && before.logStartIndex > current.logStartIndex) {
                throw new InvariantViolation("Leader Append-Only",
                    "leader " + node.nodeId() + " regressed its WAL start index in term "
                        + node.currentTerm());
            }
            if (before != null) {
                long firstCompared = Math.max(before.logStartIndex, current.logStartIndex);
                long lastCompared = Math.min(before.lastIndex(), current.lastIndex());
                for (long index = firstCompared; index <= lastCompared; index++) {
                    if (!before.entryAt(index).equals(current.entryAt(index))) {
                        throw new InvariantViolation("Leader Append-Only",
                            "leader " + node.nodeId() + " overwrote index " + index);
                    }
                }
                terms.put(node.currentTerm(), current);
            }
        }
    }

    private void checkLogMatching() {
        List<RaftNode> active = nodes.values().stream()
            .filter(node -> !transport.isDown(node.nodeId()))
            .toList();
        for (int leftIndex = 0; leftIndex < active.size(); leftIndex++) {
            RaftNode left = active.get(leftIndex);
            InMemoryStorage leftStorage = storages.get(left.nodeId());
            for (int rightIndex = leftIndex + 1; rightIndex < active.size(); rightIndex++) {
                RaftNode right = active.get(rightIndex);
                InMemoryStorage rightStorage = storages.get(right.nodeId());
                SnapshotBoundary leftSnapshot = new SnapshotBoundary(
                    leftStorage.snapshot().lastIncludedIndex(),
                    leftStorage.snapshot().lastIncludedTerm(),
                    leftStorage.snapshot().data());
                SnapshotBoundary rightSnapshot = new SnapshotBoundary(
                    rightStorage.snapshot().lastIncludedIndex(),
                    rightStorage.snapshot().lastIncludedTerm(),
                    rightStorage.snapshot().data());
                if (leftSnapshot.index == rightSnapshot.index
                    && (leftSnapshot.term != rightSnapshot.term
                        || !java.util.Arrays.equals(leftSnapshot.data, rightSnapshot.data))) {
                    throw new InvariantViolation("Log Matching",
                        "nodes have different snapshots at index " + leftSnapshot.index);
                }
                compareSnapshotBoundary(left, right);
                compareSnapshotBoundary(right, left);
                long first = Math.max(leftSnapshot.index, rightSnapshot.index) + 1;
                long last = Math.min(leftStorage.lastLogIndex(), rightStorage.lastLogIndex());
                for (long index = first; index <= last; index++) {
                    LogEntry leftEntry = logEntryAt(left, index);
                    LogEntry rightEntry = logEntryAt(right, index);
                    if (leftEntry.term() == rightEntry.term()
                        && !leftEntry.equals(rightEntry)) {
                        throw new InvariantViolation("Log Matching",
                            "same index and term differ at absolute index " + index
                                + ": " + left.nodeId() + "=" + leftEntry
                                + " (snapshot=" + leftSnapshot.index + ") vs "
                                + right.nodeId() + "=" + rightEntry + " (snapshot="
                                + rightSnapshot.index + "), seed=" + seed
                                + ", transitions=" + String.join(" | ",
                                    eventLog.stream().filter(line -> line.contains(":transition:")
                                        || line.contains(":snapshot-crash-recovery:")
                                        || line.contains(":wal-recovery:")).toList())
                                + ", traceTail=" + String.join("\n", eventLog.stream()
                                    .skip(Math.max(0, eventLog.size() - 20L)).toList()));
                    }
                }
            }
        }
    }

    private void checkLeaderCompleteness() {
        for (Map.Entry<LeaderTerm, Map<Long, CommittedEntry>> election
            : committedAtLeadership.entrySet()) {
            RaftNode node = nodes.get(election.getKey().nodeId());
            if (node == null) continue;
            for (Map.Entry<Long, CommittedEntry> entry : election.getValue().entrySet()) {
                long index = entry.getKey();
                LogEntry committedEntry = entry.getValue().entry();
                if (election.getKey().term() <= committedEntry.term()) continue;
                if (!nodeContainsEntry(node, index, committedEntry)) {
                    throw new InvariantViolation("Leader Completeness",
                        "seed=" + seed + ", later leader " + node.nodeId()
                            + " (term " + election.getKey().term()
                            + ") lacks previously committed index " + index
                            + " observed on " + entry.getValue().nodeId()
                            + " (term=" + entry.getValue().term()
                            + ", commitIndex=" + entry.getValue().commitIndex() + ")"
                            + " (snapshot=" + storages.get(node.nodeId()).snapshot()
                                .lastIncludedIndex() + ", lastLog="
                                + storages.get(node.nodeId()).lastLogIndex()
                                + ", applied=" + appliedEntries.get(node.nodeId()).size()
                                + ", leaderLog="
                                + node.log() + ", committedEntry=" + committedEntry
                                + ", traceTail=" + String.join("\n", eventLog.stream()
                                    .skip(Math.max(0, eventLog.size() - 40L)).toList())
                                + ")");
                }
            }
        }
    }

    private Map<Long, CommittedEntry> committedEntriesAtLeadership() {
        Map<Long, CommittedEntry> committed = new HashMap<>();
        for (RaftNode node : nodes.values()) {
            if (transport.isDown(node.nodeId())) continue;
            List<LogEntry> history = appliedEntries.get(node.nodeId());
            int through = (int) Math.min(node.commitIndex(), history.size());
            for (int index = 0; index < through; index++) {
                committed.putIfAbsent((long) index + 1, new CommittedEntry(
                    node.nodeId(), node.currentTerm(), node.commitIndex(), history.get(index)));
            }
        }
        return Map.copyOf(committed);
    }

    private boolean nodeContainsEntry(RaftNode node, long index, LogEntry expected) {
        InMemoryStorage storage = storages.get(node.nodeId());
        if (index <= storage.snapshot().lastIncludedIndex()) {
            List<LogEntry> history = appliedEntries.get(node.nodeId());
            return index <= history.size() && expected.equals(history.get((int) index - 1));
        }
        if (index > storage.lastLogIndex()) return false;
        long offset = index - storage.durableState().logStartIndex();
        return expected.equals(node.log().get((int) offset));
    }

    private void checkStateMachineSafety() {
        Map<Long, LogEntry> appliedByIndex = new HashMap<>();
        List<RaftNode> activeNodes = nodes.values().stream()
            .filter(node -> !transport.isDown(node.nodeId())).toList();
        for (RaftNode node : nodes.values()) {
            if (transport.isDown(node.nodeId())) continue;
            List<LogEntry> history = appliedEntries.get(node.nodeId());
            if (history.size() < node.lastApplied()) {
                throw new InvariantViolation("State Machine Safety",
                    "node " + node.nodeId() + " restored fewer entries than lastApplied");
            }
            for (int index = 1; index <= node.lastApplied(); index++) {
                LogEntry entry = history.get(index - 1);
                LogEntry existing = appliedByIndex.putIfAbsent((long) index, entry);
                if (existing != null && !existing.equals(entry)) {
                    throw new InvariantViolation("State Machine Safety",
                        "nodes applied different entries at index " + index);
                }
            }
            for (int i = 0; i < activeNodes.size(); i++) {
                RaftNode left = activeNodes.get(i);
                for (int j = i + 1; j < activeNodes.size(); j++) {
                    RaftNode right = activeNodes.get(j);
                    if (left.lastApplied() != right.lastApplied()) continue;
                    SimulationStateMachine leftMachine = stateMachines.get(left.nodeId());
                    SimulationStateMachine rightMachine = stateMachines.get(right.nodeId());
                    if (!leftMachine.values().equals(rightMachine.values())
                        || !leftMachine.dedupe().equals(rightMachine.dedupe())) {
                        throw new InvariantViolation("State Machine Safety",
                            "nodes " + left.nodeId() + " and " + right.nodeId()
                                + " have different state at applied index " + left.lastApplied());
                    }
                }
            }
        }
    }

    private void compareSnapshotBoundary(RaftNode snapshotNode, RaftNode logNode) {
        InMemoryStorage snapshotStorage = storages.get(snapshotNode.nodeId());
        InMemoryStorage logStorage = storages.get(logNode.nodeId());
        long boundary = snapshotStorage.snapshot().lastIncludedIndex();
        if (boundary <= logStorage.snapshot().lastIncludedIndex()
            || boundary > logStorage.lastLogIndex()) return;
        if (snapshotStorage.snapshot().lastIncludedTerm() == logStorage.termAt(boundary)) {
            List<LogEntry> snapshotHistory = appliedEntries.get(snapshotNode.nodeId());
            if (boundary <= snapshotHistory.size()
                && !snapshotHistory.get((int) boundary - 1).equals(logEntryAt(logNode, boundary))) {
                throw new InvariantViolation("Log Matching",
                    "same snapshot boundary term has a different entry at index " + boundary
                        + ": " + snapshotNode.nodeId() + "="
                        + snapshotHistory.get((int) boundary - 1) + " vs "
                        + logNode.nodeId() + "=" + logEntryAt(logNode, boundary)
                        + ", seed=" + seed + ", transitions=" + String.join(" | ",
                            eventLog.stream().filter(line -> line.contains(":transition:")
                                || line.contains(":snapshot-crash-recovery:")
                                || line.contains(":wal-recovery:")).toList()));
            }
        }
    }

    private LogEntry logEntryAt(RaftNode node, long index) {
        long offset = index - storages.get(node.nodeId()).durableState().logStartIndex();
        return node.log().get((int) offset);
    }

    private RaftNode currentLeader() {
        return nodes.values().stream()
            .filter(node -> node.role() == RaftNode.Role.LEADER
                && !transport.isDown(node.nodeId()))
            .sorted(Comparator.comparingLong(RaftNode::currentTerm).reversed()
                .thenComparing(RaftNode::nodeId))
            .findFirst().orElse(null);
    }

    private int committedClientWriteCount() {
        Set<String> committed = new HashSet<>();
        for (RaftNode node : nodes.values()) {
            List<LogEntry> history = appliedEntries.get(node.nodeId());
            int limit = (int) Math.min(node.commitIndex(), history.size());
            for (int i = 0; i < limit; i++) {
                String encoded = history.get(i).command();
                if (!isSimulationClientWrite(encoded)) continue;
                committed.add(KvCommand.decode(encoded).clientId());
            }
        }
        return committed.size();
    }

    private boolean isRequestCommitted(String clientId) {
        for (RaftNode node : nodes.values()) {
            List<LogEntry> history = appliedEntries.get(node.nodeId());
            int limit = (int) Math.min(node.commitIndex(), history.size());
            for (int i = 0; i < limit; i++) {
                try {
                    KvCommand command = KvCommand.decode(history.get(i).command());
                    if (clientId.equals(command.clientId()) && command.seq() == 1) return true;
                } catch (IllegalArgumentException notAKeyValueCommand) {
                    // Internal Raft entries are not client requests.
                }
            }
        }
        return false;
    }

    private WorkloadCoverage workloadCoverage() {
        long truncations = storages.values().stream()
            .mapToLong(InMemoryStorage::logTruncations).sum();
        long snapshotsTaken = storages.values().stream()
            .mapToLong(InMemoryStorage::snapshotsTaken).sum();
        long snapshotsInstalled = storages.values().stream()
            .mapToLong(InMemoryStorage::snapshotsInstalled).sum();
        ProbeStats putProbes = probeStats("PUT");
        ProbeStats casProbes = probeStats("CAS");
        ProbeStats deleteProbes = probeStats("DELETE");
        ProbeStats longIsolationProbes = probeStats(longIsolationWriteProbes, "PUT");
        return new WorkloadCoverage(requestedWrites, submittedWrites,
            maximumCommitIndex(), committedClientWriteCount(), truncations,
            leaderChangeDuringReplication, walRecoveries > 0, transport.seededDropCount(),
            partitionExercised, snapshotsTaken, snapshotsInstalled,
            snapshotCrashRecoveries > 0, clientHistory.size(),
            (int) clientHistory.stream().filter(HistoryOperation::outcomeUnknown).count(),
            clientHistoryChecked, clientHistoryViolations, invariantViolations.size(),
            putProbes.unknown(), casProbes.unknown(), deleteProbes.unknown(),
            putProbes.committed(), casProbes.committed(), deleteProbes.committed(),
            putProbes.lost(), casProbes.lost(), deleteProbes.lost(),
            majorityLeaderElectedDuringLongIsolation, longIsolationProbes.unknown(),
            longIsolationProbes.committed(), longIsolationProbes.lost());
    }

    private ProbeStats probeStats(String type) {
        return probeStats(unknownWriteProbes, type);
    }

    private ProbeStats probeStats(Map<String, String> probes, String type) {
        int unknown = 0;
        int committed = 0;
        for (Map.Entry<String, String> probe : probes.entrySet()) {
            if (!type.equals(probe.getValue())) continue;
            boolean timedOut = clientHistory.stream().anyMatch(operation ->
                operation.clientId().equals(probe.getKey()) && operation.outcomeUnknown());
            if (!timedOut) continue;
            unknown++;
            if (isRequestCommitted(probe.getKey())) committed++;
        }
        return new ProbeStats(unknown, committed, unknown - committed);
    }

    private record ProbeStats(int unknown, int committed, int lost) {}

    public record WorkloadCoverage(int requestedWrites, int submittedWrites,
                                   long committedIndex, int committedWrites,
                                   long followerLogTruncations,
                                   boolean leaderChangeDuringReplication,
                                   boolean crashAndWalRecovery, long messageDrops,
                                   boolean partitionExercised, long snapshotsTaken,
                                   long snapshotsInstalled,
                                   boolean crashDuringSnapshotCreation,
                                   int historyOperations, int unknownOutcomes,
                                   boolean historyChecked, long historyViolations,
                                   int invariantViolations,
                                   int unknownPutProbes, int unknownCasProbes,
                                   int unknownDeleteProbes,
                                   int committedUnknownPutProbes,
                                   int committedUnknownCasProbes,
                                   int committedUnknownDeleteProbes,
                                   int lostUnknownPutProbes,
                                   int lostUnknownCasProbes,
                                   int lostUnknownDeleteProbes,
                                   boolean majorityLeaderElectedDuringLongIsolation,
                                   int longIsolationUnknownProbes,
                                   int committedLongIsolationProbes,
                                   int lostLongIsolationProbes) {}

    private record ScheduledCall(int scheduledAt, int id, HistoryOperation.Type type,
                                 String key, String expected, String value,
                                 long timeoutMillis, String clientIdOverride,
                                 String preferredNode, boolean countsWorkloadWrite) {
        private ScheduledCall(int scheduledAt, int id, HistoryOperation.Type type,
                              String key, String expected, String value,
                              long timeoutMillis) {
            this(scheduledAt, id, type, key, expected, value, timeoutMillis,
                null, null, true);
        }
    }

    private static final class ClientCall {
        private final String id;
        private final String clientId;
        private final HistoryOperation.Type type;
        private final String key;
        private final String expected;
        private final String value;
        private final long sequence;
        private final String preferredNode;
        private final boolean countsWorkloadWrite;
        private final long invokeTime;
        private final long timeoutMillis;
        private long nextAttemptAt;
        private long targetIndex;
        private String targetNode;
        private Long readId;
        private String readNode;
        private boolean submitted;
        private boolean finished;

        private ClientCall(String id, String clientId, ScheduledCall scheduled,
                           long invokeTime) {
            this.id = id;
            this.clientId = clientId;
            this.type = scheduled.type();
            this.key = scheduled.key();
            this.expected = scheduled.expected();
            this.value = scheduled.value();
            this.sequence = scheduled.type() == HistoryOperation.Type.GET ? 0 : 1;
            this.preferredNode = scheduled.preferredNode();
            this.countsWorkloadWrite = scheduled.countsWorkloadWrite();
            this.invokeTime = invokeTime;
            this.timeoutMillis = scheduled.timeoutMillis();
        }
    }

    private record InvariantState(boolean down, RaftNode.Role role, long term,
                                  String votedFor, long logVersion, long commitIndex,
                                  long lastApplied, long snapshotIndex,
                                  long compactedThroughIndex) {}

    private record LeaderTerm(String nodeId, long term) {}
    private record CommittedEntry(String nodeId, long term, long commitIndex,
                                  LogEntry entry) {}

    private record SnapshotBoundary(long index, long term, byte[] data) {}

    private record LeaderLog(long logStartIndex, List<LogEntry> log) {
        private LeaderLog {
            log = List.copyOf(log);
        }

        private long lastIndex() {
            return logStartIndex + log.size() - 1;
        }

        private LogEntry entryAt(long index) {
            return log.get((int) (index - logStartIndex));
        }
    }

    private final class SimulationStateMachine implements SnapshotStateMachine {
        private final String nodeId;
        private final List<LogEntry> applied;
        private KvStateMachine stateMachine;
        private final Map<RequestId, Integer> appliedRequests = new HashMap<>();
        private final Map<Long, AppliedResult> resultByIndex = new HashMap<>();
        private final List<DeferredApply> deferredApply = new ArrayList<>();
        private boolean mutationUsed;

        private SimulationStateMachine(String nodeId, List<LogEntry> applied) {
            this.nodeId = nodeId;
            this.applied = applied;
            this.stateMachine = new KvStateMachine(
                mutation != SimulationMutation.DISABLE_DEDUPE);
        }

        @Override public void apply(LogEntry entry) {
            applied.add(entry);
            long index = applied.size();
            if ("NOOP".equals(entry.command())) return;
            KvCommand command = decodeCommand(entry);
            if (command == null) return;
            RequestId request = requestId(command);
            if (shouldSkipApply(command)) {
                if (request != null) {
                    resultByIndex.put(index, new AppliedResult(request, "OK"));
                    countMutationEffect(command, request);
                }
                return;
            }
            if (mutation == SimulationMutation.READ_BEFORE_APPLY
                && nodeId.equals(mutationTargetNode) && !mutationUsed
                && command.op() == KvCommand.Op.PUT) {
                mutationUsed = true;
                deferredApply.add(new DeferredApply(entry, index));
                if (request != null) {
                    resultByIndex.put(index, new AppliedResult(request, "OK"));
                }
                return;
            }
            applyActual(entry, command, request, index);
        }

        private boolean shouldSkipApply(KvCommand command) {
            if (mutation == SimulationMutation.SKIP_COMMITTED_APPLY
                && nodeId.equals(mutationTargetNode) && !mutationUsed) {
                mutationUsed = true;
                return true;
            }
            return mutation == SimulationMutation.ACK_DELETE_WITHOUT_APPLY
                && command.op() == KvCommand.Op.DELETE;
        }

        private void applyActual(LogEntry entry, KvCommand command, RequestId request,
                                 long index) {
            boolean alreadyApplied = request != null
                && stateMachine.dedupe().containsKey(request.clientId())
                && stateMachine.dedupe().get(request.clientId()).seq() >= request.sequence();
            String result = stateMachine.applyAndReturn(entry);
            if (request != null && result != null) {
                resultByIndex.put(index, new AppliedResult(request, result));
            }
            if (request != null) {
                if (!alreadyApplied) appliedRequests.merge(request, 1, Integer::sum);
            }
        }

        private KvCommand decodeCommand(LogEntry entry) {
            KvCommand command;
            try {
                return KvCommand.decode(entry.command());
            } catch (IllegalArgumentException notAKeyValueCommand) {
                return null;
            }
        }

        private String get(String key) {
            return stateMachine.get(key);
        }

        private String dedupeResult(String clientId, long sequence) {
            return stateMachine.dedupeResult(clientId, sequence);
        }

        private String resultAt(long index, String clientId, long sequence) {
            AppliedResult appliedResult = resultByIndex.get(index);
            RequestId request = new RequestId(clientId, sequence);
            return appliedResult != null && appliedResult.request().equals(request)
                ? appliedResult.result() : null;
        }

        private void countMutationEffect(KvCommand command, RequestId request) {
            if (request != null) appliedRequests.merge(request, 1, Integer::sum);
        }

        private RequestId requestId(KvCommand command) {
            if (command.clientId() == null || command.clientId().isEmpty()) return null;
            return new RequestId(command.clientId(), command.seq());
        }

        private Map<String, String> values() {
            return stateMachine.data();
        }

        private Map<String, KvStateMachine.DedupeEntry> dedupe() {
            return stateMachine.dedupe();
        }

        private void flushDeferredApply() {
            for (DeferredApply deferred : deferredApply) {
                KvCommand command = decodeCommand(deferred.entry());
                if (command != null) {
                    applyActual(deferred.entry(), command, requestId(command), deferred.index());
                }
            }
            deferredApply.clear();
        }

        private void applyIgnoringDedupeForMutationTest(LogEntry entry) {
            KvStateMachine withoutDedupe = new KvStateMachine(false);
            withoutDedupe.restoreSnapshot(stateMachine.snapshotBytes());
            String result = withoutDedupe.applyAndReturn(entry);
            stateMachine = withoutDedupe;
            KvCommand command = decodeCommand(entry);
            RequestId request = command == null ? null : requestId(command);
            if (request != null) {
                appliedRequests.merge(request, 1, Integer::sum);
                resultByIndex.put((long) applied.size() + 1,
                    new AppliedResult(request, result));
            }
        }

        private void checkExactlyOnce() {
            for (Map.Entry<RequestId, Integer> entry : appliedRequests.entrySet()) {
                if (entry.getValue() > 1) {
                    throw new InvariantViolation("Client Deduplication",
                        "request " + entry.getKey() + " changed state "
                            + entry.getValue() + " times");
                }
            }
        }

        @Override public byte[] snapshotBytes() {
            try (ByteArrayOutputStream bytes = new ByteArrayOutputStream();
                 DataOutputStream output = new DataOutputStream(bytes)) {
                output.writeInt(applied.size());
                for (LogEntry entry : applied) {
                    output.writeLong(entry.term());
                    output.writeUTF(entry.command());
                }
                output.flush();
                return bytes.toByteArray();
            } catch (IOException impossible) {
                throw new IllegalStateException("Could not encode simulation snapshot", impossible);
            }
        }

        @Override public void restoreSnapshot(byte[] snapshot) {
            applied.clear();
            stateMachine.restoreSnapshot(new byte[0]);
            appliedRequests.clear();
            resultByIndex.clear();
            try (DataInputStream input = new DataInputStream(
                new ByteArrayInputStream(snapshot))) {
                int count = input.readInt();
                if (count < 0 || count > 10_000_000) {
                    throw new IOException("Invalid snapshot entry count " + count);
                }
                for (int i = 0; i < count; i++) {
                    LogEntry entry = new LogEntry(input.readLong(), input.readUTF());
                    applied.add(entry);
                    if (!"NOOP".equals(entry.command())) {
                        KvCommand command = decodeCommand(entry);
                        if (command != null) applyActual(entry, command, requestId(command), i + 1L);
                    }
                }
                if (input.available() != 0) throw new IOException("Trailing snapshot data");
            } catch (IOException error) {
                throw new IllegalArgumentException("Invalid simulation snapshot", error);
            }
        }

        private record RequestId(String clientId, long sequence) {}
        private record AppliedResult(RequestId request, String result) {}
        private record DeferredApply(LogEntry entry, long index) {}
    }

    public long seed() { return seed; }
    public long leaderCount() {
        return nodes.values().stream()
            .filter(node -> node.role() == RaftNode.Role.LEADER
                && !transport.isDown(node.nodeId()))
            .count();
    }
    public Map<String, RaftNode> nodes() { return Map.copyOf(nodes); }
    public List<String> eventLog() { return List.copyOf(eventLog); }
    public List<HistoryOperation> clientHistory() { return List.copyOf(clientHistory); }
    public Set<String> invariantViolationNames() {
        return Set.copyOf(invariantViolations);
    }

    static final class MutationDetected extends RuntimeException {
        private final String invariant;

        private MutationDetected(String invariant) {
            super(invariant);
            this.invariant = invariant;
        }

        String invariant() { return invariant; }
    }
    public long maximumCommitIndex() {
        return nodes.values().stream().mapToLong(RaftNode::commitIndex).max().orElse(0);
    }
    public long maximumAppliedIndex() {
        return nodes.values().stream().mapToLong(RaftNode::lastApplied).max().orElse(0);
    }
    public int maximumAppliedEntryCount() {
        return appliedEntries.values().stream().mapToInt(List::size).max().orElse(0);
    }
    public int appliedEntryCount(String nodeId) {
        return appliedEntries.get(nodeId).size();
    }
    public SimulatedTransport transport() { return transport; }
    public SimulatedClock clock() { return clock; }
}
