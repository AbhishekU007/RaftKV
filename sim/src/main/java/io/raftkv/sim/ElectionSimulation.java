package io.raftkv.sim;

import io.raftkv.core.LogEntry;
import io.raftkv.core.RaftNode;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Queue;
import java.util.Random;
import java.util.Set;

/** Runs a deterministic Raft simulation and checks safety after every tick and message. */
public final class ElectionSimulation {
    private static final String CLIENT_WRITE_PREFIX = "SIM_WRITE:";
    private static final long FAULTED_WORKLOAD_MILLIS = 6_000;
    private static final long RECOVERY_MILLIS = 1_500;
    private static final int WORKLOAD_TICK_MILLIS = 10;

    private final Map<String, RaftNode> nodes = new LinkedHashMap<>();
    private final Map<String, InMemoryStorage> storages = new LinkedHashMap<>();
    private final Map<String, List<LogEntry>> appliedEntries = new LinkedHashMap<>();
    private final SimulatedClock clock;
    private final SimulatedTransport transport;
    private final long seed;
    private final List<String> eventLog = new ArrayList<>();
    private final Map<String, Map<Long, List<LogEntry>>> leaderLogHistory = new HashMap<>();
    private Map<String, InvariantState> lastValidatedState = Map.of();
    private boolean workloadStarted;
    private boolean leaderChangeDuringReplication;
    private boolean partitionExercised;
    private int requestedWrites;
    private int submittedWrites;
    private int walRecoveries;

    public ElectionSimulation(int size, long seed) {
        this.seed = seed;
        this.clock = new SimulatedClock();
        this.transport = new SimulatedTransport(clock, seed);
        Set<String> ids = new LinkedHashSet<>();
        for (int i = 0; i < size; i++) ids.add("N" + i);
        for (String id : ids) {
            InMemoryStorage storage = new InMemoryStorage();
            storages.put(id, storage);
            transport.registerStorage(id, storage);
            appliedEntries.put(id, new ArrayList<>());
        }
        for (String id : ids) nodes.put(id, createNode(id, storages.get(id)));
    }

    public void run(long milliseconds) {
        for (long elapsed = 0; elapsed < milliseconds; elapsed++) step(1);
    }

    /** Drives 20-200 unique writes while partition, crash/restart, and message faults are active. */
    public WorkloadCoverage runFaultedWorkload(int writeCount) {
        if (workloadStarted) throw new IllegalStateException("Workload already started");
        if (writeCount < 20 || writeCount > 200) {
            throw new IllegalArgumentException("writeCount must be between 20 and 200");
        }
        workloadStarted = true;
        requestedWrites = writeCount;

        Random workloadRandom = new Random(seed ^ 0x5EED5EEDC0FFEE1L);
        int partitionAt = (85 + workloadRandom.nextInt(66)) * WORKLOAD_TICK_MILLIS;
        int partitionDuration = (50 + workloadRandom.nextInt(26)) * WORKLOAD_TICK_MILLIS;
        int crashAt = (260 + workloadRandom.nextInt(151)) * WORKLOAD_TICK_MILLIS;
        int crashDuration = (25 + workloadRandom.nextInt(36)) * WORKLOAD_TICK_MILLIS;
        List<Integer> writeTimes = new ArrayList<>(writeCount);
        for (int i = 0; i < writeCount; i++) {
            writeTimes.add((25 + workloadRandom.nextInt(551)) * WORKLOAD_TICK_MILLIS);
        }
        writeTimes.set(0, partitionAt + WORKLOAD_TICK_MILLIS);
        writeTimes.sort(Integer::compareTo);

        Queue<String> pendingWrites = new ArrayDeque<>();
        int nextWrite = 0;
        String partitionedNode = null;
        String crashedNode = null;

        for (int elapsed = 0; elapsed < FAULTED_WORKLOAD_MILLIS;
             elapsed += WORKLOAD_TICK_MILLIS) {
            if (elapsed == partitionAt) {
                partitionedNode = isolateCurrentLeader(workloadRandom);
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

            while (nextWrite < writeTimes.size() && writeTimes.get(nextWrite) <= elapsed) {
                pendingWrites.add(CLIENT_WRITE_PREFIX + seed + ":" + nextWrite);
                nextWrite++;
            }
            submitPendingWrite(pendingWrites);
            step(WORKLOAD_TICK_MILLIS);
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
            submitPendingWrite(pendingWrites);
            step(WORKLOAD_TICK_MILLIS);
        }

        if (!pendingWrites.isEmpty() || submittedWrites != requestedWrites) {
            throw new AssertionError("seed=" + seed + " submitted " + submittedWrites
                + " of " + requestedWrites + " scheduled writes; pending="
                + pendingWrites.size() + ", leaders=" + leaderCount() + ", clock="
                + clock.millis() + ", nodes=" + nodes.values().stream()
                    .map(node -> node.nodeId() + ":" + node.role() + "/t"
                        + node.currentTerm() + "/commit" + node.commitIndex()
                        + "/log" + node.log().size()).toList()
                + ", traceTail=" + String.join("\n", eventLog.stream()
                    .skip(Math.max(0, eventLog.size() - 40L)).toList()));
        }
        if (leaderCount() != 1) {
            throw new AssertionError("seed=" + seed
                + " did not quiesce to exactly one leader after faults stopped");
        }
        if (committedClientWriteCount() == 0) {
            throw new AssertionError("seed=" + seed + " committed no client writes");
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
        return new RaftNode(id, peers, clock, transport, storage,
            new SeededRandom(seed + id.hashCode())).attachStateMachine(
                appliedEntries.get(id)::add);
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
        }
    }

    private void submitPendingWrite(Queue<String> pendingWrites) {
        String command = pendingWrites.peek();
        if (command == null) return;
        RaftNode leader = currentLeader();
        if (leader == null || transport.isDown(leader.nodeId())) return;
        if (leader.propose(command)) {
            pendingWrites.remove();
            submittedWrites++;
            eventLog.add(clock.millis() + ":client-propose:" + leader.nodeId()
                + ":" + command);
            checkAllInvariants();
        }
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
            throw new InvariantViolation("Persistence Before Reply", persistenceViolation);
        }
        Map<String, InvariantState> state = invariantState();
        // A repeated heartbeat with unchanged Raft state reuses the prior full check.
        if (state.equals(lastValidatedState)) return;
        checkElectionSafety();
        checkLeaderAppendOnly();
        checkLogMatching();
        checkLeaderCompleteness();
        checkStateMachineSafety();
        lastValidatedState = state;
    }

    private Map<String, InvariantState> invariantState() {
        Map<String, InvariantState> state = new LinkedHashMap<>();
        for (RaftNode node : nodes.values()) {
            state.put(node.nodeId(), new InvariantState(transport.isDown(node.nodeId()),
                node.role(), node.currentTerm(), node.votedFor(),
                storages.get(node.nodeId()).version(), node.commitIndex(), node.lastApplied()));
        }
        return Map.copyOf(state);
    }

    private void checkCommitAdvance(RaftNode node, long previousCommit) {
        if (node.role() == RaftNode.Role.LEADER) {
            checkCurrentTermCommit(previousCommit, node.currentTerm(),
                node.commitIndex(), node.log());
        }
    }

    private void recordTransition(RaftNode node, RaftNode.Role beforeRole, long beforeTerm) {
        if (beforeRole != node.role() || beforeTerm != node.currentTerm()) {
            if (node.role() == RaftNode.Role.LEADER
                && (beforeRole != RaftNode.Role.LEADER || beforeTerm != node.currentTerm())
                && hasUncommittedClientWrite()) {
                leaderChangeDuringReplication = true;
            }
            eventLog.add(clock.millis() + ":transition:" + node.nodeId() + ":"
                + beforeRole + "->" + node.role() + ":term " + beforeTerm + "->"
                + node.currentTerm());
        }
    }

    private boolean hasUncommittedClientWrite() {
        for (RaftNode node : nodes.values()) {
            List<LogEntry> log = node.log();
            for (int index = (int) Math.min(node.commitIndex(), log.size());
                 index < log.size(); index++) {
                if (log.get(index).command().startsWith(CLIENT_WRITE_PREFIX)) return true;
            }
        }
        return false;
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
            Map<Long, List<LogEntry>> terms =
                leaderLogHistory.computeIfAbsent(node.nodeId(), ignored -> new HashMap<>());
            List<LogEntry> before =
                terms.putIfAbsent(node.currentTerm(), List.copyOf(node.log()));
            if (before != null && before.size() > node.log().size()) {
                throw new InvariantViolation("Leader Append-Only",
                    "leader " + node.nodeId() + " shortened its log in term "
                        + node.currentTerm());
            }
            if (before != null) {
                for (int i = 0; i < before.size(); i++) {
                    if (!before.get(i).equals(node.log().get(i))) {
                        throw new InvariantViolation("Leader Append-Only",
                            "leader " + node.nodeId() + " overwrote index " + (i + 1));
                    }
                }
            }
        }
    }

    private void checkLogMatching() {
        List<RaftNode> active = nodes.values().stream()
            .filter(node -> !transport.isDown(node.nodeId()))
            .toList();
        checkLogMatching(active.stream().map(RaftNode::log).toList());
    }

    private void checkLeaderCompleteness() {
        List<LeaderSnapshot> snapshots = new ArrayList<>();
        for (RaftNode node : nodes.values()) {
            if (transport.isDown(node.nodeId())) continue;
            snapshots.add(new LeaderSnapshot(
                node.nodeId(), node.currentTerm(), node.commitIndex(), node.log(),
                node.role() == RaftNode.Role.LEADER));
        }
        checkLeaderCompleteness(snapshots);
    }

    private void checkStateMachineSafety() {
        Map<Long, LogEntry> appliedByIndex = new HashMap<>();
        for (RaftNode node : nodes.values()) {
            if (transport.isDown(node.nodeId())) continue;
            for (int index = 1; index <= node.lastApplied(); index++) {
                LogEntry entry = node.log().get(index - 1);
                LogEntry existing = appliedByIndex.putIfAbsent((long) index, entry);
                if (existing != null && !existing.equals(entry)) {
                    throw new InvariantViolation("State Machine Safety",
                        "nodes applied different entries at index " + index);
                }
            }
        }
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
            List<LogEntry> log = node.log();
            int limit = (int) Math.min(node.commitIndex(), log.size());
            for (int i = 0; i < limit; i++) {
                String command = log.get(i).command();
                if (command.startsWith(CLIENT_WRITE_PREFIX)) committed.add(command);
            }
        }
        return committed.size();
    }

    private WorkloadCoverage workloadCoverage() {
        long truncations = storages.values().stream()
            .mapToLong(InMemoryStorage::logTruncations).sum();
        return new WorkloadCoverage(requestedWrites, submittedWrites,
            maximumCommitIndex(), committedClientWriteCount(), truncations,
            leaderChangeDuringReplication, walRecoveries > 0, transport.seededDropCount(),
            partitionExercised);
    }

    public record WorkloadCoverage(int requestedWrites, int submittedWrites,
                                   long committedIndex, int committedWrites,
                                   long followerLogTruncations,
                                   boolean leaderChangeDuringReplication,
                                   boolean crashAndWalRecovery, long messageDrops,
                                   boolean partitionExercised) {}

    private record InvariantState(boolean down, RaftNode.Role role, long term,
                                  String votedFor, long logVersion, long commitIndex,
                                  long lastApplied) {}

    public long seed() { return seed; }
    public long leaderCount() {
        return nodes.values().stream()
            .filter(node -> node.role() == RaftNode.Role.LEADER
                && !transport.isDown(node.nodeId()))
            .count();
    }
    public Map<String, RaftNode> nodes() { return Map.copyOf(nodes); }
    public List<String> eventLog() { return List.copyOf(eventLog); }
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
