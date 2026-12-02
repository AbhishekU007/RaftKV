package io.raftkv.sim;

import io.raftkv.checker.HistoryOperation;
import io.raftkv.checker.LinearizabilityChecker;
import io.raftkv.core.LogEntry;
import io.raftkv.core.MessageTypes.AppendEntriesReply;
import io.raftkv.core.MessageTypes.RequestVote;
import io.raftkv.core.MessageTypes.RequestVoteReply;
import io.raftkv.core.RaftNode;
import io.raftkv.statemachine.KvCommand;
import org.junit.jupiter.api.Test;

import java.io.BufferedWriter;
import java.io.OutputStreamWriter;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Random;
import java.util.zip.GZIPOutputStream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

final class ElectionSimulationTest {
    private static final int DEFAULT_SIMULATION_SEEDS = 500;

    @Test
    void continuousFaultedClientWorkloadCommitsAcrossConfiguredSeeds() throws Exception {
        int seedCount = Integer.getInteger(
            "raftkv.simulationSeeds", DEFAULT_SIMULATION_SEEDS);
        long seedStart = Integer.getInteger("raftkv.simulationSeedStart", 1);
        long seedEnd = seedStart + seedCount;
        assertTrue(seedCount > 0, "simulation seed count must be positive");
        List<ElectionSimulation.WorkloadCoverage> runCoverage = new ArrayList<>();
        List<Long> committedIndices = new ArrayList<>();
        StringBuilder historyCsv = new StringBuilder(
            "seed,node_count,operations,unknown_outcomes,unknown_put,unknown_cas,"
                + "unknown_delete,committed_probe_put,committed_probe_cas,"
                + "committed_probe_delete,lost_probe_put,lost_probe_cas,"
                + "lost_probe_delete,history_checked,violations\n");
        StringBuilder csv = new StringBuilder("seed,nodes,requested_writes,submitted_writes,"
            + "committed_index,committed_writes,follower_log_truncations,"
            + "leader_change_during_replication,crash_wal_recovery,message_drops,"
            + "partition_exercised,snapshots_taken,snapshots_installed,"
            + "crash_during_snapshot_creation\n");
        Path results = Path.of("../docs/results");
        Files.createDirectories(results);
        String historyName = "phase5-linearizability-histories-" + seedCount + ".csv.gz";
        Path historyPath = results.resolve(historyName);
        Path historyTempPath = results.resolve(historyName + ".tmp");
        try {
            try (BufferedWriter historyWriter = new BufferedWriter(new OutputStreamWriter(
                new GZIPOutputStream(Files.newOutputStream(historyTempPath)),
                StandardCharsets.UTF_8))) {
                historyWriter.write(
                    "seed,operation_id,client_id,sequence,type,key,expected,value,invoke_time,"
                        + "return_time,timeout_observed_at,outcome,result_value,"
                        + "result_value_is_null,cas_success\n");
                for (long seed = seedStart; seed < seedEnd; seed++) {
                    int size = 3 + (int) (seed % 3) * 2;
                    int writeCount = 20 + new Random(seed).nextInt(181);
                    ElectionSimulation simulation = new ElectionSimulation(size, seed);
                    ElectionSimulation.WorkloadCoverage coverage =
                        simulation.runFaultedWorkload(writeCount);
                    assertEquals(writeCount, coverage.submittedWrites(),
                        "seed=" + seed + " did not submit its complete workload");
                    assertTrue(coverage.committedIndex() > 0,
                        "seed=" + seed + " committed no entries");
                    assertTrue(coverage.committedWrites() > 0,
                        "seed=" + seed + " committed no client writes");
                    assertTrue(simulation.maximumAppliedIndex() > 0,
                        "seed=" + seed + " applied no entries");
                    assertTrue(coverage.partitionExercised(),
                        "seed=" + seed + " did not exercise its scheduled partition");
                    assertTrue(coverage.crashAndWalRecovery(),
                        "seed=" + seed + " did not recover its crashed node from modeled WAL");
                    assertTrue(coverage.historyChecked(),
                        "seed=" + seed + " did not run the linearizability checker");
                    assertEquals(0, coverage.historyViolations(),
                        "seed=" + seed + " had a linearizability violation");
                    assertTrue(coverage.unknownOutcomes() > 0,
                        "seed=" + seed + " did not record an outcome-unknown timeout");
                    assertEquals(1, coverage.unknownPutProbes(),
                        "seed=" + seed + " did not time out an isolated-leader PUT");
                    assertEquals(1, coverage.unknownCasProbes(),
                        "seed=" + seed + " did not time out an isolated-leader CAS");
                    assertEquals(1, coverage.unknownDeleteProbes(),
                        "seed=" + seed + " did not time out an isolated-leader DELETE");
                    assertEquals(1, coverage.committedUnknownPutProbes()
                            + coverage.lostUnknownPutProbes(),
                        "seed=" + seed + " PUT probe outcome is unaccounted");
                    assertEquals(1, coverage.committedUnknownCasProbes()
                            + coverage.lostUnknownCasProbes(),
                        "seed=" + seed + " CAS probe outcome is unaccounted");
                    assertEquals(1, coverage.committedUnknownDeleteProbes()
                            + coverage.lostUnknownDeleteProbes(),
                        "seed=" + seed + " DELETE probe outcome is unaccounted");
                    assertEquals(coverage.historyOperations(), simulation.clientHistory().size());
                    assertEquals(4, simulation.clientHistory().stream()
                        .map(HistoryOperation::type).distinct().count(),
                        "seed=" + seed + " must exercise all four KV operation types");
                    runCoverage.add(coverage);
                    committedIndices.add(coverage.committedIndex());
                    historyCsv.append(seed).append(',').append(size).append(',')
                        .append(coverage.historyOperations()).append(',')
                        .append(coverage.unknownOutcomes()).append(',')
                        .append(coverage.unknownPutProbes()).append(',')
                        .append(coverage.unknownCasProbes()).append(',')
                        .append(coverage.unknownDeleteProbes()).append(',')
                        .append(coverage.committedUnknownPutProbes()).append(',')
                        .append(coverage.committedUnknownCasProbes()).append(',')
                        .append(coverage.committedUnknownDeleteProbes()).append(',')
                        .append(coverage.lostUnknownPutProbes()).append(',')
                        .append(coverage.lostUnknownCasProbes()).append(',')
                        .append(coverage.lostUnknownDeleteProbes()).append(',')
                        .append(coverage.historyChecked()).append(',')
                        .append(coverage.historyViolations()).append('\n');
                appendOperationHistory(historyWriter, seed, simulation.clientHistory());
                    csv.append(seed).append(',').append(size).append(',')
                        .append(coverage.requestedWrites()).append(',')
                        .append(coverage.submittedWrites()).append(',')
                        .append(coverage.committedIndex()).append(',')
                        .append(coverage.committedWrites()).append(',')
                        .append(coverage.followerLogTruncations()).append(',')
                        .append(coverage.leaderChangeDuringReplication()).append(',')
                        .append(coverage.crashAndWalRecovery()).append(',')
                        .append(coverage.messageDrops()).append(',')
                        .append(coverage.partitionExercised()).append(',')
                        .append(coverage.snapshotsTaken()).append(',')
                        .append(coverage.snapshotsInstalled()).append(',')
                        .append(coverage.crashDuringSnapshotCreation()).append('\n');
                }
            }
            Files.move(historyTempPath, historyPath,
                java.nio.file.StandardCopyOption.REPLACE_EXISTING);
        } finally {
            Files.deleteIfExists(historyTempPath);
        }
        writePhaseFourResults(runCoverage, committedIndices, csv, seedCount);
        writePhaseFiveResults(runCoverage, historyCsv, seedCount);
        assertTrue(runCoverage.stream().anyMatch(result -> result.snapshotsTaken() > 0),
            "seed set must take at least one snapshot");
        assertTrue(runCoverage.stream().anyMatch(result -> result.snapshotsInstalled() > 0),
            "seed set must install a snapshot on a lagging follower");
        assertTrue(runCoverage.stream().anyMatch(
            ElectionSimulation.WorkloadCoverage::crashDuringSnapshotCreation),
            "seed set must recover from a crash during snapshot creation");
    }

    @Test
    void replayFromSeedProducesIdenticalEventLog() {
        ElectionSimulation first = new ElectionSimulation(5, 48213);
        ElectionSimulation second = new ElectionSimulation(5, 48213);

        first.run(5000);
        second.run(5000);

        assertEquals(first.eventLog(), second.eventLog());
        assertTrue(!first.eventLog().isEmpty());
    }

    @Test
    void electionSafetyCheckerFailsWhenTwoLeadersShareATerm() {
        assertThrows(ElectionSafetyViolation.class, () ->
            ElectionSimulation.checkElectionSafety(List.of(
                new ElectionSimulation.Leader("N1", 7),
                new ElectionSimulation.Leader("N2", 7))));
    }

    @Test
    void seed2531ElectsBeforeFiveSeconds() {
        ElectionSimulation simulation = new ElectionSimulation(5, 2531);
        simulation.run(5000);
        assertTrue(simulation.leaderElectionCount() >= 1, "seed=2531, size=5");
    }

    @Test
    void seed2531FiveSecondTraceIsRecorded() throws Exception {
        ElectionSimulation simulation = new ElectionSimulation(5, 2531);
        simulation.run(5000);
        Path trace = Path.of("build/reports/seed2531-five-second-trace.txt");
        Files.createDirectories(trace.getParent());
        StringBuilder report = new StringBuilder();
        report.append("seed=2531 size=5 horizonMs=5000 leaderCount=")
            .append(simulation.leaderCount())
            .append(" leaderElectionCount=").append(simulation.leaderElectionCount())
            .append(" electionMessageCount=").append(simulation.electionMessageCount())
            .append('\n');
        simulation.eventLog().forEach(line -> report.append(line).append('\n'));
        Files.writeString(trace, report.toString());
        assertTrue(simulation.leaderElectionCount() >= 1);
        assertTrue(simulation.eventLog().stream()
                .filter(line -> line.contains(":drop:")
                    && (line.contains(":AppendEntries:")
                        || line.contains(":AppendEntriesReply:")))
                .filter(line -> eventTime(line) >= 4500)
                .findAny().isPresent(),
            "seed trace should record late AppendEntries loss explicitly");
    }

    @Test
    void logMatchingCheckerFiresOnCorruptedSharedTermIndex() {
        assertThrows(InvariantViolation.class, () ->
            ElectionSimulation.checkLogMatching(List.of(
                List.of(new LogEntry(1, "A"), new LogEntry(2, "X")),
                List.of(new LogEntry(1, "B"), new LogEntry(2, "X")))));
    }

    @Test
    void leaderCompletenessCheckerFiresOnLaterLeaderMissingCommit() {
        LogEntry committed = new LogEntry(1, "C");
        assertThrows(InvariantViolation.class, () ->
            ElectionSimulation.checkLeaderCompleteness(List.of(
                new ElectionSimulation.LeaderSnapshot(
                    "N1", 1, 1, List.of(committed), false),
                new ElectionSimulation.LeaderSnapshot(
                    "N2", 2, 0, List.of(), true))));
    }

    @Test
    void simulatorRejectsPriorTermCommitAdvance() {
        assertThrows(InvariantViolation.class, () ->
            ElectionSimulation.checkCurrentTermCommit(1, 2, 2,
                List.of(new LogEntry(1, "prefix"), new LogEntry(1, "old-term-entry"))));
    }

    @Test
    void simulatorDetectsRpcReplyBeforeDurableVote() {
        ElectionSimulation simulation = new ElectionSimulation(3, 991);
        simulation.transport().send("N0", "N1",
            new RequestVoteReply(1, "N0", true));

        assertThrows(InvariantViolation.class, simulation::checkAllInvariants);
    }

    @Test
    void simulatorDetectsLogTruncationBeforeSnapshotDurabilityMutation() {
        ElectionSimulation simulation = new ElectionSimulation(3, 812);
        simulation.truncateBeforeSnapshotForMutationTest("N0", 1);
        assertThrows(InvariantViolation.class, simulation::checkAllInvariants);
    }

    @Test
    void linearizabilityCheckerRejectsStaleReadFromDeposedLeaderMutation() {
        List<HistoryOperation> history = List.of(
            HistoryOperation.completed("write", "client-write", 1,
                HistoryOperation.Type.PUT, "key", null, "new", 1, 2,
                HistoryOperation.Result.writeOk()),
            HistoryOperation.completed("deposed-leader-read", "client-read", 0,
                HistoryOperation.Type.GET, "key", null, null, 3, 4,
                HistoryOperation.Result.read("old")));

        assertFalse(new LinearizabilityChecker().check(history).linearizable());
    }

    @Test
    void invariantCheckerDetectsDuplicateApplyOfRetriedWriteMutation() {
        ElectionSimulation simulation = new ElectionSimulation(3, 813);
        LogEntry retried = new LogEntry(1,
            KvCommand.put("retry-client", 1, "key", "value").encode());
        simulation.duplicateApplyIgnoringDedupeForMutationTest("N0", retried);
        simulation.duplicateApplyIgnoringDedupeForMutationTest("N0", retried);

        assertThrows(InvariantViolation.class, simulation::checkAllInvariants);
    }

    @Test
    void invariantCheckerDetectsAppendReplyForUnsyncedWalEntryMutation() {
        ElectionSimulation simulation = new ElectionSimulation(3, 814);
        simulation.appendUnsyncedLogForMutationTest("N0",
            new LogEntry(0, KvCommand.put("unsynced", 1, "key", "value").encode()));
        simulation.transport().send("N0", "N1",
            new AppendEntriesReply(0, "N0", true, 0, 1, 0, 1));

        assertThrows(InvariantViolation.class, simulation::checkAllInvariants);
    }

    @Test
    void simulatedRequestVoteHandlerPersistsBeforeReply() {
        ElectionSimulation simulation = new ElectionSimulation(3, 992);
        simulation.nodes().get("N1").onMessage("N0",
            new RequestVote(1, "N0", 0, 0));

        assertDoesNotThrow(simulation::checkAllInvariants);
    }

    @Test
    void faultedWorkloadExercisesConflictRepairDuringLeaderChange() {
        ElectionSimulation simulation = new ElectionSimulation(3, 1);
        ElectionSimulation.WorkloadCoverage coverage =
            simulation.runFaultedWorkload(20);

        assertTrue(coverage.followerLogTruncations() > 0,
            "faulted leader suffix must be truncated during catch-up");
        assertTrue(coverage.leaderChangeDuringReplication(),
            "a leader change must overlap an uncommitted client write");
    }

    @Test
    void continuousWorkloadRecoversElectionForSeed1290() {
        int writes = 20 + new Random(1290).nextInt(181);
        ElectionSimulation simulation = new ElectionSimulation(3, 1290);
        ElectionSimulation.WorkloadCoverage coverage = simulation.runFaultedWorkload(writes);
        assertEquals(writes, coverage.submittedWrites());
        assertTrue(coverage.snapshotsTaken() > 0,
            "workload must create and compact a state-machine snapshot");
        assertTrue(coverage.snapshotsInstalled() > 0,
            "a lagging follower must receive InstallSnapshot");
        assertTrue(coverage.crashDuringSnapshotCreation(),
            "snapshot creation crash must recover from the durable image");
    }

    @Test
    void leaderCompletenessUsesTheCommitSetAtEachLeadershipChange() {
        int writes = 20 + new Random(621).nextInt(181);
        ElectionSimulation simulation = new ElectionSimulation(3, 621);

        ElectionSimulation.WorkloadCoverage coverage =
            simulation.runFaultedWorkload(writes);

        assertTrue(coverage.historyChecked());
        assertEquals(0, coverage.historyViolations());
        assertTrue(coverage.committedIndex() > 0);
    }

    @Test
    void leaderCompletenessUsesWalStartWhileSnapshotCompactionIsPending() {
        int writes = 20 + new Random(731).nextInt(181);
        ElectionSimulation simulation = new ElectionSimulation(7, 731);

        ElectionSimulation.WorkloadCoverage coverage =
            simulation.runFaultedWorkload(writes);

        assertTrue(coverage.snapshotsTaken() > 0);
        assertTrue(coverage.crashDuringSnapshotCreation());
        assertTrue(coverage.historyChecked());
        assertEquals(0, coverage.historyViolations());
    }

    @Test
    void afterFaultsStopHealthyClustersElectAndCommitWithinBoundedTime() {
        for (int size : List.of(3, 5, 7)) {
            ElectionSimulation simulation = new ElectionSimulation(size, 7000 + size);
            simulation.run(700);
            simulation.transport().setFaultsEnabled(false);
            simulation.transport().heal();
            simulation.run(2000);

            assertEquals(1, simulation.leaderCount(),
                "cluster size=" + size + " after faults stop");
            RaftNode leader = simulation.nodes().values().stream()
                .filter(node -> node.role() == RaftNode.Role.LEADER)
                .findFirst().orElseThrow();
            long writeIndex = leader.log().size() + 1;
            assertTrue(leader.propose("WRITE:quiesce-" + size));
            simulation.run(1000);

            RaftNode currentLeader = simulation.nodes().values().stream()
                .filter(node -> node.role() == RaftNode.Role.LEADER)
                .findFirst().orElseThrow();
            assertTrue(currentLeader.commitIndex() >= writeIndex,
                "write at index " + writeIndex + " did not commit in " + size
                    + "-node cluster; leaderLog=" + currentLeader.log()
                    + ", commitIndex=" + currentLeader.commitIndex()
                    + ", traceTail=" + String.join("\n", simulation.eventLog().stream()
                        .skip(Math.max(0, simulation.eventLog().size() - 30L)).toList()));
            simulation.checkAllInvariants();
        }
    }

    private static long eventTime(String event) {
        return Long.parseLong(event.substring(0, event.indexOf(':')));
    }

    private static void writePhaseFourResults(
        List<ElectionSimulation.WorkloadCoverage> coverage,
        List<Long> committedIndices,
        StringBuilder csv,
        int seedCount) throws Exception {
        List<Long> sorted = committedIndices.stream().sorted().toList();
        long minimum = sorted.get(0);
        long maximum = sorted.get(sorted.size() - 1);
        double median = median(sorted);
        long seedsWithSnapshots = coverage.stream()
            .filter(result -> result.snapshotsTaken() > 0).count();
        long seedsWithInstall = coverage.stream()
            .filter(result -> result.snapshotsInstalled() > 0).count();
        long seedsWithSnapshotCrash = coverage.stream()
            .filter(ElectionSimulation.WorkloadCoverage::crashDuringSnapshotCreation).count();
        Path results = Path.of("../docs/results");
        Files.createDirectories(results);
        String reportName = "phase4-simulation-results-" + seedCount;
        Files.writeString(results.resolve(reportName + ".csv"), csv);
        String report = """
            # Phase 4 Snapshot Simulation Results (%d seeds)

            - Workload: continuous seeded client writes with partitions, crashes, recovery, loss, and duplication
            - Committed index per seed: min=%d, median=%s, max=%d
            - Seeds with a local snapshot taken: %d
            - Seeds installing a snapshot on a lagging follower: %d
            - Seeds recovering after a crash during snapshot creation: %d
            - Per-seed counts and outcomes: [%s.csv](./%s.csv)

            The simulator checks all five Raft invariants and snapshot durability after each tick and delivered message.
            Snapshot payloads in the simulator include applied log history, and production KV snapshots include the dedupe table.
            """.formatted(seedCount, minimum, String.format(Locale.ROOT, "%.1f", median),
                maximum, seedsWithSnapshots, seedsWithInstall, seedsWithSnapshotCrash,
                reportName, reportName);
        Files.writeString(results.resolve(reportName + ".md"), report);
    }

    private static void writePhaseFiveResults(
        List<ElectionSimulation.WorkloadCoverage> coverage,
        StringBuilder csv,
        int seedCount) throws Exception {
        long historiesChecked = coverage.stream()
            .filter(ElectionSimulation.WorkloadCoverage::historyChecked).count();
        long violations = coverage.stream()
            .mapToLong(ElectionSimulation.WorkloadCoverage::historyViolations).sum();
        long operations = coverage.stream()
            .mapToLong(ElectionSimulation.WorkloadCoverage::historyOperations).sum();
        long unknownOutcomes = coverage.stream()
            .mapToLong(ElectionSimulation.WorkloadCoverage::unknownOutcomes).sum();
        long unknownPut = coverage.stream()
            .mapToLong(ElectionSimulation.WorkloadCoverage::unknownPutProbes).sum();
        long unknownCas = coverage.stream()
            .mapToLong(ElectionSimulation.WorkloadCoverage::unknownCasProbes).sum();
        long unknownDelete = coverage.stream()
            .mapToLong(ElectionSimulation.WorkloadCoverage::unknownDeleteProbes).sum();
        long committedPut = coverage.stream()
            .mapToLong(ElectionSimulation.WorkloadCoverage::committedUnknownPutProbes).sum();
        long committedCas = coverage.stream()
            .mapToLong(ElectionSimulation.WorkloadCoverage::committedUnknownCasProbes).sum();
        long committedDelete = coverage.stream()
            .mapToLong(ElectionSimulation.WorkloadCoverage::committedUnknownDeleteProbes).sum();
        long lostPut = coverage.stream()
            .mapToLong(ElectionSimulation.WorkloadCoverage::lostUnknownPutProbes).sum();
        long lostCas = coverage.stream()
            .mapToLong(ElectionSimulation.WorkloadCoverage::lostUnknownCasProbes).sum();
        long lostDelete = coverage.stream()
            .mapToLong(ElectionSimulation.WorkloadCoverage::lostUnknownDeleteProbes).sum();
        Path results = Path.of("../docs/results");
        Files.createDirectories(results);
        String reportName = "phase5-linearizability-results-" + seedCount;
        Files.writeString(results.resolve(reportName + ".csv"), csv);
        String historyName = "phase5-linearizability-histories-" + seedCount + ".csv.gz";
        String report = """
            # Phase 5 Linearizability Simulation Results (%d seeds)

            - Histories checked: %d
            - Linearizability violations: %d
            - Client operations recorded: %d
            - Outcome-unknown operations with open-ended return times: %d
            - Timed-out isolated-leader writes: PUT %d (%d later committed, %d lost); CAS %d (%d later committed, %d lost); DELETE %d (%d later committed, %d lost)
            - Per-seed checker counts and outcomes: [%s.csv](./%s.csv)
            - Recorded operation histories, including invoke/return times, arguments and results: [%s](./%s)

            Each seed ran one continuous client history during partitions, message loss,
            leader changes, a node crash/recovery, and post-fault healing. The checker models
            PUT, GET, DELETE, and CAS operations; times out calls without inventing a response.
            """.formatted(seedCount, historiesChecked, violations, operations,
                unknownOutcomes, unknownPut, committedPut, lostPut,
                unknownCas, committedCas, lostCas, unknownDelete, committedDelete, lostDelete,
                reportName, reportName, historyName, historyName);
        Files.writeString(results.resolve(reportName + ".md"), report);
    }

    private static void appendOperationHistory(
        BufferedWriter writer, long seed, List<HistoryOperation> history) throws java.io.IOException {
        for (HistoryOperation operation : history) {
            HistoryOperation.Result result = operation.result();
            writer.write(new StringBuilder().append(seed).append(',')
                .append(csvField(operation.id())).append(',')
                .append(csvField(operation.clientId())).append(',')
                .append(operation.sequence()).append(',')
                .append(operation.type()).append(',')
                .append(csvField(operation.key())).append(',')
                .append(csvField(operation.expected())).append(',')
                .append(csvField(operation.value())).append(',')
                .append(operation.invokeTime()).append(',')
                .append(operation.returnTime() == null ? "" : operation.returnTime())
                .append(',')
                .append(operation.timeoutObservedAt() == null
                    ? "" : operation.timeoutObservedAt()).append(',')
                .append(operation.outcomeUnknown() ? "OUTCOME_UNKNOWN" : "COMPLETED")
                .append(',')
                .append(csvField(result == null ? null : result.value())).append(',')
                .append(result != null && result.value() == null).append(',')
                .append(result == null || result.casSuccess() == null
                    ? "" : result.casSuccess()).toString());
            writer.newLine();
        }
    }

    private static String csvField(String value) {
        if (value == null) return "";
        return "\"" + value.replace("\"", "\"\"") + "\"";
    }

    private static double median(List<Long> sorted) {
        int middle = sorted.size() / 2;
        return sorted.size() % 2 == 0
            ? (sorted.get(middle - 1) + sorted.get(middle)) / 2.0
            : sorted.get(middle);
    }
}
