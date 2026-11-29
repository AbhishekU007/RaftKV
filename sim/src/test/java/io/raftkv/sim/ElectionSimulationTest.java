package io.raftkv.sim;

import io.raftkv.core.RaftNode;
import io.raftkv.core.MessageTypes.RequestVote;
import io.raftkv.core.MessageTypes.RequestVoteReply;
import org.junit.jupiter.api.Test;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Random;
import io.raftkv.core.LogEntry;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

final class ElectionSimulationTest {
    private static final int DEFAULT_SIMULATION_SEEDS = 500;

    @Test
    void continuousFaultedClientWorkloadCommitsAcrossConfiguredSeeds() throws Exception {
        int seedCount = Integer.getInteger(
            "raftkv.simulationSeeds", DEFAULT_SIMULATION_SEEDS);
        assertTrue(seedCount > 0, "simulation seed count must be positive");
        List<ElectionSimulation.WorkloadCoverage> runCoverage = new ArrayList<>();
        List<Long> committedIndices = new ArrayList<>();
        StringBuilder csv = new StringBuilder("seed,nodes,requested_writes,submitted_writes,"
            + "committed_index,committed_writes,follower_log_truncations,"
            + "leader_change_during_replication,crash_wal_recovery,message_drops,"
            + "partition_exercised\n");
        for (long seed = 1; seed <= seedCount; seed++) {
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
            runCoverage.add(coverage);
            committedIndices.add(coverage.committedIndex());
            csv.append(seed).append(',').append(size).append(',')
                .append(coverage.requestedWrites()).append(',')
                .append(coverage.submittedWrites()).append(',')
                .append(coverage.committedIndex()).append(',')
                .append(coverage.committedWrites()).append(',')
                .append(coverage.followerLogTruncations()).append(',')
                .append(coverage.leaderChangeDuringReplication()).append(',')
                .append(coverage.crashAndWalRecovery()).append(',')
                .append(coverage.messageDrops()).append(',')
                .append(coverage.partitionExercised()).append('\n');
        }
        writePhaseTwoResults(runCoverage, committedIndices, csv, seedCount);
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
        Path trace = Path.of("../docs/results/seed2531-five-second-trace.txt");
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
        assertEquals(writes, simulation.runFaultedWorkload(writes).submittedWrites());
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

    private static void writePhaseTwoResults(
        List<ElectionSimulation.WorkloadCoverage> coverage,
        List<Long> committedIndices,
        StringBuilder csv,
        int seedCount) throws Exception {
        List<Long> sorted = committedIndices.stream().sorted().toList();
        long minimum = sorted.get(0);
        long maximum = sorted.get(sorted.size() - 1);
        double median = (sorted.get(sorted.size() / 2 - 1)
            + sorted.get(sorted.size() / 2)) / 2.0;
        long seedsWithTruncation = coverage.stream()
            .filter(result -> result.followerLogTruncations() > 0).count();
        long seedsWithLeaderChangeDuringReplication = coverage.stream()
            .filter(ElectionSimulation.WorkloadCoverage::leaderChangeDuringReplication).count();
        long seedsWithCrashAndRecovery = coverage.stream()
            .filter(ElectionSimulation.WorkloadCoverage::crashAndWalRecovery).count();
        long seedsWithMessageLoss = coverage.stream()
            .filter(result -> result.messageDrops() > 0).count();
        Path results = Path.of("../docs/results");
        Files.createDirectories(results);
        String reportName = "phase2-simulation-results-" + seedCount;
        Files.writeString(results.resolve(reportName + ".csv"), csv);
        String report = """
            # Phase 2 Simulation Progress Results (%d seeds)

            - Seeds: %d (IDs 1-%d)
            - Cluster sizes: 3, 5, and 7 nodes, rotated by seed
            - Workload: %d-%d writes per seed (seeded count), submitted continuously over 6,000 simulated ms at 10 ms ticks
            - Faults: seeded message loss, delay, duplication, leader isolation/partition, and one node crash followed by modeled WAL recovery
            - Recovery: partition healed, crashed node restarted, random faults disabled, then 1,500 simulated ms of quiescence
            - Progress gate: every seed submits its complete workload and must commit and apply at least one client write
            - Committed index per seed: min=%d, median=%s, max=%d
            - Seeds with follower log truncation: %d
            - Seeds with a leader change during outstanding replication: %d
            - Seeds with crash and modeled WAL recovery: %d
            - Seeds with seeded message loss: %d
            - The CSV records each run's workload, committed index/writes, truncations, leadership overlap, recovery, loss, and partition coverage.

            Raw per-seed records: [%s.csv](./%s.csv)
            """.formatted(seedCount, coverage.size(), seedCount, 20, 200, minimum,
                String.format(Locale.ROOT, "%.1f", median), maximum,
                seedsWithTruncation, seedsWithLeaderChangeDuringReplication,
                seedsWithCrashAndRecovery, seedsWithMessageLoss,
                reportName, reportName);
        Files.writeString(results.resolve(reportName + ".md"), report);
    }
}
