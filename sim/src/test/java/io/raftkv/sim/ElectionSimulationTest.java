package io.raftkv.sim;

import io.raftkv.core.RaftNode;
import org.junit.jupiter.api.Test;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Locale;
import io.raftkv.core.LogEntry;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

final class ElectionSimulationTest {
    @Test
    void clusterSizesElectAndCommitAcrossFiveThousandSeeds() throws Exception {
        List<Long> committedEntriesPerSeed = new ArrayList<>();
        StringBuilder csv = new StringBuilder("seed,nodes,committed_entries,applied_entries\n");
        for (long seed = 1; seed <= 5000; seed++) {
            int size = 3 + (int) (seed % 3) * 2;
            ElectionSimulation simulation = new ElectionSimulation(size, seed);
            simulation.run(5000);
            assertTrue(simulation.leaderElectionCount() >= 1,
                "seed=" + seed + ", size=" + size);

            RaftNode leader = simulation.nodes().values().stream()
                .filter(node -> node.role() == RaftNode.Role.LEADER)
                .sorted(Comparator.comparing(RaftNode::nodeId))
                .findFirst().orElse(null);
            if (leader == null) {
                throw new AssertionError(
                    "seed=" + seed + ", size=" + size + " has no leader at workload time");
            }
            long writeIndex = leader.log().size() + 1L;
            assertTrue(leader.propose("SIMULATION_WRITE:" + seed),
                "seed=" + seed + " rejected a write proposal");
            simulation.run(1000);

            long committed = simulation.maximumCommitIndex();
            long applied = simulation.maximumAppliedEntryCount();
            assertTrue(committed >= writeIndex,
                "seed=" + seed + ", size=" + size + " committed only " + committed
                    + " entries; expected write index " + writeIndex);
            assertTrue(applied >= writeIndex,
                "seed=" + seed + ", size=" + size + " applied only " + applied
                    + " entries; expected write index " + writeIndex);
            committedEntriesPerSeed.add(committed);
            csv.append(seed).append(',').append(size).append(',')
                .append(committed).append(',').append(applied).append('\n');
            simulation.checkElectionSafety();
        }
        writePhaseTwoResults(committedEntriesPerSeed, csv);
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

    private static void writePhaseTwoResults(List<Long> values, StringBuilder csv)
        throws Exception {
        List<Long> sorted = values.stream().sorted().toList();
        long minimum = sorted.get(0);
        long maximum = sorted.get(sorted.size() - 1);
        double median = (sorted.get(sorted.size() / 2 - 1)
            + sorted.get(sorted.size() / 2)) / 2.0;
        Path results = Path.of("../docs/results");
        Files.createDirectories(results);
        Files.writeString(results.resolve("phase2-simulation-results.csv"), csv);
        String report = """
            # Phase 2 Simulation Progress Results

            - Seeds: %d (IDs 1–5000)
            - Cluster sizes: 3, 5, and 7 nodes, rotated by seed
            - Per seed: 5,000 ms with seeded faults, one replicated write proposed, then 1,000 ms more with faults enabled
            - Progress gate: every seed must commit and apply the proposed write; any zero-commit or non-applied write fails the test
            - Metric: maximum committed log index observed across the cluster at the end of that seed, including Raft no-op entries
            - Committed entries per seed: min=%d, median=%s, max=%d
            - Applied index per seed is recorded separately in the CSV; every seed reached the proposed write index

            Raw per-seed records: [phase2-simulation-results.csv](./phase2-simulation-results.csv)
            """.formatted(values.size(), minimum, String.format(Locale.ROOT, "%.1f", median), maximum);
        Files.writeString(results.resolve("phase2-simulation-results.md"), report);
    }
}
