package io.raftkv.sim;

import org.junit.jupiter.api.Test;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import io.raftkv.core.LogEntry;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

final class ElectionSimulationTest {
    @Test
    void clusterSizesElectSafelyAcrossFiveThousandSeeds() {
        for (long seed = 1; seed <= 5000; seed++) {
            int size = 3 + (int) (seed % 3) * 2;
            ElectionSimulation simulation = new ElectionSimulation(size, seed);
            simulation.run(5000);
            assertTrue(simulation.leaderElectionCount() >= 1,
                "seed=" + seed + ", size=" + size);
            simulation.checkElectionSafety();
        }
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
}
