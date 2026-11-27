package io.raftkv.sim;

import org.junit.jupiter.api.Test;

import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

final class ElectionSimulationTest {
    @Test
    void clusterSizesElectSafelyAcrossFiveThousandSeeds() {
        for (long seed = 1; seed <= 5000; seed++) {
            int size = 3 + (int) (seed % 3) * 2;
            ElectionSimulation simulation = new ElectionSimulation(size, seed);
            simulation.run(10000);
            assertEquals(1, simulation.leaderCount(),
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
    void previouslySlowSeedElectsWithinTenSeconds() {
        ElectionSimulation simulation = new ElectionSimulation(5, 2531);
        simulation.run(10000);
        assertEquals(1, simulation.leaderCount(), "seed=2531, size=5");
    }
}
