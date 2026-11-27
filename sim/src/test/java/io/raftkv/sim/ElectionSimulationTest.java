package io.raftkv.sim;

import org.junit.jupiter.api.Test;

import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

final class ElectionSimulationTest {
    @Test
    void threeFiveAndSevenNodeClustersElectSafelyAcrossOneThousandSeeds() {
        for (int size : List.of(3, 5, 7)) {
            for (long seed = 1; seed <= 1000; seed++) {
                ElectionSimulation simulation = new ElectionSimulation(size, seed);
                simulation.run(5000);
                assertEquals(1, simulation.leaderCount(),
                    "seed=" + seed + ", size=" + size);
                simulation.checkElectionSafety();
            }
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
}
