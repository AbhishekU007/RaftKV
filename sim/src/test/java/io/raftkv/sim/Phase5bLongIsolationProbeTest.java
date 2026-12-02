package io.raftkv.sim;

import org.junit.jupiter.api.Test;

import io.raftkv.checker.LinearizabilityChecker;

import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.Random;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

final class Phase5bLongIsolationProbeTest {
    private static final LinearizabilityChecker.Limits STANDARD_LIMITS =
        ElectionSimulation.CLIENT_HISTORY_LIMITS;
    private static final LinearizabilityChecker.Limits LARGE_LIMITS =
        new LinearizabilityChecker.Limits(4096, 5_000_000, Duration.ofSeconds(120));

    @Test
    void seed113LargeBudgetRecheck() {
        long seed = 113;
        int size = 3 + (int) (seed % 3) * 2;
        int writes = 20 + new Random(seed).nextInt(181);
        ElectionSimulation simulation =
            new ElectionSimulation(size, seed, io.raftkv.sim.SimulationMutation.NONE, true);
        ElectionSimulation.WorkloadCoverage coverage =
            simulation.runFaultedWorkload(writes, LARGE_LIMITS);

        LinearizabilityChecker.CheckResult result =
            new LinearizabilityChecker().check(
                simulation.clientHistory(), LARGE_LIMITS);
        assertEquals(LinearizabilityChecker.Outcome.LINEARIZABLE, result.outcome(),
            "seed=113 must not become non-linearizable under a larger budget");
        assertTrue(coverage.historyChecked());
        assertEquals(0, coverage.historyViolations());
        System.out.printf("SEED113_LARGE_BUDGET verdict=%s operations=%d partitions=%d "
            + "exploredStates=%d%s",
            result.outcome(), result.operationCount(), result.keyPartitions(),
            result.exploredStates(), System.lineSeparator());
    }

    @Test
    void isolatedLeaderWriteCanBeLostAfterMajorityElectsNewLeader() throws Exception {
        int seedCount = Integer.getInteger("raftkv.isolationProbeSeeds",
            Integer.getInteger("raftkv.simulationSeeds", 500));
        long seedStart = Integer.getInteger("raftkv.simulationSeedStart", 1);
        assertTrue(seedCount > 0, "isolation probe seed count must be positive");
        long committed = 0;
        long lost = 0;
        long checkerViolations = 0;
        StringBuilder csv = new StringBuilder(
            "seed,majority_leader_elected,unknown_probe,committed,lost,"
                + "history_checked,history_violations\n");

        for (long seed = seedStart; seed < seedStart + seedCount; seed++) {
            int size = 3 + (int) (seed % 3) * 2;
            int writes = 20 + new Random(seed).nextInt(181);
            ElectionSimulation simulation =
                new ElectionSimulation(size, seed, SimulationMutation.NONE, true);
            ElectionSimulation.WorkloadCoverage coverage =
                simulation.runFaultedWorkload(writes, STANDARD_LIMITS);

            assertTrue(coverage.majorityLeaderElectedDuringLongIsolation(),
                "seed=" + seed + " did not elect a leader while original leader was isolated");
            assertEquals(1, coverage.longIsolationUnknownProbes(),
                "seed=" + seed + " did not record the isolated write as outcome-unknown");
            assertEquals(1, coverage.committedLongIsolationProbes()
                    + coverage.lostLongIsolationProbes(),
                "seed=" + seed + " isolated probe outcome is unaccounted");
            assertTrue(coverage.historyChecked(), "seed=" + seed + " skipped history checking");
            assertEquals(0, coverage.historyViolations(),
                "seed=" + seed + " produced a linearizability violation");

            committed += coverage.committedLongIsolationProbes();
            lost += coverage.lostLongIsolationProbes();
            checkerViolations += coverage.historyViolations();
            csv.append(seed).append(',')
                .append(coverage.majorityLeaderElectedDuringLongIsolation()).append(',')
                .append(coverage.longIsolationUnknownProbes()).append(',')
                .append(coverage.committedLongIsolationProbes()).append(',')
                .append(coverage.lostLongIsolationProbes()).append(',')
                .append(coverage.historyChecked()).append(',')
                .append(coverage.historyViolations()).append('\n');
        }

        assertTrue(lost > 0, "the long-isolation run must demonstrate a lost unknown write");
        assertEquals(0, checkerViolations);
        Path results = Path.of("../docs/results");
        Files.createDirectories(results);
        String reportName = "phase5b-long-isolation-probe-" + seedCount;
        Files.writeString(results.resolve(reportName + ".csv"), csv);
        Files.writeString(results.resolve(reportName + ".md"), """
            # Phase 5b Long-Isolation Probe (%d seeds)

            - Isolated-leader PUT probes with a majority leader elected before healing: %d
            - Unknown probe writes later committed: %d
            - Unknown probe writes lost: %d
            - Histories checked: %d
            - Linearizability violations: %d
            - Per-seed evidence: [%s.csv](./%s.csv)

            Each seed first elected a leader, isolated it from both peers for 1.1-1.5 seconds
            (longer than the 150-300 ms election timeout), issued one PUT without retrying it,
            and confirmed a different majority-side leader was elected before healing. The
            timed-out write remained outcome-unknown to the checker; it was counted committed
            only if its original request identity appeared in committed state after recovery.
            """.formatted(seedCount, seedCount, committed, lost, seedCount,
                checkerViolations, reportName, reportName));
        System.out.printf("LONG_ISOLATION_PROBE seeds=%d committed=%d lost=%d "
            + "histories=%d violations=%d%n",
            seedCount, committed, lost, seedCount, checkerViolations);
    }
}
