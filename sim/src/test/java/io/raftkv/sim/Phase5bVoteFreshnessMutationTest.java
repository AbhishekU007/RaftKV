package io.raftkv.sim;

import org.junit.jupiter.api.Test;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Random;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

final class Phase5bVoteFreshnessMutationTest {
    @Test
    void indexOnlyVoteFreshnessMutationIsCaughtBySimulatorInvariant() throws Exception {
        assumeTrue(SimulationMutation.fromProperty()
                == SimulationMutation.VOTE_FRESHNESS_INDEX_ONLY,
            "run with -PsimulationMutation=vote-freshness-index-only");
        int seedCount = Integer.getInteger("raftkv.simulationSeeds", 500);
        long seedStart = Integer.getInteger("raftkv.simulationSeedStart", 1);
        assertTrue(seedCount > 0, "mutation seed count must be positive");
        long leaderCompletenessSeeds = 0;
        long anyInvariantSeeds = 0;
        long historyViolations = 0;
        long firstLeaderCompletenessSeed = -1;
        StringBuilder csv = new StringBuilder(
            "seed,leader_completeness,other_invariant,history_checked,"
                + "history_violations\n");

        for (long seed = seedStart; seed < seedStart + seedCount; seed++) {
            int size = 3 + (int) (seed % 3) * 2;
            int writes = 20 + new Random(seed).nextInt(181);
            ElectionSimulation simulation = new ElectionSimulation(
                size, seed, SimulationMutation.VOTE_FRESHNESS_INDEX_ONLY);
            ElectionSimulation.WorkloadCoverage coverage =
                simulation.runFaultedWorkload(writes);
            Set<String> violations = simulation.invariantViolationNames();
            boolean leaderCompleteness = violations.contains("Leader Completeness");
            boolean otherInvariant = violations.stream()
                .anyMatch(name -> !"Leader Completeness".equals(name));
            if (leaderCompleteness) {
                leaderCompletenessSeeds++;
                if (firstLeaderCompletenessSeed < 0) firstLeaderCompletenessSeed = seed;
            }
            if (!violations.isEmpty()) anyInvariantSeeds++;
            historyViolations += coverage.historyViolations();
            csv.append(seed).append(',')
                .append(leaderCompleteness).append(',')
                .append(otherInvariant).append(',')
                .append(coverage.historyChecked()).append(',')
                .append(coverage.historyViolations()).append('\n');
        }

        assertTrue(leaderCompletenessSeeds > 0,
            "index-only vote freshness did not trigger Leader Completeness in "
                + seedCount + " seeds");
        Path results = Path.of("../docs/results");
        Files.createDirectories(results);
        String reportName = "phase5b-vote-freshness-index-only-" + seedCount;
        Files.writeString(results.resolve(reportName + ".csv"), csv);
        Files.writeString(results.resolve(reportName + ".md"), """
            # Phase 5b Vote-Freshness Mutation (%d seeds)

            - Deliberate bug: grant votes by candidate log index only, ignoring last-log term
            - Seeds with Leader Completeness violation: %d
            - Seeds with any invariant violation: %d
            - First seed detected by Leader Completeness: %s
            - Linearizability violations: %d
            - Per-seed evidence: [%s.csv](./%s.csv)

            The mutation is injected into the `RaftNode` vote-freshness policy used by the
            simulator for both pre-vote and RequestVote. The normal constructor still uses
            the correct term-then-index comparison. Results cover the seeded 3/5/7-node
            faulted client workload and all five invariant checks.
            """.formatted(seedCount, leaderCompletenessSeeds, anyInvariantSeeds,
                firstLeaderCompletenessSeed, historyViolations, reportName, reportName));
        System.out.printf("VOTE_FRESHNESS_MUTATION seeds=%d "
            + "leader_completeness=%d any_invariant=%d first_seed=%s "
            + "history_violations=%d%n",
            seedCount, leaderCompletenessSeeds, anyInvariantSeeds,
            firstLeaderCompletenessSeed, historyViolations);
    }
}
