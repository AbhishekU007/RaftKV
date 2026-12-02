package io.raftkv.sim;

import io.raftkv.core.LogEntry;
import io.raftkv.core.MessageTypes.RequestVote;
import org.junit.jupiter.api.Test;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.TreeSet;
import java.util.stream.IntStream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

final class Phase8bMutationTest {
    @Test
    void defaultVotePolicyPreventsTwoGrantsInOneTerm() {
        ElectionSimulation simulation =
            new ElectionSimulation(3, 73, SimulationMutation.NONE);
        simulation.nodes().get("N0").onMessage("N1", new RequestVote(1, "N1", 0, 0));
        simulation.nodes().get("N0").onMessage("N2", new RequestVote(1, "N2", 0, 0));

        simulation.checkAllInvariants();

        assertEquals("N1", simulation.nodes().get("N0").votedFor());
        assertFalse(simulation.invariantViolationNames().contains("Election Safety"));
    }

    @Test
    void defaultCommitPolicyRefusesPriorTermEntryUntilCurrentTermEntryCommits() {
        ElectionSimulation simulation =
            priorTermCommitScenario(2, SimulationMutation.NONE);

        simulation.run(5_000);

        assertEquals(1, simulation.leaderCount());
        assertFalse(simulation.invariantViolationNames()
            .contains("Current-Term Commit Rule"));
    }

    @Test
    void doubleVoteMutationIsDetectedAcrossSeeds() throws Exception {
        assumeTrue(SimulationMutation.fromProperty() == SimulationMutation.DOUBLE_VOTE_IN_TERM,
            "run with -PsimulationMutation=double-vote-in-term");
        runMutation(SimulationMutation.DOUBLE_VOTE_IN_TERM, "Election Safety");
    }

    @Test
    void priorTermCommitMutationIsDetectedAcrossSeeds() throws Exception {
        assumeTrue(SimulationMutation.fromProperty()
                == SimulationMutation.COMMIT_PRIOR_TERM_WITHOUT_CURRENT_TERM,
            "run with -PsimulationMutation=commit-prior-term-without-current-term");
        runMutation(SimulationMutation.COMMIT_PRIOR_TERM_WITHOUT_CURRENT_TERM,
            "Current-Term Commit Rule");
    }

    private void runMutation(SimulationMutation mutation, String expectedInvariant)
        throws Exception {
        int seedCount = Integer.getInteger("raftkv.simulationSeeds", 500);
        long seedStart = Integer.getInteger("raftkv.simulationSeedStart", 1);
        assertTrue(seedCount > 0, "mutation seed count must be positive");
        long expectedInvariantSeeds = 0;
        long anyInvariantSeeds = 0;
        long checkerSeeds = 0;
        long historiesChecked = 0;
        long firstDetectingSeed = -1;
        List<String> rows = new ArrayList<>();
        rows.add("seed,expected_invariant,all_invariants,checker_violations");

        for (long seed = seedStart; seed < seedStart + seedCount; seed++) {
            ElectionSimulation simulation = mutation
                    == SimulationMutation.COMMIT_PRIOR_TERM_WITHOUT_CURRENT_TERM
                ? priorTermCommitScenario(seed, mutation)
                : new ElectionSimulation(3 + (int) (seed % 3) * 2, seed, mutation);
            simulation.stopAtInvariant(expectedInvariant);
            ElectionSimulation.WorkloadCoverage coverage = null;
            try {
                if (mutation == SimulationMutation.COMMIT_PRIOR_TERM_WITHOUT_CURRENT_TERM) {
                    simulation.run(5_000);
                } else {
                    int writes = 20 + new Random(seed).nextInt(181);
                    coverage = simulation.runFaultedWorkload(writes);
                }
            } catch (ElectionSimulation.MutationDetected detected) {
                assertEquals(expectedInvariant, detected.invariant());
            }
            Set<String> violations = simulation.invariantViolationNames();
            boolean expectedDetected = violations.contains(expectedInvariant);
            boolean anyInvariantDetected = !violations.isEmpty();
            boolean checkerDetected =
                coverage != null && coverage.historyViolations() > 0;
            historiesChecked += coverage != null && coverage.historyChecked() ? 1 : 0;
            expectedInvariantSeeds += expectedDetected ? 1 : 0;
            anyInvariantSeeds += anyInvariantDetected ? 1 : 0;
            checkerSeeds += checkerDetected ? 1 : 0;
            if (firstDetectingSeed < 0 && (expectedDetected || checkerDetected)) {
                firstDetectingSeed = seed;
            }
            rows.add(seed + "," + expectedDetected + ","
                + csvField(String.join("|", new TreeSet<>(violations))) + ","
                + (coverage == null ? "not-run" : coverage.historyViolations()));
        }

        assertTrue(expectedInvariantSeeds > 0,
            mutation.reportName() + " did not trigger " + expectedInvariant
                + " in " + seedCount + " seeds");
        Path results = Path.of("../docs/results");
        Files.createDirectories(results);
        String reportName = "phase8b-mutation-" + mutation.reportName() + "-" + seedCount;
        String setup = mutation == SimulationMutation.COMMIT_PRIOR_TERM_WITHOUT_CURRENT_TERM
            ? "a three-node election with 300 term-1 entries on N0; the new leader's term-2 no-op is not yet committed"
            : "the seeded faulted client workload";
        String testMethod = mutation == SimulationMutation.DOUBLE_VOTE_IN_TERM
            ? "doubleVoteMutationIsDetectedAcrossSeeds"
            : "priorTermCommitMutationIsDetectedAcrossSeeds";
        String command = ".\\gradlew.bat :sim:test --tests "
            + "\"io.raftkv.sim.Phase8bMutationTest." + testMethod + "\" "
            + "-PsimulationSeeds=" + seedCount + " -PsimulationMutation="
            + mutation.reportName()
            + " --no-daemon --max-workers=1 "
            + "\"-Dorg.gradle.jvmargs=-Xmx512m -XX:MaxMetaspaceSize=256m\" --console=plain";
        Files.writeString(results.resolve(reportName + ".csv"), String.join("\n", rows) + "\n");
        Files.writeString(results.resolve(reportName + ".md"), """
            # Phase 8b Mutation: %s (%d seeds)

            - Deliberate production-path mutation: %s
            - Scenario: %s
            - Command: `%s`
            - Seeds detected by %s: %d
            - Seeds with any invariant violation: %d
            - Histories checked by linearizability checker: %d
            - Seeds flagged by the linearizability checker: %d
            - First detection seed: %d
            - Per-seed evidence: [%s.csv](./%s.csv)

            Each simulation stops on the first expected invariant violation. Histories
            not reached before that stop are recorded as `not-run`; no assertion failure
            is counted as a checker detection.
            """.formatted(mutation.reportName(), seedCount, mutation.reportName(),
                setup, command, expectedInvariant, expectedInvariantSeeds, anyInvariantSeeds,
                historiesChecked, checkerSeeds, firstDetectingSeed, reportName, reportName));
        System.out.printf(
            "PHASE8B_MUTATION name=%s seeds=%d expected_invariant=%s "
                + "expected_invariant_seeds=%d any_invariant_seeds=%d "
                + "checker_seeds=%d first_seed=%d%n",
            mutation.reportName(), seedCount, expectedInvariant, expectedInvariantSeeds,
            anyInvariantSeeds, checkerSeeds, firstDetectingSeed);
    }

    private static ElectionSimulation priorTermCommitScenario(
        long seed, SimulationMutation mutation) {
        List<LogEntry> previousTermEntries =
            IntStream.range(0, 300)
                .mapToObj(index -> new LogEntry(1, "OLD:" + index))
                .toList();
        return new ElectionSimulation(3, seed, mutation, false, 1,
            Map.of("N0", previousTermEntries));
    }

    private static String csvField(String value) {
        return "\"" + value.replace("\"", "\"\"") + "\"";
    }
}
