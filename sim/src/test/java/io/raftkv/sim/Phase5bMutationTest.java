package io.raftkv.sim;

import org.junit.jupiter.api.Test;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Random;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

final class Phase5bMutationTest {
    @Test
    void runsConfiguredProductionPathMutationAcrossSeeds() throws Exception {
        String configured = System.getProperty("raftkv.simulationMutation", "none");
        if ("all".equalsIgnoreCase(configured)) {
            for (SimulationMutation mutation : SimulationMutation.values()) {
                if (mutation != SimulationMutation.NONE
                    && mutation != SimulationMutation.VOTE_FRESHNESS_INDEX_ONLY
                    && mutation != SimulationMutation.DOUBLE_VOTE_IN_TERM
                    && mutation != SimulationMutation.COMMIT_PRIOR_TERM_WITHOUT_CURRENT_TERM) {
                    System.out.println("PHASE5B_START mutation=" + mutation.reportName());
                    try {
                        runMutation(mutation);
                    } catch (RuntimeException | AssertionError failure) {
                        throw new AssertionError(
                            "mutation=" + mutation.reportName() + " failed", failure);
                    }
                }
            }
            return;
        }
        SimulationMutation mutation = SimulationMutation.fromProperty();
        if (mutation != SimulationMutation.NONE) runMutation(mutation);
    }

    private void runMutation(SimulationMutation mutation) throws Exception {
        int seedCount = Integer.getInteger("raftkv.simulationSeeds", 500);
        long seedStart = Integer.getInteger("raftkv.simulationSeedStart", 1);
        assertTrue(seedCount > 0, "simulation seed count must be positive");
        List<ElectionSimulation.WorkloadCoverage> coverageRows = new ArrayList<>();
        StringBuilder csv = new StringBuilder(
            "seed,checker_violation,invariant_violation,unknown_put,unknown_cas,"
                + "unknown_delete,committed_put,committed_cas,committed_delete,"
                + "lost_put,lost_cas,lost_delete\n");
        long checkerSeeds = 0;
        long invariantSeeds = 0;
        long checkerOnlySeeds = 0;
        long firstDetectingSeed = -1;
        long unknownPut = 0;
        long unknownCas = 0;
        long unknownDelete = 0;
        long committedPut = 0;
        long committedCas = 0;
        long committedDelete = 0;
        long lostPut = 0;
        long lostCas = 0;
        long lostDelete = 0;

        for (long seed = seedStart; seed < seedStart + seedCount; seed++) {
            int size = 3 + (int) (seed % 3) * 2;
            int writes = 20 + new Random(seed).nextInt(181);
            ElectionSimulation simulation = new ElectionSimulation(size, seed, mutation);
            ElectionSimulation.WorkloadCoverage coverage =
                simulation.runFaultedWorkload(writes);
            assertTrue(coverage.historyChecked(), "seed=" + seed + " skipped history check");
            boolean checkerDetected = coverage.historyViolations() > 0;
            boolean invariantDetected = coverage.invariantViolations() > 0;
            assertTrue(checkerDetected,
                "seed=" + seed + " mutation=" + mutation.reportName()
                    + " escaped the linearizability checker");
            assertEquals(1, coverage.unknownPutProbes(),
                "seed=" + seed + " missed isolated-leader PUT probe");
            assertEquals(1, coverage.unknownCasProbes(),
                "seed=" + seed + " missed isolated-leader CAS probe");
            assertEquals(1, coverage.unknownDeleteProbes(),
                "seed=" + seed + " missed isolated-leader DELETE probe");
            assertEquals(1, coverage.committedUnknownPutProbes()
                    + coverage.lostUnknownPutProbes(),
                "seed=" + seed + " PUT probe outcome is unaccounted");
            assertEquals(1, coverage.committedUnknownCasProbes()
                    + coverage.lostUnknownCasProbes(),
                "seed=" + seed + " CAS probe outcome is unaccounted");
            assertEquals(1, coverage.committedUnknownDeleteProbes()
                    + coverage.lostUnknownDeleteProbes(),
                "seed=" + seed + " DELETE probe outcome is unaccounted");
            checkerSeeds += checkerDetected ? 1 : 0;
            invariantSeeds += invariantDetected ? 1 : 0;
            checkerOnlySeeds += checkerDetected && !invariantDetected ? 1 : 0;
            if (firstDetectingSeed < 0 && (checkerDetected || invariantDetected)) {
                firstDetectingSeed = seed;
            }
            unknownPut += coverage.unknownPutProbes();
            unknownCas += coverage.unknownCasProbes();
            unknownDelete += coverage.unknownDeleteProbes();
            committedPut += coverage.committedUnknownPutProbes();
            committedCas += coverage.committedUnknownCasProbes();
            committedDelete += coverage.committedUnknownDeleteProbes();
            lostPut += coverage.lostUnknownPutProbes();
            lostCas += coverage.lostUnknownCasProbes();
            lostDelete += coverage.lostUnknownDeleteProbes();
            coverageRows.add(coverage);
            csv.append(seed).append(',')
                .append(checkerDetected).append(',')
                .append(invariantDetected).append(',')
                .append(coverage.unknownPutProbes()).append(',')
                .append(coverage.unknownCasProbes()).append(',')
                .append(coverage.unknownDeleteProbes()).append(',')
                .append(coverage.committedUnknownPutProbes()).append(',')
                .append(coverage.committedUnknownCasProbes()).append(',')
                .append(coverage.committedUnknownDeleteProbes()).append(',')
                .append(coverage.lostUnknownPutProbes()).append(',')
                .append(coverage.lostUnknownCasProbes()).append(',')
                .append(coverage.lostUnknownDeleteProbes()).append('\n');
        }

        Path report = Path.of("build", "reports",
            "phase5b-mutation-" + mutation.reportName() + "-" + seedCount + ".csv");
        Files.createDirectories(report.getParent());
        Files.writeString(report, csv);
        System.out.printf(
            "PHASE5B_MUTATION name=%s seeds=%d checker=%d invariant=%d "
                + "checker_only=%d first_seed=%s unknown_probes=%d "
                + "committed=%d lost=%d PUT=%d/%d/%d CAS=%d/%d/%d "
                + "DELETE=%d/%d/%d report=%s%n",
            mutation.reportName(), coverageRows.size(), checkerSeeds, invariantSeeds,
            checkerOnlySeeds, firstDetectingSeed < 0 ? "none" : firstDetectingSeed,
            unknownPut + unknownCas + unknownDelete,
            committedPut + committedCas + committedDelete,
            lostPut + lostCas + lostDelete,
            unknownPut, committedPut, lostPut, unknownCas, committedCas, lostCas,
            unknownDelete, committedDelete, lostDelete, report);
    }
}
