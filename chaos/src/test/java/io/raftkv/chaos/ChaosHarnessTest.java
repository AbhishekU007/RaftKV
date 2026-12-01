package io.raftkv.chaos;

import io.raftkv.checker.HistoryOperation;
import io.raftkv.checker.LinearizabilityChecker;
import io.raftkv.server.ClientCallFailure;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.EnumMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentLinkedQueue;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static io.raftkv.checker.LinearizabilityChecker.Outcome;

final class ChaosHarnessTest {
    @Test
    void parsesSupportedDurationUnits() {
        assertEquals(Duration.ofSeconds(30), ChaosHarness.Config.parseDuration("30s"));
        assertEquals(Duration.ofMinutes(5), ChaosHarness.Config.parseDuration("5m"));
        assertEquals(Duration.ofHours(2), ChaosHarness.Config.parseDuration("2h"));
    }

    @Test
    void appliesTwoHourEventTargetAndAllowsShortSmokeRuns() {
        assertEquals(200, ChaosHarness.Config.parse(
            new String[] {"--duration", "2h"}).minimumEvents());
        assertEquals(6, ChaosHarness.Config.parse(
            new String[] {"--duration", "30s"}).minimumEvents());
        assertEquals(6, ChaosHarness.Config.parse(
            new String[] {"--duration", "1m"}).minimumEvents());
        assertEquals("phase6-chaos-1m", ChaosHarness.Config.parse(
            new String[] {"--duration", "1m"}).reportLabel());
        ChaosHarness.Config mutation = ChaosHarness.Config.parse(new String[] {
            "--duration", "5m", "--mutation", "local-read"});
        assertEquals("local-read", mutation.mutation());
        assertEquals("phase6-chaos-mutated-local-read", mutation.reportLabel());
        assertEquals(200, ChaosHarness.Config.parse(
            new String[] {"--duration", "15m"}).minimumEvents());
        assertEquals(30, ChaosHarness.Config.parse(
            new String[] {"--duration", "1m"}).minimumAcknowledgedWrites());
        assertEquals(450, ChaosHarness.Config.parse(
            new String[] {"--duration", "15m"}).minimumAcknowledgedWrites());
        assertEquals(350, ChaosHarness.Config.parse(
            new String[] {"--duration", "2h", "--min-events", "350"}).minimumEvents());
    }

    @Test
    void rejectsMalformedDurationAndComposeProjectName() {
        assertThrows(IllegalArgumentException.class, () ->
            ChaosHarness.Config.parse(new String[] {"--duration", "2hours"}));
        assertThrows(IllegalArgumentException.class, () ->
            ChaosHarness.Config.parse(new String[] {
                "--duration", "30s", "--project", "bad;name"}));
        assertThrows(IllegalArgumentException.class, () ->
            ChaosHarness.Config.parse(new String[] {
                "--duration", "30s", "--mutation", "unrecognized"}));
    }

    @Test
    void partitionReconnectPreservesTheContainerAddressAndAlias() {
        assertEquals(List.of("docker", "network", "connect", "--ip", "172.30.0.11",
                "--alias", "n1", "raftkv-chaos_default", "container-id"),
            ChaosHarness.dockerNetworkConnectCommand(
                "raftkv-chaos_default", "container-id", "172.30.0.11", "n1"));
    }

    @Test
    void inspectNetworkAddressUsesRawStringLiteralForWindowsProcessArguments() {
        assertEquals("{{with index .NetworkSettings.Networks `raftkv-chaos_default`}}"
                + "{{.IPAddress}}{{end}}",
            ChaosHarness.dockerInspectAddressTemplate("raftkv-chaos_default"));
    }

    @Test
    void healsPartitionWhenDisconnectAppliesThenThrows() {
        class Faults implements ChaosHarness.FaultActions {
            private boolean disconnected;
            private int connectCalls;

            @Override public String container(String node) { return "container-id"; }
            @Override public void kill(String container) {}
            @Override public void start(String container) {}
            @Override public void pause(String container) {}
            @Override public void unpause(String container) {}
            @Override public void disconnect(String container) throws IOException {
                disconnected = true;
                throw new IOException("injected failure after disconnect");
            }
            @Override public void connect(String container) {
                connectCalls++;
                disconnected = false;
            }
            @Override public void setNetem(String container, String... rule) {}
            @Override public void clearNetem(String container) {}
            @Override public void restartAll() {}
        }

        Faults faults = new Faults();
        ChaosHarness.Nemesis nemesis = new ChaosHarness.Nemesis(faults,
            new ConcurrentLinkedQueue<>(), System.nanoTime(),
            System.nanoTime() + Duration.ofSeconds(2).toNanos(), 1);

        assertThrows(IOException.class, () -> nemesis.partitionAndHeal("n1"));
        assertFalse(faults.disconnected);
        assertEquals(1, faults.connectCalls);
    }

    @Test
    void interruptedNemesisActionsAreNotCountedAsCompleted() {
        Map<ChaosHarness.FaultType, Long> counts = ChaosHarness.countEvents(List.of(
            new ChaosHarness.ChaosEvent(0, 1, ChaosHarness.FaultType.KILL_RESTART,
                "n1", "completed"),
            new ChaosHarness.ChaosEvent(1, 2, ChaosHarness.FaultType.PARTITION_HEAL,
                "n2", "interrupted")));

        assertEquals(1L, counts.get(ChaosHarness.FaultType.KILL_RESTART));
        assertEquals(0L, counts.get(ChaosHarness.FaultType.PARTITION_HEAL));
    }

    @Test
    void rejectsAcknowledgedWriteMissingFromPostHealState() {
        List<HistoryOperation> history = List.of(
            HistoryOperation.completed("write", "client", 1, HistoryOperation.Type.PUT,
                "key", null, "acknowledged", 0, 1, HistoryOperation.Result.writeOk()),
            HistoryOperation.completed("final-read", "reader", 0, HistoryOperation.Type.GET,
                "key", null, null, 2, 3, HistoryOperation.Result.read("old-value")));
        LinearizabilityChecker.CheckResult check =
            new LinearizabilityChecker().check(history);
        Map<ChaosHarness.FaultType, Long> eventCounts = allEventTypes();

        assertFalse(check.linearizable());
        List<String> failures = ChaosHarness.acceptanceFailures(
            check, true, 20, 20, eventCounts, 6, 6);
        assertTrue(failures.contains("history is not linearizable"));
    }

    @Test
    void checkerRejectsStaleReadFromRestartedFormerLeader() {
        List<HistoryOperation> history = List.of(
            HistoryOperation.completed("before", "probe", 1, HistoryOperation.Type.PUT,
                "key", null, "before-failover", 0, 1, HistoryOperation.Result.writeOk()),
            HistoryOperation.completed("after", "probe", 2, HistoryOperation.Type.PUT,
                "key", null, "after-failover", 2, 3, HistoryOperation.Result.writeOk()),
            HistoryOperation.completed("stale-read", "probe", 0, HistoryOperation.Type.GET,
                "key", null, null, 4, 5,
                HistoryOperation.Result.read("before-failover")));

        assertFalse(new LinearizabilityChecker().check(history).linearizable());
    }

    @Test
    void rejectsRunsMissingAnyNemesisActionTypeOrWriteVolume() {
        Map<ChaosHarness.FaultType, Long> missingLoss = allEventTypes();
        missingLoss.put(ChaosHarness.FaultType.PACKET_LOSS, 0L);
        LinearizabilityChecker.CheckResult validHistory =
            new LinearizabilityChecker.CheckResult(Outcome.LINEARIZABLE, 1, 1, 1);

        List<String> missingAction = ChaosHarness.acceptanceFailures(
            validHistory, true, 20, 20, missingLoss, 6, 6);
        List<String> tooFewWrites = ChaosHarness.acceptanceFailures(
            validHistory, true, 19, 20, allEventTypes(), 6, 6);

        assertTrue(missingAction.contains("no completed PACKET_LOSS nemesis event"));
        assertTrue(tooFewWrites.contains("acknowledged writes 19 below minimum 20"));
    }

    @Test
    void failsAcceptanceForInconclusiveHistoryChecks() {
        LinearizabilityChecker.CheckResult inconclusive =
            new LinearizabilityChecker.CheckResult(Outcome.INCONCLUSIVE, 827, 8, 5000);

        List<String> failures = ChaosHarness.acceptanceFailures(
            inconclusive, true, 20, 20, allEventTypes(), 6, 6);

        assertTrue(failures.contains(
            "history check was inconclusive within its time/state budget"));
    }

    @Test
    void writesDefiniteFailuresSeparatelyFromUnknownCheckerOperations(@TempDir Path tempDir)
        throws IOException {
        Path historyPath = tempDir.resolve("history.csv");
        HistoryOperation unknown = HistoryOperation.outcomeUnknown(
            "unknown", "client", 1, HistoryOperation.Type.PUT,
            "key", null, "value", 1, 2);
        ChaosHarness.FailedOperation rejected = new ChaosHarness.FailedOperation(
            "rejected", "client", 2, HistoryOperation.Type.PUT, "key", null, "other",
            3, 4, io.raftkv.server.ClientCallFailure.Category.NOT_LEADER);

        ChaosHarness.writeHistory(historyPath, List.of(unknown), List.of(rejected),
            Map.of("unknown", new ChaosHarness.FailureDetail(
                io.raftkv.server.ClientCallFailure.Category.TIMEOUT,
                new ClientCallFailure.Diagnostic(
                    "java.lang.IllegalStateException", "UNAVAILABLE",
                    "injected", "java.lang.IllegalStateException",
                    "java.lang.IllegalStateException: failure"))));

        List<String> rows = Files.readAllLines(historyPath);
        assertTrue(rows.get(0).endsWith(
            "failure_cause,exception_class,grpc_status,grpc_status_description,"
                + "root_cause_class,cause_chain"));
        assertTrue(rows.get(1).contains("\"unknown\""));
        assertTrue(rows.get(1).contains(
            "\"TIMEOUT\",\"java.lang.IllegalStateException\",\"UNAVAILABLE\","
                + "\"injected\",\"java.lang.IllegalStateException\","
                + "\"java.lang.IllegalStateException: failure\""));
        assertTrue(rows.get(2).contains("\"failed\""));
        assertTrue(rows.get(2).contains("\"NOT_LEADER\",\"\",\"\",\"\",\"\",\"\""));
    }

    private static Map<ChaosHarness.FaultType, Long> allEventTypes() {
        Map<ChaosHarness.FaultType, Long> counts = new EnumMap<>(ChaosHarness.FaultType.class);
        for (ChaosHarness.FaultType type : ChaosHarness.FaultType.values()) {
            counts.put(type, 1L);
        }
        return counts;
    }
}
