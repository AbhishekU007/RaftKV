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
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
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
        assertEquals("phase7d-chaos-stress-1m", ChaosHarness.Config.parse(
            new String[] {"--duration", "1m"}).reportLabel());
        ChaosHarness.Config mutation = ChaosHarness.Config.parse(new String[] {
            "--duration", "5m", "--mutation", "local-read"});
        assertEquals("local-read", mutation.mutation());
        assertEquals("phase7d-chaos-mutated-local-read", mutation.reportLabel());
        ChaosHarness.Config standard = ChaosHarness.Config.parse(new String[] {
            "--duration", "15m", "--profile", "standard"});
        assertEquals(ChaosHarness.Profile.STANDARD, standard.profile());
        assertEquals(200, standard.minimumEvents());
        assertEquals(450, standard.minimumAcknowledgedWrites());
        assertEquals("phase7d-chaos-standard-15m", standard.reportLabel());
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
        assertThrows(IllegalArgumentException.class, () ->
            ChaosHarness.Config.parse(new String[] {
                "--duration", "30s", "--profile", "random"}));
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
            System.nanoTime() + Duration.ofSeconds(2).toNanos(), 1,
            ChaosHarness.Profile.STRESS);

        assertThrows(IOException.class, () -> nemesis.partitionAndHeal("n1"));
        assertFalse(faults.disconnected);
        assertEquals(1, faults.connectCalls);
    }

    @Test
    void standardRestartAllRestartsOnlyOneNodeAtATimeForTenSeconds() throws Exception {
        Set<String> unavailable = new HashSet<>();
        List<String> restartOrder = new ArrayList<>();
        List<Long> delays = new ArrayList<>();
        int[] maximumUnavailable = {0};
        ChaosHarness.FaultActions faults = new ChaosHarness.FaultActions() {
            @Override public String container(String node) { return node; }
            @Override public void kill(String container) {
                unavailable.add(container);
                restartOrder.add(container);
                maximumUnavailable[0] = Math.max(
                    maximumUnavailable[0], unavailable.size());
            }
            @Override public void start(String container) { unavailable.remove(container); }
            @Override public void pause(String container) {}
            @Override public void unpause(String container) {}
            @Override public void disconnect(String container) {}
            @Override public void connect(String container) {}
            @Override public void setNetem(String container, String... rule) {}
            @Override public void clearNetem(String container) {}
            @Override public void restartAll() {
                throw new AssertionError("standard profile must not restart nodes together");
            }
        };
        ChaosHarness.Nemesis nemesis = new ChaosHarness.Nemesis(faults,
            new ConcurrentLinkedQueue<>(), System.nanoTime(),
            System.nanoTime() + Duration.ofSeconds(2).toNanos(), 1,
            ChaosHarness.Profile.STANDARD, delays::add);

        nemesis.perform(ChaosHarness.FaultType.RESTART_ALL, "n1,n2,n3");

        assertEquals(List.of("n1", "n2", "n3"), restartOrder);
        assertEquals(1, maximumUnavailable[0]);
        assertEquals(List.of(10_000L, 10_000L, 10_000L), delays);
        assertTrue(unavailable.isEmpty());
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
            check, true, 20, 20, eventCounts, 6, 6,
            ChaosHarness.Profile.STRESS, Duration.ofMinutes(1));
        assertTrue(failures.contains("history is not linearizable"));
    }

    @Test
    void postRunAddressAssertionRequiresAllConfiguredNodeIps() {
        Map<String, String> configured = Map.of(
            "n1", "172.30.0.11", "n2", "172.30.0.12", "n3", "172.30.0.13");

        ChaosHarness.requireConfiguredNodeAddresses(configured);
        assertThrows(IllegalStateException.class, () ->
            ChaosHarness.requireConfiguredNodeAddresses(Map.of(
                "n1", "172.30.0.11", "n2", "172.30.0.99", "n3", "172.30.0.13")));
        assertThrows(IllegalStateException.class, () ->
            ChaosHarness.requireConfiguredNodeAddresses(Map.of(
                "n1", "172.30.0.11", "n2", "172.30.0.12")));
    }

    @Test
    void requiresUniqueValuesForDistinctWorkloadWrites() {
        HistoryOperation first = HistoryOperation.completed("first", "client", 1,
            HistoryOperation.Type.PUT, "key", null, "unique", 0, 1,
            HistoryOperation.Result.writeOk());
        HistoryOperation retry = HistoryOperation.completed("retry", "client", 1,
            HistoryOperation.Type.PUT, "key", null, "unique", 2, 3,
            HistoryOperation.Result.writeOk());
        HistoryOperation duplicate = HistoryOperation.completed("duplicate", "other", 1,
            HistoryOperation.Type.CAS, "key", null, "unique", 4, 5,
            HistoryOperation.Result.cas(true, "unique"));

        ChaosHarness.requireUniqueWriteValues(List.of(first, retry));
        assertThrows(IllegalStateException.class, () ->
            ChaosHarness.requireUniqueWriteValues(List.of(first, duplicate)));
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
            validHistory, true, 20, 20, missingLoss, 6, 6,
            ChaosHarness.Profile.STRESS, Duration.ofMinutes(1));
        List<String> tooFewWrites = ChaosHarness.acceptanceFailures(
            validHistory, true, 19, 20, allEventTypes(), 6, 6,
            ChaosHarness.Profile.STRESS, Duration.ofMinutes(1));

        assertTrue(missingAction.contains("no completed PACKET_LOSS nemesis event"));
        assertTrue(tooFewWrites.contains("acknowledged writes 19 below minimum 20"));
    }

    @Test
    void failsAcceptanceForInconclusiveHistoryChecks() {
        LinearizabilityChecker.CheckResult inconclusive =
            new LinearizabilityChecker.CheckResult(Outcome.INCONCLUSIVE, 827, 8, 5000);

        List<String> failures = ChaosHarness.acceptanceFailures(
            inconclusive, true, 20, 20, allEventTypes(), 6, 6,
            ChaosHarness.Profile.STRESS, Duration.ofMinutes(1));

        assertTrue(failures.contains(
            "history check was inconclusive within its time/state budget"));
    }

    @Test
    void standardProfileUsesScheduleDerivedPerTypeAndCompletionGates() {
        assertEquals(30L, ChaosHarness.standardScheduledEvents(Duration.ofMinutes(15)));
        assertEquals(120L, ChaosHarness.standardScheduledEvents(Duration.ofHours(1)));
        LinearizabilityChecker.CheckResult valid =
            new LinearizabilityChecker.CheckResult(Outcome.LINEARIZABLE, 1, 1, 1);
        Map<ChaosHarness.FaultType, Long> fifteenMinute = allEventTypes();
        fifteenMinute.replaceAll((type, count) -> 5L);

        assertTrue(ChaosHarness.acceptanceFailures(valid, true, 450, 450,
            fifteenMinute, 30, 200, ChaosHarness.Profile.STANDARD,
            Duration.ofMinutes(15)).isEmpty());

        Map<ChaosHarness.FaultType, Long> oneShortType =
            new EnumMap<>(ChaosHarness.FaultType.class);
        oneShortType.putAll(fifteenMinute);
        oneShortType.put(ChaosHarness.FaultType.PACKET_LOSS, 4L);
        List<String> failures = ChaosHarness.acceptanceFailures(valid, true, 450, 450,
            oneShortType, 29, 200, ChaosHarness.Profile.STANDARD,
            Duration.ofMinutes(15));
        assertTrue(failures.stream().anyMatch(
            failure -> failure.contains("PACKET_LOSS") && failure.contains("minimum 5")));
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
