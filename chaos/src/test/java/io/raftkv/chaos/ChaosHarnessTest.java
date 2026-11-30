package io.raftkv.chaos;

import io.raftkv.checker.HistoryOperation;
import io.raftkv.checker.LinearizabilityChecker;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.EnumMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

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
    }

    @Test
    void partitionReconnectPreservesTheContainerAddressAndAlias() {
        assertEquals(List.of("docker", "network", "connect", "--ip", "172.30.0.11",
                "--alias", "n1", "raftkv-chaos_default", "container-id"),
            ChaosHarness.dockerNetworkConnectCommand(
                "raftkv-chaos_default", "container-id", "172.30.0.11", "n1"));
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
    void rejectsRunsMissingAnyNemesisActionTypeOrWriteVolume() {
        Map<ChaosHarness.FaultType, Long> missingLoss = allEventTypes();
        missingLoss.put(ChaosHarness.FaultType.PACKET_LOSS, 0L);
        LinearizabilityChecker.CheckResult validHistory =
            new LinearizabilityChecker.CheckResult(true, 1, 1, 1);

        List<String> missingAction = ChaosHarness.acceptanceFailures(
            validHistory, true, 20, 20, missingLoss, 6, 6);
        List<String> tooFewWrites = ChaosHarness.acceptanceFailures(
            validHistory, true, 19, 20, allEventTypes(), 6, 6);

        assertTrue(missingAction.contains("no completed PACKET_LOSS nemesis event"));
        assertTrue(tooFewWrites.contains("acknowledged writes 19 below minimum 20"));
    }

    private static Map<ChaosHarness.FaultType, Long> allEventTypes() {
        Map<ChaosHarness.FaultType, Long> counts = new EnumMap<>(ChaosHarness.FaultType.class);
        for (ChaosHarness.FaultType type : ChaosHarness.FaultType.values()) {
            counts.put(type, 1L);
        }
        return counts;
    }
}
