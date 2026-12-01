package io.raftkv.checker;

import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Random;

import static io.raftkv.checker.LinearizabilityChecker.Outcome;
import static io.raftkv.checker.LinearizabilityChecker.Limits;
import static io.raftkv.checker.LinearizabilityChecker.Tier;
import static io.raftkv.checker.HistoryOperation.Result;
import static io.raftkv.checker.HistoryOperation.Type;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

final class LinearizabilityCheckerTest {
    private final LinearizabilityChecker checker = new LinearizabilityChecker();

    @Test
    void acceptsFiftyHandWrittenLinearizableHistoriesIncludingConcurrentCalls() {
        List<List<HistoryOperation>> histories = List.of(
            h(get("01", "k", 0, 1, null)),
            h(put("02", "k", "a", 0, 1)),
            h(delete("03", "k", 0, 1)),
            h(cas("04", "k", null, "a", 0, 1, true, "a")),
            h(cas("05", "k", "missing", "a", 0, 1, false, null)),
            h(put("06", "k", "a", 0, 1), get("07", "k", 2, 3, "a")),
            h(put("08", "k", "a", 0, 4), get("09", "k", 1, 2, "a")),
            h(get("10", "k", 0, 1, null), put("11", "k", "a", 2, 3)),
            h(put("12", "k", "a", 0, 1), delete("13", "k", 2, 3),
                get("14", "k", 4, 5, null)),
            h(put("15", "k", "a", 0, 1), delete("16", "k", 2, 3)),
            h(cas("17", "k", null, "a", 0, 1, true, "a"),
                get("18", "k", 2, 3, "a")),
            h(cas("19", "k", "missing", "a", 0, 1, false, null),
                get("20", "k", 2, 3, null)),
            h(cas("21", "k", null, "a", 0, 1, true, "a"),
                cas("22", "k", "a", "b", 2, 3, true, "b")),
            h(cas("23", "k", null, "a", 0, 1, true, "a"),
                cas("24", "k", "a", "a", 2, 3, true, "a")),
            h(put("25", "k", "a", 0, 1), delete("26", "k", 2, 3),
                put("27", "k", "b", 4, 5), get("28", "k", 6, 7, "b")),
            h(put("29", "k", "a", 0, 3), get("30", "k", 1, 2, "a")),
            h(put("31", "k", "a", 0, 3), get("32", "k", 1, 2, null)),
            h(put("33a", "k", "old", 0, 1),
                delete("33", "k", 2, 5), get("34", "k", 3, 4, "old")),
            h(delete("35", "k", 0, 3), get("36", "k", 1, 2, null)),
            h(put("37", "k", "a", 0, 3), put("38", "k", "b", 1, 4),
                get("39", "k", 5, 6, "a")),
            h(put("40", "k", "a", 0, 3), put("41", "k", "b", 1, 4),
                get("42", "k", 5, 6, "b")),
            h(put("43", "k", "a", 0, 3), get("44", "k", 1, 2, "a"),
                delete("45", "k", 1, 4)),
            h(put("46", "k", "a", 0, 3), get("47", "k", 1, 2, null),
                delete("48", "k", 1, 4)),
            h(cas("49", "k", null, "a", 0, 4, true, "a"),
                get("50", "k", 1, 2, "a")),
            h(cas("51", "k", null, "a", 0, 4, true, "a"),
                get("52", "k", 1, 2, null)),
            h(cas("53", "k", null, "a", 0, 3, true, "a"),
                cas("54", "k", null, "b", 1, 4, false, "a")),
            h(cas("55", "k", null, "a", 0, 3, true, "a"),
                cas("56", "k", null, "b", 1, 4, false, "a")),
            h(cas("57", "k", null, "a", 0, 4, true, "a"),
                delete("58", "k", 1, 2)),
            h(cas("59", "k", null, "a", 0, 4, true, "a"),
                delete("60", "k", 1, 2)),
            h(put("61", "k", "a", 0, 2), get("62", "k", 3, 4, "a"),
                put("63", "k", "b", 1, 5)),
            h(put("64", "k", "a", 0, 2), get("65", "k", 3, 4, "a"),
                put("66", "k", "b", 1, 5)),
            h(delete("67", "k", 0, 2), get("68", "k", 3, 4, null),
                put("69", "k", "b", 1, 5)),
            h(put("70", "a", "x", 0, 1), get("71", "b", 2, 3, null)),
            h(put("72", "a", "x", 0, 1), put("72b", "b", "other", 0, 1),
                get("73", "b", 2, 3, "other")),
            h(put("74", "a", "x", 0, 1), get("75", "a", 2, 3, "x"),
                put("76", "b", "y", 0, 1)),
            h(cas("77", "a", null, "x", 0, 1, true, "x"),
                cas("78", "b", null, "y", 0, 1, true, "y")),
            h(unknownPut("79", "k", "x", 0, 5), get("80", "k", 6, 7, null)),
            h(unknownPut("81", "k", "x", 0, 5), get("82", "k", 6, 7, "x")),
            h(put("83", "k", "old", 0, 1),
                unknownPut("84", "k", "new", 2, 5),
                get("85", "k", 6, 7, "old")),
            h(put("86", "k", "old", 0, 1),
                unknownPut("87", "k", "new", 2, 5),
                get("88", "k", 6, 7, "new")),
            h(put("89", "k", "old", 0, 1),
                unknownDelete("90", "k", 2, 5),
                get("91", "k", 6, 7, "old")),
            h(put("92", "k", "old", 0, 1),
                unknownDelete("93", "k", 2, 5),
                get("94", "k", 6, 7, null)),
            h(unknownCas("95", "k", "x", "y", 0, 5),
                get("96", "k", 6, 7, null)),
            h(put("97", "k", "x", 0, 1),
                unknownCas("98", "k", "x", "y", 2, 5),
                get("99", "k", 6, 7, "y")),
            h(put("100", "k", "x", 0, 1),
                unknownCas("101", "k", "wrong", "y", 2, 5),
                get("102", "k", 6, 7, "x")),
            h(get("103", "k", 0, 3, "x"), put("104", "k", "x", 1, 2)),
            h(get("105", "k", 0, 3, null), put("106", "k", "x", 1, 2)),
            h(put("107", "k", "x", 0, 3), delete("108", "k", 1, 2),
                get("109", "k", 4, 5, "x")),
            h(put("110", "k", "x", 0, 3), delete("111", "k", 1, 2),
                get("112", "k", 4, 5, null)),
            h(cas("113", "k", null, "x", 0, 3, true, "x"),
                cas("114", "k", "x", "y", 1, 2, true, "y")),
            h(cas("115", "k", null, "x", 0, 3, true, "x"),
                cas("116", "k", "x", "y", 1, 2, true, "y")),
            h(put("117", "k", "x", 0, 1), get("118", "k", 1, 2, "x")),
            h(put("119", "k", "x", 0, 2), get("120", "k", 1, 3, "x")),
            h(put("121", "k", "x", 0, 2), get("122", "k", 1, 3, null)),
            h(put("123", "k", "x", 0, 2), delete("124", "k", 1, 3),
                get("125", "k", 4, 5, null))
        );

        assertTrue(histories.size() >= 50);
        for (int i = 0; i < histories.size(); i++) {
            assertTrue(checker.check(histories.get(i)).linearizable(),
                "known-linearizable history " + (i + 1) + " was rejected: "
                    + histories.get(i));
            assertTrue(checker.checkTiered(histories.get(i), Limits.defaults())
                    .result().linearizable(),
                "tiered checker rejected known-linearizable history " + (i + 1));
            List<HistoryOperation> unknownReads =
                withRandomUnknownGets(histories.get(i), i + 17L);
            assertTrue(checker.check(unknownReads).linearizable(),
                "unknown GETs changed accepted history " + (i + 1));
            assertTrue(checker.checkTiered(unknownReads, Limits.defaults())
                    .result().linearizable(),
                "tiered checker rejected accepted history with unknown GETs " + (i + 1));
        }
    }

    @Test
    void rejectsTwentyHandWrittenNonLinearizableHistories() {
        List<List<HistoryOperation>> histories = List.of(
            h(put("bad01a", "k", "a", 0, 1), get("bad01b", "k", 2, 3, null)),
            h(put("bad02a", "k", "b", 0, 1), get("bad02b", "k", 2, 3, "a")),
            h(delete("bad03a", "k", 0, 1), get("bad03b", "k", 2, 3, "old")),
            h(put("bad04a", "k", "a", 0, 1), delete("bad04b", "k", 2, 3),
                get("bad04c", "k", 4, 5, "a")),
            h(cas("bad05a", "k", null, "a", 0, 1, true, "a"),
                get("bad05b", "k", 2, 3, null)),
            h(cas("bad06a", "k", null, "a", 0, 1, true, "a"),
                cas("bad06b", "k", null, "b", 2, 3, true, "b")),
            h(cas("bad07a", "k", null, "a", 0, 1, false, "a")),
            h(cas("bad08a", "k", "old", "new", 0, 1, true, "new")),
            h(put("bad09a", "k", "a", 0, 1),
                unknownDelete("bad09b", "k", 2, 5),
                get("bad09c", "k", 6, 7, "other")),
            h(unknownPut("bad10a", "k", "a", 0, 5),
                get("bad10b", "k", 6, 7, "other")),
            h(put("bad11a", "k", "a", 0, 1),
                get("bad11b", "k", 2, 3, "b"),
                put("bad11c", "k", "b", 4, 5)),
            h(put("bad12a", "k", "a", 0, 1),
                get("bad12b", "k", 2, 3, "b"),
                put("bad12c", "k", "b", 4, 5)),
            h(cas("bad13a", "k", null, "a", 0, 1, true, "a"),
                cas("bad13b", "k", null, "b", 0, 2, true, "b")),
            h(put("bad14a", "k", "a", 0, 1),
                get("bad14b", "k", 2, 3, "b"),
                delete("bad14c", "k", 4, 5)),
            h(delete("bad15a", "k", 0, 1),
                cas("bad15b", "k", null, "b", 2, 3, false, "b")),
            h(put("bad16a", "a", "x", 0, 1),
                get("bad16b", "a", 2, 3, "y"),
                put("bad16c", "b", "y", 0, 1)),
            h(put("bad17a", "k", "a", 0, 1),
                get("bad17b", "k", 2, 3, null),
                delete("bad17c", "k", 4, 5)),
            h(cas("bad18a", "k", null, "a", 0, 1, true, "a"),
                get("bad18b", "k", 2, 3, "b")),
            h(put("bad19a", "k", "a", 0, 1),
                delete("bad19b", "k", 2, 3),
                get("bad19c", "k", 4, 5, "a"),
                put("bad19d", "k", "b", 6, 7)),
            h(unknownDelete("bad20a", "k", 0, 5),
                get("bad20b", "k", 6, 7, "not-possible"))
        );

        assertEquals(20, histories.size());
        int readWitnessesMadeUnknown = 0;
        for (int i = 0; i < histories.size(); i++) {
            assertFalse(checker.check(histories.get(i)).linearizable(),
                "known-bad history " + (i + 1) + " was accepted: " + histories.get(i));
            assertFalse(checker.checkTiered(histories.get(i), Limits.defaults())
                    .result().linearizable(),
                "tiered checker accepted known-bad history " + (i + 1));
            List<HistoryOperation> unknownReads =
                withRandomUnknownGets(histories.get(i), i + 41L);
            boolean acceptedWithUnknownRead = checker.check(unknownReads).linearizable();
            assertEquals(acceptedWithUnknownRead,
                checker.checkTiered(unknownReads, Limits.defaults()).result().linearizable(),
                "tiered result changed the verdict for history " + (i + 1));
            if (acceptedWithUnknownRead) {
                readWitnessesMadeUnknown++;
                assertTrue(checker.check(histories.get(i).stream()
                    .filter(operation -> operation.type() != Type.GET).toList())
                    .linearizable(),
                    "history " + (i + 1) + " became valid without its read witness");
            }
        }
        assertTrue(readWitnessesMadeUnknown > 0,
            "expected the open-ended GET model to drop a sole stale-read witness");
    }

    @Test
    void unknownGetAddsNoConstraintButWriteOnlyViolationRemainsRejected() {
        List<HistoryOperation> impossibleRead = h(
            put("read-witness-write", "k", "written", 0, 1),
            HistoryOperation.outcomeUnknown(
                "read-witness", "reader", 0, Type.GET, "k", null, null, 2, 3));
        List<HistoryOperation> impossibleWrites = h(
            casWithClient("bad-cas-a", "writer", 1, null, "a", 0, 1, true, "a"),
            casWithClient("bad-cas-b", "writer", 2, null, "b", 2, 3, true, "b"));

        assertTrue(checker.check(impossibleRead).linearizable());
        assertFalse(checker.check(impossibleWrites).linearizable());
    }

    @Test
    void checksRealTimePrecedenceAndUnknownOutcomesAsOptionalOpenCalls() {
        List<HistoryOperation> unknownMayHaveTakenEffect = h(
            unknownPut("unknown", "k", "written", 0, 4),
            get("observe", "k", 5, 6, "written"));
        List<HistoryOperation> unknownMayHaveBeenLost = h(
            unknownPut("unknown-lost", "k", "written", 0, 4),
            get("observe-lost", "k", 5, 6, null));

        assertTrue(checker.check(unknownMayHaveTakenEffect).linearizable());
        assertTrue(checker.check(unknownMayHaveBeenLost).linearizable());
        assertFalse(checker.check(h(
            put("done", "k", "written", 0, 1),
            get("later", "k", 2, 3, null))).linearizable());
    }

    @Test
    void tieredCheckRemovesUnknownWriteWhoseValueWasNeverObserved() {
        List<HistoryOperation> history = h(
            unknownPut("unobserved", "k", "unique-value", 0, 4),
            get("read-old", "k", 5, 6, null));

        LinearizabilityChecker.TieredCheckResult result =
            checker.checkTiered(history, Limits.defaults());

        assertEquals(Tier.UNOBSERVED_UNKNOWN_WRITES_REMOVED, result.tier());
        assertEquals(1, result.removedUnknownWrites());
        assertEquals(Outcome.LINEARIZABLE, result.result().outcome());
        assertEquals(Outcome.LINEARIZABLE, result.reducedOutcome());
    }

    @Test
    void tieredCheckKeepsObservedUnknownWriteAndStillAcceptsHistory() {
        List<HistoryOperation> history = h(
            unknownPut("observed", "k", "unique-value", 0, 4),
            get("read-new", "k", 5, 6, "unique-value"));

        LinearizabilityChecker.TieredCheckResult result =
            checker.checkTiered(history, Limits.defaults());

        assertEquals(Tier.UNOBSERVED_UNKNOWN_WRITES_REMOVED, result.tier());
        assertEquals(0, result.removedUnknownWrites());
        assertTrue(result.result().linearizable());
    }

    @Test
    void tieredCheckFallsBackToFullHistoryAndRejectsNonLinearizableHistory() {
        List<HistoryOperation> history = h(
            put("known-write", "k", "written", 0, 1),
            unknownPut("unobserved", "k", "never-seen", 2, 4),
            get("impossible-read", "k", 5, 6, null));

        LinearizabilityChecker.TieredCheckResult result =
            checker.checkTiered(history, Limits.defaults());

        assertEquals(Tier.FULL_HISTORY, result.tier());
        assertEquals(1, result.removedUnknownWrites());
        assertEquals(Outcome.NON_LINEARIZABLE, result.reducedOutcome());
        assertEquals(Outcome.NON_LINEARIZABLE, result.result().outcome());
    }

    @Test
    void tieredReductionDoesNotHideMalformedOperationIds() {
        List<HistoryOperation> history = h(
            unknownPut("duplicate", "k", "unobserved", 0, 4),
            get("duplicate", "k", 5, 6, null));

        assertThrows(IllegalArgumentException.class, () ->
            checker.checkTiered(history, Limits.defaults()));
    }

    @Test
    void treatsUnknownThenRetriedPutAsOneIdempotentRequest() {
        List<HistoryOperation> validRetry = h(
            HistoryOperation.outcomeUnknown("put-first", "retry-client", 1,
                Type.PUT, "k", null, "old", 0, 4),
            get("observe-first", "k", 5, 6, "old"),
            putWithClient("put-newer", "newer-client", "k", "new", 7, 8),
            HistoryOperation.completed("put-retry", "retry-client", 1,
                Type.PUT, "k", null, "old", 9, 10, Result.writeOk()),
            get("observe-final", "k", 11, 12, "new"));
        List<HistoryOperation> staleRetry = new ArrayList<>(validRetry);
        staleRetry.set(4, get("observe-final-bad", "k", 11, 12, "old"));

        assertTrue(checker.check(validRetry).linearizable());
        assertFalse(checker.check(staleRetry).linearizable());
    }

    @Test
    void rejectsCasRetryThatDoesNotReturnTheMemoizedResult() {
        List<HistoryOperation> duplicateCas = h(
            HistoryOperation.outcomeUnknown("cas-first", "cas-client", 2,
                Type.CAS, "k", null, "first", 0, 4),
            get("cas-observe", "k", 5, 6, "first"),
            putWithClient("cas-newer", "newer-client", "k", "newer", 7, 8),
            HistoryOperation.completed("cas-retry", "cas-client", 2,
                Type.CAS, "k", null, "first", 9, 10, Result.cas(false, "newer")));

        assertFalse(checker.check(duplicateCas).linearizable());
    }

    @Test
    void partitionsIndependentRegistersByKey() {
        LinearizabilityChecker.CheckResult result = checker.check(h(
            put("key-a", "a", "one", 0, 1),
            put("key-b", "b", "two", 0, 1)));

        assertTrue(result.linearizable());
        assertEquals(2, result.keyPartitions());
        assertEquals(2, result.operationCount());
    }

    @Test
    void reportsInconclusiveWhenTheSearchBudgetIsExhausted() {
        List<HistoryOperation> history = h(
            put("budget-write", "k", "written", 0, 1),
            get("budget-stale-read", "k", 2, 3, null));

        LinearizabilityChecker.CheckResult result = checker.check(history,
            new Limits(100, 1, Duration.ofSeconds(1)));

        assertEquals(Outcome.INCONCLUSIVE, result.outcome());
        assertFalse(result.linearizable());
        assertFalse(result.conclusive());
        assertEquals(1, result.exploredStates());
    }

    @Test
    void reportsInconclusiveWhenHistoryExceedsPerKeyOperationLimit() {
        List<HistoryOperation> history = h(
            put("limited-write", "k", "written", 0, 1),
            get("limited-read", "k", 2, 3, "written"));

        LinearizabilityChecker.CheckResult result = checker.check(history,
            new Limits(1, 100, Duration.ofSeconds(1)));

        assertEquals(Outcome.INCONCLUSIVE, result.outcome());
        assertEquals(2, result.operationCount());
        assertEquals(1, result.keyPartitions());
        assertEquals(0, result.exploredStates());
    }

    @Test
    void reportsInconclusiveWhenWallClockBudgetExpires() {
        List<HistoryOperation> history = h(put("timed-write", "k", "written", 0, 1));

        LinearizabilityChecker.CheckResult result = checker.check(history,
            new Limits(10, 100, Duration.ofNanos(1)));

        assertEquals(Outcome.INCONCLUSIVE, result.outcome());
        assertFalse(result.conclusive());
    }

    private static List<HistoryOperation> h(HistoryOperation... operations) {
        return List.of(operations);
    }

    private static HistoryOperation put(String id, String key, String value,
                                        long invoke, long returned) {
        return putWithClient(id, "client-" + id, key, value, invoke, returned);
    }

    private static HistoryOperation putWithClient(String id, String clientId, String key,
                                                  String value, long invoke, long returned) {
        return HistoryOperation.completed(id, clientId, 1, Type.PUT, key, null,
            value, invoke, returned, Result.writeOk());
    }

    private static HistoryOperation get(String id, String key,
                                        long invoke, long returned, String result) {
        return HistoryOperation.completed(id, "client-" + id, 0, Type.GET, key, null,
            null, invoke, returned, Result.read(result));
    }

    private static HistoryOperation delete(String id, String key,
                                           long invoke, long returned) {
        return HistoryOperation.completed(id, "client-" + id, 1, Type.DELETE, key, null,
            null, invoke, returned, Result.writeOk());
    }

    private static HistoryOperation cas(String id, String key, String expected,
                                        String value, long invoke, long returned,
                                        boolean success, String result) {
        return HistoryOperation.completed(id, "client-" + id, 1, Type.CAS, key, expected,
            value, invoke, returned, Result.cas(success, result));
    }

    private static HistoryOperation casWithClient(String id, String clientId, long sequence,
                                                   String expected, String value, long invoke,
                                                   long returned, boolean success,
                                                   String result) {
        return HistoryOperation.completed(id, clientId, sequence, Type.CAS, "k", expected,
            value, invoke, returned, Result.cas(success, result));
    }

    private static List<HistoryOperation> withRandomUnknownGets(
        List<HistoryOperation> history, long seed) {
        Random random = new Random(seed);
        return history.stream().map(operation -> {
            if (operation.type() == Type.GET && !operation.outcomeUnknown()
                && random.nextBoolean()) {
                return HistoryOperation.outcomeUnknown(operation.id(), operation.clientId(),
                    operation.sequence(), Type.GET, operation.key(), null, null,
                    operation.invokeTime(), operation.returnTime());
            }
            return operation;
        }).toList();
    }

    private static HistoryOperation unknownPut(String id, String key, String value,
                                               long invoke, long timeout) {
        return HistoryOperation.outcomeUnknown(id, "client-" + id, 1, Type.PUT, key, null,
            value, invoke, timeout);
    }

    private static HistoryOperation unknownDelete(String id, String key,
                                                  long invoke, long timeout) {
        return HistoryOperation.outcomeUnknown(id, "client-" + id, 1, Type.DELETE, key,
            null, null, invoke, timeout);
    }

    private static HistoryOperation unknownCas(String id, String key, String expected,
                                               String value, long invoke, long timeout) {
        return HistoryOperation.outcomeUnknown(id, "client-" + id, 1, Type.CAS, key,
            expected, value, invoke, timeout);
    }
}
