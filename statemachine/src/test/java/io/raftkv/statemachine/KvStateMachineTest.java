package io.raftkv.statemachine;

import io.raftkv.core.LogEntry;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

final class KvStateMachineTest {
    @Test
    void putGetDeleteAndCas() {
        KvStateMachine state = new KvStateMachine();
        state.apply(new LogEntry(1, KvCommand.put("c1", 1, "key", "one").encode()));
        assertEquals("one", state.get("key"));

        state.apply(new LogEntry(1, KvCommand.cas("c1", 2, "key", "one", "two").encode()));
        assertEquals("two", state.get("key"));

        state.apply(new LogEntry(1, KvCommand.cas("c1", 3, "key", "wrong", "three").encode()));
        assertEquals("two", state.get("key"));

        state.apply(new LogEntry(1, KvCommand.delete("c1", 4, "key").encode()));
        assertNull(state.get("key"));
    }

    @Test
    void retryWithSameClientAndSequenceIsAppliedOnce() {
        KvStateMachine state = new KvStateMachine();
        String command = KvCommand.put("client-a", 9, "counter", "applied").encode();
        state.apply(new LogEntry(1, command));
        state.apply(new LogEntry(1, command));
        state.apply(new LogEntry(1, KvCommand.put("client-a", 8, "counter", "older").encode()));

        assertEquals("applied", state.get("counter"));
        assertEquals(9, state.dedupe().get("client-a").seq());
    }

    @Test
    void disablingDedupeReappliesTheSameRequest() {
        KvStateMachine state = new KvStateMachine(false);
        state.apply(new LogEntry(1,
            KvCommand.put("client-a", 1, "key", "first").encode()));
        state.apply(new LogEntry(1,
            KvCommand.put("client-a", 1, "key", "retry").encode()));

        assertEquals("retry", state.get("key"));
        assertTrue(state.dedupe().isEmpty());
    }

    @Test
    void dedupeTableSurvivesSnapshotRestore() {
        KvStateMachine original = new KvStateMachine();
        original.apply(new LogEntry(1, KvCommand.put("client-b", 12, "k", "v").encode()));

        KvStateMachine restored = new KvStateMachine();
        restored.restoreSnapshot(original.snapshotBytes());

        assertEquals("v", restored.get("k"));
        assertEquals(12, restored.dedupe().get("client-b").seq());
        restored.apply(new LogEntry(1,
            KvCommand.put("client-b", 12, "k", "replaced").encode()));
        assertEquals("v", restored.get("k"));
    }

    @Test
    void deleteMissingKeyIsNoOpAndCasFailureDoesNotChangeValue() {
        KvStateMachine state = new KvStateMachine();
        state.apply(new LogEntry(1, KvCommand.delete("c", 1, "missing").encode()));
        state.apply(new LogEntry(1, KvCommand.cas("c", 2, "missing", "x", "y").encode()));
        assertNull(state.get("missing"));
    }
}
