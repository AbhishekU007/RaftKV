package io.raftkv.core;

/** State machine that can serialize and restore its replicated state. */
public interface SnapshotStateMachine extends StateMachine {
    byte[] snapshotBytes();
    void restoreSnapshot(byte[] snapshot);
}
