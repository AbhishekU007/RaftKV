package io.raftkv.core;

/** Delivers Raft messages between nodes without any I/O in raft-core. */
public interface Transport {
    void send(String from, String to, Object message);
}
