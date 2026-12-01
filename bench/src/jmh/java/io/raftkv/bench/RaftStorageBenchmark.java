package io.raftkv.bench;

import io.raftkv.core.LogEntry;
import io.raftkv.statemachine.KvCommand;
import io.raftkv.statemachine.KvStateMachine;
import io.raftkv.storage.WalStorage;
import org.openjdk.jmh.annotations.Benchmark;
import org.openjdk.jmh.annotations.Level;
import org.openjdk.jmh.annotations.Scope;
import org.openjdk.jmh.annotations.Setup;
import org.openjdk.jmh.annotations.State;
import org.openjdk.jmh.annotations.TearDown;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;

@State(Scope.Thread)
public class RaftStorageBenchmark {
    private Path directory;
    private WalStorage storage;
    private KvStateMachine stateMachine;
    private final String command = KvCommand.put("jmh", 1, "key", "x".repeat(100)).encode();
    private long index;
    private long sequence;

    @Setup(Level.Iteration)
    public void openWal() throws IOException {
        Path root = Path.of(System.getProperty("raftkv.bench.dir", "build/jmh-data"))
            .toAbsolutePath();
        Files.createDirectories(root);
        directory = Files.createTempDirectory(root, "iteration-");
        storage = new WalStorage(directory);
        stateMachine = new KvStateMachine();
        index = 0;
        sequence = 0;
    }

    @TearDown(Level.Iteration)
    public void closeWal() throws IOException {
        storage.close();
        try (var files = Files.list(directory)) {
            for (Path file : files.toList()) Files.deleteIfExists(file);
        }
        Files.deleteIfExists(directory);
    }

    @Benchmark
    public LogEntry commandEncodeDecode() {
        String encoded = KvCommand.put("jmh", ++sequence, "key", "x".repeat(100)).encode();
        return new LogEntry(1, KvCommand.decode(encoded).encode());
    }

    @Benchmark
    public long walAppendAndFsync() {
        storage.appendLog(List.of(new LogEntry(1, command)));
        return ++index;
    }

    @Benchmark
    public String stateMachineApply() {
        String next = KvCommand.put("jmh-" + sequence, ++sequence,
            "key-" + sequence, "x".repeat(100)).encode();
        return stateMachine.applyAndReturn(new LogEntry(1, next));
    }
}
