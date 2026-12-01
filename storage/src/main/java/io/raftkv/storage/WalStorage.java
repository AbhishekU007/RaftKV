package io.raftkv.storage;

import io.raftkv.core.LogEntry;
import io.raftkv.core.Snapshot;
import io.raftkv.core.Storage;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.function.Consumer;
import java.util.function.LongConsumer;
import java.util.zip.CRC32;

/** Length-prefixed, CRC32-protected write-ahead log for term, vote, and log. */
public final class WalStorage implements Storage, AutoCloseable {
    private static final int RECORD_METADATA = 1;
    private static final int RECORD_LOG = 2;
    private static final int RECORD_LOG_APPEND = 3;
    private static final int RECORD_LOG_TRUNCATE = 4;
    private static final int RECORD_COMPACT = 5;

    public enum SnapshotStep {
        TEMP_CREATED,
        SNAPSHOT_FSYNCED,
        SNAPSHOT_RENAMED,
        SNAPSHOT_DIRECTORY_SYNCED,
        COMPACTION_MARKER_FSYNCED,
        COMPACTED_WAL_FSYNCED,
        WAL_RENAMED,
        WAL_DIRECTORY_SYNCED
    }

    private final Path walPath;
    private final Path snapshotPath;
    private final Path snapshotTempPath;
    private final Path compactedWalPath;
    private final Consumer<SnapshotStep> snapshotStepHook;
    private final LongConsumer fsyncObserver;
    private long term;
    private String votedFor;
    private List<LogEntry> log = new ArrayList<>();
    private Snapshot snapshot = new Snapshot(0, 0, new byte[0]);
    private long logStartIndex = 1;

    public WalStorage(Path directory) throws IOException {
        this(directory, ignored -> { }, ignored -> { });
    }

    public WalStorage(Path directory, Consumer<SnapshotStep> snapshotStepHook)
        throws IOException {
        this(directory, snapshotStepHook, ignored -> { });
    }

    public WalStorage(Path directory, Consumer<SnapshotStep> snapshotStepHook,
                      LongConsumer fsyncObserver) throws IOException {
        boolean directoryCreated = !Files.exists(directory);
        Files.createDirectories(directory);
        if (directoryCreated) {
            fsyncDirectory(directory);
            Path parent = directory.toAbsolutePath().getParent();
            if (parent != null) fsyncDirectory(parent);
        }
        this.walPath = directory.resolve("raft.wal");
        this.snapshotPath = directory.resolve("raft.snapshot");
        this.snapshotTempPath = directory.resolve("raft.snapshot.tmp");
        this.compactedWalPath = directory.resolve("raft.wal.compact");
        this.snapshotStepHook = Objects.requireNonNull(snapshotStepHook);
        this.fsyncObserver = Objects.requireNonNull(fsyncObserver);
        if (!Files.exists(walPath)) {
            Files.createFile(walPath);
            fsyncDirectory(directory);
        }
        if (Files.exists(snapshotPath)) snapshot = readSnapshot(snapshotPath);
        recover();
    }

    @Override public long term() { return term; }
    @Override public String votedFor() { return votedFor; }

    @Override
    public synchronized void persistTermAndVote(long term, String votedFor) {
        appendRecord(RECORD_METADATA, output -> {
            output.writeLong(term);
            output.writeUTF(votedFor == null ? "" : votedFor);
        });
        this.term = term;
        this.votedFor = votedFor;
    }

    @Override public synchronized List<LogEntry> log() { return List.copyOf(log); }

    @Override public synchronized Snapshot snapshot() { return snapshot; }

    @Override public synchronized long lastLogIndex() {
        return logStartIndex + log.size() - 1;
    }

    @Override public synchronized long termAt(long index) {
        if (index == snapshot.lastIncludedIndex()) return snapshot.lastIncludedTerm();
        long offset = index - logStartIndex;
        if (offset < 0 || offset >= log.size()) return -1;
        return log.get((int) offset).term();
    }

    @Override
    public synchronized void replaceLog(List<LogEntry> entries) {
        int common = 0;
        while (common < log.size() && common < entries.size()
            && log.get(common).equals(entries.get(common))) common++;
        if (common < log.size()) truncateSuffix(logStartIndex + common);
        if (common < entries.size()) appendLog(entries.subList(common, entries.size()));
    }

    @Override
    public synchronized void appendLog(List<LogEntry> entries) {
        if (entries.isEmpty()) return;
        List<LogEntry> addition = List.copyOf(entries);
        appendRecord(RECORD_LOG_APPEND, output -> writeEntries(output, addition));
        log.addAll(addition);
    }

    @Override
    public synchronized void truncateSuffix(long firstRemovedIndex) {
        if (firstRemovedIndex <= snapshot.lastIncludedIndex()) {
            throw new IllegalArgumentException("Cannot truncate compacted snapshot entries");
        }
        long lastIndex = lastLogIndex();
        if (firstRemovedIndex > lastIndex) return;
        appendRecord(RECORD_LOG_TRUNCATE, output -> output.writeLong(firstRemovedIndex));
        int keep = (int) (firstRemovedIndex - logStartIndex);
        log.subList(keep, log.size()).clear();
    }

    @Override
    public synchronized void compact(Snapshot replacement) {
        long index = replacement.lastIncludedIndex();
        if (index < snapshot.lastIncludedIndex() || index > lastLogIndex()
            || termAt(index) != replacement.lastIncludedTerm()) {
            throw new IllegalArgumentException("Snapshot boundary is not present in the log");
        }
        installSnapshot(replacement);
    }

    @Override
    public synchronized void installSnapshot(Snapshot replacement) {
        long index = replacement.lastIncludedIndex();
        if (index <= snapshot.lastIncludedIndex()) return;
        boolean keepSuffix = index <= lastLogIndex()
            && termAt(index) == replacement.lastIncludedTerm();
        writeSnapshotAtomically(replacement);
        appendRecord(RECORD_COMPACT, output -> {
            output.writeLong(index);
            output.writeLong(replacement.lastIncludedTerm());
            output.writeBoolean(keepSuffix);
        });
        snapshotStepHook.accept(SnapshotStep.COMPACTION_MARKER_FSYNCED);
        snapshot = replacement;
        discardCompactedPrefix(index, keepSuffix);
        rewriteCompactedWal();
    }

    /** Fsyncs the directory after directory or WAL-file creation on platforms that expose it. */
    private static void fsyncDirectory(Path directory) throws IOException {
        try (FileChannel channel = FileChannel.open(directory, StandardOpenOption.READ)) {
            channel.force(true);
        } catch (UnsupportedOperationException expected) {
            if (!isWindows()) throw expected;
        } catch (java.nio.file.AccessDeniedException unsupportedOnWindows) {
            if (!isWindows()) throw unsupportedOnWindows;
        }
    }

    private static boolean isWindows() {
        return System.getProperty("os.name").toLowerCase(java.util.Locale.ROOT)
            .startsWith("windows");
    }

    private void recover() throws IOException {
        try (FileChannel channel = FileChannel.open(walPath,
            StandardOpenOption.READ, StandardOpenOption.WRITE)) {
            long position = 0;
            long fileSize = channel.size();
            while (position + 4 <= fileSize) {
                ByteBuffer header = ByteBuffer.allocate(4).order(ByteOrder.BIG_ENDIAN);
                channel.position(position);
                if (!readFully(channel, header)) break;
                int payloadLength = header.flip().getInt();
                if (payloadLength <= 0 || payloadLength > 64 * 1024 * 1024
                    || position + 8L + payloadLength > fileSize) {
                    truncate(channel, position);
                    break;
                }
                ByteBuffer payload = ByteBuffer.allocate(payloadLength);
                if (!readFully(channel, payload)) {
                    truncate(channel, position);
                    break;
                }
                ByteBuffer crcBuffer = ByteBuffer.allocate(4);
                if (!readFully(channel, crcBuffer)) {
                    truncate(channel, position);
                    break;
                }
                CRC32 crc = new CRC32();
                crc.update(payload.array(), 0, payloadLength);
                if ((int) crc.getValue() != crcBuffer.flip().getInt()) {
                    truncate(channel, position);
                    break;
                }
                applyPayload(payload.array());
                position += 8L + payloadLength;
            }
            if (position < fileSize) truncate(channel, position);
        }
        reconcileSnapshot();
    }

    private void applyPayload(byte[] bytes) throws IOException {
        try (DataInputStream input = new DataInputStream(new ByteArrayInputStream(bytes))) {
            int type = input.readUnsignedByte();
            if (type == RECORD_METADATA) {
                term = input.readLong();
                String vote = input.readUTF();
                votedFor = vote.isEmpty() ? null : vote;
            } else if (type == RECORD_LOG) {
                log = readEntries(input);
                logStartIndex = 1;
            } else if (type == RECORD_LOG_APPEND) {
                log.addAll(readEntries(input));
            } else if (type == RECORD_LOG_TRUNCATE) {
                truncateSuffixInMemory(input.readLong());
            } else if (type == RECORD_COMPACT) {
                long index = input.readLong();
                long includedTerm = input.readLong();
                boolean keepSuffix = input.readBoolean();
                if (snapshot.lastIncludedIndex() < index
                    || (snapshot.lastIncludedIndex() == index
                        && snapshot.lastIncludedTerm() != includedTerm)) {
                    throw new IOException("WAL compaction record has no matching snapshot file");
                }
                discardCompactedPrefix(index, keepSuffix);
            } else {
                throw new IOException("Unknown WAL record type " + type);
            }
            if (input.available() != 0) throw new IOException("Trailing WAL record data");
        }
    }

    private void writeSnapshotAtomically(Snapshot replacement) {
        byte[] image = encodeSnapshot(replacement);
        try (FileChannel channel = FileChannel.open(snapshotTempPath,
            StandardOpenOption.CREATE, StandardOpenOption.TRUNCATE_EXISTING,
            StandardOpenOption.WRITE)) {
            snapshotStepHook.accept(SnapshotStep.TEMP_CREATED);
            writeFully(channel, ByteBuffer.wrap(image));
            channel.force(true);
            snapshotStepHook.accept(SnapshotStep.SNAPSHOT_FSYNCED);
        } catch (IOException error) {
            throw new IllegalStateException("Could not write snapshot temp file", error);
        }
        try {
            Files.move(snapshotTempPath, snapshotPath, StandardCopyOption.ATOMIC_MOVE,
                StandardCopyOption.REPLACE_EXISTING);
            snapshotStepHook.accept(SnapshotStep.SNAPSHOT_RENAMED);
            fsyncDirectory(walPath.getParent());
            snapshotStepHook.accept(SnapshotStep.SNAPSHOT_DIRECTORY_SYNCED);
        } catch (IOException error) {
            throw new IllegalStateException("Could not atomically install snapshot", error);
        }
    }

    private static byte[] encodeSnapshot(Snapshot snapshot) {
        try (ByteArrayOutputStream bytes = new ByteArrayOutputStream();
             DataOutputStream output = new DataOutputStream(bytes)) {
            output.writeInt(0x524B5653);
            output.writeInt(1);
            output.writeLong(snapshot.lastIncludedIndex());
            output.writeLong(snapshot.lastIncludedTerm());
            byte[] data = snapshot.data();
            output.writeInt(data.length);
            output.write(data);
            output.flush();
            byte[] body = bytes.toByteArray();
            CRC32 crc = new CRC32();
            crc.update(body);
            output.writeInt((int) crc.getValue());
            output.flush();
            return bytes.toByteArray();
        } catch (IOException impossible) {
            throw new IllegalStateException("Could not encode snapshot", impossible);
        }
    }

    private static Snapshot readSnapshot(Path path) throws IOException {
        byte[] encoded = Files.readAllBytes(path);
        if (encoded.length < 32) throw new IOException("Snapshot file is truncated");
        CRC32 crc = new CRC32();
        crc.update(encoded, 0, encoded.length - 4);
        try (DataInputStream input = new DataInputStream(
            new ByteArrayInputStream(encoded))) {
            if (input.readInt() != 0x524B5653 || input.readInt() != 1) {
                throw new IOException("Invalid snapshot header");
            }
            long index = input.readLong();
            long term = input.readLong();
            int dataLength = input.readInt();
            if (dataLength < 0 || dataLength != encoded.length - 32) {
                throw new IOException("Invalid snapshot data length");
            }
            byte[] data = input.readNBytes(dataLength);
            int expectedCrc = input.readInt();
            if (expectedCrc != (int) crc.getValue()) {
                throw new IOException("Snapshot CRC mismatch");
            }
            return new Snapshot(index, term, data);
        }
    }

    private void rewriteCompactedWal() {
        try (FileChannel channel = FileChannel.open(compactedWalPath,
            StandardOpenOption.CREATE, StandardOpenOption.TRUNCATE_EXISTING,
            StandardOpenOption.WRITE)) {
            writeRecord(channel, RECORD_METADATA, output -> {
                output.writeLong(term);
                output.writeUTF(votedFor == null ? "" : votedFor);
            });
            writeRecord(channel, RECORD_COMPACT, output -> {
                output.writeLong(snapshot.lastIncludedIndex());
                output.writeLong(snapshot.lastIncludedTerm());
                output.writeBoolean(true);
            });
            if (!log.isEmpty()) {
                writeRecord(channel, RECORD_LOG_APPEND, output -> writeEntries(output, log));
            }
            forceWal(channel);
            snapshotStepHook.accept(SnapshotStep.COMPACTED_WAL_FSYNCED);
        } catch (IOException error) {
            throw new IllegalStateException("Could not write compacted WAL", error);
        }
        try {
            Files.move(compactedWalPath, walPath, StandardCopyOption.ATOMIC_MOVE,
                StandardCopyOption.REPLACE_EXISTING);
            snapshotStepHook.accept(SnapshotStep.WAL_RENAMED);
            fsyncDirectory(walPath.getParent());
            snapshotStepHook.accept(SnapshotStep.WAL_DIRECTORY_SYNCED);
        } catch (IOException error) {
            throw new IllegalStateException("Could not atomically replace WAL", error);
        }
    }

    private void reconcileSnapshot() throws IOException {
        long index = snapshot.lastIncludedIndex();
        if (index == 0) return;
        if (index < logStartIndex - 1) {
            throw new IOException("Snapshot is older than the WAL compaction boundary");
        }
        if (index == logStartIndex - 1) return;
        long lastIndex = logStartIndex + log.size() - 1;
        boolean keepSuffix = false;
        if (index <= lastIndex) {
            long offset = index - logStartIndex;
            keepSuffix = offset >= 0 && log.get((int) offset).term()
                == snapshot.lastIncludedTerm();
        }
        discardCompactedPrefix(index, keepSuffix);
    }

    private void discardCompactedPrefix(long index, boolean keepSuffix) {
        if (!keepSuffix) {
            log.clear();
            logStartIndex = index + 1;
            return;
        }
        int prefix = (int) (index - logStartIndex + 1);
        if (prefix < 0) return;
        if (prefix >= log.size()) {
            log.clear();
        } else {
            log.subList(0, prefix).clear();
        }
        logStartIndex = index + 1;
    }

    private void truncateSuffixInMemory(long firstRemovedIndex) {
        long lastIndex = logStartIndex + log.size() - 1;
        if (firstRemovedIndex > lastIndex) return;
        int keep = (int) (firstRemovedIndex - logStartIndex);
        if (keep >= 0) log.subList(keep, log.size()).clear();
    }

    private static void writeEntries(DataOutputStream output, List<LogEntry> entries)
        throws IOException {
        output.writeInt(entries.size());
        for (LogEntry entry : entries) {
            output.writeLong(entry.term());
            byte[] command = entry.command().getBytes(StandardCharsets.UTF_8);
            output.writeInt(command.length);
            output.write(command);
        }
    }

    private static List<LogEntry> readEntries(DataInputStream input) throws IOException {
        int count = input.readInt();
        if (count < 0 || count > 10_000_000) {
            throw new IOException("Invalid WAL entry count " + count);
        }
        List<LogEntry> entries = new ArrayList<>(count);
        for (int i = 0; i < count; i++) {
            long entryTerm = input.readLong();
            int commandLength = input.readInt();
            if (commandLength < 0 || commandLength > 64 * 1024 * 1024) {
                throw new IOException("Invalid WAL command length " + commandLength);
            }
            byte[] command = input.readNBytes(commandLength);
            if (command.length != commandLength) throw new IOException("Truncated WAL command");
            entries.add(new LogEntry(entryTerm,
                new String(command, StandardCharsets.UTF_8)));
        }
        return entries;
    }

    private void appendRecord(int type, PayloadWriter writer) {
        try (FileChannel channel = FileChannel.open(walPath,
            StandardOpenOption.WRITE, StandardOpenOption.APPEND)) {
            writeRecord(channel, type, writer);
            forceWal(channel);
        } catch (IOException e) {
            throw new IllegalStateException("WAL append failed", e);
        }
    }

    private void forceWal(FileChannel channel) throws IOException {
        long started = System.nanoTime();
        channel.force(true);
        fsyncObserver.accept(System.nanoTime() - started);
    }

    private static void writeRecord(FileChannel channel, int type, PayloadWriter writer)
        throws IOException {
        try (ByteArrayOutputStream bytes = new ByteArrayOutputStream();
             DataOutputStream output = new DataOutputStream(bytes)) {
            output.writeByte(type);
            writer.write(output);
            output.flush();
            byte[] payload = bytes.toByteArray();
            CRC32 crc = new CRC32();
            crc.update(payload, 0, payload.length);
            ByteBuffer header = ByteBuffer.allocate(4).order(ByteOrder.BIG_ENDIAN)
                .putInt(payload.length);
            header.flip();
            writeFully(channel, header);
            writeFully(channel, ByteBuffer.wrap(payload));
            ByteBuffer crcBuffer = ByteBuffer.allocate(4).order(ByteOrder.BIG_ENDIAN)
                .putInt((int) crc.getValue());
            crcBuffer.flip();
            writeFully(channel, crcBuffer);
        }
    }

    private static void writeFully(FileChannel channel, ByteBuffer data) throws IOException {
        while (data.hasRemaining()) {
            if (channel.write(data) < 0) throw new IOException("Unexpected end of file channel");
        }
    }

    private static boolean readFully(FileChannel channel, ByteBuffer data) throws IOException {
        while (data.hasRemaining()) {
            int count = channel.read(data);
            if (count < 0) return false;
        }
        return true;
    }

    private static void truncate(FileChannel channel, long position) throws IOException {
        channel.truncate(position);
        channel.force(true);
    }

    @Override public void close() { }

    @FunctionalInterface
    private interface PayloadWriter {
        void write(DataOutputStream output) throws IOException;
    }
}
