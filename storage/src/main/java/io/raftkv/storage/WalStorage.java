package io.raftkv.storage;

import io.raftkv.core.LogEntry;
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
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.List;
import java.util.zip.CRC32;

/** Length-prefixed, CRC32-protected write-ahead log for term, vote, and log. */
public final class WalStorage implements Storage, AutoCloseable {
    private static final int RECORD_METADATA = 1;
    private static final int RECORD_LOG = 2;

    private final Path walPath;
    private long term;
    private String votedFor;
    private List<LogEntry> log = new ArrayList<>();

    public WalStorage(Path directory) throws IOException {
        boolean directoryCreated = !Files.exists(directory);
        Files.createDirectories(directory);
        if (directoryCreated) fsyncDirectory(directory);
        this.walPath = directory.resolve("raft.wal");
        if (!Files.exists(walPath)) {
            Files.createFile(walPath);
            fsyncDirectory(directory);
        }
        recover();
    }

    @Override public long term() { return term; }
    @Override public String votedFor() { return votedFor; }

    @Override
    public synchronized void persistTermAndVote(long term, String votedFor) {
        this.term = term;
        this.votedFor = votedFor;
        appendRecord(RECORD_METADATA, output -> {
            output.writeLong(term);
            output.writeUTF(votedFor == null ? "" : votedFor);
        });
    }

    @Override public synchronized List<LogEntry> log() { return List.copyOf(log); }

    @Override
    public synchronized void replaceLog(List<LogEntry> entries) {
        log = new ArrayList<>(entries);
        appendRecord(RECORD_LOG, output -> {
            output.writeInt(entries.size());
            for (LogEntry entry : entries) {
                output.writeLong(entry.term());
                byte[] command = entry.command().getBytes(StandardCharsets.UTF_8);
                output.writeInt(command.length);
                output.write(command);
            }
        });
    }

    /** Fsyncs the directory after directory or WAL-file creation on platforms that expose it. */
    private static void fsyncDirectory(Path directory) throws IOException {
        try (FileChannel channel = FileChannel.open(directory, StandardOpenOption.READ)) {
            channel.force(true);
        } catch (UnsupportedOperationException | java.nio.file.FileSystemException expected) {
            // Windows exposes no portable directory-handle fsync in Java 17.
        }
    }

    private void recover() throws IOException {
        try (FileChannel channel = FileChannel.open(walPath,
            StandardOpenOption.READ, StandardOpenOption.WRITE)) {
            long position = 0;
            long fileSize = channel.size();
            while (position + 4 <= fileSize) {
                ByteBuffer header = ByteBuffer.allocate(4).order(ByteOrder.BIG_ENDIAN);
                channel.position(position);
                if (channel.read(header) != 4) break;
                int payloadLength = header.flip().getInt();
                if (payloadLength <= 0 || payloadLength > 64 * 1024 * 1024
                    || position + 8L + payloadLength > fileSize) {
                    truncate(channel, position);
                    break;
                }
                ByteBuffer payload = ByteBuffer.allocate(payloadLength);
                if (channel.read(payload) != payloadLength) {
                    truncate(channel, position);
                    break;
                }
                ByteBuffer crcBuffer = ByteBuffer.allocate(4);
                if (channel.read(crcBuffer) != 4) {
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
    }

    private void applyPayload(byte[] bytes) throws IOException {
        try (DataInputStream input = new DataInputStream(new ByteArrayInputStream(bytes))) {
            int type = input.readUnsignedByte();
            if (type == RECORD_METADATA) {
                term = input.readLong();
                String vote = input.readUTF();
                votedFor = vote.isEmpty() ? null : vote;
            } else if (type == RECORD_LOG) {
                int count = input.readInt();
                List<LogEntry> recovered = new ArrayList<>(count);
                for (int i = 0; i < count; i++) {
                    long entryTerm = input.readLong();
                    int commandLength = input.readInt();
                    byte[] command = input.readNBytes(commandLength);
                    recovered.add(new LogEntry(entryTerm,
                        new String(command, StandardCharsets.UTF_8)));
                }
                log = recovered;
            }
        }
    }

    private void appendRecord(int type, PayloadWriter writer) {
        try (ByteArrayOutputStream bytes = new ByteArrayOutputStream();
             DataOutputStream output = new DataOutputStream(bytes)) {
            output.writeByte(type);
            writer.write(output);
            output.flush();
            byte[] payload = bytes.toByteArray();
            CRC32 crc = new CRC32();
            crc.update(payload, 0, payload.length);
            try (FileChannel channel = FileChannel.open(walPath,
                StandardOpenOption.WRITE, StandardOpenOption.APPEND)) {
                ByteBuffer header = ByteBuffer.allocate(4).order(ByteOrder.BIG_ENDIAN)
                    .putInt(payload.length);
                header.flip();
                channel.write(header);
                channel.write(ByteBuffer.wrap(payload));
                ByteBuffer crcBuffer = ByteBuffer.allocate(4).order(ByteOrder.BIG_ENDIAN)
                    .putInt((int) crc.getValue());
                crcBuffer.flip();
                channel.write(crcBuffer);
                channel.force(true);
            }
        } catch (IOException e) {
            throw new IllegalStateException("WAL append failed", e);
        }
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
