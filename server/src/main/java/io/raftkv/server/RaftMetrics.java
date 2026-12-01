package io.raftkv.server;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.atomic.DoubleAdder;
import java.util.concurrent.atomic.LongAdder;
import java.util.concurrent.atomic.AtomicReference;

/** Small Prometheus text-format registry kept outside the single-threaded Raft core. */
public final class RaftMetrics {
    private static final double[] LATENCY_BUCKETS = {
        0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5
    };

    private final ConcurrentMap<SeriesKey, LongAdder> counters = new ConcurrentHashMap<>();
    private final ConcurrentMap<SeriesKey, AtomicReference<Double>> gauges =
        new ConcurrentHashMap<>();
    private final ConcurrentMap<SeriesKey, Histogram> histograms = new ConcurrentHashMap<>();

    public void increment(String name, Map<String, String> labels) {
        counters.computeIfAbsent(key(name, labels), ignored -> new LongAdder()).increment();
    }

    public void initializeCounter(String name, Map<String, String> labels) {
        counters.computeIfAbsent(key(name, labels), ignored -> new LongAdder());
    }

    public void gauge(String name, Map<String, String> labels, double value) {
        gauges.computeIfAbsent(key(name, labels), ignored -> new AtomicReference<>(0.0))
            .set(value);
    }

    public void observeNanos(String name, Map<String, String> labels, long elapsedNanos) {
        histograms.computeIfAbsent(key(name, labels), ignored -> new Histogram())
            .observe(Math.max(0, elapsedNanos) / 1_000_000_000.0);
    }

    public void initializeHistogram(String name, Map<String, String> labels) {
        histograms.computeIfAbsent(key(name, labels), ignored -> new Histogram());
    }

    public String render() {
        StringBuilder output = new StringBuilder(2048);
        Set<String> declared = new HashSet<>();
        counters.entrySet().stream().sorted(Map.Entry.comparingByKey()).forEach(entry -> {
            appendType(output, declared, entry.getKey().name(), "counter");
            appendSample(output, entry.getKey(), entry.getValue().sum());
        });
        gauges.entrySet().stream().sorted(Map.Entry.comparingByKey()).forEach(entry -> {
            appendType(output, declared, entry.getKey().name(), "gauge");
            appendSample(output, entry.getKey(), entry.getValue().get());
        });
        histograms.entrySet().stream().sorted(Map.Entry.comparingByKey()).forEach(entry -> {
            appendType(output, declared, entry.getKey().name(), "histogram");
            appendHistogram(output, entry.getKey(), entry.getValue());
        });
        return output.toString();
    }

    private static void appendType(StringBuilder output, Set<String> declared,
                                   String name, String type) {
        if (declared.add(name)) output.append("# TYPE ").append(name).append(' ')
            .append(type).append('\n');
    }

    private static SeriesKey key(String name, Map<String, String> labels) {
        return new SeriesKey(name, labels);
    }

    private static void appendHistogram(StringBuilder output, SeriesKey key, Histogram value) {
        for (int i = 0; i < LATENCY_BUCKETS.length; i++) {
            Map<String, String> labels = new TreeMap<>(key.labels());
            labels.put("le", Double.toString(LATENCY_BUCKETS[i]));
            appendSample(output, new SeriesKey(key.name() + "_bucket", labels),
                value.buckets[i].sum());
        }
        Map<String, String> infiniteLabels = new TreeMap<>(key.labels());
        infiniteLabels.put("le", "+Inf");
        appendSample(output, new SeriesKey(key.name() + "_bucket", infiniteLabels),
            value.count.sum());
        appendSample(output, new SeriesKey(key.name() + "_sum", key.labels()), value.sum.sum());
        appendSample(output, new SeriesKey(key.name() + "_count", key.labels()),
            value.count.sum());
    }

    private static void appendSample(StringBuilder output, SeriesKey key, double value) {
        output.append(key.name());
        if (!key.labels().isEmpty()) {
            output.append('{');
            List<Map.Entry<String, String>> labels = new ArrayList<>(key.labels().entrySet());
            labels.sort(Map.Entry.comparingByKey());
            for (int i = 0; i < labels.size(); i++) {
                if (i > 0) output.append(',');
                Map.Entry<String, String> label = labels.get(i);
                output.append(label.getKey()).append("=\"")
                    .append(escape(label.getValue())).append('"');
            }
            output.append('}');
        }
        output.append(' ').append(Double.toString(value)).append('\n');
    }

    private static String escape(String value) {
        return value.replace("\\", "\\\\").replace("\"", "\\\"")
            .replace("\n", "\\n");
    }

    private record SeriesKey(String name, Map<String, String> labels)
        implements Comparable<SeriesKey> {
        private SeriesKey {
            labels = Collections.unmodifiableMap(new TreeMap<>(labels));
        }

        @Override public int compareTo(SeriesKey other) {
            int nameComparison = name.compareTo(other.name);
            return nameComparison != 0 ? nameComparison
                : labels.toString().compareTo(other.labels.toString());
        }
    }

    private static final class Histogram {
        private final LongAdder[] buckets = new LongAdder[LATENCY_BUCKETS.length];
        private final LongAdder count = new LongAdder();
        private final DoubleAdder sum = new DoubleAdder();

        private Histogram() {
            for (int i = 0; i < buckets.length; i++) buckets[i] = new LongAdder();
        }

        private void observe(double seconds) {
            count.increment();
            sum.add(seconds);
            for (int i = 0; i < LATENCY_BUCKETS.length; i++) {
                if (seconds <= LATENCY_BUCKETS[i]) buckets[i].increment();
            }
        }
    }
}
