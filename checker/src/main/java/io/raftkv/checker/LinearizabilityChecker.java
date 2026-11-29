package io.raftkv.checker;

import java.math.BigInteger;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.TreeMap;

import static io.raftkv.checker.HistoryOperation.Type;

/** Memoized Wing-Gong/Lowe search specialized for independent KV registers. */
public final class LinearizabilityChecker {
    public record CheckResult(
        boolean linearizable, int operationCount, int keyPartitions, long exploredStates) {}

    public CheckResult check(List<HistoryOperation> history) {
        Objects.requireNonNull(history, "history");
        Set<String> ids = new HashSet<>();
        Map<String, List<HistoryOperation>> byKey = new TreeMap<>();
        for (HistoryOperation operation : history) {
            Objects.requireNonNull(operation, "history operation");
            if (!ids.add(operation.id())) {
                throw new IllegalArgumentException("duplicate operation id: " + operation.id());
            }
            byKey.computeIfAbsent(operation.key(), ignored -> new ArrayList<>()).add(operation);
        }

        long explored = 0;
        for (List<HistoryOperation> operations : byKey.values()) {
            Search search = new Search(operations);
            if (!search.isLinearizable()) {
                return new CheckResult(false, history.size(), byKey.size(),
                    explored + search.exploredStates);
            }
            explored += search.exploredStates;
        }
        return new CheckResult(true, history.size(), byKey.size(), explored);
    }

    private static final class Search {
        private final List<HistoryOperation> operations;
        private final BigInteger[] realTimePredecessors;
        private final Map<SearchState, Boolean> memo = new HashMap<>();
        private long exploredStates;

        private Search(List<HistoryOperation> input) {
            operations = input.stream()
                .sorted(Comparator.comparingLong(HistoryOperation::invokeTime)
                    .thenComparing(HistoryOperation::id))
                .toList();
            realTimePredecessors = new BigInteger[operations.size()];
            for (int i = 0; i < operations.size(); i++) {
                BigInteger predecessors = BigInteger.ZERO;
                for (int j = 0; j < operations.size(); j++) {
                    Long completedAt = operations.get(j).returnTime();
                    if (i != j && completedAt != null
                        && completedAt <= operations.get(i).invokeTime()) {
                        predecessors = predecessors.setBit(j);
                    }
                }
                realTimePredecessors[i] = predecessors;
            }
        }

        private boolean isLinearizable() {
            return search(BigInteger.ZERO, null);
        }

        private boolean search(BigInteger completed, String value) {
            if (completed.bitCount() == operations.size()) return true;
            SearchState state = new SearchState(completed, value);
            Boolean previous = memo.get(state);
            if (previous != null) return previous;
            exploredStates++;

            for (int i = 0; i < operations.size(); i++) {
                if (completed.testBit(i)
                    || realTimePredecessors[i].andNot(completed).signum() != 0) {
                    continue;
                }
                HistoryOperation operation = operations.get(i);
                BigInteger after = completed.setBit(i);
                if (operation.outcomeUnknown()) {
                    if (search(after, value)) {
                        memo.put(state, true);
                        return true;
                    }
                    String possibleValue = applyUnknown(operation, value);
                    if (!Objects.equals(possibleValue, value)
                        && search(after, possibleValue)) {
                        memo.put(state, true);
                        return true;
                    }
                } else {
                    Transition transition = applyCompleted(operation, value);
                    if (transition != null && search(after, transition.value())) {
                        memo.put(state, true);
                        return true;
                    }
                }
            }
            memo.put(state, false);
            return false;
        }

        private static Transition applyCompleted(HistoryOperation operation, String current) {
            HistoryOperation.Result result = operation.result();
            return switch (operation.type()) {
                case GET -> Objects.equals(current, result.value())
                    ? new Transition(current) : null;
                case PUT -> new Transition(operation.value());
                case DELETE -> new Transition(null);
                case CAS -> {
                    boolean success = Objects.equals(current, operation.expected());
                    String resultValue = success ? operation.value() : current;
                    if (result.casSuccess() != success
                        || !Objects.equals(result.value(), resultValue)) {
                        yield null;
                    }
                    yield new Transition(success ? operation.value() : current);
                }
            };
        }

        private static String applyUnknown(HistoryOperation operation, String current) {
            return switch (operation.type()) {
                case PUT -> operation.value();
                case DELETE -> null;
                case CAS -> Objects.equals(current, operation.expected())
                    ? operation.value() : current;
                case GET -> current;
            };
        }
    }

    private record SearchState(BigInteger completed, String value) {}
    private record Transition(String value) {}
}
