package io.raftkv.checker;

import java.math.BigInteger;
import java.time.Duration;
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
    public enum Outcome { LINEARIZABLE, NON_LINEARIZABLE, INCONCLUSIVE }
    public enum Tier { UNOBSERVED_UNKNOWN_WRITES_REMOVED, FULL_HISTORY }

    public record Limits(int maxOperationsPerKey, long maxExploredStates, Duration timeLimit) {
        public Limits {
            if (maxOperationsPerKey < 1 || maxExploredStates < 1) {
                throw new IllegalArgumentException("checker limits must be positive");
            }
            Objects.requireNonNull(timeLimit, "timeLimit");
            if (timeLimit.isZero() || timeLimit.isNegative()) {
                throw new IllegalArgumentException("timeLimit must be positive");
            }
        }

        public static Limits defaults() {
            return new Limits(4096, 5000, Duration.ofSeconds(10));
        }
    }

    public record CheckResult(
        Outcome outcome, int operationCount, int keyPartitions, long exploredStates) {
        public boolean linearizable() { return outcome == Outcome.LINEARIZABLE; }
        public boolean conclusive() { return outcome != Outcome.INCONCLUSIVE; }
    }

    public record TieredCheckResult(
        Tier tier,
        CheckResult result,
        int originalOperationCount,
        int removedUnknownWrites,
        Outcome reducedOutcome,
        long reducedExploredStates) {}

    public CheckResult check(List<HistoryOperation> history) {
        return check(history, Limits.defaults());
    }

    public CheckResult check(List<HistoryOperation> history, Limits limits) {
        Objects.requireNonNull(history, "history");
        Objects.requireNonNull(limits, "limits");
        validateHistoryShape(history);
        long deadlineNanos = System.nanoTime() + limits.timeLimit().toNanos();
        Map<String, List<HistoryOperation>> byKey = new TreeMap<>();
        for (HistoryOperation operation : history) {
            if (operation.type() == Type.GET && operation.outcomeUnknown()) continue;
            byKey.computeIfAbsent(operation.key(), ignored -> new ArrayList<>()).add(operation);
        }

        Search.SearchBudget budget =
            new Search.SearchBudget(limits.maxExploredStates(), deadlineNanos);
        for (List<HistoryOperation> operations : byKey.values()) {
            if (operations.size() > limits.maxOperationsPerKey()) {
                return new CheckResult(Outcome.INCONCLUSIVE, history.size(), byKey.size(),
                    budget.exploredStates);
            }
            try {
                Search search = new Search(operations, budget);
                if (!search.isLinearizable()) {
                    return new CheckResult(Outcome.NON_LINEARIZABLE, history.size(),
                        byKey.size(), budget.exploredStates);
                }
            } catch (Search.BudgetExceeded ignored) {
                return new CheckResult(Outcome.INCONCLUSIVE, history.size(), byKey.size(),
                    budget.exploredStates);
            }
        }
        return new CheckResult(Outcome.LINEARIZABLE, history.size(), byKey.size(),
            budget.exploredStates);
    }

    public TieredCheckResult checkTiered(List<HistoryOperation> history, Limits limits) {
        Objects.requireNonNull(history, "history");
        Objects.requireNonNull(limits, "limits");
        validateHistoryShape(history);
        List<HistoryOperation> reduced = removeUnobservedUnknownWrites(history);
        int removed = history.size() - reduced.size();
        CheckResult reducedCheck = check(reduced, limits);
        if (reducedCheck.linearizable()) {
            return new TieredCheckResult(Tier.UNOBSERVED_UNKNOWN_WRITES_REMOVED,
                reducedCheck, history.size(), removed, reducedCheck.outcome(),
                reducedCheck.exploredStates());
        }

        CheckResult fullCheck = check(history, limits);
        return new TieredCheckResult(Tier.FULL_HISTORY, fullCheck, history.size(),
            removed, reducedCheck.outcome(), reducedCheck.exploredStates());
    }

    private static void validateHistoryShape(List<HistoryOperation> history) {
        Set<String> ids = new HashSet<>();
        Map<RequestIdentity, HistoryOperation> requestShapes = new HashMap<>();
        for (HistoryOperation operation : history) {
            Objects.requireNonNull(operation, "history operation");
            if (!ids.add(operation.id())) {
                throw new IllegalArgumentException("duplicate operation id: " + operation.id());
            }
            if (operation.type() == Type.GET) continue;
            RequestIdentity identity = RequestIdentity.of(operation);
            HistoryOperation previous = requestShapes.putIfAbsent(identity, operation);
            if (previous != null && (previous.type() != operation.type()
                || !previous.key().equals(operation.key())
                || !Objects.equals(previous.expected(), operation.expected())
                || !Objects.equals(previous.value(), operation.value()))) {
                throw new IllegalArgumentException(
                    "request identity has inconsistent arguments: " + identity);
            }
        }
    }

    private static List<HistoryOperation> removeUnobservedUnknownWrites(
        List<HistoryOperation> history) {
        Map<String, Set<String>> observedValuesByKey = new HashMap<>();
        for (HistoryOperation operation : history) {
            if (!operation.outcomeUnknown()
                && (operation.type() == Type.GET || operation.type() == Type.CAS)
                && operation.result().value() != null) {
                observedValuesByKey.computeIfAbsent(operation.key(), ignored -> new HashSet<>())
                    .add(operation.result().value());
            }
        }
        return history.stream().filter(operation -> {
            if (!operation.outcomeUnknown()
                || (operation.type() != Type.PUT && operation.type() != Type.CAS)) {
                return true;
            }
            return observedValuesByKey.getOrDefault(operation.key(), Set.of())
                .contains(operation.value());
        }).toList();
    }

    private static final class Search {
        private final List<HistoryOperation> operations;
        private final BigInteger[] realTimePredecessors;
        private final Map<SearchState, Boolean> memo = new HashMap<>();
        private final SearchBudget budget;

        private static final class SearchBudget {
            private final long maxExploredStates;
            private final long deadlineNanos;
            private long exploredStates;

            private SearchBudget(long maxExploredStates, long deadlineNanos) {
                this.maxExploredStates = maxExploredStates;
                this.deadlineNanos = deadlineNanos;
            }

            private void checkTime() {
                if (System.nanoTime() - deadlineNanos >= 0) throw BudgetExceeded.INSTANCE;
            }

            private void visit() {
                checkTime();
                if (exploredStates >= maxExploredStates) throw BudgetExceeded.INSTANCE;
                exploredStates++;
            }
        }

        private static final class BudgetExceeded extends RuntimeException {
            private static final BudgetExceeded INSTANCE = new BudgetExceeded();

            private BudgetExceeded() {
                super(null, null, false, false);
            }
        }

        private Search(List<HistoryOperation> input, SearchBudget budget) {
            this.budget = budget;
            operations = input.stream()
                .sorted(Comparator.comparingLong(HistoryOperation::invokeTime)
                    .thenComparing(HistoryOperation::id))
                .toList();
            realTimePredecessors = new BigInteger[operations.size()];
            for (int i = 0; i < operations.size(); i++) {
                budget.checkTime();
                BigInteger predecessors = BigInteger.ZERO;
                for (int j = 0; j < operations.size(); j++) {
                    if ((j & 63) == 0) budget.checkTime();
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
            return search(BigInteger.ZERO, null, Map.of());
        }

        private boolean search(BigInteger completed, String value,
                               Map<RequestIdentity, HistoryOperation.Result> dedupe) {
            budget.checkTime();
            if (completed.bitCount() == operations.size()) return true;
            SearchState state = new SearchState(completed, value, dedupe);
            Boolean previous = memo.get(state);
            if (previous != null) return previous;
            budget.visit();

            for (int i = 0; i < operations.size(); i++) {
                if (completed.testBit(i)
                    || realTimePredecessors[i].andNot(completed).signum() != 0) {
                    continue;
                }
                HistoryOperation operation = operations.get(i);
                BigInteger after = completed.setBit(i);
                RequestIdentity identity = operation.type() == Type.GET
                    ? null : RequestIdentity.of(operation);
                HistoryOperation.Result previousResult = identity == null
                    ? null : dedupe.get(identity);
                if (operation.outcomeUnknown()) {
                    if (search(after, value, dedupe)) {
                        memo.put(state, true);
                        return true;
                    }
                    if (previousResult != null) {
                        continue;
                    }
                    Transition possible = apply(operation, value);
                    Map<RequestIdentity, HistoryOperation.Result> appliedDedupe =
                        withResult(dedupe, identity, possible.result());
                    if (search(after, possible.value(), appliedDedupe)) {
                        memo.put(state, true);
                        return true;
                    }
                } else {
                    if (previousResult != null) {
                        if (previousResult.equals(operation.result())
                            && search(after, value, dedupe)) {
                            memo.put(state, true);
                            return true;
                        }
                        continue;
                    }
                    Transition transition = applyCompleted(operation, value);
                    if (transition != null && search(after, transition.value(),
                        withResult(dedupe, identity, transition.result()))) {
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
            Transition transition = apply(operation, current);
            return switch (operation.type()) {
                case GET -> Objects.equals(current, result.value()) ? transition : null;
                case PUT, DELETE -> result.equals(transition.result()) ? transition : null;
                case CAS -> {
                    yield result.equals(transition.result()) ? transition : null;
                }
            };
        }

        private static Transition apply(HistoryOperation operation, String current) {
            return switch (operation.type()) {
                case GET -> new Transition(current, HistoryOperation.Result.read(current));
                case PUT -> new Transition(operation.value(),
                    HistoryOperation.Result.writeOk());
                case DELETE -> new Transition(null, HistoryOperation.Result.writeOk());
                case CAS -> {
                    boolean success = Objects.equals(current, operation.expected());
                    String resultValue = success ? operation.value() : current;
                    yield new Transition(success ? operation.value() : current,
                        HistoryOperation.Result.cas(success, resultValue));
                }
            };
        }

        private static Map<RequestIdentity, HistoryOperation.Result> withResult(
            Map<RequestIdentity, HistoryOperation.Result> dedupe,
            RequestIdentity identity, HistoryOperation.Result result) {
            if (identity == null) return dedupe;
            Map<RequestIdentity, HistoryOperation.Result> next = new HashMap<>(dedupe);
            next.put(identity, result);
            return Map.copyOf(next);
        }
    }

    private record SearchState(BigInteger completed, String value,
                               Map<RequestIdentity, HistoryOperation.Result> dedupe) {}
    private record RequestIdentity(String clientId, long sequence) {
        private static RequestIdentity of(HistoryOperation operation) {
            return new RequestIdentity(operation.clientId(), operation.sequence());
        }
    }
    private record Transition(String value, HistoryOperation.Result result) {}
}
