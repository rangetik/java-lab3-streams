package ua.kpi.comsys.streams;

import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Gatherer;
import java.util.stream.Stream;

public class TransactionStreamAnalyzer {

    public Optional<Transaction> findFirstHighValueTransaction(Stream<Transaction> stream,
                                                               BigDecimal threshold) {
        requireNonNull(stream, "stream");
        requireNonNull(threshold, "threshold");

        return stream
                .filter(t -> amountOf(t)
                        .map(amount -> amount.compareTo(threshold) > 0)
                        .orElse(false))
                .findFirst();
    }

    public List<Transaction> takeTransactionsUntilBudgetExceeded(Stream<Transaction> stream,
                                                                 BigDecimal maxBudget) {
        requireNonNull(stream, "stream");
        requireNonNull(maxBudget, "maxBudget");

        AtomicReference<BigDecimal> spent = new AtomicReference<>(BigDecimal.ZERO);
        return stream
                .sequential()
                .filter(t -> amountOf(t).isPresent())
                .takeWhile(t -> {
                    BigDecimal total = spent.get().add(t.amount());
                    if (total.compareTo(maxBudget) > 0) {
                        return false;
                    }
                    spent.set(total);
                    return true;
                })
                .toList();
    }

    public List<List<Transaction>> processBatches(Stream<Transaction> stream,
                                                  int batchSize, int maxBatches) {
        requireNonNull(stream, "stream");
        if (batchSize <= 0) {
            throw new IllegalArgumentException("batchSize must be greater than 0");
        }
        if (maxBatches <= 0) {
            throw new IllegalArgumentException("maxBatches must be greater than 0");
        }

        return stream
                .gather(fixedBatches(batchSize, maxBatches))
                .toList();
    }

    static <T> Gatherer<T, ?, List<T>> fixedBatches(int batchSize, int maxBatches) {
        return Gatherer.ofSequential(
                BatchState<T>::new,
                (state, element, downstream) -> {
                    state.current.add(element);
                    if (state.current.size() < batchSize) {
                        return true;
                    }
                    boolean downstreamWantsMore = downstream.push(state.takeBatch());
                    return downstreamWantsMore && state.emitted < maxBatches;
                },
                (state, downstream) -> {
                    if (!state.current.isEmpty()) {
                        downstream.push(state.takeBatch());
                    }
                });
    }

    private static final class BatchState<T> {
        private List<T> current = new ArrayList<>();
        private int emitted;

        private List<T> takeBatch() {
            List<T> batch = current;
            current = new ArrayList<>();
            emitted++;
            return batch;
        }
    }

    private static Optional<BigDecimal> amountOf(Transaction transaction) {
        return Optional.ofNullable(transaction).map(Transaction::amount);
    }

    private static void requireNonNull(Object value, String name) {
        if (value == null) {
            throw new IllegalArgumentException(name + " cannot be null");
        }
    }
}