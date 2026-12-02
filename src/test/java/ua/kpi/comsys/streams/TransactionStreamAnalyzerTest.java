package ua.kpi.comsys.streams;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.math.BigDecimal;
import java.time.LocalDateTime;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.IntFunction;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Timeout.ThreadMode.SEPARATE_THREAD;

class TransactionStreamAnalyzerTest {

    private static final LocalDateTime START = LocalDateTime.of(2026, 12, 1, 10, 0);

    private TransactionStreamAnalyzer analyzer;

    @BeforeEach
    void setUp() {
        analyzer = new TransactionStreamAnalyzer();
    }

    private static Transaction tx(int i, String amount) {
        String category = i % 2 == 0 ? "books" : "electronics";
        BigDecimal value = amount == null ? null : new BigDecimal(amount);
        return new Transaction("T-" + i, category, value, START.plusMinutes(i));
    }

    private static Stream<Transaction> infinite(IntFunction<String> amountFor, AtomicInteger produced) {
        return Stream.iterate(1, i -> i + 1)
                .map(i -> {
                    produced.incrementAndGet();
                    return tx(i, amountFor.apply(i));
                });
    }

    private static Stream<Transaction> endless(String amount) {
        AtomicInteger counter = new AtomicInteger();
        return Stream.generate(() -> tx(counter.incrementAndGet(), amount));
    }

    private static List<String> ids(List<Transaction> transactions) {
        return transactions.stream().map(Transaction::transactionId).toList();
    }

    private static List<List<String>> batchIds(List<List<Transaction>> batches) {
        return batches.stream().map(TransactionStreamAnalyzerTest::ids).toList();
    }

    @Nested
    @DisplayName("findFirstHighValueTransaction")
    class FindFirstHighValue {

        @Test
        @DisplayName("stream == null -> IllegalArgumentException")
        void nullStreamThrows() {
            IllegalArgumentException ex = assertThrows(IllegalArgumentException.class,
                    () -> analyzer.findFirstHighValueTransaction(null, BigDecimal.TEN));
            assertEquals("stream cannot be null", ex.getMessage());
        }

        @Test
        @DisplayName("threshold == null -> IllegalArgumentException")
        void nullThresholdThrows() {
            IllegalArgumentException ex = assertThrows(IllegalArgumentException.class,
                    () -> analyzer.findFirstHighValueTransaction(Stream.of(tx(1, "10")), null));
            assertEquals("threshold cannot be null", ex.getMessage());
        }

        @Test
        @DisplayName("скінченний стрім -> перша транзакція понад ліміт")
        void finiteStreamFindsFirst() {
            Stream<Transaction> stream = Stream.of(tx(1, "50"), tx(2, "150"), tx(3, "300"));

            Optional<Transaction> result = analyzer.findFirstHighValueTransaction(stream, new BigDecimal("100"));

            assertEquals(Optional.of("T-2"), result.map(Transaction::transactionId));
        }

        @Test
        @DisplayName("сума, що дорівнює ліміту, не вважається перевищенням")
        void equalToThresholdIsNotHigh() {
            Stream<Transaction> stream = Stream.of(tx(1, "100.00"), tx(2, "100.01"));

            Optional<Transaction> result = analyzer.findFirstHighValueTransaction(stream, new BigDecimal("100"));

            assertEquals(Optional.of("T-2"), result.map(Transaction::transactionId));
        }

        @Test
        @DisplayName("немає підходящої транзакції -> Optional.empty()")
        void noMatchReturnsEmpty() {
            Stream<Transaction> stream = Stream.of(tx(1, "10"), tx(2, "20"));

            assertTrue(analyzer.findFirstHighValueTransaction(stream, new BigDecimal("100")).isEmpty());
        }

        @Test
        @DisplayName("порожній стрім -> Optional.empty()")
        void emptyStreamReturnsEmpty() {
            assertTrue(analyzer.findFirstHighValueTransaction(Stream.empty(), BigDecimal.ONE).isEmpty());
        }

        @Test
        @DisplayName("null-транзакції та транзакції без суми пропускаються")
        void nullsAreSkipped() {
            Stream<Transaction> stream = Stream.of(null, tx(1, null), tx(2, "500"));

            Optional<Transaction> result = analyzer.findFirstHighValueTransaction(stream, new BigDecimal("100"));

            assertEquals(Optional.of("T-2"), result.map(Transaction::transactionId));
        }

        @Test
        @Timeout(value = 2, threadMode = SEPARATE_THREAD)
        @DisplayName("нескінченний стрім (iterate): знаходить і не читає зайвого")
        void infiniteStreamStopsAtFirstMatch() {
            AtomicInteger produced = new AtomicInteger();
            Stream<Transaction> stream = infinite(i -> String.valueOf(i * 10), produced);

            Optional<Transaction> result = analyzer.findFirstHighValueTransaction(stream, new BigDecimal("55"));

            assertEquals(Optional.of("T-6"), result.map(Transaction::transactionId));
            assertEquals(6, produced.get());
        }

        @Test
        @Timeout(value = 2, threadMode = SEPARATE_THREAD)
        @DisplayName("нескінченний стрім (generate): велика транзакція глибоко в стрімі")
        void infiniteGeneratedStream() {
            AtomicInteger counter = new AtomicInteger();
            Stream<Transaction> stream = Stream.generate(() -> {
                int i = counter.incrementAndGet();
                return tx(i, i == 10_000 ? "99999" : "1");
            });

            Optional<Transaction> result = analyzer.findFirstHighValueTransaction(stream, new BigDecimal("1000"));

            assertEquals(Optional.of("T-10000"), result.map(Transaction::transactionId));
        }
    }

    @Nested
    @DisplayName("takeTransactionsUntilBudgetExceeded")
    class TakeUntilBudgetExceeded {

        @Test
        @DisplayName("stream == null -> IllegalArgumentException")
        void nullStreamThrows() {
            IllegalArgumentException ex = assertThrows(IllegalArgumentException.class,
                    () -> analyzer.takeTransactionsUntilBudgetExceeded(null, BigDecimal.TEN));
            assertEquals("stream cannot be null", ex.getMessage());
        }

        @Test
        @DisplayName("maxBudget == null -> IllegalArgumentException")
        void nullBudgetThrows() {
            IllegalArgumentException ex = assertThrows(IllegalArgumentException.class,
                    () -> analyzer.takeTransactionsUntilBudgetExceeded(Stream.of(tx(1, "10")), null));
            assertEquals("maxBudget cannot be null", ex.getMessage());
        }

        @Test
        @DisplayName("бере транзакції, поки сума не перевищить бюджет")
        void takesUntilExceeded() {
            Stream<Transaction> stream = Stream.of(tx(1, "30"), tx(2, "40"), tx(3, "20"), tx(4, "50"));

            List<Transaction> result = analyzer.takeTransactionsUntilBudgetExceeded(stream, new BigDecimal("100"));

            assertEquals(List.of("T-1", "T-2", "T-3"), ids(result));
        }

        @Test
        @DisplayName("сума рівно в бюджет — ще не перевищення")
        void exactBudgetIsIncluded() {
            Stream<Transaction> stream = Stream.of(tx(1, "60"), tx(2, "40"), tx(3, "0.01"));

            List<Transaction> result = analyzer.takeTransactionsUntilBudgetExceeded(stream, new BigDecimal("100"));

            assertEquals(List.of("T-1", "T-2"), ids(result));
        }

        @Test
        @DisplayName("зупиняється на першому перевищенні, навіть якщо далі є дрібні транзакції")
        void stopsAtFirstExceed() {
            Stream<Transaction> stream = Stream.of(tx(1, "150"), tx(2, "10"));

            assertTrue(analyzer.takeTransactionsUntilBudgetExceeded(stream, new BigDecimal("100")).isEmpty());
        }

        @Test
        @DisplayName("скінченний стрім у межах бюджету -> усі транзакції")
        void wholeFiniteStreamFits() {
            Stream<Transaction> stream = Stream.of(tx(1, "10"), tx(2, "20"));

            List<Transaction> result = analyzer.takeTransactionsUntilBudgetExceeded(stream, new BigDecimal("100"));

            assertEquals(List.of("T-1", "T-2"), ids(result));
        }

        @Test
        @DisplayName("null-транзакції та транзакції без суми пропускаються")
        void nullsAreSkipped() {
            Stream<Transaction> stream = Stream.of(null, tx(1, null), tx(2, "10"));

            List<Transaction> result = analyzer.takeTransactionsUntilBudgetExceeded(stream, new BigDecimal("100"));

            assertEquals(List.of("T-2"), ids(result));
        }

        @Test
        @Timeout(value = 2, threadMode = SEPARATE_THREAD)
        @DisplayName("нескінченний стрім (iterate): читає лише одну зайву транзакцію")
        void infiniteStreamStopsAfterExceed() {
            AtomicInteger produced = new AtomicInteger();
            Stream<Transaction> stream = infinite(i -> "10", produced);

            List<Transaction> result = analyzer.takeTransactionsUntilBudgetExceeded(stream, new BigDecimal("95"));

            assertEquals(9, result.size());
            assertEquals(10, produced.get());
        }

        @Test
        @Timeout(value = 2, threadMode = SEPARATE_THREAD)
        @DisplayName("нескінченний стрім (generate) з копійками")
        void infiniteGeneratedStream() {
            List<Transaction> result =
                    analyzer.takeTransactionsUntilBudgetExceeded(endless("25.50"), new BigDecimal("100"));

            assertEquals(List.of("T-1", "T-2", "T-3"), ids(result));
        }
    }

    @Nested
    @DisplayName("processBatches")
    class ProcessBatches {

        @Test
        @DisplayName("stream == null -> IllegalArgumentException")
        void nullStreamThrows() {
            IllegalArgumentException ex = assertThrows(IllegalArgumentException.class,
                    () -> analyzer.processBatches(null, 2, 2));
            assertEquals("stream cannot be null", ex.getMessage());
        }

        @ParameterizedTest
        @ValueSource(ints = {0, -1, Integer.MIN_VALUE})
        @DisplayName("batchSize <= 0 -> IllegalArgumentException")
        void invalidBatchSizeThrows(int batchSize) {
            IllegalArgumentException ex = assertThrows(IllegalArgumentException.class,
                    () -> analyzer.processBatches(Stream.of(tx(1, "10")), batchSize, 1));
            assertEquals("batchSize must be greater than 0", ex.getMessage());
        }

        @ParameterizedTest
        @ValueSource(ints = {0, -1, Integer.MIN_VALUE})
        @DisplayName("maxBatches <= 0 -> IllegalArgumentException")
        void invalidMaxBatchesThrows(int maxBatches) {
            IllegalArgumentException ex = assertThrows(IllegalArgumentException.class,
                    () -> analyzer.processBatches(Stream.of(tx(1, "10")), 1, maxBatches));
            assertEquals("maxBatches must be greater than 0", ex.getMessage());
        }

        @Test
        @Timeout(value = 2, threadMode = SEPARATE_THREAD)
        @DisplayName("нескінченний стрім (iterate): рівно maxBatches батчів і нічого зайвого")
        void infiniteStreamStopsAfterMaxBatches() {
            AtomicInteger produced = new AtomicInteger();
            Stream<Transaction> stream = infinite(i -> "10", produced);

            List<List<Transaction>> batches = analyzer.processBatches(stream, 3, 2);

            assertEquals(List.of(List.of("T-1", "T-2", "T-3"), List.of("T-4", "T-5", "T-6")), batchIds(batches));
            assertEquals(6, produced.get());
        }

        @Test
        @Timeout(value = 2, threadMode = SEPARATE_THREAD)
        @DisplayName("нескінченний стрім (generate): багато маленьких батчів")
        void infiniteGeneratedStream() {
            List<List<Transaction>> batches = analyzer.processBatches(endless("1"), 1, 1000);

            assertEquals(1000, batches.size());
            assertTrue(batches.stream().allMatch(batch -> batch.size() == 1));
        }

        @Test
        @DisplayName("скінченний стрім з остачею -> останній батч неповний")
        void finiteStreamWithRemainder() {
            Stream<Transaction> stream = Stream.iterate(1, i -> i + 1).limit(7).map(i -> tx(i, "1"));

            List<List<Transaction>> batches = analyzer.processBatches(stream, 3, 10);

            assertEquals(List.of(
                    List.of("T-1", "T-2", "T-3"),
                    List.of("T-4", "T-5", "T-6"),
                    List.of("T-7")), batchIds(batches));
        }

        @Test
        @DisplayName("скінченний стрім без остачі -> лише повні батчі")
        void finiteStreamWithoutRemainder() {
            Stream<Transaction> stream = Stream.iterate(1, i -> i + 1).limit(6).map(i -> tx(i, "1"));

            List<List<Transaction>> batches = analyzer.processBatches(stream, 3, 10);

            assertEquals(List.of(List.of("T-1", "T-2", "T-3"), List.of("T-4", "T-5", "T-6")), batchIds(batches));
        }

        @Test
        @DisplayName("елементів більше, ніж вміщують maxBatches -> зайві не потрапляють у результат")
        void finiteStreamLongerThanLimit() {
            Stream<Transaction> stream = Stream.iterate(1, i -> i + 1).limit(10).map(i -> tx(i, "1"));

            List<List<Transaction>> batches = analyzer.processBatches(stream, 2, 3);

            assertEquals(List.of(List.of("T-1", "T-2"), List.of("T-3", "T-4"), List.of("T-5", "T-6")),
                    batchIds(batches));
        }

        @Test
        @DisplayName("порожній стрім -> порожній результат")
        void emptyStream() {
            assertTrue(analyzer.processBatches(Stream.empty(), 3, 3).isEmpty());
        }

        @Test
        @Timeout(value = 2, threadMode = SEPARATE_THREAD)
        @DisplayName("Gatherer поважає коротке замикання наступних операцій (limit)")
        void gathererStopsWhenDownstreamIsDone() {
            AtomicInteger produced = new AtomicInteger();

            List<List<Transaction>> batches = infinite(i -> "1", produced)
                    .gather(TransactionStreamAnalyzer.<Transaction>fixedBatches(2, 1_000_000))
                    .limit(1)
                    .toList();

            assertEquals(List.of(List.of("T-1", "T-2")), batchIds(batches));
            assertEquals(2, produced.get());
        }
    }
}