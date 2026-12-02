# Лабораторна робота 3 - Stream API, Optional та Stream Gatherers

**Студент:** Жила Іван Дмитрович, група ІМ-42, номер у списку групи - 12.

## Опис проєкту
Сервіс аналітики нескінченного стріму транзакцій інтернет-магазину (Java 25).
Клас `ua.kpi.comsys.streams.TransactionStreamAnalyzer`:
- `findFirstHighValueTransaction` - перша транзакція із сумою, більшою за ліміт (`filter` + `findFirst`, результат — `Optional`);
- `takeTransactionsUntilBudgetExceeded` - транзакції від початку стріму, поки їхня загальна сума не перевищує бюджет (`takeWhile`);
- `processBatches` - розбиття стріму на батчі по `batchSize`, не більше `maxBatches` (власний `Gatherer.ofSequential`).

Усі методи припиняють читати джерело, щойно результат відомий, тому працюють із нескінченними стрімами (`Stream.iterate`, `Stream.generate`).

## Розрахунок варіанта
V = N mod 3, де N = 12 (порядковий номер у списку групи).
V = 12 mod 3 = **0** → «Електронна комерція та стрім транзакцій».

## Збірка
- Gradle (Kotlin DSL) через Gradle Wrapper
- Версії залежностей - у `gradle/libs.versions.toml` (Version Catalog)
- JUnit 5, звіт покриття - JaCoCo

## Вимоги
- JDK 25

## Запуск тестів
Windows:
```
.\gradlew test
```
Linux / macOS:
```
./gradlew test
```
Повна збірка: `./gradlew build`

Тести на нескінченних стрімах позначені `@Timeout(value = 2, threadMode = SEPARATE_THREAD)`.

Звіти:
- тести - `build/reports/tests/test/index.html`
- покриття - `build/reports/jacoco/test/html/index.html`