# Lab demo: OLTP и OLAP

Демо показывает работающую SQL-базу через HTTP и привязку функций к классам. Шардирование и репликация в демо не участвуют.

**Термины:**

- **spill** (выгрузка горячих строк из rowstore в colstore, когда rowstore превышает лимит памяти);
- **tombstone** (маркер в colstore, который скрывает устаревшую или удалённую версию ключа);
- **equi-join** (соединение таблиц по равенству значений одной колонки).

## Быстрый запуск

```bash
./scripts/demo-oltp.sh    # REST на localhost:8080, отдельный compose project
./scripts/demo-olap.sh    # REST на localhost:18080, принудительный spill
```

Оба скрипта:

- поднимают отдельный `docker compose` project;
- начинают с `down -v`, то есть очищают только свой demo-volume;
- ждут готовности REST;
- печатают JSON-ответы;
- оставляют контейнер запущенным (в конце есть команда остановки).

Если база уже запущена вручную:

```bash
SKIP_DOCKER=1 BASE_URL=http://localhost:8080 ./scripts/demo-oltp.sh
```

## Как это работает логически (простыми словами)

```text
HTTP POST /sql
  -> HttpRestServer: читает SQL-текст
  -> LocalGateway: в single-node просто передаёт дальше
  -> SimpleSqlParser: SQL -> PhysicalPlan (ScanPlan/InsertPlan/...)
  -> LocalQueryEngine: выполняет план
  -> HybridStorageImpl: решает, что делать с данными
       -> WAL (FileWal)          — журнал REDO
       -> SharedBuffer           — временно держит мутации
       -> InMemoryRowStore       — горячие строки (OLTP)
       -> DiskColumnStore        — сегменты на диске (OLAP)
       -> SpillWorker            — rowstore -> colstore
```

Коротко по функциям:

 1. **CREATE TABLE.** Схема создаётся и в rowstore, и в colstore. В colstore дополнительно пишется `schema.bin`, поэтому после рестарта схему можно восстановить. DDL не пишется в WAL.

 2. **INSERT.** Открывается implicit-транзакция. Сначала `FileWal` получает `DataChange` с полной строкой и делает `fsync`, потом мутация кладётся в `SharedBuffer`. При commit пишется `TxnBoundary(COMMITTED)`, CLOG помечает xid, и buffer выгружается в rowstore. Если rowstore переполнен — spill.

 3. **UPDATE / DELETE.** SQL сначала находит строки через общий scan (rowstore + colstore). Если строка горячая — пишется обычная мутация. Если строка уже в colstore — UPDATE делает tombstone (маркер удаления старой версии) и вставляет новую в rowstore, DELETE ставит tombstone. Дальше путь такой же: WAL -&gt; buffer -&gt; commit -&gt; rowstore.

 4. **SELECT / WHERE / ORDER BY.** Парсер строит `ScanPlan`, а `HybridStorageImpl.scan` читает строки из rowstore и colstore, убирает дубликаты по ключу (rowstore важнее), затем `RowPipeline` применяет filter, sort и projection.

 5. **GROUP BY и агрегаты.** После объединения строк `RowPipeline` группирует их и считает `COUNT/SUM/MIN/MAX/AVG`. Выход — `[groupBy-колонки, агрегаты]`.

 6. **JOIN.** Поддерживается equi-join (соединение по равенству значений одной общей колонки). Правая таблица превращается в hash-index, левая идёт по объединённым строкам rowstore + colstore. Наружу отдаются пары left/right.

 7. **WAL и recovery.** В WAL лежат `DataChange` (полная новая строка), `TxnBoundary` (commit/abort) и `SpillMark` (таблица уже в colstore). При старте `RecoveryService` проигрывает WAL, применяет только COMMITTED и пропускает данные до `SpillMark`.

 8. **CLOG и MVCC.** `InMemoryClog` хранит статусы транзакций. `Snapshot`фиксирует множество committed xid на момент создания. Rowstore хранит версии `(xid, row, deleted)` и отдаёт последнюю версию, видимую snapshot. Colstore версий не хранит — там всегда latest.

 9. **Buffer и spill.** `SharedBuffer` держит мутации до commit. При `bytesUsed >= bytesLimit * threshold` `SpillWorker` делает spill (выгружает строки из rowstore), пишет сегмент в colstore и добавляет `SpillMark` в WAL.

10. **Планировщик.** `VolcanoPlanner` сейчас — это парсер + построение `PhysicalPlan`; cost model и Volcano-операторов пока нет. Исполнение идёт через `LocalQueryEngine` и push-down в storage.

11. **REST.** `HttpRestServer` — тонкий адаптер: получил SQL, вызвал `Gateway.executeWithMetadata`, вернул `{columns, rows, rowsAffected}`.

## Ручные запросы до запуска скриптов

Подними отдельный ручной экземпляр, чтобы не пересекаться со скриптами:

```bash
DB_PORT=18090 DEBUG_PORT=15090 docker compose -p htap-manual up -d --build
BASE_URL=http://localhost:18090
sleep 3
```

Удобная функция для curl:

```bash
sql()  { curl -s -X POST -H 'Content-Type: text/plain' --data "$1" "$BASE_URL/sql"; echo; }
sqlq() { curl -s -o /dev/null -X POST -H 'Content-Type: text/plain' --data "$1" "$BASE_URL/sql"; }
```

### DDL

```bash
sql "CREATE TABLE manual_users (id INT PK SHARDKEY, name STRING)"
sql "CREATE TABLE manual_profiles (id INT PK, city STRING)"
sql "CREATE TABLE manual_orders (id INT PK, user_id INT, amount INT)"
```

Ожидаемо: `{"columns":[],"rows":[],"rowsAffected":0}`.

### DML

```bash
sql "INSERT INTO manual_users VALUES (1, 'alice')"
sql "INSERT INTO manual_users VALUES (2, 'bob')"
sql "INSERT INTO manual_users VALUES (3, 'carol')"
sql "INSERT INTO manual_profiles VALUES (1, 'NY')"
sql "INSERT INTO manual_profiles VALUES (2, 'SF')"
sql "INSERT INTO manual_profiles VALUES (3, 'LA')"
sql "INSERT INTO manual_orders VALUES (100, 1, 50)"
sql "INSERT INTO manual_orders VALUES (101, 1, 70)"
sql "INSERT INTO manual_orders VALUES (102, 2, 30)"
sql "INSERT INTO manual_orders VALUES (103, 3, 90)"
```

Ожидаемо: `rowsAffected: 1`.

### SELECT / WHERE / ORDER BY

```bash
sql "SELECT * FROM manual_users ORDER BY id ASC"
sql "SELECT * FROM manual_users WHERE id = 2"
sql "SELECT id, name FROM manual_users WHERE id >= 2 ORDER BY id DESC"
```

Ожидаемо: `columns` и `rows` с данными.

### JOIN

```bash
sql "SELECT * FROM manual_users JOIN manual_profiles ON id ORDER BY id ASC"
```

Ожидаемо: 3 строки, колонки `id,name,id,city`.

### GROUP BY

```bash
sql "SELECT user_id, COUNT(*), SUM(amount) FROM manual_orders GROUP BY user_id ORDER BY user_id ASC"
```

Ожидаемо: `[1,2,120]`, `[2,1,30]`, `[3,1,90]`.

### UPDATE / DELETE

```bash
sql "UPDATE manual_users SET name = 'ALICE' WHERE id = 1"
sql "SELECT name FROM manual_users WHERE id = 1"
sql "DELETE FROM manual_orders WHERE id = 102"
sql "SELECT COUNT(*) FROM manual_orders"
```

Ожидаемо: UPDATE/DELETE дают `rowsAffected: 1`.

### Ошибка

```bash
curl -s -o /tmp/htap-error.json -w '%{http_code}\n' \
  -X POST -H 'Content-Type: text/plain' --data 'BROKEN' "$BASE_URL/sql"
cat /tmp/htap-error.json
```

Ожидаемо: `400` и `{"error":"..."}`.

### Проверка recovery руками

```bash
docker compose -p htap-manual restart db
sleep 3
sql "SELECT COUNT(*) FROM manual_users"
```

Ожидаемо: строки на месте — WAL проигран заново.

### OLAP-руками (если хочется увидеть spill)

```bash
docker compose -p htap-manual down -v
DB_PORT=18090 DEBUG_PORT=15090 ROWSTORE_LIMIT_BYTES=1024 SPILL_THRESHOLD=0.5 \
  docker compose -p htap-manual up -d --build
sleep 3
sql "CREATE TABLE manual_events (id INT PK, category STRING, amount INT)"
for i in $(seq 1 30); do
  sqlq "INSERT INTO manual_events VALUES ($i, 'cat$((i % 3))', $((i % 10)))"
done
sql "SELECT COUNT(*) FROM manual_events"
sql "SELECT category, COUNT(*), SUM(amount) FROM manual_events GROUP BY category ORDER BY category ASC"
docker compose -p htap-manual exec -T db sh -c \
  'ls -l /data/columns/manual_events; du -sh /data/columns/manual_events'
```

Маленький `ROWSTORE_LIMIT_BYTES` заставляет строки уехать в colstore. Запросы после этого всё равно видят все данные, потому что `HybridStorage.scan`объединяет rowstore и colstore.

Очистка:

```bash
docker compose -p htap-manual down -v
```

## Карта функций → файлы/классы

| Функция | Где смотреть |
| --- | --- |
| Точка входа, wiring, recovery при старте | `src/main/java/com/example/dbapp/Main.java` |
| REST `POST /sql` | `rest/impl/HttpRestServer.java` |
| Gateway, local/RPC routing | `cluster/impl/LocalGateway.java`, `cluster/impl/StaticShardRouter.java` |
| SQL-парсер | `query/impl/SimpleSqlParser.java` |
| Планировщик/билдер планов | `query/impl/VolcanoPlanner.java` |
| Исполнение планов | `query/impl/LocalQueryEngine.java` |
| Планы | `query/impl/plan/*.java` |
| Фасад хранения, WAL/buffer/spill, composite scan/join | `storage/impl/HybridStorageImpl.java` |
| Общий sort/projection/groupBy/aggregates | `storage/impl/RowPipeline.java` |
| OLTP rowstore, версии строк | `storage/rowstore/impl/InMemoryRowStore.java` |
| OLAP colstore, сегменты, tombstone, stats | `storage/colstore/impl/DiskColumnStore.java` |
| WAL REDO | `storage/wal/impl/FileWal.java`, `BinaryWalRecordCodec.java` |
| Buffer | `storage/buffer/impl/InMemorySharedBuffer.java` |
| Spill policy/worker | `storage/spill/impl/WatermarkSpillPolicy.java`, `SpillWorkerImpl.java` |
| Транзакции, Snapshot, MVCC | `txn/impl/MvccTxnManager.java`, `txn/Snapshot.java` |
| CLOG | `txn/impl/InMemoryClog.java` |
| Recovery | `storage/impl/RecoveryService.java` |
| Шардирование (не в демо) | `cluster/impl/StaticShardRouter.java`, `cluster/RpcTransport.java` |
| Репликация (не в демо) | `replication/impl/SyncLogicalReplicator.java` |

## Сценарий 1: OLTP

Скрипт: `scripts/demo-oltp.sh`.

Показывает:

1. DDL: `CREATE TABLE users/profiles/orders`.
2. INSERT с implicit txn: WAL + fsync + buffer + rowstore.
3. SELECT, WHERE, ORDER BY.
4. JOIN `users` и `profiles` по общей колонке `id`.
5. GROUP BY + `COUNT/SUM`.
6. UPDATE/DELETE и `rowsAffected`.
7. RESTART контейнера и восстановление committed-данных из WAL.

Ключевые запросы:

```sql
CREATE TABLE users (id INT PK SHARDKEY, name STRING);
CREATE TABLE profiles (id INT PK, city STRING);
CREATE TABLE orders (id INT PK, user_id INT, amount INT);

INSERT INTO users VALUES (1, 'alice');
SELECT * FROM users WHERE id = 2;
SELECT * FROM users JOIN profiles ON id ORDER BY id ASC;
SELECT user_id, COUNT(*), SUM(amount)
FROM orders GROUP BY user_id ORDER BY user_id ASC;

UPDATE users SET name = 'ALICE' WHERE id = 1;
DELETE FROM orders WHERE id = 102;
```

Что показывает OLTP-путь:

- `InMemoryRowStore` — row-oriented point storage;
- `HybridStorageImpl` — WAL-first, buffer, commit, drain в rowstore;
- `MvccTxnManager` + `InMemoryClog` — статусы транзакций и Snapshot;
- `RecoveryService` — replay committed WAL после restart.

## Сценарий 2: OLAP

Скрипт: `scripts/demo-olap.sh`.

Скрипт запускает Main с:

```text
ROWSTORE_LIMIT_BYTES=1024
SPILL_THRESHOLD=0.5
```

и вставляет 200 строк. Из-за маленького rowstore каждая вставка уходит в spill, поэтому дальнейшие SELECT/GROUP BY читают rowstore + colstore.

Показывает:

1. `SELECT COUNT(*)` по 200 строкам после spill.
2. `GROUP BY category` с `COUNT/SUM/MIN/MAX/AVG`.
3. фильтр + `ORDER BY` по amount.
4. файлы сегментов в `/data/columns/events` внутри контейнера.

Ключевые запросы:

```sql
CREATE TABLE events (id INT PK, category STRING, amount INT);

SELECT COUNT(*) FROM events;

SELECT category, COUNT(*), SUM(amount), MIN(amount), MAX(amount), AVG(amount)
FROM events GROUP BY category ORDER BY category ASC;

SELECT id, category, amount
FROM events WHERE amount > 95 ORDER BY amount DESC;
```

Что показывает OLAP-путь:

- `DiskColumnStore` — сегменты на диске, tombstone-overlay, scan/filter;
- `HybridStorageImpl.scan` — union rowstore + colstore, дедуп по ключу;
- `RowPipeline` — sort/projection/groupBy/aggregates;
- `SpillWorkerImpl` — rowstore → colstore + `SpillMark` в WAL.

## Можно ли показать «хороший OLTP»?

**Функционально — да:** INSERT/UPDATE/DELETE/SELECT/WHERE/JOIN/GROUP BY, WAL, recovery, spill, CLOG, snapshot-видимость на уровне rowstore.

Оговорки:

- SQL `WHERE id = 2` сейчас идёт через scan + filter, а не через точечный `HybridStorage.get`; для OLTP-демонстрации это нормально, для бенчмарка — нет.
- Явных `BEGIN/COMMIT/ROLLBACK` через SQL нет — только implicit txn на statement.
- MVCC реализован на уровне rowstore/Snapshot; colstore версий не хранит.

## Можно ли показать «хороший OLAP»?

**Функционально — да:** агрегаты, GROUP BY, фильтры, сортировка и JOIN видят и rowstore, и colstore после spill.

**Как columnar-производительность — нет:**

- `DiskColumnStore` физически пишет row-oriented сегменты, не column-major;
- нет compression, vectorized execution, zone maps, late materialization;
- нет async compaction;
- `VolcanoPlanner` — парсер/билдер планов, без cost model и operator tree.

На защите лучше формулировать так: «OLAP-семантика и spill реализованы, физическая columnar-оптимизация и сжатие — следующие шаги».