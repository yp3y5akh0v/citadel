# citadeldb-sql

SQL for the [Citadel](https://github.com/yp3y5akh0v/citadel) embedded database.
Install both crates and open `citadel_sql::Connection` on a `citadel::Database`.

```sh
cargo add citadeldb citadeldb-sql
```

## Rust API

| Task | `Connection` methods |
| --- | --- |
| Run one statement | `execute`, `execute_params` |
| Read rows | `query`, `query_params` |
| Limit storage reads | `query_params_bounded` with a shared `ReadBudget` |
| Reuse a statement | `prepare` with `$1`, `$2` and subsequent parameters |
| Run a script | `execute_script` returns a `ScriptExecution` with `completed` results and an optional `error` |
| Watch a query | `watch` returns `Result<LiveQuery>` |

A read budget can span multiple queries. Storage checks the row size before
allocating an overflow buffer. A prepared read uses the active transaction
or opens a read snapshot for that execution. The connection recompiles the
statement if its schema generation has changed.

Both `prepare` and `execute` can reject unknown column names before reading
any rows. Check references inside views and triggers as well.

## Live queries

`Connection::watch` runs one read-only `SELECT` and keeps its answer. The
example uses an in-memory database and reads the passphrase from `CITADEL_KEY`.

```rust
use citadel::DatabaseBuilder;
use citadel_sql::{Connection, Value};

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let key = std::env::var("CITADEL_KEY")?;
    let db = DatabaseBuilder::new("")
        .passphrase(key.as_bytes())
        .create_in_memory()?;
    let conn = Connection::open(&db)?;
    conn.execute("CREATE TABLE notes (id INTEGER PRIMARY KEY, body TEXT)")?;

    let mut note = conn.watch("SELECT body FROM notes WHERE id = $1", &[Value::Integer(1)])?;
    assert!(note.answer().rows.is_empty());

    conn.execute("INSERT INTO notes VALUES (1, 'hello')")?;
    let changed = note.poll()?.expect("the insert changed the answer");
    assert_eq!(changed.rows.len(), 1);
    assert!(note.poll()?.is_none());
    Ok(())
}
```

- `answer()` borrows the last result. `poll()` checks once. `wait(timeout)`
  waits for a change or a timeout. Both return `Result<Option<&QueryResult>>`.
  Use `?` to propagate errors. A successful check yields `Some(answer)` for
  a changed result and `None` otherwise.
- A check compares the previous snapshot with the latest committed state of
  the same database. It can combine several commits. An edit followed by a
  reversal between checks can leave the answer unchanged. Uncommitted writes
  stay invisible, even on the connection that opened the watch.
- The comparison includes column names and row order. Add an `ORDER BY` with
  a unique final key when order matters. Values must depend on stored data
  and bound parameters. Citadel rejects queries that depend on the clock,
  random values, session settings or system tables.
- Citadel skips shared subtrees and can avoid repeating a query when the
  changes cannot affect it. A refresh may still run the whole query. Choose
  the columns and rows you need, especially for a large result.
- A watch pins its last snapshot. Check regularly so old pages can be reused
  and drop the watch when finished.

Use `LiveQuery::open(&db, &conn, sql, params)` when a handle needs to borrow
the database independently of the session. The database must be the same
instance the connection uses. The watch resolves temporary table names in
that session.

## Indexes and pagination

Put equality filters first in a composite B-tree. Follow them with the sort
keys and a unique tie-breaker. This example asks for the next page of
events in region 7 after ID 100. The search examples use the same table.

```sql
CREATE TABLE events (
    id INTEGER PRIMARY KEY,
    region INTEGER,
    body TEXT,
    data JSONB
);
INSERT INTO events VALUES
    (101, 7, 'Ask about cats', '{"kind":"call","seconds":45}'::JSONB),
    (102, 7, 'Ask about dogs', '{"kind":"call","seconds":90}'::JSONB);
CREATE INDEX events_page ON events (region, id);
EXPLAIN SELECT id FROM events
WHERE region = 7 AND id > 100 ORDER BY id LIMIT 20;
```

- `EXPLAIN` identifies the selected index. `COVERING` means the index can
  supply the required values without loading the base rows. The plan of a
  view or of a query in `FROM` is indented below the line that reads it.
- When a view or a subquery in `FROM` selects columns from one table, the
  planner can use that table’s keys and indexes directly, even with a
  `WHERE` clause. The same applies to eligible nonrecursive CTEs read once.
- A matching ordered scan can stop after the requested number of qualifying
  rows. Use `ORDER BY` for deterministic pages.
- For queries using only `MIN` and `MAX`, the planner can read the first or
  last matching entry in key or index order. Equality filters can fix the
  preceding columns of a composite key.
- The planner can seek individual keys for eligible `IN` lists and for
  `= ANY (array)`, including lists after a fixed index prefix. Repeated values
  do not duplicate rows.
  Exact matches can supply `COUNT(*)` directly. Additional conditions may
  require reading and filtering rows.
- A text index with `BINARY` or `NOCASE` collation can narrow the search for
  `LIKE 'abc%'`. ASCII letters match in either case. A leading wildcard such
  as `'%abc'` gives the planner no prefix to look up.
- Partial indexes use `CREATE INDEX ... WHERE`. Expression indexes can use
  keys such as `LOWER(email)`. `CREATE INDEX CONCURRENTLY` scans a read
  snapshot and rescans at commit if the generation changed.

## Search

| Index | Predicate |
| --- | --- |
| `USING gin` | JSONB containment with `@>` |
| `USING fts` | `tsvector @@ tsquery` with matching document configuration |
| [PRISM](https://crates.io/crates/citadeldb-vector) | Nearest neighbors of a `VECTOR(N)` value |

A text column on the left of `@@` uses English by default. To preserve
unmodified words, select `simple` for both the index and the document.
This search returns event 101.

```sql
CREATE INDEX event_words ON events USING fts (body) WITH (config = 'simple');
SELECT id FROM events
WHERE to_tsvector('simple', body) @@ to_tsquery('simple', 'cats');
```

Full-text functions include `plainto_tsquery`, `phraseto_tsquery`,
`websearch_to_tsquery`, `setweight`, `strip`, `ts_rank` and `ts_rank_cd`.
JSON and JSONB support path operators, `JSON_TABLE`, `JSON_EXISTS`,
`JSON_VALUE`, `JSON_QUERY` and the SQL/JSON item methods.

When you compare text with a number, Citadel parses the text as a number.
For example, `id = '7'` matches the integer 7. Text that cannot be parsed
as a number is unequal to every number. Booleans can match text such as
`'true'` or `'no'` and the numbers 1 and 0.

JSON values sort by content in this order — null, strings, numbers, false,
true, arrays and objects. Citadel compares numbers by value. When comparing
text with a JSON value, Citadel reads the text as JSON. Numbers, booleans
and dates compare with the corresponding value inside the JSON document.

JSON primary keys, unique indexes and foreign keys use the same equality as
two JSON values in a query. For example, `{"a":1,"b":2}` and `{"b":2, "a":1}`
identify the same key. The JSON numbers `1` and `1.0` are distinct. Reading
a JSON column returns its original text.

Find calls shorter than a minute. Only event 101 matches.

```sql
SELECT id FROM events
WHERE data @> '{"kind": "call"}'::JSONB AND data -> 'seconds' < 60
ORDER BY data -> 'seconds';
```

## Statements

| Area | Forms |
| --- | --- |
| Schema | `STRICT` and `TEMP` tables, stored and virtual generated columns, views, materialized views, `REFRESH ... CONCURRENTLY` |
| Queries | Inner and outer joins, `CROSS`, `LATERAL`, `ANY`, `ALL`, recursive CTEs, set operations, window functions, arrays |
| Writes | `INSERT ... ON CONFLICT`, `UPDATE`, `DELETE`, `TRUNCATE`, `RETURNING` with `OLD` and `NEW` aliases, data-modifying CTEs |
| Triggers | Row and statement triggers, `INSTEAD OF` on views, transition tables, `WHEN`, `UPDATE OF`, `ENABLE TRIGGER` and `DISABLE TRIGGER` |
| Transactions | `BEGIN READ ONLY`, `BEGIN READ WRITE`, savepoints, `SET LOCAL TIME ZONE` |
| Catalog | `information_schema`, `pg_timezone_names`, `pg_timezone_abbrevs`, `pg_matviews`, `SHOW TRIGGERS`, `SHOW MATERIALIZED VIEWS` |

### Evaluation rules

In a condition, zero is false and other numbers are true. Citadel reads
text as a boolean and evaluates JSON by its contents. Invalid boolean text
raises an error. `AND` and `OR` skip the right side when the left side
determines the result.

Correlated subqueries work in `UPDATE ... SET`, with their values computed from
the rows before the update. `LATERAL` subqueries support joins, subqueries and
grouping with `INNER`, `CROSS` or `LEFT` joins. Window functions in grouped queries
run after `GROUP BY` and `HAVING`, over the remaining groups. Aggregate
`FILTER (WHERE ...)` is supported without `OVER`. Window-call filters are rejected.
`GREATEST` and `LEAST` skip NULL arguments and return NULL when all arguments are NULL.

Current date/time functions use the connection's session zone and transaction-start clock.
`STATEMENT_TIMESTAMP()` is statement-stable and `CLOCK_TIMESTAMP()` reads the wall clock.
`SET TIME ZONE` accepts IANA names, fixed offsets, numeric hours, intervals, `LOCAL`, and `DEFAULT`.

Set-returning JSON functions work as the primary `FROM` source. Function calls as
joined sources (`... JOIN function(...)`) return an unsupported-feature error.

`CREATE MATERIALIZED VIEW` requires unique output column names after ASCII case
folding, with or without data. Use distinct aliases for repeated names.

### Date and time functions

`DATE`, `TIME`, `DATETIME`, `JULIANDAY`, `UNIXEPOCH` and `STRFTIME` take a time value
and any number of modifiers, applied from left to right. `TIMEDIFF` takes two time
values.

```sql
SELECT DATE('2024-01-31', '+1 month', 'floor');              -- 2024-02-29
SELECT DATETIME(1700000000, 'unixepoch', 'start of month');  -- 2023-11-01 00:00:00
SELECT STRFTIME('%A, %d %B', '2024-03-15');                  -- Friday, 15 March
SELECT TIMEDIFF('2024-03-15', '2024-01-01');                 -- +0000-02-14 00:00:00.000
```

| Modifier | Effect |
| --- | --- |
| `'+3 days'`, `'-1.5 hours'` | Moves by seconds, minutes, hours, days, months or years |
| `'+01:30'`, `'-0001-02-15'` | Moves by a time or by years, months and days |
| `'floor'` | After a move by months, takes the last day of a shorter month |
| `'start of month'`, `'end of month'` | First or last moment of the day, month or year |
| `'weekday 1'`, `'weekday -1'` | Next or previous Monday, or the day itself. `0` is Sunday |
| `'unixepoch'`, `'julianday'`, `'auto'` | What the number before it counts |
| `'localtime'`, `'utc'` | Converts from UTC to the session zone, or back |
| `'subsec'` | Fractions of a second in `UNIXEPOCH` and `%s` |

- `DATE`, `TIME` and `DATETIME` return `DATE`, `TIME` and `TIMESTAMP` values with
  microseconds.
- An invalid time value, modifier or format is an error.
- An integer without a modifier counts Unix seconds in `DATE` and `DATETIME`. Every
  other number needs `'unixepoch'`, `'julianday'` or `'auto'` behind it.
- `'now'` is the start of the transaction, in the session zone for `DATE`, `TIME` and
  `DATETIME` and in UTC for the other functions.

`'now'`, `'localtime'` and `'utc'` are errors in an index or a generated column.

## Collations and constraints

Text primary keys enforce their declared collation. `NOCASE` ignores ASCII
case and `RTRIM` ignores trailing spaces. Foreign-key checks and referential actions
use the referenced parent columns' collations. Column index keys inherit their
column's collation unless explicitly overridden, including by `COLLATE BINARY`.

An `UPDATE` changes all of its rows before their keys are compared, so
`UPDATE t SET id = id + 1` moves a run of keys and two rows can swap theirs.
Children follow their own parent through such a change. Row triggers fire around
each row by itself. Rows that take each other's keys change together instead, after
all of their `BEFORE` triggers and before any of their `AFTER` triggers.

`INSERT`, `UPDATE` and `DELETE` on a view run its `INSTEAD OF` triggers once for each
row. A statement works out all of its rows before the first of these triggers runs,
and `RETURNING` gives these rows. `ON CONFLICT` on a view is an error.

`REINDEX` or `REINDEX DATABASE` rebuilds all indexes. `REINDEX TABLE name` rebuilds
a table's indexes, and `REINDEX INDEX name` rebuilds one index. `REINDEX name`
resolves a table name before an index name. Rebuilds are atomic and can run inside
an explicit transaction. A single-index rebuild keeps its existing key rules.

`INTERVAL` keys compare by length. `'1 month'`, `'30 days'` and `'720 hours'`
represent the same primary, unique, foreign or index key. Stored fields remain
unchanged. `COLLATE` on an INTERVAL column or index key is an error.

Foreign keys require a primary key or a compatible full unique B-tree index on
the referenced columns. Partial and expression indexes do not qualify. An index
needed to enforce a constraint cannot be dropped without a suitable replacement.

A reference is judged by what its statement leaves. Rows of one `INSERT` can refer
to each other in any order, and a row trigger can create the parent of a new row.
A row that `ON CONFLICT` does not insert refers to nothing.

When an older schema lacks required constraint-index definitions, `Connection::open`
adds them and builds their indexes atomically. Existing primary keys that collide
under their declared collation cause an error, with no partial upgrade committed.
A declared index whose storage is missing returns an error.

## Storage and metadata limits

Large text, binary and JSON values can span overflow pages.
Stored rows support at most **32,767 physical non-primary-key slots**, including
preserved `DROP COLUMN` holes and the NULL slots of `VIRTUAL` generated columns.
Trigger transition tables also encode the base table's primary-key columns in
their rows, so all transition columns count toward that same limit. Relation
schema metadata supports up to 65,535 logical columns.

`DEFAULT` and `CHECK` expressions must serialize to at most **65,535 UTF-8 bytes**,
including SQL quotes and escaping. Metadata lengths and counts are checked before
catalog persistence. Metadata types also expose fallible `try_serialize()`
methods. Loading truncated required metadata returns an error.

`encoding::RawColumn::to_value`, `cmp_value`, and `eq_value` return
`Result<Value>`, `Result<Option<Ordering>>`, and `Result<bool>`, respectively.
Callers must propagate malformed ARRAY and VECTOR payload errors when
materializing or comparing borrowed values.

A failed mutating statement can leave an explicit transaction requiring rollback
if it already changed storage. Restore a preceding savepoint or roll back the
transaction before continuing.

## Rust AST

`parser::Expr::BoundColumn { value, collation }` preserves a bound value's
collation during execution. SQL parsing does not emit this variant, and schema
expressions cannot store it.

`parser::CreateIndexStmt.collations` is `Vec<Option<Collation>>`. Use `None` to
inherit a column's collation and `Some(...)` for an explicit override when
constructing an AST.

## License

Apache-2.0
