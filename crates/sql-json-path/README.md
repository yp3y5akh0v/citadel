# citadeldb-sql-json-path

SQL/JSON path parsing and evaluation for [Citadel SQL](https://crates.io/crates/citadeldb-sql).
The JSON functions and JSONB operators use paths such as `$.items[*].price`.

## Conversion methods

| Type | Methods |
| --- | --- |
| Numeric | `.bigint()`, `.decimal()`, `.integer()`, `.number()` |
| Text and boolean | `.string()`, `.boolean()` |
| Date and time | `.date()`, `.time()`, `.time_tz()`, `.timestamp()`, `.timestamp_tz()` |

For stable `_tz` evaluation, set the session context with
`JsonPath::with_session_tz` and `JsonPath::with_session_date`.

## License

Apache-2.0. Derived from [sql-json-path](https://github.com/risingwavelabs/sql-json-path)
v0.1.1 by RisingWave Labs. See `NOTICE` for attribution.
