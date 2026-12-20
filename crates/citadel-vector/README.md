# citadeldb-vector

[PRISM](https://github.com/yp3y5akh0v/prism) provides filtered approximate
nearest-neighbor search for [Citadel SQL](https://crates.io/crates/citadeldb-sql)
and the [memory engine](https://crates.io/crates/citadeldb-mem). Persisted
index pages use the database's encrypted page storage.

## SQL distances

Use two `VECTOR(N)` values of equal dimension. Sort ascending to put the
closest matches first.

| Operator | Value |
| --- | --- |
| `<->` | Euclidean distance |
| `<#>` | Negative inner product |
| `<=>` | Cosine distance |

```sql
SELECT '[1,2,3]'::VECTOR(3) <#> '[4,5,6]'::VECTOR(3) AS score;
```

The result is `-32`. A larger inner product gives a smaller score. Cosine
distance returns `NULL` when either vector has zero norm.

## Index maintenance

A search can merge candidates from an index snapshot with rows added since
that snapshot. The tail is stale when its row count exceeds 2,048 or a
quarter of the indexed row count. Gaps in row IDs do not count as rows.

## License

Apache-2.0
