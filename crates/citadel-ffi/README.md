# citadeldb-ffi

C bindings for the SQL and key-value APIs in [Citadel](https://github.com/yp3y5akh0v/citadel).
[Download the C/C++ archive](https://citadeldb.dev/download/#archives) for
your platform or build the static and dynamic libraries from the repository
root. The FFI crate is unpublished on crates.io.

```sh
cargo build --locked --release -p citadeldb-ffi
```

Include `citadel.h` from the archive or `crates/citadel-ffi/citadel.h` from
the source build. Link against `citadel_ffi` from the same build. The
[C example](https://github.com/yp3y5akh0v/citadel#c--c) creates a vault,
runs a query and releases each handle.

## Errors and recovery

Check each error code. `citadel_last_error_message()` provides details.
`citadel_write_commit()` consumes the transaction handle on success and
failure. Do not reuse or abort it after a commit attempt.

If the final sync fails, the transaction may already be durable. Further
writes return `CITADEL_ERROR_T_REOPEN_REQUIRED` (`-22`). End retained
transactions, close SQL connections and close the database. Reopen it and
inspect the recovered state before retrying.

## License

Apache-2.0
