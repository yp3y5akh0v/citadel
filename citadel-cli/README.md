# citadeldb-cli

Interactive SQL shell for local [Citadel](https://github.com/yp3y5akh0v/citadel) databases.

## Install

[Download a prebuilt archive](https://citadeldb.dev/download/) or install
with Rust 1.98 or later.

```sh
cargo install --locked citadeldb-cli
```

## Open a vault

Create a new vault and enter the passphrase when prompted.

```sh
citadel --create my.db
```

Run SQL inside the shell. Use `citadel my.db` to reopen the file later.

```sql
CREATE TABLE users (id INTEGER PRIMARY KEY, name TEXT NOT NULL);
INSERT INTO users (id, name) VALUES (1, 'Alice'), (2, 'Bob');
SELECT id, name FROM users ORDER BY id;
```

## Shell commands

| Command | Purpose |
| --- | --- |
| `.help` | List commands and arguments |
| `.stats` | Inspect database statistics |
| `.verify` | Check database integrity |
| `.audit` | Inspect the audit log |
| `.backup mydb.bak` | Create a hot backup |
| `.rekey` | Change the passphrase |
| `.sync` | Synchronize with a peer |
| `.upgrade` | Migrate legacy commit slots to the authenticated format |

Back up the vault before `.upgrade`. The migration is one-way.

The shell supports tab completion, syntax highlighting and box, table, CSV,
JSON and line output.

## License

Apache-2.0
