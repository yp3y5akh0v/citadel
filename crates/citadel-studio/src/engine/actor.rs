//! Session-owning actor. `Connection` is `!Send`, so only owned data crosses the channel.

use std::sync::mpsc::{Receiver, Sender};

use citadel_sql::TableSchema;

use super::error::{Kind, StudioError};
use super::session::{Run, Session};
use super::{Answer, ColumnFacts, Command, Mutation, Opened, Reply, TableFacts, VectorFacts, Work};

pub fn run(
    commands: &Receiver<Work>,
    replies: &Sender<Answer>,
    cancel: &super::CancelState,
    wake: impl Fn(),
) {
    let mut session: Option<Session> = None;
    while let Ok(work) = commands.recv() {
        // Activate the token registered before this command entered the channel.
        let token = cancel.lock().expect("cancel state").activate(work.id);
        if let Some(open) = session.as_ref() {
            open.database().set_cancel(Some(token.clone()));
        }
        // Studio owns the vault exclusively. Check the actual commit boundary,
        // including partial scripts, without a timer or SQL parsing on the UI.
        let before = session.as_ref().and_then(Session::watch_point);
        let reply = serve(&mut session, work.command, &token);
        let refresh = before.and_then(|(execution, generation)| {
            let (current, now) = session.as_ref()?.watch_point()?;
            (current == execution && now != generation).then_some(execution)
        });
        cancel.lock().expect("cancel state").finish(work.id);
        if replies
            .send(Answer {
                id: work.id,
                reply,
                refresh,
            })
            .is_err()
        {
            break;
        }
        wake();
    }
    drop(session);
}

fn serve(session: &mut Option<Session>, command: Command, token: &citadel::CancelToken) -> Reply {
    match command {
        Command::Open { path, passphrase } => Reply::Opened(Box::new(replace_session(
            session,
            Session::open(&path, &passphrase),
            token,
        ))),
        Command::CheckIntegrity => Reply::Checked(Box::new(match session.as_ref() {
            Some(session) => session.integrity(),
            None => Err(no_vault("check integrity")),
        })),
        Command::ChangePassphrase { current, next } => {
            Reply::PassphraseChanged(Box::new(mutate_and_refresh(
                session,
                |open| open.change_passphrase(&current, &next),
                "change a passphrase",
            )))
        }
        Command::Create(spec) => Reply::Opened(Box::new(replace_session(
            session,
            Session::create(&spec),
            token,
        ))),
        Command::OpenDemo => {
            Reply::Opened(Box::new(replace_session(session, Session::demo(), token)))
        }
        Command::Close => {
            *session = None;
            Reply::Closed
        }
        Command::Watch { execution, sql } => Reply::Watched {
            execution,
            update: Box::new(match session {
                Some(open) => open.watch(execution, &sql).map(Some),
                None => Err(no_vault("watch a query")),
            }),
        },
        Command::RefreshWatch(execution) => Reply::Watched {
            execution,
            update: Box::new(match session {
                Some(open) => open.refresh_watch(execution),
                None => Ok(None),
            }),
        },
        Command::StopWatch(execution) => {
            if let Some(open) = session {
                open.stop_watch(execution);
            }
            Reply::WatchStopped
        }
        Command::Run(sql) => match session.as_mut() {
            Some(session) => {
                let run = session.run(&sql);
                let refreshed = run
                    .storage_changed
                    .then(|| Box::new(describe_fresh(session)));
                Reply::Ran {
                    run: Box::new(run),
                    refreshed,
                }
            }
            None => Reply::Ran {
                run: Box::new(Run {
                    statements: Vec::new(),
                    failed: Some(no_vault("run a statement")),
                    storage_changed: false,
                }),
                refreshed: None,
            },
        },
        Command::Import(sql) => Reply::Imported(Box::new(mutate_and_refresh(
            session,
            |open| open.run_atomic(&sql),
            "import into",
        ))),
        Command::Explain { sql, analyze } => match session.as_mut() {
            Some(session) => {
                let before = session.database().manager().commit_generation();
                let plan = session.explain(&sql, analyze);
                let changed = session.database().manager().commit_generation() != before;
                let refreshed = changed.then(|| Box::new(describe_fresh(session)));
                Reply::Explained {
                    plan: Box::new(plan),
                    refreshed,
                }
            }
            None => Reply::Explained {
                plan: Box::new(Err(no_vault("explain a statement"))),
                refreshed: None,
            },
        },
        Command::Browse { table, limit } => {
            let rows = match session.as_ref() {
                Some(session) => session.query(&browse_sql(&table, limit)),
                None => Err(no_vault("browse a table")),
            };
            Reply::Browsed {
                table,
                rows: Box::new(rows),
            }
        }
        Command::SampleVector {
            total,
            table,
            column,
            axes,
        } => {
            let sample = match session.as_ref() {
                Some(session) => sample_vector(session, &table, &column, total, axes),
                None => Err(no_vault("sample a vector column")),
            };
            Reply::VectorSampled {
                table,
                column,
                sample: Box::new(sample),
            }
        }
        Command::MemoryLinks(request) => {
            let links = match session.as_mut() {
                Some(session) => super::memory::links(session, &request),
                None => Err(no_vault("read memory links")),
            };
            Reply::MemoryLinks {
                request,
                links: Box::new(links),
            }
        }
        Command::Atoms { region, after } => {
            let page = match session.as_mut() {
                Some(session) => super::memory::atoms(session, &region, after),
                None => Err(no_vault("read a region")),
            };
            Reply::Atoms {
                region,
                page: Box::new(page),
            }
        }
        Command::Verify { region, ids } => {
            let verdicts = match session.as_mut() {
                Some(session) => super::memory::verify(session, &region, &ids),
                None => Err(no_vault("check visible memories")),
            };
            Reply::Verified {
                region,
                asked: ids,
                verdicts: Box::new(verdicts),
            }
        }
        Command::Forget { region, ids } => {
            let mutation = mutate_and_refresh(
                session,
                |open| super::memory::forget(open, &region, &ids),
                "forget an atom",
            );
            Reply::Forgotten {
                region,
                asked: ids,
                mutation: Box::new(mutation),
            }
        }
    }
}

/// Open a replacement before dropping the current session, preserving it on failure.
fn replace_session(
    slot: &mut Option<Session>,
    candidate: Result<Session, StudioError>,
    token: &citadel::CancelToken,
) -> Result<Opened, StudioError> {
    let mut candidate = candidate?;
    candidate.database().set_cancel(Some(token.clone()));
    let opened = describe_opened(&mut candidate)?;
    *slot = Some(candidate);
    Ok(opened)
}

fn no_vault(what: &str) -> StudioError {
    StudioError::new(
        Kind::Usage,
        format!("no vault is open, so nothing can {what}"),
    )
}

fn mutate_and_refresh<T>(
    session: &mut Option<Session>,
    mutate: impl FnOnce(&mut Session) -> Result<T, StudioError>,
    what: &str,
) -> Mutation<T> {
    let Some(open) = session.as_mut() else {
        return Mutation {
            outcome: Err(no_vault(what)),
            refreshed: Err(no_vault("refresh")),
        };
    };
    let outcome = mutate(open);
    let refreshed = describe_fresh(open);
    Mutation { outcome, refreshed }
}

/// Reconciliation must not inherit the token that interrupted the mutation it describes.
fn describe_fresh(session: &mut Session) -> Result<Opened, StudioError> {
    session.database().set_cancel(None);
    describe_opened(session)
}

/// Compose a bounded table query with a safely quoted identifier.
pub(crate) fn browse_sql(table: &str, limit: usize) -> String {
    format!("SELECT * FROM {} LIMIT {limit}", super::ident(table))
}

fn describe_opened(session: &mut Session) -> Result<Opened, StudioError> {
    // Only when the vault already has one. Listing regions opens the memory engine, which
    // writes its bootstrap schema, so asking a plain SQL vault what regions it has would
    // give it the tables to answer with.
    let regions = if session.has_memory() {
        super::memory::regions(session)?
    } else {
        Vec::new()
    };
    let tables = describe(session)?;
    let opened = Opened {
        label: session.label(),
        facts: session.facts()?,
        path: session.path().to_owned(),
        is_demo: session.is_demo(),
        vectors: vector_descriptors(&tables),
        tables,
        regions,
    };
    Ok(opened)
}

/// Maximum rows sampled for the two-dimension vector view.
const VECTOR_SAMPLE: usize = 20_000;
/// Bound temporary full-vector materialization before retaining only two dimensions.
const VECTOR_SAMPLE_BYTES: usize = 8 * 1024 * 1024;

/// Describe generic vector columns without reading their values while the vault opens.
fn vector_descriptors(tables: &[TableFacts]) -> Vec<VectorFacts> {
    tables
        .iter()
        // Internal vectors already have an attested memory-region view.
        .filter(|table| !table.engine_owned)
        .flat_map(|table| {
            table.columns.iter().filter_map(|column| {
                let dim = column.vector_dim.filter(|dim| *dim >= 2)?;
                Some(VectorFacts {
                    table: table.name.clone(),
                    column: column.name.clone(),
                    dim: u32::from(dim),
                    total: table.rows,
                    axes: [0, 1],
                    key_column: None,
                    points: Default::default(),
                })
            })
        })
        .collect()
}

fn sample_vector(
    session: &Session,
    table: &str,
    column: &str,
    rows: u64,
    axes: [u16; 2],
) -> Result<VectorFacts, StudioError> {
    let schema = session.table_schema(table).ok_or_else(|| {
        StudioError::new(
            Kind::Missing,
            format!("table '{table}' disappeared before its vector sample was read"),
        )
    })?;
    let column = columns(&schema)
        .into_iter()
        .find(|candidate| candidate.name == column)
        .ok_or_else(|| {
            StudioError::new(
                Kind::Missing,
                format!("column '{table}.{column}' disappeared before its vector sample was read"),
            )
        })?;
    let key = match schema.primary_key_columns.as_slice() {
        [position] => schema
            .columns
            .iter()
            .find(|c| c.position == *position && c.data_type == citadel_sql::DataType::Integer)
            .map(|c| c.name.as_str()),
        _ => None,
    };
    sample_vectors(session, table, &column, rows, axes, key)
}

/// Sample two chosen components and optional row keys in the same read.
fn sample_vectors(
    session: &Session,
    table: &str,
    column: &ColumnFacts,
    rows: u64,
    axes: [u16; 2],
    key: Option<&str>,
) -> Result<VectorFacts, StudioError> {
    let Some(dim) = column.vector_dim else {
        return Err(StudioError::new(
            Kind::Usage,
            format!("{table}.{} is not a vector column", column.name),
        ));
    };
    if axes[0] == axes[1] || axes.iter().any(|&i| i >= dim) {
        return Err(StudioError::new(
            Kind::Usage,
            format!("Choose two distinct components of {table}.{}", column.name),
        ));
    }
    let sample_rows = vector_sample_rows(dim);
    let field = super::ident(&column.name);
    let pk = key.map_or_else(String::new, |name| format!(", {}", super::ident(name)));
    let sql = format!(
        "SELECT {field}{pk} FROM {} WHERE {field} IS NOT NULL LIMIT {sample_rows}",
        super::ident(table)
    );
    let raw = session.sample_vector_xy(&sql, axes, key.is_some())?;
    for (offset, point) in raw.iter().enumerate() {
        let [x, y] = point.xy;
        if !x.is_finite() || !y.is_finite() {
            return Err(StudioError::new(
                Kind::Data,
                format!(
                    "{table}.{} contains a non-finite display coordinate in sampled row {}",
                    column.name,
                    offset + 1
                ),
            ));
        }
    }
    Ok(VectorFacts {
        table: table.to_owned(),
        column: column.name.clone(),
        dim: u32::from(dim),
        total: rows,
        axes,
        key_column: key.map(str::to_owned),
        points: raw.into(),
    })
}

fn vector_sample_rows(dim: u16) -> usize {
    let row_bytes = usize::from(dim) * std::mem::size_of::<f32>();
    VECTOR_SAMPLE.min(VECTOR_SAMPLE_BYTES / row_bytes).max(1)
}

fn describe(session: &Session) -> Result<Vec<TableFacts>, StudioError> {
    session
        .tables()
        .into_iter()
        .map(|name| {
            let schema = session.table_schema(&name).ok_or_else(|| {
                StudioError::new(
                    Kind::Missing,
                    format!("table '{name}' disappeared while its schema was being read"),
                )
            })?;
            Ok(TableFacts {
                rows: count(session, &name)?,
                columns: columns(&schema),
                engine_owned: citadel_mem::owns_table(&name),
                name,
            })
        })
        .collect()
}

fn count(session: &Session, table: &str) -> Result<u64, StudioError> {
    let sql = format!("SELECT COUNT(*) FROM \"{}\"", table.replace('"', "\"\""));
    let result = session.query(&sql)?;
    match result.rows.first().and_then(|row| row.first()) {
        Some(citadel_sql::Value::Integer(n)) if *n >= 0 => Ok(*n as u64),
        other => Err(StudioError::new(
            Kind::Data,
            format!("COUNT for table '{table}' returned {other:?}"),
        )),
    }
}

fn columns(schema: &TableSchema) -> Vec<ColumnFacts> {
    schema
        .columns
        .iter()
        .map(|column| ColumnFacts {
            name: column.name.clone(),
            data_type: column.data_type.to_string(),
            nullable: column.nullable,
            primary_key: schema.primary_key_columns.contains(&column.position),
            default_sql: column.default_sql.clone(),
            check_sql: column.check_sql.clone(),
            generated_sql: column.generated_sql.clone(),
            vector_dim: match column.data_type {
                citadel_sql::DataType::Vector { dim } => Some(dim),
                _ => None,
            },
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn scratch_spec(path: std::path::PathBuf) -> super::super::CreateSpec {
        super::super::CreateSpec {
            path,
            passphrase: "a-long-enough-passphrase".into(),
            kdf: citadel::KdfAlgorithm::Argon2id,
            profile: citadel::Argon2Profile::Iot,
        }
    }

    #[test]
    fn a_browse_quotes_the_table_name() {
        assert_eq!(
            browse_sql("documents", 200),
            "SELECT * FROM \"documents\" LIMIT 200"
        );
        assert_eq!(
            browse_sql("say \"hi\"", 10),
            "SELECT * FROM \"say \"\"hi\"\"\" LIMIT 10"
        );
    }

    #[test]
    fn failed_open_and_create_leave_the_existing_session_installed() {
        let dir = tempfile::tempdir().unwrap();
        let first = scratch_spec(dir.path().join("first.cdl"));
        let second = scratch_spec(dir.path().join("second.cdl"));
        let current = Session::create(&first).unwrap();
        current
            .run_atomic("CREATE TABLE keep (id INTEGER PRIMARY KEY);")
            .unwrap();
        drop(Session::create(&second).unwrap());
        let mut slot = Some(current);
        let token = citadel::CancelToken::new();

        let Reply::Opened(opened) = serve(
            &mut slot,
            Command::Open {
                path: second.path.clone(),
                passphrase: "definitely-wrong".into(),
            },
            &token,
        ) else {
            panic!("Open should answer with Opened");
        };
        assert!(opened.is_err());
        assert_eq!(slot.as_ref().unwrap().path(), first.path);
        assert!(slot
            .as_ref()
            .unwrap()
            .tables()
            .iter()
            .any(|name| name == "keep"));

        let Reply::Opened(created) = serve(&mut slot, Command::Create(Box::new(second)), &token)
        else {
            panic!("Create should answer with Opened");
        };
        assert!(created.is_err());
        assert_eq!(slot.as_ref().unwrap().path(), first.path);
        assert!(slot
            .as_ref()
            .unwrap()
            .tables()
            .iter()
            .any(|name| name == "keep"));
    }

    #[test]
    fn cancellation_while_counting_is_reported_instead_of_becoming_zero_rows() {
        let session = super::super::session::DemoVault::new();
        let token = citadel::CancelToken::new();
        token.cancel();
        session.database().set_cancel(Some(token));

        let error = describe(&session).expect_err("a cancelled count must abort the description");
        assert_eq!(error.kind, Kind::Cancelled);
    }

    #[test]
    fn vector_sample_errors_are_not_silently_treated_as_no_points() {
        let session = super::super::session::DemoVault::new();
        let token = citadel::CancelToken::new();
        token.cancel();
        session.database().set_cancel(Some(token));
        let column = ColumnFacts {
            name: "embedding".to_owned(),
            data_type: "VECTOR(8)".to_owned(),
            nullable: false,
            primary_key: false,
            default_sql: None,
            check_sql: None,
            generated_sql: None,
            vector_dim: Some(8),
        };

        let error = sample_vectors(&session, "documents", &column, 1_500, [0, 1], None)
            .expect_err("a cancelled on-demand sample must stop");
        assert_eq!(error.kind, Kind::Cancelled);
    }

    #[test]
    fn a_sample_keeps_exact_components_and_their_keys_even_across_nulls() {
        let session = super::super::session::DemoVault::new();
        let write=session.run(r#"CREATE TABLE "logs" ("number" INTEGER PRIMARY KEY, xyz VECTOR(3));
            INSERT INTO logs VALUES (77, NULL),(105, '[4,8,-1]'::VECTOR(3)), (42, '[3,8,-1]'::VECTOR(3));"#);
        assert!(write.failed.is_none(), "{:?}", write.failed);
        let sample = sample_vector(&session, "logs", "xyz", 3, [2, 0]).unwrap();
        assert_eq!(sample.points.len(), 2);
        assert_eq!(sample.key_column.as_deref(), Some("number"));
        assert!(sample
            .points
            .iter()
            .any(|r| r.key == Some(105) && r.xy == [-1., 4.]));
        assert!(sample
            .points
            .iter()
            .any(|r| r.key == Some(42) && r.xy == [-1., 3.]));
        assert!(sample_vector(&session, "logs", "xyz", 3, [2, 2]).is_err());
        assert!(sample_vector(&session, "logs", "xyz", 3, [0, 3]).is_err());
        let mut column = crate::model::VectorColumn::unloaded("logs", "xyz", 3, 3);
        column.install_sample(&sample);
        let i = column.raw.iter().position(|r| r.key == Some(105)).unwrap();
        let sql = column.neighbours(i).unwrap();
        let result = session.query(&sql).unwrap();
        assert_eq!(result.rows.len(), 1);
        assert_eq!(result.rows[0][0], citadel_sql::Value::Integer(42));
    }

    #[test]
    fn a_bad_vector_sample_does_not_prevent_the_vault_from_opening() {
        let mut session = super::super::session::DemoVault::new();
        let write = session.run(
            "CREATE TABLE bad_vectors (id INTEGER PRIMARY KEY, v VECTOR(2));
             INSERT INTO bad_vectors VALUES (1, '[NaN, 1]'::VECTOR(2));",
        );
        assert!(
            write.failed.is_none(),
            "fixture setup failed: {:?}",
            write.failed
        );

        let opened =
            describe_opened(&mut session).expect("catalog discovery does not read vectors");
        let descriptor = opened
            .vectors
            .iter()
            .find(|vector| vector.table == "bad_vectors" && vector.column == "v")
            .expect("the invalid vector column is still discoverable");
        assert!(
            descriptor.points.is_empty(),
            "open returns metadata, not a sample"
        );

        let error = sample_vector(&session, "bad_vectors", "v", descriptor.total, [0, 1])
            .expect_err("opening the vector document reports its own sample failure");
        assert_eq!(error.kind, Kind::Data);
    }

    #[test]
    fn high_dimensional_samples_have_a_fixed_materialization_bound() {
        assert_eq!(vector_sample_rows(2), VECTOR_SAMPLE);
        let rows = vector_sample_rows(u16::MAX);
        assert!(rows > 0);
        assert!(rows * usize::from(u16::MAX) * std::mem::size_of::<f32>() <= VECTOR_SAMPLE_BYTES);
    }

    #[test]
    fn vector_sample_refuses_non_finite_gpu_coordinates() {
        let session = super::super::session::DemoVault::new();
        let write = session.run(
            "CREATE TABLE bad_vectors (id INTEGER PRIMARY KEY, v VECTOR(2));
             INSERT INTO bad_vectors VALUES (1, '[NaN, 1]'::VECTOR(2));",
        );
        assert!(
            write.failed.is_none(),
            "fixture setup failed: {:?}",
            write.failed
        );
        let column = ColumnFacts {
            name: "v".to_owned(),
            data_type: "VECTOR(2)".to_owned(),
            nullable: true,
            primary_key: false,
            default_sql: None,
            check_sql: None,
            generated_sql: None,
            vector_dim: Some(2),
        };

        let error = sample_vectors(&session, "bad_vectors", &column, 1, [0, 1], None)
            .expect_err("NaN must not reach the visibility index or WGSL");
        assert_eq!(error.kind, Kind::Data);
        assert!(error.detail.contains("non-finite display coordinate"));
    }
}
