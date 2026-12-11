//! Offline conversion of a quiescent SQLite snapshot to the schemas produced by the app.
mod catalog;
mod checksum;
mod options;
mod transfer;
use super::App;
use crate::store::Schemas;
use emcp_db::{
    Db, DbError, Executor, Value,
    pg::{Lease, PgPool},
};
use options::{Input, Options};
use rusqlite::Connection;
use serde::Serialize;
use std::{
    collections::BTreeSet,
    error::Error,
    path::{Path, PathBuf},
    process::ExitCode,
    time::Duration,
};

type Result<T> = std::result::Result<T, Box<dyn Error + Send + Sync>>;
pub type Transform = fn(&mut std::collections::BTreeMap<String, Value>) -> emcp_db::DbResult<()>;

#[derive(Default, Serialize)]
struct Report {
    mode: &'static str,
    tables: Vec<TableReport>,
    inventory: Vec<serde_json::Value>,
    warnings: Vec<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    error: Option<String>,
}
#[derive(Serialize)]
struct TableReport {
    database: String,
    table: String,
    source_rows: usize,
    target_rows: usize,
    source_checksum: String,
    target_checksum: String,
    matched: bool,
    peak_fetch_rows: usize,
}

fn pool(url: &str, schema: &str) -> Result<PgPool> {
    Ok(PgPool::from_url(url, schema, 2, Duration::from_secs(10)).map_err(DbError::from)?)
}
fn snapshot(path: &Path, dir: &Path) -> Result<Connection> {
    // Copy the main file and its committed WAL into private scratch space. SQLite can
    // then recover the copy and create its own shared-memory file without touching the input.
    let scratch = dir.join("snapshot.db");
    let sidecar = |path: &Path, suffix: &str| {
        let mut p = path.as_os_str().to_owned();
        p.push(suffix);
        PathBuf::from(p)
    };
    if sidecar(path, "-journal").exists() {
        return Err("rollback journal present; supply a completed SQLite backup".into());
    }
    std::fs::copy(path, &scratch)?;
    if sidecar(path, "-wal").is_file() {
        std::fs::copy(sidecar(path, "-wal"), sidecar(&scratch, "-wal"))?;
    }
    let db = Connection::open_with_flags(scratch, rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY)?;
    db.execute_batch("PRAGMA query_only=ON; BEGIN")?;
    Ok(db)
}

fn prepare(app: &App, opts: &Options, input: &Input, source: &Connection) -> Result<()> {
    if input.framework {
        let schemas = Schemas::compile(&app.doc_types, &app.link_types)?;
        crate::store::open_postgres(2, Duration::from_secs(10), &schemas, &opts.to)?;
    } else {
        let steps = &app.migrations[&input.name];
        let mut stmt=source.prepare("SELECT version,name FROM emcp_migrations ORDER BY version")
            .map_err(|_|"missing source migration journal; open a working copy with the portable app first")?;
        let journal = stmt
            .query_map([], |r| Ok((r.get::<_, i64>(0)?, r.get::<_, String>(1)?)))?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        if journal.len() > steps.len()
            || journal
                .iter()
                .zip(steps)
                .any(|((v, n), step)| step.identity() != (*v, n.as_str()))
        {
            return Err("source migration journal differs from registered migrations".into());
        }
        let target = Db::open_postgres(&opts.to, &input.name, 2, Duration::from_secs(10))?;
        target.migrate(&steps[..journal.len()])?;
        target.close();
    }
    Ok(())
}

fn copy_one(
    app: &App,
    cfg: &crate::EffectiveConfig,
    opts: &Options,
    input: &Input,
    report: &mut Report,
) -> Result<()> {
    let temp = tempfile::tempdir()?;
    let src = snapshot(&input.source, temp.path())?;
    let names = catalog::source_tables(&src)?;
    if input.framework && !names.contains("emcp_meta") {
        return Err("expected a framework store with emcp_meta".into());
    }
    if input.framework {
        use rusqlite::OptionalExtension;
        let legacy: i64 = src.query_row("PRAGMA user_version", [], |r| r.get(0))?;
        let layout: Option<String> = src
            .query_row(
                "SELECT value FROM emcp_meta WHERE key='layout_version'",
                [],
                |r| r.get(0),
            )
            .optional()?;
        if legacy.max(layout.as_deref().unwrap_or("0").parse::<i64>()?)
            > crate::store::LAYOUT_VERSION
        {
            return Err("source framework layout is newer than this binary".into());
        }
    }
    if opts.dry {
        for name in &names {
            let sql = format!("SELECT count(*) FROM {}", catalog::quote(name));
            report.inventory.push(serde_json::json!({"database":input.name,"table":name,"rows":src.query_row(&sql,[],|r|r.get::<_,i64>(0))?}));
        }
        return Ok(());
    }
    if !opts.verify {
        prepare(app, opts, input, &src)?;
    }
    let pool = pool(&opts.to, &input.schema)?;
    let mut pg = pool.checkout().map_err(DbError::from)?;
    pg.begin(false).map_err(DbError::from)?;
    if opts.verify {
        pg.batch("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY".into())
            .map_err(DbError::from)?;
    }
    let tables = catalog::tables(&pg, &input.schema)?;
    if tables.is_empty() {
        return Err("expected target schema is absent or empty".into());
    }
    let targets: BTreeSet<_> = tables.iter().map(|t| t.name.clone()).collect();
    for extra in names.difference(&targets) {
        return Err(format!("source table {extra} is missing from the target schema").into());
    }
    // Only freshly prepared schemas reach this branch. Migrations may initialize seed rows,
    // which the source snapshot replaces, including the framework migration journal.
    let mut restore = Vec::new();
    if !opts.verify {
        restore = catalog::defer_foreign_keys(&mut pg, &input.schema)?;
        for t in tables.iter().rev() {
            pg.execute(&format!("DELETE FROM {}", catalog::quote(&t.name)), &[])?;
        }
    }
    let base = input.source.parent().unwrap_or(Path::new("."));
    let spill = if cfg.framework.tasks.spill.dir.is_some() {
        cfg.spill_dir.clone()
    } else {
        base.join("spill")
    };
    let mut transfer = transfer::Transfer {
        pg: &mut pg,
        db: &src,
        input,
        opts,
        source_tables: &names,
        spill: &spill,
        app,
    };
    for t in &tables {
        let table = transfer
            .table(t)
            .map_err(|e| format!("{}.{}: {e}", input.name, t.name))?;
        let matches = table.matched;
        report.tables.push(table);
        if !matches {
            return Err(format!("verification failed for {}.{}", input.name, t.name).into());
        }
        if !opts.verify {
            for c in &t.columns {
                if let Some(seq) = &c.sequence {
                    let column = catalog::quote(&c.name);
                    let mut high_water = 0i64;
                    if src.table_exists(None, "sqlite_sequence")? {
                        use rusqlite::OptionalExtension;
                        high_water = src
                            .query_row(
                                "SELECT seq FROM sqlite_sequence WHERE name=?",
                                [&t.name],
                                |row| row.get::<_, i64>(0),
                            )
                            .optional()?
                            .unwrap_or(0);
                    }
                    let sql = format!(
                        "SELECT setval($1::regclass, n, true) FROM
                        (SELECT GREATEST(MAX({column})::bigint,$2) AS n FROM {}) high WHERE n>0",
                        catalog::quote(&t.name)
                    );
                    transfer
                        .pg
                        .query(&sql, &[seq.clone().into(), high_water.into()])?;
                }
            }
        }
    }
    if !opts.verify {
        pg.batch("SET CONSTRAINTS ALL IMMEDIATE".into())
            .map_err(DbError::from)?;
        for sql in restore {
            pg.batch(sql).map_err(DbError::from)?;
        }
    }
    pg.commit().map_err(DbError::from)?;
    Ok(())
}

fn execute(
    app: &App,
    cfg: &crate::EffectiveConfig,
    opts: &Options,
    report: &mut Report,
) -> Result<()> {
    let sources = options::inputs(opts, app, cfg)?;
    let pool = pool(&opts.to, "pg_catalog")?;
    let mut guard = pool.checkout().map_err(DbError::from)?;
    guard.begin(false).map_err(DbError::from)?;
    if !guard.query("SELECT pg_try_advisory_xact_lock(325558009)", &[])?[0].get::<bool>(0)? {
        return Err("another db copy is using this database".into());
    }
    let collation = guard.query(
        "SELECT datcollate::text FROM pg_database WHERE datname=current_database()",
        &[],
    )?[0]
        .get::<String>(0)?;
    if collation != "C" {
        report.warnings.push(format!(
            "target collation is {collation}; check application ORDER BY parity with SQLite"
        ));
    }
    // Check every selected destination before preparing the first one.
    if !opts.verify {
        for source in &sources {
            let nonempty=guard.query("SELECT EXISTS(SELECT 1 FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace WHERE n.nspname=$1)",&[source.schema.clone().into()])?[0].get::<bool>(0)?;
            if nonempty {
                return Err(format!(
                    "target schema {} is non-empty; use --verify-only to compare it",
                    source.schema
                )
                .into());
            }
        }
    }
    for source in &sources {
        copy_one(app, cfg, opts, source, report).map_err(|e| format!("{}: {e}", source.name))?;
    }
    guard.commit().map_err(DbError::from)?;
    Ok(())
}

pub(crate) fn run(app: &App, args: &[String], source: &crate::ConfigSource) -> ExitCode {
    let mut report = Report::default();
    let json = args.iter().any(|a| a == "--json");
    let result = (|| -> Result<()> {
        let cfg = crate::runtime::resolve_config(app, source)
            .map_err(|_| "invalid application configuration")?;
        let opts = Options::parse(args, &cfg)?;
        report.mode = if opts.dry {
            "dry-run"
        } else if opts.verify {
            "verify-only"
        } else {
            "copy"
        };
        execute(app, &cfg, &opts, &mut report)
    })();
    if let Err(e) = result {
        report.error = Some(e.to_string());
        if report.mode == "copy" {
            report.warnings.push("After a partial copy, discard the dedicated target and retry from the same snapshot.".into());
        }
    }
    if json {
        println!(
            "{}",
            serde_json::to_string(&report).expect("serializable copy report")
        );
    } else {
        for warning in &report.warnings {
            eprintln!("Warning: {warning}");
        }
        for item in &report.inventory {
            println!("{item}");
        }
        for t in &report.tables {
            println!(
                "{}.{}: {} source rows, {} target rows, checksum {}",
                t.database,
                t.table,
                t.source_rows,
                t.target_rows,
                if t.matched { "matched" } else { "mismatch" }
            );
        }
        if let Some(e) = &report.error {
            eprintln!("{e}");
        }
    }
    if report.error.is_some() {
        ExitCode::FAILURE
    } else {
        ExitCode::SUCCESS
    }
}
