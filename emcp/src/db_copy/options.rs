use super::*;
pub(super) struct Options {
    pub from: PathBuf,
    pub to: String,
    pub databases: Option<Vec<String>>,
    pub store: bool,
    pub batch: usize,
    pub dry: bool,
    pub verify: bool,
}
impl Options {
    pub fn parse(args: &[String], config: &crate::EffectiveConfig) -> Result<Self> {
        let mut source = None;
        let mut target = config
            .framework
            .storage
            .url
            .as_ref()
            .map(|url| url.as_str().to_owned());
        let mut databases = None;
        let (mut store, mut batch, mut dry, mut verify) = (true, 256, false, false);
        let mut iter = args.iter();
        while let Some(arg) = iter.next() {
            let mut value = || {
                iter.next()
                    .ok_or_else(|| format!("missing value for {arg}"))
            };
            match arg.as_str() {
                "--from" => source = Some(PathBuf::from(value()?)),
                "--to" => target = Some(value()?.clone()),
                "--databases" => databases = Some(value()?.split(',').map(str::to_owned).collect()),
                "--framework-store" => {
                    store = match value()?.as_str() {
                        "copy" => true,
                        "skip" => false,
                        _ => return Err("use --framework-store copy or skip".into()),
                    }
                }
                "--batch" => {
                    batch = value()?
                        .parse::<usize>()
                        .ok()
                        .filter(|n| *n > 0 && *n <= 65535)
                        .ok_or("batch size must be 1 through 65535")?
                }
                "--dry-run" => dry = true,
                "--verify-only" => verify = true,
                "--json" => {}
                "--config" => {
                    value()?;
                }
                _ => return Err("unrecognized db copy argument".into()),
            }
        }
        if dry && verify {
            return Err("choose one of --dry-run and --verify-only".into());
        }
        Ok(Self {
            from: source.ok_or("provide --from")?,
            to: target.ok_or("provide --to or configure storage.url")?,
            databases,
            store,
            batch,
            dry,
            verify,
        })
    }
}

pub(super) struct Input {
    pub name: String,
    pub schema: String,
    pub source: PathBuf,
    pub framework: bool,
}
pub(super) fn inputs(
    opts: &Options,
    app: &App,
    cfg: &crate::EffectiveConfig,
) -> Result<Vec<Input>> {
    if !opts.from.exists() {
        return Err("SQLite source does not exist".into());
    }
    let file = opts.from.is_file();
    let dir = if file {
        opts.from.parent().unwrap_or(Path::new("."))
    } else {
        opts.from.as_path()
    };
    let default_store = cfg
        .storage_path
        .file_name()
        .ok_or("invalid framework storage path")?;
    let store_file = dir.join(default_store);
    let names = opts
        .databases
        .clone()
        .unwrap_or_else(|| app.migrations.keys().cloned().collect());
    let source_is_store = file && (opts.from == store_file || names.is_empty());
    let mut result = Vec::new();
    if opts.store {
        result.push(Input {
            name: "framework".into(),
            schema: "emcp_store".into(),
            source: if source_is_store {
                opts.from.clone()
            } else {
                store_file
            },
            framework: true,
        });
    }
    if file && !source_is_store && names.len() != 1 {
        return Err("select exactly one app database for a SQLite file with --databases".into());
    }
    for name in names {
        if !app.migrations.contains_key(&name) {
            return Err(format!("unregistered database {name}").into());
        }
        if result.iter().any(|db| !db.framework && db.name == name) {
            return Err(format!("duplicate database {name}").into());
        }
        let source = if file && !source_is_store {
            opts.from.clone()
        } else {
            if Path::new(&name).file_name() != Some(name.as_ref()) {
                return Err("use a SQLite file for this logical database name".into());
            }
            find_app_file(dir, &name, &app.migrations[&name])?
        };
        result.push(Input {
            schema: Db::postgres_schema(&name),
            name,
            source,
            framework: false,
        });
    }
    if result.is_empty() {
        return Err("no databases selected".into());
    }
    for db in &result {
        if !db.source.is_file() {
            return Err(format!(
                "missing SQLite file for {}: {}",
                db.name,
                db.source.display()
            )
            .into());
        }
    }
    Ok(result)
}

/// Lifecycle hooks can choose a file name independently of the logical database name.
/// Match a nonstandard file by its recorded migration prefix.
fn find_app_file(dir: &Path, name: &str, steps: &[emcp_db::Migration]) -> Result<PathBuf> {
    use std::io::Read;
    let conventional = dir.join(format!("{name}.sqlite3"));
    if conventional.is_file() {
        return Ok(conventional);
    }
    let mut matches = Vec::new();
    for entry in std::fs::read_dir(dir)? {
        let entry = entry?;
        if !entry.file_type()?.is_file() {
            continue;
        }
        let path = entry.path();
        let mut header = [0u8; 16];
        if std::fs::File::open(&path)?.read_exact(&mut header).is_err()
            || &header != b"SQLite format 3\0"
        {
            continue;
        }
        let temp = tempfile::tempdir()?;
        let db = snapshot(&path, temp.path())?;
        if !catalog::source_tables(&db)?.contains("emcp_migrations") {
            continue;
        }
        let journal = db
            .prepare("SELECT version,name FROM emcp_migrations ORDER BY version")?
            .query_map([], |r| Ok((r.get::<_, i64>(0)?, r.get::<_, String>(1)?)))?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        if !journal.is_empty()
            && journal.len() <= steps.len()
            && journal
                .iter()
                .zip(steps)
                .all(|((v, n), step)| step.identity() == (*v, n.as_str()))
        {
            matches.push(path);
        }
    }
    if matches.len() != 1 {
        return Err(format!("expected one SQLite source for {name}, found {}; specify its file with --from and --databases",matches.len()).into());
    }
    Ok(matches.remove(0))
}
