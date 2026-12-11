use emcp_db::{Db, Row};
use emcp_ids::portable::*;
use std::collections::HashSet;
use std::sync::{Arc, Barrier};

fn open(path: &std::path::Path) -> Db {
    Db::open_sqlite(path, std::time::Duration::from_secs(30)).unwrap()
}

fn setup(path: &std::path::Path) {
    let db = open(path);
    db.execute(
        "CREATE TABLE things(id TEXT PRIMARY KEY, name TEXT NOT NULL)",
        &[],
    )
    .unwrap();
    db.transaction_with(|tx| SequenceTable::default().ensure(tx))
        .unwrap();
}

fn th() -> Entity<'static> {
    Entity {
        sequence: "thing",
        format: IdFormat::new("TH-").width(3),
        collection: "things",
        lookup_sql: "SELECT name FROM things WHERE id = ?",
        ids_sql: "SELECT id FROM things",
    }
}

/// Resolve + insert in one immediate transaction.
fn create(c: &Db, req: &IdRequest, name: &str, guard: &Collision) -> IdResult<String> {
    c.transaction_with(|tx| {
        let id = resolve_id(tx, &SequenceTable::default(), &th(), req, "", guard)?;
        tx.upsert(
            "things",
            &["id", "name"],
            &[id.clone().into(), name.into()],
            &["id"],
            &["name"],
        )?;
        Ok(id)
    })
}

#[test]
fn formats_and_parses() {
    let th = IdFormat::new("TH-").width(3);
    assert_eq!(th.format(7), "TH-007");
    assert_eq!(th.format(1234), "TH-1234");
    let q = IdFormat::new("Q");
    assert_eq!(q.format(7), "Q7");
    let run = IdFormat::new("run-").width(6);
    assert_eq!(run.format_with(42, "-bench-arm"), "run-000042-bench-arm");
    assert_eq!(run.parse("run-000042-bench-arm"), Some(42));
    assert_eq!(th.parse("TH-007"), Some(7));
    assert_eq!(q.parse("Q12"), Some(12));
    assert_eq!(th.parse("Q12"), None);
    assert_eq!(th.parse("TH-"), None);
    assert_eq!(th.parse("TH-x1"), None);
}

#[test]
fn auto_allocates_sequentially_and_respects_existing_rows() {
    let d = tempfile::tempdir().unwrap();
    let p = d.path().join("a.db");
    setup(&p);
    let c = open(&p);
    c.execute("INSERT INTO things VALUES ('TH-010', 'imported')", &[])
        .unwrap(); // pre-existing, sequence unaware
    assert_eq!(
        create(&c, &IdRequest::Auto, "a", &Collision::Reject).unwrap(),
        "TH-011"
    );
    assert_eq!(
        create(&c, &IdRequest::Auto, "b", &Collision::Reject).unwrap(),
        "TH-012"
    );
}

#[test]
fn explicit_ids_are_folded_into_the_sequence() {
    let d = tempfile::tempdir().unwrap();
    let p = d.path().join("a.db");
    setup(&p);
    let c = open(&p);
    assert_eq!(
        create(
            &c,
            &IdRequest::Explicit("TH-050".into()),
            "x",
            &Collision::Reject
        )
        .unwrap(),
        "TH-050"
    );
    assert_eq!(
        create(&c, &IdRequest::Auto, "y", &Collision::Reject).unwrap(),
        "TH-051"
    );
}

#[test]
fn collision_matrix() {
    let d = tempfile::tempdir().unwrap();
    let p = d.path().join("a.db");
    setup(&p);
    let c = open(&p);
    create(
        &c,
        &IdRequest::Explicit("TH-001".into()),
        "alpha",
        &Collision::Reject,
    )
    .unwrap();
    let id = || IdRequest::Explicit("TH-001".into());
    // Reject -> typed conflict
    match create(&c, &id(), "alpha", &Collision::Reject) {
        Err(IdError::Conflict { collection, id, .. }) => {
            assert_eq!((collection.as_str(), id.as_str()), ("things", "TH-001"))
        }
        o => panic!("{o:?}"),
    }
    // SameIdentity: same name ok (idempotent), different name conflicts
    // The closure compares the existing row with the incoming request, as an app's would.
    let same_as = |incoming: &'static str| {
        move |r: &Row| {
            r.get::<String>(0)
                .map(|n| n.eq_ignore_ascii_case(incoming))
                .unwrap_or(false)
        }
    };
    let (s_alpha, s_beta) = (same_as("ALPHA"), same_as("beta"));
    create(&c, &id(), "alpha", &Collision::SameIdentity(&s_alpha)).unwrap();
    assert!(matches!(
        create(&c, &id(), "beta", &Collision::SameIdentity(&s_beta)),
        Err(IdError::Conflict { .. })
    ));
    // Overwrite replaces
    create(&c, &id(), "beta", &Collision::Overwrite).unwrap();
    let n: String = c
        .query_one("SELECT name FROM things WHERE id='TH-001'", &[])
        .unwrap()
        .get(0)
        .unwrap();
    assert_eq!(n, "beta");
}

#[test]
fn existing_id_sequences_table_needs_no_migration() {
    let d = tempfile::tempdir().unwrap();
    let p = d.path().join("a.db");
    let c = open(&p);
    // A pre-existing application schema.
    c.execute(
        "CREATE TABLE things(id TEXT PRIMARY KEY, name TEXT NOT NULL)",
        &[],
    )
    .unwrap();
    c.execute(
        "CREATE TABLE id_sequences (name TEXT PRIMARY KEY, next_val INTEGER NOT NULL)",
        &[],
    )
    .unwrap();
    c.execute("INSERT INTO id_sequences VALUES ('thing', 40)", &[])
        .unwrap();
    assert_eq!(
        create(&c, &IdRequest::Auto, "a", &Collision::Reject).unwrap(),
        "TH-040"
    );
    let next: i64 = c
        .query_one("SELECT next_val FROM id_sequences WHERE name='thing'", &[])
        .unwrap()
        .get(0)
        .unwrap();
    assert_eq!(next, 41);
}

#[test]
fn reseed_takes_max_of_a_caller_expression() {
    let d = tempfile::tempdir().unwrap();
    let p = d.path().join("a.db");
    let c = open(&p);
    c.execute(
        "CREATE TABLE things(id TEXT PRIMARY KEY, name TEXT NOT NULL)",
        &[],
    )
    .unwrap();
    c.execute(
        "INSERT INTO things VALUES ('TH-007','a'),('TH-120','b')",
        &[],
    )
    .unwrap();
    c.transaction(|tx| {
        let seq = SequenceTable::default();
        seq.ensure(&tx).unwrap();
        seq.reseed(
            &tx,
            "thing",
            "SELECT MAX(CAST(substr(id, 4) AS INTEGER)) FROM things",
        )
        .unwrap();
        assert_eq!(seq.allocate(&tx, "thing", 0).unwrap(), 121);
        // empty table: MAX is NULL, no change
        seq.reseed(&tx, "other", "SELECT MAX(0) WHERE FALSE")
            .unwrap();
        assert_eq!(seq.allocate(&tx, "other", 0).unwrap(), 1);
        Ok(())
    })
    .unwrap();
}

#[test]
fn run_ids_use_a_caller_suffix() {
    let d = tempfile::tempdir().unwrap();
    let p = d.path().join("a.db");
    let c = open(&p);
    c.execute("CREATE TABLE runs(id TEXT PRIMARY KEY)", &[])
        .unwrap();
    c.execute("INSERT INTO runs VALUES ('run-000009-b-arm')", &[])
        .unwrap();
    c.transaction(|tx| {
        let seq = SequenceTable::default();
        seq.ensure(&tx).unwrap();
        let e = Entity {
            sequence: "run",
            format: IdFormat::new("run-").width(6),
            collection: "runs",
            lookup_sql: "SELECT 1 FROM runs WHERE id = ?",
            ids_sql: "SELECT id FROM runs",
        };
        let id = resolve_id(
            &tx,
            &seq,
            &e,
            &IdRequest::Auto,
            "-bench-arm2",
            &Collision::Reject,
        )
        .unwrap();
        assert_eq!(id, "run-000010-bench-arm2");
        Ok(())
    })
    .unwrap();
}

#[test]
fn from_wire_treats_omitted_empty_and_auto_alike() {
    for w in [None, Some(""), Some("  "), Some("auto"), Some("AUTO")] {
        assert!(matches!(IdRequest::from_wire(w), IdRequest::Auto), "{w:?}");
    }
    assert!(matches!(
        IdRequest::from_wire(Some("TH-001")),
        IdRequest::Explicit(_)
    ));
}

#[test]
fn concurrent_creators_never_collide() {
    let d = tempfile::tempdir().unwrap();
    let p = Arc::new(d.path().join("a.db"));
    setup(&p);
    let (threads, each) = (8, 25);
    let barrier = Arc::new(Barrier::new(threads));
    let hs: Vec<_> = (0..threads)
        .map(|t| {
            let (p, b) = (p.clone(), barrier.clone());
            std::thread::spawn(move || {
                let c = open(&p);
                b.wait();
                (0..each)
                    .filter_map(|i| {
                        // Interleave auto with explicit ids from a disjoint high range.
                        if i % 5 == 0 {
                            let id = format!("TH-{}", 900 + t * each + i);
                            // An explicit id may legitimately lose to an auto-allocated one that jumped
                            // past it: that must be a typed Conflict, never an overwrite.
                            match create(&c, &IdRequest::Explicit(id), "e", &Collision::Reject) {
                                Ok(id) => Some(id),
                                Err(IdError::Conflict { .. }) => None,
                                Err(e) => panic!("{e}"),
                            }
                        } else {
                            Some(create(&c, &IdRequest::Auto, "a", &Collision::Reject).unwrap())
                        }
                    })
                    .collect::<Vec<_>>()
            })
        })
        .collect();
    let all: Vec<String> = hs.into_iter().flat_map(|h| h.join().unwrap()).collect();
    let uniq: HashSet<_> = all.iter().collect();
    assert!(
        all.len() >= threads * each * 4 / 5,
        "every auto create must succeed"
    );
    assert_eq!(uniq.len(), all.len(), "duplicate ids handed out");
    let c = open(&p);
    let n: i64 = c
        .query_one("SELECT COUNT(*) FROM things", &[])
        .unwrap()
        .get(0)
        .unwrap();
    assert_eq!(
        n as usize,
        all.len(),
        "an insert overwrote another creator's row"
    );
}
