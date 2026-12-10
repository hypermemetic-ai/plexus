//! store › migrations: a store's shape as an ordered list of migrations,
//! each applied once, in order, in one transaction with its count; a
//! database further on refused unless what is beyond is additive; where a
//! database is, read from outside; and what stores an activation declares,
//! read before any of them is opened.
//!
//! The data directory is read from the environment, so each test that keeps
//! files runs itself again with `PLEXUS_DATA` set to a directory of its own.

use std::path::{Path, PathBuf};
use std::sync::{Arc, Barrier};

use plexus::Store;
use plexus::store::{Declared, Migration, Position, Refused, position};

const RUN: &str = "PLEXUS_STORE_MIGRATIONS_RUN";

/// Run the test `name` in a process of its own, its data directory `dir`
/// (none: in memory); `f` is the test, in that process.
fn alone(name: &str, kept: bool, f: impl FnOnce(Option<&Path>)) {
    if std::env::var_os(RUN).is_some() {
        return f(plexus::store::data().as_deref());
    }
    let dir = std::env::temp_dir().join(format!("plexus-store-migrations-{}-{name}", std::process::id()));
    let mut run = std::process::Command::new(std::env::current_exe().unwrap());
    run.args(["--exact", name, "--nocapture"]).env(RUN, "1");
    if kept {
        run.env("PLEXUS_DATA", &dir);
    } else {
        run.env_remove("PLEXUS_DATA");
    }
    let ran = run.status().unwrap();
    if kept {
        let _ = std::fs::remove_dir_all(&dir);
    }
    assert!(ran.success(), "{name}, run alone, failed");
}

const ONE: &[Migration] = &[Migration::new("create table if not exists firing (id integer primary key, cone integer not null)")];
const TWO: &[Migration] = &[ONE[0], Migration::new("alter table firing add column glaze text")];
const TWO_ADDITIVE: &[Migration] = &[ONE[0], Migration::additive("alter table firing add column glaze text")];
const THREE_BAD: &[Migration] = &[ONE[0], TWO[1], Migration::new("alter table firing add column hours real; this is not sql")];

fn kiln(migrations: &'static [Migration], place: &str) -> Store {
    let s = Store::migrated("kiln", migrations);
    s.claim(place);
    s
}

fn cones(s: &Store) -> Vec<i64> {
    s.query("select cone from firing order by id", &[], |r| r.get(0)).unwrap()
}

fn columns(s: &Store) -> Vec<String> {
    s.query("select name from pragma_table_info('firing')", &[], |r| r.get(0)).unwrap()
}

fn file(dir: &Path, place: &str) -> PathBuf {
    dir.join(place).join("kiln.db")
}

#[test]
fn a_column_added() {
    alone("a_column_added", true, |dir| {
        let dir = dir.expect("a data directory");
        let one = kiln(ONE, "added");
        assert_eq!(one.ready(), Ok(1));
        one.execute("insert into firing (cone) values (6), (9)", &[]).unwrap();
        drop(one);

        let two = kiln(TWO, "added");
        assert_eq!(two.ready(), Ok(2));
        assert_eq!(columns(&two), ["id", "cone", "glaze"], "the column is there");
        assert_eq!(cones(&two), [6, 9], "the rows are kept");
        two.execute("update firing set glaze = 'celadon' where cone = 6", &[]).unwrap();
        drop(two);

        let before = std::fs::read(file(dir, "added")).unwrap();
        let again = kiln(TWO, "added");
        assert_eq!(again.ready(), Ok(2));
        let applied: Vec<(u32, bool)> = again.query("select n, additive from plexus_migration order by n", &[], |r| Ok((r.get(0)?, r.get(1)?))).unwrap();
        assert_eq!(applied, [(1, false), (2, false)], "each applied once");
        drop(again);
        assert_eq!(std::fs::read(file(dir, "added")).unwrap(), before, "a second open changes nothing");
        assert_eq!(position(dir, Some("added"), "kiln").unwrap(), Some(Position { count: 2, additive: vec![false, false] }));
    });
}

#[test]
fn one_that_fails() {
    alone("one_that_fails", true, |dir| {
        let dir = dir.expect("a data directory");
        let three = kiln(THREE_BAD, "fails");
        let refused = three.ready().unwrap_err();
        let Refused::Failed { store, migration, error } = &refused else { panic!("{refused:?}") };
        assert_eq!((store.as_str(), *migration), ("kiln", 3));
        assert!(error.contains("syntax error"), "{error}");
        let said = refused.to_string();
        assert!(said.starts_with("the store \"kiln\" does not open: migration 3 fails: "), "{said}");
        assert!(said.ends_with("; the database stays at 2"), "{said}");
        // Word for word what a component's store says through a page's engine
        // (../plexus-rt's test/migrations.test.ts asserts the same string).
        assert_eq!(said, r#"the store "kiln" does not open: migration 3 fails: near "this": syntax error in  this is not sql at offset 1; the database stays at 2"#);

        assert_eq!(three.ready(), Err(refused.clone()), "a later use fails the same, and does not open");
        let panicked = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| three.execute("select 1", &[]))).unwrap_err();
        assert_eq!(panicked.downcast_ref::<String>(), Some(&said), "a use panics with the same words");
        drop(three);

        assert_eq!(position(dir, Some("fails"), "kiln").unwrap().map(|p| p.count), Some(2), "the database is at 2");
        let two = kiln(TWO, "fails");
        assert_eq!(two.ready(), Ok(2));
        assert_eq!(columns(&two), ["id", "cone", "glaze"], "the third's first statement was rolled back with it");
    });
}

#[test]
fn an_older_store_is_refused() {
    alone("an_older_store_is_refused", true, |dir| {
        let dir = dir.expect("a data directory");
        assert_eq!(kiln(TWO, "older").ready(), Ok(2));
        let one = kiln(ONE, "older");
        let refused = one.ready().unwrap_err();
        assert_eq!(refused, Refused::Ahead { store: "kiln".into(), at: 2, knows: 1 });
        assert!(refused.to_string().contains("the database is at 2 and it knows 1"), "{refused}");
        let at = position(dir, Some("older"), "kiln").unwrap().unwrap();
        assert!(!at.admits(1) && at.admits(2) && at.admits(3));
        let Err(plexus::store::Error(e)) = (|| -> plexus::store::Result<u32> { Ok(one.ready()?) })() else { panic!() };
        assert_eq!(e, refused.to_string(), "a refusal is a store error by `?`");
    });
}

#[test]
fn additive() {
    alone("additive", true, |dir| {
        let dir = dir.expect("a data directory");
        let newer = kiln(TWO_ADDITIVE, "additive");
        assert_eq!(newer.ready(), Ok(2));
        newer.execute("insert into firing (cone, glaze) values (6, 'shino')", &[]).unwrap();
        assert!(position(dir, Some("additive"), "kiln").unwrap().unwrap().admits(1));

        // The older version opens it while the newer one still has it open.
        let older = kiln(ONE, "additive");
        assert_eq!(older.ready(), Ok(2), "the count the database is at");
        older.execute("insert into firing (cone) values (10)", &[]).unwrap();
        assert_eq!(cones(&older), [6, 10]);

        let glazes: Vec<(i64, Option<String>)> = newer.query("select cone, glaze from firing order by id", &[], |r| Ok((r.get(0)?, r.get(1)?))).unwrap();
        assert_eq!(glazes, [(6, Some("shino".into())), (10, None)], "the newer store reads the older's rows");
    });
}

#[test]
fn in_memory_too() {
    alone("in_memory_too", false, |dir| {
        assert_eq!(dir, None);
        let two = kiln(TWO, "memory");
        assert_eq!(two.ready(), Ok(2));
        assert_eq!(columns(&two), ["id", "cone", "glaze"]);
        let n: u32 = two.query_one("select count(*) from plexus_migration", &[], |r| r.get(0)).unwrap().unwrap();
        assert_eq!(n, 2);
    });
}

const COUNTED: &[Migration] = &[
    Migration::new("create table applied (n integer not null); insert into applied values (1)"),
    Migration::new("insert into applied values (2)"),
    Migration::additive("insert into applied values (3)"),
];

#[test]
fn openers_at_once_apply_each_migration_once() {
    alone("openers_at_once_apply_each_migration_once", true, |_| {
        let start = Arc::new(Barrier::new(8));
        let openers: Vec<_> = (0..8)
            .map(|_| {
                let start = start.clone();
                std::thread::spawn(move || {
                    let s = kiln(COUNTED, "together");
                    start.wait();
                    s.ready()
                })
            })
            .collect();
        for opener in openers {
            assert_eq!(opener.join().unwrap(), Ok(3));
        }
        let s = kiln(COUNTED, "together");
        assert_eq!(s.query("select n from applied order by n", &[], |r| r.get::<u32>(0)).unwrap(), [1, 2, 3]);
    });
}

#[test]
fn a_schema_and_migrations_on_one_database() {
    alone("a_schema_and_migrations_on_one_database", true, |dir| {
        let dir = dir.expect("a data directory");
        let schema = Store::open("kiln", "create table if not exists firing (id integer primary key, cone integer not null)");
        schema.claim("both");
        schema.execute("insert into firing (cone) values (5)", &[]).unwrap();
        assert_eq!(schema.ready(), Ok(0));
        drop(schema);
        assert_eq!(position(dir, Some("both"), "kiln").unwrap(), Some(Position { count: 0, additive: vec![] }), "no table: at 0");

        let two = kiln(TWO, "both");
        assert_eq!(two.ready(), Ok(2), "migration 1 says `if not exists`, so it runs on the old table");
        assert_eq!(cones(&two), [5]);
        drop(two);

        let schema = Store::open("kiln", "create table if not exists firing (id integer primary key, cone integer not null)");
        schema.claim("both");
        assert_eq!(schema.ready(), Ok(0), "a schema store does not read the table");
        assert_eq!(cones(&schema), [5]);
    });
}

#[test]
fn position_reads_without_writing() {
    alone("position_reads_without_writing", true, |dir| {
        let dir = dir.expect("a data directory");
        assert_eq!(position(dir, Some("nowhere"), "kiln").unwrap(), None);
        assert!(!dir.join("nowhere").exists(), "nothing is created");
        for (place, name) in [(Some("../x"), "kiln"), (Some("kiln"), "../kiln"), (None, ".kiln")] {
            assert!(position(dir, place, name).is_err(), "{place:?} {name:?}");
        }

        let open = kiln(TWO_ADDITIVE, "read");
        assert_eq!(open.ready(), Ok(2));
        open.execute("insert into firing (cone) values (1)", &[]).unwrap();
        // Read while the store is open, and while it holds the write lock.
        open.execute("begin immediate", &[]).unwrap();
        let at = position(dir, Some("read"), "kiln").unwrap().unwrap();
        open.execute("commit", &[]).unwrap();
        assert_eq!(at, Position { count: 2, additive: vec![false, true] });
        assert!(at.admits(1));
        let mut files: Vec<_> = std::fs::read_dir(dir.join("read")).unwrap().map(|e| e.unwrap().file_name()).collect();
        files.sort();
        assert_eq!(files, ["kiln.db"], "no file beside it");
    });
}

/// A shelf with a store opened with a schema.
#[plexus::activation]
pub mod shelf {
    use plexus::Store;

    pub struct Shelf {
        store: Store,
    }

    impl Default for Shelf {
        fn default() -> Shelf {
            Shelf { store: Store::open("kept", "create table if not exists kept (what text)") }
        }
    }

    impl Shelf {
        /// How many it keeps.
        pub fn count(&self) -> u32 {
            self.store.query_one("select count(*) from kept", &[], |r| r.get(0)).unwrap().unwrap()
        }
    }
}

/// A kiln with a migrated store, holding a shelf.
#[plexus::activation]
pub mod declaring {
    use super::shelf::Shelf;
    use plexus::Store;
    use plexus::store::Migration;

    pub struct Kiln {
        store: Store,
        shelf: Shelf,
    }

    const MIGRATIONS: &[Migration] = &[
        Migration::new("create table firing (id integer primary key, cone integer not null)"),
        Migration::additive("alter table firing add column glaze text"),
    ];

    impl Default for Kiln {
        fn default() -> Kiln {
            Kiln { store: Store::migrated("kiln", MIGRATIONS), shelf: Shelf::default() }
        }
    }

    impl Kiln {
        /// How many firings it keeps.
        pub fn firings(&self) -> u32 {
            self.store.query_one("select count(*) from firing", &[], |r| r.get(0)).unwrap().unwrap()
        }

        #[child]
        pub fn shelf(&self) -> &Shelf {
            &self.shelf
        }
    }
}

#[test]
fn an_activation_says_its_stores_before_opening_them() {
    alone("an_activation_says_its_stores_before_opening_them", true, |dir| {
        let dir = dir.expect("a data directory").to_owned();
        let runtime = tokio::runtime::Runtime::new().unwrap();
        runtime.block_on(async {
            let mut server = plexus::Server::new();
            declaring::serve(declaring::Kiln::default(), &mut server, "kiln");
            let (near, far) = plexus::pair();
            tokio::spawn(Arc::new(server).serve(far));
            let (conn, driving) = plexus::Connection::new(near, None);
            tokio::spawn(driving);

            let said = conn.call("kiln._stores", ()).await.unwrap();
            let stores: Vec<Declared> = serde_json::from_str(said.get()).unwrap();
            assert_eq!(stores, [
                Declared { place: "kiln".into(), name: "kiln".into(), count: 2, additive: vec![false, true] },
                Declared { place: "kiln.shelf".into(), name: "kept".into(), count: 0, additive: vec![] },
            ]);
            let json: serde_json::Value = serde_json::from_str(said.get()).unwrap();
            assert_eq!(json[0], serde_json::json!({ "place": "kiln", "name": "kiln", "count": 2, "additive": [false, true] }));
            let shelf: Vec<Declared> = serde_json::from_str(conn.call("kiln.shelf._stores", ()).await.unwrap().get()).unwrap();
            assert_eq!(shelf.iter().map(|d| d.place.as_str()).collect::<Vec<_>>(), ["kiln.shelf"], "a place's own and below it");
            assert!(!dir.exists(), "no database opened to say it");

            // Held as a child across a channel, it is asked through: it answers for itself.
            let mut shop = plexus::Server::new();
            shop.mount("shop.kiln", Box::new(plexus::Remote::new(conn.clone(), "kiln")));
            let (near, far) = plexus::pair();
            tokio::spawn(Arc::new(shop).serve(far));
            let (outer, driving) = plexus::Connection::new(near, None);
            tokio::spawn(driving);
            let through: Vec<Declared> = serde_json::from_str(outer.call("shop.kiln._stores", ()).await.unwrap().get()).unwrap();
            assert_eq!(through, stores);
            assert!(!dir.exists());

            let tree: serde_json::Value = serde_json::from_str(conn.call("_tree", ()).await.unwrap().get()).unwrap();
            assert!(tree.as_array().unwrap().iter().all(|p| p.as_object().unwrap().keys().all(|k| k == "place" || k == "hash")), "{tree}");

            let firings: u32 = serde_json::from_str(conn.call("kiln.firings", ()).await.unwrap().get()).unwrap();
            assert_eq!(firings, 0);
            assert_eq!(position(&dir, Some("kiln"), "kiln").unwrap().map(|p| p.count), Some(2), "opened at its first use");
        });
    });
}
