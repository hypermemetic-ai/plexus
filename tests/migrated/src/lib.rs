//! A kiln whose store is opened with migrations, as a component: what a
//! page runs to show that `Store::migrated` does there what it does in a
//! process. The migrations are those of `tests/store_migrations.rs`; a
//! feature picks how many it knows (see Cargo.toml), so one source builds
//! the kiln before a release and the kiln after it.

pub use crate::kiln::Kiln;

/// A kiln and its firing log, in a store opened with migrations.
#[plexus::activation]
pub mod kiln {
    pub enum KilnError {
        /// The store does not open: the words it gives.
        Refused(String),
    }

    use plexus::store::{Migration, Store};

    const FIRST: Migration = Migration::new("create table if not exists firing (id integer primary key, cone integer not null)");
    // Two statements: a migration of more than one runs in a component too.
    // The kiln that knows the first alone has no use for it.
    #[allow(dead_code)]
    const SECOND: &str = "alter table firing add column glaze text; create index firing_glaze on firing (glaze)";

    #[cfg(not(any(feature = "two", feature = "two-additive", feature = "three-bad")))]
    const MIGRATIONS: &[Migration] = &[FIRST];
    #[cfg(feature = "two")]
    const MIGRATIONS: &[Migration] = &[FIRST, Migration::new(SECOND)];
    #[cfg(feature = "two-additive")]
    const MIGRATIONS: &[Migration] = &[FIRST, Migration::additive(SECOND)];
    #[cfg(feature = "three-bad")]
    const MIGRATIONS: &[Migration] = &[FIRST, Migration::new(SECOND), Migration::new("alter table firing add column hours real; this is not sql")];

    #[cfg(not(feature = "other"))]
    const NAME: &str = "kiln";
    #[cfg(feature = "other")]
    const NAME: &str = "other";

    pub struct Kiln {
        store: Store,
    }

    impl Default for Kiln {
        fn default() -> Kiln {
            Kiln { store: Store::migrated(NAME, MIGRATIONS) }
        }
    }

    impl Kiln {
        /// Open the store: the count of migrations the database is at.
        pub fn ready(&self) -> Result<u32, KilnError> {
            self.store.ready().map_err(|refused| KilnError::Refused(refused.to_string()))
        }

        /// How many migrations this kiln knows.
        pub fn knows(&self) -> u32 {
            MIGRATIONS.len() as u32
        }

        /// Write a firing in the log; its id.
        pub fn fire(&self, cone: u8) -> u32 {
            self.store
                .query_one("insert into firing (cone) values (?1) returning id", &[cone.into()], |r| r.get(0))
                .expect("the kiln's store writes")
                .expect("an insert answers its id")
        }

        /// The cone of every firing, oldest first.
        pub fn cones(&self) -> Vec<u32> {
            self.store.query("select cone from firing order by id", &[], |r| r.get(0)).expect("the kiln's store reads")
        }

        /// The columns of the log.
        pub fn columns(&self) -> Vec<String> {
            self.store.query("select name from pragma_table_info('firing')", &[], |r| r.get(0)).expect("the kiln's store reads")
        }

        /// The indexes on the log.
        pub fn indexes(&self) -> Vec<String> {
            self.store.query("select name from pragma_index_list('firing') order by name", &[], |r| r.get(0)).expect("the kiln's store reads")
        }

        /// Each migration the database has had, as `n` or `n additive`.
        pub fn applied(&self) -> Vec<String> {
            self.store
                .query("select n, additive from plexus_migration order by n", &[], |r| {
                    let (n, additive): (u32, bool) = (r.get(0)?, r.get(1)?);
                    Ok(if additive { format!("{n} additive") } else { n.to_string() })
                })
                .expect("the kiln's store reads")
        }
    }
}
