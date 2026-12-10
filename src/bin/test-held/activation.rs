//! A desk served by a process that trusts its holder: what the tests of the
//! holder ask, in memory and over a child's stdin and stdout.

#[plexus::activation]
pub mod desk {
    use plexus::Caller;

    #[derive(Default)]
    pub struct Desk;

    roles! {
        groups read;
        reader = read;
    }

    /// Who the caller is, as a method sees it.
    fn seen(caller: &Caller) -> String {
        format!(
            "{} {} {} {} {}",
            caller.principal(),
            caller.session().unwrap_or("-"),
            caller.peer(),
            if caller.forwarded() { "forwarded" } else { "direct" },
            if caller.held() { "held" } else { "unheld" },
        )
    }

    impl Desk {
        /// Answered to anyone.
        #[public]
        pub fn open(&self) -> String {
            "open".into()
        }

        /// Whether anyone is calling.
        #[public]
        pub fn anyone(&self, caller: Option<&Caller>) -> String {
            caller.map_or_else(|| "nobody".into(), seen)
        }

        /// A signed-in caller, with no grant to hold.
        #[public]
        pub fn who(&self, caller: &Caller) -> String {
            seen(caller)
        }

        /// A signed-in caller holding `read`.
        #[group(read)]
        pub fn stamp(&self, caller: &Caller) -> String {
            seen(caller)
        }
    }
}
