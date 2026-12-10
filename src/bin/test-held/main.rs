//! The desk, served over stdio to whoever holds the process, which it trusts
//! to forward its callers; with `PLEXUS_TEST_UNHELD` set, served as
//! `plexus::main` serves it, trusting nobody.

mod activation;

fn main() -> std::io::Result<()> {
    if std::env::var_os("PLEXUS_TEST_UNHELD").is_some() {
        return plexus::main(activation::desk::Desk);
    }
    plexus::main_with(activation::desk::Desk, |server| server.trust_holder())
}
