//! A kiln. It listens, or dials in to an application.
//!   worker listen|dial KEY_FILE HOME_PRINCIPAL OPERATOR_PRINCIPAL ADDR_OR_URL
//!   worker principal KEY_FILE
//!   worker interface
use plexus::tls::{Identity, Listen};
use plexus::{Serve, Server};
use std::sync::Arc;

#[plexus::activation]
mod kiln {
    use plexus::Caller;
    pub struct Kiln;
    roles! {
        groups run;
        operator = run;
    }

    impl Kiln {
        /// The kiln warming up, one reading at a time.
        #[group(run)]
        pub fn heat(&self, cone: u8) -> impl Iterator<Item = u32> {
            (1..=3).map(move |n| n * 100 * u32::from(cone))
        }
        /// Whom the kiln thinks is calling.
        #[group(run)]
        pub fn who(&self, caller: &Caller) -> String {
            caller.principal().to_owned()
        }
    }
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let args: Vec<String> = std::env::args().skip(1).collect();
    if args == ["interface"] {
        println!("{}", kiln::IR);
        return Ok(());
    }
    if let [mode, key] = args.as_slice()
        && mode == "principal"
    {
        println!("{}", Identity::from_key_file(key)?.principal());
        return Ok(());
    }
    let [mode, key, home, operator, to] = args.as_slice() else {
        return Err("usage: worker listen|dial KEY_FILE HOME_PRINCIPAL OPERATOR_PRINCIPAL ADDR_OR_URL".into());
    };
    let me = Identity::from_key_file(key)?;
    println!("worker is {}", me.principal());
    let mut server = Server::new();
    kiln::Kiln.serve(&mut server, "kiln");
    let operator = operator.clone();
    server.authorize_grants(move |who, _, _| who.principal() == operator);
    for method in ["kiln.heat", "kiln.who"] {
        server.trust_forwarder(home, method);
    }
    let server = Arc::new(server);
    if mode == "dial" {
        plexus_connections::offer(&me, to, home, server)?.await;
    } else {
        println!("wss://{}/", Listen::new(&me, [home.as_str()])?.spawn(to.parse()?, server).await?);
        std::future::pending::<()>().await;
    }
    Ok(())
}
