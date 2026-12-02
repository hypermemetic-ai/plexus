//! An application whose connections are changed while it runs.
//!   home HOME_KEY_FILE OPERATOR_PRINCIPAL CLIENT_ADDR DIAL_IN_ADDR
use plexus::tls::{Identity, Listen};
use plexus_connections::Control;

#[plexus::activation]
mod studio {
    pub struct Studio;
    impl Studio {
        pub fn open(&self) -> bool { true }
    }
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let [key, operator, clients, dial_in] = args.as_slice() else {
        return Err("usage: home HOME_KEY_FILE OPERATOR_PRINCIPAL CLIENT_ADDR DIAL_IN_ADDR".into());
    };
    let me = Identity::from_key_file(key)?;
    println!("home is {}", me.principal());
    let listen = Listen::new(&me, [operator.as_str()])?;
    let tcp = tokio::net::TcpListener::bind(dial_in).await?;
    let app = plexus::main([studio::Studio]);
    let control = Control::new(app.activations(), me);
    app.activations().insert(control.activation())?;
    let (addr, operator) = (clients.parse()?, operator.clone());
    app.configure(move |server| {
        server.authorize_grants(move |who, _, roles| who.principal() == operator && roles.contains(&"operator"))
    })
    .with_listener(move |server| async move {
        println!("clients: wss://{}/", listen.spawn(addr, server).await?);
        std::future::pending().await
    })
    .with_listener(move |_| async move { control.dial_in(tcp).await })
    .run_async()
    .await?;
    Ok(())
}
