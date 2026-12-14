//! cargo run --features tokio --example grouped-peers
//! The caller sends only {"degrees":900} to studio.fire.
use kiln::Kiln;
use studio::Studio;

#[plexus::activation]
mod kiln {
    pub struct Kiln;

    impl Kiln {
        pub fn fire(&self, degrees: u32) -> u32 {
            degrees
        }
    }
}

#[plexus::activation]
mod studio {
    use super::Kiln;
    use plexus::Peer;

    pub struct Studio;

    impl Studio {
        pub async fn fire(&self, kiln: Peer<Kiln>, degrees: u32) -> Result<u32, String> {
            kiln.fire(degrees).await.map_err(|e| e.to_string())
        }
    }
}

fn main() -> std::io::Result<()> {
    plexus::main(plexus::activations![Studio, Kiln])
        .grant_peer::<Kiln>("studio", |call| {
            if call.method != "kiln.fire" {
                return Err(plexus::fail("forbidden", "only fire is granted", ()));
            }
            Ok(plexus::PeerLease::until(std::future::pending()))
        })
        .run()
}
