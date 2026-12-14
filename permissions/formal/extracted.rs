// Fixture replaces time, channel and request IO. Both decision blocks are verbatim.
use std::time::Duration;
mod tokio { pub mod time {
    pub struct Instant;
    impl Instant { pub fn now() -> std::time::Duration {std::time::Duration::from_secs(10)} }
}}
struct Grant { principal: String, control: bool, until: Option<Duration> }
impl Grant {
    pub fn permits(&self, principal: &str, control: bool) -> bool {
        self.principal == principal
            && (!control || self.control)
            && self
                .until
                .is_none_or(|expiry| tokio::time::Instant::now() < expiry)
    }
}
struct Channel(Option<Grant>);
impl Channel {
    fn subscribe(&self) -> &Self { self }
    fn borrow_and_update(&self) -> &Option<Grant> { &self.0 }
}
struct Policy {grant: Channel}
struct Context { principal: String, writable: Box<dyn Fn()->Option<bool>>, policy: Policy }
struct Gate {context: Option<Context>}
enum DesktopError {Denied}
impl Gate {
    #[allow(unused_mut)]
    fn check(&self,mode:String) -> Result<Duration,DesktopError> {
            let ctx = self.context.as_ref().ok_or(DesktopError::Denied)?;
            let control = match mode.as_str() {
                "view" => false,
                "control" => true,
                _ => return Err(DesktopError::Denied),
            };
            let writable = (ctx.writable)().ok_or(DesktopError::Denied)?;
            if control && !writable {
                return Err(DesktopError::Denied);
            }
            let mut grant = ctx.policy.grant.subscribe();
            let until = grant
                .borrow_and_update()
                .as_ref()
                .filter(|g| g.permits(&ctx.principal, control))
                .map(|g| {
                    g.until
                        .unwrap_or_else(|| tokio::time::Instant::now() + Duration::from_secs(900))
                })
                .ok_or(DesktopError::Denied)?;

        Ok(until)
    }
}
fn main() {
    for ctx in [false,true] {
    for mode in ["other","view","control"] {
    for writable in [None,Some(false),Some(true)] {
    for present in [false,true] {
    for same in [false,true] {
    for control in [false,true] {
    for expiry in [None,Some(9),Some(10),Some(11)] {
        let g = Grant {principal: if same {"a"} else {"b"}.into(),control,until:expiry.map(Duration::from_secs)};
        let c = Context {principal:"a".into(),writable:Box::new(move||writable),
          policy:Policy{grant:Channel(present.then_some(g))}};
        let r = Gate{context:ctx.then_some(c)}.check(mode.into());
        print!("{}",if r.is_ok(){1}else{0});
    }}}}}}}
}
