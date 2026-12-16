//! The only metadata a computer reports to an issuer. Every value is bounded
//! or from a fixed vocabulary. No service-controlled strings, arguments,
//! caller names, session ids or failure details are part of this protocol.
use plexus::audit::{Call, End};
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Receipt {
    pub trace: String,
    pub reference: String,
    pub call: u32,
    pub method: String,
    pub control: bool,
    pub result: ResultKind,
    pub at: Stage,
    pub queue_us: u64,
    pub gate_us: u64,
    pub run_us: u64,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ResultKind {
    Answered,
    Refused,
    Failed,
    Cancelled,
}
#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Stage {
    Admission,
    Grant,
    Service,
    Route,
    Policy,
}

/// Return the required operation and whether an answer belongs in history.
/// Root and method are checked together on both ends of the channel.
pub fn classify(name: &str, control: bool) -> Option<(&'static str, bool)> {
    let (root, method) = name.split_once('.')?;
    if control && name != "desktop.open" {
        return None;
    }
    Some(match (root, method) {
        ("computer", "access") => ("connect", false),
        ("dispatch", "sessions" | "messages" | "watch" | "screen" | "events" | "_hash" | "_ir") => {
            ("terminal.read", false)
        }
        // Project skills are private to writers. Opening the picker sends no input.
        ("provisioning", "links" | "_hash" | "_ir") => ("terminal.write", false),
        ("provisioning", "offer" | "accept" | "withdraw") => ("terminal.write", true),
        ("dispatch", "history" | "conversation" | "threads" | "thread" | "delivery") => {
            ("terminal.read", false)
        }
        ("dispatch", "catalog") => ("terminal.write", false),
        (
            "dispatch",
            "start" | "send" | "answer" | "type" | "write" | "attach" | "resize" | "stop" | "adopt"
            | "assign" | "submit" | "replicate",
        ) => ("terminal.write", true),
        (
            "desktop",
            "access" | "permissions" | "observe" | "snapshot" | "changes" | "recall" | "region"
            | "wait-for-change" | "inspect" | "windows",
        )
        | ("transfer", "available" | "receive")
        | ("desktop" | "turn" | "transfer" | "rtc", "_hash" | "_ir") => ("desktop.view", false),
        ("desktop", "open") if control => ("desktop.control", true),
        ("desktop", "open" | "revoke") | ("turn", "issue") | ("rtc", "open") => {
            ("desktop.view", true)
        }
        (
            "desktop",
            "focus" | "activate" | "pointer" | "click" | "scroll" | "keyboard" | "hotkey" | "type"
            | "supervise",
        ) => ("desktop.control", true),
        ("echo", "say" | "count" | "_ir" | "_hash") => ("echo", false),
        ("unknown", "method") => ("none", false),
        _ => return None,
    })
}

pub fn trace_id(s: &str) -> bool {
    s.len() == 32
        && s.bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
}

impl Receipt {
    pub fn valid(&self) -> bool {
        trace_id(&self.trace)
            && trace_id(&self.reference)
            && self.queue_us.max(self.gate_us).max(self.run_us) < 365 * 86400 * 1_000_000
            && classify(&self.method, self.control).is_some_and(|(_, write)| {
                write || matches!(self.result, ResultKind::Refused | ResultKind::Failed)
            })
    }

    pub fn watch(
        trace: &str,
        call: &Call<'_>,
        report: tokio::sync::mpsc::Sender<Self>,
    ) -> plexus::audit::Finish {
        let control = call.method == "desktop.open"
            && call
                .params
                .and_then(|v| serde_json::from_str::<serde_json::Value>(v.get()).ok())
                .is_some_and(|v| v["mode"] == "control");
        let (method, write) = match classify(call.method, control) {
            Some((_, w)) => (call.method.to_owned(), w),
            None => ("unknown.method".into(), false),
        };
        let reference = format!("{:032x}", call.id.trace);
        let id = call.wire_id.unwrap_or(0);
        let trace = trace.to_owned();
        Box::new(move |end: End| {
            let result = match end.outcome {
                "refused" => ResultKind::Refused,
                "failed" => ResultKind::Failed,
                _ if !write => return,
                "cancelled" => ResultKind::Cancelled,
                _ => ResultKind::Answered,
            };
            let at = match end.layer {
                "admission" => Stage::Admission,
                "grant" => Stage::Grant,
                "service" => Stage::Service,
                "route" => Stage::Route,
                _ => Stage::Policy,
            };
            let r = Self {
                reference,
                trace,
                method,
                control,
                call: id,
                result,
                at,
                queue_us: end.queue.as_micros() as u64,
                gate_us: end.authorize.as_micros() as u64,
                run_us: end.execute.as_micros() as u64,
            };
            if report.try_send(r).is_err() {
                eprintln!("Locus audit delivery queue unavailable");
            }
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn payloads_and_forged_labels_never_become_receipts() {
        let mut r = Receipt {
            reference: "1".repeat(32),
            trace: "0".repeat(32),
            method: "desktop.open".into(),
            control: true,
            call: 5,
            result: ResultKind::Answered,
            at: Stage::Service,
            queue_us: 1,
            gate_us: 2,
            run_us: 3,
        };
        assert!(r.valid());
        let mut extra = serde_json::to_value(&r).unwrap();
        extra["user"] = serde_json::json!("other");
        assert!(serde_json::from_value::<Receipt>(extra).is_err());
        r.trace = "sensitive".into();
        assert!(!r.valid());
        r.trace = "1".repeat(32);
        r.method = "dispatch.write".into();
        assert!(!r.valid());
        r.control = false;
        assert!(r.valid());
        r.method = "dispatch.screen".into();
        assert!(!r.valid());
        r.result = ResultKind::Refused;
        assert!(r.valid());
        r.method = "dispatch.anything-sensitive".into();
        assert!(!r.valid());
    }
}
