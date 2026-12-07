use std::error::Error;
use xconn::stun::{self, Direct, Nat, Report};

/// Returns whether direct connections should work, for the exit code.
pub fn run(servers: &[String], json: bool) -> Result<bool, Box<dyn Error + Send + Sync>> {
    let runtime = tokio::runtime::Builder::new_current_thread().enable_all().build()?;
    let report = runtime.block_on(stun::probe(servers))?;
    if json {
        println!("{}", serde_json::to_string_pretty(&to_json(&report))?);
    } else {
        print_text(&report);
    }
    Ok(report.direct() != Direct::Unlikely)
}

fn nat_description(nat: Nat) -> &'static str {
    match nat {
        Nat::None => "none (the server sees this host's own address)",
        Nat::EndpointIndependent => "endpoint-independent (\"cone\": the same public port for every destination)",
        Nat::EndpointDependent => "endpoint-dependent (\"symmetric\": a new public port per destination)",
        Nat::Unknown => "unknown",
    }
}

fn print_text(report: &Report) {
    let row = |label: &str, value: &dyn std::fmt::Display| println!("{label:<16}{value}");
    row("STUN server", &report.server);
    let (Some(mapped), Some(rtt)) = (report.mapped, report.rtt) else {
        row("UDP", &"no answer within 3 s");
        println!();
        println!("Direct connections: unlikely. UDP to the server seems blocked on this network.");
        return;
    };
    row("UDP", &format_args!("ok ({} ms)", rtt.as_millis()));
    row("Local address", &report.local);
    row("Public address", &mapped);
    if let Some(second) = report.second {
        let seen = match report.second_mapped {
            Some(mapped) => format!("{second} (saw {mapped})"),
            None => format!("{second} (no answer)"),
        };
        row("Second server", &seen);
    }
    row("NAT", &nat_description(report.nat));
    println!();
    let reason = match (report.nat, report.second) {
        (Nat::None, _) => "This host is reachable at its own address if its firewall allows inbound UDP.",
        // RFC 5780 tests mapping against a second IP; one IP can't see a NAT that maps per destination IP.
        (Nat::EndpointIndependent, Some(alternate)) if alternate.ip() == report.server.ip() => {
            "UDP hole punching should work. Both answers came from one IP, so a rarer NAT that maps per destination IP would look the same."
        }
        (Nat::EndpointIndependent, _) => "UDP hole punching should work.",
        (Nat::EndpointDependent, _) => {
            "UDP hole punching usually fails; it can work only when the other side has no NAT."
        }
        (Nat::Unknown, None) => "The server has no alternate port; give a second server to determine the NAT type.",
        (Nat::Unknown, Some(_)) => "The second server didn't answer, so the NAT type can't be determined.",
    };
    println!("Direct connections: {}. {reason}", report.direct().as_str());
}

fn to_json(report: &Report) -> serde_json::Value {
    let mut value = serde_json::json!({
        "server": report.server.to_string(),
        "udp": report.mapped.is_some(),
        "direct": report.direct().as_str(),
    });
    if let (Some(mapped), Some(rtt)) = (report.mapped, report.rtt) {
        let fields = value.as_object_mut().expect("an object");
        fields.insert("rtt_ms".into(), (rtt.as_millis() as u64).into());
        fields.insert("local".into(), report.local.to_string().into());
        fields.insert("public".into(), mapped.to_string().into());
        fields.insert("nat".into(), report.nat.as_str().into());
        if let Some(second) = report.second {
            fields.insert("second".into(), second.to_string().into());
        }
        if let Some(mapped) = report.second_mapped {
            fields.insert("second_public".into(), mapped.to_string().into());
        }
    }
    value
}
