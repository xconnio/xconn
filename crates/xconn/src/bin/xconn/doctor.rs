use std::{
    error::Error,
    io,
    net::{IpAddr, SocketAddr},
};
use xconn::stun::{self, Nat, Report};

/// Two operators, so the second answer comes from a different IP.
pub const DEFAULT_SERVERS: [&str; 2] = ["stun.l.google.com", "stun.cloudflare.com"];

/// Returns whether direct connections should work, for the exit code.
pub fn run(servers: &[String], json: bool) -> Result<bool, Box<dyn Error + Send + Sync>> {
    let [host, second @ ..] = servers else {
        return Err("give at least one STUN server".into());
    };
    if second.len() > 1 {
        return Err("give at most two STUN servers".into());
    }
    let runtime = tokio::runtime::Builder::new_current_thread().enable_all().build()?;
    runtime.block_on(async {
        let server = resolve(host, None).await?;
        let second = match second.first() {
            // The second answer must come over the same socket, so the same IP family.
            Some(second) => Some(resolve(second, Some(server.is_ipv4())).await?),
            None => None,
        };
        if second == Some(server) {
            return Err(format!("both servers resolve to {server}; give two different servers").into());
        }
        let report = match stun::probe(server, second).await {
            Ok(report) => Some(report),
            Err(error) if error.kind() == io::ErrorKind::TimedOut => None,
            Err(error) => return Err(format!("STUN request to {server} failed: {error}").into()),
        };
        let verdict = Verdict::of(report.as_ref());
        if json {
            println!(
                "{}",
                serde_json::to_string_pretty(&to_json(server, report.as_ref(), verdict))?
            );
        } else {
            print_text(server, report.as_ref(), verdict);
        }
        Ok(verdict != Verdict::No)
    })
}

/// Prefers IPv4 where it is routable, unless `ipv4` says otherwise: NAT is mostly an IPv4 question.
async fn resolve(host: &str, ipv4: Option<bool>) -> Result<SocketAddr, Box<dyn Error + Send + Sync>> {
    let host = host.strip_prefix("stun:").unwrap_or(host);
    let host = host.split_once('?').map_or(host, |(host, _)| host);
    let addresses: Vec<SocketAddr> = if let Ok(address) = host.parse::<SocketAddr>() {
        vec![address]
    } else if let Ok(ip) = host.trim_start_matches('[').trim_end_matches(']').parse::<IpAddr>() {
        vec![SocketAddr::new(ip, stun::DEFAULT_PORT)]
    } else {
        let target = match host.rsplit_once(':') {
            Some((name, port)) if !name.contains(':') => {
                let port = port.parse::<u16>().map_err(|_| format!("invalid port in {host}"))?;
                (name.to_owned(), port)
            }
            _ => (host.to_owned(), stun::DEFAULT_PORT),
        };
        tokio::net::lookup_host(target)
            .await
            .map_err(|error| format!("cannot resolve {host}: {error}"))?
            .collect()
    };
    let wanted = ipv4.unwrap_or_else(|| addresses.iter().any(|address| address.is_ipv4() && routable(*address)));
    let fallback = if ipv4.is_none() { addresses.first() } else { None };
    let found = addresses
        .iter()
        .find(|address| address.is_ipv4() == wanted)
        .or(fallback);
    found.copied().ok_or_else(|| {
        match ipv4 {
            Some(true) => format!("{host} has no IPv4 address; both servers must use the same IP family"),
            Some(false) => format!("{host} has no IPv6 address; both servers must use the same IP family"),
            None => format!("{host} has no address"),
        }
        .into()
    })
}

fn routable(address: SocketAddr) -> bool {
    let unspecified: SocketAddr = match address {
        SocketAddr::V4(_) => (std::net::Ipv4Addr::UNSPECIFIED, 0).into(),
        SocketAddr::V6(_) => (std::net::Ipv6Addr::UNSPECIFIED, 0).into(),
    };
    std::net::UdpSocket::bind(unspecified).is_ok_and(|socket| socket.connect(address).is_ok())
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Verdict {
    Yes,
    No,
    Unknown,
}

impl Verdict {
    fn of(report: Option<&Report>) -> Self {
        match report.map(|report| report.nat) {
            None | Some(Nat::EndpointDependent) => Self::No,
            Some(Nat::None | Nat::EndpointIndependent) => Self::Yes,
            Some(Nat::Unknown) => Self::Unknown,
        }
    }

    fn as_str(self) -> &'static str {
        match self {
            Self::Yes => "likely",
            Self::No => "unlikely",
            Self::Unknown => "unknown",
        }
    }
}

fn nat_description(nat: Nat) -> &'static str {
    match nat {
        Nat::None => "none (the server sees this host's own address)",
        Nat::EndpointIndependent => "endpoint-independent (\"cone\": the same public port for every destination)",
        Nat::EndpointDependent => "endpoint-dependent (\"symmetric\": a new public port per destination)",
        Nat::Unknown => "unknown",
    }
}

fn print_text(server: SocketAddr, report: Option<&Report>, verdict: Verdict) {
    let row = |label: &str, value: &dyn std::fmt::Display| println!("{label:<16}{value}");
    row("STUN server", &server);
    let Some(report) = report else {
        row("UDP", &"no answer within 3 s");
        println!();
        println!("Direct connections: unlikely. UDP to the server seems blocked on this network.");
        return;
    };
    row("UDP", &format_args!("ok ({} ms)", report.rtt.as_millis()));
    row("Local address", &report.local);
    row("Public address", &report.mapped);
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
        // RFC 5780 tests mapping against a second IP; one IP cannot see a NAT that maps per destination IP.
        (Nat::EndpointIndependent, Some(alternate)) if alternate.ip() == server.ip() => {
            "UDP hole punching should work. Both answers came from one IP, so a rarer NAT that maps per destination IP would look the same."
        }
        (Nat::EndpointIndependent, _) => "UDP hole punching should work.",
        (Nat::EndpointDependent, _) => {
            "UDP hole punching usually fails; it can work only when the other side has no NAT."
        }
        (Nat::Unknown, None) => "The server has no alternate port; give a second server to determine the NAT type.",
        (Nat::Unknown, Some(_)) => "The second server didn't answer, so the NAT type can't be determined.",
    };
    println!("Direct connections: {}. {reason}", verdict.as_str());
}

fn to_json(server: SocketAddr, report: Option<&Report>, verdict: Verdict) -> serde_json::Value {
    let mut value = serde_json::json!({
        "server": server.to_string(),
        "udp": report.is_some(),
        "direct": verdict.as_str(),
    });
    if let Some(report) = report {
        let fields = value.as_object_mut().expect("an object");
        fields.insert("rtt_ms".into(), (report.rtt.as_millis() as u64).into());
        fields.insert("local".into(), report.local.to_string().into());
        fields.insert("public".into(), report.mapped.to_string().into());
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
