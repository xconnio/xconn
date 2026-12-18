//! STUN Binding (RFC 8489) client: finds this host's public address and whether its NAT allows UDP hole punching.
use std::{
    io,
    net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr},
    time::{Duration, Instant},
};
use tokio::net::UdpSocket;

pub const DEFAULT_PORT: u16 = 3478;

const MAGIC: u32 = 0x2112_A442;
const HEADER: usize = 20;
const BINDING_REQUEST: u16 = 0x0001;
const BINDING_SUCCESS: u16 = 0x0101;
const MAPPED_ADDRESS: u16 = 0x0001;
const XOR_MAPPED_ADDRESS: u16 = 0x0020;
const OTHER_ADDRESS: u16 = 0x802C;

type TransactionId = [u8; 12];

#[cfg(test)]
fn parse_request(packet: &[u8]) -> Option<TransactionId> {
    let (message, length, cookie, transaction) = header(packet)?;
    if message != BINDING_REQUEST || length != packet.len() - HEADER || cookie != MAGIC {
        return None;
    }
    Some(transaction)
}

fn header(packet: &[u8]) -> Option<(u16, usize, u32, TransactionId)> {
    if packet.len() < HEADER || packet[0] & 0xC0 != 0 {
        return None;
    }
    let message = u16::from_be_bytes([packet[0], packet[1]]);
    let length = usize::from(u16::from_be_bytes([packet[2], packet[3]]));
    let cookie = u32::from_be_bytes([packet[4], packet[5], packet[6], packet[7]]);
    if length % 4 != 0 {
        return None;
    }
    Some((message, length, cookie, packet[8..HEADER].try_into().ok()?))
}

fn encode_request(transaction: &TransactionId) -> [u8; HEADER] {
    let mut packet = [0; HEADER];
    packet[..2].copy_from_slice(&BINDING_REQUEST.to_be_bytes());
    packet[4..8].copy_from_slice(&MAGIC.to_be_bytes());
    packet[8..].copy_from_slice(transaction);
    packet
}

#[cfg(test)]
fn encode_response(transaction: &TransactionId, mapped: SocketAddr, other: Option<SocketAddr>) -> Vec<u8> {
    let mut attributes = Vec::with_capacity(48);
    attribute(&mut attributes, XOR_MAPPED_ADDRESS, &address(mapped, Some(transaction)));
    if let Some(other) = other {
        attribute(&mut attributes, OTHER_ADDRESS, &address(other, None));
    }
    let mut packet = Vec::with_capacity(HEADER + attributes.len());
    packet.extend_from_slice(&BINDING_SUCCESS.to_be_bytes());
    packet.extend_from_slice(&(attributes.len() as u16).to_be_bytes());
    packet.extend_from_slice(&MAGIC.to_be_bytes());
    packet.extend_from_slice(transaction);
    packet.extend_from_slice(&attributes);
    packet
}

#[cfg(test)]
fn attribute(buffer: &mut Vec<u8>, kind: u16, value: &[u8]) {
    buffer.extend_from_slice(&kind.to_be_bytes());
    buffer.extend_from_slice(&(value.len() as u16).to_be_bytes());
    buffer.extend_from_slice(value);
}

#[cfg(test)]
fn address(address: SocketAddr, xor: Option<&TransactionId>) -> Vec<u8> {
    let mask = xor_mask(xor);
    let port_mask = if xor.is_some() { (MAGIC >> 16) as u16 } else { 0 };
    let mut value = vec![0];
    match address.ip() {
        IpAddr::V4(ip) => {
            value.push(1);
            value.extend_from_slice(&(address.port() ^ port_mask).to_be_bytes());
            value.extend(ip.octets().iter().zip(&mask).map(|(byte, mask)| byte ^ mask));
        }
        IpAddr::V6(ip) => {
            value.push(2);
            value.extend_from_slice(&(address.port() ^ port_mask).to_be_bytes());
            value.extend(ip.octets().iter().zip(&mask).map(|(byte, mask)| byte ^ mask));
        }
    }
    value
}

fn xor_mask(transaction: Option<&TransactionId>) -> [u8; 16] {
    let mut mask = [0; 16];
    if let Some(transaction) = transaction {
        mask[..4].copy_from_slice(&MAGIC.to_be_bytes());
        mask[4..].copy_from_slice(transaction);
    }
    mask
}

fn parse_address(value: &[u8], xor: Option<&TransactionId>) -> Option<SocketAddr> {
    let mask = xor_mask(xor);
    let port_mask = if xor.is_some() { (MAGIC >> 16) as u16 } else { 0 };
    let port = u16::from_be_bytes([*value.get(2)?, *value.get(3)?]) ^ port_mask;
    let ip = match (value.get(1)?, value.len()) {
        (1, 8) => {
            let octets: [u8; 4] = std::array::from_fn(|index| value[4 + index] ^ mask[index]);
            IpAddr::V4(Ipv4Addr::from(octets))
        }
        (2, 20) => {
            let octets: [u8; 16] = std::array::from_fn(|index| value[4 + index] ^ mask[index]);
            IpAddr::V6(Ipv6Addr::from(octets))
        }
        _ => return None,
    };
    Some(SocketAddr::new(ip, port))
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Answer {
    mapped: SocketAddr,
    other: Option<SocketAddr>,
}

fn parse_response(packet: &[u8], transaction: &TransactionId) -> Option<Answer> {
    let (message, length, cookie, received) = header(packet)?;
    if message != BINDING_SUCCESS || cookie != MAGIC || &received != transaction || HEADER + length > packet.len() {
        return None;
    }
    let mut attributes = &packet[HEADER..HEADER + length];
    let (mut xor_mapped, mut mapped, mut other) = (None, None, None);
    while attributes.len() >= 4 {
        let kind = u16::from_be_bytes([attributes[0], attributes[1]]);
        let size = usize::from(u16::from_be_bytes([attributes[2], attributes[3]]));
        let value = attributes.get(4..4 + size)?;
        match kind {
            XOR_MAPPED_ADDRESS => xor_mapped = parse_address(value, Some(transaction)),
            MAPPED_ADDRESS => mapped = parse_address(value, None),
            OTHER_ADDRESS => other = parse_address(value, None),
            _ => {}
        }
        let padded = (4 + size).div_ceil(4) * 4;
        attributes = attributes.get(padded..).unwrap_or_default();
    }
    Some(Answer {
        mapped: xor_mapped.or(mapped)?,
        other,
    })
}

fn transaction_id() -> io::Result<TransactionId> {
    let mut transaction = [0; 12];
    rustls::crypto::ring::default_provider()
        .secure_random
        .fill(&mut transaction)
        .map_err(|_| io::Error::other("cannot generate a STUN transaction ID"))?;
    Ok(transaction)
}

fn icmp_report(error: &io::Error) -> bool {
    matches!(
        error.kind(),
        io::ErrorKind::ConnectionRefused | io::ErrorKind::ConnectionReset | io::ErrorKind::HostUnreachable
    )
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Nat {
    /// The server sees this host's own address.
    None,
    /// The same public address for every destination: hole punching can work.
    EndpointIndependent,
    /// A new public address per destination ("symmetric"): hole punching fails unless the peer has no NAT.
    EndpointDependent,
    /// No second answer to compare.
    Unknown,
}

impl Nat {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::None => "none",
            Self::EndpointIndependent => "endpoint-independent",
            Self::EndpointDependent => "endpoint-dependent",
            Self::Unknown => "unknown",
        }
    }
}

#[derive(Clone, Debug)]
pub struct Report {
    pub local: SocketAddr,
    pub mapped: SocketAddr,
    /// Includes retransmits.
    pub rtt: Duration,
    /// The second server given to [`probe`], or the first server's alternate address.
    pub second: Option<SocketAddr>,
    pub second_mapped: Option<SocketAddr>,
    pub nat: Nat,
}

pub fn classify(local: SocketAddr, mapped: SocketAddr, second_mapped: Option<SocketAddr>) -> Nat {
    // A firewall that rewrites ports is still a NAT, even on the host's own IP.
    if mapped.ip().to_canonical() == local.ip().to_canonical() && mapped.port() == local.port() {
        return Nat::None;
    }
    match second_mapped {
        Some(second) if second == mapped => Nat::EndpointIndependent,
        Some(_) => Nat::EndpointDependent,
        None => Nat::Unknown,
    }
}

/// Asks `server`, then `second` or the server's alternate address, from one socket and compares the answers.
/// Fails with [`io::ErrorKind::TimedOut`] when `server` never answers, usually because UDP is blocked.
pub async fn probe(server: SocketAddr, second: Option<SocketAddr>) -> io::Result<Report> {
    let unspecified: SocketAddr = match server {
        SocketAddr::V4(_) => (Ipv4Addr::UNSPECIFIED, 0).into(),
        SocketAddr::V6(_) => (Ipv6Addr::UNSPECIFIED, 0).into(),
    };
    // A connected socket reveals the local IP the OS routes through, without sending anything.
    // The probe socket stays unconnected: BSDs refuse to reconnect a UDP socket.
    let route = UdpSocket::bind(unspecified).await?;
    route.connect(server).await?;
    let socket = UdpSocket::bind(unspecified).await?;
    let local = SocketAddr::new(route.local_addr()?.ip(), socket.local_addr()?.port());
    let (answer, rtt) = ask(&socket, server).await?;

    let second = second
        .or(answer.other.map(|other| {
            // A wildcard-bound server names no usable IP; its alternate shares the server's.
            let ip = if other.ip().is_unspecified() {
                server.ip()
            } else {
                other.ip()
            };
            SocketAddr::new(ip, other.port())
        }))
        .filter(|second| *second != server && second.is_ipv4() == server.is_ipv4());
    let second_mapped = match second {
        Some(second) => ask(&socket, second).await.ok().map(|(answer, _)| answer.mapped),
        None => None,
    };
    Ok(Report {
        local,
        mapped: answer.mapped,
        rtt,
        second,
        second_mapped,
        nat: classify(local, answer.mapped, second_mapped),
    })
}

// Retransmit like RFC 8489's default, shortened: 0, 0.5 and 1.5 s, giving up at 3 s.
async fn ask(socket: &UdpSocket, target: SocketAddr) -> io::Result<(Answer, Duration)> {
    let transaction = transaction_id()?;
    let request = encode_request(&transaction);
    let started = Instant::now();
    let mut buffer = [0; 1500];
    for wait in [500, 1000, 1500] {
        // Some systems report an ICMP error from an earlier attempt on the next send.
        if let Err(error) = socket.send_to(&request, target).await
            && !icmp_report(&error)
        {
            return Err(error);
        }
        let deadline = tokio::time::Instant::now() + Duration::from_millis(wait);
        loop {
            match tokio::time::timeout_at(deadline, socket.recv_from(&mut buffer)).await {
                Err(_) => break,
                Ok(Err(error)) if icmp_report(&error) => continue,
                Ok(Err(error)) => return Err(error),
                Ok(Ok((size, source))) => {
                    if source != target {
                        continue;
                    }
                    if let Some(answer) = parse_response(&buffer[..size], &transaction) {
                        return Ok((answer, started.elapsed()));
                    }
                }
            }
        }
    }
    Err(io::Error::new(io::ErrorKind::TimedOut, "no STUN response"))
}

#[cfg(test)]
mod tests {
    use super::*;

    const TRANSACTION: TransactionId = [1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12];

    #[test]
    fn responses_round_trip_ipv4_and_ipv6() {
        for (mapped, other) in [
            ("203.0.113.5:40001", Some("198.51.100.1:3479")),
            ("[2001:db8::5]:40001", None),
            ("[2001:db8::5]:1", Some("[::]:3479")),
        ] {
            let mapped: SocketAddr = mapped.parse().unwrap();
            let other = other.map(|other| other.parse().unwrap());
            let packet = encode_response(&TRANSACTION, mapped, other);
            assert_eq!(packet.len() % 4, 0);
            assert_eq!(parse_response(&packet, &TRANSACTION), Some(Answer { mapped, other }));
            assert_eq!(parse_response(&packet, &[0; 12]), None);
        }
    }

    #[test]
    fn xor_mapped_address_matches_rfc_5769_vectors() {
        // RFC 5769 section 2.2: 192.0.2.1:32853 for this transaction ID.
        let transaction = [0xb7, 0xe7, 0xa7, 0x01, 0xbc, 0x34, 0xd6, 0x86, 0xfa, 0x87, 0xdf, 0xae];
        let value = [0x00, 0x01, 0xa1, 0x47, 0xe1, 0x12, 0xa6, 0x43];
        assert_eq!(
            parse_address(&value, Some(&transaction)),
            Some("192.0.2.1:32853".parse().unwrap())
        );
        assert_eq!(address("192.0.2.1:32853".parse().unwrap(), Some(&transaction)), value);
    }

    #[test]
    fn only_well_formed_binding_requests_are_answered() {
        let request = encode_request(&TRANSACTION);
        assert_eq!(parse_request(&request), Some(TRANSACTION));
        let mut with_attribute = request.to_vec();
        with_attribute[3] = 8;
        with_attribute.extend_from_slice(&[0x80, 0x22, 0, 4, b'x', b'c', b'o', b'n']);
        assert_eq!(parse_request(&with_attribute), Some(TRANSACTION));

        let mut wrong_cookie = request;
        wrong_cookie[4] ^= 1;
        let mut response_type = request;
        response_type[1] = 0x01;
        response_type[0] = 0x01;
        let mut wrong_length = request;
        wrong_length[3] = 4;
        let mut channel_data = request;
        channel_data[0] = 0x40;
        for packet in [
            &wrong_cookie[..],
            &response_type[..],
            &wrong_length[..],
            &channel_data[..],
            &request[..19],
        ] {
            assert_eq!(parse_request(packet), None);
        }
    }

    #[test]
    fn classification_compares_the_two_answers() {
        let local: SocketAddr = "192.168.1.10:50000".parse().unwrap();
        let mapped: SocketAddr = "203.0.113.5:40001".parse().unwrap();
        assert_eq!(classify(local, local, None), Nat::None);
        assert_eq!(classify(local, mapped, Some(mapped)), Nat::EndpointIndependent);
        assert_eq!(
            classify(local, mapped, Some("203.0.113.5:40002".parse().unwrap())),
            Nat::EndpointDependent
        );
        assert_eq!(classify(local, mapped, None), Nat::Unknown);
        let rewritten: SocketAddr = "192.168.1.10:40001".parse().unwrap();
        assert_eq!(classify(local, rewritten, None), Nat::Unknown);
    }

    fn answer(socket: UdpSocket, other: Option<SocketAddr>) {
        tokio::spawn(async move {
            let mut buffer = [0; 1500];
            while let Ok((size, source)) = socket.recv_from(&mut buffer).await {
                if let Some(transaction) = parse_request(&buffer[..size]) {
                    let _ = socket
                        .send_to(&encode_response(&transaction, source, other), source)
                        .await;
                }
            }
        });
    }

    async fn server() -> (UdpSocket, SocketAddr) {
        let socket = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let address = socket.local_addr().unwrap();
        (socket, address)
    }

    #[tokio::test]
    async fn probe_compares_two_answers() {
        let ((primary, first), (alternate, second)) = (server().await, server().await);
        answer(primary, Some(second));
        answer(alternate, Some(first));
        let report = probe(first, None).await.unwrap();
        assert_eq!(report.mapped, report.local);
        assert_eq!(report.second, Some(second));
        assert_eq!(report.second_mapped, Some(report.local));
        assert_eq!(report.nat, Nat::None);

        let ((one, first), (two, second)) = (server().await, server().await);
        answer(one, None);
        answer(two, None);
        let report = probe(first, None).await.unwrap();
        assert_eq!((report.second, report.second_mapped), (None, None));
        let report = probe(first, Some(second)).await.unwrap();
        assert_eq!(report.second_mapped, Some(report.local));
        assert_eq!(report.nat, Nat::None);

        let (mixed, address) = server().await;
        answer(mixed, Some("[::1]:3479".parse().unwrap()));
        let report = probe(address, None).await.unwrap();
        assert_eq!((report.second, report.second_mapped), (None, None));
    }

    #[tokio::test]
    async fn probe_times_out_without_a_server() {
        let silent = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let error = probe(silent.local_addr().unwrap(), None).await.unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::TimedOut);
    }
}
