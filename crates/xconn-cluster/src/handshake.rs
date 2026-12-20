//! Link handshake: both sides prove they know the cluster secret before any state is shared.
//!
//! ```text
//! dialer (lower node ID)                  acceptor
//!   MAGIC, Hello(nonce A)          →
//!                                  ←      MAGIC, Welcome(nonce B, mac = HMAC(secret, "welcome" ‖ T))
//!   Auth(mac = HMAC(secret, "auth" ‖ T)) →
//! ```
//!
//! `T` covers both nonces, the cluster name and each side's node ID, incarnation, features and
//! frame limit, so none of them can be changed in transit. The acceptor proves itself first. The
//! secret never goes on the wire. The handshake proves who is on the other end only when the link
//! starts: on networks that are not trusted, run the link inside TLS. The cluster name and each
//! node's ID, incarnation and features are not secret: an acceptor shows them to any peer that
//! sends a `Hello` with the right cluster name.
use crate::wire::{self, Frame, GoodbyeReason, MAC_LEN, MAGIC, MAX_NODE, NONCE_LEN};
use hmac::{Hmac, KeyInit, Mac};
use sha2::Sha256;
use std::{fmt, time::Duration};
use zeroize::Zeroizing;

/// Time the caller should allow for the whole handshake before closing the socket.
pub const TIMEOUT: Duration = Duration::from_secs(5);
/// Largest frame accepted before the peer is authenticated.
pub const MAX_FRAME: usize = 512;
pub const MAX_CLUSTER_NAME: usize = 255;
pub const MIN_SECRET: usize = 32;
/// Smallest frame limit a node may announce.
pub const MIN_MAX_FRAME: u64 = 64 * 1024;

const WELCOME_LABEL: &[u8] = b"xconn-cluster/1 welcome";
const AUTH_LABEL: &[u8] = b"xconn-cluster/1 auth";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Error {
    Wire(wire::Error),
    /// The peer did not start with `XCL`.
    Magic,
    /// The peer speaks another protocol version.
    Version(u8),
    /// A frame that is not the next handshake step.
    Unexpected,
    /// The peer belongs to another cluster.
    Cluster,
    /// The peer's MAC is wrong: it does not know the secret, or a field was changed in transit.
    Mac,
    /// The peer has this node's ID, or broke the rule that the lower node ID dials.
    Node(u16),
    /// The peer announced a frame limit below [`MIN_MAX_FRAME`].
    MaxFrame(u64),
    Goodbye(GoodbyeReason),
    /// The local configuration holds the named invalid value.
    Config(&'static str),
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Error::Wire(err) => err.fmt(f),
            Error::Magic => f.write_str("peer is not a cluster node"),
            Error::Version(version) => write!(f, "unsupported protocol version {version}"),
            Error::Unexpected => f.write_str("unexpected frame during the handshake"),
            Error::Cluster => f.write_str("peer belongs to another cluster"),
            Error::Mac => f.write_str("authentication failed"),
            Error::Node(node) => write!(f, "node ID {node} is not allowed on this link"),
            Error::MaxFrame(max) => write!(f, "frame limit {max} is too small"),
            Error::Goodbye(reason) => write!(f, "peer left: {reason:?}"),
            Error::Config(field) => write!(f, "invalid {field}"),
        }
    }
}

impl std::error::Error for Error {}

impl From<wire::Error> for Error {
    fn from(err: wire::Error) -> Self {
        Error::Wire(err)
    }
}

/// This node's side of every link.
pub struct Local {
    node: u16,
    incarnation: u64,
    cluster: String,
    /// Cleared on drop.
    secret: Zeroizing<Vec<u8>>,
    features: u64,
    max_frame: u64,
}

impl Local {
    /// `incarnation` must change on every start, `secret` must be random.
    pub fn new(
        node: u16,
        incarnation: u64,
        cluster: String,
        secret: Vec<u8>,
        features: u64,
        max_frame: u64,
    ) -> Result<Self, Error> {
        // Wrapped first, so the secret is cleared on the error paths too.
        let secret = Zeroizing::new(secret);
        if !(1..=MAX_NODE).contains(&node) {
            return Err(Error::Config("node ID"));
        }
        if cluster.is_empty() || cluster.len() > MAX_CLUSTER_NAME {
            return Err(Error::Config("cluster name"));
        }
        if secret.len() < MIN_SECRET {
            return Err(Error::Config("secret"));
        }
        if max_frame < MIN_MAX_FRAME {
            return Err(Error::Config("frame limit"));
        }
        Ok(Local {
            node,
            incarnation,
            cluster,
            secret,
            features,
            max_frame,
        })
    }

    fn side(&self) -> Peer {
        Peer {
            node: self.node,
            incarnation: self.incarnation,
            features: self.features,
            max_frame: self.max_frame,
        }
    }
}

impl fmt::Debug for Local {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Local")
            .field("node", &self.node)
            .field("incarnation", &self.incarnation)
            .field("cluster", &self.cluster)
            .field("features", &self.features)
            .field("max_frame", &self.max_frame)
            .finish_non_exhaustive()
    }
}

/// The authenticated node on the other end.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Peer {
    pub node: u16,
    pub incarnation: u64,
    /// Feature bits the peer announced. Use only those both sides announced.
    pub features: u64,
    /// The largest frame the peer accepts, so the largest this side may send.
    pub max_frame: u64,
}

/// What one call to [`Handshake::receive`] did.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Progress {
    /// Bytes taken from the input. Bytes after a finished handshake are left for the link.
    pub used: usize,
    /// Set once the peer is authenticated.
    pub peer: Option<Peer>,
}

enum Step {
    /// The dialer waits for `Welcome`, from `expect` when set.
    Welcome {
        expect: Option<u16>,
    },
    Hello,
    Auth {
        dialer: Peer,
        nonce: [u8; NONCE_LEN],
    },
    Done(Peer),
    /// Every later call returns this error again.
    Failed(Error),
}

/// One side of a handshake. After an error the caller closes the socket without telling the peer
/// why.
pub struct Handshake<'a> {
    local: &'a Local,
    nonce: [u8; NONCE_LEN],
    magic: bool,
    step: Step,
}

impl<'a> Handshake<'a> {
    /// Start as the dialer and append the opening bytes to `out`. `expect` is the node ID this
    /// address belongs to, when known: any other node fails with [`Error::Node`]. Without it,
    /// check [`Progress::peer`] before filing the link. `nonce` must be fresh random bytes.
    pub fn dial(local: &'a Local, expect: Option<u16>, nonce: [u8; NONCE_LEN], out: &mut Vec<u8>) -> Self {
        out.extend_from_slice(&MAGIC);
        let hello = Frame::Hello {
            node: local.node,
            incarnation: local.incarnation,
            cluster: &local.cluster,
            nonce,
            features: local.features,
            max_frame: local.max_frame,
        };
        wire::encode(&hello, out).expect("Local holds valid values");
        Handshake {
            local,
            nonce,
            magic: false,
            step: Step::Welcome { expect },
        }
    }

    /// Start as the acceptor. It sends nothing until the dialer's `Hello` arrives. `nonce` must be
    /// fresh random bytes.
    pub fn accept(local: &'a Local, nonce: [u8; NONCE_LEN]) -> Self {
        Handshake {
            local,
            nonce,
            magic: false,
            step: Step::Hello,
        }
    }

    /// Take bytes from the peer, appending any reply to `out`. Input that ends inside a frame is
    /// not taken: pass it again with more bytes.
    pub fn receive(&mut self, input: &[u8], out: &mut Vec<u8>) -> Result<Progress, Error> {
        if let Step::Failed(err) = self.step {
            return Err(err);
        }
        self.read(input, out).inspect_err(|err| self.step = Step::Failed(*err))
    }

    fn read(&mut self, input: &[u8], out: &mut Vec<u8>) -> Result<Progress, Error> {
        let mut used = 0;
        if !self.magic {
            let Some(magic) = input.get(..MAGIC.len()) else {
                return Ok(Progress { used, peer: None });
            };
            if magic[..3] != MAGIC[..3] {
                return Err(Error::Magic);
            }
            if magic[3] != MAGIC[3] {
                return Err(Error::Version(magic[3]));
            }
            self.magic = true;
            used = MAGIC.len();
        }
        while !matches!(self.step, Step::Done(_)) {
            let Some((frame, len)) = wire::decode(&input[used..], MAX_FRAME)? else {
                break;
            };
            used += len;
            self.step(frame, out)?;
        }
        Ok(Progress {
            used,
            peer: self.peer(),
        })
    }

    /// The authenticated peer, once the handshake is done.
    pub fn peer(&self) -> Option<Peer> {
        match self.step {
            Step::Done(peer) => Some(peer),
            _ => None,
        }
    }

    fn step(&mut self, frame: Frame<'_>, out: &mut Vec<u8>) -> Result<(), Error> {
        let local = self.local;
        self.step = match (&self.step, frame) {
            (_, Frame::Goodbye { reason }) => return Err(Error::Goodbye(reason)),
            (
                Step::Hello,
                Frame::Hello {
                    node,
                    incarnation,
                    cluster,
                    nonce,
                    features,
                    max_frame,
                },
            ) => {
                if cluster != local.cluster {
                    return Err(Error::Cluster);
                }
                if node >= local.node {
                    return Err(Error::Node(node));
                }
                let dialer = peer(node, incarnation, features, max_frame)?;
                let transcript = Transcript {
                    cluster: &local.cluster,
                    dialer: (&dialer, &nonce),
                    acceptor: (&local.side(), &self.nonce),
                };
                out.extend_from_slice(&MAGIC);
                let welcome = Frame::Welcome {
                    node: local.node,
                    incarnation: local.incarnation,
                    nonce: self.nonce,
                    mac: transcript
                        .hmac(&local.secret, WELCOME_LABEL)
                        .finalize()
                        .into_bytes()
                        .into(),
                    features: local.features,
                    max_frame: local.max_frame,
                };
                wire::encode(&welcome, out).expect("Local holds valid values");
                Step::Auth { dialer, nonce }
            }
            (
                Step::Welcome { expect },
                Frame::Welcome {
                    node,
                    incarnation,
                    nonce,
                    mac,
                    features,
                    max_frame,
                },
            ) => {
                if node <= local.node || expect.is_some_and(|expect| expect != node) {
                    return Err(Error::Node(node));
                }
                let acceptor = peer(node, incarnation, features, max_frame)?;
                let transcript = Transcript {
                    cluster: &local.cluster,
                    dialer: (&local.side(), &self.nonce),
                    acceptor: (&acceptor, &nonce),
                };
                verify(&transcript, &local.secret, WELCOME_LABEL, &mac)?;
                let auth = Frame::Auth {
                    mac: transcript
                        .hmac(&local.secret, AUTH_LABEL)
                        .finalize()
                        .into_bytes()
                        .into(),
                };
                wire::encode(&auth, out).expect("MAC frames are valid");
                Step::Done(acceptor)
            }
            (Step::Auth { dialer, nonce }, Frame::Auth { mac }) => {
                let transcript = Transcript {
                    cluster: &local.cluster,
                    dialer: (dialer, nonce),
                    acceptor: (&local.side(), &self.nonce),
                };
                verify(&transcript, &local.secret, AUTH_LABEL, &mac)?;
                Step::Done(*dialer)
            }
            _ => return Err(Error::Unexpected),
        };
        Ok(())
    }
}

fn peer(node: u16, incarnation: u64, features: u64, max_frame: u64) -> Result<Peer, Error> {
    if max_frame < MIN_MAX_FRAME {
        return Err(Error::MaxFrame(max_frame));
    }
    Ok(Peer {
        node,
        incarnation,
        features,
        max_frame,
    })
}

fn verify(transcript: &Transcript<'_>, secret: &[u8], label: &[u8], mac: &[u8; MAC_LEN]) -> Result<(), Error> {
    // Constant time.
    transcript.hmac(secret, label).verify_slice(mac).map_err(|_| Error::Mac)
}

/// Everything both MACs cover, each field at a fixed width.
struct Transcript<'a> {
    cluster: &'a str,
    dialer: (&'a Peer, &'a [u8; NONCE_LEN]),
    acceptor: (&'a Peer, &'a [u8; NONCE_LEN]),
}

impl Transcript<'_> {
    fn hmac(&self, secret: &[u8], label: &[u8]) -> Hmac<Sha256> {
        let mut mac = Hmac::<Sha256>::new_from_slice(secret).expect("HMAC takes keys of any length");
        mac.update(label);
        mac.update(&[self.cluster.len() as u8]);
        mac.update(self.cluster.as_bytes());
        for (side, nonce) in [self.dialer, self.acceptor] {
            mac.update(nonce);
            mac.update(&side.node.to_be_bytes());
            mac.update(&side.incarnation.to_be_bytes());
            mac.update(&side.features.to_be_bytes());
            mac.update(&side.max_frame.to_be_bytes());
        }
        mac
    }
}
