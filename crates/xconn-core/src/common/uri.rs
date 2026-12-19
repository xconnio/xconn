//! The parts of a connection URI that the transports use.
use crate::Error;

/// A URI of the form `scheme://host[:port][/path]`, or `scheme:///path` for Unix sockets.
pub(crate) struct Uri<'a> {
    pub(crate) scheme: &'a str,
    host: &'a str,
    pub(crate) port: Option<u16>,
    #[cfg_attr(not(unix), allow(dead_code))]
    pub(crate) path: &'a str,
}

impl<'a> Uri<'a> {
    pub(crate) fn parse(uri: &'a str) -> Result<Self, Error> {
        let (scheme, rest) = uri
            .split_once("://")
            .ok_or_else(|| Error::new(format!("invalid URI: {uri}")))?;
        let rest = &rest[..rest.find(['?', '#']).unwrap_or(rest.len())];
        let (authority, path) = rest.split_at(rest.find('/').unwrap_or(rest.len()));
        let authority = authority.rsplit_once('@').map_or(authority, |(_, host)| host);
        let (host, port) = match authority.strip_prefix('[') {
            Some(bracketed) => {
                let (host, after) = bracketed
                    .split_once(']')
                    .ok_or_else(|| Error::new(format!("invalid URI: {uri}")))?;
                (host, after.strip_prefix(':'))
            }
            None => match authority.rsplit_once(':') {
                Some((host, port)) => (host, Some(port)),
                None => (authority, None),
            },
        };
        let port = port
            .map(|port| {
                port.parse()
                    .map_err(|_| Error::new(format!("invalid port in URI: {uri}")))
            })
            .transpose()?;
        Ok(Self {
            scheme,
            host,
            port,
            path,
        })
    }

    pub(crate) fn host(&self) -> Result<&'a str, Error> {
        if self.host.is_empty() {
            return Err(Error::new("missing host"));
        }
        Ok(self.host)
    }
}

#[cfg(test)]
mod tests {
    use super::Uri;

    #[test]
    fn parses_hosts_ports_and_paths() {
        let uri = Uri::parse("rs://127.0.0.1:8080").unwrap();
        assert_eq!(
            (uri.scheme, uri.host().unwrap(), uri.port, uri.path),
            ("rs", "127.0.0.1", Some(8080), "")
        );

        let uri = Uri::parse("tcp://[::1]:9000").unwrap();
        assert_eq!((uri.host().unwrap(), uri.port), ("::1", Some(9000)));

        let uri = Uri::parse("ws://user@example.com/ws?x=1").unwrap();
        assert_eq!((uri.host().unwrap(), uri.port, uri.path), ("example.com", None, "/ws"));

        let uri = Uri::parse("unix+rs:///tmp/xconn.sock").unwrap();
        assert_eq!((uri.scheme, uri.path), ("unix+rs", "/tmp/xconn.sock"));
        assert!(uri.host().is_err());
    }

    #[test]
    fn rejects_malformed_uris() {
        assert!(Uri::parse("localhost:8080").is_err());
        assert!(Uri::parse("rs://host:http").is_err());
        assert!(Uri::parse("rs://[::1:80").is_err());
    }
}
