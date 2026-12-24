pub mod anonymous;
pub mod authenticator;
#[cfg(feature = "cryptosign")]
pub mod cryptosign;
#[cfg(feature = "router")]
pub mod server;
pub mod ticket;
#[cfg(feature = "wampcra")]
pub mod wampcra;

#[cfg(all(feature = "std", any(feature = "router", feature = "wampcra")))]
/// Current UTC timestamp in WAMP-CRA's millisecond format.
pub fn utcnow() -> String {
    let format =
        time::macros::format_description!("[year]-[month]-[day]T[hour]:[minute]:[second].[subsecond digits:3]Z");
    time::OffsetDateTime::from(std::time::SystemTime::now())
        .format(format)
        .expect("a UTC timestamp always formats")
}
