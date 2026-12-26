//! A node's links, and the share of each its Bulk scans' answers take on the wire
//! ([F147](../../../docs/src/features/scan-link-pace.md),
//! [F177](../../../docs/src/features/latency-levels-at-a-link.md))
//!
//! A scan of archived rows is paced by its device ([F119](../../../docs/src/features/scan-pacing.md),
//! [F128](../../../docs/src/features/device-time-pace.md)); a resident row is read from memory, and
//! before this nothing paced it, so a scan of a resident table went as fast as its client's link
//! carried it and every other answer on that link waited behind it
//! ([item 390](../../../docs/src/appendix/resolved/resident-scan-fills-the-link.md)). Here a node
//! reads, once at its start, every interface its connections may leave by and the speed each
//! reports, and gives the scans' answers leaving by a link a share of that speed together: the
//! link's rate is shared out among the connections writing a scan's answer on it, and the kernel
//! paces each of them to its part (`SO_MAX_PACING_RATE`), so their packets leave spaced rather than
//! in bursts that fill the link's queue.
//!
//! Since [F177](../../../docs/src/features/latency-levels-at-a-link.md) only a Bulk scan's answers are paced,
//! and a paced connection's packets carry bulk's priority to its host's queueing discipline
//! (`SO_PRIORITY`); a Standard or Critical scan's answers go at the link's speed, as every other answer
//! does.
//!
//! A loopback connection shares no wire and is never paced, and nor is one whose peer is one of
//! this host's own addresses, which the kernel carries over loopback whatever address it reached
//! ([item 423](../../../docs/src/appendix/resolved/own-host-scans-unpaced.md)). A link is taken at
//! the speed its interface reports, at most the speed the config names; one whose interface reports
//! none at the named speed, or a gigabit (F177).
//!
//! **Only a connection's own write relay touches its socket**: a descriptor is reused once it is
//! closed, so a pace set from anywhere else could land on another connection or a file.

use std::ffi::CStr;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr};
use std::os::fd::RawFd;
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicU64, Ordering};
use std::sync::Arc;

use tracing::{event, Level};

use crate::server::conf::{LinkSpeed, Share, ASSUMED_LINK_SPEED};
use crate::shared::protocol::scan::SCAN_DATA_FRAME_BYTES;

/// The longest name the kernel gives an interface, its `IFNAMSIZ` less the terminating zero
const INTERFACE_NAME_MAX: usize = 15;

/// Where a link's speed came from
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SpeedFrom {
    /// Its interface reported it
    Interface,
    /// The config named it, `networking.link_speed`: its interface reported none, or more (F177)
    Named,
    /// Neither: it is taken at [`ASSUMED_LINK_SPEED`]
    Assumed,
}

/// One link a node's connections leave by, and what its scans' answers take of it together
#[derive(Debug)]
pub struct LinkPace {
    /// The interface's name, as the kernel gives it, or `unknown` for an address no interface held
    name: String,
    /// Its speed
    speed: LinkSpeed,
    /// Where its speed came from
    from: SpeedFrom,
    /// The bytes a second every scan answer leaving by it takes together, at least one
    rate: u64,
    /// The connections now writing a scan's answer on it
    streaming: AtomicU32,
    /// The connections paced on it since the node started
    paced: AtomicU64,
    /// The times a connection's pace was set on it
    rates_set: AtomicU64,
}

impl LinkPace {
    /// A link at a speed, its scans' answers given a share of it
    ///
    /// # Arguments
    ///
    /// * `name` - The interface's name
    /// * `speed` - Its speed
    /// * `from` - Where its speed came from
    /// * `share` - The share of it every scan answer leaving by it takes together
    #[must_use]
    pub fn new(name: impl Into<String>, speed: LinkSpeed, from: SpeedFrom, share: Share) -> Self {
        LinkPace {
            name: name.into(),
            speed,
            from,
            // a share of a slow link still sends something, so a scan on it always ends
            rate: share.of(speed.bytes()).max(1),
            streaming: AtomicU32::new(0),
            paced: AtomicU64::new(0),
            rates_set: AtomicU64::new(0),
        }
    }

    /// The interface's name
    #[must_use]
    pub fn name(&self) -> &str {
        &self.name
    }

    /// Its speed
    #[must_use]
    pub fn speed(&self) -> LinkSpeed {
        self.speed
    }

    /// Where its speed came from
    #[must_use]
    pub fn speed_from(&self) -> SpeedFrom {
        self.from
    }

    /// The bytes a second every scan answer leaving by it takes together
    #[must_use]
    pub fn rate(&self) -> u64 {
        self.rate
    }

    /// The connections now writing a scan's answer on it
    #[must_use]
    pub fn streaming(&self) -> u32 {
        self.streaming.load(Ordering::Acquire)
    }

    /// The connections paced on it since the node started
    #[must_use]
    pub fn paced(&self) -> u64 {
        self.paced.load(Ordering::Relaxed)
    }

    /// The times a connection's pace was set on it
    #[must_use]
    pub fn rates_set(&self) -> u64 {
        self.rates_set.load(Ordering::Relaxed)
    }

    /// The bytes a second each connection writing a scan's answer on it now takes: the link's
    /// rate shared out among them, at least one
    #[must_use]
    pub fn rate_each(&self) -> u64 {
        // a connection asking before it is counted is one of them
        let streaming = u64::from(self.streaming().max(1));
        (self.rate / streaming).max(1)
    }

    /// Count a connection among those writing a scan's answer on this link, until the guard is
    /// dropped
    #[must_use]
    pub fn stream(self: &Arc<Self>) -> Streaming {
        self.streaming.fetch_add(1, Ordering::AcqRel);
        Streaming { link: self.clone() }
    }
}

/// A connection counted among those writing a scan's answer on a link, which dropping it uncounts
///
/// A guard, never a pair of calls, so a connection that ends mid answer, its relay cancelled, is
/// uncounted all the same.
#[derive(Debug)]
pub struct Streaming {
    /// The link it is counted on
    link: Arc<LinkPace>,
}

impl Drop for Streaming {
    /// Uncount the connection
    fn drop(&mut self) {
        self.link.streaming.fetch_sub(1, Ordering::AcqRel);
    }
}

/// One address of an interface, as a node found it at its start
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Interface {
    /// The interface's name, an alias's label (`eth0:1`) among them
    pub name: String,
    /// The address
    pub address: IpAddr,
    /// Whether the interface is loopback
    pub loopback: bool,
}

/// Every link a node's connections leave by, read once at its start
#[derive(Debug, Default)]
pub struct Links {
    /// Every local address and its link, none for one whose answers no link paces
    by_address: Vec<(IpAddr, Option<Arc<LinkPace>>)>,
    /// The link of an address no interface held at the start, none when nothing is paced
    unknown: Option<Arc<LinkPace>>,
    /// Loopback's link, which a connection between two of this host's addresses rides: none
    /// unless a test paces loopback
    loopback: Option<Arc<LinkPace>>,
    /// Every link, each once
    links: Vec<Arc<LinkPace>>,
}

impl Links {
    /// Read the host's interfaces and their speeds now, and give the Bulk scans' answers on each a
    /// share of it; none paced when there is no share
    ///
    /// # Arguments
    ///
    /// * `share` - The share of each link's speed every Bulk scan answer leaving by it takes together
    /// * `named` - The most every link but loopback is taken to carry, if the config names it (F177)
    #[must_use]
    pub fn read(share: Option<Share>, named: Option<LinkSpeed>) -> Links {
        // no share is no pace on any link
        let Some(share) = share else {
            event!(Level::INFO, msg = "a Bulk scan's answers are paced on no link: levels.bulk.link_share is null");
            return Links::default();
        };
        // every address an interface holds, none if the host will not say, every one then unknown
        let interfaces = interfaces().unwrap_or_else(|error| {
            event!(
                Level::WARN,
                msg = "the host's interfaces could not be read, so every link is taken at the assumed speed",
                ?error
            );
            Vec::new()
        });
        let links = Links::of(&interfaces, share, named, crate::server::faults::loopback_paced(), speed_of);
        // what each link gives its scans, said once at the start
        for link in &links.links {
            event!(
                Level::INFO,
                msg = "a Bulk scan's answers leaving by this link take a share of it together",
                link = link.name(),
                speed = %link.speed(),
                from = ?link.speed_from(),
                %share,
                bytes_a_second = link.rate()
            );
        }
        links
    }

    /// Links from the interfaces found, each interface's speed read by `speed_of` and held to at most
    /// the named speed (F177)
    ///
    /// # Arguments
    ///
    /// * `interfaces` - Every address an interface holds
    /// * `share` - The share of each link's speed every Bulk scan answer leaving by it takes together
    /// * `named` - The most every link but loopback is taken to carry, if the config names it
    /// * `loopback_paced` - Whether loopback is a link too, for a test
    /// * `speed_of` - Reads an interface's speed by its name, none where it reports none
    #[must_use]
    pub fn of(
        interfaces: &[Interface],
        share: Share,
        named: Option<LinkSpeed>,
        loopback_paced: bool,
        speed_of: impl Fn(&str) -> Option<LinkSpeed>,
    ) -> Links {
        // the speed of a link no interface reports, or of loopback when a test paces it
        let fallback = || match named {
            Some(speed) => (speed, SpeedFrom::Named),
            None => (ASSUMED_LINK_SPEED, SpeedFrom::Assumed),
        };
        let mut links = Links::default();
        for interface in interfaces {
            // an alias's label names its device's link, as the kernel's files do
            let device = interface.name.split(':').next().unwrap_or(&interface.name);
            let link = if interface.loopback && !loopback_paced {
                // loopback shares no wire with anything
                None
            } else if let Some(link) = links.links.iter().find(|link| link.name == device) {
                // a device's addresses share its link
                Some(link.clone())
            } else {
                // read from the interface and held to the named speed, so a named speed set too high
                // never unpaces a link; named or assumed where it reports none; loopback is never read (F177)
                let (speed, from) = if interface.loopback {
                    fallback()
                } else {
                    capped(speed_of(device), named)
                };
                let link = Arc::new(LinkPace::new(device, speed, from, share));
                links.links.push(link.clone());
                Some(link)
            };
            // loopback's link is the one a connection between two of the host's addresses rides
            if interface.loopback {
                links.loopback = link.clone();
            }
            links.by_address.push((interface.address.to_canonical(), link));
        }
        // and an address no interface held, met on a connection later, at the fallback's speed
        let (speed, from) = fallback();
        let unknown = Arc::new(LinkPace::new("unknown", speed, from, share));
        links.links.push(unknown.clone());
        links.unknown = Some(unknown);
        links
    }

    /// The link a connection leaves by, by its local address; none for one whose answers no link
    /// paces
    ///
    /// # Arguments
    ///
    /// * `address` - The connection's local address
    #[must_use]
    pub fn of_address(&self, address: IpAddr) -> Option<Arc<LinkPace>> {
        // a v4 connection on a v6 listener names its address mapped
        let address = address.to_canonical();
        match self.by_address.iter().find(|(held, _)| *held == address) {
            Some((_, link)) => link.clone(),
            None => self.unknown.clone(),
        }
    }

    /// Whether an interface of this host held an address at the start
    ///
    /// # Arguments
    ///
    /// * `address` - The address
    #[must_use]
    pub fn holds(&self, address: IpAddr) -> bool {
        // a v4 address on a v6 socket is named mapped
        let address = address.to_canonical();
        self.by_address.iter().any(|(held, _)| *held == address)
    }

    /// The link a connection leaves by, by both its ends: loopback's when its peer is one of this
    /// host's own addresses, since the kernel carries a connection between two of them over
    /// loopback whichever address it reached, and its local address's otherwise; none for one
    /// whose answers no link paces
    /// ([item 423](../../../docs/src/appendix/resolved/own-host-scans-unpaced.md))
    ///
    /// # Arguments
    ///
    /// * `local` - The connection's local address
    /// * `peer` - Its peer's address, if its socket said
    #[must_use]
    pub fn of_connection(&self, local: IpAddr, peer: Option<IpAddr>) -> Option<Arc<LinkPace>> {
        // a client on this host rides loopback, whatever address of the host it reached
        if peer.is_some_and(|peer| self.holds(peer)) {
            return self.loopback.clone();
        }
        // anything else leaves by the link of the address it reached
        self.of_address(local)
    }

    /// Every link, each once
    #[must_use]
    pub fn all(&self) -> &[Arc<LinkPace>] {
        &self.links
    }
}

/// A link's speed from what its interface reports and what the config names: the lesser of the two,
/// the named where its interface reports none, and [`ASSUMED_LINK_SPEED`] where neither says
/// ([F177](../../../docs/src/features/latency-levels-at-a-link.md))
///
/// A named speed is a cap, never a stand in: one set past a link's reading leaves the link at its
/// reading, so Bulk's share is never of a speed the link does not have.
///
/// # Arguments
///
/// * `read` - What its interface reports, if anything
/// * `named` - The most the config says any link carries, if it names one
fn capped(read: Option<LinkSpeed>, named: Option<LinkSpeed>) -> (LinkSpeed, SpeedFrom) {
    match (read, named) {
        // the named speed only where it is the lower
        (Some(read), Some(named)) if named.bits() < read.bits() => (named, SpeedFrom::Named),
        (Some(read), _) => (read, SpeedFrom::Interface),
        // nothing read: the named speed, or the one assumed
        (None, Some(named)) => (named, SpeedFrom::Named),
        (None, None) => (ASSUMED_LINK_SPEED, SpeedFrom::Assumed),
    }
}

/// Whether a name is one an interface's file may be read under: a short word with no path in it
///
/// # Arguments
///
/// * `name` - The name
fn is_interface_name(name: &str) -> bool {
    // the kernel's names are at most fifteen bytes, and none is a path or a directory's alias
    !name.is_empty()
        && name.len() <= INTERFACE_NAME_MAX
        && name != "."
        && name != ".."
        && !name.bytes().any(|byte| byte == b'/' || byte == 0 || byte.is_ascii_whitespace())
}

/// An interface's speed from what its `speed` file holds, in megabits a second; none for none
/// (`-1` where its link is down or its driver reports none)
///
/// # Arguments
///
/// * `text` - The file's text
fn parse_speed(text: &str) -> Option<LinkSpeed> {
    let megabits: i64 = text.trim().parse().ok()?;
    (megabits > 0).then(|| LinkSpeed::from_megabits(megabits.unsigned_abs()))
}

/// An interface's speed as the kernel reports it, none where it reports none or its name could
/// not be an interface's
///
/// # Arguments
///
/// * `name` - The interface's name
fn speed_of(name: &str) -> Option<LinkSpeed> {
    // a name is joined to a path only once it is known to be a name and nothing more
    if !is_interface_name(name) {
        return None;
    }
    // loopback and a virtual interface read EINVAL or -1, which is none
    let text = std::fs::read_to_string(format!("/sys/class/net/{name}/speed")).ok()?;
    parse_speed(&text)
}

/// Every address an interface of the host holds, as `getifaddrs` lists them
///
/// # Errors
///
/// Fails as `getifaddrs` does.
fn interfaces() -> std::io::Result<Vec<Interface>> {
    let mut head: *mut libc::ifaddrs = std::ptr::null_mut();
    // SAFETY: getifaddrs writes a list it allocates into head, which freeifaddrs frees below
    if unsafe { libc::getifaddrs(&raw mut head) } != 0 {
        return Err(std::io::Error::last_os_error());
    }
    let mut found = Vec::new();
    let mut at = head;
    while !at.is_null() {
        // SAFETY: at is a node of the list getifaddrs made, alive until freeifaddrs
        let entry = unsafe { &*at };
        at = entry.ifa_next;
        // an entry with no address or no name is no link a connection leaves by
        if entry.ifa_addr.is_null() || entry.ifa_name.is_null() {
            continue;
        }
        // SAFETY: ifa_name is a terminated string the list owns
        let name = unsafe { CStr::from_ptr(entry.ifa_name) }.to_string_lossy().into_owned();
        // SAFETY: ifa_addr points at a sockaddr the list owns, whose family says its size
        let address = match i32::from(unsafe { (*entry.ifa_addr).sa_family }) {
            libc::AF_INET => {
                // SAFETY: an AF_INET address is a sockaddr_in
                let v4 = unsafe { std::ptr::read_unaligned(entry.ifa_addr.cast::<libc::sockaddr_in>()) };
                IpAddr::V4(Ipv4Addr::from(u32::from_be(v4.sin_addr.s_addr)))
            }
            libc::AF_INET6 => {
                // SAFETY: an AF_INET6 address is a sockaddr_in6
                let v6 = unsafe { std::ptr::read_unaligned(entry.ifa_addr.cast::<libc::sockaddr_in6>()) };
                IpAddr::V6(Ipv6Addr::from(v6.sin6_addr.s6_addr))
            }
            // a link layer or other address carries no connection
            _ => continue,
        };
        let loopback = entry.ifa_flags & (libc::IFF_LOOPBACK as libc::c_uint) != 0;
        found.push(Interface { name, address, loopback });
    }
    // SAFETY: head came from getifaddrs and nothing borrows from it past here
    unsafe { libc::freeifaddrs(head) };
    Ok(found)
}

/// A connection's local address, the one it leaves by
///
/// # Arguments
///
/// * `fd` - The connection's descriptor, open for as long as this runs
fn local_address_of(fd: RawFd) -> Option<IpAddr> {
    address_of(fd, End::Local)
}

/// A connection's peer's address
///
/// # Arguments
///
/// * `fd` - The connection's descriptor, open for as long as this runs
fn peer_address_of(fd: RawFd) -> Option<IpAddr> {
    address_of(fd, End::Peer)
}

/// Which end of a connection an address is read of
#[derive(Debug, Clone, Copy)]
enum End {
    /// This host's end, `getsockname`
    Local,
    /// The peer's, `getpeername`
    Peer,
}

/// The address of one end of a connection, none for a socket that is not an internet one
///
/// # Arguments
///
/// * `fd` - The connection's descriptor, open for as long as this runs
/// * `end` - Which end
fn address_of(fd: RawFd, end: End) -> Option<IpAddr> {
    // SAFETY: an all zero sockaddr_storage is a valid value to be written over
    let mut storage: libc::sockaddr_storage = unsafe { std::mem::zeroed() };
    let mut len = std::mem::size_of::<libc::sockaddr_storage>() as libc::socklen_t;
    // where the kernel writes the address, either end's
    let out = std::ptr::from_mut(&mut storage).cast();
    // SAFETY: the caller holds the descriptor open as a socket for this call, and the out
    // pointers are valid for the length passed
    let rc = unsafe {
        match end {
            End::Local => libc::getsockname(fd, out, &raw mut len),
            End::Peer => libc::getpeername(fd, out, &raw mut len),
        }
    };
    if rc != 0 {
        return None;
    }
    match i32::from(storage.ss_family) {
        libc::AF_INET => {
            // SAFETY: the kernel wrote an AF_INET address, a sockaddr_in
            let v4 = unsafe { std::ptr::read_unaligned(std::ptr::from_ref(&storage).cast::<libc::sockaddr_in>()) };
            Some(IpAddr::V4(Ipv4Addr::from(u32::from_be(v4.sin_addr.s_addr))))
        }
        libc::AF_INET6 => {
            // SAFETY: the kernel wrote an AF_INET6 address, a sockaddr_in6
            let v6 = unsafe { std::ptr::read_unaligned(std::ptr::from_ref(&storage).cast::<libc::sockaddr_in6>()) };
            Some(IpAddr::V6(Ipv6Addr::from(v6.sin6_addr.s6_addr)))
        }
        _ => None,
    }
}

/// What a connection's pace asks of its socket, so its rules are held without one
pub trait PaceSocket {
    /// The address the connection leaves by
    fn local_address(&self) -> Option<IpAddr>;

    /// The address of the connection's peer
    fn peer_address(&self) -> Option<IpAddr>;

    /// Pace it to at most a rate, or let it go
    ///
    /// # Arguments
    ///
    /// * `rate` - Bytes a second, or none for no bound
    ///
    /// # Errors
    ///
    /// Fails as the socket does.
    fn set_rate(&mut self, rate: Option<u64>) -> std::io::Result<()>;

    /// Its own bound on unsent bytes, zero while it takes its host's
    ///
    /// # Errors
    ///
    /// Fails as the socket does.
    fn unsent_bound(&self) -> std::io::Result<u32>;

    /// Bound its unsent bytes, zero for its host's
    ///
    /// # Arguments
    ///
    /// * `bytes` - The bound
    ///
    /// # Errors
    ///
    /// Fails as the socket does.
    fn set_unsent_bound(&mut self, bytes: u32) -> std::io::Result<()>;

    /// The priority its packets carry to its host's queueing discipline (F177)
    ///
    /// # Errors
    ///
    /// Fails as the socket does.
    fn priority(&self) -> std::io::Result<u32>;

    /// Give its packets a priority to its host's queueing discipline (F177)
    ///
    /// # Arguments
    ///
    /// * `priority` - The priority
    ///
    /// # Errors
    ///
    /// Fails as the socket does.
    fn set_priority(&mut self, priority: u32) -> std::io::Result<()>;
}

/// A client connection's socket, by its descriptor, which its relays hold open
#[derive(Debug, Clone, Copy)]
pub struct FdSocket(pub RawFd);

impl PaceSocket for FdSocket {
    /// The address it leaves by
    fn local_address(&self) -> Option<IpAddr> {
        local_address_of(self.0)
    }

    /// Its peer's address
    fn peer_address(&self) -> Option<IpAddr> {
        peer_address_of(self.0)
    }

    /// Pace it with `SO_MAX_PACING_RATE`
    fn set_rate(&mut self, rate: Option<u64>) -> std::io::Result<()> {
        crate::shared::sockets::set_pacing_rate_of(self.0, rate)
    }

    /// Read its `TCP_NOTSENT_LOWAT`
    fn unsent_bound(&self) -> std::io::Result<u32> {
        crate::shared::sockets::unsent_bound_of(self.0)
    }

    /// Set its `TCP_NOTSENT_LOWAT`
    fn set_unsent_bound(&mut self, bytes: u32) -> std::io::Result<()> {
        crate::shared::sockets::set_unsent_bound_of(self.0, bytes)
    }

    /// Read its `SO_PRIORITY`
    fn priority(&self) -> std::io::Result<u32> {
        crate::shared::sockets::priority_of(self.0)
    }

    /// Set its `SO_PRIORITY`
    fn set_priority(&mut self, priority: u32) -> std::io::Result<()> {
        crate::shared::sockets::set_priority_of(self.0, priority)
    }
}

/// Whether this process has said a socket refused a scan's pace
static PACE_REFUSED_SAID: AtomicBool = AtomicBool::new(false);

/// Where a connection's link stands
#[derive(Debug)]
enum Link {
    /// Not looked up yet: a connection that never writes a scan's answer never looks
    Unresolved,
    /// Its answers are paced on no link: loopback, no share, or a socket that refused a pace
    Unpaced,
    /// Its link
    Paced(Arc<LinkPace>),
}

/// One client connection's pace on its link, owned by its write relay and touched by nothing else
///
/// The connection is paced to its part of its link's rate before every frame of a Bulk scan's
/// answer, the kernel asked only when that part changed, its packets given bulk's priority while it
/// is paced, and counted among its link's streaming connections until it owes no Bulk scan's answer.
/// A frame of any other stream, a Standard or Critical scan's, an object's or a long answer's, lets
/// the socket go again once it owes no Bulk scan's answer, its priority put back, so a connection that
/// carries both is paced only while a Bulk scan streams on it. A whole frame changes nothing
/// ([F177](../../../docs/src/features/latency-levels-at-a-link.md)).
#[derive(Debug)]
pub struct ConnPace<S: PaceSocket> {
    /// The connection's socket
    socket: S,
    /// The node's links, none when its scans' answers are paced on none
    links: Option<Arc<Links>>,
    /// Where its link stands
    link: Link,
    /// Its count among its link's streaming connections, while it owes a scan's answer
    streaming: Option<Streaming>,
    /// The rate its socket was last given, none while it is let go
    set: Option<u64>,
    /// The bound on unsent bytes its socket had before it was first paced, put back when it is let go
    kernels_unsent: Option<u32>,
    /// The priority its socket had before it was first paced, put back when it is let go; none while
    /// never read, or when the socket would not say, which leaves its priority alone (F177)
    kernels_priority: Option<u32>,
    /// Whether it was counted among its link's paced connections
    counted: bool,
    /// Whether it stood aside on its link, a scan's answer still owed, since its client took none of
    /// it for a while ([item 380](../../../docs/src/appendix/resolved/unread-scan-answers-bounded.md))
    aside: bool,
}

impl<S: PaceSocket> ConnPace<S> {
    /// A connection not paced yet
    ///
    /// # Arguments
    ///
    /// * `socket` - Its socket
    /// * `links` - The node's links, none when its scans' answers are paced on none
    #[must_use]
    pub fn new(socket: S, links: Option<Arc<Links>>) -> Self {
        ConnPace {
            socket,
            links,
            link: Link::Unresolved,
            streaming: None,
            set: None,
            kernels_unsent: None,
            kernels_priority: None,
            counted: false,
            aside: false,
        }
    }

    /// The connection's link, looked up the first time it writes a scan's answer
    fn resolve(&mut self) -> Option<Arc<LinkPace>> {
        if matches!(self.link, Link::Unresolved) {
            // its two ends name its link, a peer on this host loopback's; a node with no links
            // paces nothing (item 423)
            let found = self.links.as_ref().and_then(|links| {
                let local = self.socket.local_address()?;
                links.of_connection(local, self.socket.peer_address())
            });
            self.link = found.map_or(Link::Unpaced, Link::Paced);
        }
        match &self.link {
            Link::Paced(link) => Some(link.clone()),
            Link::Unresolved | Link::Unpaced => None,
        }
    }

    /// A socket refused a pace: the connection is paced on no link from now on, said once
    ///
    /// # Arguments
    ///
    /// * `error` - What the socket said
    fn refused(&mut self, error: &std::io::Error) {
        if !PACE_REFUSED_SAID.swap(true, Ordering::Relaxed) {
            event!(
                Level::WARN,
                msg = "a connection's socket refused a scan's pace, so its scans' answers go as fast as its link takes them",
                ?error
            );
        }
        self.link = Link::Unpaced;
        self.streaming = None;
    }

    /// Before a frame of a Bulk scan's answer is written: count the connection on its link and pace
    /// it to its part of the link's rate, the kernel asked only when that part changed, its packets
    /// given bulk's priority when it is first paced (F147, F177)
    pub fn before_bulk_frame(&mut self) {
        let Some(link) = self.resolve() else { return };
        // counted while it owes a Bulk scan's answer, so its link's rate is shared out among them
        if self.streaming.is_none() {
            self.streaming = Some(link.stream());
        }
        let rate = link.rate_each();
        if self.set == Some(rate) {
            return;
        }
        // whether it is first paced since it was let go, which its priority is lowered at
        let first = self.set.is_none();
        // first paced since it was let go: what the kernel holds unsent is bounded to about a
        // frame, so the rest of its answers wait where their draw holds them
        if first {
            if self.kernels_unsent.is_none() {
                match self.socket.unsent_bound() {
                    Ok(kernels) => self.kernels_unsent = Some(kernels),
                    Err(error) => return self.refused(&error),
                }
            }
            if let Err(error) = self.socket.set_unsent_bound(SCAN_DATA_FRAME_BYTES as u32) {
                return self.refused(&error);
            }
        }
        if let Err(error) = self.socket.set_rate(Some(rate)) {
            return self.refused(&error);
        }
        self.set = Some(rate);
        link.rates_set.fetch_add(1, Ordering::Relaxed);
        // paced, its packets carry bulk's priority to its host's queueing discipline, the one it had
        // read first so it is put back; a socket that will not say keeps its own, paced all the same (F177)
        if first {
            if self.kernels_priority.is_none() {
                self.kernels_priority = self.socket.priority().ok();
            }
            if self.kernels_priority.is_some() {
                let _ = self.socket.set_priority(crate::shared::sockets::BULK_PRIORITY);
            }
        }
        // and counted once among its link's paced connections
        if !self.counted {
            self.counted = true;
            link.paced.fetch_add(1, Ordering::Relaxed);
        }
    }

    /// Before a frame of any other stream is written, a Standard or Critical scan's among them: a
    /// connection that owes no Bulk scan's answer is let go, its unsent bound and priority put back,
    /// so an object's bytes and a Standard scan's are never held to Bulk's pace (F147, F177)
    pub fn before_other_frame(&mut self) {
        // nothing to let go, or a Bulk scan's answer still owed on it
        if self.set.is_none() || self.streaming.is_some() {
            return;
        }
        // a failure leaves it paced, slower and no less correct, and is tried again next frame
        if self.socket.set_rate(None).is_err() {
            return;
        }
        self.set = None;
        if let Some(kernels) = self.kernels_unsent {
            let _ = self.socket.set_unsent_bound(kernels);
        }
        // and its packets the priority they had before it was paced (F177)
        if let Some(kernels) = self.kernels_priority {
            let _ = self.socket.set_priority(kernels);
        }
    }

    /// Say whether the connection still owes a Bulk scan's answer; one that owes none stops counting
    /// among its link's streaming connections, its socket left as it is until another stream's
    /// frame or a Bulk scan's
    ///
    /// # Arguments
    ///
    /// * `owed` - Whether its outbox still holds a Bulk scan's answer
    pub fn scans_owed(&mut self, owed: bool) {
        if !owed {
            self.streaming = None;
            // nothing owed is nothing to rejoin for
            self.aside = false;
        }
    }

    /// Whether it is counted among its link's streaming connections
    #[must_use]
    pub fn is_streaming(&self) -> bool {
        self.streaming.is_some()
    }

    /// Stop counting among its link's streaming connections while its client takes none of a scan's
    /// answer, so a connection that stopped reading takes no share of its link from those reading
    /// ([item 380](../../../docs/src/appendix/resolved/unread-scan-answers-bounded.md))
    pub fn stand_aside(&mut self) {
        if self.streaming.take().is_some() {
            self.aside = true;
        }
    }

    /// Count among its link's streaming connections again once its client takes a scan's answer again
    pub fn rejoin(&mut self) {
        if !self.aside {
            return;
        }
        self.aside = false;
        if self.streaming.is_none() {
            if let Some(link) = self.resolve() {
                self.streaming = Some(link.stream());
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::cell::RefCell;
    use std::net::IpAddr;
    use std::rc::Rc;
    use std::sync::Arc;

    use super::{ConnPace, Interface, LinkPace, Links, PaceSocket, SpeedFrom};
    use crate::server::conf::{LinkSpeed, Share, ASSUMED_LINK_SPEED};

    /// What a socket was asked, in order
    #[derive(Debug, Clone, PartialEq, Eq)]
    enum Asked {
        /// A rate, or none
        Rate(Option<u64>),
        /// A bound on unsent bytes
        Unsent(u32),
        /// A priority for its packets (F177)
        Priority(u32),
    }

    /// A socket that writes down what it is asked
    #[derive(Debug, Clone)]
    struct Recorder {
        /// The address it leaves by
        address: Option<IpAddr>,
        /// Its peer's address, none where the socket would not say
        peer: Option<IpAddr>,
        /// What it was asked
        asked: Rc<RefCell<Vec<Asked>>>,
        /// Whether it refuses a rate
        refuses: bool,
    }

    impl Recorder {
        /// A socket leaving by an address
        ///
        /// # Arguments
        ///
        /// * `address` - The address
        fn at(address: &str) -> Self {
            Recorder { address: Some(address.parse().unwrap()), peer: None, asked: Rc::default(), refuses: false }
        }

        /// A socket leaving by an address toward a peer
        ///
        /// # Arguments
        ///
        /// * `address` - The address it leaves by
        /// * `peer` - Its peer's address
        fn between(address: &str, peer: &str) -> Self {
            Recorder { peer: Some(peer.parse().unwrap()), ..Recorder::at(address) }
        }

        /// What it was asked so far, which this takes
        fn take(&self) -> Vec<Asked> {
            std::mem::take(&mut *self.asked.borrow_mut())
        }
    }

    impl PaceSocket for Recorder {
        /// The address it leaves by
        fn local_address(&self) -> Option<IpAddr> {
            self.address
        }

        /// Its peer's address
        fn peer_address(&self) -> Option<IpAddr> {
            self.peer
        }

        /// Written down, or refused
        fn set_rate(&mut self, rate: Option<u64>) -> std::io::Result<()> {
            if self.refuses {
                return Err(std::io::Error::from_raw_os_error(libc::ENOPROTOOPT));
            }
            self.asked.borrow_mut().push(Asked::Rate(rate));
            Ok(())
        }

        /// The host's, as a fresh socket's reads
        fn unsent_bound(&self) -> std::io::Result<u32> {
            Ok(0)
        }

        /// Written down
        fn set_unsent_bound(&mut self, bytes: u32) -> std::io::Result<()> {
            self.asked.borrow_mut().push(Asked::Unsent(bytes));
            Ok(())
        }

        /// The host's default, as a fresh socket's reads
        fn priority(&self) -> std::io::Result<u32> {
            Ok(0)
        }

        /// Written down
        fn set_priority(&mut self, priority: u32) -> std::io::Result<()> {
            self.asked.borrow_mut().push(Asked::Priority(priority));
            Ok(())
        }
    }

    /// An interface's address
    ///
    /// # Arguments
    ///
    /// * `name` - Its name
    /// * `address` - The address
    /// * `loopback` - Whether it is loopback
    fn interface(name: &str, address: &str, loopback: bool) -> Interface {
        Interface { name: name.to_string(), address: address.parse().unwrap(), loopback }
    }

    /// A host of a gigabit NIC with two addresses, an alias, loopback, a bridge reporting no speed
    fn host() -> Vec<Interface> {
        vec![
            interface("lo", "127.0.0.1", true),
            interface("lo", "::1", true),
            interface("enp3s0", "172.16.2.5", false),
            interface("enp3s0", "fe80::1", false),
            interface("enp3s0:1", "172.16.9.5", false),
            interface("docker0", "172.17.0.1", false),
        ]
    }

    /// What the host's files say: the NIC a gigabit, the bridge nothing
    ///
    /// # Arguments
    ///
    /// * `name` - The interface
    fn speeds(name: &str) -> Option<LinkSpeed> {
        match name {
            "enp3s0" => super::parse_speed("1000\n"),
            "docker0" => super::parse_speed("-1\n"),
            _ => None,
        }
    }

    /// An interface's speed is what its file says in megabits, and a link down, a virtual
    /// interface's -1 or a file that is no number is no speed; every address of a device, an
    /// alias's and a v4 address mapped into v6 among them, shares its link (F147)
    #[test]
    fn a_links_speed_is_read_from_its_interface() {
        // the file's text
        assert_eq!(super::parse_speed("1000\n"), Some(LinkSpeed::from_megabits(1_000)));
        assert_eq!(super::parse_speed("2500"), Some(LinkSpeed::from_bits(2_500_000_000)));
        for text in ["-1\n", "0", "", "fast", "1e3"] {
            assert_eq!(super::parse_speed(text), None, "{text:?}");
        }
        // a quarter of each link
        let share = Share::parse("25%").unwrap();
        let links = Links::of(&host(), share, None, false, speeds);
        let nic = links.of_address("172.16.2.5".parse().unwrap()).expect("the NIC is paced");
        assert_eq!((nic.name(), nic.speed_from()), ("enp3s0", SpeedFrom::Interface));
        assert_eq!(nic.rate(), 125_000_000 / 4);
        // its other addresses, its alias and a mapped address are the same link
        for address in ["fe80::1", "172.16.9.5", "::ffff:172.16.2.5"] {
            let same = links.of_address(address.parse().unwrap()).expect("paced");
            assert!(Arc::ptr_eq(&nic, &same), "{address} left by another link");
        }
        // every link once: the NIC, the bridge and the unknown
        let names: Vec<&str> = links.all().iter().map(|link| link.name()).collect();
        assert_eq!(names, ["enp3s0", "docker0", "unknown"]);
    }

    /// Loopback shares no wire and is never paced, unless a test asks for it (F147)
    #[test]
    fn a_loopback_link_is_not_paced() {
        let share = Share::parse("50%").unwrap();
        let links = Links::of(&host(), share, None, false, speeds);
        assert!(links.of_address("127.0.0.1".parse().unwrap()).is_none());
        assert!(links.of_address("::1".parse().unwrap()).is_none());
        // a test's loopback is a link at the named speed, its file never read
        let named = LinkSpeed::parse("80Mbit").unwrap();
        let paced = Links::of(&host(), share, Some(named), true, |name| {
            assert_ne!(name, "lo", "loopback's speed was read");
            speeds(name)
        });
        let lo = paced.of_address("127.0.0.1".parse().unwrap()).expect("paced for the test");
        assert_eq!((lo.rate(), lo.speed_from()), (5_000_000, SpeedFrom::Named));
        // and no share paces nothing
        let none = Links::default();
        assert!(none.of_address("172.16.2.5".parse().unwrap()).is_none());
    }

    /// A connection whose peer is one of this host's own addresses rides loopback whichever of the
    /// host's addresses it reached, so it takes loopback's link, which is none unless a test paces
    /// it; a peer elsewhere leaves by its local address's link, and a peer a socket would not name
    /// is judged by that alone ([item 423](../../../docs/src/appendix/resolved/own-host-scans-unpaced.md))
    #[test]
    fn a_connection_from_its_own_host_rides_loopback() {
        let share = Share::parse("50%").unwrap();
        let links = Arc::new(Links::of(&host(), share, None, false, speeds));
        let nic = links.of_address("172.16.2.5".parse().unwrap()).expect("the NIC is paced");
        // a peer at any address of this host, the NIC's own, its alias, the bridge's, v6 or mapped
        for peer in ["172.16.2.5", "172.16.9.5", "172.17.0.1", "fe80::1", "::ffff:172.16.2.5", "127.0.0.1"] {
            assert!(links.holds(peer.parse().unwrap()), "{peer}");
            assert!(links.of_connection("172.16.2.5".parse().unwrap(), Some(peer.parse().unwrap())).is_none(), "{peer}");
        }
        // a peer elsewhere leaves by the NIC, as does one the socket would not name
        for peer in [Some("172.16.2.6"), Some("10.9.9.9"), None] {
            let peer = peer.map(|peer| peer.parse().unwrap());
            let link = links.of_connection("172.16.2.5".parse().unwrap(), peer).expect("paced");
            assert!(Arc::ptr_eq(&link, &nic), "{peer:?}");
        }
        // a connection between two of the host's addresses is never paced or counted
        let socket = Recorder::between("172.16.2.5", "172.16.2.5");
        let mut pace = ConnPace::new(socket.clone(), Some(links.clone()));
        pace.before_bulk_frame();
        pace.before_other_frame();
        assert_eq!(socket.take(), []);
        assert!(!pace.is_streaming());
        assert_eq!((nic.paced(), nic.rates_set()), (0, 0));
        // and one from elsewhere is
        let socket = Recorder::between("172.16.2.5", "172.16.2.6");
        let mut pace = ConnPace::new(socket.clone(), Some(links.clone()));
        pace.before_bulk_frame();
        assert!(pace.is_streaming());
        assert_eq!((nic.paced(), nic.rates_set()), (1, 1));
        // a test that paces loopback paces a connection from its own host on loopback's link
        let named = LinkSpeed::parse("80Mbit").unwrap();
        let paced = Links::of(&host(), share, Some(named), true, speeds);
        let lo = paced.of_address("127.0.0.1".parse().unwrap()).expect("paced for the test");
        let link = paced.of_connection("172.16.2.5".parse().unwrap(), Some("172.16.2.5".parse().unwrap())).expect("loopback's");
        assert!(Arc::ptr_eq(&link, &lo));
        // and a node with no share paces nothing
        assert!(Links::default().of_connection("172.16.2.5".parse().unwrap(), Some("10.9.9.9".parse().unwrap())).is_none());
    }

    /// A link whose interface reports no speed, and an address no interface held, are taken at
    /// the speed the config names, or a gigabit (F147); ~~a named speed stands in for every
    /// interface's~~ since F177 a named speed above an interface's reading leaves it at its reading
    #[test]
    fn an_unknown_speed_takes_the_named_or_one_gigabit() {
        let share = Share::parse("10%").unwrap();
        // unnamed: the bridge and an address no interface held at the gigabit assumed
        let links = Links::of(&host(), share, None, false, speeds);
        for address in ["172.17.0.1", "10.9.9.9"] {
            let link = links.of_address(address.parse().unwrap()).expect("paced");
            assert_eq!(link.speed_from(), SpeedFrom::Assumed, "{address}");
            assert_eq!(link.speed(), ASSUMED_LINK_SPEED);
            assert_eq!(link.rate(), 12_500_000);
        }
        // named: the bridge that reports none and an address no interface held at it, and the NIC's
        // gigabit kept, since a named speed is at most what a link carries (F177)
        let named = LinkSpeed::parse("2.5Gbit").unwrap();
        let links = Links::of(&host(), share, Some(named), false, speeds);
        for address in ["172.17.0.1", "10.9.9.9"] {
            let link = links.of_address(address.parse().unwrap()).expect("paced");
            assert_eq!((link.speed(), link.speed_from()), (named, SpeedFrom::Named), "{address}");
            assert_eq!(link.rate(), 31_250_000);
        }
        let nic = links.of_address("172.16.2.5".parse().unwrap()).expect("paced");
        assert_eq!((nic.speed(), nic.speed_from()), (LinkSpeed::from_megabits(1_000), SpeedFrom::Interface));
        assert_eq!(nic.rate(), 12_500_000);
        // and a share of a link too slow for a whole byte still sends one
        let crawl = LinkPace::new("slow", LinkSpeed::from_bits(8), SpeedFrom::Named, Share::from_basis_points(1));
        assert_eq!(crawl.rate(), 1);
    }

    /// A named speed caps a link: under an interface's reading it is the link's speed, over it the
    /// reading stands, so a speed named too high never paces Bulk at a share of a speed the link does
    /// not have; where nothing is read it is the speed, and a gigabit where neither says (F177)
    #[test]
    fn a_named_speed_caps_what_an_interface_reports() {
        let gigabit = LinkSpeed::from_megabits(1_000);
        let slower = LinkSpeed::parse("80Mbit").unwrap();
        let faster = LinkSpeed::parse("10Gbit").unwrap();
        // the lesser of the two, and where each came from
        assert_eq!(super::capped(Some(gigabit), Some(slower)), (slower, SpeedFrom::Named));
        assert_eq!(super::capped(Some(gigabit), Some(faster)), (gigabit, SpeedFrom::Interface));
        assert_eq!(super::capped(Some(gigabit), Some(gigabit)), (gigabit, SpeedFrom::Interface));
        assert_eq!(super::capped(Some(gigabit), None), (gigabit, SpeedFrom::Interface));
        // nothing read
        assert_eq!(super::capped(None, Some(faster)), (faster, SpeedFrom::Named));
        assert_eq!(super::capped(None, None), (ASSUMED_LINK_SPEED, SpeedFrom::Assumed));
        // on a host: a speed named under the NIC's gigabit paces the NIC at a share of it, the bridge
        // that reports none and an unknown address too
        let share = Share::parse("50%").unwrap();
        let links = Links::of(&host(), share, Some(slower), false, speeds);
        for address in ["172.16.2.5", "172.17.0.1", "10.9.9.9"] {
            let link = links.of_address(address.parse().unwrap()).expect("paced");
            assert_eq!((link.speed(), link.speed_from(), link.rate()), (slower, SpeedFrom::Named, 5_000_000), "{address}");
        }
        // and one named far over it, as a container's misreport would be, leaves the NIC at its gigabit
        let links = Links::of(&host(), share, Some(faster), false, speeds);
        let nic = links.of_address("172.16.2.5".parse().unwrap()).expect("paced");
        assert_eq!((nic.speed(), nic.speed_from(), nic.rate()), (gigabit, SpeedFrom::Interface, 62_500_000));
    }

    /// A link's rate is shared out among the connections writing a scan's answer on it, each
    /// counted until its guard is dropped (F147)
    #[test]
    fn a_links_share_is_divided_among_its_streaming_connections() {
        let link = Arc::new(LinkPace::new("enp3s0", LinkSpeed::from_megabits(1_000), SpeedFrom::Interface, Share::parse("24%").unwrap()));
        assert_eq!(link.rate(), 30_000_000);
        // none counted is the whole rate, for the first to ask
        assert_eq!(link.rate_each(), 30_000_000);
        let one = link.stream();
        assert_eq!((link.streaming(), link.rate_each()), (1, 30_000_000));
        let two = link.stream();
        let three = link.stream();
        assert_eq!((link.streaming(), link.rate_each()), (3, 10_000_000));
        drop(two);
        assert_eq!((link.streaming(), link.rate_each()), (2, 15_000_000));
        drop((one, three));
        assert_eq!(link.streaming(), 0);
    }

    /// A connection is paced to its part of its link's rate before a Bulk scan's frame, the kernel
    /// asked only when that part changed, its unsent bytes bounded to a frame and its packets given
    /// bulk's priority when first paced; it is counted on its link while it owes a Bulk scan's answer;
    /// another stream's frame, a Standard scan's among them, lets it go only once it owes none, its
    /// unsent bound and priority put back; a whole frame changes nothing; and a socket that refuses a
    /// pace leaves the connection unpaced, uncounted, its priority untouched (F147, F177)
    #[test]
    fn a_connection_is_paced_only_while_a_scan_streams() {
        let share = Share::parse("24%").unwrap();
        let links = Arc::new(Links::of(&host(), share, None, false, speeds));
        let nic = links.of_address("172.16.2.5".parse().unwrap()).unwrap();
        let frame = crate::shared::protocol::scan::SCAN_DATA_FRAME_BYTES as u32;
        // the first scan frame bounds unsent bytes and paces at the whole rate
        let socket = Recorder::at("172.16.2.5");
        let mut pace = ConnPace::new(socket.clone(), Some(links.clone()));
        pace.before_bulk_frame();
        assert_eq!(socket.take(), [Asked::Unsent(frame), Asked::Rate(Some(30_000_000)), Asked::Priority(2)]);
        assert!(pace.is_streaming());
        assert_eq!((nic.streaming(), nic.paced(), nic.rates_set()), (1, 1, 1));
        // the next asks the kernel nothing, since its part did not change
        pace.before_bulk_frame();
        assert_eq!(socket.take(), []);
        // another stream's frame, a Standard scan's among them, leaves it paced while it still owes a
        // Bulk scan's answer
        pace.before_other_frame();
        assert_eq!(socket.take(), []);
        // a second connection on the link halves both parts, each told at its next frame
        let other_socket = Recorder::at("fe80::1");
        let mut other = ConnPace::new(other_socket.clone(), Some(links.clone()));
        other.before_bulk_frame();
        assert_eq!(other_socket.take(), [Asked::Unsent(frame), Asked::Rate(Some(15_000_000)), Asked::Priority(2)]);
        pace.before_bulk_frame();
        assert_eq!(socket.take(), [Asked::Rate(Some(15_000_000))]);
        // owing none, it is uncounted, its socket left as it was until another stream's frame
        pace.scans_owed(false);
        assert!(!pace.is_streaming());
        assert_eq!(nic.streaming(), 1);
        assert_eq!(socket.take(), []);
        pace.before_other_frame();
        assert_eq!(socket.take(), [Asked::Rate(None), Asked::Unsent(0), Asked::Priority(0)]);
        // and paced again at its next scan frame, counted once among the link's paced
        drop(other);
        pace.before_bulk_frame();
        assert_eq!(socket.take(), [Asked::Unsent(frame), Asked::Rate(Some(30_000_000)), Asked::Priority(2)]);
        assert_eq!((nic.streaming(), nic.paced()), (1, 2));
        // a dropped connection is uncounted
        drop(pace);
        assert_eq!(nic.streaming(), 0);
        // a loopback connection, and a node with no links, are never paced or counted
        for (address, links) in [("127.0.0.1", Some(links.clone())), ("172.16.2.5", None)] {
            let socket = Recorder::at(address);
            let mut pace = ConnPace::new(socket.clone(), links);
            pace.before_bulk_frame();
            pace.before_other_frame();
            assert_eq!(socket.take(), [], "{address}");
            assert!(!pace.is_streaming());
        }
        // a socket that refuses a pace leaves its connection unpaced and uncounted for good
        let mut refusing = Recorder::at("172.16.2.5");
        refusing.refuses = true;
        let mut pace = ConnPace::new(refusing.clone(), Some(links.clone()));
        pace.before_bulk_frame();
        assert!(!pace.is_streaming());
        assert_eq!(nic.streaming(), 0);
        pace.before_bulk_frame();
        assert_eq!(refusing.take(), [Asked::Unsent(frame)]);
    }

    /// An interface's name is joined to a path only when it is a short word with no path in it
    /// (F147)
    #[test]
    fn an_interface_name_never_leaves_its_directory() {
        for name in ["lo", "enp3s0", "br0", "wlp2s0", "eth0.100", "bond0", "a234567890abcde"] {
            assert!(super::is_interface_name(name), "{name}");
        }
        for name in ["", ".", "..", "../lo", "a/b", "a\0b", "a b", "a234567890abcdef"] {
            assert!(!super::is_interface_name(name), "{name:?}");
            assert_eq!(super::speed_of(name), None, "{name:?}");
        }
    }

    /// The host's own interfaces are read, loopback among them, each a name the kernel gives
    #[test]
    fn the_hosts_interfaces_are_read() {
        let found = super::interfaces().expect("the host's interfaces");
        assert!(
            found.iter().any(|interface| interface.loopback && interface.address == IpAddr::from([127, 0, 0, 1])),
            "{found:?}"
        );
        assert!(found.iter().all(|interface| !interface.name.is_empty()), "{found:?}");
        // and a connection's local address and its peer's read from its socket
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let stream = std::net::TcpStream::connect(listener.local_addr().unwrap()).unwrap();
        let fd = std::os::fd::AsRawFd::as_raw_fd(&stream);
        assert_eq!(super::local_address_of(fd), Some(IpAddr::from([127, 0, 0, 1])));
        assert_eq!(super::peer_address_of(fd), Some(IpAddr::from([127, 0, 0, 1])));
        // a socket with no peer names none
        let lone = std::net::UdpSocket::bind("127.0.0.1:0").unwrap();
        assert_eq!(super::peer_address_of(std::os::fd::AsRawFd::as_raw_fd(&lone)), None);
    }
}
