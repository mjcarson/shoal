//! What a principal may do to the tables a schema serves
//!
//! [F12](../../../docs/src/features/authentication.md) gave a connection a principal and stopped
//! there. This is what a principal is held to ([F77](../../../docs/src/features/authorization.md)):
//! a catalog of grants, by principal and then by table, each naming the privileges it allows. A
//! server reads it from `auth.grants`; a cluster seeds it from the bootstrapper's file and commits
//! every change to it after, so every coordinator holds the same catalog.
//!
//! The catalog is keyed by the kind of thing granted, and a table is the first kind. A bucket is
//! the second ([S2](../../../docs/src/object-storage/buckets.md)): a `buckets` map beside `tables`,
//! holding the same [`Privileges`] under the bucket's name, so the object store is authorized by
//! this catalog and not by a second one ([F79](../../../docs/src/features/bucket-schema.md)). The
//! tables a bucket generated are reached through the bucket alone: no table grant can name one.
//!
//! # Invariants
//!
//! **Nothing is allowed that no grant names.** A principal the catalog does not name holds
//! nothing, and a table its grants do not name, under its own name or `*`, is refused. Only a
//! connection with no principal at all, on a server that requires no authentication, is not held
//! to the catalog, since there is nobody to hold.
//!
//! **A table is named as the schema spells it, or `*` for every table, and a bucket the same
//! way.** A name the schema does not serve, and a table a bucket generated, are refused where the
//! grant is made - at startup for a file, at the proposal for an admin request - and never kept
//! as a grant on nothing.
//!
//! **Read and write are separate, and neither implies the other.** A writer that may not read
//! learns no rows. It does learn whether a conditional write's condition held, one bit a write,
//! which is what the condition is for.
//!
//! **A revoke takes back what a grant on the same name gave.** There are no negative grants, so a
//! revoke of one table never subtracts from what `*` holds.

use serde::de::{self, SeqAccess, Visitor};
use serde::{Deserialize, Deserializer, Serialize, Serializer};
use std::collections::BTreeMap;
use std::fmt;

/// The name a grant uses for every table the schema serves
pub const EVERY_TABLE: &str = "*";

/// The name a grant uses for every bucket the schema declares
pub const EVERY_BUCKET: &str = "*";

/// The kind of thing a grant is made on
///
/// The catalog holds a principal's grants by kind, and every grant names one of these beside the
/// name it is made on ([F79](../../../docs/src/features/bucket-schema.md)).
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Default, Serialize, Deserialize,
)]
#[serde(rename_all = "snake_case")]
pub enum GrantOn {
    /// A table the schema declares, by the name it spells it
    #[default]
    Table,
    /// A bucket the schema declares, by its marker's name
    Bucket,
}

impl GrantOn {
    /// What a grant on this kind names, for a message
    #[must_use]
    pub fn noun(self) -> &'static str {
        match self {
            GrantOn::Table => "table",
            GrantOn::Bucket => "bucket",
        }
    }
}

impl fmt::Display for GrantOn {
    /// Write the kind as an operator types it
    ///
    /// # Arguments
    ///
    /// * `f` - The formatter to write too
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.noun())
    }
}

/// What a schema serves that a grant can name
///
/// Built by [`QuerySupport::served`](crate::shared::traits::QuerySupport::served) from a schema's
/// own lists, or from what a cluster's control state recorded at its initialization.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct Served<'a> {
    /// Every table a client can query, which a table grant can name
    pub tables: Vec<&'a str>,
    /// Every table a bucket generated, paired with its bucket, which no table grant can name
    pub generated: Vec<(&'a str, &'a str)>,
    /// Every bucket, which a bucket grant can name
    pub buckets: Vec<&'a str>,
    /// Every volume set, which a deployment binds to an attached pool
    ///
    /// Empty until a schema can declare one (M30); a binding of one is refused as undeclared until
    /// then ([F198](../../../docs/src/features/pool-write-policy.md)).
    pub volume_sets: Vec<&'a str>,
    /// Every file tree, which a deployment binds to an attached pool
    ///
    /// Empty until a schema can declare one (M36), as `volume_sets` is.
    pub trees: Vec<&'a str>,
}

impl<'a> Served<'a> {
    /// What a schema with these tables and no bucket serves
    ///
    /// # Arguments
    ///
    /// * `tables` - The tables it serves, as it spells them
    #[must_use]
    pub fn tables(tables: &[&'a str]) -> Self {
        Served {
            tables: tables.to_vec(),
            generated: Vec::new(),
            buckets: Vec::new(),
            volume_sets: Vec::new(),
            trees: Vec::new(),
        }
    }

    /// The consumers of one kind the schema declares
    ///
    /// # Arguments
    ///
    /// * `kind` - The kind
    #[must_use]
    pub fn of(&self, kind: crate::shared::pools::ConsumerKind) -> &[&'a str] {
        match kind {
            crate::shared::pools::ConsumerKind::Bucket => &self.buckets,
            crate::shared::pools::ConsumerKind::VolumeSet => &self.volume_sets,
            crate::shared::pools::ConsumerKind::FileTree => &self.trees,
        }
    }
}

/// What a grant allows: reading, writing, scanning, asking at the Critical latency level, asking at Standard where a
/// kind's default is Bulk, any of them, or nothing
///
/// A set of ~~two~~ ~~three~~ ~~four~~ five bits rather than an enum, so a check is one mask. It is written in a
/// file and on the wire as a list of names, `[read, write]`, and read from that or from one
/// string of names separated by commas, `read, write`.
///
/// **`critical` is granted by name alone**: `read`, `write` and `all` never imply it, so a request at the
/// Critical latency level stays rare, which is what keeps it ahead of the rest
/// ([F173](../../../docs/src/features/latency-levels-on-the-wire.md), Q63). A cluster commits it only once
/// [`LEVELS_WIRE_VERSION`](super::protocol::LEVELS_WIRE_VERSION) is activated, since a build before levels cannot
/// read the name, and refuses a grant naming it before ([`Privileges::committed_at`], Resolved #540).
///
/// **`standard` is granted by name alone too**: a whole scan, a listing and an aggregate default to Bulk, so naming
/// Standard on one asks for more than its kind's default, which takes that level's grant (Q67,
/// [Resolved #537](../../../docs/src/appendix/resolved/standard-scans-granted.md)). `critical` admits it too, and
/// `all` never implies it. A cluster commits it only once
/// [`STANDARD_GRANT_WIRE_VERSION`](super::protocol::STANDARD_GRANT_WIRE_VERSION) is activated.
///
/// **`read` never implies `scan`**: a scan reads a table whole, and an operator may want an
/// application to get rows by key and never read everything. **`all` includes `scan`**, decided
/// with the user on 2026-11-10 (Q39). Every privilege is written as `[all]`, never as its three
/// names, so a build from before scans, which knows no `scan`, still reads it, as reading and
/// writing ([F140](../../../docs/src/features/scan-frames.md)).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default)]
pub struct Privileges(u8);

impl Privileges {
    /// Nothing at all
    pub const NONE: Privileges = Privileges(0);
    /// Reading rows: a get, an exists, a filter
    pub const READ: Privileges = Privileges(1);
    /// Changing rows: an insert, an update, a delete, conditional or not
    pub const WRITE: Privileges = Privileges(1 << 1);
    /// Reading a table whole, a page at a time: a scan, and a bucket's listing
    ///
    /// Never implied by [`Privileges::READ`].
    pub const SCAN: Privileges = Privileges(1 << 2);
    /// Asking at the Critical latency level, ahead of every other request, on a table or a bucket
    ///
    /// Never implied by any other privilege, nor held by [`Privileges::ALL`] (Q63): granted by name alone.
    pub const CRITICAL: Privileges = Privileges(1 << 3);
    /// Asking at the Standard latency level on a kind whose default is Bulk: a whole scan, a listing or an aggregate
    ///
    /// Never implied by any other privilege, nor held by [`Privileges::ALL`] (Q67): granted by name alone.
    /// [`Privileges::CRITICAL`] admits Standard on these kinds too ([`Privileges::needed_for`]).
    pub const STANDARD: Privileges = Privileges(1 << 4);
    /// Reading and writing, without scanning: what `all` meant before scans existed
    pub const READ_WRITE: Privileges = Privileges(Privileges::READ.0 | Privileges::WRITE.0);
    /// Everything `all` names: reading, writing and scanning, never `critical` (Q63) nor `standard` (Q67)
    pub const ALL: Privileges =
        Privileges(Privileges::READ.0 | Privileges::WRITE.0 | Privileges::SCAN.0);
    /// Each privilege a cluster commits only once a wire version is activated, beside that version
    ///
    /// A member built before a privilege existed refuses to read a committed grant naming it, so each waits on the
    /// version that brought it: `scan` on [`SCAN_WIRE_VERSION`] (F151), `critical` on [`LEVELS_WIRE_VERSION`]
    /// ([F173](../../../docs/src/features/latency-levels-on-the-wire.md)), and `standard` on
    /// [`STANDARD_GRANT_WIRE_VERSION`] ([Resolved #537](../../../docs/src/appendix/resolved/standard-scans-granted.md)).
    /// This is the one table [`Privileges::held_below`], a refusal's text and a deployment's grants after an
    /// activation read, so ~~a third~~ a fourth gated privilege is one more row here.
    ///
    /// [`SCAN_WIRE_VERSION`]: super::protocol::SCAN_WIRE_VERSION
    /// [`LEVELS_WIRE_VERSION`]: super::protocol::LEVELS_WIRE_VERSION
    /// [`STANDARD_GRANT_WIRE_VERSION`]: super::protocol::STANDARD_GRANT_WIRE_VERSION
    pub const GATED: [(Privileges, u8); 3] = [
        (Privileges::SCAN, super::protocol::SCAN_WIRE_VERSION),
        (Privileges::CRITICAL, super::protocol::LEVELS_WIRE_VERSION),
        (Privileges::STANDARD, super::protocol::STANDARD_GRANT_WIRE_VERSION),
    ];

    /// The privilege a query needs, by whether it changes its table
    ///
    /// # Arguments
    ///
    /// * `write` - Whether the query changes its table
    #[must_use]
    pub const fn for_query(write: bool) -> Self {
        if write {
            Privileges::WRITE
        } else {
            Privileges::READ
        }
    }

    /// Whether these privileges include every one of another set
    ///
    /// # Arguments
    ///
    /// * `other` - The privileges that have to be held
    #[must_use]
    pub const fn contains(self, other: Privileges) -> bool {
        self.0 & other.0 == other.0
    }

    /// Whether these privileges hold any of another set's
    ///
    /// # Arguments
    ///
    /// * `other` - The privileges any one of which is enough
    #[must_use]
    pub const fn intersects(self, other: Privileges) -> bool {
        self.0 & other.0 != 0
    }

    /// These privileges and another set's
    ///
    /// # Arguments
    ///
    /// * `other` - The privileges to add
    #[must_use]
    pub const fn union(self, other: Privileges) -> Self {
        Privileges(self.0 | other.0)
    }

    /// These privileges without another set's
    ///
    /// # Arguments
    ///
    /// * `other` - The privileges to take away
    #[must_use]
    pub const fn without(self, other: Privileges) -> Self {
        Privileges(self.0 & !other.0)
    }

    /// Whether these privileges allow nothing
    #[must_use]
    pub const fn is_empty(self) -> bool {
        self.0 == 0
    }

    /// The names of the privileges in this set, in the order they are written
    #[must_use]
    pub fn names(self) -> Vec<&'static str> {
        // each privilege this set holds, read before write before scan before standard before critical
        let mut names = Vec::with_capacity(5);
        if self.contains(Privileges::READ) {
            names.push("read");
        }
        if self.contains(Privileges::WRITE) {
            names.push("write");
        }
        if self.contains(Privileges::SCAN) {
            names.push("scan");
        }
        if self.contains(Privileges::STANDARD) {
            names.push("standard");
        }
        if self.contains(Privileges::CRITICAL) {
            names.push("critical");
        }
        names
    }

    /// The privileges a cluster that has activated a wire version may not commit yet
    ///
    /// A member built before a privilege existed refuses to read a committed grant naming it, so each is held out
    /// until its wire version is activated, as [`Privileges::GATED`] lists them: `scan` below
    /// [`SCAN_WIRE_VERSION`] (F151), `critical` below [`LEVELS_WIRE_VERSION`]
    /// ([F173](../../../docs/src/features/latency-levels-on-the-wire.md)), and `standard` below
    /// [`STANDARD_GRANT_WIRE_VERSION`] (Resolved #537).
    ///
    /// # Arguments
    ///
    /// * `activated` - The wire version the cluster has activated
    ///
    /// # Examples
    ///
    /// ```
    /// use shoal_proto::shared::grants::Privileges;
    /// use shoal_proto::shared::protocol::{LEVELS_WIRE_VERSION, SCAN_WIRE_VERSION, STANDARD_GRANT_WIRE_VERSION};
    ///
    /// assert_eq!(Privileges::held_below(STANDARD_GRANT_WIRE_VERSION), Privileges::NONE);
    /// assert_eq!(Privileges::held_below(LEVELS_WIRE_VERSION), Privileges::STANDARD);
    /// assert_eq!(Privileges::held_below(SCAN_WIRE_VERSION), Privileges::CRITICAL.union(Privileges::STANDARD));
    /// ```
    ///
    /// [`SCAN_WIRE_VERSION`]: super::protocol::SCAN_WIRE_VERSION
    /// [`LEVELS_WIRE_VERSION`]: super::protocol::LEVELS_WIRE_VERSION
    /// [`STANDARD_GRANT_WIRE_VERSION`]: super::protocol::STANDARD_GRANT_WIRE_VERSION
    #[must_use]
    pub const fn held_below(activated: u8) -> Privileges {
        // each gated privilege whose wire version the cluster has not activated yet
        let mut held = Privileges::NONE;
        let mut row = 0;
        while row < Privileges::GATED.len() {
            // hold this row's privilege out while its version is ahead of the cluster's
            let (privilege, version) = Privileges::GATED[row];
            if activated < version {
                held = held.union(privilege);
            }
            row += 1;
        }
        held
    }

    /// What a grant or a revoke of these privileges commits on a cluster that has activated a wire version
    ///
    /// A privilege named below its wire version is refused, never lowered to the rest, so the operator is told it
    /// was not granted and nothing is committed, as Q63 refuses a request ([Resolved
    /// #540](../../../docs/src/appendix/resolved/grants-refused-below-their-wire.md)). `all` below the scans' wire
    /// version still commits reading and writing, as it always has: its `scan` comes from `all` and is not named.
    ///
    /// # Arguments
    ///
    /// * `activated` - The wire version the cluster has activated
    ///
    /// # Errors
    ///
    /// When these privileges name one the cluster's wire version holds out, naming each such privilege and the
    /// version it waits on.
    ///
    /// # Examples
    ///
    /// ```
    /// use shoal_proto::shared::grants::Privileges;
    /// use shoal_proto::shared::protocol::{LEVELS_WIRE_VERSION, SCAN_WIRE_VERSION};
    ///
    /// let read_critical = Privileges::READ.union(Privileges::CRITICAL);
    /// assert!(read_critical.committed_at(LEVELS_WIRE_VERSION - 1).is_err());
    /// assert_eq!(read_critical.committed_at(LEVELS_WIRE_VERSION), Ok(read_critical));
    /// assert_eq!(Privileges::ALL.committed_at(SCAN_WIRE_VERSION - 1), Ok(Privileges::READ_WRITE));
    /// ```
    pub fn committed_at(self, activated: u8) -> Result<Privileges, GrantError> {
        // what the cluster cannot commit yet
        let held = Privileges::held_below(activated);
        // `all` means reading and writing before scans, so its scan is dropped rather than refused
        let mut asked = self;
        if asked.contains(Privileges::ALL) && held.contains(Privileges::SCAN) {
            asked = asked.without(Privileges::SCAN);
        }
        // whatever held out is still named was named by the operator, so the whole grant is refused
        let named = asked.without(asked.without(held));
        if !named.is_empty() {
            return Err(GrantError::NotYetGrantable {
                held: named,
                activated,
            });
        }
        Ok(asked)
    }

    /// The privileges any one of which lets a request of a kind ask at the latency level it names
    ///
    /// A level at or below its kind's default asks for nothing past what the request's own work needs, since a client
    /// may always ask for less: Bulk on anything, Standard on a bundle, an object operation or an ordered scan, and no
    /// level at all. A level above its kind's default takes that level's grant (Q67): Critical takes `critical` on
    /// every kind ([F173](../../../docs/src/features/latency-levels-on-the-wire.md)), and Standard on a whole scan, a
    /// listing or an aggregate, whose default is Bulk, takes `standard` or `critical`, since a principal that may ask
    /// ahead of every request may ask for less than that
    /// ([Resolved #537](../../../docs/src/appendix/resolved/standard-scans-granted.md)).
    ///
    /// # Arguments
    ///
    /// * `kind` - The kind of request
    /// * `latency` - The level the request named, if it named one
    ///
    /// # Examples
    ///
    /// ```
    /// use shoal_proto::shared::grants::Privileges;
    /// use shoal_proto::shared::levels::{LatencyLevel, RequestKind};
    ///
    /// let either = Privileges::STANDARD.union(Privileges::CRITICAL);
    /// assert_eq!(Privileges::needed_for(RequestKind::Scan, Some(LatencyLevel::Standard)), either);
    /// assert_eq!(Privileges::needed_for(RequestKind::Queries, Some(LatencyLevel::Standard)), Privileges::NONE);
    /// assert_eq!(Privileges::needed_for(RequestKind::Object, Some(LatencyLevel::Critical)), Privileges::CRITICAL);
    /// assert_eq!(Privileges::needed_for(RequestKind::Listing, None), Privileges::NONE);
    /// ```
    #[must_use]
    pub const fn needed_for(
        kind: super::levels::RequestKind,
        latency: Option<super::levels::LatencyLevel>,
    ) -> Privileges {
        // a request that names no level takes its kind's default, which needs nothing
        let Some(level) = latency else {
            return Privileges::NONE;
        };
        // a level at or below its kind's default needs nothing, since its index is no lower than the default's
        if level.index() >= super::levels::LatencyLevel::default_of(kind).index() {
            return Privileges::NONE;
        }
        // above it, Critical takes its own grant, and Standard its own or Critical's
        match level {
            super::levels::LatencyLevel::Critical => Privileges::CRITICAL,
            super::levels::LatencyLevel::Standard => {
                Privileges(Privileges::STANDARD.0 | Privileges::CRITICAL.0)
            }
            super::levels::LatencyLevel::Bulk => Privileges::NONE,
        }
    }

    /// Whether a principal holding these privileges may ask at the latency level a request of a kind names
    ///
    /// It holds any one of what [`Privileges::needed_for`] asks, or that asks nothing: Critical asks for `critical`,
    /// which `read`, `write` and `all` never imply; Standard on a whole scan, a listing or an aggregate asks for
    /// `standard` or `critical`, which neither do (Q67); and anything at or below its kind's default asks for nothing
    /// past what the request's own work needs
    /// ([F173](../../../docs/src/features/latency-levels-on-the-wire.md),
    /// [Resolved #537](../../../docs/src/appendix/resolved/standard-scans-granted.md)).
    ///
    /// # Arguments
    ///
    /// * `kind` - The kind of request
    /// * `latency` - The level the request named, if it named one
    ///
    /// # Examples
    ///
    /// ```
    /// use shoal_proto::shared::grants::Privileges;
    /// use shoal_proto::shared::levels::{LatencyLevel, RequestKind};
    ///
    /// assert!(!Privileges::ALL.admits(RequestKind::Queries, Some(LatencyLevel::Critical)));
    /// assert!(Privileges::ALL.admits(RequestKind::Scan, Some(LatencyLevel::Bulk)));
    /// assert!(!Privileges::ALL.admits(RequestKind::Scan, Some(LatencyLevel::Standard)));
    /// assert!(Privileges::ALL.union(Privileges::STANDARD).admits(RequestKind::Scan, Some(LatencyLevel::Standard)));
    /// assert!(Privileges::READ.union(Privileges::CRITICAL).admits(RequestKind::Queries, Some(LatencyLevel::Critical)));
    /// ```
    #[must_use]
    pub const fn admits(self, kind: super::levels::RequestKind, latency: Option<super::levels::LatencyLevel>) -> bool {
        // what the level asks of this kind, of which any one held is enough
        let needed = Privileges::needed_for(kind, latency);
        needed.is_empty() || self.intersects(needed)
    }

    /// The names these privileges are written as in a file and on the wire
    ///
    /// Every privilege `all` names is written `all`, which a build from before scans reads as reading and
    /// writing, and `standard` and `critical` beside it when held, since `all` names neither; any other set is
    /// written as its names.
    #[must_use]
    pub fn written(self) -> Vec<&'static str> {
        // `all` for what it names, and `standard` and `critical` by their own names
        if self.contains(Privileges::ALL) {
            let mut written = vec!["all"];
            if self.contains(Privileges::STANDARD) {
                written.push("standard");
            }
            if self.contains(Privileges::CRITICAL) {
                written.push("critical");
            }
            return written;
        }
        self.names()
    }

    /// Parse one privilege's name
    ///
    /// `all` is accepted as every privilege, since it is what an operator types for a principal
    /// that may do anything to a table.
    ///
    /// # Arguments
    ///
    /// * `name` - The name, in any case
    ///
    /// # Errors
    ///
    /// When the name is not a privilege, naming the ones that are.
    pub fn parse_one(name: &str) -> Result<Self, GrantError> {
        match name.trim().to_ascii_lowercase().as_str() {
            "read" => Ok(Privileges::READ),
            "write" => Ok(Privileges::WRITE),
            "scan" => Ok(Privileges::SCAN),
            "standard" => Ok(Privileges::STANDARD),
            "critical" => Ok(Privileges::CRITICAL),
            "all" => Ok(Privileges::ALL),
            _ => Err(GrantError::UnknownPrivilege(name.trim().to_string())),
        }
    }

    /// Parse a list of privileges separated by commas, such as `read,write`
    ///
    /// # Arguments
    ///
    /// * `list` - The names
    ///
    /// # Errors
    ///
    /// When any name is not a privilege, or the list names none.
    ///
    /// # Examples
    ///
    /// ```
    /// use shoal_proto::shared::grants::Privileges;
    ///
    /// assert_eq!(Privileges::parse("read, write").unwrap(), Privileges::READ_WRITE);
    /// assert_eq!(Privileges::parse("read, write, scan").unwrap(), Privileges::ALL);
    /// assert!(Privileges::parse("delete").is_err());
    /// ```
    pub fn parse(list: &str) -> Result<Self, GrantError> {
        // every name in the list, empty pieces skipped so a trailing comma is not a privilege
        let mut privileges = Privileges::NONE;
        for name in list.split(',').filter(|name| !name.trim().is_empty()) {
            privileges = privileges.union(Privileges::parse_one(name)?);
        }
        // a list naming nothing grants nothing, which is never what was meant
        if privileges.is_empty() {
            return Err(GrantError::NoPrivileges);
        }
        Ok(privileges)
    }
}

impl fmt::Display for Privileges {
    /// Write these privileges as the names a file and a command spell them
    ///
    /// # Arguments
    ///
    /// * `f` - The formatter to write too
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        // nothing has no names, so it is written as a word of its own
        if self.is_empty() {
            return write!(f, "nothing");
        }
        write!(f, "{}", self.names().join(", "))
    }
}

impl Serialize for Privileges {
    /// Write these privileges as a list of their names
    ///
    /// # Arguments
    ///
    /// * `serializer` - Where to write them
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        self.written().serialize(serializer)
    }
}

impl<'de> Deserialize<'de> for Privileges {
    /// Read privileges from a list of names, or one string of names separated by commas
    ///
    /// # Arguments
    ///
    /// * `deserializer` - Where to read them from
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        deserializer.deserialize_any(PrivilegesVisitor)
    }
}

/// Reads [`Privileges`] in either of the two shapes a file writes them in
struct PrivilegesVisitor;

impl<'de> Visitor<'de> for PrivilegesVisitor {
    type Value = Privileges;

    /// Say what this visitor reads, for a refusal
    ///
    /// # Arguments
    ///
    /// * `f` - The formatter to write too
    fn expecting(&self, f: &mut fmt::Formatter) -> fmt::Result {
        write!(f, "a list of privileges, such as [read, write]")
    }

    /// Read one string of names separated by commas
    ///
    /// # Arguments
    ///
    /// * `value` - The string
    fn visit_str<E: de::Error>(self, value: &str) -> Result<Privileges, E> {
        Privileges::parse(value).map_err(E::custom)
    }

    /// Read a list of names
    ///
    /// # Arguments
    ///
    /// * `seq` - The list
    fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<Privileges, A::Error> {
        // every name in the list, any one of which may be refused by name
        let mut privileges = Privileges::NONE;
        while let Some(name) = seq.next_element::<String>()? {
            privileges = privileges.union(Privileges::parse_one(&name).map_err(de::Error::custom)?);
        }
        // an empty list grants nothing, which is never what was meant
        if privileges.is_empty() {
            return Err(de::Error::custom(GrantError::NoPrivileges));
        }
        Ok(privileges)
    }
}

/// Why a grant could not be made, or a catalog could not be read
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum GrantError {
    /// A privilege's name is not one this build knows
    UnknownPrivilege(String),
    /// A grant or a revoke named no privilege at all
    NoPrivileges,
    /// A grant named no principal
    NoPrincipal,
    /// A grant named a table the schema does not serve
    UnknownTable {
        /// The principal the grant was for
        principal: String,
        /// The table it named
        table: String,
        /// The tables the schema serves
        served: Vec<String>,
    },
    /// A grant named a table a bucket generated, which is reached through its bucket alone
    GeneratedTable {
        /// The principal the grant was for
        principal: String,
        /// The table it named
        table: String,
        /// The bucket that generated it
        bucket: String,
    },
    /// A grant named a bucket the schema does not declare
    UnknownBucket {
        /// The principal the grant was for
        principal: String,
        /// The bucket it named
        bucket: String,
        /// The buckets the schema declares
        served: Vec<String>,
    },
    /// A grant or a revoke named a privilege its cluster's wire version holds out, and committed nothing
    NotYetGrantable {
        /// The privileges it named that the cluster cannot commit yet
        held: Privileges,
        /// The wire version the cluster has activated
        activated: u8,
    },
}

impl fmt::Display for GrantError {
    /// Write a legible description of this refusal
    ///
    /// # Arguments
    ///
    /// * `f` - The formatter to write too
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            GrantError::UnknownPrivilege(name) => {
                write!(f, "{name} is not a privilege; read, write, scan, standard, critical or all")
            }
            GrantError::NoPrivileges => {
                write!(f, "a grant has to name a privilege: read, write, scan, standard, critical or all")
            }
            GrantError::NoPrincipal => write!(f, "a grant has to name a principal"),
            GrantError::UnknownTable {
                principal,
                table,
                served,
            } => write!(
                f,
                "the grant to {principal} names {table}, which the schema does not serve; \
                 it serves {served:?}, or {EVERY_TABLE} for every table"
            ),
            GrantError::GeneratedTable {
                principal,
                table,
                bucket,
            } => write!(
                f,
                "the grant to {principal} names {table}, which bucket {bucket} generated and \
                 which is reached through that bucket alone; grant on the bucket instead"
            ),
            GrantError::UnknownBucket {
                principal,
                bucket,
                served,
            } => write!(
                f,
                "the grant to {principal} names bucket {bucket}, which the schema does not \
                 declare; it declares {served:?}, or {EVERY_BUCKET} for every bucket"
            ),
            GrantError::NotYetGrantable { held, activated } => {
                // each privilege held out by name, beside the version it waits on
                let waits = Privileges::GATED
                    .iter()
                    .filter(|(privilege, _)| held.contains(*privilege))
                    .map(|(privilege, version)| {
                        format!("{privilege} is granted only once wire version {version} is activated")
                    })
                    .collect::<Vec<_>>()
                    .join(", ");
                write!(
                    f,
                    "nothing was committed: {waits}, and this cluster has activated {activated}"
                )
            }
        }
    }
}

impl std::error::Error for GrantError {}

/// What one principal is granted
///
/// Unknown keys are refused, so a key from a build that grants more - a `roles` map, say - is
/// never read as a principal holding nothing.
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PrincipalGrants {
    /// What this principal holds on each table, by the name the schema spells it, or `*` for
    /// every table
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub tables: BTreeMap<String, Privileges>,
    /// What this principal holds on each bucket, by its marker's name, or `*` for every bucket
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub buckets: BTreeMap<String, Privileges>,
}

impl PrincipalGrants {
    /// What this principal holds on a table: its grant on that name and its grant on `*`
    ///
    /// # Arguments
    ///
    /// * `table` - The table, as the schema spells it
    #[must_use]
    pub fn on_table(&self, table: &str) -> Privileges {
        // a grant on the name, and one on every table, each count
        let named = self.tables.get(table).copied().unwrap_or_default();
        let every = self.tables.get(EVERY_TABLE).copied().unwrap_or_default();
        named.union(every)
    }

    /// What this principal holds on a bucket: its grant on that name and its grant on `*`
    ///
    /// # Arguments
    ///
    /// * `bucket` - The bucket, by its marker's name
    #[must_use]
    pub fn on_bucket(&self, bucket: &str) -> Privileges {
        // a grant on the name, and one on every bucket, each count
        let named = self.buckets.get(bucket).copied().unwrap_or_default();
        let every = self.buckets.get(EVERY_BUCKET).copied().unwrap_or_default();
        named.union(every)
    }

    /// The grants this principal holds on one kind of thing, by name
    ///
    /// # Arguments
    ///
    /// * `on` - The kind of thing
    #[must_use]
    pub fn of(&self, on: GrantOn) -> &BTreeMap<String, Privileges> {
        match on {
            GrantOn::Table => &self.tables,
            GrantOn::Bucket => &self.buckets,
        }
    }

    /// The grants this principal holds on one kind of thing, to change
    ///
    /// # Arguments
    ///
    /// * `on` - The kind of thing
    fn of_mut(&mut self, on: GrantOn) -> &mut BTreeMap<String, Privileges> {
        match on {
            GrantOn::Table => &mut self.tables,
            GrantOn::Bucket => &mut self.buckets,
        }
    }

    /// Whether this principal holds nothing on any table or bucket
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.tables
            .values()
            .chain(self.buckets.values())
            .all(|privileges| privileges.is_empty())
    }
}

/// Every principal's grants: the catalog a node authorizes queries against
///
/// Ordered maps throughout, so the catalog serializes the same way on every node and a committed
/// copy compares equal to what was proposed.
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(transparent)]
pub struct Grants {
    /// Each principal's grants, by the name it authenticates as
    pub principals: BTreeMap<String, PrincipalGrants>,
}

impl Grants {
    /// Grant a principal privileges on a table, on top of what it already holds there
    ///
    /// Returns whether anything changed, so a grant of what is already held moves no version.
    ///
    /// # Arguments
    ///
    /// * `principal` - Who is granted
    /// * `table` - The table, as the schema spells it, or `*`
    /// * `privileges` - What is granted
    ///
    /// # Examples
    ///
    /// ```
    /// use shoal_proto::shared::grants::{Grants, Privileges};
    ///
    /// let mut grants = Grants::default();
    /// assert!(grants.grant("reader", "Movie", Privileges::READ));
    /// assert!(!grants.grant("reader", "Movie", Privileges::READ));
    /// assert_eq!(grants.on_table("reader", "Movie"), Privileges::READ);
    /// ```
    pub fn grant(&mut self, principal: &str, table: &str, privileges: Privileges) -> bool {
        // a grant on a table is a grant on the first kind of thing
        self.grant_on(principal, GrantOn::Table, table, privileges)
    }

    /// Grant a principal privileges on a table or a bucket, on top of what it already holds there
    ///
    /// Returns whether anything changed, so a grant of what is already held moves no version.
    ///
    /// # Arguments
    ///
    /// * `principal` - Who is granted
    /// * `on` - Whether the name is a table's or a bucket's
    /// * `name` - The table or bucket, as the schema spells it, or `*`
    /// * `privileges` - What is granted
    ///
    /// # Examples
    ///
    /// ```
    /// use shoal_proto::shared::grants::{GrantOn, Grants, Privileges};
    ///
    /// let mut grants = Grants::default();
    /// assert!(grants.grant_on("reader", GrantOn::Bucket, "Posters", Privileges::READ));
    /// assert_eq!(grants.on_bucket("reader", "Posters"), Privileges::READ);
    /// assert_eq!(grants.on_table("reader", "Posters"), Privileges::NONE);
    /// ```
    pub fn grant_on(
        &mut self,
        principal: &str,
        on: GrantOn,
        name: &str,
        privileges: Privileges,
    ) -> bool {
        // what the principal holds on this name now, if anything
        let held = self
            .principals
            .entry(principal.to_string())
            .or_default()
            .of_mut(on)
            .entry(name.to_string())
            .or_default();
        let granted = held.union(privileges);
        let changed = granted != *held;
        *held = granted;
        // a grant of nothing leaves no empty entry behind
        self.prune(principal);
        changed
    }

    /// Take privileges a grant on a table gave a principal back
    ///
    /// Returns whether anything changed. A revoke on one table takes nothing from what `*`
    /// grants, since there are no negative grants.
    ///
    /// # Arguments
    ///
    /// * `principal` - Who is revoked
    /// * `table` - The name the grant was made on, as the schema spells it, or `*`
    /// * `privileges` - What is taken back
    pub fn revoke(&mut self, principal: &str, table: &str, privileges: Privileges) -> bool {
        // a revoke on a table is a revoke on the first kind of thing
        self.revoke_on(principal, GrantOn::Table, table, privileges)
    }

    /// Take privileges a grant on a table or a bucket gave a principal back
    ///
    /// Returns whether anything changed. A revoke on one name takes nothing from what `*`
    /// grants, since there are no negative grants.
    ///
    /// # Arguments
    ///
    /// * `principal` - Who is revoked
    /// * `on` - Whether the name is a table's or a bucket's
    /// * `name` - The name the grant was made on, as the schema spells it, or `*`
    /// * `privileges` - What is taken back
    pub fn revoke_on(
        &mut self,
        principal: &str,
        on: GrantOn,
        name: &str,
        privileges: Privileges,
    ) -> bool {
        // a principal or a name with no grant has nothing to take back
        let Some(held) = self
            .principals
            .get_mut(principal)
            .and_then(|grants| grants.of_mut(on).get_mut(name))
        else {
            return false;
        };
        let kept = held.without(privileges);
        let changed = kept != *held;
        *held = kept;
        // a grant left holding nothing is removed, and so is a principal left with none
        self.prune(principal);
        changed
    }

    /// Remove the grants a principal holds nothing under, and the principal if none are left
    ///
    /// # Arguments
    ///
    /// * `principal` - The principal to tidy
    fn prune(&mut self, principal: &str) {
        if let Some(grants) = self.principals.get_mut(principal) {
            // a grant holding nothing goes, of either kind
            grants.tables.retain(|_, privileges| !privileges.is_empty());
            grants
                .buckets
                .retain(|_, privileges| !privileges.is_empty());
            // and a principal goes only once it holds nothing of any kind
            if grants.tables.is_empty() && grants.buckets.is_empty() {
                self.principals.remove(principal);
            }
        }
    }

    /// What a principal holds on a table, through its grant on the name and on `*`
    ///
    /// # Arguments
    ///
    /// * `principal` - The principal
    /// * `table` - The table, as the schema spells it
    #[must_use]
    pub fn on_table(&self, principal: &str, table: &str) -> Privileges {
        self.principals
            .get(principal)
            .map_or(Privileges::NONE, |grants| grants.on_table(table))
    }

    /// What a principal holds on a bucket, through its grant on the name and on `*`
    ///
    /// # Arguments
    ///
    /// * `principal` - The principal
    /// * `bucket` - The bucket, by its marker's name
    #[must_use]
    pub fn on_bucket(&self, principal: &str, bucket: &str) -> Privileges {
        self.principals
            .get(principal)
            .map_or(Privileges::NONE, |grants| grants.on_bucket(bucket))
    }

    /// Whether the catalog grants nothing to anybody
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.principals.values().all(PrincipalGrants::is_empty)
    }

    /// The catalog with some privileges taken out of every grant, and every grant that held them
    ///
    /// A cluster commits no `scan` before its scans' wire version is activated, so the grants a
    /// bootstrap seeds are committed without it, and a deploy tool grants again what held it once
    /// it has activated that version ([F151](../../../docs/src/features/scan-wire-version.md)).
    /// Each grant that held any of `privileges` is returned whole, as written, so granting it again
    /// gives back exactly what was asked for.
    ///
    /// # Arguments
    ///
    /// * `privileges` - What is held out
    ///
    /// # Examples
    ///
    /// ```
    /// use shoal_proto::shared::grants::{GrantOn, Grants, Privileges};
    ///
    /// let mut grants = Grants::default();
    /// grants.grant("exporter", "Movie", Privileges::READ.union(Privileges::SCAN));
    /// grants.grant("reader", "Movie", Privileges::READ);
    /// let (kept, held) = grants.held_out(Privileges::SCAN);
    /// assert_eq!(kept.on_table("exporter", "Movie"), Privileges::READ);
    /// assert_eq!(kept.on_table("reader", "Movie"), Privileges::READ);
    /// assert_eq!(
    ///     held,
    ///     vec![("exporter".to_string(), GrantOn::Table, "Movie".to_string(), Privileges::READ.union(Privileges::SCAN))]
    /// );
    /// ```
    #[must_use]
    pub fn held_out(&self, privileges: Privileges) -> (Grants, Vec<(String, GrantOn, String, Privileges)>) {
        // the catalog as it would be committed, and what it no longer says
        let mut kept = self.clone();
        let mut held = Vec::new();
        for (principal, grants) in &self.principals {
            // a table's grants, then a bucket's, each in its name's order
            for on in [GrantOn::Table, GrantOn::Bucket] {
                for (name, granted) in grants.of(on) {
                    if granted.intersects(privileges) {
                        held.push((principal.clone(), on, name.clone(), *granted));
                        kept.revoke_on(principal, on, name, privileges);
                    }
                }
            }
        }
        (kept, held)
    }

    /// Check every grant names a principal, and a table or a bucket the schema serves, or `*`
    ///
    /// # Arguments
    ///
    /// * `served` - What the schema serves that a grant can name
    ///
    /// # Errors
    ///
    /// The first grant that names nobody, a table or bucket the schema does not serve, or a
    /// table a bucket generated.
    pub fn check(&self, served: &Served<'_>) -> Result<(), GrantError> {
        for (principal, grants) in &self.principals {
            // a grant to the empty name could never be held by a connection
            if principal.trim().is_empty() {
                return Err(GrantError::NoPrincipal);
            }
            // every table it names, and every bucket
            for table in grants.tables.keys() {
                check_table(principal, table, served)?;
            }
            for bucket in grants.buckets.keys() {
                check_bucket(principal, bucket, served)?;
            }
        }
        Ok(())
    }
}

/// Check a name a grant is made on is one the schema serves, of the kind the grant says, or `*`
///
/// # Arguments
///
/// * `principal` - The principal the grant is for, for the refusal
/// * `on` - Whether the name is a table's or a bucket's
/// * `name` - The name the grant is made on
/// * `served` - What the schema serves that a grant can name
///
/// # Errors
///
/// When the name is not one the schema serves of that kind, or is a table a bucket generated.
pub fn check_grant(
    principal: &str,
    on: GrantOn,
    name: &str,
    served: &Served<'_>,
) -> Result<(), GrantError> {
    match on {
        GrantOn::Table => check_table(principal, name, served),
        GrantOn::Bucket => check_bucket(principal, name, served),
    }
}

/// Check a table a grant names is one a client can query, or `*`
///
/// # Arguments
///
/// * `principal` - The principal the grant is for, for the refusal
/// * `table` - The table the grant names
/// * `served` - What the schema serves that a grant can name
///
/// # Errors
///
/// When the name is a table a bucket generated, or neither a served table nor `*`.
pub fn check_table(principal: &str, table: &str, served: &Served<'_>) -> Result<(), GrantError> {
    // every table, or one the schema declares under exactly this name
    if table == EVERY_TABLE || served.tables.contains(&table) {
        return Ok(());
    }
    // a table a bucket generated is refused by name, with the bucket to grant on instead
    if let Some((_, bucket)) = served.generated.iter().find(|(name, _)| *name == table) {
        return Err(GrantError::GeneratedTable {
            principal: principal.to_string(),
            table: table.to_string(),
            bucket: (*bucket).to_string(),
        });
    }
    Err(GrantError::UnknownTable {
        principal: principal.to_string(),
        table: table.to_string(),
        served: served
            .tables
            .iter()
            .map(|name| (*name).to_string())
            .collect(),
    })
}

/// Check a bucket a grant names is one the schema declares, or `*`
///
/// # Arguments
///
/// * `principal` - The principal the grant is for, for the refusal
/// * `bucket` - The bucket the grant names
/// * `served` - What the schema serves that a grant can name
///
/// # Errors
///
/// When the name is neither a declared bucket nor `*`.
pub fn check_bucket(principal: &str, bucket: &str, served: &Served<'_>) -> Result<(), GrantError> {
    // every bucket, or one the schema declares under exactly this name
    if bucket == EVERY_BUCKET || served.buckets.contains(&bucket) {
        return Ok(());
    }
    Err(GrantError::UnknownBucket {
        principal: principal.to_string(),
        bucket: bucket.to_string(),
        served: served
            .buckets
            .iter()
            .map(|name| (*name).to_string())
            .collect(),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Every spelling a file or a command uses parses to the set it names, and nothing else does
    #[test]
    fn privileges_parse_from_their_names() {
        assert_eq!(Privileges::parse("read").unwrap(), Privileges::READ);
        assert_eq!(Privileges::parse("write").unwrap(), Privileges::WRITE);
        assert_eq!(
            Privileges::parse("read,write").unwrap(),
            Privileges::READ_WRITE
        );
        assert_eq!(
            Privileges::parse(" Write , READ ").unwrap(),
            Privileges::READ_WRITE
        );
        assert_eq!(Privileges::parse("scan").unwrap(), Privileges::SCAN);
        assert_eq!(
            Privileges::parse("read, scan").unwrap(),
            Privileges::READ.union(Privileges::SCAN)
        );
        // `all` is every privilege, scanning with it (Q39, 2026-11-10)
        assert_eq!(Privileges::parse("all").unwrap(), Privileges::ALL);
        assert_eq!(
            Privileges::parse("read, write, scan").unwrap(),
            Privileges::ALL
        );
        // a name that is not a privilege is refused by name, never read as nothing
        assert_eq!(
            Privileges::parse("read,delete"),
            Err(GrantError::UnknownPrivilege("delete".to_string()))
        );
        assert_eq!(Privileges::parse(""), Err(GrantError::NoPrivileges));
        assert_eq!(Privileges::parse(" , "), Err(GrantError::NoPrivileges));
    }

    /// Neither privilege implies the other, and a query asks for exactly one of them
    #[test]
    fn read_and_write_are_separate() {
        assert!(!Privileges::READ.contains(Privileges::WRITE));
        assert!(!Privileges::WRITE.contains(Privileges::READ));
        assert!(Privileges::ALL.contains(Privileges::READ));
        assert!(Privileges::ALL.contains(Privileges::WRITE));
        assert!(!Privileges::NONE.contains(Privileges::READ));
        assert_eq!(Privileges::for_query(false), Privileges::READ);
        assert_eq!(Privileges::for_query(true), Privileges::WRITE);
        assert_eq!(
            Privileges::READ_WRITE.without(Privileges::WRITE),
            Privileges::READ
        );
        assert_eq!(Privileges::NONE.to_string(), "nothing");
        assert_eq!(Privileges::READ_WRITE.to_string(), "read, write");
        assert_eq!(Privileges::ALL.to_string(), "read, write, scan");
    }

    /// A catalog with `scan` held out keeps every other privilege of every grant, drops a grant of
    /// `scan` alone, commits `all` as reading and writing, and names each grant it changed, whole
    /// ([Resolved #404](../../../docs/src/appendix/resolved/seeded-scan-grants.md))
    #[test]
    fn scan_held_out_of_a_catalog_names_every_grant_it_changed() {
        let mut grants = Grants::default();
        grants.grant("admin", EVERY_TABLE, Privileges::ALL);
        grants.grant("exporter", "Movie", Privileges::READ.union(Privileges::SCAN));
        grants.grant("reader", "Movie", Privileges::READ);
        grants.grant_on("scanner", GrantOn::Bucket, "Posters", Privileges::SCAN);
        let (kept, held) = grants.held_out(Privileges::SCAN);
        // what is committed holds no scan anywhere, and everything else
        assert_eq!(kept.on_table("admin", "Movie"), Privileges::READ_WRITE);
        assert_eq!(kept.on_table("exporter", "Movie"), Privileges::READ);
        assert_eq!(kept.on_table("reader", "Movie"), Privileges::READ);
        assert_eq!(kept.on_bucket("scanner", "Posters"), Privileges::NONE);
        assert!(!kept.principals.contains_key("scanner"), "a principal left holding nothing is gone");
        // and each grant that lost it is named, as the configuration wrote it
        assert_eq!(
            held,
            vec![
                ("admin".to_string(), GrantOn::Table, EVERY_TABLE.to_string(), Privileges::ALL),
                (
                    "exporter".to_string(),
                    GrantOn::Table,
                    "Movie".to_string(),
                    Privileges::READ.union(Privileges::SCAN)
                ),
                ("scanner".to_string(), GrantOn::Bucket, "Posters".to_string(), Privileges::SCAN),
            ]
        );
        // a catalog with no scan in it is its own, and names nothing
        let (same, none) = kept.held_out(Privileges::SCAN);
        assert_eq!(same, kept);
        assert!(none.is_empty());
    }

    /// `all` is read, write and scan, never `critical`: the Critical latency level is granted by name alone (Q63, F173)
    #[test]
    fn all_never_includes_critical() {
        // nothing but its own name holds it
        assert!(!Privileges::ALL.contains(Privileges::CRITICAL));
        assert_eq!(Privileges::ALL, Privileges::READ_WRITE.union(Privileges::SCAN));
        for other in [Privileges::READ, Privileges::WRITE, Privileges::SCAN, Privileges::READ_WRITE] {
            assert!(!other.contains(Privileges::CRITICAL), "{other} holds critical");
            assert!(!Privileges::CRITICAL.contains(other), "critical holds {other}");
        }
        // `all` parsed is `all` without it, and critical beside it is written by name
        assert_eq!(Privileges::parse("all").unwrap(), Privileges::ALL);
        assert_eq!(Privileges::parse("critical").unwrap(), Privileges::CRITICAL);
        let every = Privileges::parse("all, critical").unwrap();
        assert_eq!(every, Privileges::ALL.union(Privileges::CRITICAL));
        assert_eq!(every.written(), vec!["all", "critical"]);
        assert_eq!(Privileges::ALL.written(), vec!["all"]);
        assert_eq!(Privileges::READ.union(Privileges::CRITICAL).written(), vec!["read", "critical"]);
        assert_eq!(every.to_string(), "read, write, scan, critical");
        // a catalog reads it and writes it back as it was granted
        let grants: Grants = serde_yaml::from_str(
            "urgent:\n  tables:\n    Movie: [read, critical]\n    Review: all\n    Credit: [all, critical]\n",
        )
        .unwrap();
        assert!(grants.on_table("urgent", "Movie").contains(Privileges::CRITICAL));
        assert!(!grants.on_table("urgent", "Review").contains(Privileges::CRITICAL));
        assert_eq!(grants.on_table("urgent", "Credit"), every);
        let again: Grants = serde_yaml::from_str(&serde_yaml::to_string(&grants).unwrap()).unwrap();
        assert_eq!(again, grants);
    }

    /// `all` is read, write and scan, never `standard`: Standard on a whole scan, a listing or an aggregate is granted
    /// by name alone, and `critical` admits it too (Q67,
    /// [Resolved #537](../../../docs/src/appendix/resolved/standard-scans-granted.md))
    #[test]
    fn all_never_includes_standard() {
        // nothing but its own name holds it, critical neither
        assert!(!Privileges::ALL.contains(Privileges::STANDARD));
        for other in [Privileges::READ, Privileges::WRITE, Privileges::SCAN, Privileges::READ_WRITE, Privileges::CRITICAL] {
            assert!(!other.contains(Privileges::STANDARD), "{other} holds standard");
            assert!(!Privileges::STANDARD.contains(other), "standard holds {other}");
        }
        // parsed by its name, and written beside `all` and before `critical`
        assert_eq!(Privileges::parse("standard").unwrap(), Privileges::STANDARD);
        assert_eq!(Privileges::parse("Standard, scan").unwrap(), Privileges::STANDARD.union(Privileges::SCAN));
        let every = Privileges::parse("all, standard, critical").unwrap();
        assert_eq!(every, Privileges::ALL.union(Privileges::STANDARD).union(Privileges::CRITICAL));
        assert_eq!(every.written(), vec!["all", "standard", "critical"]);
        assert_eq!(Privileges::ALL.union(Privileges::STANDARD).written(), vec!["all", "standard"]);
        assert_eq!(Privileges::SCAN.union(Privileges::STANDARD).written(), vec!["scan", "standard"]);
        assert_eq!(every.to_string(), "read, write, scan, standard, critical");
        // an unknown name's refusal lists it among the privileges
        let refused = Privileges::parse("urgent").unwrap_err().to_string();
        assert!(refused.contains("standard"), "{refused}");
        // a catalog reads it and writes it back as it was granted
        let grants: Grants = serde_yaml::from_str(
            "viewer:\n  tables:\n    Movie: [scan, standard]\n    Review: all\n  buckets:\n    Posters: [all, standard]\n",
        )
        .unwrap();
        assert!(grants.on_table("viewer", "Movie").contains(Privileges::STANDARD));
        assert!(!grants.on_table("viewer", "Review").contains(Privileges::STANDARD));
        assert_eq!(grants.on_bucket("viewer", "Posters"), Privileges::ALL.union(Privileges::STANDARD));
        let again: Grants = serde_yaml::from_str(&serde_yaml::to_string(&grants).unwrap()).unwrap();
        assert_eq!(again, grants);
    }

    /// A level above its kind's default takes that level's grant, and one at or below it none: Critical takes
    /// `critical` on every kind, Standard takes `standard` or `critical` on a whole scan, a listing or an aggregate,
    /// and Bulk or no level takes nothing (Q67, [Resolved #537](../../../docs/src/appendix/resolved/standard-scans-granted.md))
    #[test]
    fn a_level_above_its_kinds_default_takes_its_grant() {
        use crate::shared::levels::{LatencyLevel, RequestKind};
        // the kinds, by their defaults
        let bulk_kinds = [RequestKind::Scan, RequestKind::Listing, RequestKind::Aggregate];
        let standard_kinds = [RequestKind::Queries, RequestKind::Object, RequestKind::Ordered];
        // the principals: `all`, `all` and `standard`, `read` and `critical`, and `standard` alone
        let all = Privileges::ALL;
        let all_standard = Privileges::ALL.union(Privileges::STANDARD);
        let read_critical = Privileges::READ.union(Privileges::CRITICAL);
        let standard = Privileges::STANDARD;
        for kind in bulk_kinds.into_iter().chain(standard_kinds) {
            // no level, and Bulk, ask nothing of anyone
            for held in [Privileges::NONE, all, all_standard, read_critical, standard] {
                assert!(held.admits(kind, None), "{held} on {kind:?} unnamed");
                assert!(held.admits(kind, Some(LatencyLevel::Bulk)), "{held} on {kind:?} at bulk");
            }
            // Critical asks critical, which standard never admits
            assert_eq!(Privileges::needed_for(kind, Some(LatencyLevel::Critical)), Privileges::CRITICAL);
            assert!(read_critical.admits(kind, Some(LatencyLevel::Critical)), "{kind:?}");
            for held in [all, all_standard, standard] {
                assert!(!held.admits(kind, Some(LatencyLevel::Critical)), "{held} on {kind:?} at critical");
            }
        }
        // Standard above a Bulk default asks standard or critical, which all never holds
        for kind in bulk_kinds {
            let needed = Privileges::needed_for(kind, Some(LatencyLevel::Standard));
            assert_eq!(needed, Privileges::STANDARD.union(Privileges::CRITICAL), "{kind:?}");
            assert!(!all.admits(kind, Some(LatencyLevel::Standard)), "{kind:?}");
            assert!(!Privileges::NONE.admits(kind, Some(LatencyLevel::Standard)), "{kind:?}");
            for held in [all_standard, read_critical, standard] {
                assert!(held.admits(kind, Some(LatencyLevel::Standard)), "{held} on {kind:?} at standard");
            }
        }
        // while Standard at a Standard default asks nothing
        for kind in standard_kinds {
            assert_eq!(Privileges::needed_for(kind, Some(LatencyLevel::Standard)), Privileges::NONE, "{kind:?}");
            assert!(Privileges::NONE.admits(kind, Some(LatencyLevel::Standard)), "{kind:?}");
        }
    }

    /// A cluster holds out each privilege until its wire version is activated: `scan` below 18, `critical` below 30,
    /// `standard` below 31
    #[test]
    fn each_privilege_is_held_out_until_its_wire_version() {
        use crate::shared::protocol::{LEVELS_WIRE_VERSION, SCAN_WIRE_VERSION};
        // below scans both, past scans critical alone, and from levels nothing
        let scans = SCAN_WIRE_VERSION;
        let levels = LEVELS_WIRE_VERSION;
        // and standard held out until its own version past them (Resolved #537)
        let standard = crate::shared::protocol::STANDARD_GRANT_WIRE_VERSION;
        let gated = Privileges::CRITICAL.union(Privileges::STANDARD);
        assert_eq!(Privileges::held_below(scans - 1), Privileges::SCAN.union(gated));
        assert_eq!(Privileges::held_below(scans), gated);
        assert_eq!(Privileges::held_below(levels - 1), gated);
        assert_eq!(Privileges::held_below(levels), Privileges::STANDARD);
        assert_eq!(Privileges::held_below(standard - 1), Privileges::STANDARD);
        assert_eq!(Privileges::held_below(standard), Privileges::NONE);
        // a catalog held out below levels keeps everything but critical, and names each grant that held it
        let mut grants = Grants::default();
        grants.grant("urgent", "Movie", Privileges::READ.union(Privileges::CRITICAL));
        grants.grant("owner", "Movie", Privileges::ALL);
        let (kept, held) = grants.held_out(Privileges::held_below(scans));
        assert_eq!(kept.on_table("urgent", "Movie"), Privileges::READ);
        assert_eq!(kept.on_table("owner", "Movie"), Privileges::ALL);
        assert_eq!(
            held,
            vec![(
                "urgent".to_string(),
                GrantOn::Table,
                "Movie".to_string(),
                Privileges::READ.union(Privileges::CRITICAL)
            )]
        );
    }

    /// A grant naming a privilege its wire version holds out is refused whole, never lowered to the rest, and `all`
    /// below scans is reading and writing as it always was (Resolved #540)
    #[test]
    fn a_grant_naming_a_privilege_its_wire_holds_out_is_refused_whole() {
        use crate::shared::protocol::{LEVELS_WIRE_VERSION, SCAN_WIRE_VERSION};
        // the versions just short of each privilege's, and the sets asked for
        let below_levels = LEVELS_WIRE_VERSION - 1;
        let below_scans = SCAN_WIRE_VERSION - 1;
        let read_critical = Privileges::READ.union(Privileges::CRITICAL);
        let all_critical = Privileges::ALL.union(Privileges::CRITICAL);
        let read_scan = Privileges::READ.union(Privileges::SCAN);
        let read_scan_critical = read_scan.union(Privileges::CRITICAL);
        // the text of a refusal, failing the test if anything was committed instead
        let refusal = |asked: Privileges, activated: u8| match asked.committed_at(activated) {
            Err(error @ GrantError::NotYetGrantable { .. }) => error.to_string(),
            other => panic!("[{asked}] at wire {activated} gave {other:?}"),
        };
        // below levels critical is refused whatever stands beside it, naming the version it waits on
        for asked in [read_critical, Privileges::CRITICAL, all_critical] {
            let text = refusal(asked, below_levels);
            assert!(text.contains("critical"), "{text}");
            assert!(text.contains(&LEVELS_WIRE_VERSION.to_string()), "{text}");
            assert!(text.contains("nothing was committed"), "{text}");
        }
        // while `all` there names nothing held out, and is committed as itself
        assert_eq!(Privileges::ALL.committed_at(below_levels), Ok(Privileges::ALL));
        // below scans a scan named is refused, and `all` commits reading and writing as it always did
        let text = refusal(read_scan, below_scans);
        assert!(text.contains("scan"), "{text}");
        assert!(text.contains(&SCAN_WIRE_VERSION.to_string()), "{text}");
        assert_eq!(Privileges::ALL.committed_at(below_scans), Ok(Privileges::READ_WRITE));
        // `all` beside critical is refused for critical alone, since its scan was never named
        let text = refusal(all_critical, below_scans);
        assert!(text.contains("critical") && !text.contains("scan"), "{text}");
        // and a grant naming both is refused naming both, holding exactly what was named and held out
        let text = refusal(read_scan_critical, below_scans);
        assert!(text.contains("scan") && text.contains("critical"), "{text}");
        assert_eq!(
            read_scan_critical.committed_at(below_scans),
            Err(GrantError::NotYetGrantable {
                held: Privileges::SCAN.union(Privileges::CRITICAL),
                activated: below_scans,
            })
        );
        // from levels every set is committed as asked
        for asked in [read_critical, Privileges::CRITICAL, all_critical, read_scan, read_scan_critical, Privileges::ALL] {
            assert_eq!(asked.committed_at(LEVELS_WIRE_VERSION), Ok(asked));
        }
    }

    /// Reading a table by key never reaches a scan of it, and `all` does
    ///
    /// A scan reads a table whole, so it is a privilege of its own: `read` does not imply it,
    /// nor does `write`, and only `all` or its own name grants it.
    #[test]
    fn scan_is_a_privilege_of_its_own() {
        assert!(!Privileges::READ.contains(Privileges::SCAN));
        assert!(!Privileges::WRITE.contains(Privileges::SCAN));
        assert!(!Privileges::READ_WRITE.contains(Privileges::SCAN));
        assert!(!Privileges::SCAN.contains(Privileges::READ));
        assert!(Privileges::ALL.contains(Privileges::SCAN));
        assert!(Privileges::ALL.contains(Privileges::READ_WRITE));
        assert_eq!(
            Privileges::ALL.without(Privileges::SCAN),
            Privileges::READ_WRITE
        );
        // a catalog reads the name, and holds it apart from reading by key
        let grants: Grants = serde_yaml::from_str(
            "exporter:\n  tables:\n    Movie: [read, scan]\n    Review: [read]\n    Credit: all\n",
        )
        .unwrap();
        assert!(grants.on_table("exporter", "Movie").contains(Privileges::SCAN));
        assert!(!grants.on_table("exporter", "Review").contains(Privileges::SCAN));
        assert_eq!(grants.on_table("exporter", "Credit"), Privileges::ALL);
    }

    /// Every privilege is written `all`, which a build from before scans reads
    ///
    /// A build that knows no `scan` refuses a list naming it, so a grant of everything, which a
    /// deploy tool of this build sends a cluster of that one, is written as the one name both
    /// read; any narrower set is written as its names.
    #[test]
    fn every_privilege_is_written_as_all() {
        assert_eq!(serde_json::to_string(&Privileges::ALL).unwrap(), r#"["all"]"#);
        assert_eq!(
            serde_json::to_string(&Privileges::READ_WRITE).unwrap(),
            r#"["read","write"]"#
        );
        assert_eq!(
            serde_json::to_string(&Privileges::READ.union(Privileges::SCAN)).unwrap(),
            r#"["read","scan"]"#
        );
        for privileges in [
            Privileges::READ,
            Privileges::SCAN,
            Privileges::READ_WRITE,
            Privileges::ALL,
        ] {
            let written = serde_json::to_string(&privileges).unwrap();
            assert_eq!(serde_json::from_str::<Privileges>(&written).unwrap(), privileges);
        }
    }

    /// A catalog reads from the YAML a config file writes, in both shapes, and refuses a key it
    /// does not know rather than reading a principal that holds nothing
    #[test]
    fn a_catalog_reads_from_yaml() {
        let grants: Grants = serde_yaml::from_str(
            "reader:\n  tables:\n    Movie: [read]\n    Review: read, write\nloader:\n  tables:\n    '*': [read, write]\n",
        )
        .expect("a catalog");
        assert_eq!(grants.on_table("reader", "Movie"), Privileges::READ);
        assert_eq!(grants.on_table("reader", "Review"), Privileges::READ_WRITE);
        assert_eq!(grants.on_table("reader", "Credit"), Privileges::NONE);
        assert_eq!(grants.on_table("loader", "Credit"), Privileges::READ_WRITE);
        assert_eq!(grants.on_table("nobody", "Movie"), Privileges::NONE);
        // a list written back reads back the same
        let written = serde_yaml::to_string(&grants).expect("written");
        let read: Grants = serde_yaml::from_str(&written).expect("read back");
        assert_eq!(read, grants);
        // a privilege nobody knows, and a key nobody knows, are refused
        assert!(
            serde_yaml::from_str::<Grants>("reader:\n  tables:\n    Movie: [delete]\n").is_err()
        );
        assert!(serde_yaml::from_str::<Grants>("reader:\n  roles:\n    admin: [read]\n").is_err());
        assert!(serde_yaml::from_str::<Grants>("reader:\n  tables:\n    Movie: []\n").is_err());
    }

    /// A bucket's grants read beside a table's, and a principal holding only them is kept
    ///
    /// Before F79 a `buckets` key was refused, as a key a later build would write. It is the
    /// second kind now, read the way `tables` is.
    #[test]
    fn a_catalog_holds_bucket_grants_beside_table_grants() {
        let grants: Grants = serde_yaml::from_str(
            "viewer:\n  buckets:\n    Posters: [read]\nloader:\n  tables:\n    Movie: [write]\n  buckets:\n    '*': all\n",
        )
        .expect("a catalog with buckets");
        assert_eq!(grants.on_bucket("viewer", "Posters"), Privileges::READ);
        assert_eq!(grants.on_bucket("viewer", "Stills"), Privileges::NONE);
        assert_eq!(grants.on_bucket("loader", "Stills"), Privileges::ALL);
        // a bucket's grant gives nothing on a table of the same name, and the other way round
        assert_eq!(grants.on_table("viewer", "Posters"), Privileges::NONE);
        assert_eq!(grants.on_bucket("loader", "Movie"), Privileges::ALL);
        assert_eq!(grants.on_table("loader", "Movie"), Privileges::WRITE);
        // a catalog of bucket grants alone is not empty, and writes back what it read
        assert!(!grants.is_empty());
        let written = serde_yaml::to_string(&grants).expect("written");
        let read: Grants = serde_yaml::from_str(&written).expect("read back");
        assert_eq!(read, grants);
        // a principal holding only a bucket grant is kept by a revoke of nothing else
        let mut held = Grants::default();
        assert!(held.grant_on("viewer", GrantOn::Bucket, "Posters", Privileges::READ));
        assert!(!held.revoke("viewer", "Posters", Privileges::READ));
        assert_eq!(held.on_bucket("viewer", "Posters"), Privileges::READ);
        // and leaves the catalog once its bucket grant is taken back
        assert!(held.revoke_on("viewer", GrantOn::Bucket, "Posters", Privileges::READ));
        assert!(held.principals.is_empty());
    }

    /// A grant adds to what is held, a revoke takes back what a grant on the same name gave and
    /// never what `*` gives, and each says whether anything changed
    #[test]
    fn grants_and_revokes_change_only_what_they_name() {
        let mut grants = Grants::default();
        assert!(grants.grant("reader", "Movie", Privileges::READ));
        assert!(grants.grant("reader", "Movie", Privileges::WRITE));
        assert!(!grants.grant("reader", "Movie", Privileges::READ_WRITE));
        assert_eq!(grants.on_table("reader", "Movie"), Privileges::READ_WRITE);
        assert!(grants.revoke("reader", "Movie", Privileges::WRITE));
        assert_eq!(grants.on_table("reader", "Movie"), Privileges::READ);
        // nothing held is nothing to take back
        assert!(!grants.revoke("reader", "Movie", Privileges::WRITE));
        assert!(!grants.revoke("nobody", "Movie", Privileges::READ));
        // a grant on every table is not subtracted from by a revoke of one
        assert!(grants.grant("reader", EVERY_TABLE, Privileges::READ));
        assert!(grants.revoke("reader", "Movie", Privileges::READ));
        assert_eq!(grants.on_table("reader", "Movie"), Privileges::READ);
        // and a principal left holding nothing is gone from the catalog
        assert!(grants.revoke("reader", EVERY_TABLE, Privileges::ALL));
        assert!(grants.principals.is_empty());
        assert!(grants.is_empty());
    }

    /// A grant naming a table the schema does not serve is refused by name, and `*` is not one
    #[test]
    fn a_grant_on_a_table_nobody_serves_is_refused() {
        let mut grants = Grants::default();
        grants.grant("reader", "Movie", Privileges::READ);
        grants.grant("reader", EVERY_TABLE, Privileges::READ);
        let served = Served::tables(&["Movie", "Review"]);
        assert_eq!(grants.check(&served), Ok(()));
        grants.grant("reader", "Moive", Privileges::READ);
        match grants.check(&served) {
            Err(GrantError::UnknownTable { table, .. }) => assert_eq!(table, "Moive"),
            other => panic!("a misspelled table was accepted: {other:?}"),
        }
        let mut nobody = Grants::default();
        nobody.grant(" ", "Movie", Privileges::READ);
        assert_eq!(
            nobody.check(&Served::tables(&["Movie"])),
            Err(GrantError::NoPrincipal)
        );
    }

    /// A table grant on a table a bucket generated is refused with the bucket to grant on, and
    /// a bucket grant naming a bucket the schema does not declare is refused by name
    #[test]
    fn a_grant_on_a_generated_table_or_an_unknown_bucket_is_refused() {
        let served = Served {
            tables: vec!["Movie"],
            generated: vec![
                ("PostersObjectMeta", "Posters"),
                ("PostersStripeMeta", "Posters"),
            ],
            buckets: vec!["Posters"],
            volume_sets: Vec::new(),
            trees: Vec::new(),
        };
        // a table, a bucket and every bucket are each what a grant may name
        let mut grants = Grants::default();
        grants.grant("reader", "Movie", Privileges::READ);
        grants.grant_on("reader", GrantOn::Bucket, "Posters", Privileges::READ);
        grants.grant_on("reader", GrantOn::Bucket, EVERY_BUCKET, Privileges::READ);
        assert_eq!(grants.check(&served), Ok(()));
        // a generated table names the bucket it is reached through
        let mut generated = Grants::default();
        generated.grant("reader", "PostersStripeMeta", Privileges::WRITE);
        match generated.check(&served) {
            Err(GrantError::GeneratedTable { table, bucket, .. }) => {
                assert_eq!(table, "PostersStripeMeta");
                assert_eq!(bucket, "Posters");
            }
            other => panic!("a grant on a generated table was accepted: {other:?}"),
        }
        // a bucket's name is not a table's, and a misspelled bucket is nobody's
        assert!(matches!(
            check_grant("reader", GrantOn::Table, "Posters", &served),
            Err(GrantError::UnknownTable { .. })
        ));
        assert!(matches!(
            check_grant("reader", GrantOn::Bucket, "Postres", &served),
            Err(GrantError::UnknownBucket { .. })
        ));
        // and a table's name is not a bucket's
        assert!(matches!(
            check_grant("reader", GrantOn::Bucket, "Movie", &served),
            Err(GrantError::UnknownBucket { .. })
        ));
    }
}
