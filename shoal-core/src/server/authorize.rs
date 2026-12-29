//! Holding a client's principal to the grants in force
//! ([F77](../../../docs/src/features/authorization.md))
//!
//! The coordinating shard is where a client's bundle enters this node's routing, so it is where a
//! principal is held to its grants: a query on a table its principal holds no grant for is
//! answered `Unauthorized` by name before anything is routed. A node that receives a forwarded
//! share trusts the coordinator that sent it, as it trusts that coordinator's routing.
//!
//! The grants are compiled against the schema whenever they change, into one [`Privileges`] a
//! table by the table's position, so the check on a query is an index and a mask. A bucket's are
//! compiled the same way, by the bucket's position, for its operations to be checked against
//! ([F79](../../../docs/src/features/bucket-schema.md)).
//!
//! # Invariants
//!
//! **A connection with no principal is never held to the grants.** A client's exists only on a
//! server that requires no authentication, where nobody can be named, and that is every benchmark
//! and test that does not ask for authentication; the check costs such a bundle one load of an
//! empty map's length. Such a server names no users, or it refuses to start
//! ([Resolved #421](../../../docs/src/appendix/resolved/users-require-authentication.md)). The
//! node's own object lane and a peer's lane carry no principal either, and are unrestricted by it.
//!
//! **An admin holds every table.** `cluster.admins` can grant itself anything, so refusing it a
//! table would protect nothing; it is compiled to [`Access::Everything`], which skips the check.
//!
//! **A principal named nowhere holds nothing.** It compiles to a table of `NONE`, never to a
//! missing entry the check could read as "not restricted".
//!
//! **A table a bucket generated compiles to nothing for every principal but an admin**, whatever
//! `*` grants. The front door refuses a client's query of one before this check is reached, so this
//! is the second wall, not the first: a grant can never be what lets a client write a bucket's row.
//!
//! **An admin refusal names who asked, never the admins.** Every check of `cluster.admins`, the
//! walk's, a mutation's at the shard and at the control plane, and a stripe resolution's, refuses
//! through [`not_an_admin`], so none can hand an unprivileged caller the principals worth aiming at
//! ([Resolved #422](../../../docs/src/appendix/resolved/admin-refusal-names-no-admins.md)).

use std::collections::HashMap;
use std::rc::Rc;

use crate::shared::grants::{Grants, Privileges};
use crate::shared::protocol::admin::AdminError;
use crate::shared::protocol::error::ErrorCode;
use crate::shared::traits::QuerySupport;

/// The refusal answered to a principal `cluster.admins` does not name
///
/// It names who asked and what it may not do, and never the admins, as a grant refusal names
/// only its caller: a list of them would tell an unprivileged caller which principals to aim at
/// ([Resolved #422](../../../docs/src/appendix/resolved/admin-refusal-names-no-admins.md)). Every
/// admin check refuses through it, so none can name them again. The server's own audit event may
/// still name who asked; it is the reply that must not name the admins.
///
/// # Arguments
///
/// * `principal` - Who asked, if the connection authenticated
/// * `action` - What it may not do, such as `walk a table`
#[must_use]
pub(crate) fn not_an_admin(principal: Option<&str>, action: &str) -> AdminError {
    // name the caller, or say it authenticated as nobody
    let who = principal.unwrap_or("an unauthenticated connection");
    AdminError::new(
        ErrorCode::Unauthorized,
        format!("{who} may not {action}: it is not one of cluster.admins"),
    )
}

/// Which of a schema's declared tables a principal holds `critical` on
///
/// Compiled with its grants, so a Critical bundle is judged at its shard's drain without being read when its principal
/// holds `critical` on every declared table or on none, and read only when it holds it on some
/// ([item 538](../../../docs/src/appendix/resolved/critical-judged-by-table.md)).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Reach {
    /// Every table the schema declares, an admin's always
    Every,
    /// Some of them and not others
    Some,
    /// None of them
    None,
}

/// What one principal may do to this node's tables and buckets, as a shard compiled it
#[derive(Debug, Clone)]
pub enum Access {
    /// Anything to every table and every bucket: an admin's
    Everything,
    /// What it holds on each table and each bucket, by position among the schema's
    Granted {
        /// What it holds on each table, by the table's position among the schema's tables
        tables: Rc<[Privileges]>,
        /// What it holds on each bucket, by the bucket's position among the schema's buckets
        buckets: Rc<[Privileges]>,
        /// Which of the schema's declared tables it holds `critical` on, its buckets' generated tables left out
        critical: Reach,
    },
}

impl Access {
    /// What this access holds on a table
    ///
    /// # Arguments
    ///
    /// * `position` - The table's position among the schema's tables
    #[must_use]
    pub fn on(&self, position: usize) -> Privileges {
        match self {
            Access::Everything => Privileges::ALL,
            // a position past the schema is a table this build does not serve: nothing
            Access::Granted { tables, .. } => tables.get(position).copied().unwrap_or_default(),
        }
    }

    /// What this access holds on a bucket
    ///
    /// What the object store's operations are checked against, by the coordinator that checks a
    /// table's query ([F79](../../../docs/src/features/bucket-schema.md)).
    ///
    /// # Arguments
    ///
    /// * `position` - The bucket's position among the schema's buckets
    #[must_use]
    pub fn on_bucket(&self, position: usize) -> Privileges {
        match self {
            Access::Everything => Privileges::ALL,
            // a position past the schema is a bucket this build does not declare: nothing
            Access::Granted { buckets, .. } => buckets.get(position).copied().unwrap_or_default(),
        }
    }

    /// Whether this access allows what an operation on a bucket needs
    ///
    /// # Arguments
    ///
    /// * `position` - The bucket's position among the schema's buckets
    /// * `needed` - What the operation needs: `read` for a get or a stat, `write` for the rest
    #[must_use]
    pub fn allows_bucket(&self, position: usize, needed: Privileges) -> bool {
        self.on_bucket(position).contains(needed)
    }

    /// Whether this access allows everything, so no query of it needs checking
    #[must_use]
    pub const fn is_everything(&self) -> bool {
        matches!(self, Access::Everything)
    }

    /// Whether this access holds `critical` on any table or bucket, an admin's always: what lets a connection opened
    /// for Critical bundles be read and written in Critical's queue, and keeps it open
    /// ([F174](../../../docs/src/features/latency-levels-in-the-shard.md),
    /// [item 538](../../../docs/src/appendix/resolved/critical-judged-by-table.md))
    #[must_use]
    pub fn names_critical(&self) -> bool {
        match self {
            Access::Everything => true,
            // a grant of it anywhere: each message is still judged on its own table or bucket where its shard drains it
            Access::Granted { tables, buckets, .. } => tables
                .iter()
                .chain(buckets.iter())
                .any(|held| held.contains(Privileges::CRITICAL)),
        }
    }

    /// Which of the schema's declared tables this access holds `critical` on, an admin's every one
    ///
    /// What a Critical bundle is judged by at its shard's drain before anything of it is read: on every table it is
    /// admitted unread, on none it waits as Standard unread, and only on some is it read to find the tables it names
    /// ([item 538](../../../docs/src/appendix/resolved/critical-judged-by-table.md)).
    #[must_use]
    pub const fn critical_on_tables(&self) -> Reach {
        match self {
            Access::Everything => Reach::Every,
            Access::Granted { critical, .. } => *critical,
        }
    }

    /// Whether this access holds `critical` on a table, an admin's on every one
    ///
    /// # Arguments
    ///
    /// * `position` - The table's position among the schema's tables
    #[must_use]
    pub fn critical_on(&self, position: usize) -> bool {
        // an admin's holds everything, `critical` with it, though `all` never names it
        self.is_everything() || self.on(position).contains(Privileges::CRITICAL)
    }

    /// Whether this access holds `critical` on a bucket, an admin's on every one
    ///
    /// # Arguments
    ///
    /// * `position` - The bucket's position among the schema's buckets
    #[must_use]
    pub fn critical_on_bucket(&self, position: usize) -> bool {
        // an admin's holds everything, `critical` with it
        self.is_everything() || self.on_bucket(position).contains(Privileges::CRITICAL)
    }
}

/// Which of a principal's tables hold `critical`, its buckets' generated tables left out, since a client's query of
/// one is refused at the front door whoever asks
///
/// # Arguments
///
/// * `tables` - What the principal holds on each table, by position
/// * `positions` - The schema's tables and buckets
fn critical_reach(tables: &[Privileges], positions: &Positions<'_>) -> Reach {
    // whether each declared table holds it, counted
    let (mut held, mut declared) = (0usize, 0usize);
    for (privileges, table) in tables.iter().zip(positions.tables) {
        // a bucket's generated table is never named by a client's query that is served
        if positions.generated.iter().any(|(name, _)| name == table) {
            continue;
        }
        declared += 1;
        if privileges.contains(Privileges::CRITICAL) {
            held += 1;
        }
    }
    // every declared table, none, or some
    match held {
        0 => Reach::None,
        held if held == declared => Reach::Every,
        _ => Reach::Some,
    }
}

/// The tables and buckets of a schema, in the order their positions index
#[derive(Debug, Clone, Copy)]
pub struct Positions<'a> {
    /// Every table, generated ones included, in the order their positions index
    pub tables: &'a [&'a str],
    /// The tables buckets generated, each paired with its bucket
    pub generated: &'a [(&'a str, &'a str)],
    /// Every bucket, in the order their positions index
    pub buckets: &'a [&'a str],
}

impl Positions<'static> {
    /// The tables and buckets a schema declares, in the order their positions index
    #[must_use]
    pub fn of<S: QuerySupport>() -> Self {
        Positions {
            tables: S::table_names(),
            generated: S::generated_tables(),
            buckets: S::bucket_names(),
        }
    }
}

impl<'a> Positions<'a> {
    /// The tables of a schema with no bucket
    ///
    /// # Arguments
    ///
    /// * `tables` - Every table, in the order their positions index
    #[must_use]
    pub fn tables(tables: &'a [&'a str]) -> Self {
        Positions {
            tables,
            generated: &[],
            buckets: &[],
        }
    }
}

/// Who may do what to this node's tables, compiled from the grants and the admins in force
#[derive(Debug, Clone)]
pub struct Authorizer {
    /// Each principal the grants or the admins name, and what it may do
    principals: HashMap<String, Access>,
    /// What a principal named nowhere holds: nothing on any table or bucket
    nothing: Access,
}

impl Authorizer {
    /// Compile what every principal may do to each of the schema's tables and buckets
    ///
    /// # Arguments
    ///
    /// * `grants` - The grants in force
    /// * `admins` - The principals that may change the cluster, which hold everything
    /// * `positions` - The schema's tables and buckets, in the order their positions index
    #[must_use]
    pub fn compile(grants: &Grants, admins: &[String], positions: Positions<'_>) -> Self {
        // each granted principal's privileges on each table and bucket, the name's grant and
        // `*`'s together, and nothing on a table a bucket generated
        let mut principals = HashMap::with_capacity(grants.principals.len() + admins.len());
        for (principal, held) in &grants.principals {
            let tables: Rc<[Privileges]> = positions
                .tables
                .iter()
                .map(|table| {
                    // a generated table is reached through its bucket alone, `*` or not
                    if positions.generated.iter().any(|(name, _)| name == table) {
                        Privileges::NONE
                    } else {
                        held.on_table(table)
                    }
                })
                .collect();
            let buckets: Rc<[Privileges]> = positions
                .buckets
                .iter()
                .map(|bucket| held.on_bucket(bucket))
                .collect();
            // and which of its declared tables hold `critical`, for a Critical bundle judged at a shard's drain
            let critical = critical_reach(&tables, &positions);
            principals.insert(principal.clone(), Access::Granted { tables, buckets, critical });
        }
        // an admin can grant itself anything, so it holds everything whatever it was granted
        for admin in admins {
            principals.insert(admin.clone(), Access::Everything);
        }
        Authorizer {
            principals,
            nothing: Access::Granted {
                tables: vec![Privileges::NONE; positions.tables.len()].into(),
                buckets: vec![Privileges::NONE; positions.buckets.len()].into(),
                critical: Reach::None,
            },
        }
    }

    /// What a principal may do to each table
    ///
    /// # Arguments
    ///
    /// * `principal` - The name the connection authenticated as
    #[must_use]
    pub fn access(&self, principal: &str) -> Access {
        self.held_by(principal).clone()
    }

    /// What a principal may do to each table and bucket, borrowed where [`Authorizer::access`] clones
    ///
    /// For a judgment made under a borrow of the shard's compiled grants that is let go of before anything awaits, as
    /// a Critical message's at its shard's drain is
    /// ([item 538](../../../docs/src/appendix/resolved/critical-judged-by-table.md)).
    ///
    /// # Arguments
    ///
    /// * `principal` - The name the connection authenticated as
    #[must_use]
    pub fn held_by(&self, principal: &str) -> &Access {
        // a principal named nowhere holds nothing
        self.principals.get(principal).unwrap_or(&self.nothing)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::shared::grants::EVERY_TABLE;

    /// A principal holds what its grants name on each table, `*` adding to every one of them, an
    /// admin holds everything, and a principal named nowhere holds nothing
    #[test]
    fn grants_compile_to_a_privilege_a_table() {
        let tables = ["Movie", "Review", "Credit"];
        let mut grants = Grants::default();
        grants.grant("reader", "Movie", Privileges::READ);
        grants.grant("reader", "Review", Privileges::WRITE);
        grants.grant("auditor", EVERY_TABLE, Privileges::READ);
        grants.grant("auditor", "Credit", Privileges::WRITE);
        let authorizer =
            Authorizer::compile(&grants, &["admin".to_string()], Positions::tables(&tables));
        let reader = authorizer.access("reader");
        assert_eq!(reader.on(0), Privileges::READ);
        assert_eq!(reader.on(1), Privileges::WRITE);
        assert_eq!(reader.on(2), Privileges::NONE);
        let auditor = authorizer.access("auditor");
        assert_eq!(auditor.on(0), Privileges::READ);
        assert_eq!(auditor.on(2), Privileges::READ_WRITE);
        // the admin skips the check whatever it was granted
        assert!(authorizer.access("admin").is_everything());
        // nobody named holds nothing, on every table and past the last
        let stranger = authorizer.access("stranger");
        assert!(!stranger.is_everything());
        for position in 0..=tables.len() {
            assert_eq!(stranger.on(position), Privileges::NONE);
        }
    }

    /// A bucket's grants compile beside a table's, by the bucket's position, and a table a
    /// bucket generated compiles to nothing for every principal but an admin, `*` or not (F79)
    #[test]
    fn grants_compile_to_a_privilege_a_bucket_and_nothing_on_a_generated_table() {
        use crate::shared::grants::{GrantOn, EVERY_BUCKET};
        // a schema of one table and one bucket, its two tables in the bucket's place
        let tables = ["Movie", "PostersObjectMeta", "PostersStripeMeta"];
        let generated = [
            ("PostersObjectMeta", "Posters"),
            ("PostersStripeMeta", "Posters"),
        ];
        let buckets = ["Posters", "Stills"];
        let positions = Positions {
            tables: &tables,
            generated: &generated,
            buckets: &buckets,
        };
        let mut grants = Grants::default();
        grants.grant("everything", EVERY_TABLE, Privileges::ALL);
        grants.grant_on("viewer", GrantOn::Bucket, "Posters", Privileges::READ);
        grants.grant_on("loader", GrantOn::Bucket, EVERY_BUCKET, Privileges::ALL);
        let authorizer = Authorizer::compile(&grants, &["admin".to_string()], positions);
        // `*` on every table reaches the declared one and neither generated one
        let everything = authorizer.access("everything");
        assert_eq!(everything.on(0), Privileges::ALL);
        assert_eq!(everything.on(1), Privileges::NONE);
        assert_eq!(everything.on(2), Privileges::NONE);
        assert_eq!(everything.on_bucket(0), Privileges::NONE);
        // a bucket's grant holds on its bucket alone, and `*` on every bucket
        let viewer = authorizer.access("viewer");
        assert!(viewer.allows_bucket(0, Privileges::READ));
        assert!(!viewer.allows_bucket(0, Privileges::WRITE));
        assert!(!viewer.allows_bucket(1, Privileges::READ));
        let loader = authorizer.access("loader");
        assert!(loader.allows_bucket(0, Privileges::WRITE));
        assert!(loader.allows_bucket(1, Privileges::WRITE));
        // nobody named holds nothing on any bucket, past the last included
        let stranger = authorizer.access("stranger");
        for position in 0..=buckets.len() {
            assert_eq!(stranger.on_bucket(position), Privileges::NONE);
        }
        // and an admin holds every bucket
        assert!(authorizer.access("admin").allows_bucket(1, Privileges::ALL));
    }

    /// A principal names Critical where it holds `critical` on any table or bucket, and an admin always, while `all`
    /// alone and a principal named nowhere never do (F174)
    #[test]
    fn critical_on_any_table_or_bucket_names_critical() {
        use crate::shared::grants::{GrantOn, EVERY_TABLE};
        let tables = ["Movie", "Review"];
        let buckets = ["Posters"];
        let positions = Positions {
            tables: &tables,
            generated: &[],
            buckets: &buckets,
        };
        let mut grants = Grants::default();
        grants.grant("reader", EVERY_TABLE, Privileges::ALL);
        grants.grant("pager", "Review", Privileges::READ.union(Privileges::CRITICAL));
        grants.grant_on("viewer", GrantOn::Bucket, "Posters", Privileges::READ.union(Privileges::CRITICAL));
        let authorizer = Authorizer::compile(&grants, &["admin".to_string()], positions);
        assert!(!authorizer.access("reader").names_critical(), "all never holds critical");
        assert!(authorizer.access("pager").names_critical());
        assert!(authorizer.access("viewer").names_critical());
        assert!(authorizer.access("admin").names_critical());
        assert!(!authorizer.access("stranger").names_critical());
    }

    /// Which declared tables a principal holds `critical` on is compiled with its grants, a bucket's generated tables left
    /// out, and borrowed as it is cloned (item 538)
    #[test]
    fn critical_reach_counts_the_declared_tables_alone() {
        use crate::shared::grants::{GrantOn, EVERY_TABLE};
        // a schema of two tables and one bucket, its two tables in the bucket's place
        let tables = ["Movie", "Review", "PostersObjectMeta", "PostersStripeMeta"];
        let generated = [
            ("PostersObjectMeta", "Posters"),
            ("PostersStripeMeta", "Posters"),
        ];
        let buckets = ["Posters"];
        let positions = Positions {
            tables: &tables,
            generated: &generated,
            buckets: &buckets,
        };
        let mut grants = Grants::default();
        let critical = Privileges::ALL.union(Privileges::CRITICAL);
        grants.grant("everywhere", EVERY_TABLE, critical);
        grants.grant("pager", "Review", critical);
        grants.grant("pager", "Movie", Privileges::ALL);
        grants.grant("reader", EVERY_TABLE, Privileges::ALL);
        grants.grant_on("viewer", GrantOn::Bucket, "Posters", critical);
        let authorizer = Authorizer::compile(&grants, &["admin".to_string()], positions);
        // `*` reaches every declared table, though never a generated one
        assert_eq!(authorizer.held_by("everywhere").critical_on_tables(), Reach::Every);
        // one table of two
        let pager = authorizer.held_by("pager");
        assert_eq!(pager.critical_on_tables(), Reach::Some);
        assert!(pager.critical_on(1));
        assert!(!pager.critical_on(0));
        // `all` never holds it, nor does a bucket's grant on a table, nor a principal named nowhere
        assert_eq!(authorizer.held_by("reader").critical_on_tables(), Reach::None);
        let viewer = authorizer.held_by("viewer");
        assert_eq!(viewer.critical_on_tables(), Reach::None);
        assert!(viewer.critical_on_bucket(0));
        assert_eq!(authorizer.held_by("stranger").critical_on_tables(), Reach::None);
        assert!(!authorizer.held_by("stranger").critical_on_bucket(0));
        // an admin holds it on every table and bucket, though `all` never names it
        let admin = authorizer.held_by("admin");
        assert_eq!(admin.critical_on_tables(), Reach::Every);
        assert!(admin.critical_on(3) && admin.critical_on_bucket(0));
        // and what is borrowed is what is cloned
        assert_eq!(authorizer.access("pager").critical_on_tables(), Reach::Some);
    }

    /// An admin refusal is `Unauthorized` and names who asked and what it may not do, an
    /// unauthenticated connection as such, and no admin, since it is given none (item 422)
    #[test]
    fn an_admin_refusal_names_who_asked_and_no_admin() {
        // an authenticated principal that is not an admin, named with what it asked
        let refused = not_an_admin(Some("bob"), "walk a table");
        assert_eq!(refused.code(), ErrorCode::Unauthorized);
        assert_eq!(
            refused.msg,
            "bob may not walk a table: it is not one of cluster.admins"
        );
        // a connection that authenticated as nobody, said so
        let anonymous = not_an_admin(None, "change the cluster");
        assert_eq!(anonymous.code(), ErrorCode::Unauthorized);
        assert_eq!(
            anonymous.msg,
            "an unauthenticated connection may not change the cluster: it is not one of cluster.admins"
        );
    }
}
