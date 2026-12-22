//! Outbox, inbox, deadlines and sagas on PostgreSQL, for services that run
//! as several processes that can stop at any time.
//!
//! Each part is a module behind a feature of the same name. Every feature is on by default.
//!
//! | Feature | Module | What it does |
//! | --- | --- | --- |
//! | `outbox` | [`outbox`] | Stores messages in your transaction and sends them at least once, in commit order per key. |
//! | `inbox` | [`inbox`] | Drops repeated messages, in the transaction that handles them. |
//! | `deadline` | [`deadline`] | Stores deadlines in your transaction and runs each due one through your handler. |
//! | `saga` | [`saga`] | Runs state machines whose steps each commit in one transaction with their messages and deadline. |
//! | `events` | [`events`] | Appends events to streams in your transaction and reads every event in an order that never skips one. |
//! | `projection` | [`projection`] | Follows every event for a named read model, with its position in the transaction of the rows and a lease. |
//! | `projection` | [`relay`] | Follows every event for a named relay and delivers it to the outside at least once, with no connection held while it delivers. |
//!
//! The tables come from the `MIGRATIONS` of each module. [`migrations`]
//! returns those of every module the features turn on, in the order they
//! apply: outbox, inbox, deadline, saga, events, projection.
#![warn(missing_docs)]

mod worker;

pub use crate::worker::{Backoff, BoxError};

#[cfg(feature = "deadline")]
pub mod deadline;
#[cfg(feature = "events")]
pub mod events;
#[cfg(feature = "inbox")]
pub mod inbox;
#[cfg(feature = "outbox")]
pub mod outbox;
#[cfg(feature = "projection")]
pub mod projection;
#[cfg(feature = "projection")]
pub mod relay;
#[cfg(feature = "saga")]
pub mod saga;

/// One step of the schema of a module.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct Migration {
    /// The module it belongs to, such as `outbox`.
    pub part: &'static str,
    /// Its name in that module, such as `0001_create_outlast_outbox`. A
    /// released migration keeps its name and its SQL.
    pub name: &'static str,
    /// The SQL to run once.
    pub sql: &'static str,
}

impl Migration {
    #[cfg(any(
        feature = "outbox",
        feature = "inbox",
        feature = "deadline",
        feature = "events",
    ))]
    const fn new(part: &'static str, name: &'static str, sql: &'static str) -> Migration {
        Migration { part, name, sql }
    }
}

/// The migrations that create the tables of every module the features turn on, in
/// the order outbox, inbox, deadline, saga, events, projection, and in each module oldest
/// first. It is the concatenation of their `MIGRATIONS`.
///
/// Apply each entry once, in this order. A later release adds new entries to
/// the end of a module's `MIGRATIONS`, which can put them before the entries
/// of the modules that follow it here. Record an applied entry by its
/// [`Migration::part`] and [`Migration::name`], not by its place in this
/// list.
pub fn migrations() -> Vec<Migration> {
    let modules: &[&[Migration]] = &[
        #[cfg(feature = "outbox")]
        outbox::MIGRATIONS,
        #[cfg(feature = "inbox")]
        inbox::MIGRATIONS,
        #[cfg(feature = "deadline")]
        deadline::MIGRATIONS,
        #[cfg(feature = "saga")]
        saga::MIGRATIONS,
        #[cfg(feature = "events")]
        events::MIGRATIONS,
        #[cfg(feature = "projection")]
        projection::MIGRATIONS,
    ];
    modules.concat()
}

#[cfg(test)]
mod tests {
    #[test]
    fn the_migrations_of_the_enabled_modules_come_in_the_order_they_apply() {
        let in_order: &[&[crate::Migration]] = &[
            #[cfg(feature = "outbox")]
            crate::outbox::MIGRATIONS,
            #[cfg(feature = "inbox")]
            crate::inbox::MIGRATIONS,
            #[cfg(feature = "deadline")]
            crate::deadline::MIGRATIONS,
            #[cfg(feature = "saga")]
            crate::saga::MIGRATIONS,
            #[cfg(feature = "events")]
            crate::events::MIGRATIONS,
            #[cfg(feature = "projection")]
            crate::projection::MIGRATIONS,
        ];
        let mut rest = crate::migrations();

        for module in in_order {
            let after = rest.split_off(module.len());
            assert_eq!(&rest, module);
            rest = after;
        }

        assert!(rest.is_empty());
    }

    #[test]
    fn a_migration_is_named_by_its_part_and_its_file() {
        for migration in crate::migrations() {
            let file = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
                .join("migrations")
                .join(migration.part)
                .join(format!("{}.sql", migration.name));

            assert_eq!(std::fs::read_to_string(file).unwrap(), migration.sql);
        }
    }
}
