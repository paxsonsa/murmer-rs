//! Groups whose members can have different types, and be written in different
//! languages.
//!
//! A [`Listing`](crate::Listing) or a [`PoolRouter`](crate::PoolRouter) follows
//! the actors of one Rust type. A [`Group`] follows every actor that checked in to
//! a group with its name. That includes actors whose type this program doesn't
//! have, like Python ones.
//!
//! ```rust,ignore
//! #[murmer::remote]
//! trait Embedder {
//!     fn embed(text: &str) -> Vec<f32>;
//! }
//!
//! let embedders = system.group::<Embedder>("embedders");
//! let embedder = embedders.pick().ok_or("no embedders yet")?;
//! let vector = embedder.embed("hello").await?;
//! ```

use std::any::TypeId;
use std::collections::BTreeMap;
use std::marker::PhantomData;
use std::ops::Bound;
use std::sync::{Arc, Mutex, Weak};

use crate::listing::ErasedWatchedListingSender;
use crate::receptionist::ActorEntry;
use crate::untyped::UntypedEndpoint;

/// By label.
pub(crate) type Members = Mutex<BTreeMap<String, UntypedEndpoint>>;

/// A live view of the actors that checked in to a group, on every node.
///
/// Get one from [`Receptionist::group`](crate::Receptionist::group) and hold on to
/// it. The receptionist keeps it up to date.
///
/// `E` is how you call the members. Use a [`#[murmer::remote]`](crate::remote)
/// trait that describes the handlers they have in common, or [`UntypedEndpoint`]
/// if you don't know the handlers until your program runs.
pub struct Group<E = UntypedEndpoint> {
    members: Arc<Members>,
    turn: Mutex<Turn>,
    calls_through: PhantomData<fn() -> E>,
}

/// Whose turn it is in [`Group::pick`].
enum Turn {
    /// Nobody has had one. Start here, modulo the number of members.
    First(u64),
    /// Whoever comes after this label.
    After(String),
}

impl<E: From<UntypedEndpoint>> Group<E> {
    /// `members` is what a [`GroupSink`] keeps up to date. `start` is a random
    /// number.
    pub(crate) fn new(members: Arc<Members>, start: u64) -> Self {
        Self {
            members,
            turn: Mutex::new(Turn::First(start)),
            calls_through: PhantomData,
        }
    }

    /// The next member, or `None` if the group is empty. Members take turns.
    ///
    /// The first pick is a random member, so that many callers with a group each
    /// don't all start with the same one.
    pub fn pick(&self) -> Option<E> {
        self.take_turn().map(E::from)
    }

    fn take_turn(&self) -> Option<UntypedEndpoint> {
        let members = self.members.lock().unwrap();
        let mut turn = self.turn.lock().unwrap();
        let next = match &*turn {
            Turn::First(start) => {
                let index = start.checked_rem(members.len() as u64)?;
                members.iter().nth(index as usize)
            }
            Turn::After(label) => {
                let rest = (Bound::Excluded(label.as_str()), Bound::Unbounded);
                members.range::<str, _>(rest).next()
            }
        };
        let (label, endpoint) = next.or_else(|| members.first_key_value())?;
        *turn = Turn::After(label.clone());
        Some(endpoint.clone())
    }

    /// Everyone in the group right now, sorted by label.
    pub fn members(&self) -> Vec<E> {
        // `E::from` can be anyone's code, so don't hold the lock while it runs.
        let members: Vec<_> = self.members.lock().unwrap().values().cloned().collect();
        members.into_iter().map(E::from).collect()
    }

    /// How many members the group has right now.
    pub fn len(&self) -> usize {
        self.members.lock().unwrap().len()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

/// The receptionist's end of a [`Group`]. It writes to the members directly, so
/// there's no queue that fills up when nobody looks at the group.
pub(crate) struct GroupSink {
    name: String,
    members: Weak<Members>,
}

impl GroupSink {
    pub(crate) fn new(name: &str, members: &Arc<Members>) -> Self {
        Self {
            name: name.to_string(),
            members: Arc::downgrade(members),
        }
    }
}

impl ErasedWatchedListingSender for GroupSink {
    fn wants(&self, key_id: &str, _type_id: TypeId) -> bool {
        key_id == self.name
    }

    fn try_send_added(&self, entry: &ActorEntry) -> bool {
        let Some(members) = self.members.upgrade() else {
            return false;
        };
        let mut members = members.lock().unwrap();
        members.insert(entry.label.clone(), entry.untyped_endpoint());
        true
    }

    fn try_send_removed(&self, label: &str) -> bool {
        let Some(members) = self.members.upgrade() else {
            return false;
        };
        members.lock().unwrap().remove(label);
        true
    }

    fn is_closed(&self) -> bool {
        self.members.strong_count() == 0
    }
}
