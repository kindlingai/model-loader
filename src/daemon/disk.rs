//! Disk budget, space reservations, and eviction re-exports.

#[cfg(test)]
pub(super) use super::evict::{Victim, held_chunks};
pub(super) use super::reserve::{Reserved, Serving, SpaceNeed, segment_needs};
