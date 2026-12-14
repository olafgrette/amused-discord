//! Discord component positions and limits shared by projection and upload discovery.

use serde_json::Value;

pub(crate) const MAX_COMPONENTS: usize = 40;
pub(crate) const MAX_GALLERY_ITEMS: usize = 10;
pub(crate) const ROOT_KINDS: &[u64] = &[1, 9, 10, 12, 13, 14, 17];
pub(crate) const ACCESSORY_KINDS: &[u64] = &[2, 11];

pub(crate) fn children(kind: u64) -> Option<(&'static [u64], usize)> {
    match kind {
        1 => Some((&[2, 3, 5, 6, 7, 8], 5)), // Action row
        9 => Some((&[10], 3)),               // Section
        17 => Some((&[1, 9, 10, 12, 13, 14], MAX_COMPONENTS)), // Container
        _ => None,
    }
}

pub(crate) fn admit(raw: &Value, allowed: &[u64], remaining: &mut usize) -> Option<u64> {
    // A malformed or unsupported element still occupies its slot.
    *remaining = remaining.checked_sub(1)?;
    raw["type"].as_u64().filter(|kind| allowed.contains(kind))
}
