//! Membership in the title's grouped instance map. Each group has a full
//! 16-byte control array followed by 16 eight-byte key/value slots.

#[inline]
fn hash(key: u32) -> u32 {
    let mut h = key ^ (key >> 16);
    h = h.wrapping_mul(0x85eb_ca6b);
    h ^= h >> 13;
    h = h.wrapping_mul(0xc2b2_ae35);
    h ^ (h >> 16)
}

/// # Safety
/// All `count` groups must be readable while probing. Each group must
/// have the layout above. The group count must be a nonzero power of two.
#[inline]
pub(super) unsafe fn contains(base: *const u8, count: u32, stride: usize, key: u32) -> bool {
    let h = hash(key);
    let tag = (h & 0x7f) as u8;
    let mut group = (h >> 7) & (count - 1);
    for _ in 0..count {
        // SAFETY: the masked index and slot offsets stay inside a group.
        let at = unsafe { base.add(stride * group as usize) };
        #[cfg(target_arch = "x86_64")]
        let (mut matches, empty) = {
            use std::arch::x86_64::*;
            // SAFETY: SSE2 is baseline on x86-64. Only the 16 control
            // bytes are loaded regardless of the group's alignment.
            unsafe {
                let ctrl = _mm_loadu_si128(at.cast());
                let matches = _mm_cmpeq_epi8(ctrl, _mm_set1_epi8(tag as i8));
                let empty = _mm_cmpeq_epi8(ctrl, _mm_set1_epi8(0x80u8 as i8));
                (
                    _mm_movemask_epi8(matches) as u32,
                    _mm_movemask_epi8(empty) != 0,
                )
            }
        };
        #[cfg(not(target_arch = "x86_64"))]
        let (mut matches, empty) = {
            let mut matches = 0u32;
            let mut empty = false;
            for i in 0..16 {
                // SAFETY: every group has 16 control bytes.
                let control = unsafe { *at.add(i) };
                matches |= u32::from(control == tag) << i;
                empty |= control == 0x80;
            }
            (matches, empty)
        };
        while matches != 0 {
            let slot = matches.trailing_zeros() as usize;
            // SAFETY: this bit names one of the group's 16 key slots.
            if unsafe { at.add(16 + 8 * slot).cast::<u32>().read_unaligned() } == key {
                return true;
            }
            matches &= matches - 1;
        }
        if empty {
            return false;
        }
        group = (group + 1) & (count - 1);
    }
    false
}

#[cfg(test)]
mod tests {
    use super::{contains, hash};

    #[test]
    fn checks_late_slot_before_stopping_at_empty_and_wraps_full_groups() {
        const STRIDE: usize = 144;
        // Offset by one byte to exercise the unaligned group load.
        let mut storage = [0x80u8; 1 + 2 * STRIDE];
        let table = &mut storage[1..];
        let key = (0u32..).find(|&k| (hash(k) >> 7) & 1 == 1).unwrap();
        let tag = (hash(key) & 127) as u8;
        // A tag collision at every slot in group 1, none with this key.
        table[STRIDE..STRIDE + 16].fill(tag);
        // Slot 15 in group 0 follows empty controls and is the true match.
        table[15] = tag;
        let key_offset = 16 + 8 * 15;
        table[key_offset..key_offset + 4].copy_from_slice(&key.to_ne_bytes());
        // SAFETY: both groups have complete control and key arrays.
        assert!(unsafe { contains(table.as_ptr(), 2, STRIDE, key) });
        table[..16].fill(tag);
        table[key_offset..key_offset + 4].copy_from_slice(&key.wrapping_add(1).to_ne_bytes());
        // SAFETY: same table, now completely full with no matching key.
        assert!(!unsafe { contains(table.as_ptr(), 2, STRIDE, key) });
    }
}
