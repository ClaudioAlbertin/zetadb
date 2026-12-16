//! CRC-32C (Castagnoli), with the CPU's CRC instructions where present
//! (ARMv8 CRC, x86 SSE 4.2) and a software fallback elsewhere, through the
//! `crc32c` crate (E-0055). It checks every block read from a run and every
//! log record, so its speed shows on reads, flushes, merges and recovery.

/// The CRC-32C of `data`.
pub fn crc32c(data: &[u8]) -> u32 {
    crc32c::crc32c(data)
}

/// The table-driven implementation this replaced, kept as an independent
/// oracle for the tests.
#[cfg(test)]
mod reference {
    const POLY: u32 = 0x82F6_3B78;

    const fn tables() -> [[u32; 256]; 8] {
        let mut t = [[0u32; 256]; 8];
        let mut i = 0;
        while i < 256 {
            let mut c = i as u32;
            let mut k = 0;
            while k < 8 {
                c = if c & 1 != 0 { (c >> 1) ^ POLY } else { c >> 1 };
                k += 1;
            }
            t[0][i] = c;
            i += 1;
        }
        let mut i = 0;
        while i < 256 {
            let mut s = 1;
            while s < 8 {
                let prev = t[s - 1][i];
                t[s][i] = (prev >> 8) ^ t[0][(prev & 0xFF) as usize];
                s += 1;
            }
            i += 1;
        }
        t
    }

    pub static T: [[u32; 256]; 8] = tables();

    pub fn crc32c(data: &[u8]) -> u32 {
        let mut crc = !0u32;
        let (chunks, rest) = data.as_chunks::<8>();
        for c in chunks {
            let lo = u32::from_le_bytes([c[0], c[1], c[2], c[3]]) ^ crc;
            let hi = u32::from_le_bytes([c[4], c[5], c[6], c[7]]);
            crc = T[7][(lo & 0xFF) as usize]
                ^ T[6][((lo >> 8) & 0xFF) as usize]
                ^ T[5][((lo >> 16) & 0xFF) as usize]
                ^ T[4][(lo >> 24) as usize]
                ^ T[3][(hi & 0xFF) as usize]
                ^ T[2][((hi >> 8) & 0xFF) as usize]
                ^ T[1][((hi >> 16) & 0xFF) as usize]
                ^ T[0][(hi >> 24) as usize];
        }
        for &b in rest {
            crc = (crc >> 8) ^ T[0][((crc ^ b as u32) & 0xFF) as usize];
        }
        !crc
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn known_vectors() {
        assert_eq!(crc32c(b""), 0);
        assert_eq!(crc32c(b"123456789"), 0xE306_9283);
        assert_eq!(crc32c(&[0u8; 32]), 0x8A91_36AA);
    }

    #[test]
    fn matches_the_table_implementation() {
        // Every length up to a few blocks, at every alignment the
        // instructions handle differently (1, 2, 4 and 8 bytes).
        let data: Vec<u8> = (0..9000u32)
            .map(|i| (i.wrapping_mul(2_654_435_761) >> 13) as u8)
            .collect();
        for start in 0..8 {
            for len in (0..300).chain([4093, 4096, 4099, 8999 - start]) {
                let d = &data[start..start + len];
                assert_eq!(crc32c(d), reference::crc32c(d), "start {start} len {len}");
            }
        }
    }

    #[test]
    fn reference_slicing_matches_bytewise() {
        use reference::T;
        let data: Vec<u8> = (0..1000u32).map(|i| (i * 31 + 7) as u8).collect();
        for len in 0..data.len() {
            let mut crc = !0u32;
            for &b in &data[..len] {
                crc = (crc >> 8) ^ T[0][((crc ^ b as u32) & 0xFF) as usize];
            }
            assert_eq!(reference::crc32c(&data[..len]), !crc);
        }
    }
}
