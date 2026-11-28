// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 The prometheus-scrape-parser-rs Authors
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! Byte-search helper functions.

const CHUNK: usize = 16;
type Bitmap = u16;

/// Index of the first `needle` byte, scanning full chunks at a time.
#[inline]
pub fn find_byte(needle: u8, haystack: &[u8]) -> Option<usize> {
    let (chunks, rest) = haystack.as_chunks::<CHUNK>();
    for (i, chunk) in chunks.iter().enumerate() {
        let mask = chunk_mask(chunk, needle);
        if mask != 0 {
            return Some(i * CHUNK + mask.trailing_zeros() as usize);
        }
    }
    rest.iter()
        .position(|&b| b == needle)
        .map(|i| chunks.len() * CHUNK + i)
}

/// Index of the first byte equal to either needle, chunked like
/// [`find_byte`].
#[inline]
pub fn find_byte2(n1: u8, n2: u8, haystack: &[u8]) -> Option<usize> {
    let (chunks, rest) = haystack.as_chunks::<CHUNK>();
    for (i, chunk) in chunks.iter().enumerate() {
        let mask = chunk_mask2(chunk, n1, n2);
        if mask != 0 {
            return Some(i * CHUNK + mask.trailing_zeros() as usize);
        }
    }
    rest.iter()
        .position(|&b| b == n1 || b == n2)
        .map(|i| chunks.len() * CHUNK + i)
}

/// Index of the first byte outside the plain (unquoted) name class
/// `[a-zA-Z0-9_]` plus `:` when `colon`; a `"` stops it as well.
#[inline]
pub fn find_non_name_byte(colon: bool, haystack: &[u8]) -> usize {
    #[cfg(all(target_arch = "x86_64", feature = "ssse3"))]
    {
        // `pshufb` (SSSE3) has shipped on every x86_64 since 2007; the
        // scalar scan stays as the portable and no-SSSE3 fallback.
        if std::is_x86_feature_detected!("ssse3") {
            // SAFETY: the feature was just detected at runtime.
            return unsafe { ssse3::find_non_name_byte(colon, haystack) };
        }
    }
    find_non_name_byte_scalar(colon, haystack)
}

/// The scalar chunked scan, shared by non-x86_64 targets and machines
/// without SSSE3.
#[inline]
fn find_non_name_byte_scalar(colon: bool, haystack: &[u8]) -> usize {
    let (chunks, rest) = haystack.as_chunks::<CHUNK>();
    for (i, chunk) in chunks.iter().enumerate() {
        let mask = name_mask(chunk, colon);
        if mask != 0 {
            return i * CHUNK + mask.trailing_zeros() as usize;
        }
    }
    rest.iter()
        .position(|&b| !is_plain_name_byte(b, colon))
        .map(|i| chunks.len() * CHUNK + i)
        .unwrap_or(haystack.len())
}

#[cfg(all(target_arch = "x86_64", feature = "ssse3"))]
mod ssse3 {
    //! `pshufb` nibble-table classification of the plain name class: one
    //! 16-byte table lookup per nibble half, AND-ed together, yields the
    //! per-lane membership bit — about seven instructions per chunk
    //! against the ~40 the scalar-masking form compiles to.

    use core::arch::x86_64::{
        _mm_and_si128, _mm_cmpeq_epi8, _mm_loadu_si128, _mm_movemask_epi8, _mm_set1_epi8,
        _mm_setzero_si128, _mm_shuffle_epi8, _mm_srli_epi16,
    };

    /// bit `h` of `LUT[c & 0xF]` is set exactly when the byte
    /// `(h << 4) | (c & 0xF)` is in the name class (the class is pure
    /// ASCII, so only high nibbles 0-7 ever appear).
    const fn build_lut(colon: bool) -> [u8; 16] {
        let mut lut = [0u8; 16];
        let mut c = 0usize;
        while c < 256 {
            let b = c as u8;
            let in_class = b.is_ascii_alphanumeric() || b == b'_' || (colon && b == b':');
            if in_class {
                lut[(b & 0xF) as usize] |= 1 << (b >> 4);
            }
            c += 1;
        }
        lut
    }

    static LUT_NAME: [u8; 16] = build_lut(false);
    static LUT_NAME_COLON: [u8; 16] = build_lut(true);
    /// `BITS[h] = 1 << h` for the ASCII high nibbles; zero beyond, which
    /// also keeps every byte >= 0x80 out of the class.
    static BITS: [u8; 16] = [1, 2, 4, 8, 16, 32, 64, 128, 0, 0, 0, 0, 0, 0, 0, 0];

    /// SAFETY: reads stay inside `haystack` (whole 16-byte chunks only)
    /// and every call requires SSSE3, which the caller detects first.
    #[target_feature(enable = "ssse3")]
    pub(crate) unsafe fn find_non_name_byte(colon: bool, haystack: &[u8]) -> usize {
        let lut = unsafe {
            _mm_loadu_si128(if colon {
                LUT_NAME_COLON.as_ptr()
            } else {
                LUT_NAME.as_ptr()
            } as *const _)
        };
        let bits = unsafe { _mm_loadu_si128(BITS.as_ptr() as *const _) };
        let (chunks, rest) = haystack.as_chunks::<16>();
        for (i, chunk) in chunks.iter().enumerate() {
            // SAFETY: `_mm_loadu_si128` reads exactly the 16 bytes of
            // the chunk; the rest of the intrinsics are safe wrappers.
            let x = unsafe { _mm_loadu_si128(chunk.as_ptr() as *const _) };
            let hi = _mm_and_si128(_mm_srli_epi16(x, 4), _mm_set1_epi8(0x0F));
            let lo = _mm_and_si128(x, _mm_set1_epi8(0x0F));
            // bit h of LUT[l] AND bit l of BITS[h]: zero exactly where
            // the byte is in the class — `movemask` over the zero test
            // flags the out-of-class positions this scan is looking for.
            let m = _mm_and_si128(_mm_shuffle_epi8(lut, lo), _mm_shuffle_epi8(bits, hi));
            let mask = _mm_movemask_epi8(_mm_cmpeq_epi8(m, _mm_setzero_si128())) as u16;
            if mask != 0 {
                return i * 16 + mask.trailing_zeros() as usize;
            }
        }
        rest.iter()
            .position(|&b| !b.is_ascii_alphanumeric() && b != b'_' && !(colon && b == b':'))
            .map(|i| chunks.len() * 16 + i)
            .unwrap_or(haystack.len())
    }
}

/// Hit bitmap for one chunk: bit i is set when `chunk[i] == needle`.
#[inline]
fn chunk_mask(chunk: &[u8; CHUNK], needle: u8) -> Bitmap {
    let mut bitmap = 0;
    for (i, &b) in chunk.iter().enumerate() {
        bitmap |= ((b == needle) as Bitmap) << i;
    }
    bitmap
}

/// Hit bitmap for either needle: bit i is set when `chunk[i]` equals
/// `n1` or `n2`.
#[inline]
fn chunk_mask2(chunk: &[u8; CHUNK], n1: u8, n2: u8) -> Bitmap {
    let mut bitmap = 0;
    for (i, &b) in chunk.iter().enumerate() {
        bitmap |= (((b == n1) | (b == n2)) as Bitmap) << i;
    }
    bitmap
}

#[inline]
fn is_plain_name_byte(b: u8, colon: bool) -> bool {
    b.is_ascii_alphanumeric() || b == b'_' || (colon && b == b':')
}

/// Bitmap of the positions holding a byte outside the plain name class.
#[inline]
fn name_mask(chunk: &[u8; CHUNK], colon: bool) -> Bitmap {
    let mut bitmap = 0;
    for (i, &b) in chunk.iter().enumerate() {
        bitmap |= ((!is_plain_name_byte(b, colon)) as Bitmap) << i;
    }
    bitmap
}

#[cfg(test)]
mod tests {
    use super::{find_byte, find_byte2, find_non_name_byte};

    #[test]
    fn find_byte_hits_at_every_offset_across_chunk_boundaries() {
        for len in 0..=33 {
            let plain = vec![b'x'; len];
            for offset in 0..len {
                let mut hit = plain.clone();
                hit[offset] = b'#';
                assert_eq!(
                    find_byte(b'#', &hit),
                    Some(offset),
                    "len {len} offset {offset}"
                );
            }
        }
    }

    #[test]
    fn find_byte_returns_leftmost_hit() {
        assert_eq!(find_byte(b'#', b"xx#xx#xx"), Some(2));
    }

    #[test]
    fn find_byte_misses_when_needle_absent() {
        for len in [0, 1, 7, 8, 15, 16, 17, 31, 32, 33] {
            assert_eq!(find_byte(b'#', &vec![b'x'; len]), None, "len {len}");
        }
    }

    #[test]
    fn find_byte2_hits_at_every_offset_for_either_needle() {
        for len in 0..=33 {
            let plain = vec![b'x'; len];
            for offset in 0..len {
                for needle in *b" \t" {
                    let mut hit = plain.clone();
                    hit[offset] = needle;
                    assert_eq!(
                        find_byte2(b' ', b'\t', &hit),
                        Some(offset),
                        "len {len} offset {offset} needle {}",
                        needle as char
                    );
                }
            }
        }
    }

    #[test]
    fn find_byte2_returns_leftmost_hit_either_needle() {
        assert_eq!(find_byte2(b'#', b'*', b"xx*xx#xx"), Some(2));
        assert_eq!(find_byte2(b'#', b'*', b"xx#xx*xx"), Some(2));
        // Adjacent needles across the chunk boundary (offsets 15 and 16).
        assert_eq!(find_byte2(b'#', b'*', b"xxxxxxxxxxxxxxx#*"), Some(15));
    }

    #[test]
    fn find_byte2_misses_when_both_absent() {
        for len in [0, 1, 7, 8, 15, 16, 17, 31, 32, 33] {
            assert_eq!(find_byte2(b' ', b'\t', &vec![b'x'; len]), None, "len {len}");
        }
    }

    #[test]
    fn find_non_name_byte_hits_at_every_offset_across_chunk_boundaries() {
        for len in 0..=33 {
            let plain = vec![b'x'; len];
            for offset in 0..len {
                let mut hit = plain.clone();
                hit[offset] = b'#';
                assert_eq!(
                    find_non_name_byte(true, &hit),
                    offset,
                    "len {len} offset {offset}"
                );
            }
        }
    }

    #[test]
    fn find_non_name_byte_treats_colon_by_the_flag() {
        assert_eq!(find_non_name_byte(true, b"m:"), 2);
        assert_eq!(find_non_name_byte(false, b"a:"), 1);
    }

    #[test]
    fn find_non_name_byte_returns_leftmost_hit() {
        assert_eq!(find_non_name_byte(true, b"xx#xx#xx"), 2);
    }

    #[test]
    fn find_non_name_byte_scans_to_end_when_all_plain() {
        for len in [0, 1, 15, 16, 17, 31, 32, 33] {
            assert_eq!(find_non_name_byte(true, &vec![b'x'; len]), len, "len {len}");
        }
    }

    #[test]
    fn find_non_name_byte_hits_at_the_first_byte() {
        assert_eq!(find_non_name_byte(true, b"#x"), 0);
    }
}
