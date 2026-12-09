//! XXH64, the 64-bit xxHash, with seed 0 by default. Port of `internal/xxh64`.
//!
//! gr8 records an XXH64 of every expert half in its index slices; a consumer can
//! pass those to model-loader so it verifies the ranges it fetches before it
//! holds or serves them.

const P1: u64 = 11400714785074694791;
const P2: u64 = 14029467366897019727;
const P3: u64 = 1609587929392839161;
const P4: u64 = 9650029242287828579;
const P5: u64 = 2870177450012600261;

fn round(acc: u64, lane: u64) -> u64 {
    acc.wrapping_add(lane.wrapping_mul(P2))
        .rotate_left(31)
        .wrapping_mul(P1)
}

fn merge(h: u64, v: u64) -> u64 {
    (h ^ round(0, v)).wrapping_mul(P1).wrapping_add(P4)
}

fn le64(b: &[u8]) -> u64 {
    u64::from_le_bytes(b[..8].try_into().expect("8 bytes"))
}

/// A streaming XXH64.
#[derive(Clone, Debug)]
pub struct Digest {
    seed: u64,
    v: [u64; 4],
    total: u64,
    buf: [u8; 32],
    n: usize,
}

impl Digest {
    /// A digest with the given seed.
    pub fn new(seed: u64) -> Self {
        Digest {
            seed,
            v: [
                seed.wrapping_add(P1).wrapping_add(P2),
                seed.wrapping_add(P2),
                seed,
                seed.wrapping_sub(P1),
            ],
            total: 0,
            buf: [0; 32],
            n: 0,
        }
    }

    /// Clears the digest and sets its seed.
    pub fn reset(&mut self, seed: u64) {
        *self = Digest::new(seed);
    }

    fn stripe(v: &mut [u64; 4], b: &[u8]) {
        for (i, lane) in v.iter_mut().enumerate() {
            *lane = round(*lane, le64(&b[i * 8..]));
        }
    }

    /// Adds `b` to the hash.
    pub fn write(&mut self, mut b: &[u8]) {
        self.total += b.len() as u64;
        if self.n > 0 {
            let c = (32 - self.n).min(b.len());
            self.buf[self.n..self.n + c].copy_from_slice(&b[..c]);
            self.n += c;
            b = &b[c..];
            if self.n < 32 {
                return;
            }
            let buf = self.buf;
            Self::stripe(&mut self.v, &buf);
            self.n = 0;
        }
        while b.len() >= 32 {
            Self::stripe(&mut self.v, b);
            b = &b[32..];
        }
        self.buf[..b.len()].copy_from_slice(b);
        self.n = b.len();
    }

    /// The hash of everything written so far.
    pub fn sum64(&self) -> u64 {
        let [v1, v2, v3, v4] = self.v;
        let mut h = if self.total >= 32 {
            let mut h = v1
                .rotate_left(1)
                .wrapping_add(v2.rotate_left(7))
                .wrapping_add(v3.rotate_left(12))
                .wrapping_add(v4.rotate_left(18));
            for v in self.v {
                h = merge(h, v);
            }
            h
        } else {
            self.seed.wrapping_add(P5)
        };
        h = h.wrapping_add(self.total);
        let mut b = &self.buf[..self.n];
        while b.len() >= 8 {
            h ^= round(0, le64(b));
            h = h.rotate_left(27).wrapping_mul(P1).wrapping_add(P4);
            b = &b[8..];
        }
        if b.len() >= 4 {
            let w = u32::from_le_bytes(b[..4].try_into().expect("4 bytes"));
            h ^= u64::from(w).wrapping_mul(P1);
            h = h.rotate_left(23).wrapping_mul(P2).wrapping_add(P3);
            b = &b[4..];
        }
        for &c in b {
            h ^= u64::from(c).wrapping_mul(P5);
            h = h.rotate_left(11).wrapping_mul(P1);
        }
        h ^= h >> 33;
        h = h.wrapping_mul(P2);
        h ^= h >> 29;
        h = h.wrapping_mul(P3);
        h ^= h >> 32;
        h
    }
}

impl std::io::Write for Digest {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        Digest::write(self, buf);
        Ok(buf.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

/// The XXH64 of `b` with seed 0.
pub fn sum64(b: &[u8]) -> u64 {
    let mut d = Digest::new(0);
    d.write(b);
    d.sum64()
}

/// Reads a checksum written as hex, with or without a `0x` prefix, the way
/// the selection and request API take it.
pub fn parse(s: &str) -> Result<u64, String> {
    let lower = s.to_lowercase();
    let t = lower.strip_prefix("0x").unwrap_or(&lower);
    if t.is_empty() || t.len() > 16 {
        return Err(format!("xxh64 {s:?}: want 1 to 16 hex digits"));
    }
    if !t.bytes().all(|c| c.is_ascii_hexdigit()) {
        return Err(format!("xxh64 {s:?}: want hex digits"));
    }
    u64::from_str_radix(t, 16).map_err(|_| format!("xxh64 {s:?}: want hex digits"))
}

/// `v` as 16 hex digits.
pub fn format(v: u64) -> String {
    format!("{v:016x}")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn known_vectors() {
        for (input, seed, want) in [
            ("", 0, 0xEF46DB3751D8E999u64),
            ("a", 0, 0xD24EC4F1A98C6E5B),
            ("abc", 0, 0x44BC2CF5AD770999),
            (
                "Nobody inspects the spammish repetition",
                0,
                0xFBCEA83C8A378BF1,
            ),
            ("", 1, 0xD5AFBA1336A3BE4B),
        ] {
            let mut d = Digest::new(seed);
            d.write(input.as_bytes());
            assert_eq!(d.sum64(), want, "xxh64({input:?}, {seed})");
        }
    }

    #[test]
    fn streaming_equals_one_shot() {
        let data = b"0123456789abcdefghijklmnopqrstuvwxyz!".repeat(37);
        let want = sum64(&data);
        for step in [1, 3, 7, 31, 32, 33, 100] {
            let mut d = Digest::new(0);
            for chunk in data.chunks(step) {
                d.write(chunk);
            }
            assert_eq!(d.sum64(), want, "step {step}");
        }
    }

    #[test]
    fn parse_format() {
        for (input, want) in [
            ("ef46db3751d8e999", 0xEF46DB3751D8E999u64),
            ("0xEF46DB3751D8E999", 0xEF46DB3751D8E999),
            ("1", 1),
        ] {
            assert_eq!(parse(input), Ok(want), "{input}");
        }
        for input in ["", "0x", "xyz", "12345678901234567", "+1"] {
            assert!(parse(input).is_err(), "{input}");
        }
        assert_eq!(format(1), "0000000000000001");
    }
}
