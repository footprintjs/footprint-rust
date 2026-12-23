//! Each instruction copies directly from the base or embeds literal bytes.
//! Private little-endian format. An update never depends on an earlier update.
use super::{Result, check};

const STRIDE: usize = 512;
const WIDTH: usize = 64;
const COPY: u32 = 1 << 31;

// A sparse, bounded lookup table. A collision can only miss an opportunity
// to reuse bytes. Match the actual bytes before emitting a copy.
fn slot(x: &[u8], mask: usize) -> usize {
    let word = |i| u64::from_le_bytes(x[i..i + 8].try_into().unwrap());
    let key = word(0) ^ word(17).rotate_left(11) ^ word(39).rotate_left(23) ^ word(56);
    (key.wrapping_mul(0x9e3779b97f4a7c15) >> 32) as usize & mask
}

fn number(out: &mut Vec<u8>, n: u32) {
    out.extend_from_slice(&n.to_le_bytes());
}

fn literal(out: &mut Vec<u8>, data: &[u8]) {
    if !data.is_empty() {
        number(out, data.len() as u32);
        out.extend_from_slice(data);
    }
}

pub(super) fn encode(base: &[u8], new: &[u8]) -> Vec<u8> {
    let slots = (4 * (base.len() / STRIDE + 1)).next_power_of_two();
    let mut index = vec![u32::MAX; slots];
    for i in (0..base.len()).step_by(STRIDE) {
        if base.len() - i >= WIDTH {
            index[slot(&base[i..], slots - 1)] = i as u32;
        }
    }
    let mut out = Vec::new();
    let (mut pending, mut i) = (0, 0);
    while new.len() - i >= WIDTH {
        let b = index[slot(&new[i..], slots - 1)] as usize;
        if b >= base.len() || base[b..b + WIDTH] != new[i..i + WIDTH] {
            i += 1;
            continue;
        }
        // Extend both ways so one insertion does not shift all later matches.
        let mut back = 0;
        while back < b.min(i - pending) && base[b - back - 1] == new[i - back - 1] {
            back += 1;
        }
        literal(&mut out, &new[pending..i - back]);
        let limit = (base.len() - b).min(new.len() - i);
        let mut n = WIDTH;
        while n + 512 <= limit && base[b + n..b + n + 512] == new[i + n..i + n + 512] {
            n += 512;
        }
        while n < limit && base[b + n] == new[i + n] {
            n += 1;
        }
        number(&mut out, COPY | (n + back) as u32);
        number(&mut out, (b - back) as u32);
        i += n;
        pending = i;
    }
    literal(&mut out, &new[pending..]);
    out
}

fn take<'a>(input: &mut &'a [u8], n: usize) -> Result<&'a [u8]> {
    let (part, rest) = input.split_at_checked(n).ok_or("truncated update")?;
    *input = rest;
    Ok(part)
}
fn read(input: &mut &[u8]) -> Result<u32> {
    Ok(u32::from_le_bytes(take(input, 4)?.try_into()?))
}

// The same parser checks proposed saves against the source bytes and streams
// a restored checkpoint into a single reusable buffer.
pub(super) fn visit(
    base: &[u8],
    mut patch: &[u8],
    len: usize,
    mut emit: impl FnMut(usize, &[u8]) -> Result<()>,
) -> Result<()> {
    let mut pos = 0;
    while !patch.is_empty() {
        let code = read(&mut patch)?;
        let n = (code & !COPY) as usize;
        check(n != 0 && n <= len - pos)?;
        let bytes = if code & COPY == 0 {
            take(&mut patch, n)?
        } else {
            let offset = read(&mut patch)? as usize;
            base.get(offset..)
                .and_then(|tail| tail.get(..n))
                .ok_or("bad copy range")?
        };
        emit(pos, bytes)?;
        pos += n;
    }
    check(pos == len)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn bad_instruction_lengths_offsets_and_trailing_bytes_are_rejected() {
        for patch in [
            vec![],
            vec![2, 0, 0],
            vec![0, 0, 0, 0],
            vec![2, 0, 0, 0, 5],
            vec![2, 0, 0, 128, 1, 0, 0, 0],
            vec![2, 0, 0, 128, 255, 255, 255, 255],
            vec![3, 0, 0, 0, 5, 6, 7],
            vec![2, 0, 0, 0, 1, 2, 3],
        ] {
            assert!(visit(&[7, 8], &patch, 2, |_, _| Ok(())).is_err());
        }
    }

    #[test]
    fn shifted_ranges_and_repetitive_inputs_always_restore_exactly() -> Result<()> {
        for n in [1, 63, 64, 65, 511, 512, 513, 1024, 8193] {
            for period in [1, 7, 251] {
                let base: Vec<u8> = (0..n).map(|i| (i % period) as u8).collect();
                for at in [0, n / 2, n] {
                    let mut changed = base.clone();
                    changed.splice(at..n.min(at + 3), [0, 1, 0, 255, 0, 254]);
                    let patch = encode(&base, &changed);
                    let mut out = Vec::new();
                    visit(&base, &patch, changed.len(), |_, chunk| {
                        out.extend_from_slice(chunk);
                        Ok(())
                    })?;
                    assert_eq!(out, changed);
                }
            }
        }
        Ok(())
    }
}
