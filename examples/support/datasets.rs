use super::bench::{Counts, Family};
use serde::Deserialize;
use std::{fs, path::Path};

#[derive(Deserialize)]
pub struct Prefix {
    pub n: usize,
    pub expected: Counts,
}
#[derive(Deserialize)]
pub struct Dataset {
    pub family: Family,
    pub cases: Vec<Prefix>,
    pub bytes: usize,
    pub max_row: usize,
    pub sha256: String,
}

pub fn read_rows(path: &Path) -> std::io::Result<Vec<Vec<u8>>> {
    let bytes = fs::read(path)?;
    let mut input = bytes.as_slice();
    let mut rows = Vec::new();
    while !input.is_empty() {
        let Some((header, body)) = input.split_first_chunk::<4>() else {
            return Err(std::io::ErrorKind::UnexpectedEof.into());
        };
        input = body;
        let n = u32::from_le_bytes(*header) as usize;
        if n == 0 || n > input.len() {
            return Err(std::io::ErrorKind::InvalidData.into());
        }
        rows.push(input[..n].to_vec());
        input = &input[n..];
    }
    Ok(rows)
}
