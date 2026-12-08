// Copyright 2026 Zilliz
// SPDX-License-Identifier: Apache-2.0
use bitpacking::{BitPacker, BitPacker4x};
use std::fs::File;
use std::io::{BufWriter, Write};

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let args: Vec<_> = std::env::args().collect();
    assert_eq!(args.len(), 2, "expected output path");
    let mut file = BufWriter::new(File::create(&args[1])?);
    let packer = BitPacker4x::new();
    let mut state = 0x74766c616e657334u64;
    for width in 0..=32u8 {
        let mask = ((1u64 << width) - 1) as u32;
        for trial in 0..64 {
            let mut values = [0u32; 128];
            for value in &mut values {
                state = state.wrapping_mul(6364136223846793005).wrapping_add(1);
                *value = (state >> 32) as u32 & mask;
            }
            values[trial] = mask;
            let mut encoded = [0u8; 512];
            let mut decoded = [0u32; 128];
            assert_eq!(packer.num_bits(&values), width);
            let size = packer.compress(&values, &mut encoded, width);
            assert_eq!(size, 16 * width as usize);
            assert_eq!(packer.decompress(&encoded[..size], &mut decoded, width), size);
            assert_eq!(decoded, values);
            file.write_all(&[width])?;
            for value in values { file.write_all(&value.to_le_bytes())?; }
            file.write_all(&encoded[..size])?;
        }
    }
    file.flush()?;
    Ok(())
}
