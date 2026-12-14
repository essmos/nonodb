//! Read the existing T35b filtered sidecar and print first/last partial IDs.
//! This only parses the already-built artifact; it never rebuilds anything.
use serde::Deserialize;
use std::io::Read;

#[derive(Deserialize, Debug)]
#[allow(dead_code)]
enum SideValue {
    Null,
    String(String),
    I64(i64),
    F64(f64),
    Bool(bool),
}

#[derive(Deserialize, Debug)]
#[allow(dead_code)]
enum SideAcc {
    Count(u64),
    Sum(f64),
    Avg {
        sum: f64,
        count: u64,
    },
    Min(Option<SideValue>),
    Max(Option<SideValue>),
    First {
        seen: bool,
        id: Option<SideValue>,
        value: Option<String>,
    },
    Last {
        id: Option<SideValue>,
        value: Option<String>,
    },
    StdDev {
        count: u64,
        mean: f64,
        m2: f64,
        sample: bool,
    },
    Vwap {
        weighted: f64,
        volume: f64,
    },
    PairStats {
        mode: u8,
        count: u64,
        sum_x: f64,
        sum_y: f64,
        sum_xx: f64,
        sum_yy: f64,
        sum_xy: f64,
    },
}

#[derive(Deserialize, Debug)]
struct SidePartial {
    key: SideValue,
    fields: Vec<SideAcc>,
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let path = std::env::args()
        .nth(1)
        .ok_or("usage: <filtered-sidecar.bin>")?;
    let mut input = std::io::BufReader::new(std::fs::File::open(path)?);
    loop {
        let mut bucket = [0u8; 8];
        match input.read_exact(&mut bucket) {
            Ok(()) => {}
            Err(error) if error.kind() == std::io::ErrorKind::UnexpectedEof => break,
            Err(error) => return Err(error.into()),
        }
        let mut len = [0u8; 4];
        input.read_exact(&mut len)?;
        let mut encoded = vec![0u8; u32::from_le_bytes(len) as usize];
        input.read_exact(&mut encoded)?;
        let partials: Vec<SidePartial> = bincode::deserialize(&encoded)?;
        for partial in partials {
            let first = partial.fields.iter().find_map(|field| match field {
                SideAcc::First { id, value, .. } => Some((id, value)),
                _ => None,
            });
            let last = partial.fields.iter().find_map(|field| match field {
                SideAcc::Last { id, value } => Some((id, value)),
                _ => None,
            });
            if let (Some((fid, fv)), Some((lid, lv))) = (first, last) {
                println!(
                    "key={:?} first_id={:?} first_value={:?} last_id={:?} last_value={:?}",
                    partial.key, fid, fv, lid, lv
                );
            }
        }
    }
    Ok(())
}
