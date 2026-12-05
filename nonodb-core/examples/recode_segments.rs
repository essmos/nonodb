use nonodb_core::{
    columnar::{Settings, Storage},
    Store,
};
fn main() -> Result<(), Box<dyn std::error::Error>> {
    let dir = std::env::args()
        .nth(1)
        .ok_or("usage: recode_segments <shard-dir> <collection> <legacy|segment|segment-lz4>")?;
    let name = std::env::args().nth(2).unwrap_or_else(|| "docs".into());
    let storage = Storage::parse(
        &std::env::args()
            .nth(3)
            .unwrap_or_else(|| "segment-lz4".into()),
    )?;
    let store = Store::open_with_map_size(&dir, 34 * 1024 * 1024 * 1024)?;
    let mut settings: Settings = store.columnar_settings(&name)?.ok_or("not columnar")?;
    settings.storage = storage;
    store.set_columnar_settings(&name, &settings)?;
    let rows = store.compact_columnar(&name)?;
    let dropped = store.gc_columnar_segments(&name)?;
    let verified = store.verify_columnar_segments(&name)?;
    println!(
        "storage={} rows={rows} dropped={dropped} verified={verified}",
        storage.as_str()
    );
    Ok(())
}
