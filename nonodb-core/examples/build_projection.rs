use nonodb_core::Store;
fn main() -> Result<(), Box<dyn std::error::Error>> {
    let args: Vec<String> = std::env::args().collect();
    let dir = args.get(1).ok_or("usage: <dir> <collection> [field...]")?;
    let name = args.get(2).ok_or("missing collection")?;
    let fields: Vec<Vec<String>> = if args.len() > 3 {
        args[3..].iter().map(|f| vec![f.clone()]).collect()
    } else {
        vec![vec!["status".into()], vec!["amount".into()]]
    };
    let store = Store::open_with_map_size(dir, 34 * 1024 * 1024 * 1024)?;
    let started = std::time::Instant::now();
    let buckets = nonodb_core::columnar::build_projection(store.env(), name, &fields)?;
    println!(
        "buckets={buckets} fields={fields:?} ms={}",
        started.elapsed().as_millis()
    );
    Ok(())
}
