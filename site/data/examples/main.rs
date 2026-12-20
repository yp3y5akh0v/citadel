use citadel::DatabaseBuilder;
use citadel_sql::Connection;

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let key = std::env::var("CITADEL_KEY")?;
    let db = DatabaseBuilder::new("guides.cdl")
        .passphrase(key.as_bytes())
        .open()?;
    let conn = Connection::open(&db)?;
    let guides = conn.query("SELECT title FROM guides")?;
    println!("{} guides", guides.rows.len());
    Ok(())
}
