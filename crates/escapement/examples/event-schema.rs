//! Export the serialized event contract used by both HTTP range reads and SSE.

use escapement::http::EventEntry;
use schemars::Schema;
use schemars::generate::SchemaSettings;
use schemars::transform::RecursiveTransform;

fn main() -> Result<(), serde_json::Error> {
    let schema = SchemaSettings::draft07()
        .for_serialize()
        // Serde defaults describe reads, not emitted values. Strip these annotations
        // so unrestricted JSON (like usage.raw) also becomes unknown in TypeScript.
        .with_transform(RecursiveTransform(|schema: &mut Schema| {
            schema.remove("default");
        }))
        .into_generator()
        .into_root_schema_for::<EventEntry>();
    println!("{}", serde_json::to_string_pretty(&schema)?);
    Ok(())
}
