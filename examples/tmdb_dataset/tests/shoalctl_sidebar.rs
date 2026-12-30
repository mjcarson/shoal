//! The TMDB schema as shoalctl's sidebar lists it, which needs no node

use shoal::traits::QuerySupport;
use shoalctl::components::Sidebar;
use tmdb_dataset::TmdbClient;

/// Every table and bucket the schema declares is listed, and neither table its bucket generated is
#[test]
fn the_tmdb_schema_is_listed_without_its_generated_tables() {
    // the schema has two to leave out
    let generated = TmdbClient::generated_tables();
    assert_eq!(generated.len(), 2);
    let listed = Sidebar::of::<TmdbClient>().listed();
    assert_eq!(listed, ["▸ Movie", "▸ MovieByKeyword", "▸ MovieRelease", "  Posters (bucket)"]);
    assert!(generated.iter().all(|(table, _)| listed.iter().all(|line| !line.contains(table))));
}
