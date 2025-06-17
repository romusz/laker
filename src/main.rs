use futures::future::join_all;
use iceberg::Catalog;
use iceberg_catalog_rest::{RestCatalog, RestCatalogConfig};
use std::collections::HashMap;
use std::sync::Arc;
use std::time::Instant;

static REST_URI: &str = "https://lakehouse-gateway.us1.staging.dog/internal/catalog";

pub async fn count_namespaces_in_parallel<C: Catalog>(
    catalog: Arc<C>,
    n: usize,
) -> Result<Vec<usize>, iceberg::Error> {
    let futures = (0..n).map(|_| {
        let catalog_clone = Arc::clone(&catalog);
        async move {
            let result = catalog_clone.list_namespaces(None).await;
            result.map(|namespaces| namespaces.len())
        }
    });
    let results = join_all(futures).await;
    results.into_iter().collect()
}

#[tokio::main]
async fn main() {
    let mut props = HashMap::new();
    props.insert("header.x-custom-version".to_string(), "proman-1".to_string());

    let config = RestCatalogConfig::builder()
        .uri(REST_URI.to_string())
        .props(props)
        .build();

    let catalog = RestCatalog::new(config);
    println!("Successfully configured catalog for URI: {}", REST_URI);
    let catalog = Arc::new(catalog);

    const NUM_CALLS: usize = 40;
    println!("\nCounting namespaces {} times in parallel...", NUM_CALLS);

    let start_time = Instant::now();

    match count_namespaces_in_parallel(catalog, NUM_CALLS).await {
        Ok(counts) => {
            let duration = start_time.elapsed();
            println!(
                "Successfully completed {} parallel calls in {:?}",
                NUM_CALLS, duration
            );
            // println!("   Counts of namespaces found in each call: {:?}", counts);
        }
        Err(e) => {
            eprintln!("\nAn error occurred during the first network operation.");
            eprintln!(
                "   Please check if the catalog server is running at {}.",
                REST_URI
            );
            eprintln!("   Error: {}", e);
        }
    };
}
