use std::fs::File;

use key_value_store_glide::{KeyValueStore, KeyValueStoreConfig};

use glide::{executor::CommandExecutor, AsyncTypedCommands};

// This example shows how to call Valkey APIs both built in and custom
#[tokio::main]
pub async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let config_path =
        std::env::var("TEST_CONFIG_PATH").unwrap_or_else(|_| "config-local.yml".to_string());
    let file = File::open(config_path)?;
    let config: KeyValueStoreConfig = serde_yaml::from_reader(file)?;

    let key_value_store = KeyValueStore::new(&config).await?;

    // fetches a connection. This will internally create a new glide client
    // on top of the current one.
    let client = key_value_store.client();

    client.set_ex("key1", "value1", 60).await?;
    let value: String = client.get("key1").await?.unwrap_or_default();

    assert_eq!(value, String::from("value1"));

    assert!(client.exists("key1").await?);
    client.del("key1").await?;

    assert!(!client.exists("key1").await?);

    // In addition to the built in convenience commands
    let original_value = match client.get("key2").await? {
        Some(v) => v.parse::<u32>()?,
        None => 0,
    };

    client
        .execute_command(glide::cmd::cmd("incr").with_arg("key2"), None)
        .await?;

    let value = client
        .get("key2")
        .await?
        .unwrap_or_default()
        .parse::<u32>()?;
    assert_eq!(original_value + 1, value);

    Ok(())
}
