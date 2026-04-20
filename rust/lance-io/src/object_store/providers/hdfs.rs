// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The Lance Authors

use std::collections::HashMap;
use std::sync::Arc;

use object_store::path::Path;
use object_store_opendal::OpendalStore;
use opendal::{Operator, services::Hdfs};
use url::Url;

use crate::object_store::{
    DEFAULT_CLOUD_BLOCK_SIZE, DEFAULT_MAX_IOP_SIZE, ObjectStore, ObjectStoreParams,
    ObjectStoreProvider, StorageOptions,
};
use lance_core::error::{Error, Result};

/// Default IO parallelism for HDFS.
/// HDFS is typically deployed on local network, so we use a moderate parallelism
/// value between local disk (8) and cloud storage (64).
const DEFAULT_HDFS_IO_PARALLELISM: usize = 32;

#[derive(Default, Debug)]
pub struct HdfsStoreProvider;

#[async_trait::async_trait]
impl ObjectStoreProvider for HdfsStoreProvider {
    async fn new_store(&self, base_path: Url, params: &ObjectStoreParams) -> Result<ObjectStore> {
        let block_size = params.block_size.unwrap_or(DEFAULT_CLOUD_BLOCK_SIZE);
        let storage_options = StorageOptions(params.storage_options().cloned().unwrap_or_default());

        // Build the name_node URL from the base_path.
        // Expected format: hdfs://namenode:port/path/to/data
        let host = base_path
            .host_str()
            .ok_or_else(|| Error::invalid_input("HDFS URL must contain a namenode host"))?;

        let scheme = base_path.scheme();
        let name_node = if let Some(port) = base_path.port() {
            format!("{}://{}:{}", scheme, host, port)
        } else {
            format!("{}://{}", scheme, host)
        };

        // The root path in HDFS. OpenDAL requires an absolute path for root.
        let root = base_path.path().to_string();

        // Start with environment variables as base configuration
        let mut config_map: HashMap<String, String> = std::env::vars()
            .filter(|(k, _)| k.starts_with("HDFS_") || k.starts_with("HADOOP_"))
            .map(|(k, v)| {
                // Convert env var names to opendal config keys
                // e.g. HDFS_NAME_NODE -> name_node, HADOOP_USER_NAME -> user_name
                let key = k
                    .to_lowercase()
                    .replace("hdfs_", "")
                    .replace("hadoop_", "");
                (key, v)
            })
            .collect();

        config_map.insert("name_node".to_string(), name_node);

        if !root.is_empty() && root != "/" {
            config_map.insert("root".to_string(), root);
        }

        // Override with storage options if provided
        if let Some(name_node_override) = storage_options.0.get("hdfs_name_node") {
            config_map.insert("name_node".to_string(), name_node_override.clone());
        }

        if let Some(user) = storage_options.0.get("hdfs_user") {
            config_map.insert("user".to_string(), user.clone());
        }

        if let Some(kerberos_ticket_cache_path) =
            storage_options.0.get("hdfs_kerberos_ticket_cache_path")
        {
            config_map.insert(
                "kerberos_ticket_cache_path".to_string(),
                kerberos_ticket_cache_path.clone(),
            );
        }

        if let Some(enable_append) = storage_options.0.get("hdfs_enable_append") {
            config_map.insert("enable_append".to_string(), enable_append.clone());
        }

        if let Some(atomic_write_dir) = storage_options.0.get("hdfs_atomic_write_dir") {
            config_map.insert("atomic_write_dir".to_string(), atomic_write_dir.clone());
        }

        let operator = Operator::from_iter::<Hdfs>(config_map)
            .map_err(|e| Error::invalid_input(format!("Failed to create HDFS operator: {:?}", e)))?
            .finish();

        let opendal_store = Arc::new(OpendalStore::new(operator));

        let mut url = base_path;
        if !url.path().ends_with('/') {
            url.set_path(&format!("{}/", url.path()));
        }

        Ok(ObjectStore {
            scheme: url.scheme().to_string(),
            inner: opendal_store,
            block_size,
            max_iop_size: *DEFAULT_MAX_IOP_SIZE,
            use_constant_size_upload_parts: params.use_constant_size_upload_parts,
            list_is_lexically_ordered: params.list_is_lexically_ordered.unwrap_or(true),
            io_parallelism: DEFAULT_HDFS_IO_PARALLELISM,
            download_retry_count: storage_options.download_retry_count(),
            io_tracker: Default::default(),
            store_prefix: self.calculate_object_store_prefix(&url, params.storage_options())?,
        })
    }

    /// Extract the path relative to the HDFS root.
    ///
    /// Since the full HDFS path is already set as the OpenDAL operator's `root`,
    /// we return the root path ("/") here to avoid path duplication.
    /// Otherwise, the path would be appended to the root again, resulting in
    /// paths like `/user/data/user/data/` instead of `/user/data/`.
    fn extract_path(&self, _url: &Url) -> Result<Path> {
        Ok(Path::from("/"))
    }

    /// Calculate the unique prefix for this HDFS store.
    ///
    /// The prefix encodes the namenode host and port to uniquely identify the HDFS cluster.
    /// For example, `hdfs$namenode:8020`.
    fn calculate_object_store_prefix(
        &self,
        url: &Url,
        _storage_options: Option<&HashMap<String, String>>,
    ) -> Result<String> {
        Ok(format!("{}${}", url.scheme(), url.authority()))
    }
}

#[cfg(test)]
mod tests {
    use super::HdfsStoreProvider;
    use crate::object_store::ObjectStoreProvider;
    use url::Url;

    #[test]
    fn test_hdfs_store_path() {
        let provider = HdfsStoreProvider;

        let url = Url::parse("hdfs://namenode:8020/data/my_dataset").unwrap();
        let path = provider.extract_path(&url).unwrap();
        // Since the full path is set as OpenDAL's root,
        // extract_path returns "/" to avoid path duplication.
        let expected_path = object_store::path::Path::from("/");
        assert_eq!(path, expected_path);
    }

    #[test]
    fn test_hdfs_store_path_without_port() {
        let provider = HdfsStoreProvider;

        let url = Url::parse("hdfs://namenode/data/my_dataset").unwrap();
        let path = provider.extract_path(&url).unwrap();
        let expected_path = object_store::path::Path::from("/");
        assert_eq!(path, expected_path);
    }

    #[test]
    fn test_hdfs_store_prefix() {
        let provider = HdfsStoreProvider;

        let url = Url::parse("hdfs://namenode:8020/data/my_dataset").unwrap();
        let prefix = provider
            .calculate_object_store_prefix(&url, None)
            .unwrap();
        
        println!("prefix: {prefix}");
        assert_eq!(prefix, "hdfs$namenode:8020");
    }

    #[test]
    fn test_hdfs_store_prefix_without_port() {
        let provider = HdfsStoreProvider;

        let url = Url::parse("hdfs://namenode/data/my_dataset").unwrap();
        let prefix = provider
            .calculate_object_store_prefix(&url, None)
            .unwrap();
        assert_eq!(prefix, "hdfs$namenode");
    }

    // tbdsfs:// scheme 兼容性测试
    #[test]
    fn test_tbdsfs_store_path() {
        let provider = HdfsStoreProvider;

        let url = Url::parse("tbdsfs://mycluster/data/my_dataset").unwrap();
        let path = provider.extract_path(&url).unwrap();
        let expected_path = object_store::path::Path::from("/");
        assert_eq!(path, expected_path);
    }

    #[test]
    fn test_tbdsfs_store_prefix() {
        let provider = HdfsStoreProvider;

        let url = Url::parse("tbdsfs://mycluster/data/my_dataset").unwrap();
        let prefix = provider
            .calculate_object_store_prefix(&url, None)
            .unwrap();
        assert_eq!(prefix, "tbdsfs$mycluster");
    }
}
