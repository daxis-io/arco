//! Route handlers for Iceberg REST Catalog endpoints.

pub(crate) mod authority;
pub mod catalog;
pub mod config;
mod load_metadata;
pub mod namespaces;
pub mod openapi;
mod publish_table;
pub mod tables;
pub(crate) mod utils;
