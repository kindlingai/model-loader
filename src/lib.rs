//! model-loader: download model files once and copy them to every node on the LAN.
//!
//! One module per package of the Go implementation it replaces, with the same names.

pub mod catalog;
pub mod daemon;
pub mod discovery;
pub mod logx;
pub mod request;
pub mod server;
pub mod source;
pub mod store;
pub mod transfer;
pub mod want;
pub mod xxh64;
