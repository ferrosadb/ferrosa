// Arrow Flight converts whole record batches per call, off the CQL request path; tracked on t_89e82938.
#![allow(clippy::result_large_err)]
#![forbid(unsafe_code)]

pub mod convert;
pub mod plan;
pub mod server;
pub mod service;
pub mod token;
