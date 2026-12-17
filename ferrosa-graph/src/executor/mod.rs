//! Graph query executor.

pub mod aggregate;
pub mod eval;
pub mod expand;
pub mod leapfrog;
pub mod result;
pub mod spill;
pub mod stream;
pub mod subscribe;
mod typed;
pub mod varpath;

pub use eval::{eval_expr, filter_passes, partition_to_json};
pub use expand::sort_rows;
pub use result::{GraphResult, QueryStats};
#[cfg(test)]
pub use stream::collect_to_graph_result;
pub use stream::{RowStream, RowVals};
mod scalar_index;

pub mod io;
