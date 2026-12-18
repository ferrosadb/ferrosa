// Copyright (C) 2026, Ferrosa, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     https://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! SPARQL endpoint error types.

use std::fmt;

/// Errors from the SPARQL endpoint.
#[derive(Debug)]
pub enum SparqlError {
    /// SPARQL parse error (invalid syntax).
    Parse(String),
    /// Query planning error (unsupported feature, unknown prefix, etc.).
    Plan(String),
    /// Execution error (storage failure, timeout, etc.).
    Execution(String),
    /// The requested keyspace does not exist or has no RDF triples table.
    KeyspaceNotFound(String),
    /// Authentication or authorization failure.
    AccessDenied(String),
    /// An `ALTER` ran during the request and nothing was written. The same
    /// request can succeed when retried.
    SchemaChanged(String),
    /// Internal error.
    Internal(String),
}

impl fmt::Display for SparqlError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Parse(msg) => write!(f, "SPARQL parse error: {msg}"),
            Self::Plan(msg) => write!(f, "SPARQL plan error: {msg}"),
            Self::Execution(msg) => write!(f, "SPARQL execution error: {msg}"),
            Self::KeyspaceNotFound(ks) => write!(f, "keyspace not found: {ks}"),
            Self::AccessDenied(msg) => write!(f, "access denied: {msg}"),
            Self::SchemaChanged(msg) => write!(f, "{msg}"),
            Self::Internal(msg) => write!(f, "internal error: {msg}"),
        }
    }
}

impl std::error::Error for SparqlError {}

impl From<ferrosa_common::Error> for SparqlError {
    fn from(e: ferrosa_common::Error) -> Self {
        if matches!(e.kind(), ferrosa_common::ErrorKind::SchemaChanged { .. }) {
            return Self::SchemaChanged(e.to_string());
        }
        Self::Execution(e.to_string())
    }
}

impl From<ferrosa_cluster::error::ClusterError> for SparqlError {
    fn from(e: ferrosa_cluster::error::ClusterError) -> Self {
        Self::Execution(e.to_string())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_request_an_alter_refused_keeps_its_kind() {
        let refused = ferrosa_common::Error::from(ferrosa_common::ErrorKind::SchemaChanged {
            table: "ks.rdf_triples".to_string(),
            detail: "an ALTER".to_string(),
        });
        assert!(matches!(
            SparqlError::from(refused),
            SparqlError::SchemaChanged(_)
        ));
    }
}
