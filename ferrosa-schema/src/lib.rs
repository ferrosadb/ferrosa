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

//! Schema management for the Ferrosa distributed database.
//!
//! This crate is the authority for keyspaces, tables, columns, and roles.
//! Every mutating operation requires an `AuthContext` (ADR-006).
//! Every mutation emits an audit event (ADR-008).

pub mod audit;
pub mod auth;
pub mod convert;
pub mod error;
pub mod jsonb_rules;
mod lifecycle;
pub mod metadata;
pub mod registry;
pub mod secrets;
pub mod serde_helpers;
pub mod startup;
pub mod system;
pub mod validation;
pub mod virtual_registry;
pub mod virtual_table;

pub use audit::{
    AuditContext, AuditEvent, AuditEventKind, AuditLogEntry, AuditSink, CompositeSink,
    GraphAuditStatus, LogAuditSink, SystemTableAuditSink, TestAuditSink,
};
pub use auth::{
    check_permission, AuthContext, AuthRateLimiter, GrantEntry, PasswordHasher, PasswordPolicy,
    Permission, RateLimitConfig, Resource, RoleMetadata, RoleUpdates, ScramCredential,
};
pub use convert::{cql_to_marshal_type, TABLE_ID_EXTENSION};
pub use error::{Result, SchemaError, SchemaErrorKind};
pub use lifecycle::{SchemaReadLease, SchemaWriteLease};
pub use metadata::{
    CachingParams, ClusteringOrder, ColumnKind, ColumnMask, ColumnMetadata, IndexMetadata,
    KeyspaceMetadata, KeyspaceUpdates, ReplicationParams, TableFlag, TableMetadata, TableParams,
    TableUpdates, UserAggregateMetadata, UserFunctionMetadata, UserTypeMetadata,
};
pub use registry::{is_system_keyspace, AuthMethod, Schema, SchemaConfig, SchemaSnapshot};
pub use secrets::{EnvSecretsProvider, SecretsError, SecretsProvider};
pub use startup::{
    validate_production_requirements, DeploymentMode, ProductionCheckConfig, ProductionViolation,
};
pub use system::auth_tables::{
    query_audit_log, query_role_members, query_role_permissions, query_roles, RoleMemberRow,
    RolePermissionRow, RoleRow,
};
pub use system::local::{query_local, query_local_with_view, LocalInfo, NodeConfig};
pub use system::peers::{query_peers, query_peers_with_view, ClusterState, PeerInfo};
pub use system::schema_tables::{
    query_columns, query_keyspaces, query_tables, ColumnRow, KeyspaceRow, TableRow,
};
pub use system::TopologyView;
pub use virtual_registry::VirtualTableRegistry;
pub use virtual_table::{
    ColumnFilter, PredicateOp, RowPredicate, SubscriptionMode, VirtualColumnDef,
    VirtualColumnUpdate, VirtualRow, VirtualTable, VirtualTableUpdate, WireType,
};
