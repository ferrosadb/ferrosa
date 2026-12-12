//! Error types for ferrosa-schema.

use std::fmt;

use crate::auth::permission::{Permission, Resource};

/// Errors that can occur in schema operations.
///
/// `#[non_exhaustive]` allows adding variants without semver breakage.
#[derive(Debug)]
#[non_exhaustive]
pub enum SchemaError {
    /// Keyspace already exists.
    KeyspaceExists(String),
    /// Keyspace not found.
    KeyspaceNotFound(String),
    /// Table already exists (keyspace, table).
    TableExists(String, String),
    /// Table not found (keyspace, table).
    TableNotFound(String, String),
    /// Role already exists.
    RoleExists(String),
    /// Role not found.
    RoleNotFound(String),
    /// Intentionally vague — does not reveal whether role exists,
    /// can't login, or has a bad password.
    AuthenticationFailed,
    /// Rate limited — too many failed attempts.
    AuthenticationThrottled,
    /// Insufficient permissions for the requested operation. `resource` is
    /// boxed: inline, a function resource made this the largest variant.
    PermissionDenied {
        role: String,
        permission: Permission,
        resource: Box<Resource>,
    },
    /// Cannot modify a system keyspace.
    SystemKeyspaceProtected(String),
    /// Granting a role would create a cycle.
    RoleCycleDetected(String),
    /// Password does not meet policy requirements.
    PasswordTooWeak { violations: Vec<String> },
    /// Cannot modify a system-managed table (keyspace, table).
    SystemTableProtected(String, String),
    /// User-defined type already exists (keyspace, type).
    TypeExists(String, String),
    /// User-defined type not found (keyspace, type).
    TypeNotFound(String, String),
    /// Field already exists in a user-defined type.
    FieldExists(Box<UdtField>),
    /// Field not found in a user-defined type.
    FieldNotFound(Box<UdtField>),
    /// User-defined function already exists (keyspace, function).
    FunctionExists(String, String),
    /// User-defined function not found (keyspace, function).
    FunctionNotFound(String, String),
    /// User-defined aggregate already exists (keyspace, aggregate).
    AggregateExists(String, String),
    /// User-defined aggregate not found (keyspace, aggregate).
    AggregateNotFound(String, String),
    /// Generic schema validation error.
    InvalidSchema(String),
    /// jsonb (at any depth) in a partition or clustering key column (D3, D21).
    JsonbInKey(Box<JsonbInKeyInfo>),
    /// A jsonb nesting D21 forbids: set element, map key or vector element.
    JsonbNesting(Box<JsonbNestingInfo>),
}

// Payloads larger than two `String`s are boxed so `SchemaError` (and every
// `Result` carrying it, including `GraphError`) stays 56 bytes instead of 104.
// The `schema_error_is_small` test guards the size.

/// A field of a user-defined type: payload of [`SchemaError::FieldExists`]
/// and [`SchemaError::FieldNotFound`].
#[derive(Debug)]
pub struct UdtField {
    pub keyspace: String,
    pub type_name: String,
    pub field: String,
}

impl UdtField {
    pub fn boxed(keyspace: String, type_name: String, field: String) -> Box<Self> {
        Box::new(Self {
            keyspace,
            type_name,
            field,
        })
    }
}

/// Payload of [`SchemaError::JsonbInKey`].
#[derive(Debug)]
pub struct JsonbInKeyInfo {
    pub keyspace: String,
    pub table: String,
    pub column: String,
    /// `"partition key"` or `"clustering key"`.
    pub position: &'static str,
}

/// Payload of [`SchemaError::JsonbNesting`].
#[derive(Debug)]
pub struct JsonbNestingInfo {
    pub keyspace: String,
    pub table: String,
    pub column: String,
    pub rule: ferrosa_common::cql_type::names::JsonbNestingError,
}

/// The payload of a [`SchemaError`], for matching: `match err.kind() { .. }`.
///
/// Transitional: still the same type as `SchemaError` until it is boxed.
pub type SchemaErrorKind = SchemaError;

impl SchemaError {
    /// The error's payload, for matching.
    pub fn kind(&self) -> &SchemaErrorKind {
        self
    }

    /// Take the payload by value.
    pub fn into_kind(self) -> SchemaErrorKind {
        self
    }

    /// [`SchemaErrorKind::AuthenticationFailed`].
    pub fn authentication_failed() -> Self {
        SchemaErrorKind::AuthenticationFailed
    }

    /// [`SchemaErrorKind::AuthenticationThrottled`].
    pub fn authentication_throttled() -> Self {
        SchemaErrorKind::AuthenticationThrottled
    }
}

impl fmt::Display for SchemaError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::KeyspaceExists(name) => write!(f, "keyspace already exists: {name}"),
            Self::KeyspaceNotFound(name) => write!(f, "keyspace not found: {name}"),
            Self::TableExists(ks, t) => write!(f, "table already exists: {ks}.{t}"),
            Self::TableNotFound(ks, t) => write!(f, "table not found: {ks}.{t}"),
            Self::RoleExists(name) => write!(f, "role already exists: {name}"),
            Self::RoleNotFound(name) => write!(f, "role not found: {name}"),
            Self::AuthenticationFailed => write!(f, "authentication failed"),
            Self::AuthenticationThrottled => {
                write!(f, "too many failed attempts, try again later")
            }
            Self::PermissionDenied {
                role,
                permission,
                resource,
            } => {
                write!(
                    f,
                    "permission denied: {role} lacks {permission} on {resource}"
                )
            }
            Self::SystemKeyspaceProtected(name) => {
                write!(f, "cannot modify system keyspace: {name}")
            }
            Self::RoleCycleDetected(name) => {
                write!(f, "role cycle detected involving: {name}")
            }
            Self::PasswordTooWeak { violations } => {
                write!(f, "password too weak: {}", violations.join(", "))
            }
            Self::SystemTableProtected(ks, t) => {
                write!(f, "cannot modify system table: {ks}.{t}")
            }
            Self::TypeExists(ks, t) => write!(f, "type already exists: {ks}.{t}"),
            Self::TypeNotFound(ks, t) => write!(f, "type not found: {ks}.{t}"),
            Self::FieldExists(udt) => {
                let UdtField {
                    keyspace: ks,
                    type_name: t,
                    field,
                } = &**udt;
                write!(f, "field already exists: {field} in type {ks}.{t}")
            }
            Self::FieldNotFound(udt) => {
                let UdtField {
                    keyspace: ks,
                    type_name: t,
                    field,
                } = &**udt;
                write!(f, "field not found: {field} in type {ks}.{t}")
            }
            Self::FunctionExists(ks, func) => {
                write!(f, "function already exists: {ks}.{func}")
            }
            Self::FunctionNotFound(ks, func) => {
                write!(f, "function not found: {ks}.{func}")
            }
            Self::AggregateExists(ks, agg) => {
                write!(f, "aggregate already exists: {ks}.{agg}")
            }
            Self::AggregateNotFound(ks, agg) => {
                write!(f, "aggregate not found: {ks}.{agg}")
            }
            Self::InvalidSchema(msg) => write!(f, "invalid schema: {msg}"),
            Self::JsonbInKey(info) => {
                let JsonbInKeyInfo {
                    keyspace,
                    table,
                    column,
                    position,
                } = &**info;
                write!(
                    f,
                    "column '{column}' of {keyspace}.{table} is jsonb (or contains jsonb) and \
                     cannot be in the {position}: jsonb is allowed in regular columns only (D3)"
                )
            }
            Self::JsonbNesting(info) => {
                let JsonbNestingInfo {
                    keyspace,
                    table,
                    column,
                    rule,
                } = &**info;
                write!(f, "column '{column}' of {keyspace}.{table}: {rule}")
            }
        }
    }
}

impl std::error::Error for SchemaError {}

/// Result type alias for schema operations.
pub type Result<T> = std::result::Result<T, SchemaError>;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn keyspace_exists_display() {
        let err = SchemaError::KeyspaceExists("ks1".to_string());
        assert!(err.to_string().contains("ks1"));
    }

    #[test]
    fn authentication_failed_is_vague() {
        let err = SchemaError::authentication_failed();
        let msg = err.to_string();
        assert!(!msg.contains("not found"));
        assert!(!msg.contains("login"));
        assert!(!msg.contains("password"));
    }

    #[test]
    fn error_is_send_and_sync() {
        fn assert_send<T: Send>() {}
        fn assert_sync<T: Sync>() {}
        assert_send::<SchemaError>();
        assert_sync::<SchemaError>();
    }

    #[test]
    fn system_table_protected_display() {
        let err = SchemaError::SystemTableProtected("ks".into(), "t".into());
        assert_eq!(err.to_string(), "cannot modify system table: ks.t");
    }

    #[test]
    fn all_variants_display() {
        let errors = vec![
            SchemaError::KeyspaceExists("ks".into()),
            SchemaError::KeyspaceNotFound("ks".into()),
            SchemaError::TableExists("ks".into(), "t".into()),
            SchemaError::TableNotFound("ks".into(), "t".into()),
            SchemaError::RoleExists("r".into()),
            SchemaError::RoleNotFound("r".into()),
            SchemaError::authentication_failed(),
            SchemaError::authentication_throttled(),
            SchemaError::PermissionDenied {
                role: "r".into(),
                permission: Permission::Select,
                resource: Box::new(Resource::Table("ks".into(), "t".into())),
            },
            SchemaError::SystemKeyspaceProtected("system".into()),
            SchemaError::RoleCycleDetected("r".into()),
            SchemaError::PasswordTooWeak {
                violations: vec!["too short".into()],
            },
            SchemaError::SystemTableProtected("ks".into(), "t".into()),
            SchemaError::TypeExists("ks".into(), "t".into()),
            SchemaError::TypeNotFound("ks".into(), "t".into()),
            SchemaError::FieldExists(UdtField::boxed("ks".into(), "t".into(), "f".into())),
            SchemaError::FieldNotFound(UdtField::boxed("ks".into(), "t".into(), "f".into())),
            SchemaError::FunctionExists("ks".into(), "f".into()),
            SchemaError::FunctionNotFound("ks".into(), "f".into()),
            SchemaError::AggregateExists("ks".into(), "a".into()),
            SchemaError::AggregateNotFound("ks".into(), "a".into()),
            SchemaError::InvalidSchema("bad".into()),
        ];
        for err in &errors {
            let _ = err.to_string(); // Should not panic
        }
    }

    /// Golden: every variant's exact Display text. `CqlError::from` embeds
    /// these in client-visible messages, so a layout change must not alter them.
    #[test]
    fn display_golden() {
        use ferrosa_common::cql_type::names::JsonbNestingError;
        let s = |v: &str| v.to_string();
        let cases: Vec<(SchemaError, String)> = vec![
            (
                SchemaError::KeyspaceExists(s("ks")),
                s("keyspace already exists: ks"),
            ),
            (
                SchemaError::KeyspaceNotFound(s("ks")),
                s("keyspace not found: ks"),
            ),
            (
                SchemaError::TableExists(s("ks"), s("t")),
                s("table already exists: ks.t"),
            ),
            (
                SchemaError::TableNotFound(s("ks"), s("t")),
                s("table not found: ks.t"),
            ),
            (SchemaError::RoleExists(s("r")), s("role already exists: r")),
            (SchemaError::RoleNotFound(s("r")), s("role not found: r")),
            (
                SchemaError::authentication_failed(),
                s("authentication failed"),
            ),
            (
                SchemaError::authentication_throttled(),
                s("too many failed attempts, try again later"),
            ),
            (
                SchemaError::PermissionDenied {
                    role: s("bob"),
                    permission: Permission::Modify,
                    resource: Box::new(Resource::Table(s("ks"), s("t"))),
                },
                format!(
                    "permission denied: bob lacks {} on {}",
                    Permission::Modify,
                    Resource::Table(s("ks"), s("t"))
                ),
            ),
            (
                SchemaError::SystemKeyspaceProtected(s("system")),
                s("cannot modify system keyspace: system"),
            ),
            (
                SchemaError::RoleCycleDetected(s("r")),
                s("role cycle detected involving: r"),
            ),
            (
                SchemaError::PasswordTooWeak {
                    violations: vec![s("a"), s("b")],
                },
                s("password too weak: a, b"),
            ),
            (
                SchemaError::SystemTableProtected(s("ks"), s("t")),
                s("cannot modify system table: ks.t"),
            ),
            (
                SchemaError::TypeExists(s("ks"), s("ty")),
                s("type already exists: ks.ty"),
            ),
            (
                SchemaError::TypeNotFound(s("ks"), s("ty")),
                s("type not found: ks.ty"),
            ),
            (
                SchemaError::FieldExists(UdtField::boxed(s("ks"), s("ty"), s("f"))),
                s("field already exists: f in type ks.ty"),
            ),
            (
                SchemaError::FieldNotFound(UdtField::boxed(s("ks"), s("ty"), s("f"))),
                s("field not found: f in type ks.ty"),
            ),
            (
                SchemaError::FunctionExists(s("ks"), s("fn1")),
                s("function already exists: ks.fn1"),
            ),
            (
                SchemaError::FunctionNotFound(s("ks"), s("fn1")),
                s("function not found: ks.fn1"),
            ),
            (
                SchemaError::AggregateExists(s("ks"), s("ag")),
                s("aggregate already exists: ks.ag"),
            ),
            (
                SchemaError::AggregateNotFound(s("ks"), s("ag")),
                s("aggregate not found: ks.ag"),
            ),
            (
                SchemaError::InvalidSchema(s("bad")),
                s("invalid schema: bad"),
            ),
            (
                SchemaError::JsonbInKey(Box::new(JsonbInKeyInfo {
                    keyspace: s("ks"),
                    table: s("t"),
                    column: s("doc"),
                    position: "partition key",
                })),
                s(
                    "column 'doc' of ks.t is jsonb (or contains jsonb) and cannot be in the \
                   partition key: jsonb is allowed in regular columns only (D3)",
                ),
            ),
            (
                SchemaError::JsonbNesting(Box::new(JsonbNestingInfo {
                    keyspace: s("ks"),
                    table: s("t"),
                    column: s("doc"),
                    rule: JsonbNestingError::SetElement,
                })),
                format!("column 'doc' of ks.t: {}", JsonbNestingError::SetElement),
            ),
        ];
        for (err, expected) in cases {
            assert_eq!(err.to_string(), expected, "{err:?}");
        }
    }

    /// Hot-path size guard: schema lookups on every CQL request return
    /// `Result<_, SchemaError>`. 56 bytes is two `String`s plus the tag; a
    /// variant with a larger payload must box it. The target is 16 (a boxed
    /// newtype), see forge task t_6e068600.
    #[test]
    fn schema_error_is_small() {
        assert!(
            std::mem::size_of::<SchemaError>() <= 56,
            "SchemaError is {} bytes",
            std::mem::size_of::<SchemaError>()
        );
        assert!(
            std::mem::size_of::<Result<()>>() <= 56,
            "Result<()> is {} bytes",
            std::mem::size_of::<Result<()>>()
        );
    }
}
