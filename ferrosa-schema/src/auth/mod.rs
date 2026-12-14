//! Authentication and authorization types.

pub mod bootstrap;
pub mod password;
pub mod permission;
pub mod rate_limit;
pub mod role;
pub mod scram;
pub(crate) mod verified;

pub use password::{PasswordHasher, PasswordPolicy};
pub use permission::{check_permission, GrantEntry, Permission, Resource};
pub use rate_limit::{AuthRateLimiter, RateLimitConfig};
pub use role::{AuthContext, RoleMetadata, RoleUpdates};
pub use scram::ScramCredential;
