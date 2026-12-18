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
