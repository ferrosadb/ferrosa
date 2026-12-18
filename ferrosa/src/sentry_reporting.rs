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

//! Module: Where this node's errors go besides the log.
//!
//! Correctness: Correct when an absent DSN starts nothing, when what is sent
//! names the build it came from, and when a warning does not arrive as an
//! error.
//!
//! Last revised: 2026-08-28
//! Last changed: New.
//!
//! # Why the DSN is not in this file
//!
//! ferrosa is a PUBLIC repository. A Sentry DSN is not a secret — it is a
//! write-only ingest key meant to be embedded in a client — but one committed
//! to a public repo can be used by anyone to write into the project, and
//! rotating it then needs a release. The installer supplies it as
//! `FERROSA_SENTRY_DSN`.
//!
//! # Errors only
//!
//! Warnings become breadcrumbs, not events: they are context for the error
//! that follows, and as events they would bury it. Everything below WARN stays
//! in the log — a storage engine at info level would exhaust the quota in
//! minutes and hide every error underneath the noise.

/// The commit this binary was built from, or `unknown`. Set by build.rs.
pub const BUILD_SHA: &str = env!("FERROSA_BUILD_SHA");

/// The environment variable the installer sets.
const DSN_VAR: &str = "FERROSA_SENTRY_DSN";

/// How this build identifies itself: `ferrosa@version+sha`.
///
/// An unknown commit degrades to the version rather than shipping the word
/// "unknown" into a release name, which would group every unstamped build of
/// every version together.
pub fn release_id(version: &str, build_sha: &str) -> String {
    if build_sha.is_empty() || build_sha == "unknown" {
        format!("ferrosa@{version}")
    } else {
        format!("ferrosa@{version}+{build_sha}")
    }
}

/// Whether a configured value can be used as a DSN.
///
/// An unset variable reaches a process from a shell script as an empty string,
/// and starting the SDK with one reports a configuration error on every launch
/// about a side channel nobody asked for. Plain `http` is refused: it would put
/// diagnostics on the wire in the clear.
pub fn usable_dsn(value: Option<&str>) -> Option<&str> {
    value
        .map(str::trim)
        .filter(|dsn| !dsn.is_empty() && dsn.starts_with("https://"))
}

/// Start Sentry if the installer configured it.
///
/// The guard must live as long as the process: dropping it stops sending,
/// which quietly loses the errors that happen during shutdown — exactly the
/// ones worth having from a database.
#[must_use = "dropping this stops error reporting"]
pub fn start() -> Option<sentry::ClientInitGuard> {
    let configured = std::env::var(DSN_VAR).ok();
    let dsn = usable_dsn(configured.as_deref())?;
    let release = release_id(env!("CARGO_PKG_VERSION"), BUILD_SHA);
    // Field by field: ClientOptions is #[non_exhaustive], so a struct
    // expression does not compile from outside the SDK.
    let mut options = sentry::ClientOptions::default();
    options.release = Some(release.clone().into());
    // Never. A database node's environment names the machine and the operator.
    options.send_default_pii = false;
    let guard = sentry::init((dsn, options));
    tracing::info!(%release, "errors report to Sentry");
    Some(guard)
}

/// The layer that turns `tracing::error!` into a Sentry event, installed only
/// when [`start`] found a DSN (`configured`); `None` otherwise, which tracing
/// treats as no layer at all.
///
/// Spans never become Sentry spans. sentry-tracing's default span filter
/// takes every INFO span and starts a transaction for it, formatting its
/// fields on the way; the storage engine opens one per read, so that cost
/// landed on every request whether or not a DSN was configured. This node
/// does no performance tracing through Sentry, so the filter refuses all.
pub fn layer<S>(configured: bool) -> Option<SentryOnErrorPaths<S>>
where
    S: tracing::Subscriber + for<'a> tracing_subscriber::registry::LookupSpan<'a>,
{
    use tracing_subscriber::Layer;
    configured.then(|| sentry_layer().with_filter(tracing_subscriber::filter::LevelFilter::WARN))
}

/// The Sentry layer behind a WARN level filter of its own. A per-layer filter,
/// not a check inside the layer: tracing disables an INFO or DEBUG callsite for
/// this layer outright, so a request path never calls into Sentry, never
/// builds a span for it and never formats a field for it.
pub type SentryOnErrorPaths<S> = tracing_subscriber::filter::Filtered<
    sentry_tracing::SentryLayer<S>,
    tracing_subscriber::filter::LevelFilter,
    S,
>;

fn sentry_layer<S>() -> sentry_tracing::SentryLayer<S>
where
    S: tracing::Subscriber + for<'a> tracing_subscriber::registry::LookupSpan<'a>,
{
    sentry_tracing::layer()
        .event_filter(|meta| match *meta.level() {
            tracing::Level::ERROR => sentry_tracing::EventFilter::Event,
            tracing::Level::WARN => sentry_tracing::EventFilter::Breadcrumb,
            _ => sentry_tracing::EventFilter::Ignore,
        })
        .span_filter(|_| false)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_release_id_names_the_version_and_the_commit() {
        assert_eq!(
            release_id("0.17.0", "a1b2c3d4e5f6"),
            "ferrosa@0.17.0+a1b2c3d4e5f6"
        );
    }

    #[test]
    fn an_unknown_commit_falls_back_to_the_version() {
        assert_eq!(release_id("0.17.0", "unknown"), "ferrosa@0.17.0");
        assert_eq!(release_id("0.17.0", ""), "ferrosa@0.17.0");
    }

    /// A build nobody else can reproduce should say so.
    #[test]
    fn a_dirty_build_is_marked() {
        assert!(release_id("0.17.0", "abc123-dirty").ends_with("+abc123-dirty"));
    }

    /// The shape an unset variable takes in a shell script.
    #[test]
    fn an_empty_dsn_is_absent_not_broken() {
        assert!(usable_dsn(None).is_none());
        assert!(usable_dsn(Some("")).is_none());
        assert!(usable_dsn(Some("   ")).is_none());
    }

    /// Plain http would put diagnostics on the wire in the clear.
    #[test]
    fn a_non_https_dsn_is_refused() {
        assert!(usable_dsn(Some("http://k@example.com/1")).is_none());
        assert!(usable_dsn(Some("not-a-dsn")).is_none());
    }

    #[test]
    fn a_usable_dsn_is_accepted_and_trimmed() {
        assert_eq!(
            usable_dsn(Some("  https://k@o1.ingest.us.sentry.io/2 ")),
            Some("https://k@o1.ingest.us.sentry.io/2")
        );
    }

    /// The storage engine opens an INFO span on every read. sentry-tracing's
    /// default span filter takes INFO spans, so each one used to start a
    /// Sentry transaction, format its fields and put it on the hub's scope:
    /// 4.5% of node CPU at saturation in the 2026-12-12 lab profile, DSN or
    /// not. This module reports errors only, so a span must reach Sentry
    /// never. Observed through the hub's scope, the place the layer puts the
    /// span it created on enter.
    #[test]
    fn a_request_span_never_becomes_a_sentry_span() {
        use tracing_subscriber::layer::SubscriberExt;

        let subscriber = tracing_subscriber::registry().with(layer(true));
        tracing::subscriber::with_default(subscriber, || {
            for level_span in [
                tracing::error_span!("failing.op"),
                tracing::warn_span!("slow.op"),
                tracing::info_span!("storage.read", table = "ks.t"),
            ] {
                let _entered = level_span.entered();
                let on_scope = sentry::Hub::current().configure_scope(|scope| scope.get_span());
                assert!(
                    on_scope.is_none(),
                    "a tracing span became a Sentry span: {:?}",
                    on_scope.map(|span| span.get_trace_context().op)
                );
            }
        });
    }

    /// With Sentry configured, nothing below WARN reaches its layer: an INFO or
    /// DEBUG callsite is disabled outright, so the request path pays nothing
    /// for it. WARN (breadcrumb) and ERROR (event) still arrive.
    #[test]
    fn a_configured_sentry_layer_sees_only_warnings_and_errors() {
        use tracing_subscriber::layer::SubscriberExt;

        let subscriber = tracing_subscriber::registry().with(layer(true));
        tracing::subscriber::with_default(subscriber, || {
            assert!(tracing::info_span!("storage.read").is_disabled());
            assert!(tracing::debug_span!("storage.read").is_disabled());
            assert!(!tracing::enabled!(tracing::Level::INFO));
            assert!(tracing::enabled!(tracing::Level::WARN));
            assert!(tracing::enabled!(tracing::Level::ERROR));
        });
    }

    /// No DSN, no layer: a node that does not report to Sentry runs none of
    /// its code, on any path.
    #[test]
    fn an_unconfigured_sentry_installs_no_layer() {
        assert!(layer::<tracing_subscriber::Registry>(false).is_none());
        assert!(layer::<tracing_subscriber::Registry>(true).is_some());
    }

    /// A build.rs that silently stopped running fails here, not in a report
    /// months from now.
    #[test]
    fn this_build_carries_a_stamp() {
        assert!(
            !BUILD_SHA.is_empty(),
            "build.rs did not set FERROSA_BUILD_SHA"
        );
    }
}
