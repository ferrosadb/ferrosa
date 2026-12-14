//! Result-size ratchets for the CQL request path (forge task t_6e068600).
//!
//! `router::route` is the request entry for every statement and returns
//! `Result<RouteResult, CqlError>`; the connection's `handle_query` /
//! `handle_execute` return `HandleResult`. Both `Ok` types are over the
//! 16-byte register-return line on their own, so the boxed `CqlError` adds
//! nothing to them. Pinned at their current size so they cannot grow.

use std::mem::size_of;

use crate::connection::HandleResult;
use crate::error::CqlError;
use crate::router::RouteResult;

#[test]
fn route_is_pinned() {
    let route = size_of::<RouteResult>();
    assert_eq!(size_of::<Result<RouteResult, CqlError>>(), route);
    assert!(route <= 56, "RouteResult grew to {route} bytes");
}

#[test]
fn handle_result_is_pinned() {
    let handle = size_of::<HandleResult>();
    assert!(handle <= 40, "HandleResult grew to {handle} bytes");
}

/// Statement helpers that return no value come back in a register.
#[test]
fn unit_results_return_in_registers() {
    assert_eq!(size_of::<Result<(), CqlError>>(), 8);
    assert!(size_of::<Result<u64, CqlError>>() <= 16);
}
