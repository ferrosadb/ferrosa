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

//! Pure transitions. The host commits each accepted change with its storage read set.
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn transitions_are_conditional() {
        use Status::*;
        assert_eq!(Pending.apply(Action::Claim), Some(InProgress));
        assert_eq!(InProgress.apply(Action::Claim), None);
        assert_eq!(InProgress.apply(Action::Cancel), Some(Canceling));
        assert_eq!(Canceling.apply(Action::Complete), None);
        assert_eq!(Canceling.apply(Action::AcknowledgeCancel), Some(Canceled));
        assert_eq!(Pending.apply(Action::Cancel), Some(Canceled));
        for s in [Completed, Error, Canceled] {
            assert!(s.terminal());
            assert_eq!(s.apply(Action::Claim), None);
        }
    }
    #[test]
    fn ordered_wave() {
        use Restart::*;
        let children = [Permanent, Transient, Transient, Temporary];
        let wave = Strategy::RestForOne
            .plan(&children, 1, Exit::Abnormal)
            .unwrap();
        assert_eq!(wave.stop().collect::<Vec<_>>(), [3, 2]);
        assert_eq!(wave.start().collect::<Vec<_>>(), [1, 2]);
        let all = Strategy::OneForAll
            .plan(&children, 1, Exit::Abnormal)
            .unwrap();
        assert_eq!(all.stop().collect::<Vec<_>>(), [3, 2, 0]);
        assert_eq!(all.start().collect::<Vec<_>>(), [0, 1, 2]);
        for reason in [Exit::Normal, Exit::Shutdown, Exit::TaggedShutdown] {
            assert!(Strategy::OneForAll.plan(&children, 1, reason).is_none());
            assert!(Strategy::OneForOne.plan(&children, 0, reason).is_some());
        }
        assert!(Strategy::OneForAll
            .plan(&children, 3, Exit::Abnormal)
            .is_none());
    }
}

use serde::{Deserialize, Serialize};

/// The durable disposition of a single attempt.
#[derive(Debug, Copy, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Status {
    Pending,
    InProgress,
    Canceling,
    Canceled,
    Completed,
    Error,
}

/// Requested transition, subject to validation against the stored disposition.
pub enum Action {
    Claim,
    Cancel,
    Complete,
    AcknowledgeCancel,
    Fail,
}

impl Status {
    pub fn terminal(self) -> bool {
        matches!(self, Self::Completed | Self::Error | Self::Canceled)
    }
    /// A rejected transition must leave the original record unchanged.
    pub fn apply(self, action: Action) -> Option<Self> {
        use Action::*;
        use Status::*;
        match (self, action) {
            (Pending, Claim) => Some(InProgress),
            (Pending, Cancel) | (Canceling, AcknowledgeCancel) => Some(Canceled),
            (InProgress, Cancel) => Some(Canceling),
            (InProgress, Complete) => Some(Completed),
            (InProgress | Canceling, Fail) => Some(Error),
            _ => None,
        }
    }
}

pub enum Restart {
    Permanent,
    Transient,
    Temporary,
}
pub enum Strategy {
    OneForOne,
    OneForAll,
    RestForOne,
}
#[derive(Copy, Clone)]
pub enum Exit {
    Normal,
    Shutdown,
    TaggedShutdown,
    Abnormal,
}

/// Borrow the frozen list. Planning requires no allocation or graph traversal.
pub struct Wave<'a> {
    children: &'a [Restart],
    failed: usize,
    range: std::ops::Range<usize>,
}
impl Strategy {
    /// The caller supplies the active children in supervisor start order.
    pub fn plan<'a>(
        &self,
        children: &'a [Restart],
        failed: usize,
        reason: Exit,
    ) -> Option<Wave<'a>> {
        match children.get(failed)? {
            Restart::Temporary => return None,
            Restart::Transient if !matches!(reason, Exit::Abnormal) => return None,
            _ => {}
        }
        let range = match self {
            Self::OneForOne => failed..failed + 1,
            Self::OneForAll => 0..children.len(),
            Self::RestForOne => failed..children.len(),
        };
        Some(Wave {
            children,
            failed,
            range,
        })
    }
}
impl Wave<'_> {
    /// Stop siblings in reverse order, excluding the already terminated child.
    pub fn stop(&self) -> impl Iterator<Item = usize> + '_ {
        (self.range.start..self.range.end)
            .rev()
            .filter(|i| *i != self.failed)
    }
    /// Temporary children stopped during teardown stay down.
    pub fn start(&self) -> impl Iterator<Item = usize> + '_ {
        (self.range.start..self.range.end)
            .filter(|i| !matches!(self.children[*i], Restart::Temporary))
    }
}

/// Minute-resolution UTC schedules. Masks avoid allocating or iterating over missed ticks.
pub struct Cron {
    minute: u64,
    hour: u64,
}

impl Cron {
    /// Daily five-field cron or the connector protocol's zero-second Quartz form.
    /// Calendar constraints outside this subset fail admission.
    pub fn parse(expression: &str) -> Option<Self> {
        let mut parts = expression.split_ascii_whitespace();
        let a = parts.next()?;
        let b = parts.next()?;
        let c = parts.next()?;
        let d = parts.next()?;
        let e = parts.next()?;
        let (minute, hour) = match (a, b, c, d, e, parts.next(), parts.next()) {
            (m, h, "*", "*", "*", None, None) => (m, h),
            ("0", m, h, "*", "*", Some("?"), None) => (m, h),
            _ => return None,
        };
        Some(Self {
            minute: mask(minute, 60)?,
            hour: mask(hour, 24)?,
        })
    }

    /// Return the most recent scheduled UTC minute strictly after the durable cursor.
    pub fn due(&self, now: u64, cursor: u64) -> Option<u64> {
        if now <= cursor {
            return None;
        }
        let hour = now / 60;
        for offset in 0..=24 {
            let candidate = hour.checked_sub(offset)?;
            if self.hour & (1 << (candidate % 24)) == 0 {
                continue;
            }
            let allowed = if offset == 0 {
                (1u64 << (now % 60 + 1)) - 1
            } else {
                u64::MAX
            };
            let minutes = allowed & self.minute;
            if minutes != 0 {
                let due = candidate * 60 + u64::from(63 - minutes.leading_zeros());
                return (due > cursor).then_some(due);
            }
        }
        None
    }
}

fn mask(expr: &str, limit: u8) -> Option<u64> {
    let number = |s: &str| s.parse::<u8>().ok().filter(|n| *n < limit);
    let mut bits = 0;
    for item in expr.split(',') {
        let (range, step) = match item.split_once('/') {
            Some((range, step)) => (
                range,
                step.parse::<u8>().ok().filter(|s| *s > 0 && *s <= limit)?,
            ),
            None => (item, 1),
        };
        let (start, end) = if range == "*" {
            (0, limit - 1)
        } else if let Some((a, b)) = range.split_once('-') {
            (number(a)?, number(b)?)
        } else {
            let n = number(range)?;
            (n, if item.contains('/') { limit - 1 } else { n })
        };
        if start > end {
            return None;
        }
        for n in (start..=end).step_by(usize::from(step)) {
            bits |= 1u64 << n;
        }
    }
    Some(bits)
}

#[cfg(test)]
mod clock_tests {
    use super::*;
    #[test]
    fn latest_due_minute_survives_downtime_and_clock_reversal() {
        let cron = Cron::parse("0 10 0 * * ?").unwrap();
        assert_eq!(cron.due(1449, 9), Some(10));
        assert_eq!(cron.due(1450, 10), Some(1450));
        assert_eq!(cron.due(1449, 1450), None);
        let step = Cron::parse("*/5 * * * *").unwrap();
        assert_eq!(step.due(1234, 0), Some(1230));
        assert_eq!(step.due(1234, 1230), None);
        for invalid in [
            "0 */0 * * * ?",
            "0 60 12 * * ?",
            "* * * * * ?",
            "0 5 24 * * ?",
            "0 0 * * MON",
            "@daily",
        ] {
            assert!(Cron::parse(invalid).is_none(), "{invalid}");
        }
    }
}
