-- Copyright (C) 2026, Ferrosa, Inc.
--
-- Licensed under the Apache License, Version 2.0 (the "License");
-- you may not use this file except in compliance with the License.
-- You may obtain a copy of the License at
--
--     https://www.apache.org/licenses/LICENSE-2.0
--
-- Unless required by applicable law or agreed to in writing, software
-- distributed under the License is distributed on an "AS IS" BASIS,
-- WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
-- See the License for the specific language governing permissions and
-- limitations under the License.

/-
  Ferrosa formal specification — interval and timestamp arithmetic
  ================================================================

  `'30 days'::interval`, `$1::interval` from text, `timestamptz ± interval` and the
  comparison of the result (`specs/in-process/pg-mbx-cache-sql.md`, item 3). mbx-cache
  runs `DELETE … WHERE created_at < now() - $1::interval` with `$1 = '<n> days'`.

  PostgreSQL's contract (documentation, "Date/Time Types" and "Date/Time Functions"):

  * an interval is three independent fields: months, days, microseconds. They are not
    normalized into each other ('1 day' is not '24 hours' as a value, though both
    compare equal; see below);
  * `t + i` adds the months first (day of month clamped to the target month's length),
    then the days, then the microseconds; `t - i` is `t + (-i)`;
  * interval comparison uses PostgreSQL's linear key: 30-day months and 24-hour days,
    in microseconds.

  The engine evaluates in UTC (timestamps are UTC microseconds), so a day is exactly
  86 400 000 000 µs and day/µs addition is plain integer addition. This model covers
  the day and microsecond fields, which is what mbx-cache uses; the month step is the
  calendar clamp in `ferrosa-sql/src/general/interval.rs` and is tested there.

  Implementation: `ferrosa-sql/src/general/interval.rs`.

  * `sub_is_add_neg` — `t - i = t + (-i)`.
  * `add_sub_cancel` — adding then subtracting the same day/µs interval is the identity.
  * `sub_pos_lt` — subtracting a positive interval moves strictly into the past, so
    `created_at < now() - '30 days'` selects only rows older than 30 days.
  * `cmp_key_monotone_days` — more days is a larger interval.
-/

namespace Ferrosa.Sql.Interval

/-- Microseconds in one UTC day. -/
def dayMicros : Int := 86400000000

/-- The day and microsecond fields of an interval (months are zero in this model). -/
structure Iv where
  days : Int
  micros : Int
  deriving DecidableEq, Repr

def neg (i : Iv) : Iv := ⟨-i.days, -i.micros⟩

/-- The interval's length in UTC microseconds. -/
def span (i : Iv) : Int := i.days * dayMicros + i.micros

/-- `t + i` on a UTC microsecond timestamp. -/
def add (t : Int) (i : Iv) : Int := t + span i

/-- `t - i`. -/
def sub (t : Int) (i : Iv) : Int := t - span i

/-- PostgreSQL's comparison key for an interval (months are 30 days). -/
def cmpKey (months : Int) (i : Iv) : Int := (months * 30 + i.days) * dayMicros + i.micros

/-- Negating an interval negates its span. -/
theorem span_neg (i : Iv) : span (neg i) = - span i := by
  simp only [span, neg]
  rw [Int.neg_mul]
  omega

/-- `t - i` is `t + (-i)`. -/
theorem sub_is_add_neg (t : Int) (i : Iv) : sub t i = add t (neg i) := by
  simp only [sub, add, span_neg]
  omega

/-- Adding then subtracting the same interval returns the original timestamp. -/
theorem add_sub_cancel (t : Int) (i : Iv) : sub (add t i) i = t := by
  simp only [sub, add]
  omega

/-- Subtracting a positive interval moves a timestamp strictly earlier (`t - i < t`). -/
theorem sub_pos_lt (t : Int) (i : Iv) (h : 0 < span i) : sub t i < t := by
  simp only [sub]
  omega

/-- A row is swept exactly when it is older than the cutoff. -/
theorem sweep_selects_older (now created : Int) (i : Iv) :
    created < sub now i ↔ created + span i < now := by
  simp only [sub]
  omega

/-- `'<n> days'` with `n > 0` is a positive span. -/
theorem days_positive (n : Int) (h : 0 < n) : 0 < span ⟨n, 0⟩ := by
  simp only [span, dayMicros]
  omega

/-- Adding a positive number of days strictly increases an interval's comparison key. -/
theorem cmp_key_monotone_days (m : Int) (i : Iv) (d : Int) (h : 0 < d) :
    cmpKey m i < cmpKey m ⟨i.days + d, i.micros⟩ := by
  simp only [cmpKey, dayMicros]
  have : 0 < d * 86400000000 := Int.mul_pos h (by decide)
  rw [show (m * 30 + (i.days + d)) * 86400000000 = (m * 30 + i.days) * 86400000000 + d * 86400000000 by
    rw [Int.add_mul (m * 30) , Int.add_mul (m*30), Int.add_mul i.days]; omega]
  omega

/-- '1 day' and '24 hours' compare equal though their fields differ. -/
theorem day_eq_24h_key : cmpKey 0 ⟨1, 0⟩ = cmpKey 0 ⟨0, 24 * 3600 * 1000000⟩ := by
  decide

end Ferrosa.Sql.Interval
