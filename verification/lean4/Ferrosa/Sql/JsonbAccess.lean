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
  Ferrosa formal specification — jsonb field access
  =================================================

  `jsonb -> text`, `jsonb -> int`, `jsonb ->> text|int`, `jsonb ? text` and
  `jsonb_typeof(jsonb)`, as mbx-cache's metadata store uses them
  (`specs/in-process/pg-mbx-cache-sql.md`, item 2).

  PostgreSQL's contract (documentation, "JSON Functions and Operators"):

  * `j -> 'k'` is the value of key `k` when `j` is an object holding it, else NULL;
  * `j -> n` is element `n` (0-based; negative counts from the end) when `j` is an
    array long enough, else NULL;
  * `j ->> x` is `j -> x` rendered as text: a JSON string yields its contents, a JSON
    `null` yields SQL NULL, anything else its JSON text;
  * `j ? 'k'` is true when `j` is an object with top-level key `k`, an array with a
    string element `k`, or the string `k` itself;
  * `jsonb_typeof(j)` names the top-level kind.
  * Every operator is strict: a NULL operand gives NULL (handled by the evaluator,
    outside this model).

  The implementation is `ferrosa-jsonb/src/access.rs` (`member`, `element`, `text`,
  `has_key`, `type_name`, `resolve_index`), called from `json_op` and `json_typeof` in
  `ferrosa-sql/src/general/eval.rs`. Objects here are
  association lists with distinct keys, which is what a jsonb cell holds after its
  last-key-wins normalization.

  * `has_key_iff_get` — on an object, `?` agrees with `->` being non-NULL.
  * `get_text_is_render_get` — `->>` is `->` rendered.
  * `get_scalar_none` / `index_object_none` — the wrong container gives NULL.
  * `typeof_total` — every value has exactly one type name, from a fixed set.
-/

namespace Ferrosa.Sql.JsonbAccess

inductive J where
  | null
  | bool (b : Bool)
  | num (n : Int)
  | str (s : String)
  | arr (xs : List J)
  | obj (kvs : List (String × J))

def lookup (k : String) : List (String × J) → Option J
  | [] => none
  | (k', v) :: rest => if k' = k then some v else lookup k rest

/-- `j -> 'k'`. -/
def getKey : J → String → Option J
  | .obj kvs, k => lookup k kvs
  | _, _ => none

/-- PostgreSQL's array index: 0-based, negative from the end. -/
def resolveIndex (len : Nat) (i : Int) : Option Nat :=
  if 0 ≤ i then (if i.toNat < len then some i.toNat else none)
  else (if (-i).toNat ≤ len then some (len - (-i).toNat) else none)

/-- `j -> n`. -/
def getIndex : J → Int → Option J
  | .arr xs, i => (resolveIndex xs.length i).bind (fun n => xs[n]?)
  | _, _ => none

/-- The text a `->>` gives for a found value; `none` is SQL NULL. Rendering of
    containers and numbers is the printer's job; here it is an opaque function. -/
def renderText (render : J → String) : J → Option String
  | .null => none
  | .str s => some s
  | j => some (render j)

def getKeyText (render : J → String) (j : J) (k : String) : Option String :=
  (getKey j k).bind (renderText render)

/-- `j ? 'k'`. -/
def hasKey : J → String → Bool
  | .obj kvs, k => (lookup k kvs).isSome
  | .arr xs, k => xs.any (fun x => match x with | .str s => s == k | _ => false)
  | .str s, k => s == k
  | _, _ => false

def typeOf : J → String
  | .null => "null"
  | .bool _ => "boolean"
  | .num _ => "number"
  | .str _ => "string"
  | .arr _ => "array"
  | .obj _ => "object"

/-- On an object, `j ? k` holds exactly when `j -> k` is not NULL. -/
theorem has_key_iff_get (kvs : List (String × J)) (k : String) :
    hasKey (.obj kvs) k = true ↔ (getKey (.obj kvs) k).isSome = true := by
  simp [hasKey, getKey]

/-- `j ->> k` is `j -> k` rendered as text. -/
theorem get_text_is_render_get (render : J → String) (j : J) (k : String) :
    getKeyText render j k = (getKey j k).bind (renderText render) := rfl

/-- A JSON string found under a key comes back unquoted. -/
theorem get_text_string (render : J → String) (kvs : List (String × J)) (k s : String)
    (h : lookup k kvs = some (.str s)) :
    getKeyText render (.obj kvs) k = some s := by
  simp [getKeyText, getKey, h, renderText]

/-- A JSON `null` under a key is SQL NULL through `->>`, though `->` finds it. -/
theorem get_text_json_null (render : J → String) (kvs : List (String × J)) (k : String)
    (h : lookup k kvs = some .null) :
    getKeyText render (.obj kvs) k = none ∧ (getKey (.obj kvs) k).isSome = true := by
  simp [getKeyText, getKey, h, renderText]

/-- A key lookup on anything but an object is NULL. -/
theorem get_scalar_none (k : String) :
    getKey .null k = none ∧ (∀ b, getKey (.bool b) k = none) ∧
    (∀ n, getKey (.num n) k = none) ∧ (∀ s, getKey (.str s) k = none) ∧
    (∀ xs, getKey (.arr xs) k = none) := by
  refine ⟨rfl, fun _ => rfl, fun _ => rfl, fun _ => rfl, fun _ => rfl⟩

/-- An array index on an object is NULL. -/
theorem index_object_none (kvs : List (String × J)) (i : Int) :
    getIndex (.obj kvs) i = none := rfl

/-- The last element is index `-1`. -/
theorem index_minus_one_last (xs : List J) (x : J) :
    getIndex (.arr (xs ++ [x])) (-1) = some x := by
  simp [getIndex, resolveIndex]

/-- An in-range non-negative index is ordinary list indexing. -/
theorem index_nonneg (xs : List J) (n : Nat) (h : n < xs.length) :
    getIndex (.arr xs) (n : Int) = xs[n]? := by
  simp [getIndex, resolveIndex, h]

/-- `jsonb_typeof` always returns one of PostgreSQL's six type names. -/
theorem typeof_total (j : J) :
    typeOf j ∈ ["null", "boolean", "number", "string", "array", "object"] := by
  cases j <;> simp [typeOf]

/-- mbx-cache's migration `UPDATE … SET result = result -> 'result' WHERE result ? 'result'
    AND jsonb_typeof(result -> 'result') = 'object'` only rewrites a row to an object. -/
theorem migration_guard_yields_object (kvs : List (String × J)) :
    hasKey (.obj kvs) "result" = true →
    ∀ v, getKey (.obj kvs) "result" = some v → typeOf v = "object" → ∃ inner, v = .obj inner := by
  intro _ v _ ht
  cases v <;> simp [typeOf] at ht
  exact ⟨_, rfl⟩

end Ferrosa.Sql.JsonbAccess
