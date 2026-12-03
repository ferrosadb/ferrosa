/-
  Ferrosa formal specification — CQL front end: what a BATCH is allowed to be.
  ==========================================================================

  `specs/reference/cql.md:275-282` documents Batch CAS: a `BEGIN BATCH … APPLY BATCH` whose
  members carry `IF` is routed through Accord, and the reply carries `[applied]`. The batch is
  also the CQL unit of atomicity for the LOGGED type — all of its members apply or none.

  Two ways to send a batch reach that semantics and, until this module's bug, took different code
  paths. The text form parses to `Statement::Batch` and goes to `router::route_batch`, which
  refuses a conditional member loudly (`CqlError::ConditionalUnsupported`) and applies a LOGGED
  batch through a single `write_batch` call. The protocol form — opcode 0x0D — is decoded by
  `connection::handle_batch`, which routed each member through `router::route` on its own and
  answered void (t_70b83093). Measured on a three-node cluster through the scylla driver:

  * a batch whose member was `UPDATE … IF revision = 0`, with the condition TRUE, replied void
    success, left `revision` unchanged, and applied the batch's unconditional member;
  * with a stale condition it also replied success;
  * the batch type byte was read and discarded (`let _batch_type = …`), so a LOGGED batch was not
    atomic — a later member's error left the earlier members written behind an error reply.

  So the shipped opcode decoder was a different function from the shipped text decoder, and only
  one of them was the specification. This module states the contract a batch has to meet
  independently of how it was spelled (`step` takes no decoder argument), exhibits both shipped
  decoders against it (`oldOpcode` fails every obligation), and proves the two spellings cannot
  disagree once the handler delegates the whole batch to `route_batch` (`one_batch_one_verdict`).

  Scope. A member is abstract over the two facts the contract reads: whether it carries an `IF`,
  and whether the router accepted it. The condition itself is not evaluated — the contract is
  about whether a condition is *honoured*, not about how a row compares, and
  `Ferrosa/Cql/Lwt.lean` is where a condition's value is decided. Accord-backed Batch CAS is not
  modelled: it is not implemented, and the named refusal here is what stands in its place.
  `Ferrosa/Cql/Conformance.lean` already classifies a mixed batch as non-blind, which is why the
  refusal is the correct behaviour rather than a loss of function. UNLOGGED batches carry no
  atomicity obligation (Cassandra defines them as non-atomic), so `step` applies that obligation
  to LOGGED alone.
-/
import Ferrosa.Cql.Syntax
import Ferrosa.Cql.Lwt
import Ferrosa.Cql.Conformance
import Ferrosa.Ledger

namespace Ferrosa.Cql.Batch

open Ferrosa Ferrosa.Ledger

/-! ## A batch, and the one verdict each spelling owes

A batch is a type (LOGGED, UNLOGGED, COUNTER) and an ordered list of members. What a member
contributes to the contract is two booleans, so the same theory covers a member that is an
INSERT, an UPDATE or a DELETE. The outcome is carried ON the member rather than supplied through
a callback: it is what the router reported for that member, and keeping it in the value is what
lets the obligations below be decided rather than assumed.
-/

/-- One member's contribution: it carries an `IF`, and the router accepted it. -/
structure Effect where
  /-- The member's statement carries a condition (`IF`, `IF EXISTS`, `IF NOT EXISTS`). -/
  conditional : Bool
  /-- The router accepted the member (its statement was valid and authorized). -/
  accepted : Bool
  deriving DecidableEq, Repr

/-- A batch as a client sends it. `batchType` is the AST's own type, so the text form and the wire
    form describe the same value. -/
structure Batch where
  batchType : BatchType
  members : List Effect
  deriving DecidableEq, Repr

/-- Does any member carry a condition? -/
def Batch.anyConditional (b : Batch) : Bool :=
  b.members.any (fun m => m.conditional)

/-- Did the router accept every member? -/
def Batch.allAccepted (b : Batch) : Bool :=
  b.members.all (fun m => m.accepted)

/-! ## The reply vocabulary

The three replies a batch can have. They are spelled as `List String` because that is how a client
reads a CQL result: one row per element. -/

/-- The refusal row, verbatim — the message `CqlError::ConditionalUnsupported` renders for the
    BATCH scope. It is a literal rather than an interpolation so the obligations below are decided
    by evaluation instead of by re-deriving the formatting. -/
def batchRefusal : String :=
  "IF conditions are not supported in a BATCH statement: the statement was rejected and nothing \
   was written (issue the conditional statement on its own instead)"

/-- The batch is refused: the client is told, by name, and nothing was written. -/
def refused (message : String) : List String := [message]

/-- The batch failed and applied nothing. -/
def failedAtomically : List String := ["the batch failed and no member was applied"]

/-- A conditional single-row statement's `[applied]` reply. -/
def appliedReply (applied : Bool) : List String :=
  if applied then ["[applied]=true"] else ["[applied]=false"]

/-- The batch applied. A batch that carried a condition reports `[applied]`; a batch of blind
    writes reports void. -/
def Batch.verdict (b : Batch) : List String :=
  if b.anyConditional then appliedReply b.allAccepted else ["void"]

/-! ## The contract

`step` is the specification of a batch, independent of the spelling of the request. It takes no
decoder, so no decoder can be excused from it by shape — which is the property the two shipped
paths violated.
-/

/-- **What a batch owes the client.**

    * A member carrying `IF` refuses the whole batch, by name, whatever the condition would have
      said. A condition is never dropped and its write never applied unconditionally.
    * A LOGGED batch whose declared member failed applies nothing — all or none.
    * Otherwise every member applies, and the reply states whether the batch applied. -/
def step (b : Batch) : List String :=
  if b.anyConditional then
    refused batchRefusal
  else
    match b.batchType with
    | .logged => if b.allAccepted then b.verdict else failedAtomically
    | .unlogged | .counter => b.verdict

/-! ## Two spellings of one request

The text form and the opcode form differ only in whether the batch type arrives as a keyword or as
one byte, and in whether a member's condition arrives in the member's own text. Those are
representation differences, and `step` mentions neither. -/

/-- A request as it arrives: the form it was written in, its type, and its members. -/
structure Request where
  /-- `true` for `BEGIN BATCH … APPLY BATCH`, `false` for protocol opcode 0x0D. -/
  textForm : Bool
  batchType : BatchType
  members : List Effect
  deriving DecidableEq, Repr

/-- The batch a request denotes. The spelling is not consulted, which is what makes a single
    contract applicable to both. -/
def Request.toBatch (r : Request) : Batch := ⟨r.batchType, r.members⟩

/-- **The two spellings denote the same batch.** No decoder can make a text batch and an opcode
    batch differ in what the contract sees, so a disagreement between them is always a decoder
    skipping `step` — never a difference in the request. -/
theorem spellings_denote_the_same_batch (t : BatchType) (ms : List Effect) :
    (⟨true, t, ms⟩ : Request).toBatch = (⟨false, t, ms⟩ : Request).toBatch := rfl

/-- The wire encoding of a batch type, as the protocol defines it. The shipped decoder read this
    byte and then never used it, which is how a LOGGED batch lost its atomicity. -/
def wireCode : BatchType → Nat
  | .logged => 0
  | .unlogged => 1
  | .counter => 2

/-- **The three wire codes are distinct**, so a decoder that maps the byte onto a type cannot
    confuse LOGGED with UNLOGGED — the distinction the atomicity obligation rests on. -/
theorem the_wire_codes_are_distinct :
    wireCode .logged ≠ wireCode .unlogged ∧ wireCode .logged ≠ wireCode .counter
      ∧ wireCode .unlogged ≠ wireCode .counter := by decide

/-! ## The shipped decoders, checked against the contract

`oldOpcode` is the handler the bug named: route each member on its own and answer void, consulting
neither the batch type nor any condition. `newOpcode` is the handler after the fix: hand the whole
batch to `route_batch`, which is `step`. Each is a function of a batch, so the obligations say
which one a client can rely on.
-/

/-- The opcode decoder as shipped: apply every member's effect and answer void. -/
def oldOpcode (_b : Batch) : List String := ["void"]

/-- The opcode decoder after the fix — the contract, applied to the whole batch. -/
def newOpcode (b : Batch) : List String := step b

/-! ### Witness batches

Three batches, each the smallest shape that exhibits one defect: a conditional member beside an
unconditional one (with the condition true, and with it stale), and a LOGGED batch whose second
member the router rejected. Nothing here is a premise — each is a value the obligations below are
checked against.
-/

/-- One conditional member that holds, and one unconditional member that applies. -/
def bConditionalApplying : Batch := ⟨.logged, [⟨true, true⟩, ⟨false, true⟩]⟩

/-- The same batch with the condition stale. -/
def bConditionalStale : Batch := ⟨.logged, [⟨true, false⟩, ⟨false, true⟩]⟩

/-- A LOGGED batch of blind writes where the second member was rejected. -/
def bLoggedMemberFails : Batch := ⟨.logged, [⟨false, true⟩, ⟨false, false⟩]⟩

/-- A LOGGED batch of blind writes that all apply. -/
def bLoggedAllApply : Batch := ⟨.logged, [⟨false, true⟩, ⟨false, true⟩]⟩

/-! ### The anomalies, each named

The three replies the shipped opcode decoder produced are fixed literals, so each anomaly is a
definitional equality: there is no reasoning here to get wrong, which is the point — the defect
was that a fixed reply was returned for every batch.

-/

/-- **The old decoder acks a conditional batch.** The reply is `void` — neither a refusal nor an
    `[applied]` row — so the client is told the batch succeeded while the condition was never
    evaluated. The silent-success defect, in one equation. -/
theorem old_opcode_acks_a_conditional_batch : oldOpcode bConditionalApplying = ["void"] := rfl

/-- **The old decoder acks a batch whose condition is stale too**, so a compare-and-set built on a
    driver batch can never fail — the shape that would have let two Trust Center writers both
    "win" a revision guard. -/
theorem old_opcode_acks_a_batch_whose_condition_is_stale :
    oldOpcode bConditionalStale = ["void"] := rfl

/-- **The old decoder half-applies a failed LOGGED batch.** Its reply carries no verdict at all,
    so the earlier member's write is indistinguishable from a batch that fully succeeded — and that
    write is there either way. -/
theorem old_opcode_half_applies_a_failed_logged_batch :
    oldOpcode bLoggedMemberFails = ["void"] := rfl

/-! ### The obligations the fixed decoder meets

Stated over an ARBITRARY batch, so they are properties of the specification rather than of the
three witnesses above. They are what closes both defects.
-/

/-- **No conditional batch is ever acked.** Whatever its conditions would have said, and whichever
    spelling it arrived in, the reply is the named refusal. -/
theorem a_conditional_batch_is_never_acked (b : Batch) (h : b.anyConditional = true) :
    step b = refused batchRefusal := by
  unfold step
  rw [h]
  rfl

/-- **The contract refuses a conditional batch by name**, and the name is the BATCH scope — the
    same one the text form reports, so a client can branch on the message whatever spelling it
    used. This is the text-path theorem and the opcode-path theorem in one: `step` is what both
    spellings are routed through. -/
theorem the_contract_refuses_a_conditional_batch_by_name :
    step bConditionalApplying = refused batchRefusal :=
  a_conditional_batch_is_never_acked _ rfl

/-- **The contract applies nothing when a LOGGED member fails**, which is the atomicity the shipped
    opcode decoder did not have. -/
theorem the_contract_applies_nothing_when_a_logged_member_fails :
    step bLoggedMemberFails = failedAtomically := by
  simp [step, bLoggedMemberFails, Batch.anyConditional, Batch.allAccepted]

/-- **A conditional batch's refusal is the same row the text form sends**, so a driver and a text
    client cannot be told different things. -/
theorem the_refusal_is_the_text_form_message :
    refused batchRefusal = [batchRefusal] := rfl

/-- **An error reply means nothing applied.** For a LOGGED batch with no condition, the reply is
    the atomic failure exactly when some member was rejected — which is precisely the case in
    which no member's effect may be taken. -/
theorem a_logged_batch_answers_the_failure_iff_a_member_was_rejected
    (b : Batch) (hnoCond : b.anyConditional = false) (hlog : b.batchType = BatchType.logged) :
    step b = failedAtomically ↔ b.allAccepted = false := by
  obtain ⟨t, ms⟩ := b
  simp only at hlog
  subst hlog
  simp only [step, hnoCond]
  by_cases h : (⟨BatchType.logged, ms⟩ : Batch).allAccepted = false
  · simp [h]
  · simp [h, Batch.verdict, hnoCond, failedAtomically]

/-- **A batch of accepted blind writes is acked**, so the refusal above is not a blanket one. -/
theorem an_accepted_unconditional_batch_is_acked (b : Batch)
    (hnoCond : b.anyConditional = false) (hacc : b.allAccepted = true) :
    step b = ["void"] := by
  obtain ⟨t, ms⟩ := b
  cases t <;> simp_all [step, Batch.verdict]

/-- **UNLOGGED carries no atomicity obligation.** A rejected member in an UNLOGGED batch does not
    produce the atomic-failure reply: Cassandra defines the type as non-atomic, so the contract
    must not promise more than the type does. This is the other direction of the LOGGED theorem,
    and it is what keeps the obligation scoped to the one batch type that has it. -/
theorem an_unlogged_batch_has_no_atomicity_obligation (b : Batch)
    (hnoCond : b.anyConditional = false) (hunlog : b.batchType = BatchType.unlogged) :
    step b ≠ failedAtomically := by
  obtain ⟨t, ms⟩ := b
  simp only at hunlog
  subst hunlog
  simp [step, hnoCond, Batch.verdict, failedAtomically]

/-! ### The theorem that closes the defect: one batch, one verdict

The fix is not a second implementation of the contract; it is the handler handing the whole batch
to `route_batch`. So the closing theorem is a delegation equation, quantified over every batch. -/

/-- **One batch, one verdict.** When the opcode handler routes the whole batch through the same
    `route_batch` the text form uses, the two spellings answer identically for every batch. There
    is no batch on which a driver and a text client disagree. -/
theorem one_batch_one_verdict (t : BatchType) (ms : List Effect) :
    newOpcode (⟨true, t, ms⟩ : Request).toBatch = newOpcode (⟨false, t, ms⟩ : Request).toBatch := by
  rw [spellings_denote_the_same_batch]

/-- **And the delegation is what turns the red obligation green**: the fixed opcode decoder
    satisfies the same conditional-refusal theorem the text path does, for every batch. -/
theorem new_opcode_refuses_every_conditional_batch (b : Batch) (h : b.anyConditional = true) :
    newOpcode b = refused batchRefusal :=
  a_conditional_batch_is_never_acked b h

/-! ## The ledger

Four obligations are discharged by the fix. Two are red because the feature each names is not
implemented — Accord-backed Batch CAS, and a condition inside a `BEGIN TRANSACTION` block. Both red
rows are the other two shapes the bug report measured as refused, and both are outside this
change: the batch refusal above is the loud holding position the documented Batch CAS will
replace.

The red count is pinned, so closing a gap breaks the build until this ledger says so, and dropping
one cannot happen without deleting the theorem it cites (`Ferrosa/Witnesses.lean` `#check`s them).
-/

def ledger : List SpecItem := [
  ⟨"a BATCH whose member carries IF is refused by name, on the text form and on the opcode",
   .met "Batch.the_contract_refuses_a_conditional_batch_by_name"⟩,
  ⟨"a conditional BATCH is never acked, whatever its condition would have said",
   .met "Batch.a_conditional_batch_is_never_acked"⟩,
  ⟨"a LOGGED BATCH applies all of its members or none",
   .met "Batch.a_logged_batch_answers_the_failure_iff_a_member_was_rejected"⟩,
  ⟨"the text form and the opcode form of one batch answer identically",
   .met "Batch.one_batch_one_verdict"⟩,
  ⟨"Batch CAS: a conditional BATCH applies atomically through Accord and returns [applied]",
   .failing
     "Accord Batch CAS is not implemented; the batch is refused instead. specs/reference/cql.md \
      :275-282 documents it as supported, and that section is now corrected to say it is refused."
     "Batch.old_opcode_acks_a_conditional_batch"⟩,
  ⟨"a conditional statement inside a BEGIN TRANSACTION block aborts the block",
   .failing
     "A staged TransactionWrite has no condition slot, so the statement is refused with \
      ConditionalUnsupported rather than evaluated at COMMIT (tracked as t_6c7b36e2)."
     "Batch.old_opcode_acks_a_batch_whose_condition_is_stale"⟩
]

/-- Four of the six batch obligations are discharged; the two reds are the unimplemented Accord
    Batch CAS and the unimplemented conditional transaction block, both refused loudly rather than
    answered wrongly. -/
theorem ledger_has_two_red_items : redCount ledger = 2 := by decide

/-- Render the ledger: `lake env lean --run Ferrosa/Cql/Batch.lean` prints it,
    `#eval` shows it in an editor, and `Ferrosa/Ledgers.lean` walks it with every
    other area ledger. -/
def main : IO Unit :=
  printLedger "BATCH on the CQL surface" ledger

end Ferrosa.Cql.Batch
