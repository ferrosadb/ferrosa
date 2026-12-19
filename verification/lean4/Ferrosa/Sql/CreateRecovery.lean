import Std

/- One fixed table UUID and Accord ID. Applied means durable acknowledgement
   of the exact frozen assignment. A crash loses volatile state only. -/
namespace Ferrosa.Sql.CreateRecovery

inductive Phase where
  | reserved | bound | canceled | sealed | visible
  deriving DecidableEq

structure State (n : Nat) where
  phase : Phase
  applied : Fin n → Prop

variable {n : Nat}

def mark (s : State n) (i : Fin n) : State n :=
  { s with applied := fun j => j = i ∨ s.applied j }

inductive Step : State n → State n → Prop where
  | bind (s) : s.phase = .reserved → Step s {s with phase := .bound}
  | cancel (s) : s.phase = .reserved ∨ s.phase = .bound → Step s {s with phase := .canceled}
  | seal (s) : s.phase = .bound → Step s {s with phase := .sealed}
  | deliver (s) (i : Fin n) : s.phase = .sealed → Step s (mark s i)
  | publish (s) : s.phase = .sealed → (∀ i, s.applied i) → Step s {s with phase := .visible}
  | restart (s) : Step s s

def Safe (s : State n) :=
  (s.phase = .visible → ∀ i, s.applied i) ∧
  (∀ i, s.applied i → s.phase = .sealed ∨ s.phase = .visible)

/-- One recovery step keeps every applied assignment tied to a sealed decision and every visible table fully applied. -/
theorem preserve {s t : State n} (h : Safe s) (e : Step s t) : Safe t := by
  cases e <;> simp_all [Safe, mark] <;> grind

inductive Trace : State n → State n → Prop where
  | refl (s) : Trace s s
  | next {s t u} : Trace s t → Step t u → Trace s u

/-- Across any finite sequence of recovery steps, a safe starting state never exposes a partial table. -/
theorem noPartial {s t : State n} (h : Safe s) (tr : Trace s t) : Safe t := by
  induction tr with
  | refl => exact h
  | next _ e ih => exact preserve ih e

/-- After sealing, no replay or coordinator restart can return the transaction to a cancelable state. -/
theorem decisionFenced {s t : State n} (tr : Trace s t)
    (h : s.phase = .sealed ∨ s.phase = .visible) :
    t.phase = .sealed ∨ t.phase = .visible := by
  induction tr with
  | refl => exact h
  | next _ e ih => cases e <;> simp_all [mark] <;> grind

/-- Acknowledging the same participant twice records the assignment once. -/
theorem replay (s : State n) (i : Fin n) : mark (mark s i) i = mark s i := by
  simp [mark]

/-- Once all participants have acknowledged their assignments, a sealed table can become visible. -/
theorem canPublish (s : State n) (h : s.phase = .sealed) (a : ∀ i, s.applied i) :
    ∃ t, Step s t ∧ t.phase = .visible :=
  ⟨_, Step.publish s h a, rfl⟩

end Ferrosa.Sql.CreateRecovery
