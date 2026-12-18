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

import FerrosaRust.Storage
import FerrosaRust.Link.Count
import FerrosaRust.RaftFrame
import FerrosaRust.Link.RaftFrameModel
import FerrosaRust.Link.RaftFrame
import FerrosaRust.ForwardEncoding
import FerrosaRust.Link.ForwardEncoding
import FerrosaRust.Link.RowOrderModel

/-! ## Rust, translated, and the theorems about it

The code here is Charon's MIR extraction of this repository's Rust, translated to Lean by Aeneas.
The point of keeping it in its own library is that a theorem stated over an extracted item is a
theorem about the Rust: change the Rust and the extraction changes with it, so the proof has to be
redone or it breaks.

That is the difference between this and `verification/lean4`, whose theorems are about a model transcribed
by hand. Nothing in the corpus makes that transcription track the code, so a change to the
implementation cannot turn a corpus claim red — which is exactly what a specification needs to be
able to do.
-/
