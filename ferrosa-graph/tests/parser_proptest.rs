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

// test code: these Results never run on a request path, so the register-return limit (forge task t_6e068600) does not apply.
#![allow(clippy::result_large_err)]
use proptest::prelude::*;

proptest! {
    #[test]
    fn parser_never_panics(input in "\\PC{0,200}") {
        // Parser should return Ok or Err, never panic.
        let _ = ferrosa_graph::parser::parse(&input);
    }
}

proptest! {
    #[test]
    fn lexer_never_panics(input in "\\PC{0,200}") {
        let mut lexer = ferrosa_graph::parser::Lexer::new(&input);
        while let Ok(tok) = lexer.next_token() {
            if tok.kind == ferrosa_graph::parser::TokenKind::Eof {
                break;
            }
        }
    }
}
