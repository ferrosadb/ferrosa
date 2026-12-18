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

import asc from "assemblyscript/asc";
// Exposed to the Rust host: compile AS source string -> Uint8Array (wasm) or throw.
globalThis.__ascCompile = async function (src) {
  let out = null;
  const r = await asc.main(["i.ts","--outFile","o.wasm","-O0","--runtime","stub","--enable","mutable-globals","--use","abort="], {
    readFile: (n) => n === "i.ts" ? src : null,
    writeFile: (n, c) => { if (n === "o.wasm") out = c; },
    listFiles: () => [],
  });
  if (r.error) throw new Error("asc: " + r.error.message + "\n" + (r.stderr ? r.stderr.toString() : ""));
  return out;
};
