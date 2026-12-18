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

// Accessibility repairs that can only happen in the browser, because the markup is created there.
//
// - Verso hangs a tippy tooltip on every code token, and tippy marks an interactive tooltip's
//   reference element `aria-expanded`. On a `<span>` with no role that attribute is not allowed
//   (WCAG 4.1.2), and there are hundreds per page. Verso creates its tooltips in `window.onload`,
//   which runs after this deferred script, so setting tippy's default here reaches every one.
// - Verso's search box is a `role="searchbox"` that carries `aria-expanded` and controls a listbox:
//   that is a combobox, and saying so is what makes the attributes valid.
//
// Each repair warns in the console when what it repairs is not there, so a Verso upgrade that
// changes the markup shows up as a warning instead of a silently unrepaired page.

(function () {
  "use strict";

  if (typeof window.tippy === "function" && typeof window.tippy.setDefaultProps === "function") {
    window.tippy.setDefaultProps({ aria: { content: "auto", expanded: false } });
  } else {
    console.warn("ferrosa a11y: tippy is not loaded; code tooltips keep aria-expanded");
  }

  window.addEventListener("load", () => {
    const box = document.querySelector('[role="searchbox"][aria-controls]');
    if (box === null) {
      console.warn("ferrosa a11y: no search box found to mark as a combobox");
      return;
    }
    box.setAttribute("role", "combobox");
  });
})();
