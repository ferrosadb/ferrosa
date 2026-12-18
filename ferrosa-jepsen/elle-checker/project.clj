;; Copyright (C) 2026, Ferrosa, Inc.
;;
;; Licensed under the Apache License, Version 2.0 (the "License");
;; you may not use this file except in compliance with the License.
;; You may obtain a copy of the License at
;;
;;     https://www.apache.org/licenses/LICENSE-2.0
;;
;; Unless required by applicable law or agreed to in writing, software
;; distributed under the License is distributed on an "AS IS" BASIS,
;; WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
;; See the License for the specific language governing permissions and
;; limitations under the License.

(defproject ferrosa-elle-check "0.1.0"
  :description "Standalone Elle strict-serializability checker for the Ferrosa
                Accord list-append history EDN (t_d7ffb5b7). Isolated from the
                main jepsen harness so it depends only on jepsen (which bundles
                Elle), avoiding that project's unrelated CQL-driver deps."
  :license {:name "Apache-2.0"}
  :dependencies [[org.clojure/clojure "1.12.0"]
                 [jepsen "0.3.6"]]
  ;; Run headless: Elle/jepsen pulls in AWT, which throws HeadlessException on a
  ;; display-less host (CI). The verdict is printed to stdout; no graphs needed.
  :jvm-opts ["-Djava.awt.headless=true"]
  :main ferrosa.elle-check)
