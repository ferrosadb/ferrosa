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

(defproject ferrosa-jepsen "0.8.8.8"
  :description "Jepsen tests for Ferrosa distributed database"
  :url "https://github.com/bkearns/ferrosa"
  :license {:name "Apache-2.0"}
  :dependencies [[org.clojure/clojure "1.12.0"]
                 [jepsen "0.3.6"]
                 [cc.qbits/alia "5.0.0-alpha7"]
                 [cc.qbits/hayt "5.0.1"]
                 [cheshire "5.13.0"]]
  :main ferrosa.runner
  :profiles {:uberjar {:aot :all}})
