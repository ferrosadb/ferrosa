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

(ns ferrosa.runner
  (:require [jepsen.cli :as cli]
            [ferrosa.register :as register]
            [ferrosa.bank :as bank]
            [ferrosa.lwt :as lwt])
  (:gen-class))

(def tests
  {"register" register/register-test
   "bank"     bank/bank-test
   "lwt"      lwt/lwt-test})

(defn -main
  [& args]
  (cli/run!
   (merge (cli/single-test-cmd {:test-fn (fn [opts]
                                           (let [test-name (get opts :test "register")
                                                 test-fn (get tests test-name)]
                                             (if test-fn
                                               (test-fn opts)
                                               (throw (ex-info (str "Unknown test: " test-name)
                                                               {:test test-name
                                                                :available (keys tests)})))))})
          (cli/serve-cmd))))
