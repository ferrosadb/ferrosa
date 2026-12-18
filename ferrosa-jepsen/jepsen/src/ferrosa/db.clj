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

(ns ferrosa.db
  (:require [jepsen.db :as db]
            [jepsen.control :as c]
            [jepsen.control.util :as cu]
            [clojure.tools.logging :refer [info warn]]))

(def ferrosa-binary "/usr/local/bin/ferrosa")
(def ferrosa-log "/var/log/ferrosa.log")
(def ferrosa-data "/var/lib/ferrosa")

(defn db
  "Ferrosa database for Jepsen. Nodes are managed via SSH."
  []
  (reify db/DB
    (setup! [_ test node]
      (info node "Setting up ferrosa")
      (c/exec :mkdir :-p ferrosa-data)
      ;; Start ferrosa with seeds from test
      (let [seeds (clojure.string/join "," (:nodes test))]
        (cu/start-daemon!
         {:logfile ferrosa-log
          :pidfile "/var/run/ferrosa.pid"
          :chdir ferrosa-data}
         ferrosa-binary
         :--seeds seeds
         :--listen node
         :--data-dir ferrosa-data)))

    (teardown! [_ test node]
      (info node "Tearing down ferrosa")
      (cu/stop-daemon! ferrosa-binary "/var/run/ferrosa.pid")
      (c/exec :rm :-rf ferrosa-data ferrosa-log))

    db/LogFiles
    (log-files [_ test node]
      [ferrosa-log])))
