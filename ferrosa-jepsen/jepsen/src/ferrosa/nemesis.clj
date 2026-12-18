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

(ns ferrosa.nemesis
  (:require [jepsen.nemesis :as nemesis]
            [jepsen.control :as c]
            [jepsen.util :as util]
            [clojure.tools.logging :refer [info]]))

(defn partition-halves-nemesis
  "Partition cluster into majority/minority using iptables."
  []
  (nemesis/partitioner (comp nemesis/complete-grudge nemesis/bisect)))

(defn kill-nemesis
  "Kill ferrosa on random nodes."
  []
  (reify nemesis/Nemesis
    (setup! [this test] this)
    (invoke! [this test op]
      (case (:f op)
        :start (let [nodes (util/random-nonempty-subset (:nodes test))]
                 (doseq [node nodes]
                   (c/on node
                     (c/exec :pkill :-9 :-f "ferrosa" :|| :true)))
                 (assoc op :value (str "killed " nodes)))
        :stop  (let [seeds (clojure.string/join "," (:nodes test))]
                 (doseq [node (:nodes test)]
                   (c/on node
                     (try
                       (c/exec :pgrep :-f "ferrosa")
                       (catch Exception _
                         (c/exec :nohup :ferrosa
                                 :--seeds seeds
                                 :--listen node
                                 :> "/var/log/ferrosa.log" :2>&1 :&)))))
                 (assoc op :value "restarted"))))
    (teardown! [this test])))

(defn clock-nemesis
  "Small clock skew via faketime."
  []
  (reify nemesis/Nemesis
    (setup! [this test] this)
    (invoke! [this test op]
      (case (:f op)
        :start (do (doseq [node (:nodes test)]
                     (let [skew (/ (- (rand-int 1000) 500) 1000.0)]
                       (c/on node
                         (c/exec :echo (str "FAKETIME=\"" (if (pos? skew) "+") skew "\"")
                                 :> "/etc/faketime.conf"))))
                   (assoc op :value "skewed"))
        :stop  (do (doseq [node (:nodes test)]
                     (c/on node
                       (c/exec :rm :-f "/etc/faketime.conf")))
                   (assoc op :value "unskewed"))))
    (teardown! [this test])))
