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

(ns ferrosa.elle-check
  "Standalone Elle strict-serializability check over a `list-append` history
   EDN produced by the Rust `elle_list_append` generator (t_d7ffb5b7).

   The generator writes Elle-native ops:
     {:process P :type :invoke|:ok|:info|:fail :f :txn
      :value [[:append k v]] | [[:r k [v ...]]]}
   We index/pair them into a jepsen history and run
   `elle.list-append/check` under the :strict-serializable model — the
   consistency Accord claims to provide.

   Usage: lein run -m ferrosa.elle-check <history.edn> [out-dir]"
  (:require [clojure.edn :as edn]
            [jepsen.history :as history]
            [elle.list-append :as la])
  (:gen-class))

(defn -main
  [& args]
  (let [path    (or (first args) "elle-history.edn")
        ;; A directory triggers Elle's graphviz/gnuplot rendering of anomaly
        ;; graphs. Those external tools are optional; only pass a directory when
        ;; the caller explicitly asks (2nd arg), so the verdict is always
        ;; reported even without `dot`/`gnuplot` installed.
        out-dir (second args)
        raw     (edn/read-string (slurp path))
        h       (history/history raw)
        opts    (cond-> {:consistency-models [:strict-serializable]}
                  out-dir (assoc :directory out-dir))
        res     (la/check opts h)
        valid   (:valid? res)]
    (println "=== Elle list-append / strict-serializable ===")
    (println "history:" path)
    (println "ops:" (count raw))
    (println "valid?" valid)
    (println "anomaly-types:" (:anomaly-types res))
    (when (seq (:anomaly-types res))
      (println "anomaly counts:"
               (into (sorted-map)
                     (map (fn [[k v]] [k (if (coll? v) (count v) v)])
                          (:anomalies res)))))
    (println "output dir:" out-dir)
    ;; Dump the raw anomalies next to the history so a post-pass can cross-
    ;; reference the cycle transactions against :info (indeterminate) ops — is a
    ;; residual anomaly a real :ok/:ok violation, or :info-tainted noise?
    (let [dump (str path ".anomalies.edn")]
      (spit dump (pr-str (:anomalies res)))
      (println "anomalies dumped:" dump))
    (flush)
    (shutdown-agents)
    ;; Exit 0 ONLY on a definitive :valid? true. false = real violation;
    ;; :unknown = indeterminate (e.g. too many :info ops) — both non-zero so
    ;; CI can't mistake an unproven run for a pass (fail-loud).
    (System/exit (if (true? valid) 0 1))))
