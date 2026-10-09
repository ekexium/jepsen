(ns elle.cycle-search-test
  (:require [clojure.test :refer :all]
            [bifurcan-clj.graph :as bg]
            [elle.bfs :as bfs]
            [elle.core :as core]
            [elle.graph :as g]
            [elle.list-append :as la]
            [elle.rels :as rels]
            [elle.txn :as txn]
            [jepsen.history :as h]))

(defn history [events]
  (h/dense-history
    (mapv (fn [i event] (assoc event :index i :time (* 1000 i)))
          (range) events)))

(def si {:consistency-models [:snapshot-isolation]
         :anomalies [:G1c-realtime :G-single-realtime]})

(def write-skew
  (history [{:process 0 :type :invoke :f :txn :value [[:r :x nil] [:append :y 1]]}
            {:process 1 :type :invoke :f :txn :value [[:r :y nil] [:append :x 1]]}
            {:process 0 :type :ok :f :txn :value [[:r :x nil] [:append :y 1]]}
            {:process 1 :type :ok :f :txn :value [[:r :y nil] [:append :x 1]]}]))

(deftest unrequested-search-cannot-time-out-a-proved-si-history
  ;; Existence checks prove all requested cycles impossible in this SI write
  ;; skew. A slow search for an allowed G2 witness must not obscure that proof.
  (with-redefs [bfs/search (fn [_ _] (Thread/sleep 5000) nil)]
    (is (= true (:valid? (la/check (assoc si
                                        :search-unrequested-anomalies? false
                                        :cycle-search-timeout 1000)
                                  write-skew))))))

(deftest requested-search-still-reports-timeout
  ;; Strict serializability forbids this write skew, so its search is required.
  (with-redefs [bfs/search (fn [_ _] (Thread/sleep 5000) nil)]
    (let [result (la/check {:search-unrequested-anomalies? false
                           :cycle-search-timeout 1000}
                          write-skew)]
      ;; A fallback can already prove the requested violation, so false takes
      ;; precedence; the unfinished required search must still be reported.
      (is (= false (:valid? result)))
      (is (some #{:G2-item} (:anomaly-types result)))
      (is (some #{:cycle-search-timeout} (:anomaly-types result)))))
  (is (= :unknown (:valid? (txn/result-map
                            si {:cycle-search-timeout
                                [{:type :cycle-search-timeout
                                  :anomaly-spec-type :G-single-realtime
                                  :scc-size 3}]})))))

(deftest requested-and-noncycle-anomalies-still-fail
  (let [aborted (history [{:process 0 :type :invoke :f :txn :value [[:append :x 1]]}
                         {:process 0 :type :fail :f :txn :value [[:append :x 1]]}
                         {:process 1 :type :invoke :f :txn :value [[:r :x nil]]}
                         {:process 1 :type :ok :f :txn :value [[:r :x [1]]]}])
        future (history [{:process 0 :type :invoke :f :txn :value [[:r :x nil]]}
                        {:process 0 :type :ok :f :txn :value [[:r :x [1]]]}
                        {:process 1 :type :invoke :f :txn :value [[:append :x 1]]}
                        {:process 1 :type :ok :f :txn :value [[:append :x 1]]}])]
    (doseq [[opts input expected]
            [[{} write-skew :G2-item]
             [{:consistency-models [] :anomalies [:G2-item]} write-skew :G2-item]
             [{:consistency-models [] :anomalies [:G2]} write-skew :G2-item]
             [si aborted :G1a]
             [si future :G1c-realtime]]]
      (let [result (la/check (assoc opts :search-unrequested-anomalies? false) input)]
        (is (= false (:valid? result)))
        (is (some #{expected} (:anomaly-types result)))))))

(deftest default-unrequested-diagnostics-are-retained
  ;; Two SCCs: required G0-realtime, plus an allowed G-single-item. Extra
  ;; witnesses affect raw analysis and the boundary, so preserve them by default.
  (let [history (history (vec (mapcat (fn [i]
                                      [{:process i :type :invoke :f :txn :value []}
                                       {:process i :type :ok :f :txn :value []}])
                                    (range 4))))
        [a b c d] (vec (h/oks history))
        graph (-> (g/op-digraph)
                  (.link a b rels/ww) (.link b a rels/realtime)
                  (.link c d rels/ww) (.link d c rels/rw))
        explainer (reify core/DataExplainer
                    (explain-pair-data [_ a b]
                      {:type (first (.toClojure (bg/edge graph a b)))})
                    (render-explanation [_ explanation a-name b-name]
                      (str a-name " -> " b-name " " (:type explanation))))
        analyzer (fn [_] {:graph graph :explainer explainer})
        opts {:consistency-models [:strong-read-uncommitted]}
        baseline (txn/cycles opts analyzer history)]
    (doseq [flag [true nil]]
      (let [options (assoc opts :search-unrequested-anomalies? flag)
            analysis (txn/cycles options analyzer history)]
        (is (= (:anomalies baseline) (:anomalies analysis)))
        (is (= (txn/result-map opts (:anomalies baseline))
               (txn/result-map options (:anomalies analysis))))))
    (is (seq (get-in baseline [:anomalies :G-single-item])))))

(deftest anomaly-only-requests-include-implied-types
  (let [input (history [{:process 0 :type :invoke :f :txn :value []}
                        {:process 0 :type :ok :f :txn :value []}
                        {:process 1 :type :invoke :f :txn :value []}
                        {:process 1 :type :ok :f :txn :value []}])
        [a b] (vec (h/oks input))]
    (doseq [[forward reverse requested expected]
            [[rels/ww rels/ww :G1c :G0]
             [(rels/union rels/ww rels/wr) rels/ww :G0 :G0]
             [(rels/union rels/ww rels/wr) rels/ww :G1c :G0]
             [(rels/union rels/ww rels/wr) rels/wr :G1c :G1c]
             [(rels/union rels/ww rels/wr) rels/wr :G0 nil]]]
      (let [graph (-> (g/op-digraph) (.link a b forward) (.link b a reverse))
            explainer (reify core/DataExplainer
                        (explain-pair-data [_ a b]
                          ;; Match the combined analyzers' ww-before-wr choice.
                          (let [edge (bg/edge graph a b)]
                            {:type (if (.isEmpty (.intersection edge rels/ww))
                                     :wr :ww)}))
                        (render-explanation [_ explanation a-name b-name]
                          (str a-name " -> " b-name " " (:type explanation))))
            opts {:consistency-models []
                  :anomalies [requested]
                  :search-unrequested-anomalies? false}
            anomalies (txn/cycle-cases-in-graph input opts explainer graph)
            result (txn/result-map opts anomalies)]
        ;; Requesting G1c must still search G0, which implies G1c. An edge with
        ;; multiple relations must retain the explainer's actual cycle type.
        (is (= (nil? expected) (:valid? result)))
        (is (= (if expected #{expected} #{})
               (set (:anomaly-types result))))))))

(deftest explicit-anomalies-preserve-model-defaults
  (doseq [[opts expected-valid expected-anomaly]
          [[{:anomalies [:G0]} false :G2-item]
           [{:consistency-models [] :anomalies [:G0]} true nil]
           [{:consistency-models [] :anomalies []} true nil]]]
    ;; Omitting models still requests strict serializability; an empty model
    ;; collection explicitly requests only the additional anomaly types.
    (let [result (la/check (assoc opts :search-unrequested-anomalies? false)
                          write-skew)]
      (is (= expected-valid (:valid? result)))
      (when expected-anomaly
        (is (some #{expected-anomaly} (:anomaly-types result)))))))
