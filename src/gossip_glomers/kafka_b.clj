;; send, e.g. store 666 in k1
;;   1. GET OFFSET. Store offset-per-log in lin-kv, read-inc-cas in a loop, breaking when cas succeeds.  k1 -> 1000
;;   2. STORE OFFSET-ITEM. Store item in seq-kv under key <log>-<offset>. k1-1000 -> 666
;;   3. RETURN OFFSET
;;
;; poll, e.g. give me items from k1 from offset 1000 and from k2 from offset 2000
;;   1. READ OFFSET FOR EACH LOG.
;;   2. GET SOME ITEMS. Query seq-kv for up to BATCH from each log. k1-1000 k1-1001 ... k1-1004, same for k2, but only up to offsets
;;   3. TAKEWHILE NOT NIL.  (Essential that our offsets are not sparse.)
;;   4. RESPOND
;;
;; There is a tradeoff with commit offsets: lin or seq?
;; We choose seq: later reads may return earlier offsets, but that's ok.
;; commit-offsets, e.g. commit offset 1000 for k1 and 2000 for k2
;;   1. WRITE(k1-commit-offset, 1000) to seq-kv, WRITE(k1-commit-offset, 2000) to seq-kv
;;
;; list-committed-offsets, e.g. give me the commit offset for k1 and k2
;;   1. READ(k1-commit-offset)



(ns gossip-glomers.kafka-b
  (:gen-class)
  (:refer-clojure :exclude [read send])
  (:require
   [gossip-glomers.util :as util]))

(def *me (atom nil))

(def BATCH_SIZE 5)
(def *msg-id-counter (atom 1))

(def commit-store "lin-kv")
(def offset-store "lin-kv")
(def item-store "lin-kv")

(def *reply-promises (atom {})) ;; msg-id -> promise

(defn promise-send! [message]
  (let [p (promise)]
    (swap! *reply-promises assoc (get-in message [:body :msg_id]) p)
    (util/send! message)
    p))

(defn with-id
  [proto-message]
  (let [msg-id (swap! *msg-id-counter inc)]
    (assoc-in proto-message [:body :msg_id] msg-id)))

(defn init [in]
  (util/log-set-id! (get-in in [:body :node_id]))
  (reset! *me (get-in in [:body :node_id]))
  (util/send! (with-id (util/reply in {:type "init_ok"}))))

(defn reply-handler [in]
  (let [reply-msg-id (get-in in [:body :in_reply_to])
        [before _] (swap-vals! *reply-promises dissoc reply-msg-id)
        p (get before reply-msg-id)]
    (when p
      (deliver p in))))

(defn poll [in]
;; poll, e.g. give me items from k1 from offset 1000 and from k2 from offset 2000
;;   1. READ OFFSET FOR EACH LOG.
;;   2. GET SOME ITEMS. Query seq-kv for up to BATCH from each log. k1-1000 k1-1001 ... k1-1004, same for k2, but only up to offsets
;;   3. TAKEWHILE NOT NIL.  (Essential that our offsets are not sparse.)
;;   4. RESPOND
  ;; on a new thread, because we block in wait of the reply
  (util/vthread
   (let [stuff (->> (get-in in [:body :offsets])
                    (mapv (fn [[k offset]]
                            (let [k (name k)]
                              [k offset (promise-send! (with-id {:src @*me
                                                                 :dest offset-store
                                                                 :body {:type "read"
                                                                        :key (str k "-offset")}}))])))
                    (mapv (fn [[k start-offset p]]
                            (let [last-offset (get-in @p [:body :value] -1)
                                  end-offset (min (+ start-offset BATCH_SIZE) (inc last-offset))]
                              [k (->> (range start-offset end-offset)
                                      (mapv (fn [offset]
                                              [offset (promise-send! (with-id {:src @*me
                                                                               :dest item-store
                                                                               :body {:type "read"
                                                                                      :key (str k "-" offset)}}))])))])))
                    (mapv (fn [[k offset-promises]]
                            [k (->> offset-promises
                                    (mapv (fn [[offset p]]
                                            [offset (get-in @p [:body :value])]))
                                    (take-while (fn [[_ item]] (some? item))))]))
                    (into {}))]

     (util/send! (with-id (util/reply in {:type "poll_ok" :msgs stuff}))))))

(defn commit-offsets [in]
;; commit-offsets, e.g. commit offset 1000 for k1 and 2000 for k2
;;   1. WRITE(k1-commit-offset, 1000) to seq-kv, WRITE(k1-commit-offset, 2000) to seq-kv
  ;; in
  #_{:offsets {:k1 1000 :k2 2000}}
  ;; reply
  #_{}
  (util/vthread
   (doseq [[k offset] (get-in in [:body :offsets])]
     (util/send! (with-id {:src @*me
                           :dest commit-store
                           :body {:type "write"
                                  :key (str (name k) "-commit-offset")
                                  :value offset}})))
   ;; TODO do we want to wait on replies?
   (util/send! (with-id (util/reply in {:type "commit_offsets_ok"})))))

(defn list-committed-offsets [in]

;;   1. READ(k1-commit-offset)
  ;; in
  #_{:keys ["k1" "k2"]}
  ;; reply
  #_{:offsets {:k1 1000 :k2 2000}}
  (util/vthread
   (let [stuff (->> (get-in in [:body :keys])
                    (mapv (fn [k]
                            [k (promise-send! (with-id {:src @*me
                                                        :dest commit-store
                                                        :body {:type "read"
                                                               :key (str k "-commit-offset")}}))]))
                    (mapv (fn [[k promise]] [k (get-in @promise [:body :value])]))
                    (remove (fn [[k offset]] (nil? offset)))
                    (into {}))]
     (util/send! (with-id (util/reply in {:type "list_committed_offsets_ok" :offsets stuff}))))))

(defn send [in]
;; send, e.g. store 666 in k1
;;   1. GET OFFSET. Store offset-per-log in lin-kv, read-inc-cas in a loop, breaking when cas succeeds.  k1 -> 1000
;;   2. STORE OFFSET-ITEM. Store item in seq-kv under key <log>-<offset>. k1-1000 -> 666
;;   3. RETURN OFFSET
  ;; in
  #_{:key "k1"
     :msg 123}
  ;; reply
  #_{:offset 1000}
  ;; on a new thread, because we block in wait of the reply
  (util/vthread
   (let [{k :key item :msg} (:body in)
         response @(promise-send! (with-id {:src @*me
                                            :dest offset-store
                                            :body {:type "read"
                                                   :key (str k "-offset")}}))
         previous-offset-value (get-in response [:body :value]
                                 ;; default
                                       -1)
         new-offset-value (inc previous-offset-value)
         response @(promise-send! (with-id {:src @*me
                                            :dest offset-store
                                            :body {:type "cas"
                                                   :key (str k "-offset")
                                                   :from previous-offset-value
                                                   :to new-offset-value
                                                   :create_if_not_exists true}}))]
     (if (get-in response [:body :code])
       ;; cas error, we're out of date, try again
       (send in)
       (do
         (util/send! (with-id {:src @*me
                               :dest item-store
                               :body {:type "write"
                                      :key (str k "-" new-offset-value)
                                      :value item}}))
         (util/send! (with-id (util/reply in {:type "send_ok" :offset new-offset-value}))))))))

(defn handler [in]
  (tap> [:RECV in])

  (case (get-in in [:body :type])
    "init" (init in)
    "read_ok" (reply-handler in)
    "cas_ok" (reply-handler in)
    "write_ok" (reply-handler in)
    "error" (reply-handler in)
    "send" (send in)
    "poll" (poll in)
    "commit_offsets" (commit-offsets in)
    "list_committed_offsets" (list-committed-offsets in)
    nil))

(defn -main [& _]
  (util/handle-messages-v2 handler))


;; ideas:
;;   tune BATCH_SIZE?  x
;;   switch seq -> lin  x
;;   we store log-offset -> item
;;    what if we changed to log -> items
;;    or log-chunk -> items; on a poll, read the next chunk
;;   cache values?
