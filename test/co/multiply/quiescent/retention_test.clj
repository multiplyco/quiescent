(ns co.multiply.quiescent.retention-test
  (:require
    [clojure.test :refer [deftest is]]
    [co.multiply.quiescent :as q :refer [q]]
    [co.multiply.quiescent.test-support :refer [allow-platform-park]])
  (:import
    [java.lang.ref Reference WeakReference]))


(allow-platform-park)


(defn- completed-reader
  [cached]
  (let [reader (q/then cached identity)]
    (is (= :ready (deref reader 5000 ::timeout)))
    (WeakReference. reader)))


(defn- retained-count
  [refs]
  ;; A reader can still be unwinding on its worker when deref returns.
  ;; Check for clearance without acquiring a strong reference to it.
  (loop [retries 20]
    (System/gc)
    (let [live (count (remove #(Reference/.refersTo % nil) refs))]
      (if (or (zero? live) (zero? retries))
        live
        (do (Thread/sleep 100)
          (recur (dec retries)))))))


(deftest cached-task-releases-completed-readers
  (let [cached (q :ready)
        refs   (vec (repeatedly 32 #(completed-reader cached)))]
    (is (zero? (retained-count refs)))
    ;; Collecting the cache itself would mask the leak.
    (Reference/reachabilityFence cached)))
