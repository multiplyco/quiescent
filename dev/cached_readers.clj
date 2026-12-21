;; Run in a fresh JVM after compiling the Java sources with bb compile:java.
;; Compare the published dependency with a compiled sibling checkout of Conc.
;;   clojure -J-Xms512m -J-Xmx512m -M dev/cached_readers.clj
;;   clojure -J-Xms512m -J-Xmx512m -Sdeps '{:deps {co.multiply/conc {:local/root "../conc"}}}' -M dev/cached_readers.clj
(ns cached-readers
  (:require
    [co.multiply.quiescent :as q :refer [q]])
  (:import
    [java.lang.ref Reference WeakReference]
    [java.util ArrayList]))


(defn- make-cache
  []
  (mapv (fn [_] (q :ready)) (range 20)))


(defn- used-after-gc
  []
  (dotimes [_ 3]
    (System/gc)
    (Thread/sleep 120))
  (let [runtime (Runtime/getRuntime)]
    (- (.totalMemory runtime) (.freeMemory runtime))))


(defn- retained-readers
  [cache n]
  (let [refs (ArrayList. (int n))]
    (dotimes [i n]
      (let [reader (q/then (nth cache (mod i (count cache))) identity)]
        (assert (= :ready (q/deref-cpu reader)))
        (.add refs (WeakReference. reader))))
    (used-after-gc)
    (count (remove #(.refersTo ^WeakReference % nil) refs))))


(defn- measure
  [n]
  (let [cache    (make-cache)
        before   (used-after-gc)
        retained (retained-readers cache n)
        ;; The weak references are out of scope for the heap measurement.
        after    (used-after-gc)]
    (Reference/reachabilityFence cache)
    {:sources        (count cache)
     :reads          n
     :retained       retained
     :heap-delta-MiB (/ (- after before) 1048576.0)}))


(println "Conc loaded from" (str (-> co.multiply.conc.Deque .getProtectionDomain .getCodeSource .getLocation)))
(retained-readers (make-cache) 20000)
(println (measure 200000))
