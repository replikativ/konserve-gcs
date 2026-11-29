(ns konserve-gcs.gc-test
  "Paged key listing and native batch deletion for konserve's GC sweep
   (konserve#196), against the fake-gcs-server emulator.

   Run with: ./bin/run-unittests"
  (:require [clojure.test :refer [deftest testing is]]
            [clojure.core.async :as a]
            [konserve.core :as k]
            [konserve.gc :as gc]
            [konserve.store :as store]
            [konserve.impl.storage-layout :as sl]
            [konserve-gcs.core :as gcs])
  (:import [java.util Date UUID]
           [com.google.cloud.storage StorageException]))

(def emulator-spec
  {:location "US-EAST1"
   :bucket "konserve-test"
   :project-id "test-project"
   :host "http://localhost:4443"})

(defn- ensure-bucket [spec]
  (let [client (gcs/cloud-storage-client spec)]
    (when-not (gcs/get-bucket client (:bucket spec))
      (gcs/create-bucket client (:location spec) (:bucket spec)))))

(defn- with-store
  "Call (f spec store) on a fresh store, deleted afterwards."
  [f]
  (let [spec (assoc emulator-spec :backend :gcs
                    :store-path (str "gc-" (UUID/randomUUID))
                    :id (UUID/randomUUID))]
    (ensure-bucket spec)
    (let [st (store/create-store spec {:sync? true})]
      (try
        (f spec st)
        (finally
          (store/release-store spec st {:sync? true})
          (store/delete-store spec {:sync? true}))))))

(defn- run
  "The value of a backing or store call in either mode, throwing what it threw."
  [sync? result]
  (let [r (if sync? result (a/<!! result))]
    (if (instance? Throwable r) (throw r) r)))

(defn- raw-write!
  "Write an object directly under the store's folder, bypassing konserve."
  [spec name]
  (gcs/write-blob (gcs/cloud-storage-client spec)
                  (gcs/blob-id (:bucket spec) (str (:store-path spec) "/" name))
                  (.getBytes "x" "UTF-8")))

(defn- all-pages
  "Every page of a full scan, in order."
  [backing env sync?]
  (loop [cursor nil pages []]
    (let [page (run sync? (sl/-key-page-blobs backing cursor (assoc env :sync? sync?)))
          pages (conj pages page)]
      (cond
        (nil? (:cursor page)) pages
        (> (count pages) 1000) (throw (ex-info "the scan does not end" {:pages (count pages)}))
        :else (recur (:cursor page) pages)))))

(deftest key-pages-enumerate-what-keys-lists
  (doseq [sync? [true false]]
    (testing (str "sync? " sync?)
      (with-store
        (fn [spec st]
          (let [backing (:backing st)]
            (doseq [i (range 7)] (k/assoc st (keyword (str "k" i)) i {:sync? true}))
            ;; -keys lists write artifacts too, and leaves out what is not a store
            ;; key or sits in a subfolder; pages must agree with it.
            (raw-write! spec "orphan.ksv.backup")
            (raw-write! spec "foreign.txt")
            (raw-write! spec "nested/deep.ksv")
            (let [listed (run sync? (sl/-keys backing {:sync? sync?}))
                  pages (all-pages backing {:limit 3} sync?)
                  paged (mapcat :keys pages)]
              (is (= 8 (count listed)) "seven values and the backup artifact")
              (is (contains? (set listed) "orphan.ksv.backup"))
              (is (= (set listed) (set paged)) "the same keys as -keys")
              (is (= (count paged) (count (set paged))) "no key on two pages")
              (is (every? #(<= (count (:keys %)) 3) pages) "no page above the limit")
              (is (<= 3 (count pages)) "the limit actually split the scan")
              (is (every? string? (keep :cursor pages)) "cursors are GCS page tokens")
              (testing "without a limit, a page holds up to 1000 keys"
                (let [[page & more] (all-pages backing {} sync?)]
                  (is (nil? more))
                  (is (= (set listed) (set (:keys page))))))
              (testing "a limit that is not a positive integer is refused"
                (is (thrown? Exception (run sync? (sl/-key-page-blobs backing nil {:sync? sync? :limit 0}))))))))))))

(deftest key-pages-of-an-empty-store
  (doseq [sync? [true false]]
    (with-store
      (fn [_spec st]
        (doseq [limit [1 1000]]
          (let [pages (all-pages (:backing st) {:limit limit} sync?)]
            (is (empty? (mapcat :keys pages)) "the store marker is not a key")
            (is (nil? (:cursor (peek pages))) "and the scan ends")))))))

(deftest batch-delete-deletes-and-counts-missing-keys-as-deleted
  (doseq [sync? [true false]]
    (testing (str "sync? " sync?)
      (with-store
        (fn [spec st]
          (let [backing (:backing st)
                present (mapv #(str "b" % ".ksv") (range 130))
                missing (mapv #(str "gone" % ".ksv") (range 5))
                requests (atom [])
                submit gcs/submit-delete-batch]
            (doseq [n present] (raw-write! spec n))
            (raw-write! spec "kept.ksv")
            (is (= (set (conj present "kept.ksv")) (set (run sync? (sl/-keys backing {:sync? sync?})))))
            (with-redefs [gcs/submit-delete-batch (fn [c b p ks] (swap! requests conj (count ks)) (submit c b p ks))]
              (let [result (run sync? (sl/-batch-delete-blobs backing (into present missing) {:sync? sync?}))]
                (is (= {:deleted (set (into present missing)) :failed {}} result))))
            (is (= [100 35] @requests) "batch requests of at most 100 calls")
            (is (= ["kept.ksv"] (vec (run sync? (sl/-keys backing {:sync? sync?}))))
                "exactly the requested objects are gone")))))))

(deftest batch-delete-through-the-store
  (with-store
    (fn [_spec st]
      (is (k/batch-delete-capable? st))
      (is (k/paged-keys? st))
      (doseq [i (range 5)] (k/assoc st i i {:sync? true}))
      (is (= #{0 1 2 :never-written} (k/batch-dissoc st [0 1 2 :never-written] {:sync? true})))
      (is (= #{3 4} (set (map :key (k/keys st {:sync? true}))))))))

(defn- stub-submit
  "A `submit` for `batch-delete-blobs` that answers from `script`:
   key -> outcome, or key -> fn of the attempt number (1-based)."
  [script attempts]
  (fn [chunk]
    (into {}
          (map (fn [key]
                 (let [n (get (swap! attempts update key (fnil inc 0)) key)
                       outcome (get script key)]
                   [key (if (fn? outcome) (outcome n) outcome)])))
          chunk)))

(deftest batch-delete-accounts-for-every-key
  (testing "deleted, missing, a retried transient failure, and failures that stay"
    (let [attempts (atom {})
          denied (StorageException. 403 "denied")
          busy (StorageException. 503 "busy")
          result (gcs/batch-delete-blobs
                  (stub-submit {"a" true
                                "b" false
                                "c" denied
                                "d" (fn [n] (if (= 1 n) busy true))
                                "e" busy}
                               attempts)
                  ["a" "b" "c" "d" "e" "a"])]
      (is (= #{"a" "b" "d"} (:deleted result)) "deleted and not found both count as deleted")
      (is (= #{"c" "e"} (set (keys (:failed result)))))
      (is (= 403 (.getCode ^StorageException (get-in result [:failed "c"])))
          "the diagnostic is the object's own error")
      (is (= {"a" 1 "b" 1 "c" 1 "d" 2 "e" gcs/*batch-delete-attempts*} @attempts)
          "only retryable failures are sent again, and boundedly; duplicates once")))
  (testing "chunks of at most 100 keys per batch request"
    (let [chunks (atom [])
          result (gcs/batch-delete-blobs (fn [chunk] (swap! chunks conj (count chunk))
                                           (zipmap chunk (repeat true)))
                                         (map str (range 250)))]
      (is (= [100 100 50] @chunks))
      (is (= 250 (count (:deleted result))))))
  (testing "a failed batch request throws rather than report anything"
    (is (thrown? StorageException
                 (gcs/batch-delete-blobs (fn [_] (throw (StorageException. 503 "connection reset")))
                                         ["a"]))))
  (testing "a key the batch reply says nothing about is failed, not deleted"
    (let [result (gcs/batch-delete-blobs (fn [_] {"a" true}) ["a" "b"])]
      (is (= #{"a"} (:deleted result)))
      (is (contains? (:failed result) "b")))))

(deftest sweep-pages-and-batch-deletes
  (doseq [sync? [true false]]
    (testing (str "sync? " sync?)
      (with-store
        (fn [_spec st]
          (let [reachable #{:keep-1 :keep-2}
                unreachable #{:drop-1 :drop-2 :drop-3 :drop-4 :drop-5}
                _ (doseq [key (concat reachable unreachable)] (k/assoc st key (name key) {:sync? true}))
                _ (Thread/sleep 20)
                cutoff (Date.)
                _ (Thread/sleep 20)
                _ (k/assoc st :young "written after the cutoff" {:sync? true})
                full-listings (atom 0)
                pages (atom 0)
                batches (atom [])
                list-objects gcs/list-objects
                list-key-page gcs/list-key-page
                submit gcs/submit-delete-batch
                deleted (with-redefs [gcs/list-objects (fn [& args] (swap! full-listings inc) (apply list-objects args))
                                      gcs/list-key-page (fn [& args] (swap! pages inc) (apply list-key-page args))
                                      gcs/submit-delete-batch (fn [c b p ks] (swap! batches conj (count ks)) (submit c b p ks))]
                          (run sync? (gc/sweep! st reachable cutoff 2 {:page-size 2 :sync? sync?})))]
            (is (= unreachable deleted) "exactly the unreachable keys")
            (is (= (conj reachable :young) (set (map :key (k/keys st {:sync? true}))))
                "the reachable and the young keys survive")
            (is (zero? @full-listings) "no full listing")
            (is (<= 4 @pages) "eight keys in pages of two")
            (is (seq @batches) "deleted through batch requests")
            (is (every? #(<= % 2) @batches) "in batches of the sweep's batch size")
            (is (= (count unreachable) (reduce + @batches)))))))))
