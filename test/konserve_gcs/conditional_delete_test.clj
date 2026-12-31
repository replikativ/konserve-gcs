(ns konserve-gcs.conditional-delete-test
  "`k/dissoc` with `:expected-revision` against Google's storage-testbench, which
   evaluates `ifGenerationMatch` on a delete. fake-gcs-server 1.56.1, which the other
   tests use, ignores it there.

   Run with: ./bin/run-unittests (testbench on port 9000)"
  (:require [clojure.test :refer [deftest testing is]]
            [clojure.core.async :refer [<!!]]
            [konserve.compliance-test :refer [conditional-write-compliance-test]]
            [konserve.core :as k]
            [konserve.gc :as gc]
            [konserve.impl.storage-layout :as sl]
            [konserve.store :as store]
            [konserve-gcs.core :as gcs])
  (:import [java.util Date]
           [com.google.cloud.storage StorageException]))

(def testbench-spec
  {:backend :gcs
   :location "US-EAST1"
   :bucket "konserve-test"
   :project-id "test-project"
   :host "http://localhost:9000"
   :conditional-delete? true})

(def sync-opts {:sync? true})

(defn- with-store
  "Call (f spec store) on a fresh store. It is not deleted: that takes a batch
   request, which the testbench does not implement."
  [f]
  (let [id (random-uuid)
        spec (assoc testbench-spec :id id :store-path (str "cond-delete-" id))
        s (store/create-store spec sync-opts)]
    (try (f spec s)
         (finally (store/release-store spec s sync-opts)))))

(deftest conditional-delete-contract
  (with-store
    (fn [_ s]
      (is (k/conditional-dissoc? s) "the contract must not pass by refusing deletes")
      (conditional-write-compliance-test s))))

(deftest conditional-delete-keeps-a-newer-value
  (testing "another writer replaces or deletes the key after konserve read it for a
            conditional delete and before GCS deletes. konserve's own check has
            passed by then, so only the condition of the request can refuse."
    (with-store
      (fn [spec s]
        (let [other (store/connect-store spec sync-opts)
              delete-blob-conditional gcs/delete-blob-conditional]
          (doseq [sync? [true false]
                  [meanwhile actual] [[#(k/assoc other % :newer sync-opts) nil]
                                      [#(k/dissoc other % sync-opts) k/absent]]
                  :let [key [:contested sync? actual]
                        delete! (fn [rev]
                                  (try (let [r (k/dissoc s key {:sync? sync? :expected-revision rev})]
                                         (if sync? r (<!! r)))
                                       (catch Exception e e)))]]
            (k/assoc s key :read sync-opts)
            (let [refusal (with-redefs [gcs/delete-blob-conditional
                                        (fn [& args]
                                          (meanwhile key)
                                          (apply delete-blob-conditional args))]
                            (delete! (k/revision s key sync-opts)))]
              (is (= :konserve/revision-mismatch (:type (ex-data refusal))))
              (is (= actual (:actual (ex-data refusal)))))
            (when-not actual
              (is (= :newer (k/get s key nil sync-opts)))
              (is (true? (delete! (k/revision s key sync-opts)))))
            (is (false? (k/exists? s key sync-opts)))
            (k/assoc s key :again (assoc sync-opts :expected-revision k/absent))
            (is (= :again (k/get s key nil sync-opts)) "the delete left nothing behind")))))))

(deftest a-failed-request-is-an-error
  (is (thrown? StorageException
               (gcs/delete-blob-conditional
                (gcs/cloud-storage-client (assoc testbench-spec :host "http://localhost:1"))
                (gcs/blob-id "konserve-test" "key") 1))))

(deftest sweep-deletes-conditionally
  (with-store
    (fn [_ s]
      (dotimes [i 10] (k/assoc s i {:v i} sync-opts))
      (let [cutoff (Date. (+ (System/currentTimeMillis) 60000))
            deletes (atom 0)
            delete-blob-conditional gcs/delete-blob-conditional]
        (is (= (set (range 2 10))
               (with-redefs [gcs/delete-blob-conditional (fn [& args]
                                                           (swap! deletes inc)
                                                           (apply delete-blob-conditional args))]
                 (gc/sweep! s #{0 1} cutoff 1000 sync-opts))))
        (is (= 8 @deletes))
        (is (= #{0 1} (set (map :key (k/keys s sync-opts)))))))))

(deftest only-a-service-known-to-honour-the-condition-claims-it
  (let [claims? (fn [spec]
                  (satisfies? sl/PConditionalDeleteBackingStore
                              (#'gcs/bucket-backing (merge {:project-id "p" :bucket "b" :store-path "s"} spec))))]
    (is (claims? {}) "Google Cloud Storage")
    (is (claims? {:host "https://storage.us-central1.rep.googleapis.com"}))
    (is (not (claims? {:conditional-delete? false})))
    (is (not (claims? {:host "http://localhost:4443"})))
    (is (not (claims? {:host "https://storage.googleapis.com.example.org"})))
    (is (not (claims? {:client (gcs/cloud-storage-client {:project-id "p" :host "http://localhost:4443"})}))
        "the host is asked of the client")
    (is (claims? {:host "http://localhost:9000" :conditional-delete? true}))))
