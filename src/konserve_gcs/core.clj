(ns konserve-gcs.core
  (:require [konserve.impl.defaults :as defaults :refer [absent]]
            [konserve.protocols :as protocols]
            [konserve.impl.storage-layout :as impl
             :refer [PBackingLock PReadMissSafe store-key-not-found-ex -delete-store]]
            [konserve.utils :refer [async+sync *default-sync-translation*]]
            [konserve.store :as store]
            [clojure.string :as str]
            [clojure.core.async :as a]
            [superv.async :refer [go-try- <?-]]
            [replikativ.logging :as log])
  (:import [java.io ByteArrayInputStream ByteArrayOutputStream]
           [java.net URI]
           [java.util Arrays]
           [com.google.api.gax.paging Page]
           [com.google.cloud.storage Blob
            Blob$BlobSourceOption
            BlobId
            BlobInfo Bucket
            BucketInfo
            Storage
            Storage$BlobGetOption
            Storage$BlobListOption
            Storage$BlobSourceOption
            Storage$BlobTargetOption
            Storage$BucketGetOption
            Storage$BucketTargetOption
            Storage$CopyRequest
            CopyWriter
            StorageException
            StorageBatch
            StorageOptions
            StorageRetryStrategy]
           [com.google.cloud BatchResult]))

(def ^:dynamic *default-bucket* "konserve")
(def ^:dynamic *output-stream-buffer-size* (* 1024 1024))
(def ^:dynamic *deletion-batch-size* 1000)

(def ^:private ^"[Lcom.google.cloud.storage.Storage$BlobGetOption;" no-blob-get-opts
  (into-array Storage$BlobGetOption []))
(def ^:private ^"[Lcom.google.cloud.storage.Storage$BlobSourceOption;" no-blob-source-opts
  (into-array Storage$BlobSourceOption []))
(def ^:private ^"[Lcom.google.cloud.storage.Storage$BlobTargetOption;" no-blob-target-opts
  (into-array Storage$BlobTargetOption []))
(def ^:private ^"[Lcom.google.cloud.storage.Storage$BucketGetOption;" no-bucket-get-opts
  (into-array Storage$BucketGetOption []))
(def ^:private ^"[Lcom.google.cloud.storage.Storage$BucketTargetOption;" no-bucket-target-opts
  (into-array Storage$BucketTargetOption []))
(def ^:private ^"[Lcom.google.cloud.storage.Blob$BlobSourceOption;" no-content-opts
  (into-array Blob$BlobSourceOption []))

(defn ^BlobId blob-id
  ([bucket blob-store-path]
   (BlobId/of bucket blob-store-path))
  ([bucket store-path blob-key]
   (BlobId/of bucket (str store-path "/" blob-key))))

(defn write-blob
  [^Storage client blob-id bytes]
  (let [^BlobInfo blob-info (.build (BlobInfo/newBuilder ^BlobId blob-id))]
    (.create client blob-info ^bytes bytes no-blob-target-opts)))

(defn read-blob [^Storage client ^BlobId blob-id]
  (.readAllBytes client blob-id no-blob-source-opts))

(defn read-blob-with-generation
  "Read blob and return {:data :generation}, ::not-found if the blob is genuinely
   absent (`.get` returns nil), or nil if it was deleted DURING the read (404 —
   stale generation, i.e. a concurrent-modification conflict). The two absent
   cases are distinguished so PReadMissSafe can turn a genuine miss into
   store-key-not-found while optimistic locking still sees the conflict."
  [^Storage client ^BlobId blob-id]
  ;; RE-READ on a stale generation rather than reporting anything.
  ;;
  ;; `.getContent` is pinned to the generation `.get` returned, so a concurrent
  ;; OVERWRITE — not only a delete — makes it 404 once the old generation is gone.
  ;; Neither answer available at that point is true: calling it a miss makes a key
  ;; that plainly exists read as absent, and calling it a conflict fails an
  ;; ordinary read merely because another writer was active. Both were tried and
  ;; the emulator's concurrency test rejected each in turn.
  ;;
  ;; What the caller wants is the pair (bytes, generation) taken from ONE state,
  ;; and after an overwrite there simply is a newer one to read. So read again.
  ;; Bounded, because a key under constant rewriting should surface as an error
  ;; rather than spin.
  (loop [attempt 0]
    (let [result (try
                   (let [^Blob blob (.get client blob-id no-blob-get-opts)]
                     (if blob
                       {:data (.getContent blob no-content-opts)
                        :generation (.getGeneration blob)}
                       ::not-found))
                   (catch StorageException e
                     ;; 404 here = the generation we resolved is already gone
                     (if (= 404 (.getCode e))
                       ::stale
                       (throw e))))]
      (cond
        (not= ::stale result) result
        (< attempt 10) (recur (inc attempt))
        :else (throw (ex-info (str "Could not read a consistent generation for this object: it was "
                                   "overwritten on every attempt.")
                              {:type :konserve/read-generation-unstable
                               :blob (str blob-id)}))))))

(defn write-blob-conditional
  "Write `bytes` only if the object's generation is still `expected-generation`, or
   — when that is `:absent` — only if there is no object. True on success, false
   when GCS refuses.

   GCS evaluates the precondition itself, which is what makes this backing's
   guarantee `:global`: the comparison and the write are one step against every
   writer anywhere, not merely those sharing a filesystem or a heap.

   Create-if-absent is `ifGenerationMatch(0)`. Zero is GCS's way of saying THE
   OBJECT MUST NOT EXIST, and using it keeps both halves of the contract on one
   mechanism rather than adding a separate existence probe that another writer
   could slip past.

   412 is the refusal in both cases."
  [^Storage client ^BlobId blob-id ^bytes bytes expected-generation]
  (try
    (let [^BlobInfo blob-info (.build (BlobInfo/newBuilder blob-id))
          ^"[Lcom.google.cloud.storage.Storage$BlobTargetOption;"
          opts (into-array Storage$BlobTargetOption
                           [(Storage$BlobTargetOption/generationMatch
                             (if (= :absent expected-generation) 0 (long expected-generation)))])]
      (.create client blob-info bytes opts)
      true)
    (catch StorageException e
      (if (= 412 (.getCode e))
        false  ; Precondition failed - generation mismatch
        (throw e)))))

(defrecord CloudStorageBlob
           [bucket-store client bucket store-path blob-key data fetched-object generation]
  impl/PBackingBlob
  (-sync [_ env]
    (async+sync (:sync? env) *default-sync-translation*
                (go-try-
                 (let [{:keys [header meta value]} @data
                       baos (ByteArrayOutputStream. *output-stream-buffer-size*)
              ;; The generation read for this key. `-sync` runs on a DIFFERENT blob
              ;; record than the read did — `update-blob` creates its own — so it
              ;; comes from the operation's `:fence-cell`, which `-read-header`
              ;; fills.
                       current-generation (some-> (:fence-cell env) deref)
                       expected-revision (:expected-revision env)]
                   (if (and header meta value)
                     (do
                       (.write baos #^bytes header)
                       (.write baos #^bytes meta)
                       (.write baos #^bytes value)
                       (let [bytes (.toByteArray baos)
                             bid (blob-id bucket store-path blob-key)]
                         (if expected-revision
                  ;; FENCED. konserve has already compared the revision it read
                  ;; against the caller's; the generation precondition closes the
                  ;; window BETWEEN that read and this write, which is the half no
                  ;; counter can do. Both together are the compare-and-set.
                  ;;
                  ;; A create-if-absent has no generation to match, and says so.
                           (let [precondition (if (= absent expected-revision)
                                                :absent
                                                current-generation)]
                             (when-not precondition
                    ;; No generation means no read happened, so there is nothing
                    ;; to fence against. REFUSE rather than write unconditionally:
                    ;; the previous code did the latter whenever the cache was
                    ;; cold or `:optimistic-locking-retries` sat at its default,
                    ;; silently withholding the guarantee that was asked for.
                               (throw (ex-info (str "Cannot honour :expected-revision: no generation was read "
                                                    "for this key, so the write cannot be made conditional.")
                                               {:type :konserve/conditional-write-unsupported
                                                :key  blob-key})))
                             (when-not (write-blob-conditional client bid bytes precondition)
                               (throw (ex-info (str "Conditional write rejected: the stored generation is not "
                                                    "the one this value was derived from.")
                                               {:type     :konserve/revision-mismatch
                                                :key      blob-key
                                                :expected expected-revision}))))
                  ;; Unfenced: an ordinary write, exactly as before.
                           (write-blob client bid bytes)))
                       (.close baos)
                       (reset! data {})
                       (reset! generation nil))
                     (throw (ex-info "Updating a row is only possible if header, meta and value are set." {:data @data})))))))
  (-close [_ env]
    (if (:sync? env) nil (go-try- nil)))
  (-get-lock [_ env]
    (if (:sync? env) true (go-try- true)))                       ;; May not return nil, otherwise eternal retries
  (-read-header [_ env]
    (async+sync (:sync? env) *default-sync-translation*
                (go-try-
        ;; first access is always to header, after it is cached
                 (when-not @fetched-object
                   (let [bid (blob-id bucket store-path blob-key)
                         ;; ALWAYS read the generation. It arrives on the response
                         ;; we already have — `.getGeneration` costs no extra round
                         ;; trip — so gating it on a config knob only left the fence
                         ;; with no token to match against, which is how the old
                         ;; path came to write unconditionally whenever the knob sat
                         ;; at its default.
                         response (read-blob-with-generation client bid)]
                     (cond
                       ;; PReadMissSafe: an absent key throws store-key-not-found-ex,
                       ;; which io-operation converts to the caller's :not-found.
                       (= response ::not-found)
                       (throw (store-key-not-found-ex blob-key))
            ;; Deleted between the `.get` and the `.getContent`. Reported as a
            ;; MISS, which is what an unfenced read got before the generation was
            ;; always fetched — turning it into an error here made an ordinary
            ;; read fail merely because another writer was active, which the
            ;; emulator's own concurrency test caught immediately.
            ;;
            ;; Safe for a fenced write too: konserve then sees the key as absent,
            ;; so a caller holding a real revision is correctly rejected, and a
            ;; create-if-absent falls to `ifGenerationMatch=0`, which GCS
            ;; evaluates against whatever is actually there.
                       ;; `read-blob-with-generation` no longer yields nil: a stale
                       ;; generation is retried there, since the only honest answer
                       ;; is the newer state.
                       (nil? response)
                       (throw (store-key-not-found-ex blob-key))
                       :else
                       (do
                         (reset! fetched-object (:data response))
                         (reset! generation (:generation response))
            ;; Hand the generation to the conditional write or delete that this
            ;; read belongs to.
                         (some-> (:fence-cell env) (reset! (:generation response)))))))
                 (Arrays/copyOfRange ^bytes @fetched-object (int 0) (int impl/header-size)))))
  (-read-meta [_ meta-size env]
    (async+sync (:sync? env) *default-sync-translation*
                (go-try-
                 (Arrays/copyOfRange ^bytes @fetched-object (int impl/header-size) (int (+ impl/header-size meta-size))))))
  (-read-value [_ meta-size env]
    (async+sync (:sync? env) *default-sync-translation*
                (go-try-
                 (let [obj ^bytes @fetched-object]
                   (Arrays/copyOfRange obj (int (+ impl/header-size meta-size)) (int (alength obj)))))))
  (-read-binary [_ meta-size locked-cb env]
    (async+sync (:sync? env) *default-sync-translation*
                (go-try-
                 (let [obj ^bytes @fetched-object]
                   (<?-
                    (locked-cb {:size (- (alength obj) (+ impl/header-size meta-size))
                                :input-stream
                                (ByteArrayInputStream.
                                 (Arrays/copyOfRange obj (int (+ impl/header-size meta-size)) (int (alength obj))))}))))))
  (-write-header [_ header env]
    (async+sync (:sync? env) *default-sync-translation*
                (go-try- (swap! data assoc :header header))))
  (-write-meta [_ meta env]
    (async+sync (:sync? env) *default-sync-translation*
                (go-try- (swap! data assoc :meta meta))))
  (-write-value [_ value _meta-size env]
    (async+sync (:sync? env) *default-sync-translation*
                (go-try- (swap! data assoc :value value))))
  (-write-binary [_ _meta-size blob env]
    ;; TODO offer blob stream
    (async+sync (:sync? env) *default-sync-translation*
                (go-try- (swap! data assoc :value blob)))))

(defn ^Boolean delete-blob
  "Delete blob. Returns true if deleted, false if not found."
  [^Storage client bucket store-path blob-key]
  (try
    (let [blob-id (blob-id bucket store-path blob-key)]
      (.delete client blob-id no-blob-source-opts))
    (catch StorageException e
      ;; Return false if blob not found (404)
      (if (= 404 (.getCode e))
        false
        (throw e)))))

(defn delete-blob-conditional
  "Delete the object only if its generation is still `expected-generation`.
   Returns `:deleted`, `:changed`, or `:absent` when GCS reports the object as gone.

   When the client retries a request whose answer was lost, the first try may have
   deleted the object; that answers `:absent` too.

   Only for a service that evaluates the precondition on a delete (see
   `conditional-delete?`): one that ignores it deletes whatever is there."
  [^Storage client ^BlobId blob-id expected-generation]
  (try
    (let [^"[Lcom.google.cloud.storage.Storage$BlobSourceOption;"
          opts (into-array Storage$BlobSourceOption
                           [(Storage$BlobSourceOption/generationMatch (long expected-generation))])]
      ;; false is GCS's 404
      (if (.delete client blob-id opts) :deleted :absent))
    (catch StorageException e
      (if (= 412 (.getCode e))
        :changed
        (throw e)))))

(defn delete-many-blobs
  [^Storage client bucket blob-store-paths]
  (let [blob-ids (map (partial blob-id bucket) blob-store-paths)
        ^"[Lcom.google.cloud.storage.BlobId;" ids (into-array BlobId blob-ids)]
    (.delete client ids)))

(defn ^Blob blob-exists?
  [^Storage client bucket store-path blob-key]
  (let [blob-id (blob-id bucket store-path blob-key)]
    (.get client blob-id no-blob-get-opts)))

(defn ^Blob copy-blob
  "Copy blob from one key to another. Returns nil if source doesn't exist."
  [^Storage client bucket store-path from-blob-key to-blob-key]
  (try
    (let [from-blob-id (blob-id bucket store-path from-blob-key)
          to-blob-id (blob-id bucket store-path to-blob-key)
          copy-request (Storage$CopyRequest/of ^BlobId from-blob-id ^BlobId to-blob-id)
          ^CopyWriter copy-writer (.copy client copy-request)]
      (.getResult copy-writer))
    (catch StorageException e
      ;; Return nil if source blob not found (404)
      (when-not (= 404 (.getCode e))
        (throw e)))))

(defn get-bucket
  [^Storage client ^String bucket-name]
  (.get client bucket-name no-bucket-get-opts))

(defn ^Bucket create-bucket [^Storage client location bucket]
  (let [^BucketInfo bucket-info (-> (BucketInfo/newBuilder bucket)
                                    (.setLocation location)
                                    (.build))]
    (.create client bucket-info no-bucket-target-opts)))

(defn- blob-names
  "The names of a blob seq."
  [blobs]
  (map (fn [^Blob b] (.getName b)) blobs))

(defn- store-key?
  "A blob name that belongs to this store."
  [^String store-path ^String k]
  (and (str/starts-with? k store-path)
       (or (str/ends-with? k ".ksv")
           (str/ends-with? k ".ksv.new")
           (str/ends-with? k ".ksv.backup"))))

(defn- store-list-options
  "The listing options of a store's folder: its direct children only. `-keys`
   and `-key-page-blobs` both use these, so a paged scan enumerates exactly the
   objects a full listing does."
  ^"[Lcom.google.cloud.storage.Storage$BlobListOption;"
  [store-path extra-opts]
  (into-array Storage$BlobListOption
              (concat [(Storage$BlobListOption/includeFolders true)
                       (Storage$BlobListOption/delimiter "/")
                       (Storage$BlobListOption/prefix (str store-path "/"))]
                      extra-opts)))

(defn- store-keys
  "The store keys among a store's blob names, relative to the store path."
  [store-path names]
  (->> names
       (filter (partial store-key? store-path))
       ;; remove store-id prefix
       (map #(subs % (inc (count store-path))))))

(defn list-objects
  [^Storage client ^String bucket store-path]
  (let [^Bucket bucket (.get client bucket no-bucket-get-opts)
        ^Page blobs (.list bucket (store-list-options
                                   store-path [(Storage$BlobListOption/pageSize 100)]))]
    (seq (.iterateAll blobs))))

(defn list-key-page
  "One page of a store's keys: the same objects `-keys` lists, at most `limit`
   of them, as {:keys [store-key ...] :cursor next-page-token-or-nil}.

   One GCS list request. `cursor` is GCS's page token, nil for the first page.
   GCS counts objects and folder prefixes together against `maxResults`, and
   the folder prefixes and foreign objects are dropped here, so a page may hold
   fewer keys than `limit`, or none, and still not be the last."
  [^Storage client ^String bucket store-path cursor limit]
  (let [^Page page (.list client bucket
                          (store-list-options
                           store-path
                           (cond-> [(Storage$BlobListOption/pageSize (long limit))]
                             cursor (conj (Storage$BlobListOption/pageToken ^String cursor)))))]
    {:keys (vec (store-keys store-path (blob-names (.getValues page))))
     :cursor (when (.hasNextPage page) (.getNextPageToken page))}))

(def ^:const batch-delete-max-calls
  "Calls per GCS batch request. The JSON API accepts at most 100."
  100)

;; A delete is idempotent: sending one again deletes an object that is still
;; there, and finds nothing (404, counted as deleted) where the first attempt
;; already succeeded. That is what makes every retry below safe.

(def ^:dynamic *batch-delete-attempts*
  "How often a key is sent before a retryable failure is reported. Covers both a
   failed batch request and per-object failures: the client's retry strategy
   applies to neither, as batch requests bypass it, so this is their only retry."
  3)

(def ^:private retryable-codes
  "Per-object statuses worth sending again: timeouts, throttling, server errors."
  #{408 429 500 502 503 504})

(defn- unanswered
  "The outcome of a delete whose result cannot be known. Retried."
  [msg cause]
  (ex-info msg {:type ::unanswered} cause))

(defn- delete-each
  "Delete `store-keys` with one request each, for a client that has no batch
   requests (`.batch` is HTTP-only; a gRPC client throws). Same outcomes as
   `submit-delete-batch`.

   One request per object leaves no batch reply to tell a refusal of THIS
   object from a failed transport, so only a definite refusal (a 4xx other than
   408 and 429) is a per-object failure. Anything else throws, as a failed
   batch request does: `batch-delete-blobs` sends the chunk again and throws
   once its attempts are spent."
  [^Storage client bucket store-path store-keys]
  (into {}
        (map (fn [k]
               [k (try (.delete client (blob-id bucket store-path k) no-blob-source-opts)
                       (catch StorageException e
                         (if (and (<= 400 (.getCode e) 499) (not (retryable-codes (.getCode e))))
                           e
                           (throw e))))]))
        store-keys))

(defn submit-delete-batch
  "Delete `store-keys` (at most `batch-delete-max-calls`) in ONE GCS batch
   request. Returns {store-key outcome}: true when the object was deleted, false
   when it did not exist, or an exception: the StorageException of a per-object
   failure, or an unanswered marker when the reply cannot be attributed.

   A failure of the batch request itself throws; its outcome is unknown."
  [^Storage client bucket store-path store-keys]
  (if-let [^StorageBatch batch (try (.batch client)
                                    (catch UnsupportedOperationException _ nil))]
    (let [results (mapv (fn [k] [k (.delete batch (blob-id bucket store-path k) no-blob-source-opts)])
                        store-keys)]
      (.submit batch)
      (if (every? (fn [[_ ^BatchResult r]] (.completed r)) results)
        (into {}
              (map (fn [[k ^BatchResult r]] [k (try (.get r) (catch StorageException e e))]))
              results)
        ;; The client matches the parts of a reply to the calls BY POSITION, not
        ;; by Content-ID. With a part missing, a later call's response lands on an
        ;; earlier call, so not one outcome in this reply can be trusted: a key
        ;; could be reported deleted that is still there. Treat the whole chunk
        ;; as unanswered.
        (let [e (unanswered "The batch reply did not answer every call; no outcome in it can be attributed."
                            nil)]
          (zipmap store-keys (repeat e)))))
    (delete-each client bucket store-path store-keys)))

(defn- retryable? [e]
  (or (= ::unanswered (:type (ex-data e)))
      (and (instance? StorageException e)
           (contains? retryable-codes (.getCode ^StorageException e)))))

(defn batch-delete-blobs
  "Delete `store-keys` with GCS batch requests of at most
   `batch-delete-max-calls` calls, returning {:deleted #{...} :failed {k e}}.

   `submit` is `submit-delete-batch` partially applied: one chunk in, one
   outcome map out. A deleted object and a missing one both count as deleted.
   A retryable per-object failure, an unanswered call, and a failed batch
   request are sent again, up to `*batch-delete-attempts*` times in all. What
   still fails then is reported in `:failed` with its exception, except a batch
   request that fails on its last attempt, which throws. Every requested key
   ends up in exactly one category, and none is reported deleted unless GCS
   said so."
  [submit store-keys]
  (loop [pending (vec (distinct store-keys))
         attempt 1
         acc {:deleted #{} :failed {}}]
    (if (empty? pending)
      acc
      (let [last?    (>= attempt *batch-delete-attempts*)
            outcomes (into {}
                           (mapcat (fn [chunk]
                                     (try (submit chunk)
                                          (catch Exception e
                                            (if last?
                                              (throw e)
                                              (zipmap chunk (repeat (unanswered "The batch request failed." e))))))))
                           (partition-all batch-delete-max-calls pending))
            outcome  (fn [k] (get outcomes k (unanswered "No outcome was returned for this object." nil)))
            failure? (fn [k] (instance? Throwable (outcome k)))
            retry?   (fn [k] (and (not last?) (failure? k) (retryable? (outcome k))))
            retry    (filterv retry? pending)
            acc      (-> acc
                         (update :deleted into (remove failure?) pending)
                         (update :failed into (comp (filter failure?) (remove retry?)
                                                    (map (fn [k] [k (outcome k)])))
                                 pending))]
        (when (seq retry)
          (Thread/sleep (long (* 100 (bit-shift-left 1 (dec attempt))))))
        (recur retry (inc attempt) acc)))))

(defn- blocking
  "Run blocking `f` in the caller's mode: directly when sync, otherwise on a
   thread of its own, so GCS calls and retry pauses do not hold one of
   core.async's few dispatch threads. The channel carries the result or the
   exception, which `<?-` rethrows."
  [env f]
  (if (:sync? env)
    (f)
    (a/thread (try (f)
                   (catch Exception e e)
                   ;; `<?-` rethrows an Exception it takes from a channel; wrap
                   ;; anything else so it is not taken for a result.
                   (catch Throwable e (ex-info (str "Error in a GCS call: " e) {:type ::error} e))))))

(extend-protocol PBackingLock
  Boolean
  (-release [_ env]
    (if (:sync? env) nil (go-try- nil))))

;; An object that exists in a store's folder once the store has been created.
;; `store-exists?` and the `-store-exists?` of the backing both look for it.
(def ^:private store-marker-key ".konserve-store-metadata")

(defrecord CloudStorageBucket [client location bucket store-path]
  ;; GCS evaluates the precondition — `ifGenerationMatch`, checked by GCS itself —
  ;; so konserve adds no mechanism of its own: no sidecar blob, no lock it would
  ;; take. Declared rather than inferred from the domain, since how far a
  ;; guarantee reaches and who evaluates it are separate questions.
  protocols/PSelfConditionalWrite

  protocols/PConditionalWrite
  ;; `:global`. The comparison happens in GCS, so it holds against every writer
  ;; anywhere, not merely those sharing a filesystem or a heap.
  (-conditional-write-domain [_] :global)

  impl/PBackingStore
  (-create-blob [this blob-key env]
    (async+sync (:sync? env) *default-sync-translation*
                (go-try- (CloudStorageBlob. this client bucket store-path blob-key (atom {}) (atom nil) (atom nil)))))
  (-delete-blob [_ blob-key env]
    (async+sync (:sync? env) *default-sync-translation*
                (go-try- (delete-blob client bucket store-path blob-key))))
  (-blob-exists? [_ blob-key env]
    (async+sync (:sync? env) *default-sync-translation*
                (go-try- (blob-exists? client bucket store-path blob-key))))
  (-copy [_ from-key to-key env]
    (async+sync (:sync? env) *default-sync-translation*
                (go-try- (copy-blob client bucket store-path from-key to-key))))
  (-atomic-move [_ from-key to-key env]
    (async+sync (:sync? env) *default-sync-translation*
                (go-try-
                 (copy-blob client bucket store-path from-key to-key)
                 (delete-blob client bucket store-path from-key))))
  (-migratable [_ _key _store-key env]
    (if (:sync? env) nil (go-try- nil)))
  (-migrate [_ _migration-key _key-vec _serializer _read-handlers _write-handlers env]
    (if (:sync? env) nil (go-try- nil)))
  (-create-store [_ env]
    (async+sync (:sync? env) *default-sync-translation*
                (go-try-
                 (when-not (get-bucket client bucket)
                   (log/info :konserve.gcs/creating-bucket (str "creating bucket " bucket))
                   (create-bucket client location bucket)))))
  ;; konserve probes this on connect (konserve#179): an existing store is
  ;; opened with a read, and only a missing one is created. The marker object is
  ;; the same one `store-exists?` and the `:gcs` create method use.
  (-store-exists? [_ env]
    (async+sync (:sync? env) *default-sync-translation*
                (go-try- (some? (blob-exists? client bucket store-path store-marker-key)))))
  (-sync-store [_ env]
    (if (:sync? env) nil (go-try- nil)))
  (-delete-store [_ env]
    (async+sync (:sync? env) *default-sync-translation*
                (go-try-
                 (when (get-bucket client bucket)
                   (let [blobs (list-objects client bucket store-path)
                         keys (filter (partial store-key? store-path)
                                      (blob-names blobs))]
                     (doseq [keys (->> keys
                                       (partition *deletion-batch-size* *deletion-batch-size* []))]
                       (delete-many-blobs client bucket keys)))))))
  (-keys [_ env]
    (async+sync (:sync? env) *default-sync-translation*
                (go-try-
                 (store-keys store-path (blob-names (list-objects client bucket store-path))))))

  ;; konserve's paged GC sweep reads one page of key metadata at a time
  ;; (konserve#196) instead of listing every key first: one GCS list request
  ;; per page, the page token as the cursor.
  impl/PKeyPageBackingStore
  (-key-page-blobs [_ cursor env]
    (blocking env
              (fn []
                (let [limit (:limit env 1000)]
                  (when-not (pos-int? limit)
                    (throw (ex-info "A key page limit must be a positive integer."
                                    {:type :konserve.gcs/invalid-page-limit :limit limit})))
                  (list-key-page client bucket store-path cursor limit)))))

  ;; Non-atomic deletion through GCS batch requests: up to 100 deletes in one
  ;; HTTP request. This backing has no atomic multi-delete for konserve to fall
  ;; back on, so without it a sweep deletes one object per request. A client
  ;; without batch requests (gRPC) deletes one object per request here too.
  impl/PBatchDeleteBackingStore
  (-batch-delete-blobs [_ store-keys env]
    (blocking env #(batch-delete-blobs (fn [chunk] (submit-delete-batch client bucket store-path chunk))
                                       store-keys))))

;; GCS reads are read-miss-safe: -create-blob only constructs a CloudStorageBlob
;; (no side effect / no materialization), and -read-header throws
;; store-key-not-found-ex on a genuine 404. So io-operation skips the -blob-exists?
;; probe — a read is one object fetch instead of a metadata .get + readAllBytes,
;; and update-in/assoc-in/bassoc drop their probe too.
(extend-type CloudStorageBucket
  PReadMissSafe)

;; A bucket whose service evaluates `ifGenerationMatch` on a delete. konserve asks
;; for the capability by the type of the backing, so it needs a type of its own.
(defrecord ConditionalDeleteCloudStorageBucket [client location bucket store-path])

(defmacro ^:private delegate-to-cloud-storage-bucket
  "Implement `protocols` for ConditionalDeleteCloudStorageBucket with those of
   CloudStorageBucket."
  [& protocols]
  `(extend-type ConditionalDeleteCloudStorageBucket
     ~@(mapcat (fn [protocol]
                 (let [{:keys [sigs var]} @(resolve protocol)
                       protocol-ns (-> var meta :ns ns-name str)]
                   (cons protocol
                         (for [{:keys [name arglists]} (vals sigs)
                               :let [[this & args] (mapv #(gensym (str %)) (first arglists))]]
                           `(~name [~this ~@args]
                                   (~(symbol protocol-ns (str name))
                                    (map->CloudStorageBucket ~this) ~@args))))))
               protocols)))

(delegate-to-cloud-storage-bucket protocols/PSelfConditionalWrite protocols/PConditionalWrite
                                  impl/PBackingStore PReadMissSafe
                                  impl/PKeyPageBackingStore impl/PBatchDeleteBackingStore)

(extend-type ConditionalDeleteCloudStorageBucket
  impl/PConditionalDeleteBackingStore
  (-delete-blob-if-unchanged [{:keys [client bucket store-path]} blob-key env]
    (async+sync (:sync? env) *default-sync-translation*
                (go-try-
                 (let [generation @(:fence-cell env)
                       _ (when-not generation
                           (throw (ex-info (str "Cannot honour :expected-revision: no generation was read "
                                                "for this key, so the delete cannot be made conditional.")
                                           {:type :konserve/conditional-write-unsupported
                                            :key  blob-key})))
                       result (delete-blob-conditional client (blob-id bucket store-path blob-key) generation)]
                   (when-not (= :deleted result)
                     (throw (ex-info (str "Conditional delete rejected: the stored generation is not "
                                          "the one this delete was derived from.")
                                     (cond-> {:type     :konserve/revision-mismatch
                                              :key      blob-key
                                              :expected (:expected-revision env)}
                                       (= :absent result) (assoc :actual absent))))))))))

(comment
  {:bucket   "konserve-demo"
   ;;:project-id optional
   :store-path "test-store"
   :location "US-EAST1"})

(defn- build-client ^Storage [{:keys [project-id host]}]
  (let [builder (StorageOptions/newBuilder)]
    ;; Google's default strategy retries only calls it can prove are safe to
    ;; repeat: idempotent ones, and conditional ones once a generation
    ;; precondition is set. The backup copy of an overwrite is a rewrite with no
    ;; precondition, so a single 503 failed the write for good (and datahike's
    ;; writer treats that as fatal). The calls this backing makes without a
    ;; precondition are harmless to repeat: the same bytes to the same key, a
    ;; copy to the same backup key, a delete (a repeat finds nothing and returns
    ;; false). So retry everything.
    (.setStorageRetryStrategy builder (StorageRetryStrategy/getUniformStorageRetryStrategy))
    (when project-id
      (.setProjectId builder project-id))
    (when host
      (.setHost builder host))
    (.getService (.build builder))))

(def ^:private ^java.util.concurrent.ConcurrentHashMap client-cache
  "client-key -> Delay<Storage>. A Storage client is thread-safe and owns its
   transport; Google recommends one per project and endpoint, not one per
   store operation. This backend used to build one for every
   `store-exists?` / `create-store` / `connect-store` / `delete-store` call
   -- and closed only the one a connected store held, on release. They are
   now shared. Close them with `shutdown-clients!` on process exit."
  (java.util.concurrent.ConcurrentHashMap.))

(defn- client-key
  "What distinguishes one Storage client from another. Bucket and store path
   are NOT included: a client is scoped to a project and an endpoint, not to
   a store."
  [spec]
  (select-keys spec [:project-id :host]))

(defn cloud-storage-client
  "Return the Storage client for `spec`: the caller's own when the spec
   carries one under :client, otherwise a shared client for the spec's
   :project-id and :host (the latter for an emulator endpoint, e.g.
   'http://localhost:4443'), built on first use.

   Safe to call from many threads and for many stores. Stores never close the
   client they are given -- neither a shared one nor the caller's. Call
   `shutdown-clients!` to close the shared ones, e.g. on process exit; a
   caller-supplied client is the caller's to close."
  ^Storage [{:keys [client] :as spec}]
  (or client
      @(.computeIfAbsent client-cache
                         (client-key spec)
                         (reify java.util.function.Function
                           (apply [_ _] (delay (build-client spec)))))))

(defn shutdown-clients!
  "Close every shared Storage client and clear the cache. Call once on process
   shutdown. Stores connected before this call must not be used after it;
   `cloud-storage-client` builds fresh clients afterwards."
  []
  (doseq [d (vec (.values client-cache))]
    (when (realized? d)
      (try (.close ^Storage @d) (catch Throwable _))))
  (.clear client-cache))

(defn spec->store-path
  [{:keys [store-path store-id]}]
  (or store-path store-id
      (throw (Exception. "expected store path in store-spec as :store-path or :store-id"))))

(defn- conditional-delete?
  "Does the service behind `client` evaluate `ifGenerationMatch` on a delete?
   Google Cloud Storage does. An emulator may ignore it and delete whatever is there
   (fake-gcs-server 1.56.1 does), so for any other host the caller has to say so
   with `:conditional-delete? true` in the spec."
  [^Storage client spec]
  (if-some [claim (:conditional-delete? spec)]
    claim
    (boolean (some-> (.getHost ^StorageOptions (.getOptions client))
                     URI. .getHost (str/ends-with? ".googleapis.com")))))

(defn- bucket-backing [spec]
  (let [client (cloud-storage-client spec)]
    ((if (conditional-delete? client spec) ->ConditionalDeleteCloudStorageBucket ->CloudStorageBucket)
     client (:location spec) (:bucket spec) (spec->store-path spec))))

(defn connect-store [spec & {:keys [opts config] :as params}]
  (assert (string? (:bucket spec)))
  (assert (string? (:location spec)))
  (let [backing (bucket-backing spec)
        ;; Merge spec config and params config with defaults
        merged-config (merge {:sync-blob? true
                              :in-place? true
                              :lock-blob? true}
                             (:config spec)  ;; Config from spec
                             config)         ;; Config from params
        ;; Normalised BEFORE our own serializer default is filled.
        ;;
        ;; This backend already forwarded both `:config` and
        ;; `:default-serializer` correctly -- unlike its siblings, which
        ;; dropped or hardcoded one or the other -- so the only thing wrong
        ;; was emitting the OLD spelling as our default, which trips konserve
        ;; 0.9.369's deprecation warning on every connect, for every caller,
        ;; whatever they passed. A warning nobody can act on is noise and
        ;; drowns the ones they can.
        ;;
        ;; Order is the trap: filling the Fressian default first would let it
        ;; occupy the slot and silently drop a caller's older
        ;; `:default-serializer :BoringSerializer`.
        store-config (-> (dissoc params :opts :config)
                         (assoc :config merged-config)
                         defaults/normalize-store-config
                         (update-in [:config :encoding]
                                    #(merge {:serializer :FressianSerializer} %))
                         (update :buffer-size #(or % (* 1024 1024)))
                         (assoc :opts opts))]
    (defaults/connect-default-store backing store-config)))

(defn release
  "Used to close the store's Storage client. Clients are now shared across
   stores (see `cloud-storage-client`), and a client passed in by the caller
   was never this store's to close, so releasing a store is a no-op. Call
   `shutdown-clients!` on process exit to close the shared clients."
  [_store env]
  (async+sync (:sync? env) *default-sync-translation*
              (go-try- nil)))

(defn delete-store [spec & {:keys [opts]}]
  (assert (string? (:bucket spec)))
  (assert (string? (:location spec)))
  (assert (string? (or (:store-path spec) (:store-id spec))))
  (let [complete-opts (merge {:sync? true} opts)
        backing (bucket-backing spec)]
    (-delete-store backing complete-opts)))

(defn- ^BlobId marker-blob-id [bucket store-path]
  (blob-id bucket store-path store-marker-key))

(defn store-exists?
  "Check if a konserve store exists at the given spec."
  [spec & {:keys [opts]}]
  (let [^Storage client (cloud-storage-client spec)
        store-path (spec->store-path spec)
        bid (marker-blob-id (:bucket spec) store-path)]
    (some? (.get client bid no-blob-get-opts))))

(defn- write-store-marker [client bucket store-path]
  (let [bid (marker-blob-id bucket store-path)
        data (.getBytes (pr-str {:created-at (java.time.Instant/now)}) "UTF-8")]
    (write-blob client bid data)))

(defn- delete-store-marker [^Storage client bucket store-path]
  (let [bid (marker-blob-id bucket store-path)]
    (.delete client bid no-blob-source-opts)))

;; =============================================================================
;; Multimethod Registration for konserve.store dispatch
;; =============================================================================

(defmethod store/-connect-store :gcs
  [{:keys [bucket location] :as config} opts]
  (async+sync (:sync? opts) *default-sync-translation*
              (go-try-
               (let [spec (dissoc config :backend)
                     exists (store-exists? spec)]
                 (when-not exists
                   (throw (ex-info (str "GCS store does not exist at: " bucket "/" (spec->store-path spec))
                                   {:bucket bucket :config config})))
                 (<?- (connect-store spec :opts opts))))))

(defmethod store/-create-store :gcs
  [{:keys [bucket location] :as config} opts]
  (async+sync (:sync? opts) *default-sync-translation*
              (go-try-
               (let [spec (dissoc config :backend)
                     client (cloud-storage-client spec)
                     store-path (spec->store-path spec)
                     exists (store-exists? spec)]
                 (when exists
                   (throw (ex-info (str "GCS store already exists at: " bucket "/" store-path)
                                   {:bucket bucket :config config})))
        ;; Ensure bucket exists
                 (when-not (get-bucket client bucket)
                   (log/info :konserve.gcs/creating-bucket (str "Creating bucket " bucket))
                   (create-bucket client location bucket))
        ;; Write store marker
                 (write-store-marker client bucket store-path)
                 (<?- (connect-store spec :opts opts))))))

(defmethod store/-store-exists? :gcs
  [{:keys [bucket] :as config} opts]
  (async+sync (:sync? opts) *default-sync-translation*
              (go-try-
               (let [spec (dissoc config :backend)]
                 (store-exists? spec)))))

(defmethod store/-delete-store :gcs
  [{:keys [bucket] :as config} opts]
  (async+sync (:sync? opts) *default-sync-translation*
              (go-try-
               (let [spec (dissoc config :backend)
                     client (cloud-storage-client spec)
                     store-path (spec->store-path spec)]
        ;; Delete store marker
                 (delete-store-marker client bucket store-path)
        ;; Delete all store files
                 (delete-store spec :opts opts)))))

(defmethod store/-release-store :gcs
  [_config store opts]
  ;; Release respecting caller's sync mode
  (release store opts))
