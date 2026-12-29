/* Internal to the C SDK: the small binary framing the kv, queue and
 * workflow clients speak with the actors that hold the data (the Rust SDK's wire.rs, byte
 * for byte): unsigned integers as 8 bytes big-endian, byte strings as a
 * 4-byte big-endian length then the bytes. Also the codecs of each message,
 * the FNV-1a shard hash, the KV read cache and the workflow status codec.
 *
 * Pure: libc only, no host imports, so sdks/c/test/run.sh compiles it with
 * the host's compiler. The shapes follow the protocols in ADR 0015 and ADR
 * 0019. Out of
 * memory aborts, as elsewhere in the SDK. */
#ifndef WASMKEEP_WIRE_H
#define WASMKEEP_WIRE_H

#include "wasmkeep_kv.h"
#include "wasmkeep_front.h"

#ifdef __cplusplus
extern "C" {
#endif

/* ------------------------------------------- what a request says (wasmkeep.h) */

/* Reads an x-wasmkeep-caller value (NULL: the header is absent). *mem holds what
 * the address points to: free it. */
wk_caller wk_caller_parse(const char *value, char **mem);
/* The scheme for the first X-Forwarded-Proto value (NULL: none). */
const char *wk_scheme_parse(const char *forwarded_proto);
/* Whether a failed call of this kind may work if it is tried again. */
bool wk_call_may_work_again(const char *kind);

/* ------------------------------------------------------------- framing */

/* Appends to a growing buffer; free `ptr` when done. */
typedef struct wk_writer {
  uint8_t *ptr;
  size_t len;
  size_t cap;
} wk_writer;

/* Room for `more` bytes past len. */
void wk_reserve(wk_writer *w, size_t more);
void wk_write_u64(wk_writer *w, uint64_t v);
void wk_write_bytes(wk_writer *w, const void *p, size_t len);

/* Reads what wk_writer wrote. Every read fails (false) past the end. */
typedef struct wk_reader {
  const uint8_t *ptr;
  size_t len;
} wk_reader;

static inline wk_reader wk_reader_of(const void *p, size_t len) {
  wk_reader r = {(const uint8_t *)p, len};
  return r;
}
bool wk_read_u64(wk_reader *r, uint64_t *v);
/* The bytes point into the reader's buffer. */
bool wk_read_bytes(wk_reader *r, const uint8_t **p, size_t *len);
static inline bool wk_reader_empty(const wk_reader *r) { return r->len == 0; }

/* Lowercase hex of `len` bytes into `out` (room for 2 * len + 1); returns
 * out, NUL-terminated. */
char *wk_hex(char *out, const void *p, size_t len);

/* A malloc'd copy of `len` bytes, NUL-terminated (not counted). */
wk_bytes wk_bytes_dup(const void *p, size_t len);

/* An answer's body for an error's text: trimmed, at most 400 bytes. */
wk_bytes wk_trimmed(wk_bytes body);
/* The bytes as text, each invalid byte as U+FFFD (Go's strings.ToValidUTF8,
 * as the other SDKs show an answer), at most 400 bytes of it. */
void wk_lossy(char *out, size_t size, const void *p, size_t len);

/* Byte-wise order, as Rust sorts Vec<u8>. */
int wk_bytes_compare(wk_bytes a, wk_bytes b);

/* Whether `len` bytes are valid UTF-8 (Rust's String::from_utf8). */
bool wk_utf8_valid(const void *p, size_t len);

/* Reads the texts of a small JSON object that came from a stranger: out[i] is the value of the
 * member keys[i], or {NULL, 0} if there is none or it is no string. False for what is not one
 * JSON object, and for what two readers could take differently: a key twice, half a surrogate
 * pair, bytes that are not UTF-8, nesting past 16, more than 64 members. The rules are those of
 * the Rust SDK's reader (crates/wasmkeep-sdk/src/json.rs). The texts are in *memory: free it, in
 * both cases. A text may hold a NUL. */
bool wk_json_texts(const void *text, size_t len, const char *const *keys, size_t count, wk_bytes *out, char **memory);

/* ------------------------------------------------------------------ kv */

/* "any", "absent" or the version in decimal, into `out` (room for 21). */
const char *wk_kv_expect_encode(wk_kv_expect expect, char out[21]);
/* The inverse (Rust's u64::from_str for a version: digits, an optional
 * leading '+'); false if malformed. */
bool wk_kv_expect_decode(const char *s, wk_kv_expect *out);

void wk_kv_encode_entry(wk_writer *w, const wk_kv_entry *entry);
/* False if malformed or bytes are left over; *out is then untouched. */
bool wk_kv_decode_entry(const void *p, size_t len, wk_kv_entry *out);

void wk_kv_encode_keys(wk_writer *w, const wk_bytes *keys, size_t count);
/* Appends the decoded keys to *out (copies); false if malformed. */
bool wk_kv_decode_keys(const void *p, size_t len, wk_kv_keys *out);

/* Sorts keys in byte order and keeps the first `limit` (freeing the
 * rest): the merge of every shard's page. */
void wk_kv_merge_keys(wk_kv_keys *keys, uint32_t limit);

/* A bounded map of recent reads, keyed by bytes: at most `capacity`
 * entries and `budget` bytes, each entry counting its key plus its value.
 * When an insert would pass either bound, expired entries go first, then
 * everything: simple, and a full cache is refilled by the next reads. */
typedef struct wk_kv_cache wk_kv_cache;
wk_kv_cache *wk_kv_cache_new(size_t capacity, size_t budget);
void wk_kv_cache_free(wk_kv_cache *cache);
size_t wk_kv_cache_size(const wk_kv_cache *cache);
/* The bytes the entries count against the budget. */
size_t wk_kv_cache_bytes(const wk_kv_cache *cache);
/* -1 on a miss (absent or read `max_age` ago or more), 0 for a cached
 * absence (or an entry that expired since), 1 with a copy in *out. */
int wk_kv_cache_get(const wk_kv_cache *cache, const void *key, size_t len, uint64_t now, uint64_t max_age,
                    wk_kv_entry *out);
/* Remembers `entry` (NULL: the key is absent) as read at `now`. An entry
 * larger than the whole budget is not kept, and the key's older entry is
 * dropped. */
void wk_kv_cache_insert(wk_kv_cache *cache, const void *key, size_t len, uint64_t now, const wk_kv_entry *entry);
void wk_kv_cache_remove(wk_kv_cache *cache, const void *key, size_t len);

/* --------------------------------------------------------------- queue */

void wk_queue_encode_messages(wk_writer *w, const wk_queue_message *items, size_t count);
bool wk_queue_decode_messages(const void *p, size_t len, wk_queue_messages *out);

/* UINT64_MAX in the delay slot means "the queue's backoff". */
void wk_queue_encode_settlements(wk_writer *w, const wk_queue_settlement *items, size_t count);
/* Decoded settlements: free `*items`. */
bool wk_queue_decode_settlements(const void *p, size_t len, wk_queue_settlement **items, size_t *count);

void wk_queue_encode_counts(wk_writer *w, const uint64_t *counts, size_t count);
/* Decoded counts: free `*counts`. */
bool wk_queue_decode_counts(const void *p, size_t len, uint64_t **counts, size_t *count);

void wk_queue_encode_bodies(wk_writer *w, const wk_bytes *bodies, size_t count);
/* Decoded bodies: free with wk_kv_keys_free. */
bool wk_queue_decode_bodies(const void *p, size_t len, wk_kv_keys *out);

/* The dead letters of a listing, or of a page, which also says of each whether
 * its body was left out. */
void wk_queue_encode_dead(wk_writer *w, const wk_queue_dead_letter *items, size_t count, bool page);
bool wk_queue_decode_dead(const void *p, size_t len, bool page, wk_queue_dead_letters *out);

/* ------------------------------------------------------------ workflow */
struct wk_step_reply {
  wk_writer frame;
  bool retry, invalid;
};

#define WK_STEP_HEADER "x-wasmkeep-steps"
#define WK_STEP_LIMITS "1;frame=133120;name=128;key=128;input=65536;event=4096"
bool wk_step_id(wk_bytes id);
bool wk_step_decode(wk_bytes body, wk_step *out);
bool wk_step_valid(wk_bytes body, bool saved);
void wk_step_abort_response(wk_request *req, wk_response response);

/* An instance's status, as the workflow class answers it (ADR 0019): the
 * state's name, wake_at, the waiting event names joined with '\n', 1 or 0
 * for an output, the output, the error (empty: none), the positions. */
void wk_workflow_encode_status(wk_writer *w, const wk_workflow_status *status);
/* False if malformed (*out is then untouched); free *out otherwise. As in
 * Rust, bytes after the positions are ignored. */
bool wk_workflow_decode_status(const void *p, size_t len, wk_workflow_status *out);

/* ------------------------------- the patterns (wasmkeep_patterns.c) */

void wk_directory_encode_map(wk_writer *w, const wk_directory_map *m);
/* A map as a directory answers it; false if it is not one (version, the
 * entries covering every point once, no trailing bytes). */
bool wk_directory_decode_map(const void *p, size_t len, wk_directory_map *out);

void wk_aggregate_encode_add(wk_writer *w, const wk_aggregate_amount *amounts, size_t count);
/* read's answer for `asked` series into out (room for asked). */
bool wk_aggregate_decode_read(const void *p, size_t len, size_t asked, wk_aggregate_total *out);
bool wk_aggregate_decode_list(const void *p, size_t len, uint32_t limit, wk_aggregate_page *out);
bool wk_aggregate_decode_stats(const void *p, size_t len, wk_aggregate_stats *out);

/* start's request: split `span` at `at`, or (merge) give it to its left
 * neighbour (keep_right: its right one). */
void wk_shard_encode_ask(wk_writer *w, wk_shard_span span, bool merge, uint64_t at, bool keep_right);
bool wk_shard_decode_keeper_status(const void *p, size_t len, wk_shard_keeper_status *out);
bool wk_shard_decode_status(const void *p, size_t len, wk_shard_status *out);
bool wk_shard_decode_view(const void *p, size_t len, wk_shard_view *out);
bool wk_shard_decode_auto_status(const void *p, size_t len, wk_shard_auto_status *out);
void wk_shard_encode_auto(wk_writer *w, const wk_shard_policy *p /* NULL: off */);
/* The bodies of the calls to a map's operator, and its answer. */
void wk_map_encode_check(wk_writer *w, const wk_shard_names *n, const uint64_t *highest);
void wk_map_encode_repair(wk_writer *w, const wk_shard_names *n, uint64_t highest, wk_bytes accept, wk_bytes again);
void wk_map_encode_clear(wk_writer *w, const wk_shard_names *n, uint64_t highest, uint64_t shard, uint64_t lo,
                         const wk_map_drop *drop);
bool wk_map_decode_answer(const void *p, size_t len, wk_map_answer *out);
/* What a call to an operator that is not there says, into out (size bytes). */
const char *wk_map_no_operator(const wk_shard_names *n, char *out, size_t size);

/* A mapped shard's entry (version, expiry, value; trailing bytes
 * ignored), copied into *out. */
bool wk_kv_map_decode_entry(const void *p, size_t len, wk_kv_entry *out);
/* A mapped shard's listing: its served ranges (*spans, malloc'd), then its
 * keys (appended to *keys). */
bool wk_kv_map_decode_listing(const void *p, size_t len, wk_shard_span **spans, size_t *span_count,
                              wk_kv_keys *keys);

/* The leaf p routes to (into leaf, WK_SHARD_ADDRESS_LEN), and where the
 * next leaf's range starts in the map the route reads (0 after the last
 * entry). */
bool wk_aggregate_leaf_at(const wk_aggregate *a, uint64_t p, char *leaf, uint64_t *next_point,
                          wk_aggregate_error *err);
/* The leaf an add tries once after `first` did not run it (into out);
 * false when there is none (one leaf, or it cannot be found). */
bool wk_aggregate_next_leaf(const wk_aggregate *a, uint64_t p, const char *first, uint64_t next_point, char *out);

/* The next step of a boundary move: done, a split of the entry at lo at
 * at, or a merge that gives the entry at lo to a neighbour. */
typedef struct wk_shard_boundary_step {
  bool done, merge;
  uint64_t lo, at;
  bool keep_right;
} wk_shard_boundary_step;
/* From the map and the keeper's last change (its source and target, NULL
 * if none). */
bool wk_shard_next_boundary_step(const wk_directory_map *m, const char *last_source, const char *last_target,
                                 uint64_t lo, uint64_t at, wk_shard_boundary_step *out, wk_shard_error *err);

/* ---------------------- a database kept by one actor (wasmkeep_db.c) */

/* The request body for `statements`. */
void wk_db_encode_request(wk_writer *w, const wk_db_statement *statements, size_t count);
/* What a database's answer to `statements` says: wk_db_batch's results. Sets
 * only what err (not NULL) has for the kind. */
bool wk_db_decode_reply(uint16_t status, wk_bytes body, const wk_db_statement *statements, size_t count,
                        wk_db_outcome *out, wk_db_error *err);

/* ------------------------------------------- shared by the clients */

/* Why the last call to `address` failed, into `out`, worded as the Rust
 * SDK's wire::call. Defined in wasmkeep_kv.c: it reads the host's last
 * error, so it is not part of the pure code above. */
void wk_call_failure(char *out, size_t size, const char *address);
/* Whether the host marked an answer as one of unknown outcome: any
 * `x-wasmkeep-outcome` header (in any case) whose value is `unknown`. The
 * host made such an answer itself, for a request that may have run. */
bool wk_outcome_unknown(const wk_call_response *r);
/* Pre-write rejections for queues and KV after wk_call_known. */
static inline bool wk_write_rejected(uint16_t status) {
  return status == 400 || status == 403 || status == 404 || status == 405 || status == 413 || status == 501 ||
         status == 503;
}
/* wk_call_with_headers, for the clients: true with the callee's own answer,
 * or the host's for a request that did not run. False, with why in `failure`,
 * when the call failed, and for an answer of unknown outcome: that is a call
 * that failed, not the callee's refusal. */
bool wk_call_known(const char *address, const char *method, const char *path, const wk_header *headers, size_t count,
                   const void *body, size_t len, wk_call_response *out, char *failure, size_t size);
/* The same for one result of wk_call_many to `address`. */
bool wk_call_result_known(const char *address, const wk_call_result *result, char *failure, size_t size);

/* ------------------------------------------------ a front's rooms, decided */

/* What wk_rooms_serve looks at in a request; NULL for a header that is not there. */
typedef struct wk_serve_facts {
  const char *method;
  const char *target;  /* path and query */
  const char *upgrade; /* what the host says that it opens (x-wasmkeep-upgrade) */
  const char *origin;
  const char *host;
  bool https; /* the front's own scheme, as the proxy says */
  const char *content;
} wk_serve_facts;

typedef enum wk_serve_op { WK_SERVE_JOIN, WK_SERVE_HISTORY, WK_SERVE_PUBLISH } wk_serve_op;

typedef struct wk_serve_decision {
  enum {
    WK_SERVE_ELSE,      /* not for a room */
    WK_SERVE_STATUS,    /* answered with status and why */
    WK_SERVE_PREFLIGHT, /* the browser's question before the page's request, of method */
    WK_SERVE_ASK        /* the room is asked: what follows */
  } what;
  uint16_t status;
  const char *why;
  const char *method;
  wk_serve_op op;
  char room[65];
  char *name; /* a copy: wk_serve_decision_free */
  bool has_after;
  wk_room_position after;
  uint32_t limit;
  bool shared; /* a page of another, allowed site reads the answer */
} wk_serve_decision;

/* All that wk_rooms_serve decides (crates/wasmkeep-sdk/src/broadcast/serve-vectors.txt). `req` is
 * for rooms->who alone, which is asked once at most. */
wk_serve_decision wk_serve_decide(const wk_rooms *rooms, const wk_serve_facts *facts, wk_request *req);
void wk_serve_decision_free(wk_serve_decision *d);
/* The id and the text of a publish. Free *memory, in both cases. */
bool wk_serve_message(wk_bytes sent, wk_bytes *id, wk_bytes *text, char **memory);

#ifdef __cplusplus
}
#endif

#endif
