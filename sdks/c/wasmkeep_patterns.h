/* The scaling patterns' callers, for C: a directory's lookups (ADR 0040),
 * the aggregation tree's client (ADR 0047), the key-value API on a
 * sharded map and the map's admin (ADR 0049), and a big room's client
 * (ADR 0040). wasmkeep.h includes this
 * header; the code is in wasmkeep_patterns.c.
 *
 *   static wk_kv_map users;
 *   static wk_shard_admin admin;
 *   static wk_aggregate views;
 *
 *   void wk_init(void) {
 *     users = wk_kv_map_client("kv", "users");      // route: the directory
 *     wk_kv_map_route_shape(&users, 4);              // or: guess the shard setup(4) gave
 *     admin = wk_shard_admin_of("kv", "users");
 *     views = wk_aggregate_client("views");
 *     wk_aggregate_route_leaves(&views, 8);
 *   }
 *
 *   uint64_t version, have;
 *   wk_kv_error err;
 *   if (!wk_kv_map_put(&users, wk_str("user:42"), wk_str("Ada"), &version, &err)) ...
 *   wk_shard_error serr;
 *   wk_shard_admin_setup(&admin, 4, &have, &serr);
 *   wk_aggregate_amount hit[] = {{"total", 1}, {"page:home", 1}};
 *   wk_aggregate_error aerr;
 *   wk_aggregate_add(&views, wk_str(client_ip), hit, 2, &aerr);
 *
 * The node classes (leaf, sum, shard, keeper, directory) are Rust or
 * TypeScript: deploy them as internal classes. These callers speak their
 * `v1` wire (`/wasmkeep-directory/v1/`, `/wasmkeep-aggregate/v1/`,
 * `/wasmkeep-shard/v1/`) over actors.call, byte for byte as every other
 * SDK, and pass the shared vectors (conformance/patterns).
 *
 * Conventions are the kv client's (wasmkeep_kv.h): keys and values are
 * wk_bytes, names and series NUL-terminated strings (borrowed by the
 * clients: keep them alive), every call takes an optional error (NULL to
 * ignore it) and returns false (or -1) on failure, and what holds memory
 * has a _free function. The clients are plain values (except wk_kv_map,
 * below) but not thread-safe; an actor runs one event at a time. */
#ifndef WASMKEEP_PATTERNS_H
#define WASMKEEP_PATTERNS_H

#include "wasmkeep_kv.h"

#ifdef __cplusplus
extern "C" {
#endif

/* -------------------------------------------------------------- directory */

#define WK_DIRECTORY_PREFIX "/wasmkeep-directory/v1/"
/* The most entries a map holds. */
#define WK_DIRECTORY_MAX_ENTRIES 4096
/* The most bytes of an entry's metadata. */
#define WK_DIRECTORY_MAX_META 1024

/* The key's point: FNV-1a 64 of its bytes, then a 64-bit finalizer, the
 * same in every SDK. Both patterns route by it. */
uint64_t wk_directory_point(wk_bytes key);

/* One range of a map: the points from lo up to hi (exclusive), or to the
 * end of the points (2^64) when unbounded (then hi is 0). */
typedef struct wk_directory_entry {
  uint64_t lo;
  uint64_t hi;
  bool unbounded;
  /* The actor that takes the range (`class/name`), NUL-terminated. */
  const char *target;
  /* The map version that last changed the entry. */
  uint64_t version;
  wk_bytes meta;
} wk_directory_entry;

bool wk_directory_entry_contains(const wk_directory_entry *e, uint64_t p);

/* A directory's map: its version and its entries in lo order, which cover
 * every point once. Free with wk_directory_map_free. */
typedef struct wk_directory_map {
  uint64_t version;
  wk_directory_entry *entries;
  size_t count;
  void *mem_; /* private */
} wk_directory_map;
void wk_directory_map_free(wk_directory_map *m);
/* A copy that owns its strings (free it). */
wk_directory_map wk_directory_map_copy(const wk_directory_map *m);
/* The entry p falls in; NULL if none does (a map that does not cover every
 * point, which a decoded map never is). */
const wk_directory_entry *wk_directory_map_lookup(const wk_directory_map *m, uint64_t p);

/* A directory's refusal, or an answer this SDK cannot read (status 400):
 * 400 an invalid request or reply, 403 not the owner, 404 no map, 409 a
 * version conflict (version: the map's), or the call failed (status 0). */
typedef struct wk_directory_error {
  uint16_t status;
  uint64_t version;
  char message[512];
} wk_directory_error;

/* Reaches one directory actor (`class/name`, borrowed). No lookup cache. */
typedef struct wk_directory {
  const char *address;
} wk_directory;
wk_directory wk_directory_client(const char *address);

/* The whole map. Free *out. */
bool wk_directory_entries(const wk_directory *d, wk_directory_map *out, wk_directory_error *err);
/* The entry p falls in, as a map of that one entry whose version is the
 * map's. Free *out. */
bool wk_directory_lookup(const wk_directory *d, uint64_t p, wk_directory_map *out, wk_directory_error *err);

/* ------------------------------------------------------------------- room */

/* The client of a big room (ADR 0040): one ordered stream for more sockets than
 * one actor holds. The room, its pusher, edges, relays and directory are classes
 * in Rust or TypeScript; this publishes into a room and reads its history. A
 * browser joins through a front, which is Rust or TypeScript.
 *
 *   wk_room lobby = wk_room_client("room/lobby");
 *   // Keyed by the caller's request: published again after a failure, it is
 *   // kept once.
 *   wk_room_publish_message m = {.body = wk_str("hello"), .id = wk_str(key), .has_id = true};
 *   wk_room_position at;
 *   wk_room_error err;
 *   if (!wk_room_publish(&lobby, &m, 1, &at, &err)) return wk_reply(503, "%s\n", err.message);
 */

/* A place in the ordered stream: its epoch and its number. */
typedef struct wk_room_position {
  uint64_t e, n;
} wk_room_position;

/* An epoch and the number before its first. */
typedef struct wk_room_epoch {
  uint64_t e, base;
} wk_room_epoch;

/* The room refused (`status`: 400 an invalid request, 503 it could not); with
 * status 0 its answer cannot be read (`called`), or the call got no answer. */
typedef struct wk_room_error {
  uint16_t status;
  bool called;
  char message[512];
} wk_room_error;

/* Reaches one room (`class/name`, borrowed). `pusher` (borrowed) is its pusher's
 * address; NULL: the class `pusher` with the room's name (`room/lobby` has
 * `pusher/lobby`). Authorize what you publish first: the room takes it as it is.
 * Never call it from an edge or a relay. */
typedef struct wk_room {
  const char *address, *pusher;
} wk_room;
wk_room wk_room_client(const char *address);

/* A message to publish: UTF-8, at most 64 KiB, and an id of at most 64 bytes. A
 * room that still holds a message with this id keeps that one, and answers its
 * position. */
typedef struct wk_room_publish_message {
  wk_bytes body, id;
  bool has_id;
} wk_room_publish_message;

/* Publishes 1 to 64 messages (at most 256 KiB in all), in order and together;
 * out[i] is the position of messages[i]. After a failure they may be published:
 * only messages with an id can be published again and be kept once. */
bool wk_room_publish(const wk_room *room, const wk_room_publish_message *messages, size_t count, wk_room_position *out,
                     wk_room_error *err);

/* A message of the room; `at` is when it was published (ms since the Unix
 * epoch). Its strings are NUL-terminated and live until the page is freed. */
typedef struct wk_room_message {
  wk_room_position position;
  uint64_t at;
  bool has_id;
  wk_bytes id, body;
} wk_room_message;

/* A page of the room's messages. Free with wk_room_history_free. */
typedef struct wk_room_history_page {
  wk_room_position head; /* the room's last position */
  bool has_lost;         /* numbers of the reader's epoch above lost.base were lost */
  wk_room_epoch lost;
  bool has_reset; /* the room no longer holds all after the reader's position: the page starts here, at the oldest */
  wk_room_position reset;
  bool more; /* there is more after this page */
  wk_room_message *messages;
  size_t count;
  void *mem_; /* private */
} wk_room_history_page;
void wk_room_history_free(wk_room_history_page *h);

/* The messages after `after` ({1, 0}: from the first), or the `last` ones (with
 * `after` NULL; -1: none asked): at most `limit` (1 to 2,000) and 256 KiB. With
 * neither, the room's head and no message. */
bool wk_room_history(const wk_room *room, const wk_room_position *after, uint32_t limit, int64_t last,
                     wk_room_history_page *out, wk_room_error *err);

/* The page after a position (NULL: the head alone) as the JSON that
 * `@wasmkeep/sdk/room-client` reads in a browser, in out->body, to answer unread:
 * the room renders it, at most `limit` messages, 256, and about 64 KiB of bodies.
 * Free with wk_call_response_free. */
bool wk_room_history_json(const wk_room *room, const wk_room_position *after, uint32_t limit, wk_call_response *out,
                          wk_room_error *err);

/* -------------------------------------------------------------- aggregate */

#define WK_AGGREGATE_PREFIX "/wasmkeep-aggregate/v1/"
/* The most leaves a tree has. */
#define WK_AGGREGATE_MAX_LEAVES 4096
/* The most amounts one add carries. */
#define WK_AGGREGATE_MAX_AMOUNTS 64
/* The most series one read asks for. */
#define WK_AGGREGATE_MAX_READ 1024

typedef enum wk_aggregate_error_kind {
  WK_AGGREGATE_OK = 0,
  /* The request or the reply is not valid (a bad name, series or count; a
   * reply that does not decode). */
  WK_AGGREGATE_INVALID,
  /* The node refused the caller. */
  WK_AGGREGATE_FORBIDDEN,
  /* A setup to fewer leaves than the tree has. */
  WK_AGGREGATE_CONFLICT,
  /* The leaf's series are full (and the next leaf's, for an add). */
  WK_AGGREGATE_FULL,
  /* The call failed, or the node answered another status: the outcome of
   * an add is then not known (it may have been counted). */
  WK_AGGREGATE_CALL,
} wk_aggregate_error_kind;

typedef struct wk_aggregate_error {
  wk_aggregate_error_kind kind;
  char message[512];
} wk_aggregate_error;

/* One series' signed amount in an add. */
typedef struct wk_aggregate_amount {
  const char *series;
  int64_t amount;
} wk_aggregate_amount;

/* A series' add count and signed sum, each saturating; present false for
 * a series never seen. */
typedef struct wk_aggregate_total {
  bool present;
  uint64_t count;
  int64_t sum;
} wk_aggregate_total;

typedef enum wk_aggregate_route_kind {
  /* Leaf `(point * leaves) >> 64` of `leaves`, with no call. */
  WK_AGGREGATE_ROUTE_LEAVES = 0,
  /* The leaf a copy of the tree's map names, with no call. */
  WK_AGGREGATE_ROUTE_SNAPSHOT,
  /* Ask the tree's directory for each add's leaf: one more call per add. */
  WK_AGGREGATE_ROUTE_DIRECTORY,
} wk_aggregate_route_kind;

/* Reaches one tree. The route decides only how evenly the leaves are
 * loaded, never what is counted. An add that the leaf provably never ran
 * (its queue was full, or it refused the add before writing it) goes to
 * the next leaf, once; an add that may have run is never sent again. */
typedef struct wk_aggregate {
  const char *tree; /* a-z, 0-9, _, -, at most 48 */
  const char *leaf_class, *sum_class, *directory_class;
  wk_aggregate_route_kind route;
  uint32_t leaves;                    /* for WK_AGGREGATE_ROUTE_LEAVES */
  const wk_directory_map *snapshot;   /* for WK_AGGREGATE_ROUTE_SNAPSHOT, borrowed */
} wk_aggregate;

/* The tree `tree`, the classes `leaf`, `sum` and `directory`, the route
 * Leaves(1). */
wk_aggregate wk_aggregate_client(const char *tree);
/* Sets the node classes (every participant must agree). */
void wk_aggregate_with_classes(wk_aggregate *a, const char *leaf_class, const char *sum_class,
                               const char *directory_class);
/* Leaves(n): a power of two spreads best; n must be the count setup gave,
 * or fewer. */
void wk_aggregate_route_leaves(wk_aggregate *a, uint32_t n);
/* Snapshot(m): m is borrowed, keep it alive. */
void wk_aggregate_route_snapshot(wk_aggregate *a, const wk_directory_map *m);
void wk_aggregate_route_directory(wk_aggregate *a);

/* The leaf Leaves(n) picks for a point: `(point * n) >> 64`; -1 if n is
 * not 1 to WK_AGGREGATE_MAX_LEAVES. */
int wk_aggregate_leaf_for(uint64_t point, uint32_t n);

/* Adds each amount once to the leaf `key` routes to (1 to 64 amounts). */
bool wk_aggregate_add(const wk_aggregate *a, wk_bytes key, const wk_aggregate_amount *amounts, size_t count,
                      wk_aggregate_error *err);
/* wk_aggregate_add, answered once the bucket holds the add (and every
 * earlier add of that leaf). */
bool wk_aggregate_add_durable(const wk_aggregate *a, wk_bytes key, const wk_aggregate_amount *amounts, size_t count,
                              wk_aggregate_error *err);
/* Grows the tree to `leaves` leaves (once, or to grow it); fewer than the
 * tree has is WK_AGGREGATE_CONFLICT. */
bool wk_aggregate_setup(const wk_aggregate *a, uint32_t leaves, wk_aggregate_error *err);
/* The root's totals of each series asked (at most 1,024) into out (room
 * for `count`), late by a flush or two. */
bool wk_aggregate_read(const wk_aggregate *a, const char *const *series, size_t count, wk_aggregate_total *out,
                       wk_aggregate_error *err);

/* A page of series and their totals, in byte order. Free with
 * wk_aggregate_page_free. */
typedef struct wk_aggregate_page {
  const char **series;
  wk_aggregate_total *totals;
  size_t count;
  /* Another page follows: ask again after the last series. */
  bool more;
  void *mem_; /* private */
} wk_aggregate_page;
void wk_aggregate_page_free(wk_aggregate_page *p);

/* The series starting with prefix, in byte order, after `after` (NULL:
 * from the start), at most `limit` (1 to 1,024). */
bool wk_aggregate_list(const wk_aggregate *a, const char *prefix, const char *after, uint32_t limit,
                       wk_aggregate_page *out, wk_aggregate_error *err);

/* A node's own counters (the root's). */
typedef struct wk_aggregate_stats {
  uint64_t children, batches_applied, repeats_skipped, gaps, batches_missed, saturations, unconfirmed, series,
      wanted, reached;
} wk_aggregate_stats;
/* The root's own counters, not collected from descendants. */
bool wk_aggregate_get_stats(const wk_aggregate *a, wk_aggregate_stats *out, wk_aggregate_error *err);

/* ------------------------------------------------------------------ shard */

#define WK_SHARD_PREFIX "/wasmkeep-shard/v1/"
/* The request header with which a caller asks a shard to name, in a `409
 * moved`, the shard the range went to. */
#define WK_SHARD_HINT_HEADER "x-wasmkeep-shard-hint"
/* The header of an answer about a key: the map version of the range that
 * served it. */
#define WK_SHARD_VERSION_HEADER "wasmkeep-shard-version"
/* The most entries a map has. */
#define WK_SHARD_MAX_SHAPE WK_DIRECTORY_MAX_ENTRIES
/* How long a key request waits out refusals by default. */
#define WK_SHARD_RETRY_FOR_MS 10000
/* The most shards wk_shard_admin_check visits. */
#define WK_SHARD_MAX_CHECKED 65535
/* Room for any address these functions write (a shard, the keeper, the
 * directory), NUL included. */
#define WK_SHARD_ADDRESS_LEN 400

typedef enum wk_shard_error_kind {
  WK_SHARD_OK = 0,
  /* The key's range stayed closed (moving) for the whole retry time. */
  WK_SHARD_CLOSED,
  /* Setup or a boundary move did not finish in its time; run it again. */
  WK_SHARD_NOT_BUILT,
  /* A change is in progress. */
  WK_SHARD_BUSY,
  /* The map or the shard refused the request (not set up, a stale
   * request, no entry at that lo, a change's refusal). */
  WK_SHARD_REFUSED,
  /* The actor refused the caller. */
  WK_SHARD_FORBIDDEN,
  /* The request was made before with other arguments. */
  WK_SHARD_CONFLICT,
  /* The request or the reply is not valid. */
  WK_SHARD_INVALID,
  /* The actor's database failed. */
  WK_SHARD_STORAGE,
  /* The call failed, or the actor answered another status. */
  WK_SHARD_CALL,
} wk_shard_error_kind;

/* The kind's name as the shared vectors write it ("closed", "not-built",
 * ...). */
const char *wk_shard_kind_name(wk_shard_error_kind kind);

typedef struct wk_shard_error {
  wk_shard_error_kind kind;
  char message[512];
} wk_shard_error;

/* The error of an admin call's answer other than 200. */
void wk_shard_answer_error(uint16_t status, wk_bytes body, wk_shard_error *err);

/* A map's actors: the keeper `<class>/<map>`, the shards
 * `<class>/<map>.<n>`, the directory `<directory class>/shard:<map>`
 * (strings borrowed). */
typedef struct wk_shard_names {
  const char *class_name, *map, *directory_class;
} wk_shard_names;
/* The names of `map` (a-z, 0-9, _, -, at most 48) of the shard class
 * `class_name`, with the directory class `directory`. */
wk_shard_names wk_shard_names_of(const char *class_name, const char *map);
/* The map is a-z, 0-9, _, - (at most 48); the classes have no `/` or
 * control characters. */
bool wk_shard_names_valid(const wk_shard_names *n);
/* The addresses, into out (WK_SHARD_ADDRESS_LEN), returned. */
const char *wk_shard_address(const wk_shard_names *n, uint64_t shard, char *out);
const char *wk_shard_keeper_address(const wk_shard_names *n, char *out);
const char *wk_shard_directory_address(const wk_shard_names *n, char *out);
/* The number of this map's shard at `address`; false if it is not one (a
 * canonical decimal, at most 2^63 - 1). */
bool wk_shard_number(const wk_shard_names *n, const char *address, size_t len, uint64_t *out);

/* A range `[lo, hi)`, or `[lo, 2^64)` when unbounded. */
typedef struct wk_shard_span {
  uint64_t lo, hi;
  bool unbounded;
} wk_shard_span;
/* "lo-hi" in hex, "max" for 2^64, into out (room for 34), returned. */
const char *wk_shard_span_format(wk_shard_span s, char *out);

/* A shard's refusal of a key: moved (the key is not its; read the map) or,
 * when not moved, closed (its range is moving; wait delay_ms). */
typedef struct wk_shard_refusal {
  bool moved;
  uint64_t version;  /* the shard's map version, for moved */
  wk_bytes hint;     /* the shard the range went to (advice), empty if none; points into the body */
  uint64_t delay_ms; /* for closed */
} wk_shard_refusal;
/* Reads a refusal from a shard's answer; false if it is not one (a 409 or
 * 503 without the shard's tag is the request's own answer). */
bool wk_shard_parse_refusal(uint16_t status, const void *body, size_t len, wk_shard_refusal *out);
/* Whether a caller goes to the shard a `409 moved` from refused_by names:
 * another shard of the same map. */
bool wk_shard_follows_hint(const wk_shard_names *n, const char *refused_by, wk_bytes hint);

/* The shard the route Shape(n) picks for a point: the shard setup(n) gives
 * it; false if n is not 1 to WK_SHARD_MAX_SHAPE. */
bool wk_shard_shape_shard(uint64_t n, uint64_t p, uint64_t *out);
/* The split setup makes next: the widest entry of at least two points (the
 * lowest of equals), cut in its middle; false when none can be cut. */
bool wk_shard_widest_cut(const wk_directory_map *m, uint64_t *lo, uint64_t *at);

/* What the refusal loop and the admin read and wait with: the clock, a
 * sleep, randomness for the jitter, and the map's directory. A NULL
 * function is the live one (wk_now_ms, nanosleep, a xorshift, the
 * directory actor). For tests. */
typedef struct wk_shard_io {
  uint64_t (*now_ms)(void *ctx);
  void (*sleep_ms)(void *ctx, uint64_t ms);
  uint64_t (*random)(void *ctx);
  /* The entry p falls in, as a one-entry map whose version is the map's. */
  bool (*lookup)(void *ctx, uint64_t p, wk_directory_map *out, wk_shard_error *err);
  bool (*entries)(void *ctx, wk_directory_map *out, wk_shard_error *err);
  void *ctx;
} wk_shard_io;

/* ------------------------------------------------- the mapped key-value API */

typedef enum wk_shard_route_kind {
  /* Ask the directory for each key's shard (the default). */
  WK_SHARD_ROUTE_DIRECTORY = 0,
  /* Guess the shard setup(n) gave the key, with no call. */
  WK_SHARD_ROUTE_SHAPE,
  /* A copy of the map, refreshed when a shard says the map moved past it. */
  WK_SHARD_ROUTE_SNAPSHOT,
} wk_shard_route_kind;

/* The key-value API on a sharded map: keys spread over the shards of a map
 * that wk_shard_admin splits and merges while the app writes. A shard
 * checks every key against its own ranges; its refusal (moved, closed) was
 * not run, so the client reads the map and sends the request again, for at
 * most retry_for_ms, then reports WK_KV_CLOSED. A failed call or any other
 * answer is the request's: a write that may have run is never sent again.
 * No read cache.
 *
 * Ownership: a snapshot route owns its map (an allocation), so a client is
 * single-owner, not a plain value: do not copy it by assignment (the copies
 * would share, refresh and free one allocation). Use wk_kv_map_copy for a
 * second client, and call wk_kv_map_free on each client when done. Changing
 * the route frees the snapshot the old route held. */
typedef struct wk_kv_map {
  wk_shard_names names;
  wk_shard_route_kind route;
  uint64_t shape;               /* for WK_SHARD_ROUTE_SHAPE */
  wk_directory_map snapshot;    /* for WK_SHARD_ROUTE_SNAPSHOT: owned, updated */
  bool has_snapshot;
  uint64_t retry_for_ms;
  const wk_shard_io *io;        /* NULL: live */
  /* Read them through wk_kv_map_last_answered: `answered` is deprecated as a
   * public field, and goes in 0.21. */
  char answered[WK_SHARD_ADDRESS_LEN];
  bool has_answered_version;
  uint64_t answered_version;
} wk_kv_map;

/* Which shard answered a map client's last key request (get, a write or a
 * delete), and under which map version: for a log that checks that no two shards
 * answered one key under one version. */
typedef struct wk_kv_answered {
  const char *shard;   /* `class/name`, until the client's next request; NULL if no
                        * shard's answer came. A conflict is an answer. */
  bool has_version;    /* false from a shard before 0.16.1 */
  uint64_t version;    /* of the map, for the range it answered from */
} wk_kv_answered;
wk_kv_answered wk_kv_map_last_answered(const wk_kv_map *m);

/* The map `map` of the shard class `class_name`, the directory class
 * `directory`, the route Directory, a retry time of 10 s. */
wk_kv_map wk_kv_map_client(const char *class_name, const char *map);
void wk_kv_map_route_shape(wk_kv_map *m, uint64_t n);
/* Copies `map`. */
void wk_kv_map_route_snapshot(wk_kv_map *m, const wk_directory_map *map);
void wk_kv_map_route_directory(wk_kv_map *m);
/* An independent copy (a snapshot route's map is copied deeply); free both. */
wk_kv_map wk_kv_map_copy(const wk_kv_map *m);
/* Frees what the client owns (a snapshot route's map); the client stays usable. */
void wk_kv_map_free(wk_kv_map *m);

/* As the kv client's: 1 and *entry (free it), 0 absent, -1 failed. */
int wk_kv_map_get(wk_kv_map *m, wk_bytes key, wk_kv_entry *entry, wk_kv_error *err);
bool wk_kv_map_put(wk_kv_map *m, wk_bytes key, wk_bytes value, uint64_t *version, wk_kv_error *err);
bool wk_kv_map_put_with(wk_kv_map *m, wk_bytes key, wk_bytes value, const wk_kv_put_options *options,
                        uint64_t *version, wk_kv_error *err);
/* Stores value only if key is at *expected (NULL: absent). */
bool wk_kv_map_compare_and_set(wk_kv_map *m, wk_bytes key, const uint64_t *expected, wk_bytes value,
                               uint64_t *version, wk_kv_error *err);
bool wk_kv_map_delete(wk_kv_map *m, wk_bytes key, bool *removed, wk_kv_error *err);
bool wk_kv_map_delete_if(wk_kv_map *m, wk_bytes key, uint64_t version, bool *removed, wk_kv_error *err);
/* Up to `limit` keys starting with prefix, in byte order, after *after
 * (NULL: from the start). Asks every shard the map names, 16 at once, and is accepted
 * only when their served ranges cover the map exactly once: while a range
 * moves it waits and asks again, up to the retry time, then WK_KV_CLOSED.
 * Not a snapshot across shards. Free *out with wk_kv_keys_free. */
bool wk_kv_map_list(wk_kv_map *m, wk_bytes prefix, const wk_bytes *after, uint32_t limit, wk_kv_keys *out,
                    wk_kv_error *err);

/* ------------------------------------------------------------ shard admin */

/* A change the keeper granted. */
typedef struct wk_shard_granted {
  uint64_t op;
  const char *source, *target, *state;
  uint64_t begun;
  bool has_ended;
  uint64_t ended;
} wk_shard_granted;

/* The keeper's view: the change in progress, the last op it ended, the
 * last 64 changes. Free with wk_shard_keeper_status_free. */
typedef struct wk_shard_keeper_status {
  bool has_current;
  wk_shard_granted current;
  uint64_t last_ended;
  wk_shard_granted *changes;
  size_t change_count;
  void *mem_;
  /* A keeper of 0.19 was put back, or its directory was, and begins no change
   * until a repair confirms it (ADR 0058). */
  bool unconfirmed;
} wk_shard_keeper_status;
void wk_shard_keeper_status_free(wk_shard_keeper_status *s);

/* A shard's change in progress, as status shows it. */
typedef struct wk_shard_change_status {
  bool source;
  bool has_op;
  uint64_t op;
  wk_bytes request;
  const char *step;
  uint64_t round;
  wk_shard_span span;
  const char *peer;
  uint64_t delta;
  bool stalled;
  uint64_t closed_ms, reopenings, pages;
} wk_shard_change_status;

/* How a request a shard was asked ended. */
typedef struct wk_shard_outcome {
  wk_bytes request;
  bool has_op;
  uint64_t op;
  const char *result;
} wk_shard_outcome;

/* A shard's status answer: its change, and its last 16 requests' outcomes.
 * Free with wk_shard_status_free. */
typedef struct wk_shard_status {
  bool has_change;
  wk_shard_change_status change;
  wk_shard_outcome *outcomes;
  size_t outcome_count;
  void *mem_;
} wk_shard_status;
void wk_shard_status_free(wk_shard_status *s);

/* One of a shard's ranges, as inspect shows it. */
typedef struct wk_shard_range_view {
  wk_shard_span span;
  /* serving, closed, incoming or aside. */
  const char *state;
  /* A reopened or cancelled range, serving once the bucket holds it. */
  bool held;
  uint64_t version;
  /* The store's rows in the range and their bytes, when it counts them. */
  bool has_rows, has_bytes;
  uint64_t rows, bytes;
} wk_shard_range_view;

/* A shard's change row, as inspect shows it. */
typedef struct wk_shard_change_view {
  bool source;
  bool has_op;
  uint64_t op;
  const char *step;
  /* split, merge, move or empty (a target's row). */
  const char *kind;
  wk_shard_span span;
  const char *peer; /* "" before the grant */
  uint64_t round, sealed;
} wk_shard_change_view;

/* What a shard shows of itself to inspect. Free with
 * wk_shard_view_free (alone; a report frees its own). */
typedef struct wk_shard_view {
  bool held; /* the hold names its map */
  uint64_t version, seen, ended;
  wk_shard_range_view *ranges;
  size_t range_count;
  bool has_change;
  wk_shard_change_view change;
  void *mem_;
} wk_shard_view;
void wk_shard_view_free(wk_shard_view *v);
/* The store's rows and bytes over every range; false if it does not count
 * them. */
bool wk_shard_view_size(const wk_shard_view *v, uint64_t *rows, uint64_t *bytes);

/* What a line of a check's report says. */
typedef enum wk_shard_line_kind {
  WK_SHARD_LINE_NO_NUMBER = 1, /* no highest shard number: the inventory is unknown */
  WK_SHARD_LINE_NO_MAP,        /* the directory did not answer */
  WK_SHARD_LINE_NO_KEEPER,     /* the keeper did not answer */
  WK_SHARD_LINE_SILENT,        /* shard `shard` did not answer */
  WK_SHARD_LINE_BEYOND,        /* the map names `target`, not a shard of 0 to the highest */
  WK_SHARD_LINE_TWO,           /* `span` is served by more than one shard (`shards`) */
  WK_SHARD_LINE_UNSERVED,      /* `span` is served by no shard and moved by no change */
  WK_SHARD_LINE_INCOMING,      /* `shard` holds `span` incoming, brought by no change */
  WK_SHARD_LINE_UNNAMED,       /* `shard` serves `span`, which the map gives to `named` */
  WK_SHARD_LINE_GRANT,         /* the keeper's grant `op` has no change on its source `target` */
  WK_SHARD_LINE_UNGRANTED,     /* `shard` has a source's change `op` the keeper does not hold */
  WK_SHARD_LINE_ORPHAN,        /* `shard` has a target's change `op` no source names */
  WK_SHARD_LINE_BEHIND,        /* `shard`, a source put back behind its change `op` */
  WK_SHARD_LINE_ASIDE,         /* `shard` set `span` aside (not unclean) */
  WK_SHARD_LINE_CHANGE,        /* `shard`'s change `op` at `step`, resumed after the hold (not unclean) */
  WK_SHARD_LINE_NOT_HELD,      /* the hold does not name `shard` (not unclean) */
  WK_SHARD_LINE_LOST,          /* `span`, which `shard`'s change `op` moved past its commit, is served by none */
  WK_SHARD_LINE_STALE,         /* `span`, past `shard`'s change `op`'s seal, served by its target from before it */
  WK_SHARD_LINE_UNCONFIRMED,   /* the keeper of 0.19 or its directory was put back: the repair of the Rust or the
                                  TypeScript SDK confirms it, this one does not */
} wk_shard_line_kind;

/* One line of a check's report; the fields its kind names are set. */
typedef struct wk_shard_line {
  wk_shard_line_kind kind;
  uint64_t shard;
  wk_shard_span span;
  const uint64_t *shards;
  size_t shard_count;
  const char *target; /* a beyond's target, a grant's source */
  const char *named;  /* the target the map names for an unnamed range ("" if none) */
  uint64_t op;
  const char *step;
  uint64_t sealed;
  bool has_rows;
  uint64_t rows;
} wk_shard_line;

/* Whether the line makes the report unclean. */
bool wk_shard_line_blocks(const wk_shard_line *l);
/* The line as report-vectors.txt writes it, into out (size bytes): cut
 * short, always NUL-terminated, when it does not fit; nothing is written
 * (not even a terminator) when size is 0. Returns out. */
const char *wk_shard_line_format(const wk_shard_line *l, char *out, size_t size);

/* What wk_shard_admin_check found (ADR 0049, section 9). Free with
 * wk_shard_report_free. */
typedef struct wk_shard_report {
  bool has_highest;
  uint64_t highest;
  wk_shard_line *lines;
  size_t line_count;
  /* Each shard of 0 to the highest, as read (NULL: silent). */
  wk_shard_view **shards;
  size_t shard_count;
  /* What was read (NULL: silent). */
  wk_shard_keeper_status *keeper;
  wk_directory_map *map;
  void *mem_;
} wk_shard_report;
void wk_shard_report_free(wk_shard_report *r);
/* Clean only when the highest shard number was given and no line blocks. */
bool wk_shard_report_clean(const wk_shard_report *r);

/* Check's analysis, a pure function of what it read (report-vectors.txt):
 * fills r->lines from r's highest, shards, keeper and map. */
void wk_shard_analyze(const wk_shard_names *n, wk_shard_report *r);

/* What a step of a repair does. */
typedef enum wk_shard_step_kind {
  WK_SHARD_STEP_RAISE = 1, /* the keeper's counters past `op` and `shard` */
  WK_SHARD_STEP_ABANDON,   /* the keeper's grant `op`, whose source has no change, ended */
  WK_SHARD_STEP_END_TARGET,/* `shard`'s open target change `op`, which no source names, ended */
  WK_SHARD_STEP_ADOPT,     /* `shard`'s source change `op` taken over (`how`) */
  WK_SHARD_STEP_ASIDE,     /* `span` set aside on `shard` (`op`: the orphan change ended with it) */
  WK_SHARD_STEP_OPEN,      /* `shard`'s sealed incoming `span` opened at `version`; change `op` ended */
  WK_SHARD_STEP_MOVE,      /* `shard` gives `span` to the shard the map names */
} wk_shard_step_kind;

typedef struct wk_shard_step {
  wk_shard_step_kind kind;
  uint64_t shard, op;
  wk_shard_span span;
  /* For an adoption: "cancel", "commit", "forget" or "forget-aside". */
  const char *how;
  uint64_t version;
} wk_shard_step;
/* The step as repair-vectors.txt writes it. */
const char *wk_shard_step_format(const wk_shard_step *s, char *out, size_t size);
/* The plan of a repair from a complete report with every shard held, a
 * pure function (repair-vectors.txt): *steps is malloc'd (free it).
 * WK_SHARD_REFUSED when the report is incomplete or a shard is not held. */
bool wk_shard_repair_plan(const wk_shard_names *n, const wk_shard_report *r, wk_shard_step **steps,
                          size_t *count, wk_shard_error *err);

/* What the repair's loop reaches (wk_shard_admin_repair's, through the
 * admin): check, a step's call, a wait (false once the repair's time is
 * out), and the plan (NULL: wk_shard_repair_plan). For tests. */
typedef struct wk_shard_repair_io {
  /* A report the loop owns (it calls wk_shard_report_free on each one it
   * does not return). */
  bool (*report)(void *ctx, wk_shard_report *out, wk_shard_error *err);
  bool (*apply)(void *ctx, const wk_shard_step *s, wk_shard_error *err);
  bool (*wait)(void *ctx);
  bool (*plan)(void *ctx, const wk_shard_names *n, const wk_shard_report *r, wk_shard_step **steps, size_t *count,
               wk_shard_error *err);
  void *ctx;
} wk_shard_repair_io;
/* The repair's loop (ADR 0049, section 9): check, the plan, its steps (one
 * move at a time, waited for), then check again, until the report is clean
 * with nothing to end (#835) or a plan repeats; *out is the last report
 * (free it). On a clean report a refused plan (a shard not held) returns
 * it; any other error is raised (#850). On false *out is empty. */
bool wk_shard_repair_run(const wk_shard_names *n, const wk_shard_repair_io *io, wk_shard_report *out,
                         wk_shard_error *err);

/* A shard's size, as status reports it (has_size false: the shard did not
 * answer, or its store does not count). */
typedef struct wk_shard_size {
  const char *shard;
  bool has_size;
  uint64_t rows, bytes;
} wk_shard_size;

/* When the keeper splits or merges a shard (ADR 0049, amendment of
 * 2026-12-18). min_shards and max_numbers 0 ask for the keeper's defaults. */
typedef struct wk_shard_policy {
  uint64_t interval_ms, split_above, merge_below, merge_after, gap_ms, max_shards, min_shards, reopen_limit,
      max_numbers;
} wk_shard_policy;
/* The ADR's default policy. */
wk_shard_policy wk_shard_default_policy(void);
/* Why the policy could flap, is out of shape or below the floors
 * wk_shard_admin_auto asks for; NULL if none. */
const char *wk_shard_policy_check(const wk_shard_policy *p);

/* The keeper's policy: state "off", "on" or "stopped" (with the reason,
 * the check line that stopped it and when), the policy, when the last
 * reading ran (0: never) and what it found. Free with
 * wk_shard_auto_status_free. */
typedef struct wk_shard_auto_status {
  const char *state, *reason, *line;
  uint64_t stopped_at;
  bool has_policy;
  wk_shard_policy policy;
  uint64_t last_at;
  const char *found;
  void *mem_;
} wk_shard_auto_status;
void wk_shard_auto_status_free(wk_shard_auto_status *s);

/* What the admin read of a map: the keeper's view, the published map, and
 * as each call reads them the keeper's policy (summary), the source's view
 * of the change in progress (source, status) and each shard's size (sizes,
 * status). Free with wk_shard_admin_status_free. */
typedef struct wk_shard_admin_status {
  wk_shard_keeper_status keeper;
  wk_directory_map map;
  bool has_auto;
  wk_shard_auto_status auto_status;
  bool has_source;
  wk_shard_status source;
  wk_shard_size *shards;
  size_t shard_count;
  void *mem_;
} wk_shard_admin_status;
void wk_shard_admin_status_free(wk_shard_admin_status *s);

/* The operator's and the app's calls on a map. Expose them only behind
 * the application's access rule. */
typedef struct wk_shard_admin {
  wk_shard_names names;
  const wk_shard_io *io; /* NULL: live */
} wk_shard_admin;
wk_shard_admin wk_shard_admin_of(const char *class_name, const char *map);

/* The map, from its directory. Free *out. */
bool wk_shard_admin_entries(const wk_shard_admin *a, wk_directory_map *out, wk_shard_error *err);
/* Sets the map up with n shards (1 to WK_SHARD_MAX_SHAPE): the keeper
 * writes the first entry, then setup splits the widest entry until the map
 * has n, waiting for each; WK_SHARD_NOT_BUILT if it did not finish in this
 * call's time (run it again). *have (may be NULL): the entry count. */
bool wk_shard_admin_setup(const wk_shard_admin *a, uint64_t n, uint64_t *have, wk_shard_error *err);
/* Starts splitting the entry at lo at `at`; *op (may be NULL): the
 * change's op once the keeper granted it. */
bool wk_shard_admin_split(const wk_shard_admin *a, uint64_t lo, uint64_t at, uint64_t *op, wk_shard_error *err);
/* Starts merging the entry at lo into its left neighbour (keep_right: the
 * merged entry is this entry's shard's). */
bool wk_shard_admin_merge(const wk_shard_admin *a, uint64_t lo, bool keep_right, uint64_t *op,
                          wk_shard_error *err);
/* Moves the boundary at the end of the entry at lo to `at`: a split and a
 * merge, waiting for each. Run again, it goes on; WK_SHARD_NOT_BUILT if it
 * did not finish in this call's time. */
bool wk_shard_admin_move_boundary(const wk_shard_admin *a, uint64_t lo, uint64_t at, wk_shard_error *err);
/* Asks the source of the change `op` (what wk_shard_admin_split or _merge
 * answered, or wk_shard_admin_get_status says) to cancel it; *cancelled (may
 * be NULL) false if it is not in progress. After an error it is not known
 * whether the change is cancelled: call it again. */
bool wk_shard_admin_cancel(const wk_shard_admin *a, uint64_t op, bool *cancelled, wk_shard_error *err);
/* Reads the keeper, the map and the keeper's policy: no call to a shard,
 * so it stays cheap to poll while the shards are loaded or copying. */
bool wk_shard_admin_summary(const wk_shard_admin *a, wk_shard_admin_status *out, wk_shard_error *err);
/* Reads the keeper, the source's view of the change in progress (one call
 * more, which can wait for one page) and the map. No size is counted. */
bool wk_shard_admin_source(const wk_shard_admin *a, wk_shard_admin_status *out, wk_shard_error *err);
/* Reads the map and the rows and bytes of each shard it names: one call per
 * shard, each a scan of its store. For an operator, not a poller. */
bool wk_shard_admin_sizes(const wk_shard_admin *a, wk_shard_admin_status *out, wk_shard_error *err);
/* Source and sizes: every shard is asked. */
bool wk_shard_admin_get_status(const wk_shard_admin *a, wk_shard_admin_status *out, wk_shard_error *err);
/* Reads, after a restore, shards 0 to *highest (NULL: the shards the map
 * names), the keeper and the directory, and reports what is wrong. Never
 * clean without highest. Reads only. Free *out. */
bool wk_shard_admin_check(const wk_shard_admin *a, const uint64_t *highest, wk_shard_report *out,
                          wk_shard_error *err);
/* Runs check and the repair's rule until the report is clean, with no
 * change left to end (#835), or nothing more can be done by it; *out is the last report (what is left in it is
 * the operator's). WK_SHARD_REFUSED without a complete report, or with a
 * shard not held unless the report is clean (then it is returned and
 * nothing changes). Free *out. */
bool wk_shard_admin_repair(const wk_shard_admin *a, uint64_t highest, wk_shard_report *out, wk_shard_error *err);
/* The keeper's policy (a keeper before 0.17 reads as off). */
bool wk_shard_admin_policy(const wk_shard_admin *a, wk_shard_auto_status *out, wk_shard_error *err);
/* Gives the map a policy; WK_SHARD_INVALID out of its bounds,
 * WK_SHARD_REFUSED when a shard reports no size or the keeper has none. */
bool wk_shard_admin_auto(const wk_shard_admin *a, const wk_shard_policy *p, wk_shard_auto_status *out,
                         wk_shard_error *err);
/* Turns the policy off. */
bool wk_shard_admin_auto_off(const wk_shard_admin *a, wk_shard_auto_status *out, wk_shard_error *err);

#ifdef __cplusplus
}
#endif

#endif
