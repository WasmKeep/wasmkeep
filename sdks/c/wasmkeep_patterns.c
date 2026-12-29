/* The scaling patterns' callers (ADR 0040, 0047, 0049): a directory's
 * lookups, the aggregation tree's client, the key-value API on a sharded
 * map and the map's admin, over wk_call_with_headers. A port of the Go
 * SDK's directory, aggregate, kv (mapped) and shard packages, with the
 * same wire, errors and decisions; see wasmkeep_patterns.h. Out of memory
 * aborts, as elsewhere in the SDK. */
#define _POSIX_C_SOURCE 200809L
#include "wasmkeep_wire.h"

#include <errno.h>
#include <inttypes.h>
#include <stdio.h>
#include <stdlib.h>
#include <strings.h>
#include <time.h>

/* ------------------------------------------------------------ memory */

/* An arena: a list of blocks, freed together. */
typedef union block {
  union block *next;
  max_align_t align;
} block;

static void *mem_alloc(void **mem, size_t n) {
  block *b = calloc(1, sizeof(block) + (n ? n : 1));
  if (!b) abort();
  b->next = *mem;
  *mem = b;
  return b + 1;
}

static void mem_free(void **mem) {
  block *b = *mem;
  while (b) {
    block *next = b->next;
    free(b);
    b = next;
  }
  *mem = NULL;
}

static char *mem_str(void **mem, const void *p, size_t len) {
  char *s = mem_alloc(mem, len + 1);
  if (len) memcpy(s, p, len);
  s[len] = 0;
  return s;
}

static void *xrealloc(void *p, size_t n) {
  void *out = realloc(p, n ? n : 1);
  if (!out) abort();
  return out;
}

/* A malloc'd, printf-formatted string. */
static char *format(const char *fmt, ...) __attribute__((format(printf, 1, 2)));
static char *format(const char *fmt, ...) {
  va_list args, copy;
  va_start(args, fmt);
  va_copy(copy, args);
  int n = vsnprintf(NULL, 0, fmt, copy);
  va_end(copy);
  char *out = xrealloc(NULL, n < 0 ? 1 : (size_t)n + 1);
  if (n < 0) out[0] = 0;
  else vsnprintf(out, (size_t)n + 1, fmt, args);
  va_end(args);
  return out;
}

static uint64_t sat_add(uint64_t a, uint64_t b) { return a + b < a ? UINT64_MAX : a + b; }
static uint64_t min64(uint64_t a, uint64_t b) { return a < b ? a : b; }
static uint64_t max64(uint64_t a, uint64_t b) { return a > b ? a : b; }

/* ------------------------------------------------------------ text */

/* Valid UTF-8 without control characters (C0, DEL, C1). */
static bool text_ok(const void *p, size_t len) {
  const uint8_t *s = p;
  if (!wk_utf8_valid(s, len)) return false;
  for (size_t i = 0; i < len; i++) {
    if (s[i] < 0x20 || s[i] == 0x7f) return false;
    if (s[i] == 0xc2 && i + 1 < len && s[i + 1] >= 0x80 && s[i + 1] <= 0x9f) return false;
  }
  return true;
}

static bool name_ok(const char *s) {
  size_t n = s ? strlen(s) : 0;
  if (n == 0 || n > 48) return false;
  for (size_t i = 0; i < n; i++) {
    char c = s[i];
    if (!((c >= 'a' && c <= 'z') || (c >= '0' && c <= '9') || c == '_' || c == '-')) return false;
  }
  return true;
}

/* ------------------------------------------------------------ reader */

/* Reads fields in order; the first one missing marks it bad. */
typedef struct rd {
  wk_reader r;
  bool bad;
  void **mem;
} rd;

static rd rd_of(const void *p, size_t len, void **mem) {
  rd r = {wk_reader_of(p, len), false, mem};
  return r;
}

static uint64_t rd_num(rd *r) {
  uint64_t v = 0;
  if (!r->bad && !wk_read_u64(&r->r, &v)) r->bad = true;
  return v;
}

static wk_bytes rd_bytes(rd *r) {
  const uint8_t *p = NULL;
  size_t n = 0;
  wk_bytes b = {"", 0};
  if (r->bad || !wk_read_bytes(&r->r, &p, &n)) {
    r->bad = true;
    return b;
  }
  b.ptr = mem_str(r->mem, p, n);
  b.len = n;
  return b;
}

/* A UTF-8 string, NUL-terminated in the arena. */
static const char *rd_text(rd *r) {
  wk_bytes b = rd_bytes(r);
  if (!r->bad && !wk_utf8_valid(b.ptr, b.len)) r->bad = true;
  return b.ptr;
}

/* An optional number written as n + 1 (0: none). */
static uint64_t rd_opt(rd *r, bool *has) {
  uint64_t n = rd_num(r);
  *has = n != 0;
  return n ? n - 1 : 0;
}

/* A range's end after its lo: (1, hi) with hi > lo, or (0, 0) for 2^64. */
static void rd_span_hi(rd *r, wk_shard_span *s) {
  uint64_t has = rd_num(r), hi = rd_num(r);
  if (has == 0 && hi == 0) {
    s->hi = 0;
    s->unbounded = true;
  } else if (has == 1 && hi > s->lo) {
    s->hi = hi;
    s->unbounded = false;
  } else {
    r->bad = true;
  }
}

static void put_hi(wk_writer *w, uint64_t hi, bool unbounded) {
  wk_write_u64(w, unbounded ? 0 : 1);
  wk_write_u64(w, unbounded ? 0 : hi);
}

/* --------------------------------------------------------------- calls */

/* One call; on failure *failure (WK 512) says why, worded as the Rust SDK's. */
static bool call(const char *address, const char *method, const char *path, const wk_header *headers, size_t count,
                 const void *body, size_t len, wk_call_response *out, char *failure, size_t size) {
  return wk_call_known(address, method, path, headers, count, body ? body : "", body ? len : 0, out, failure, size);
}

/* An answer's body without the space around it, as an error's text has it. */
static wk_bytes bare(wk_bytes body) {
  const char *p = body.ptr;
  size_t n = body.len;
  while (n && (*p == ' ' || *p == '\t' || *p == '\n' || *p == '\r')) p++, n--;
  while (n && (p[n - 1] == ' ' || p[n - 1] == '\t' || p[n - 1] == '\n' || p[n - 1] == '\r')) n--;
  return (wk_bytes){p, n};
}

/* ----------------------------------------------------------- directory */

uint64_t wk_directory_point(wk_bytes key) {
  uint64_t h = 0xcbf29ce484222325ull;
  for (size_t i = 0; i < key.len; i++) h = (h ^ (uint8_t)key.ptr[i]) * 0x100000001b3ull;
  h ^= h >> 33;
  h *= 0xff51afd7ed558ccdull;
  h ^= h >> 33;
  h *= 0xc4ceb9fe1a85ec53ull;
  return h ^ (h >> 33);
}

bool wk_directory_entry_contains(const wk_directory_entry *e, uint64_t p) {
  return e->lo <= p && (e->unbounded || p < e->hi);
}

void wk_directory_map_free(wk_directory_map *m) {
  mem_free(&m->mem_);
  memset(m, 0, sizeof *m);
}

static void copy_map_into(void **mem, wk_directory_map *out, const wk_directory_map *m) {
  out->version = m->version;
  out->count = m->count;
  out->entries = mem_alloc(mem, sizeof(wk_directory_entry) * (m->count ? m->count : 1));
  for (size_t i = 0; i < m->count; i++) {
    wk_directory_entry e = m->entries[i];
    e.target = mem_str(mem, e.target, strlen(e.target));
    e.meta.ptr = mem_str(mem, e.meta.ptr ? e.meta.ptr : "", e.meta.len);
    out->entries[i] = e;
  }
}

wk_directory_map wk_directory_map_copy(const wk_directory_map *m) {
  wk_directory_map out;
  memset(&out, 0, sizeof out);
  copy_map_into(&out.mem_, &out, m);
  return out;
}

const wk_directory_entry *wk_directory_map_lookup(const wk_directory_map *m, uint64_t p) {
  for (size_t i = 0; i < m->count; i++)
    if (wk_directory_entry_contains(&m->entries[i], p)) return &m->entries[i];
  return NULL;
}

static void directory_fail(wk_directory_error *err, uint16_t status, uint64_t version, const char *message) {
  if (!err) return;
  err->status = status;
  err->version = version;
  if (status) snprintf(err->message, sizeof err->message, "directory %u: %s", (unsigned)status, message);
  else snprintf(err->message, sizeof err->message, "%s", message);
}

static bool target_ok(const wk_bytes target, wk_bytes meta) {
  const char *slash = memchr(target.ptr, '/', target.len);
  if (!slash || slash == target.ptr || (size_t)(slash - target.ptr) == target.len - 1 || target.len > 1024 ||
      meta.len > WK_DIRECTORY_MAX_META)
    return false;
  return text_ok(target.ptr, target.len);
}

static bool read_entry(rd *r, wk_directory_entry *e) {
  e->lo = rd_num(r);
  uint64_t has = rd_num(r), upper = rd_num(r);
  if (r->bad || !((has == 0 && upper == 0) || (has == 1 && upper > e->lo))) return false;
  wk_bytes target = rd_bytes(r);
  e->version = rd_num(r);
  e->meta = rd_bytes(r);
  if (r->bad || !target_ok(target, e->meta)) return false;
  e->hi = upper;
  e->unbounded = has == 0;
  e->target = target.ptr;
  return true;
}

bool wk_directory_decode_map(const void *p, size_t len, wk_directory_map *out) {
  memset(out, 0, sizeof *out);
  void *mem = NULL;
  rd r = rd_of(p, len, &mem);
  uint64_t version = rd_num(&r), count = rd_num(&r);
  bool ok = !r.bad && count > 0 && count <= WK_DIRECTORY_MAX_ENTRIES && version > 0 && version <= INT64_MAX;
  wk_directory_entry *entries = ok ? mem_alloc(&mem, sizeof *entries * count) : NULL;
  for (uint64_t i = 0; ok && i < count; i++) ok = read_entry(&r, &entries[i]);
  ok = ok && wk_reader_empty(&r.r) && entries[0].lo == 0 && entries[count - 1].unbounded;
  for (uint64_t i = 0; ok && i < count; i++)
    if (entries[i].version == 0 || entries[i].version > version ||
        (i > 0 && (entries[i - 1].unbounded || entries[i - 1].hi != entries[i].lo)))
      ok = false;
  if (!ok) {
    mem_free(&mem);
    return false;
  }
  out->version = version;
  out->entries = entries;
  out->count = count;
  out->mem_ = mem;
  return true;
}

void wk_directory_encode_map(wk_writer *w, const wk_directory_map *m) {
  wk_write_u64(w, m->version);
  wk_write_u64(w, m->count);
  for (size_t i = 0; i < m->count; i++) {
    const wk_directory_entry *e = &m->entries[i];
    wk_write_u64(w, e->lo);
    put_hi(w, e->hi, e->unbounded);
    wk_write_bytes(w, e->target, strlen(e->target));
    wk_write_u64(w, e->version);
    wk_write_bytes(w, e->meta.ptr, e->meta.len);
  }
}

wk_directory wk_directory_client(const char *address) {
  wk_directory d = {address};
  return d;
}

/* One call to the directory; its 200 body in *r (free it). */
static bool directory_do(const wk_directory *d, const char *op, const void *body, size_t len, wk_call_response *r,
                         wk_directory_error *err) {
  char path[64], failure[512];
  snprintf(path, sizeof path, WK_DIRECTORY_PREFIX "%s", op);
  if (!call(d->address, "POST", path, NULL, 0, body, len, r, failure, sizeof failure)) {
    directory_fail(err, 0, 0, failure);
    return false;
  }
  if (r->status != 200) {
    char said[512] = "";
    uint64_t version = 0;
    if (r->status == 409) {
      wk_reader rr = wk_reader_of(r->body.ptr, r->body.len);
      wk_read_u64(&rr, &version);
    } else {
      wk_lossy(said, sizeof said, r->body.ptr, r->body.len);
    }
    directory_fail(err, r->status, version, said[0] ? said : "directory refused request");
    wk_call_response_free(r);
    return false;
  }
  return true;
}

static const char INVALID_DIRECTORY[] = "invalid directory request or reply";

bool wk_directory_entries(const wk_directory *d, wk_directory_map *out, wk_directory_error *err) {
  memset(out, 0, sizeof *out);
  wk_call_response r;
  if (!directory_do(d, "entries", NULL, 0, &r, err)) return false;
  bool ok = wk_directory_decode_map(r.body.ptr, r.body.len, out);
  wk_call_response_free(&r);
  if (!ok) directory_fail(err, 400, 0, INVALID_DIRECTORY);
  return ok;
}

bool wk_directory_decode_lookup_reply(const void *body, size_t len, wk_directory_map *out) {
  memset(out, 0, sizeof *out);
  void *mem = NULL;
  rd r = rd_of(body, len, &mem);
  wk_directory_entry *e = mem_alloc(&mem, sizeof *e);
  uint64_t version = rd_num(&r);
  if (r.bad || !read_entry(&r, e) || !wk_reader_empty(&r.r)) {
    mem_free(&mem);
    return false;
  }
  out->version = version;
  out->entries = e;
  out->count = 1;
  out->mem_ = mem;
  return true;
}

bool wk_directory_lookup(const wk_directory *d, uint64_t p, wk_directory_map *out, wk_directory_error *err) {
  memset(out, 0, sizeof *out);
  wk_writer w = {0};
  wk_write_u64(&w, p);
  wk_call_response r;
  bool ok = directory_do(d, "lookup", w.ptr, w.len, &r, err);
  free(w.ptr);
  if (!ok) return false;
  ok = wk_directory_decode_lookup_reply(r.body.ptr, r.body.len, out);
  wk_call_response_free(&r);
  if (!ok) directory_fail(err, 400, 0, INVALID_DIRECTORY);
  return ok;
}

/* ----------------------------------------------------------- aggregate */

static void agg_fail(wk_aggregate_error *err, wk_aggregate_error_kind kind, const char *message) {
  if (!err) return;
  static const char *const words[] = {"", "invalid aggregation request or reply", "forbidden", "conflict", "full"};
  err->kind = kind;
  snprintf(err->message, sizeof err->message, "%s", message && message[0] ? message : words[kind]);
}

static bool agg_invalid(wk_aggregate_error *err) {
  agg_fail(err, WK_AGGREGATE_INVALID, NULL);
  return false;
}

wk_aggregate wk_aggregate_client(const char *tree) {
  wk_aggregate a;
  memset(&a, 0, sizeof a);
  a.tree = tree;
  a.leaf_class = "leaf";
  a.sum_class = "sum";
  a.directory_class = "directory";
  a.route = WK_AGGREGATE_ROUTE_LEAVES;
  a.leaves = 1;
  return a;
}

void wk_aggregate_with_classes(wk_aggregate *a, const char *leaf_class, const char *sum_class,
                               const char *directory_class) {
  a->leaf_class = leaf_class;
  a->sum_class = sum_class;
  a->directory_class = directory_class;
}

void wk_aggregate_route_leaves(wk_aggregate *a, uint32_t n) {
  a->route = WK_AGGREGATE_ROUTE_LEAVES;
  a->leaves = n;
}

void wk_aggregate_route_snapshot(wk_aggregate *a, const wk_directory_map *m) {
  a->route = WK_AGGREGATE_ROUTE_SNAPSHOT;
  a->snapshot = m;
}

void wk_aggregate_route_directory(wk_aggregate *a) { a->route = WK_AGGREGATE_ROUTE_DIRECTORY; }

int wk_aggregate_leaf_for(uint64_t point, uint32_t n) {
  if (n < 1 || n > WK_AGGREGATE_MAX_LEAVES) return -1;
  /* The high 64 bits of point * n, n below 2^13. */
  uint64_t lo_part = (point & 0xffffffffull) * n, hi_part = (point >> 32) * n;
  return (int)((hi_part + (lo_part >> 32)) >> 32);
}

static bool series_ok(const char *s) { return s && *s && strlen(s) <= 128 && text_ok(s, strlen(s)); }

static bool agg_valid(const wk_aggregate *a) {
  return name_ok(a->tree) && name_ok(a->leaf_class) && name_ok(a->sum_class) && name_ok(a->directory_class) &&
         strcmp(a->leaf_class, a->sum_class) != 0 && strcmp(a->leaf_class, a->directory_class) != 0 &&
         strcmp(a->sum_class, a->directory_class) != 0;
}

/* A canonical decimal index in [0, WK_AGGREGATE_MAX_LEAVES). */
static bool index_ok(const char *s) {
  size_t n = strlen(s);
  if (n == 0 || n > 6 || (n > 1 && s[0] == '0')) return false;
  unsigned v = 0;
  for (size_t i = 0; i < n; i++) {
    if (s[i] < '0' || s[i] > '9') return false;
    v = v * 10 + (unsigned)(s[i] - '0');
  }
  return v < WK_AGGREGATE_MAX_LEAVES;
}

bool wk_aggregate_leaf_at(const wk_aggregate *a, uint64_t p, char *leaf, uint64_t *next_point,
                          wk_aggregate_error *err) {
  *next_point = 0;
  wk_directory_map looked = {0, NULL, 0, NULL};
  const wk_directory_entry *e = NULL;
  if (a->route == WK_AGGREGATE_ROUTE_SNAPSHOT) {
    if (!a->snapshot || !(e = wk_directory_map_lookup(a->snapshot, p))) return agg_invalid(err);
  } else if (a->route == WK_AGGREGATE_ROUTE_DIRECTORY) {
    char address[WK_SHARD_ADDRESS_LEN];
    snprintf(address, sizeof address, "%s/agg:%s", a->directory_class, a->tree);
    wk_directory d = wk_directory_client(address);
    wk_directory_error derr;
    /* Any failure of the directory's lookup is a failed call. */
    if (!wk_directory_lookup(&d, p, &looked, &derr)) {
      agg_fail(err, WK_AGGREGATE_CALL, derr.message);
      return false;
    }
    e = &looked.entries[0];
  } else {
    int n = wk_aggregate_leaf_for(p, a->leaves);
    if (n < 0) return agg_invalid(err);
    snprintf(leaf, WK_SHARD_ADDRESS_LEN, "%s/%s.%d", a->leaf_class, a->tree, n);
    return true;
  }
  /* A map must still name a leaf of this tree and these classes. */
  char pre[WK_SHARD_ADDRESS_LEN];
  int pn = snprintf(pre, sizeof pre, "%s/%s.", a->leaf_class, a->tree);
  bool ok = strlen(e->target) > (size_t)pn && strncmp(e->target, pre, (size_t)pn) == 0 && index_ok(e->target + pn) &&
            strlen(e->target) < WK_SHARD_ADDRESS_LEN;
  if (ok) {
    snprintf(leaf, WK_SHARD_ADDRESS_LEN, "%s", e->target);
    *next_point = e->unbounded ? 0 : e->hi;
  }
  wk_directory_map_free(&looked);
  return ok ? true : agg_invalid(err);
}

bool wk_aggregate_next_leaf(const wk_aggregate *a, uint64_t p, const char *first, uint64_t next_point, char *out) {
  if (a->route == WK_AGGREGATE_ROUTE_LEAVES) {
    int n = wk_aggregate_leaf_for(p, a->leaves);
    if (n < 0) return false;
    snprintf(out, WK_SHARD_ADDRESS_LEN, "%s/%s.%u", a->leaf_class, a->tree, (unsigned)(((uint32_t)n + 1) % a->leaves));
  } else {
    uint64_t ignored;
    if (!wk_aggregate_leaf_at(a, next_point, out, &ignored, NULL)) return false;
  }
  return strcmp(out, first) != 0;
}

/* A call's answer as the client reports it, and whether an add tries the
 * next leaf after it: only when the leaf never ran the add (its queue was
 * full, or it refused the add before writing it). An answer the host marks
 * `x-wasmkeep-outcome: unknown`, or a call that failed otherwise, may have
 * been applied: never retried. *r is freed unless the answer is a success. */
static bool agg_attempt(const char *address, const char *op, const void *body, size_t len, wk_call_response *r,
                        bool *next, wk_aggregate_error *err) {
  char path[64], failure[512], text[512];
  snprintf(path, sizeof path, WK_AGGREGATE_PREFIX "%s", op);
  *next = false;
  if (!wk_call_with_headers(address, "POST", path, NULL, 0, body ? body : "", body ? len : 0, r)) {
    wk_call_failure(failure, sizeof failure, address);
    char overloaded[WK_SHARD_ADDRESS_LEN + 64];
    snprintf(overloaded, sizeof overloaded, "call to %s failed: callee overloaded", address);
    *next = strcmp(failure, overloaded) == 0;
    agg_fail(err, WK_AGGREGATE_CALL, failure);
    return false;
  }
  bool unknown = wk_outcome_unknown(r);
  uint16_t status = r->status;
  if (status == 200 || status == 204) return true;
  wk_bytes said = bare(r->body);
  wk_lossy(text, sizeof text, said.ptr, said.len);
  wk_call_response_free(r);
  char message[600];
  switch (status) {
    case 503:
      if (unknown) {
        snprintf(message, sizeof message, "aggregate answered 503 of unknown outcome: %s", text);
        agg_fail(err, WK_AGGREGATE_CALL, message);
      } else {
        agg_fail(err, WK_AGGREGATE_FULL, text);
        *next = true;
      }
      return false;
    case 400:
      agg_fail(err, WK_AGGREGATE_INVALID, text);
      return false;
    case 403:
      agg_fail(err, WK_AGGREGATE_FORBIDDEN, text);
      return false;
    case 409:
      agg_fail(err, WK_AGGREGATE_CONFLICT, text);
      return false;
  }
  /* 429: the queue of a leaf on another node was full. */
  snprintf(message, sizeof message, "aggregate answered %u: %s", (unsigned)status, text);
  agg_fail(err, WK_AGGREGATE_CALL, message);
  *next = status == 429 && !unknown;
  return false;
}

/* A call whose answer is the client's; *r holds the success (free it). */
static bool agg_do(const char *address, const char *op, const void *body, size_t len, wk_call_response *r,
                   wk_aggregate_error *err) {
  bool next;
  return agg_attempt(address, op, body, len, r, &next, err);
}

void wk_aggregate_encode_add(wk_writer *w, const wk_aggregate_amount *amounts, size_t count) {
  wk_write_u64(w, count);
  for (size_t i = 0; i < count; i++) {
    wk_write_bytes(w, amounts[i].series, strlen(amounts[i].series));
    wk_write_u64(w, (uint64_t)amounts[i].amount);
  }
}

static bool agg_add(const wk_aggregate *a, wk_bytes key, const wk_aggregate_amount *amounts, size_t count,
                    bool durable, wk_aggregate_error *err) {
  if (!agg_valid(a) || count == 0 || count > WK_AGGREGATE_MAX_AMOUNTS || !amounts) return agg_invalid(err);
  for (size_t i = 0; i < count; i++)
    if (!series_ok(amounts[i].series)) return agg_invalid(err);
  uint64_t p = wk_directory_point(key), next_point;
  char leaf[WK_SHARD_ADDRESS_LEN], next[WK_SHARD_ADDRESS_LEN];
  if (!wk_aggregate_leaf_at(a, p, leaf, &next_point, err)) return false;
  const char *op = durable ? "add-durable" : "add";
  wk_writer w = {0};
  wk_aggregate_encode_add(&w, amounts, count);
  wk_call_response r;
  bool retry;
  wk_aggregate_error first;
  bool ok = agg_attempt(leaf, op, w.ptr, w.len, &r, &retry, &first);
  if (ok) {
    wk_call_response_free(&r);
  } else if (retry && wk_aggregate_next_leaf(a, p, leaf, next_point, next)) {
    /* The leaf never ran the add: the next one gets it, once, and its
     * answer is the add's. */
    ok = agg_do(next, op, w.ptr, w.len, &r, err);
    if (ok) wk_call_response_free(&r);
    free(w.ptr);
    return ok;
  } else if (err) {
    *err = first;
  }
  free(w.ptr);
  return ok;
}

bool wk_aggregate_add(const wk_aggregate *a, wk_bytes key, const wk_aggregate_amount *amounts, size_t count,
                      wk_aggregate_error *err) {
  return agg_add(a, key, amounts, count, false, err);
}

bool wk_aggregate_add_durable(const wk_aggregate *a, wk_bytes key, const wk_aggregate_amount *amounts, size_t count,
                              wk_aggregate_error *err) {
  return agg_add(a, key, amounts, count, true, err);
}

static void agg_root(const wk_aggregate *a, char *out) {
  snprintf(out, WK_SHARD_ADDRESS_LEN, "%s/%s", a->sum_class, a->tree);
}

bool wk_aggregate_setup(const wk_aggregate *a, uint32_t leaves, wk_aggregate_error *err) {
  if (!agg_valid(a) || wk_aggregate_leaf_for(0, leaves) < 0) return agg_invalid(err);
  char root[WK_SHARD_ADDRESS_LEN];
  agg_root(a, root);
  wk_writer w = {0};
  wk_write_u64(&w, leaves);
  wk_call_response r;
  bool ok = agg_do(root, "setup", w.ptr, w.len, &r, err);
  if (ok) wk_call_response_free(&r);
  free(w.ptr);
  return ok;
}

bool wk_aggregate_decode_read(const void *p, size_t len, size_t asked, wk_aggregate_total *out) {
  wk_reader r = wk_reader_of(p, len);
  for (size_t i = 0; i < asked; i++) {
    uint64_t present, count, sum;
    if (!wk_read_u64(&r, &present) || present > 1) return false;
    memset(&out[i], 0, sizeof out[i]);
    if (present == 0) continue;
    if (!wk_read_u64(&r, &count) || !wk_read_u64(&r, &sum)) return false;
    out[i].present = true;
    out[i].count = count;
    out[i].sum = (int64_t)sum;
  }
  return true;
}

bool wk_aggregate_read(const wk_aggregate *a, const char *const *series, size_t count, wk_aggregate_total *out,
                       wk_aggregate_error *err) {
  if (!agg_valid(a) || count > WK_AGGREGATE_MAX_READ) return agg_invalid(err);
  for (size_t i = 0; i < count; i++)
    if (!series_ok(series[i])) return agg_invalid(err);
  wk_writer w = {0};
  wk_write_u64(&w, count);
  for (size_t i = 0; i < count; i++) wk_write_bytes(&w, series[i], strlen(series[i]));
  char root[WK_SHARD_ADDRESS_LEN];
  agg_root(a, root);
  wk_call_response r;
  bool ok = agg_do(root, "read", w.ptr, w.len, &r, err);
  free(w.ptr);
  if (!ok) return false;
  ok = wk_aggregate_decode_read(r.body.ptr, r.body.len, count, out);
  wk_call_response_free(&r);
  return ok ? true : agg_invalid(err);
}

void wk_aggregate_page_free(wk_aggregate_page *p) {
  mem_free(&p->mem_);
  memset(p, 0, sizeof *p);
}

bool wk_aggregate_decode_list(const void *p, size_t len, uint32_t limit, wk_aggregate_page *out) {
  memset(out, 0, sizeof *out);
  void *mem = NULL;
  rd r = rd_of(p, len, &mem);
  uint64_t more = rd_num(&r), n = rd_num(&r);
  if (r.bad || more > 1 || n > limit) return false;
  out->series = mem_alloc(&mem, sizeof(char *) * (n ? n : 1));
  out->totals = mem_alloc(&mem, sizeof(wk_aggregate_total) * (n ? n : 1));
  for (uint64_t i = 0; i < n && !r.bad; i++) {
    out->series[i] = rd_text(&r);
    out->totals[i].present = true;
    out->totals[i].count = rd_num(&r);
    out->totals[i].sum = (int64_t)rd_num(&r);
  }
  if (r.bad) {
    mem_free(&mem);
    memset(out, 0, sizeof *out);
    return false;
  }
  out->count = n;
  out->more = more == 1;
  out->mem_ = mem;
  return true;
}

bool wk_aggregate_list(const wk_aggregate *a, const char *prefix, const char *after, uint32_t limit,
                       wk_aggregate_page *out, wk_aggregate_error *err) {
  memset(out, 0, sizeof *out);
  if (!prefix) prefix = "";
  if (!agg_valid(a) || strlen(prefix) > 128 || !text_ok(prefix, strlen(prefix)) || (after && !series_ok(after)) ||
      limit < 1 || limit > 1024)
    return agg_invalid(err);
  wk_writer w = {0};
  wk_write_bytes(&w, prefix, strlen(prefix));
  wk_write_bytes(&w, after ? after : "", after ? strlen(after) : 0);
  wk_write_u64(&w, limit);
  char root[WK_SHARD_ADDRESS_LEN];
  agg_root(a, root);
  wk_call_response r;
  bool ok = agg_do(root, "list", w.ptr, w.len, &r, err);
  free(w.ptr);
  if (!ok) return false;
  ok = wk_aggregate_decode_list(r.body.ptr, r.body.len, limit, out);
  wk_call_response_free(&r);
  return ok ? true : agg_invalid(err);
}

bool wk_aggregate_decode_stats(const void *p, size_t len, wk_aggregate_stats *out) {
  wk_reader r = wk_reader_of(p, len);
  uint64_t *fields[] = {&out->children, &out->batches_applied, &out->repeats_skipped, &out->gaps,
                        &out->batches_missed, &out->saturations, &out->unconfirmed, &out->series,
                        &out->wanted, &out->reached};
  for (size_t i = 0; i < 10; i++)
    if (!wk_read_u64(&r, fields[i])) return false;
  return true;
}

bool wk_aggregate_get_stats(const wk_aggregate *a, wk_aggregate_stats *out, wk_aggregate_error *err) {
  memset(out, 0, sizeof *out);
  if (!agg_valid(a)) return agg_invalid(err);
  char root[WK_SHARD_ADDRESS_LEN];
  agg_root(a, root);
  wk_call_response r;
  if (!agg_do(root, "stats", NULL, 0, &r, err)) return false;
  bool ok = wk_aggregate_decode_stats(r.body.ptr, r.body.len, out);
  wk_call_response_free(&r);
  return ok ? true : agg_invalid(err);
}

/* --------------------------------------------------------------- shard */

const char *wk_shard_kind_name(wk_shard_error_kind kind) {
  static const char *const names[] = {"ok",       "closed",    "not-built", "busy",    "refused",
                                      "forbidden", "conflict", "invalid",   "storage", "call"};
  return kind <= WK_SHARD_CALL ? names[kind] : "unknown";
}

static bool shard_fail(wk_shard_error *err, wk_shard_error_kind kind, const char *message) {
  if (err) {
    err->kind = kind;
    snprintf(err->message, sizeof err->message, "%s", message && *message ? message : wk_shard_kind_name(kind));
  }
  return false;
}

static bool shard_invalid(wk_shard_error *err) {
  return shard_fail(err, WK_SHARD_INVALID, "invalid shard request or reply");
}

void wk_shard_answer_error(uint16_t status, wk_bytes body, wk_shard_error *err) {
  body = bare(body);
  char text[512];
  wk_lossy(text, sizeof text, body.ptr, body.len);
  wk_shard_error_kind kind = WK_SHARD_CALL;
  if (status == 400) kind = WK_SHARD_INVALID;
  else if (status == 403) kind = WK_SHARD_FORBIDDEN;
  else if (status == 409)
    kind = strncmp(text, "busy", 4) == 0 ? WK_SHARD_BUSY : strncmp(text, "conflict", 8) == 0 ? WK_SHARD_CONFLICT
                                                                                             : WK_SHARD_REFUSED;
  if (err) {
    err->kind = kind;
    if (kind == WK_SHARD_CALL) snprintf(err->message, sizeof err->message, "answered %u: %.480s", (unsigned)status, text);
    else snprintf(err->message, sizeof err->message, "%s", text[0] ? text : wk_shard_kind_name(kind));
  }
}

/* ---------------------------------------------------------------- names */

wk_shard_names wk_shard_names_of(const char *class_name, const char *map) {
  wk_shard_names n = {class_name, map, "directory"};
  return n;
}

static bool class_ok(const char *s) {
  size_t n = s ? strlen(s) : 0;
  return n > 0 && n <= 256 && !memchr(s, '/', n) && text_ok(s, n);
}

bool wk_shard_names_valid(const wk_shard_names *n) {
  return name_ok(n->map) && class_ok(n->class_name) && class_ok(n->directory_class);
}

const char *wk_shard_operator_address(const wk_shard_names *n, char *out) {
  snprintf(out, WK_SHARD_ADDRESS_LEN, "operator/%s", n->map);
  return out;
}

const char *wk_shard_address(const wk_shard_names *n, uint64_t shard, char *out) {
  snprintf(out, WK_SHARD_ADDRESS_LEN, "%s/%s.%" PRIu64, n->class_name, n->map, shard);
  return out;
}

const char *wk_shard_keeper_address(const wk_shard_names *n, char *out) {
  snprintf(out, WK_SHARD_ADDRESS_LEN, "%s/%s", n->class_name, n->map);
  return out;
}

const char *wk_shard_directory_address(const wk_shard_names *n, char *out) {
  snprintf(out, WK_SHARD_ADDRESS_LEN, "%s/shard:%s", n->directory_class, n->map);
  return out;
}

bool wk_shard_number(const wk_shard_names *n, const char *address, size_t len, uint64_t *out) {
  char keeper[WK_SHARD_ADDRESS_LEN];
  wk_shard_keeper_address(n, keeper);
  size_t k = strlen(keeper);
  if (len <= k + 1 || memcmp(address, keeper, k) != 0 || address[k] != '.') return false;
  const char *s = address + k + 1;
  size_t sn = len - k - 1;
  if (sn > 19 || (sn > 1 && s[0] == '0')) return false;
  uint64_t v = 0;
  for (size_t i = 0; i < sn; i++) {
    if (s[i] < '0' || s[i] > '9') return false;
    v = v * 10 + (uint64_t)(s[i] - '0');
  }
  if (v > (uint64_t)INT64_MAX) return false;
  if (out) *out = v;
  return true;
}

static bool is_shard(const wk_shard_names *n, const char *address, uint64_t *out) {
  return wk_shard_number(n, address, strlen(address), out);
}

const char *wk_shard_span_format(wk_shard_span s, char *out) {
  if (s.unbounded) snprintf(out, 34, "%" PRIx64 "-max", s.lo);
  else snprintf(out, 34, "%" PRIx64 "-%" PRIx64, s.lo, s.hi);
  return out;
}

static wk_shard_span entry_span(const wk_directory_entry *e) {
  wk_shard_span s = {e->lo, e->unbounded ? 0 : e->hi, e->unbounded};
  return s;
}

/* ------------------------------------------------------------- refusals */

bool wk_shard_parse_refusal(uint16_t status, const void *body, size_t len, wk_shard_refusal *out) {
  memset(out, 0, sizeof *out);
  out->hint.ptr = "";
  wk_reader r = wk_reader_of(body, len);
  const uint8_t *tag;
  size_t tn;
  uint64_t n;
  if (!wk_read_bytes(&r, &tag, &tn) || !wk_read_u64(&r, &n)) return false;
  if (status == 409 && tn == 5 && memcmp(tag, "moved", 5) == 0) {
    out->moved = true;
    out->version = n;
    const uint8_t *h;
    size_t hn;
    /* A hint with an embedded NUL is none: a C string would name another shard than its bytes do. */
    if (wk_read_bytes(&r, &h, &hn) && hn > 0 && wk_utf8_valid(h, hn) && memchr(h, 0, hn) == NULL) {
      out->hint.ptr = (const char *)h;
      out->hint.len = hn;
    }
    return true;
  }
  if (status == 503 && tn == 6 && memcmp(tag, "closed", 6) == 0) {
    out->delay_ms = n;
    return true;
  }
  return false;
}

bool wk_shard_follows_hint(const wk_shard_names *n, const char *refused_by, wk_bytes hint) {
  bool same = hint.len == strlen(refused_by) && memcmp(hint.ptr, refused_by, hint.len) == 0;
  return !same && wk_shard_number(n, hint.ptr, hint.len, NULL);
}

/* ---------------------------------------------------------------- shape */

bool wk_shard_shape_shard(uint64_t n, uint64_t p, uint64_t *out) {
  if (n < 1 || n > WK_SHARD_MAX_SHAPE) return false;
  uint64_t owner = 0;
  for (unsigned j = 0; j < 63; j++) {
    uint64_t i = j > 0 ? p >> (64 - j) : 0;
    uint64_t cut = ((uint64_t)1 << j) + i;
    if (cut >= n) break;
    if ((p >> (63 - j)) & 1) owner = cut;
  }
  *out = owner;
  return true;
}

bool wk_shard_widest_cut(const wk_directory_map *m, uint64_t *lo, uint64_t *at) {
  bool ok = false;
  const wk_directory_entry *best = NULL;
  uint64_t bh = 0, bl = 0;
  for (size_t i = 0; i < m->count; i++) {
    const wk_directory_entry *e = &m->entries[i];
    /* The width of [lo, hi) as a 65-bit number: (carry, low 64 bits). */
    uint64_t h = 0, l;
    if (e->unbounded) {
      if (e->lo == 0) h = 1, l = 0;
      else l = (uint64_t)0 - e->lo;
    } else {
      l = e->hi - e->lo;
    }
    if (h == 0 && l < 2) continue;
    if (!ok || h > bh || (h == bh && l > bl)) best = e, bh = h, bl = l, ok = true;
  }
  if (!ok) return false;
  *lo = best->lo;
  *at = best->lo + (bl >> 1 | bh << 63);
  return true;
}

/* ------------------------------------------------------------------- io */

typedef struct io_t {
  const wk_shard_io *io;
  const wk_shard_names *names;
} io_t;

static uint64_t io_now(io_t io) {
  return io.io && io.io->now_ms ? io.io->now_ms(io.io->ctx) : (uint64_t)wk_now_ms();
}

static void io_sleep(io_t io, uint64_t ms) {
  if (io.io && io.io->sleep_ms) {
    io.io->sleep_ms(io.io->ctx, ms);
    return;
  }
  struct timespec t = {(time_t)(ms / 1000), (long)(ms % 1000) * 1000000L};
  /* Only an interrupted sleep goes on, for what is left of it. */
  while (nanosleep(&t, &t) != 0 && errno == EINTR) {
  }
}

static uint64_t io_random(io_t io) {
  if (io.io && io.io->random) return io.io->random(io.io->ctx);
  static uint64_t state;
  if (!state) state = (uint64_t)wk_now_ms() | 1;
  state ^= state << 13;
  state ^= state >> 7;
  state ^= state << 17;
  return state;
}

static bool live_directory(io_t io, bool lookup, uint64_t p, wk_directory_map *out, wk_shard_error *err) {
  char address[WK_SHARD_ADDRESS_LEN];
  wk_directory d = wk_directory_client(wk_shard_directory_address(io.names, address));
  wk_directory_error derr;
  bool ok = lookup ? wk_directory_lookup(&d, p, out, &derr) : wk_directory_entries(&d, out, &derr);
  if (!ok) {
    char message[600];
    snprintf(message, sizeof message, "directory: %s", derr.message);
    return shard_fail(err, WK_SHARD_CALL, message);
  }
  return true;
}

static bool io_lookup(io_t io, uint64_t p, wk_directory_map *out, wk_shard_error *err) {
  memset(out, 0, sizeof *out);
  if (io.io && io.io->lookup) return io.io->lookup(io.io->ctx, p, out, err);
  return live_directory(io, true, p, out, err);
}

static bool io_entries(io_t io, wk_directory_map *out, wk_shard_error *err) {
  memset(out, 0, sizeof *out);
  if (io.io && io.io->entries) return io.io->entries(io.io->ctx, out, err);
  return live_directory(io, false, 0, out, err);
}

/* That the map names a shard of this map: the target into out. */
static bool target_of(const wk_shard_names *n, const char *target, char *out, wk_shard_error *err) {
  if (!is_shard(n, target, NULL)) {
    char message[600];
    snprintf(message, sizeof message, "the map names %s, not a shard of it", target);
    return shard_fail(err, WK_SHARD_INVALID, message);
  }
  snprintf(out, WK_SHARD_ADDRESS_LEN, "%s", target);
  return true;
}

/* ------------------------------------------------------- the refusal loop */

/* A refusal, its hint copied (a hint too long to be a shard's is none). */
typedef struct refusal_t {
  bool moved;
  uint64_t version, delay_ms;
  char hint[WK_SHARD_ADDRESS_LEN];
} refusal_t;

typedef enum attempt_result { ATTEMPT_SERVED, ATTEMPT_REFUSED, ATTEMPT_FAILED } attempt_result;

/* One send of a key request to a shard: the request's answer (served or
 * failed: its own error is set), or the shard's refusal. */
typedef attempt_result (*attempt_fn)(void *ctx, const char *target, refusal_t *refusal);

typedef enum routed_result { ROUTED_DONE, ROUTED_FAILED, ROUTED_SHARD_ERROR } routed_result;

/* Reads where p goes now: the target and the map version this route knows. */
static bool routed_read(wk_kv_map *m, io_t io, uint64_t p, char *target, bool *has_known, uint64_t *known,
                        wk_shard_error *err) {
  wk_directory_map map;
  bool ok;
  if (m->route == WK_SHARD_ROUTE_SNAPSHOT) {
    if (!io_entries(io, &map, err)) return false;
    if (m->has_snapshot) wk_directory_map_free(&m->snapshot);
    m->snapshot = map;
    m->has_snapshot = true;
    const wk_directory_entry *e = wk_directory_map_lookup(&m->snapshot, p);
    if (!e) return shard_invalid(err);
    *has_known = true;
    *known = m->snapshot.version;
    return target_of(&m->names, e->target, target, err);
  }
  if (!io_lookup(io, p, &map, err)) return false;
  ok = map.count == 1 ? target_of(&m->names, map.entries[0].target, target, err) : shard_invalid(err);
  *has_known = true;
  *known = map.version;
  wk_directory_map_free(&map);
  return ok;
}

/* Sends a key request at point p by the client's route, and follows the
 * map through the shards' refusals for at most its retry time (Go's
 * shard.Routed). */
static routed_result routed(wk_kv_map *m, uint64_t p, attempt_fn attempt, void *ctx, wk_shard_error *err) {
  io_t io = {m->io, &m->names};
  if (!wk_shard_names_valid(&m->names)) return shard_invalid(err), ROUTED_SHARD_ERROR;
  uint64_t deadline = sat_add(io_now(io), m->retry_for_ms);
  char target[WK_SHARD_ADDRESS_LEN];
  bool has_known = false;
  uint64_t known = 0;
  if (m->route == WK_SHARD_ROUTE_SHAPE) {
    uint64_t n;
    if (!wk_shard_shape_shard(m->shape, p, &n)) return shard_invalid(err), ROUTED_SHARD_ERROR;
    wk_shard_address(&m->names, n, target);
  } else if (m->route == WK_SHARD_ROUTE_SNAPSHOT && m->has_snapshot) {
    const wk_directory_entry *e = wk_directory_map_lookup(&m->snapshot, p);
    if (!e) return shard_invalid(err), ROUTED_SHARD_ERROR;
    if (!target_of(&m->names, e->target, target, err)) return ROUTED_SHARD_ERROR;
    has_known = true;
    known = m->snapshot.version;
  } else if (!routed_read(m, io, p, target, &has_known, &known, err)) {
    return ROUTED_SHARD_ERROR;
  }
  uint64_t wait = 50;
  bool just_read = false, hinted = false, first = true;
  for (;;) {
    /* The retry time bounds every attempt after the first. */
    if (!first && io_now(io) >= deadline) return shard_fail(err, WK_SHARD_CLOSED, "closed"), ROUTED_SHARD_ERROR;
    first = false;
    refusal_t a;
    memset(&a, 0, sizeof a);
    attempt_result got = attempt(ctx, target, &a);
    if (got == ATTEMPT_SERVED) return ROUTED_DONE;
    if (got == ATTEMPT_FAILED) return ROUTED_FAILED;
    /* The hint, once per request: the shard it names checks its own rows. */
    if (a.moved && a.hint[0] && !hinted && wk_shard_follows_hint(&m->names, target, wk_str(a.hint))) {
      hinted = true;
      snprintf(target, sizeof target, "%s", a.hint);
      continue;
    }
    if (a.moved && !just_read && m->route != WK_SHARD_ROUTE_DIRECTORY && (!has_known || known < a.version)) {
      if (!routed_read(m, io, p, target, &has_known, &known, err)) return ROUTED_SHARD_ERROR;
      just_read = true;
      continue;
    }
    uint64_t now = io_now(io);
    if (now >= deadline) return shard_fail(err, WK_SHARD_CLOSED, "closed"), ROUTED_SHARD_ERROR;
    uint64_t jitter = io_random(io) % (wait / 2 + 1);
    uint64_t delay = a.moved ? 0 : min64(a.delay_ms, 800);
    io_sleep(io, min64(max64(wait / 2 + jitter, delay), deadline - now));
    wait = min64(wait * 2, 800);
    if (!routed_read(m, io, p, target, &has_known, &known, err)) return ROUTED_SHARD_ERROR;
    just_read = false;
  }
}

/* ------------------------------------------------- the mapped key-value API */

#define KV_EXPECT "x-wasmkeep-kv-expect"
#define KV_TTL "x-wasmkeep-kv-ttl-ms"
#define KV_DURABLE "x-wasmkeep-kv-durable"

wk_kv_map wk_kv_map_client(const char *class_name, const char *map) {
  wk_kv_map m;
  memset(&m, 0, sizeof m);
  m.names = wk_shard_names_of(class_name, map);
  m.route = WK_SHARD_ROUTE_DIRECTORY;
  m.retry_for_ms = WK_SHARD_RETRY_FOR_MS;
  return m;
}

/* Frees a snapshot the route no longer uses. */
static void drop_snapshot(wk_kv_map *m) {
  if (m->has_snapshot) wk_directory_map_free(&m->snapshot);
  memset(&m->snapshot, 0, sizeof m->snapshot);
  m->has_snapshot = false;
}

void wk_kv_map_route_shape(wk_kv_map *m, uint64_t n) {
  drop_snapshot(m);
  m->route = WK_SHARD_ROUTE_SHAPE;
  m->shape = n;
}

void wk_kv_map_route_snapshot(wk_kv_map *m, const wk_directory_map *map) {
  /* Copy first: `map` may be this client's own snapshot. */
  wk_directory_map copy = wk_directory_map_copy(map);
  drop_snapshot(m);
  m->route = WK_SHARD_ROUTE_SNAPSHOT;
  m->snapshot = copy;
  m->has_snapshot = true;
}

void wk_kv_map_route_directory(wk_kv_map *m) {
  drop_snapshot(m);
  m->route = WK_SHARD_ROUTE_DIRECTORY;
}

wk_kv_answered wk_kv_map_last_answered(const wk_kv_map *m) {
  wk_kv_answered out = {m->internal.shard[0] ? m->internal.shard : NULL, m->internal.has_version, m->internal.version};
  return out;
}

void wk_kv_map_free(wk_kv_map *m) { drop_snapshot(m); }

wk_kv_map wk_kv_map_copy(const wk_kv_map *m) {
  wk_kv_map c = *m;
  if (m->has_snapshot) c.snapshot = wk_directory_map_copy(&m->snapshot);
  return c;
}

static void kv_fail(wk_kv_error *err, wk_kv_error_kind kind, uint16_t status, const char *message) {
  if (!err) return;
  err->kind = kind;
  err->status = status;
  snprintf(err->message, sizeof err->message, "%s", message);
}

/* A shard error as the key-value client reports it. */
static void kv_convert(wk_kv_error *err, const wk_shard_error *e) {
  if (e->kind == WK_SHARD_CLOSED) {
    kv_fail(err, WK_KV_CLOSED, 0, "closed: the key's range is moving; try again");
  } else if (e->kind == WK_SHARD_STORAGE) {
    char message[600];
    snprintf(message, sizeof message, "storage: %s", e->message);
    kv_fail(err, WK_KV_STORAGE, 0, message);
  } else {
    kv_fail(err, WK_KV_CALL, 0, e->message);
  }
}

static void kv_bad_reply(wk_kv_error *err) { kv_fail(err, WK_KV_REFUSED, 200, "shard answered 200: malformed reply from shard"); }

static void kv_refused(wk_kv_error *err, uint16_t status, wk_bytes body) {
  body = bare(body);
  char text[512], message[600];
  wk_lossy(text, sizeof text, body.ptr, body.len);
  snprintf(message, sizeof message, "shard answered %u: %s", (unsigned)status, text);
  kv_fail(err, WK_KV_REFUSED, status, message);
}

/* One key request: what it sends, and what its answer gives. */
typedef struct kv_request {
  wk_kv_map *m;
  const char *method, *path;
  const wk_header *headers;
  size_t header_count;
  wk_bytes body;
  wk_kv_error *err;
  /* The answer's: 1 (an entry, a version or removed), 0 (absent, not
   * removed), -1 (failed); the entry and version. */
  int result;
  wk_kv_entry entry;
  uint64_t version;
} kv_request;

bool wk_kv_map_decode_entry(const void *p, size_t len, wk_kv_entry *out) {
  wk_reader r = wk_reader_of(p, len);
  uint64_t version, expires;
  const uint8_t *value;
  size_t n;
  if (!wk_read_u64(&r, &version) || !wk_read_u64(&r, &expires) || !wk_read_bytes(&r, &value, &n)) return false;
  out->value = wk_bytes_dup(value, n);
  out->version = version;
  out->expires_at = expires;
  return true;
}

/* A header's whole number; false for anything else. */
static bool decimal(wk_bytes text, uint64_t *out) {
  uint64_t v = 0;
  for (size_t i = 0; i < text.len; i++) {
    unsigned d = (unsigned char)text.ptr[i] - (unsigned)'0';
    if (d > 9 || v > (UINT64_MAX - d) / 10) return false;
    v = v * 10 + d;
  }
  *out = v;
  return text.len > 0;
}

static attempt_result kv_attempt(void *ctx, const char *target, refusal_t *refusal) {
  kv_request *q = ctx;
  wk_call_response r;
  char failure[512];
  if (!call(target, q->method, q->path, q->headers, q->header_count, q->body.ptr, q->body.len, &r, failure,
            sizeof failure)) {
    /* The request may have run: never sent again. */
    kv_fail(q->err, WK_KV_CALL, 0, failure);
    return ATTEMPT_FAILED;
  }
  wk_shard_refusal a;
  if (wk_shard_parse_refusal(r.status, r.body.ptr, r.body.len, &a)) {
    refusal->moved = a.moved;
    refusal->version = a.version;
    refusal->delay_ms = a.delay_ms;
    if (a.hint.len < sizeof refusal->hint) memcpy(refusal->hint, a.hint.ptr, a.hint.len), refusal->hint[a.hint.len] = 0;
    wk_call_response_free(&r);
    return ATTEMPT_REFUSED;
  }
  snprintf(q->m->internal.shard, sizeof q->m->internal.shard, "%s", target);
  wk_bytes name, value;
  for (size_t i = 0; !q->m->internal.has_version && wk_call_response_header(&r, i, &name, &value); i++)
    q->m->internal.has_version = name.len == strlen(WK_SHARD_VERSION_HEADER) &&
                                 strncasecmp(name.ptr, WK_SHARD_VERSION_HEADER, name.len) == 0 &&
                                 decimal(value, &q->m->internal.version);
  bool get = strcmp(q->method, "GET") == 0, del = strcmp(q->method, "DELETE") == 0;
  wk_reader rr = wk_reader_of(r.body.ptr, r.body.len);
  q->result = -1;
  if (r.status == 200) {
    if (get) {
      if (wk_kv_map_decode_entry(r.body.ptr, r.body.len, &q->entry)) q->result = 1;
      else kv_bad_reply(q->err);
    } else if (wk_read_u64(&rr, &q->version) && (del ? q->version <= 1 : q->version != 0)) {
      q->result = del ? (q->version == 1 ? 1 : 0) : 1;
    } else {
      kv_fail(q->err, WK_KV_CALL, 200, "shard answered 200: malformed reply from shard");
    }
  } else if (r.status == 404 && get) {
    q->result = 0;
  } else if (r.status == 409 && !get) {
    kv_fail(q->err, WK_KV_CONFLICT, 0, "conflict: the key changed");
  } else {
    kv_refused(q->err, r.status, r.body);
    if (!get && q->err && !wk_write_rejected(r.status)) q->err->kind = WK_KV_CALL;
  }
  wk_call_response_free(&r);
  return q->result >= 0 ? ATTEMPT_SERVED : ATTEMPT_FAILED;
}

/* Sends q for key; its result. */
static int kv_send(kv_request *q, wk_bytes key) {
  if (key.len > WK_KV_MAX_KEY_LEN) {
    char message[64];
    snprintf(message, sizeof message, "key longer than %d bytes", WK_KV_MAX_KEY_LEN);
    kv_fail(q->err, WK_KV_KEY_TOO_LONG, 0, message);
    return -1;
  }
  char path[sizeof WK_SHARD_PREFIX "kv/k/" + 2 * WK_KV_MAX_KEY_LEN];
  memcpy(path, WK_SHARD_PREFIX "kv/k/", sizeof WK_SHARD_PREFIX "kv/k/" - 1);
  wk_hex(path + sizeof WK_SHARD_PREFIX "kv/k/" - 1, key.ptr, key.len);
  q->path = path;
  q->result = -1;
  q->m->internal.shard[0] = 0;
  q->m->internal.has_version = false;
  q->m->internal.version = 0;
  wk_shard_error e;
  routed_result got = routed(q->m, wk_directory_point(key), kv_attempt, q, &e);
  if (got == ROUTED_SHARD_ERROR) {
    kv_convert(q->err, &e);
    return -1;
  }
  return got == ROUTED_DONE ? q->result : -1;
}

int wk_kv_map_get(wk_kv_map *m, wk_bytes key, wk_kv_entry *entry, wk_kv_error *err) {
  /* This client reads the hint of a `409 moved`. */
  wk_header headers[] = {{WK_SHARD_HINT_HEADER, "1"}};
  kv_request q;
  memset(&q, 0, sizeof q);
  q.m = m, q.method = "GET", q.headers = headers, q.header_count = 1, q.body = wk_str(""), q.err = err;
  int found = kv_send(&q, key);
  if (found == 1) *entry = q.entry;
  return found;
}

bool wk_kv_map_put_with(wk_kv_map *m, wk_bytes key, wk_bytes value, const wk_kv_put_options *options,
                        uint64_t *version, wk_kv_error *err) {
  static const wk_kv_put_options defaults = {{WK_KV_EXPECT_ANY, 0}, false, 0, false};
  if (!options) options = &defaults;
  char expect[21], ttl[24];
  wk_header headers[4] = {{KV_EXPECT, wk_kv_expect_encode(options->expect, expect)},
                          {KV_DURABLE, options->local ? "0" : "1"}};
  size_t n = 2;
  if (options->has_ttl) {
    snprintf(ttl, sizeof ttl, "%" PRIu64, options->ttl_ms);
    headers[n++] = (wk_header){KV_TTL, ttl};
  }
  headers[n++] = (wk_header){WK_SHARD_HINT_HEADER, "1"};
  kv_request q;
  memset(&q, 0, sizeof q);
  q.m = m, q.method = "PUT", q.headers = headers, q.header_count = n, q.body = value, q.err = err;
  if (!q.body.ptr) q.body = wk_str("");
  if (kv_send(&q, key) < 0) return false;
  if (version) *version = q.version;
  return true;
}

bool wk_kv_map_put(wk_kv_map *m, wk_bytes key, wk_bytes value, uint64_t *version, wk_kv_error *err) {
  return wk_kv_map_put_with(m, key, value, NULL, version, err);
}

bool wk_kv_map_compare_and_set(wk_kv_map *m, wk_bytes key, const uint64_t *expected, wk_bytes value,
                               uint64_t *version, wk_kv_error *err) {
  wk_kv_put_options options;
  memset(&options, 0, sizeof options);
  options.expect = expected ? wk_kv_expect_version(*expected) : wk_kv_expect_absent();
  return wk_kv_map_put_with(m, key, value, &options, version, err);
}

static bool kv_delete_with(wk_kv_map *m, wk_bytes key, wk_kv_expect expect, bool *removed, wk_kv_error *err) {
  char e[21];
  wk_header headers[] = {{KV_EXPECT, wk_kv_expect_encode(expect, e)}, {WK_SHARD_HINT_HEADER, "1"}};
  kv_request q;
  memset(&q, 0, sizeof q);
  q.m = m, q.method = "DELETE", q.headers = headers, q.header_count = 2, q.body = wk_str(""), q.err = err;
  int got = kv_send(&q, key);
  if (got < 0) return false;
  if (removed) *removed = got == 1;
  return true;
}

bool wk_kv_map_delete(wk_kv_map *m, wk_bytes key, bool *removed, wk_kv_error *err) {
  return kv_delete_with(m, key, wk_kv_expect_any(), removed, err);
}

bool wk_kv_map_delete_if(wk_kv_map *m, wk_bytes key, uint64_t version, bool *removed, wk_kv_error *err) {
  return kv_delete_with(m, key, wk_kv_expect_version(version), removed, err);
}

static void keys_push(wk_kv_keys *keys, const void *p, size_t n) {
  keys->keys = xrealloc(keys->keys, sizeof(wk_bytes) * (keys->count + 1));
  keys->keys[keys->count++] = wk_bytes_dup(p, n);
}

/* The listing's decoder with the bounds of a page: at most `limit` keys, each at most
 * WK_KV_MAX_KEY_LEN, checked before a key is copied. */
static bool decode_listing_bounded(const void *p, size_t len, wk_shard_span **spans, size_t *span_count,
                                   wk_kv_keys *keys, uint32_t limit) {
  *spans = NULL;
  *span_count = 0;
  wk_reader r = wk_reader_of(p, len);
  uint64_t n;
  if (!wk_read_u64(&r, &n) || n > 4096) return false;
  wk_shard_span *out = xrealloc(NULL, sizeof *out * (n ? n : 1));
  for (uint64_t i = 0; i < n; i++) {
    uint64_t lo, has, hi;
    if (!wk_read_u64(&r, &lo) || !wk_read_u64(&r, &has) || !wk_read_u64(&r, &hi)) goto bad;
    if (has == 0 && hi == 0) out[i] = (wk_shard_span){lo, 0, true};
    else if (has == 1 && hi > lo) out[i] = (wk_shard_span){lo, hi, false};
    else goto bad;
  }
  const uint8_t *nested;
  size_t nn;
  if (!wk_read_bytes(&r, &nested, &nn)) goto bad;
  wk_reader k = wk_reader_of(nested, nn);
  uint64_t count;
  if (!wk_read_u64(&k, &count) || count > limit) goto bad;
  size_t before = keys->count;
  for (uint64_t i = 0; i < count; i++) {
    const uint8_t *key;
    size_t kn;
    if (!wk_read_bytes(&k, &key, &kn) || kn > WK_KV_MAX_KEY_LEN) {
      while (keys->count > before) free((void *)keys->keys[--keys->count].ptr);
      goto bad;
    }
    keys_push(keys, key, kn);
  }
  *spans = out;
  *span_count = n;
  return true;
bad:
  free(out);
  return false;
}

bool wk_kv_map_decode_listing(const void *p, size_t len, wk_shard_span **spans, size_t *span_count,
                              wk_kv_keys *keys) {
  return decode_listing_bounded(p, len, spans, span_count, keys, UINT32_MAX);
}

static int span_lo_cmp(const void *a, const void *b) {
  uint64_t x = ((const wk_shard_span *)a)->lo, y = ((const wk_shard_span *)b)->lo;
  return x < y ? -1 : x > y;
}

/* Whether spans cover every point exactly once. */
static bool covers_once(wk_shard_span *spans, size_t n) {
  qsort(spans, n, sizeof *spans, span_lo_cmp);
  uint64_t next = 0;
  bool end = false;
  for (size_t i = 0; i < n; i++) {
    if (end || spans[i].lo != next) return false;
    if (spans[i].unbounded) end = true;
    else next = spans[i].hi;
  }
  return end;
}

/* One shard's answer to a listing: its page into *out (at most `limit` keys
 * plus the page) and the ranges it serves into *spans; *complete is false when
 * it refuses. False on an error. */
static bool list_page(const char *target, wk_call_result *result, uint32_t limit, wk_kv_keys *out,
                      wk_shard_span **spans, size_t *span_count, bool *complete, wk_kv_error *err) {
  char failure[512], message[600];
  if (!wk_call_result_known(target, result, failure, sizeof failure)) {
    snprintf(message, sizeof message, "listing a shard: %s", failure);
    kv_fail(err, WK_KV_CALL, 0, message);
    return false;
  }
  const wk_call_response *r = &result->response;
  wk_shard_refusal a;
  if (wk_shard_parse_refusal(r->status, r->body.ptr, r->body.len, &a)) {
    *complete = false;
    return true;
  }
  if (r->status != 200) {
    kv_refused(err, r->status, r->body);
    return false;
  }
  wk_shard_span *s = NULL;
  size_t sn = 0;
  wk_kv_keys page = {0};
  if (!decode_listing_bounded(r->body.ptr, r->body.len, &s, &sn, &page, limit)) {
    /* Malformed, more keys than asked, or a key no store holds: not a shard's answer.
     * The decoder dropped the keys it copied; the array is ours. */
    wk_kv_keys_free(&page);
    kv_bad_reply(err);
    return false;
  }
  out->keys = xrealloc(out->keys, sizeof(wk_bytes) * (out->count + page.count + 1));
  if (page.count) memcpy(out->keys + out->count, page.keys, sizeof(wk_bytes) * page.count);
  out->count += page.count;
  free(page.keys);
  wk_kv_merge_keys(out, limit);
  *spans = xrealloc(*spans, sizeof **spans * (*span_count + sn + 1));
  if (sn) memcpy(*spans + *span_count, s, sizeof *s * sn);
  *span_count += sn;
  free(s);
  return true;
}

bool wk_kv_map_list(wk_kv_map *m, wk_bytes prefix, const wk_bytes *after, uint32_t limit, wk_kv_keys *out,
                    wk_kv_error *err) {
  out->keys = NULL;
  out->count = 0;
  wk_shard_error e;
  if (!wk_shard_names_valid(&m->names)) {
    shard_invalid(&e);
    kv_convert(err, &e);
    return false;
  }
  io_t io = {m->io, &m->names};
  uint64_t deadline = sat_add(io_now(io), m->retry_for_ms);
  char *prefix_hex = xrealloc(NULL, 2 * prefix.len + 1), *after_hex = xrealloc(NULL, after ? 2 * after->len + 1 : 1);
  wk_hex(prefix_hex, prefix.ptr, prefix.len);
  char *path = after ? format(WK_SHARD_PREFIX "kv/list?prefix=%s&limit=%" PRIu32 "&after=%s", prefix_hex, limit,
                              wk_hex(after_hex, after->ptr, after->len))
                     : format(WK_SHARD_PREFIX "kv/list?prefix=%s&limit=%" PRIu32, prefix_hex, limit);
  free(prefix_hex);
  free(after_hex);
  uint64_t wait = 50;
  bool ok = false, done = false;
  while (!done) {
    wk_directory_map map;
    if (!io_entries(io, &map, &e)) {
      kv_convert(err, &e);
      break;
    }
    /* Each shard the map names, once, in the map's order. */
    char (*targets)[WK_SHARD_ADDRESS_LEN] = xrealloc(NULL, (map.count + 1) * sizeof *targets);
    size_t target_count = 0;
    wk_shard_span *spans = NULL;
    size_t span_count = 0;
    bool complete = true, failed = false;
    for (size_t i = 0; i < map.count && !failed; i++) {
      bool seen = false;
      for (size_t j = 0; j < i; j++) seen = seen || strcmp(map.entries[j].target, map.entries[i].target) == 0;
      if (seen) continue;
      if (!target_of(&m->names, map.entries[i].target, targets[target_count++], &e)) {
        kv_convert(err, &e);
        failed = true;
      }
    }
    for (size_t at = 0; at < target_count && !failed; at += WK_CALL_MANY_MAX) {
      wk_call_entry calls[WK_CALL_MANY_MAX];
      wk_call_result results[WK_CALL_MANY_MAX];
      size_t n = target_count - at < WK_CALL_MANY_MAX ? target_count - at : WK_CALL_MANY_MAX;
      for (size_t i = 0; i < n; i++) calls[i] = (wk_call_entry){.address = targets[at + i], .path = path};
      wk_call_many(calls, n, results);
      for (size_t i = 0; i < n; i++) {
        if (!failed) {
          failed = !list_page(targets[at + i], &results[i], limit, out, &spans, &span_count, &complete, err);
        }
        wk_call_result_free(&results[i]);
      }
    }
    free(targets);
    wk_directory_map_free(&map);
    if (failed) {
      free(spans);
      break;
    }
    if (complete && covers_once(spans, span_count)) {
      free(spans);
      wk_kv_merge_keys(out, limit);
      ok = done = true;
      break;
    }
    free(spans);
    wk_kv_keys_free(out);
    out->keys = NULL;
    out->count = 0;
    uint64_t now = io_now(io);
    if (now >= deadline) {
      kv_fail(err, WK_KV_CLOSED, 0, "closed: the key's range is moving; try again");
      break;
    }
    io_sleep(io, min64(wait, deadline - now));
    wait = min64(wait * 2, 800);
  }
  free(path);
  if (!ok) {
    wk_kv_keys_free(out);
    out->keys = NULL;
    out->count = 0;
  }
  return ok;
}

/* ------------------------------------------------------------ the codecs */

void wk_shard_encode_ask(wk_writer *w, wk_shard_span span, bool merge, uint64_t at, bool keep_right) {
  wk_write_u64(w, span.lo);
  put_hi(w, span.hi, span.unbounded);
  wk_write_u64(w, merge ? 1 : 0);
  wk_write_u64(w, merge ? (keep_right ? 1 : 0) : at);
}

static void rd_granted(rd *r, wk_shard_granted *g) {
  g->op = rd_num(r);
  g->source = rd_text(r);
  g->target = rd_text(r);
  g->state = rd_text(r);
  g->begun = rd_num(r);
  g->ended = rd_opt(r, &g->has_ended);
}

void wk_shard_keeper_status_free(wk_shard_keeper_status *s) {
  mem_free(&s->mem_);
  memset(s, 0, sizeof *s);
}

bool wk_shard_decode_keeper_status(const void *p, size_t len, wk_shard_keeper_status *out) {
  memset(out, 0, sizeof *out);
  void *mem = NULL;
  rd r = rd_of(p, len, &mem);
  if (rd_num(&r) != 0) {
    out->has_current = true;
    rd_granted(&r, &out->current);
  }
  out->last_ended = rd_num(&r);
  uint64_t n = rd_num(&r);
  /* At most the 64 a keeper lists; any after them are trailing bytes. */
  size_t take = r.bad ? 0 : (size_t)min64(n, 64);
  out->changes = mem_alloc(&mem, sizeof(wk_shard_granted) * (take ? take : 1));
  for (size_t i = 0; i < take && !r.bad; i++) rd_granted(&r, &out->changes[i]);
  if (r.bad) {
    mem_free(&mem);
    memset(out, 0, sizeof *out);
    return false;
  }
  out->change_count = take;
  out->mem_ = mem;
  /* A keeper before 0.19 ends here. */
  out->unconfirmed = rd_num(&r) == 1 && !r.bad;
  return true;
}

void wk_shard_status_free(wk_shard_status *s) {
  mem_free(&s->mem_);
  memset(s, 0, sizeof *s);
}

bool wk_shard_decode_status(const void *p, size_t len, wk_shard_status *out) {
  memset(out, 0, sizeof *out);
  void *mem = NULL;
  rd r = rd_of(p, len, &mem);
  uint64_t has = rd_num(&r);
  if (has == 1) {
    wk_shard_change_status *c = &out->change;
    out->has_change = true;
    c->source = rd_num(&r) == 1;
    c->op = rd_opt(&r, &c->has_op);
    c->request = rd_bytes(&r);
    c->step = rd_text(&r);
    c->round = rd_num(&r);
    c->span.lo = rd_num(&r);
    rd_span_hi(&r, &c->span);
    c->peer = rd_text(&r);
    c->delta = rd_num(&r);
    c->stalled = rd_num(&r) == 1;
    c->closed_ms = rd_num(&r);
    c->reopenings = rd_num(&r);
    c->pages = rd_num(&r);
  } else if (has != 0) {
    r.bad = true;
  }
  uint64_t n = rd_num(&r);
  /* At most the 16 a shard lists; any after them are trailing bytes. */
  size_t take = r.bad ? 0 : (size_t)min64(n, 16);
  out->outcomes = mem_alloc(&mem, sizeof(wk_shard_outcome) * (take ? take : 1));
  for (size_t i = 0; i < take && !r.bad; i++) {
    wk_shard_outcome *o = &out->outcomes[i];
    o->request = rd_bytes(&r);
    o->op = rd_opt(&r, &o->has_op);
    o->result = rd_text(&r);
  }
  if (r.bad) {
    mem_free(&mem);
    memset(out, 0, sizeof *out);
    return false;
  }
  out->outcome_count = take;
  out->mem_ = mem;
  return true;
}

void wk_shard_view_free(wk_shard_view *v) {
  mem_free(&v->mem_);
  memset(v, 0, sizeof *v);
}

bool wk_shard_view_size(const wk_shard_view *v, uint64_t *rows, uint64_t *bytes) {
  uint64_t r = 0, b = 0;
  for (size_t i = 0; i < v->range_count; i++) {
    if (!v->ranges[i].has_rows || !v->ranges[i].has_bytes) return false;
    r = sat_add(r, v->ranges[i].rows);
    b = sat_add(b, v->ranges[i].bytes);
  }
  *rows = r;
  *bytes = b;
  return true;
}

/* The decoded state, as a static string (one of the four). */
static const char *range_state(const char *s) {
  static const char *const states[] = {"serving", "closed", "incoming", "aside"};
  for (int i = 0; i < 4; i++)
    if (strcmp(s, states[i]) == 0) return states[i];
  return NULL;
}

bool wk_shard_decode_view(const void *p, size_t len, wk_shard_view *out) {
  memset(out, 0, sizeof *out);
  void *mem = NULL;
  rd r = rd_of(p, len, &mem);
  out->held = rd_num(&r) == 1;
  out->version = rd_num(&r);
  out->seen = rd_num(&r);
  out->ended = rd_num(&r);
  uint64_t n = rd_num(&r);
  size_t take = r.bad ? 0 : (size_t)min64(n, 4096);
  out->ranges = mem_alloc(&mem, sizeof(wk_shard_range_view) * (take ? take : 1));
  size_t got = 0;
  for (; got < take && !r.bad; got++) {
    wk_shard_range_view *g = &out->ranges[got];
    g->span.lo = rd_num(&r);
    rd_span_hi(&r, &g->span);
    const char *state = rd_text(&r);
    g->state = r.bad ? "" : range_state(state);
    if (!g->state) r.bad = true, g->state = "";
    g->held = rd_num(&r) == 1;
    g->version = rd_num(&r);
    g->rows = rd_opt(&r, &g->has_rows);
    g->bytes = rd_opt(&r, &g->has_bytes);
  }
  uint64_t has = rd_num(&r);
  if (has == 1) {
    wk_shard_change_view *c = &out->change;
    out->has_change = true;
    c->source = rd_num(&r) == 1;
    c->op = rd_opt(&r, &c->has_op);
    c->step = rd_text(&r);
    c->kind = rd_text(&r);
    c->span.lo = rd_num(&r);
    rd_span_hi(&r, &c->span);
    c->peer = rd_text(&r);
    c->round = rd_num(&r);
    c->sealed = rd_num(&r);
  } else if (has != 0) {
    r.bad = true;
  }
  if (r.bad) {
    mem_free(&mem);
    memset(out, 0, sizeof *out);
    return false;
  }
  out->range_count = got;
  out->mem_ = mem;
  return true;
}

/* ------------------------------------------------------------- the policy */

wk_shard_policy wk_shard_default_policy(void) {
  wk_shard_policy p = {300000, 64ull << 20, 16ull << 20, 6, 600000, 64, 0, 3, 0};
  return p;
}

const char *wk_shard_policy_check(const wk_shard_policy *p) {
  if (p->split_above == 0 || p->merge_below > p->split_above / 2) return "merge_below must be at most half of split_above";
  if (p->merge_after == 0 || p->reopen_limit == 0 || p->interval_ms == 0)
    return "merge_after, reopen_limit and interval must be above 0";
  if (p->gap_ms < p->interval_ms) return "gap must be at least one interval";
  if (p->max_shards == 0 || p->max_shards > WK_DIRECTORY_MAX_ENTRIES) return "max_shards must be 1 to 4096";
  if (p->min_shards > p->max_shards) return "min_shards must be at most max_shards";
  if (p->max_numbers != 0 && p->max_numbers < p->max_shards) return "max_numbers must be at least max_shards";
  if (p->interval_ms < 60000 || p->interval_ms > 3600000) return "interval must be 1 min to 1 h";
  if (p->split_above < (1u << 20)) return "split_above must be at least 1 MiB";
  return NULL;
}

void wk_shard_encode_auto(wk_writer *w, const wk_shard_policy *p) {
  if (!p) {
    wk_write_u64(w, 0);
    return;
  }
  wk_write_u64(w, 1);
  const uint64_t fields[] = {p->interval_ms, p->split_above, p->merge_below, p->merge_after, p->gap_ms,
                             p->max_shards,  p->min_shards,  p->reopen_limit, p->max_numbers};
  for (int i = 0; i < 9; i++) wk_write_u64(w, fields[i]);
}

void wk_shard_auto_status_free(wk_shard_auto_status *s) {
  mem_free(&s->mem_);
  memset(s, 0, sizeof *s);
}

bool wk_shard_decode_auto_status(const void *p, size_t len, wk_shard_auto_status *out) {
  memset(out, 0, sizeof *out);
  void *mem = NULL;
  rd r = rd_of(p, len, &mem);
  uint64_t state = rd_num(&r);
  out->reason = rd_text(&r);
  out->line = rd_text(&r);
  out->stopped_at = rd_num(&r);
  static const char *const states[] = {"off", "on", "stopped"};
  if (state > 2) r.bad = true;
  else out->state = states[state];
  uint64_t has = rd_num(&r);
  if (has == 1) {
    out->has_policy = true;
    uint64_t *f[] = {&out->policy.interval_ms, &out->policy.split_above, &out->policy.merge_below,
                     &out->policy.merge_after, &out->policy.gap_ms,      &out->policy.max_shards,
                     &out->policy.min_shards,  &out->policy.reopen_limit, &out->policy.max_numbers};
    for (int i = 0; i < 9; i++) *f[i] = rd_num(&r);
  } else if (has != 0) {
    r.bad = true;
  }
  out->last_at = rd_num(&r);
  out->found = rd_text(&r);
  if (r.bad) {
    mem_free(&mem);
    memset(out, 0, sizeof *out);
    return false;
  }
  out->mem_ = mem;
  return true;
}

/* ------------------------------------------------------------- the admin */

/* How long one setup or boundary move works before it answers not built. */
#define SETUP_FOR_MS 20000

wk_shard_admin wk_shard_admin_of(const char *class_name, const char *map) {
  wk_shard_admin a = {wk_shard_names_of(class_name, map), NULL};
  return a;
}

static io_t admin_io(const wk_shard_admin *a) {
  io_t io = {a->io, &a->names};
  return io;
}

/* One admin call; its 200 in *r (free it). */
static bool admin_do(const char *address, const char *op, const wk_writer *body, wk_call_response *r,
                     wk_shard_error *err) {
  char path[64], failure[512];
  snprintf(path, sizeof path, WK_SHARD_PREFIX "%s", op);
  if (!call(address, "POST", path, NULL, 0, body ? body->ptr : NULL, body ? body->len : 0, r, failure,
            sizeof failure))
    return shard_fail(err, WK_SHARD_CALL, failure);
  if (r->status != 200) {
    wk_shard_answer_error(r->status, r->body, err);
    wk_call_response_free(r);
    return false;
  }
  return true;
}

/* An admin call whose answer is ignored. */
static bool admin_send(const char *address, const char *op, const wk_writer *body, wk_shard_error *err) {
  wk_call_response r;
  if (!admin_do(address, op, body, &r, err)) return false;
  wk_call_response_free(&r);
  return true;
}

bool wk_shard_admin_entries(const wk_shard_admin *a, wk_directory_map *out, wk_shard_error *err) {
  memset(out, 0, sizeof *out);
  if (!wk_shard_names_valid(&a->names)) return shard_invalid(err);
  return io_entries(admin_io(a), out, err);
}

static bool keeper_status(const wk_shard_admin *a, wk_shard_keeper_status *out, wk_shard_error *err) {
  memset(out, 0, sizeof *out);
  char keeper[WK_SHARD_ADDRESS_LEN];
  wk_call_response r;
  /* The body asks a keeper of 0.19 for all that it says; one before it reads none. */
  wk_writer more = {0};
  wk_write_u64(&more, 19);
  bool sent = admin_do(wk_shard_keeper_address(&a->names, keeper), "status", &more, &r, err);
  free(more.ptr);
  if (!sent) return false;
  bool ok = wk_shard_decode_keeper_status(r.body.ptr, r.body.len, out);
  wk_call_response_free(&r);
  return ok ? true : shard_invalid(err);
}

static bool shard_status(const char *address, wk_shard_status *out, wk_shard_error *err) {
  memset(out, 0, sizeof *out);
  wk_call_response r;
  if (!admin_do(address, "status", NULL, &r, err)) return false;
  bool ok = wk_shard_decode_status(r.body.ptr, r.body.len, out);
  wk_call_response_free(&r);
  return ok ? true : shard_invalid(err);
}

static bool inspect(const char *address, wk_shard_view *out, wk_shard_error *err) {
  memset(out, 0, sizeof *out);
  wk_call_response r;
  if (!admin_do(address, "inspect", NULL, &r, err)) return false;
  bool ok = wk_shard_decode_view(r.body.ptr, r.body.len, out);
  wk_call_response_free(&r);
  return ok ? true : shard_invalid(err);
}

void wk_shard_admin_status_free(wk_shard_admin_status *s) {
  wk_shard_keeper_status_free(&s->keeper);
  wk_directory_map_free(&s->map);
  wk_shard_auto_status_free(&s->auto_status);
  wk_shard_status_free(&s->source);
  mem_free(&s->mem_);
  memset(s, 0, sizeof *s);
}

static bool send_auto(const wk_shard_admin *a, const char *op, const wk_writer *body, wk_shard_auto_status *out,
                      wk_shard_error *err) {
  memset(out, 0, sizeof *out);
  char keeper[WK_SHARD_ADDRESS_LEN], path[64], failure[512];
  snprintf(path, sizeof path, WK_SHARD_PREFIX "%s", op);
  wk_call_response r;
  if (!call(wk_shard_keeper_address(&a->names, keeper), "POST", path, NULL, 0, body ? body->ptr : NULL,
            body ? body->len : 0, &r, failure, sizeof failure))
    return shard_fail(err, WK_SHARD_CALL, failure);
  bool ok = true;
  if (r.status == 404) {
    /* A keeper before 0.17 has no policy route. */
    if (strcmp(op, "policy") == 0) {
      out->state = "off";
      out->reason = out->line = out->found = "";
    } else {
      ok = shard_fail(err, WK_SHARD_REFUSED, "the keeper has no policy: its class runs an SDK without one");
    }
  } else if (r.status != 200) {
    wk_shard_answer_error(r.status, r.body, err);
    ok = false;
  } else if (!wk_shard_decode_auto_status(r.body.ptr, r.body.len, out)) {
    ok = shard_invalid(err);
  }
  wk_call_response_free(&r);
  return ok;
}

bool wk_shard_admin_summary(const wk_shard_admin *a, wk_shard_admin_status *out, wk_shard_error *err) {
  memset(out, 0, sizeof *out);
  if (!wk_shard_names_valid(&a->names)) return shard_invalid(err);
  bool ok = keeper_status(a, &out->keeper, err) && wk_shard_admin_entries(a, &out->map, err) &&
            send_auto(a, "policy", NULL, &out->auto_status, err);
  out->has_auto = ok;
  if (!ok) wk_shard_admin_status_free(out);
  return ok;
}

bool wk_shard_admin_source(const wk_shard_admin *a, wk_shard_admin_status *out, wk_shard_error *err) {
  memset(out, 0, sizeof *out);
  if (!wk_shard_names_valid(&a->names)) return shard_invalid(err);
  bool ok = keeper_status(a, &out->keeper, err);
  if (ok && out->keeper.has_current) {
    ok = shard_status(out->keeper.current.source, &out->source, err);
    out->has_source = ok;
  }
  ok = ok && wk_shard_admin_entries(a, &out->map, err);
  if (!ok) wk_shard_admin_status_free(out);
  return ok;
}

/* The size of each shard the map names, in its order. */
static void sizes_of(wk_shard_admin_status *out) {
  const wk_directory_map *m = &out->map;
  out->shards = mem_alloc(&out->mem_, sizeof(wk_shard_size) * (m->count ? m->count : 1));
  out->shard_count = 0;
  for (size_t i = 0; i < m->count; i++) {
    bool before = false;
    for (size_t j = 0; j < i; j++) before = before || strcmp(m->entries[j].target, m->entries[i].target) == 0;
    if (before) continue;
    wk_shard_size *s = &out->shards[out->shard_count++];
    s->shard = m->entries[i].target;
    /* A shard of an SDK before 0.16 has no inspect: no size. */
    wk_shard_view v;
    if (inspect(m->entries[i].target, &v, NULL)) {
      s->has_size = wk_shard_view_size(&v, &s->rows, &s->bytes);
      wk_shard_view_free(&v);
    }
  }
}

bool wk_shard_admin_sizes(const wk_shard_admin *a, wk_shard_admin_status *out, wk_shard_error *err) {
  memset(out, 0, sizeof *out);
  if (!wk_shard_admin_entries(a, &out->map, err)) return false;
  sizes_of(out);
  return true;
}

bool wk_shard_admin_get_status(const wk_shard_admin *a, wk_shard_admin_status *out, wk_shard_error *err) {
  if (!wk_shard_admin_source(a, out, err)) return false;
  sizes_of(out);
  return true;
}

bool wk_shard_admin_cancel(const wk_shard_admin *a, uint64_t op, bool *cancelled, wk_shard_error *err) {
  if (cancelled) *cancelled = false;
  if (!wk_shard_names_valid(&a->names)) return shard_invalid(err);
  wk_shard_keeper_status k;
  if (!keeper_status(a, &k, err)) return false;
  bool ok = true;
  if (k.has_current && k.current.op == op) {
    wk_writer w = {0};
    wk_write_u64(&w, op);
    wk_write_bytes(&w, "", 0);
    ok = admin_send(k.current.source, "cancel", &w, err);
    free(w.ptr);
    if (ok && cancelled) *cancelled = true;
  }
  wk_shard_keeper_status_free(&k);
  return ok;
}

/* The entry at lo, copied (free *out). */
static bool entry_at(const wk_shard_admin *a, uint64_t lo, wk_directory_map *out, wk_shard_error *err) {
  wk_directory_map m;
  if (!wk_shard_admin_entries(a, &m, err)) return false;
  for (size_t i = 0; i < m.count; i++)
    if (m.entries[i].lo == lo) {
      wk_directory_map one = {m.version, &m.entries[i], 1, NULL};
      *out = wk_directory_map_copy(&one);
      wk_directory_map_free(&m);
      return true;
    }
  wk_directory_map_free(&m);
  return shard_fail(err, WK_SHARD_REFUSED, "the map has no entry at that lo");
}

/* Asks the entry's shard to start the change, and waits for its op. */
static bool start(const wk_shard_admin *a, const wk_directory_entry *e, const wk_writer *ask, uint64_t *op,
                  wk_shard_error *err) {
  io_t io = admin_io(a);
  char target[WK_SHARD_ADDRESS_LEN];
  if (!target_of(&a->names, e->target, target, err)) return false;
  wk_call_response r;
  if (!admin_do(target, "start", ask, &r, err)) return false;
  wk_reader rr = wk_reader_of(r.body.ptr, r.body.len);
  const uint8_t *p;
  size_t n;
  bool ok = wk_read_bytes(&rr, &p, &n);
  wk_bytes request = ok ? wk_bytes_dup(p, n) : wk_str("");
  wk_call_response_free(&r);
  if (!ok) return shard_invalid(err);
  uint64_t deadline = io_now(io) + WK_SHARD_RETRY_FOR_MS;
  bool done = false;
  ok = false;
  while (!done) {
    wk_shard_status s;
    if (!shard_status(target, &s, err)) break;
    if (s.has_change && s.change.request.len == request.len &&
        memcmp(s.change.request.ptr, request.ptr, request.len) == 0 && s.change.has_op) {
      if (op) *op = s.change.op;
      ok = done = true;
    }
    for (size_t i = 0; !done && i < s.outcome_count; i++) {
      const wk_shard_outcome *o = &s.outcomes[i];
      if (o->request.len != request.len || memcmp(o->request.ptr, request.ptr, request.len) != 0) continue;
      done = true;
      if (o->has_op && strcmp(o->result, "done") == 0) {
        if (op) *op = o->op;
        ok = true;
      } else {
        shard_fail(err, strncmp(o->result, "refused: busy", 13) == 0 ? WK_SHARD_BUSY : WK_SHARD_REFUSED, o->result);
      }
    }
    wk_shard_status_free(&s);
    if (done) break;
    if (io_now(io) >= deadline) {
      shard_fail(err, WK_SHARD_CALL, "the change was not granted in time");
      break;
    }
    io_sleep(io, 20);
  }
  free((void *)request.ptr);
  return ok;
}

bool wk_shard_admin_split(const wk_shard_admin *a, uint64_t lo, uint64_t at, uint64_t *op, wk_shard_error *err) {
  wk_directory_map one;
  if (!entry_at(a, lo, &one, err)) return false;
  const wk_directory_entry *e = &one.entries[0];
  bool ok;
  if (at <= lo || (!e->unbounded && at >= e->hi)) {
    ok = shard_invalid(err);
  } else {
    wk_writer w = {0};
    wk_shard_encode_ask(&w, entry_span(e), false, at, false);
    ok = start(a, e, &w, op, err);
    free(w.ptr);
  }
  wk_directory_map_free(&one);
  return ok;
}

bool wk_shard_admin_merge(const wk_shard_admin *a, uint64_t lo, bool keep_right, uint64_t *op,
                          wk_shard_error *err) {
  wk_directory_map one;
  if (!entry_at(a, lo, &one, err)) return false;
  wk_writer w = {0};
  wk_shard_encode_ask(&w, entry_span(&one.entries[0]), true, 0, keep_right);
  bool ok = start(a, &one.entries[0], &w, op, err);
  free(w.ptr);
  wk_directory_map_free(&one);
  return ok;
}

/* Waits while the keeper's change in progress is op, until deadline. */
static bool wait_while(const wk_shard_admin *a, uint64_t op, uint64_t deadline, wk_shard_error *err) {
  io_t io = admin_io(a);
  for (;;) {
    wk_shard_keeper_status k;
    if (!keeper_status(a, &k, err)) return false;
    bool going = k.has_current && k.current.op == op;
    wk_shard_keeper_status_free(&k);
    if (!going || io_now(io) >= deadline) return true;
    io_sleep(io, 20);
  }
}

/* The keeper's answer to setup. A keeper of 0.19 that has no map yet, over one
 * that looks new, stores nothing and wants to know first whether the map has
 * lived, which the first shard says (ADR 0058, section 4). It is asked from
 * here: the keeper and that shard would wait for each other. */
static bool set_up(const wk_shard_admin *a, uint64_t n, wk_call_response *r, wk_shard_error *err) {
  static const char ask[] = "ask the first shard whether the map has lived";
  char keeper[WK_SHARD_ADDRESS_LEN], first[WK_SHARD_ADDRESS_LEN], failure[512];
  wk_shard_keeper_address(&a->names, keeper);
  wk_writer w = {0};
  wk_write_u64(&w, n);
  wk_write_bytes(&w, a->names.directory_class, strlen(a->names.directory_class));
  if (!call(keeper, "POST", WK_SHARD_PREFIX "setup", NULL, 0, w.ptr, w.len, r, failure, sizeof failure)) {
    free(w.ptr);
    return shard_fail(err, WK_SHARD_CALL, failure);
  }
  if (r->status == 409 && r->body.len >= sizeof ask - 1 && memcmp(r->body.ptr, ask, sizeof ask - 1) == 0) {
    wk_call_response_free(r);
    if (!call(wk_shard_address(&a->names, 0, first), "POST", WK_SHARD_PREFIX "lived", NULL, 0, NULL, 0, r,
              failure, sizeof failure)) {
      free(w.ptr);
      return shard_fail(err, WK_SHARD_CALL, failure);
    }
    /* One of code from before the question: not known, so it has. */
    uint64_t lived = 1;
    wk_reader rr = wk_reader_of(r->body.ptr, r->body.len);
    bool ok = r->status == 404 || r->status == 200;
    if (!ok) wk_shard_answer_error(r->status, r->body, err);
    if (r->status == 200 && !wk_read_u64(&rr, &lived)) ok = shard_invalid(err);
    wk_call_response_free(r);
    wk_write_u64(&w, lived != 0);
    ok = ok && admin_do(keeper, "setup", &w, r, err);
    free(w.ptr);
    return ok;
  }
  free(w.ptr);
  if (r->status == 200) return true;
  wk_shard_answer_error(r->status, r->body, err);
  wk_call_response_free(r);
  return false;
}

bool wk_shard_admin_setup(const wk_shard_admin *a, uint64_t n, uint64_t *have_out, wk_shard_error *err) {
  if (!wk_shard_names_valid(&a->names) || n < 1 || n > WK_SHARD_MAX_SHAPE) return shard_invalid(err);
  io_t io = admin_io(a);
  wk_call_response r;
  if (!set_up(a, n, &r, err)) return false;
  wk_reader rr = wk_reader_of(r.body.ptr, r.body.len);
  uint64_t have;
  bool ok = wk_read_u64(&rr, &have);
  wk_call_response_free(&r);
  if (!ok) return shard_invalid(err);
  uint64_t deadline = io_now(io) + SETUP_FOR_MS;
  while (have < n) {
    wk_shard_keeper_status k;
    if (!keeper_status(a, &k, err)) return false;
    uint64_t op = 0;
    bool current = k.has_current;
    if (current) op = k.current.op;
    wk_shard_keeper_status_free(&k);
    if (!current) {
      wk_directory_map m;
      if (!wk_shard_admin_entries(a, &m, err)) return false;
      uint64_t lo, at;
      bool cut = wk_shard_widest_cut(&m, &lo, &at);
      wk_directory_map_free(&m);
      if (!cut) return shard_invalid(err);
      if (!wk_shard_admin_split(a, lo, at, &op, err)) return false;
    }
    if (!wait_while(a, op, deadline, err)) return false;
    wk_directory_map m;
    if (!wk_shard_admin_entries(a, &m, err)) return false;
    have = m.count;
    wk_directory_map_free(&m);
    if (io_now(io) >= deadline && have < n) break;
  }
  if (have < n) {
    char message[128];
    snprintf(message, sizeof message, "the map has %" PRIu64 " of %" PRIu64 " entries; run setup again", have, n);
    return shard_fail(err, WK_SHARD_NOT_BUILT, message);
  }
  if (have_out) *have_out = have;
  return true;
}

bool wk_shard_next_boundary_step(const wk_directory_map *m, const char *last_source, const char *last_target,
                                 uint64_t lo, uint64_t at, wk_shard_boundary_step *out, wk_shard_error *err) {
  memset(out, 0, sizeof *out);
  size_t i = 0;
  while (i < m->count && m->entries[i].lo != lo) i++;
  if (i == m->count) return shard_fail(err, WK_SHARD_REFUSED, "the map has no entry at that lo");
  const wk_directory_entry *e = &m->entries[i];
  if (e->unbounded) return shard_fail(err, WK_SHARD_INVALID, "the last entry has no boundary after it");
  if (i + 1 >= m->count) return shard_invalid(err);
  uint64_t b = e->hi;
  const wk_directory_entry *next = &m->entries[i + 1];
  if (at <= lo || (!next->unbounded && at > next->hi))
    return shard_fail(err, WK_SHARD_INVALID, "at must lie above lo and at most at the next entry's end");
  if (at == b) {
    bool pending = last_source && last_target && strcmp(last_source, e->target) == 0 &&
                   strcmp(last_target, next->target) == 0 && i + 2 < m->count;
    if (pending) out->merge = true, out->lo = at, out->keep_right = true;
    else out->done = true;
    return true;
  }
  if (at < b) out->lo = lo, out->at = at;
  else if (!next->unbounded && next->hi == at) out->merge = true, out->lo = b;
  else out->lo = b, out->at = at;
  return true;
}

bool wk_shard_admin_move_boundary(const wk_shard_admin *a, uint64_t lo, uint64_t at, wk_shard_error *err) {
  if (!wk_shard_names_valid(&a->names)) return shard_invalid(err);
  io_t io = admin_io(a);
  uint64_t deadline = io_now(io) + SETUP_FOR_MS;
  for (;;) {
    wk_shard_keeper_status k;
    if (!keeper_status(a, &k, err)) return false;
    if (k.has_current) {
      uint64_t op = k.current.op;
      wk_shard_keeper_status_free(&k);
      if (!wait_while(a, op, deadline, err)) return false;
    } else {
      wk_directory_map m;
      if (!wk_shard_admin_entries(a, &m, err)) {
        wk_shard_keeper_status_free(&k);
        return false;
      }
      const wk_shard_granted *last = NULL;
      for (size_t i = 0; i < k.change_count; i++)
        if (!last || k.changes[i].op > last->op) last = &k.changes[i];
      wk_shard_boundary_step step;
      bool ok = wk_shard_next_boundary_step(&m, last ? last->source : NULL, last ? last->target : NULL, lo, at,
                                            &step, err);
      wk_directory_map_free(&m);
      wk_shard_keeper_status_free(&k);
      if (!ok) return false;
      if (step.done) return true;
      uint64_t op = 0;
      ok = step.merge ? wk_shard_admin_merge(a, step.lo, step.keep_right, &op, err)
                      : wk_shard_admin_split(a, step.lo, step.at, &op, err);
      if (!ok || !wait_while(a, op, deadline, err)) return false;
    }
    if (io_now(io) >= deadline)
      return shard_fail(err, WK_SHARD_NOT_BUILT, "the boundary is still moving; run move_boundary again");
  }
}

bool wk_shard_admin_policy(const wk_shard_admin *a, wk_shard_auto_status *out, wk_shard_error *err) {
  memset(out, 0, sizeof *out);
  if (!wk_shard_names_valid(&a->names)) return shard_invalid(err);
  return send_auto(a, "policy", NULL, out, err);
}

bool wk_shard_admin_auto(const wk_shard_admin *a, const wk_shard_policy *p, wk_shard_auto_status *out,
                         wk_shard_error *err) {
  memset(out, 0, sizeof *out);
  if (!wk_shard_names_valid(&a->names)) return shard_invalid(err);
  const char *why = wk_shard_policy_check(p);
  if (why) return shard_fail(err, WK_SHARD_INVALID, why);
  wk_directory_map m;
  if (!wk_shard_admin_entries(a, &m, err)) return false;
  bool ok = true;
  if (m.count > 0) {
    const wk_directory_entry *e = &m.entries[0];
    wk_shard_view v;
    char message[600], failure[512];
    if (!inspect(e->target, &v, err)) {
      ok = false;
    } else {
      uint64_t rows, bytes;
      if (!wk_shard_view_size(&v, &rows, &bytes)) {
        snprintf(message, sizeof message,
                 "%s reports no size: a map whose store counts no bytes cannot have a policy", e->target);
        ok = shard_fail(err, WK_SHARD_REFUSED, message);
      }
      wk_shard_view_free(&v);
    }
    if (ok) {
      /* And names where to cut: a shard before 0.17 has no middle route. */
      wk_writer w = {0};
      wk_write_u64(&w, e->lo);
      put_hi(&w, e->hi, e->unbounded);
      wk_call_response r;
      if (!call(e->target, "POST", WK_SHARD_PREFIX "middle", NULL, 0, w.ptr, w.len, &r, failure, sizeof failure)) {
        ok = shard_fail(err, WK_SHARD_CALL, failure);
      } else {
        if (r.status == 404 || r.status == 501) {
          snprintf(message, sizeof message,
                   "%s names no middle: its class runs an SDK before 0.17, or its store cannot split", e->target);
          ok = shard_fail(err, WK_SHARD_REFUSED, message);
        }
        wk_call_response_free(&r);
      }
      free(w.ptr);
    }
  }
  wk_directory_map_free(&m);
  if (!ok) return false;
  wk_writer w = {0};
  wk_shard_encode_auto(&w, p);
  ok = send_auto(a, "auto", &w, out, err);
  free(w.ptr);
  return ok;
}

bool wk_shard_admin_auto_off(const wk_shard_admin *a, wk_shard_auto_status *out, wk_shard_error *err) {
  memset(out, 0, sizeof *out);
  if (!wk_shard_names_valid(&a->names)) return shard_invalid(err);
  wk_writer w = {0};
  wk_shard_encode_auto(&w, NULL);
  bool ok = send_auto(a, "auto", &w, out, err);
  free(w.ptr);
  return ok;
}

/* ---------------------------------------------------------------- room */

#define ROOM_PREFIX "/wasmkeep-room/v1/"

wk_room wk_room_client(const char *address) {
  wk_room r = {address, NULL};
  return r;
}

char *wk_room_pusher(const wk_room *room) {
  const char *slash = strchr(room->address, '/');
  return format("%s%s", room->pusher ? "" : "pusher/",
                room->pusher ? room->pusher : slash ? slash + 1 : room->address);
}

static bool room_fail(wk_room_error *err, uint16_t status, bool called, const char *message) {
  if (!err) return false;
  err->status = status;
  err->called = called;
  if (status) snprintf(err->message, sizeof err->message, "room answered %u", (unsigned)status);
  else snprintf(err->message, sizeof err->message, "%s", message);
  return false;
}

/* The room's answer cannot be read. */
static bool room_bad(wk_room_error *err) { return room_fail(err, 0, true, "invalid room protocol"); }

/* One call to the room; its 200 body in *r (free it). Takes the request. */
static bool room_do(const wk_room *room, const char *op, wk_writer *w, wk_call_response *r, wk_room_error *err) {
  char path[64], failure[512];
  snprintf(path, sizeof path, ROOM_PREFIX "%s", op);
  bool ok = call(room->address, "POST", path, NULL, 0, w->ptr, w->len, r, failure, sizeof failure);
  free(w->ptr);
  if (!ok) return room_fail(err, 0, false, failure);
  if (r->status == 200) return true;
  room_fail(err, r->status, true, NULL);
  wk_call_response_free(r);
  return false;
}

bool wk_room_disconnect(const wk_room *room, const char *client, wk_room_disconnected *out, wk_room_error *err) {
  if (!*client) return room_fail(err, 0, false, "a client needs a name to be disconnected");
  wk_writer w = {0};
  wk_write_bytes(&w, client, strlen(client));
  char *pusher = wk_room_pusher(room), failure[512];
  wk_call_response r;
  bool ok = call(pusher, "POST", "/wasmkeep-pusher/v1/disconnect", NULL, 0, w.ptr, w.len, &r, failure, sizeof failure);
  free(w.ptr);
  free(pusher);
  if (!ok) return room_fail(err, 0, false, failure);
  if (r.status == 200) {
    rd d = rd_of(r.body.ptr, r.body.len, NULL);
    out->closed = rd_num(&d);
    out->moved = rd_num(&d);
    ok = !d.bad && wk_reader_empty(&d.r);
    wk_call_response_free(&r);
    return ok || room_bad(err);
  }
  room_fail(err, r.status, true, NULL);
  if (err && r.status == 404)
    snprintf(err->message, sizeof err->message, "the room's pusher is from an SDK before 0.22 and disconnects nobody");
  /* It says what went wrong, and at which edge. */
  else if (err && (r.status == 501 || r.status == 503) && r.body.len && wk_utf8_valid(r.body.ptr, r.body.len))
    snprintf(err->message, sizeof err->message, "%.*s", (int)(r.body.len < 511 ? r.body.len : 511), (const char *)r.body.ptr);
  else if (err)
    snprintf(err->message, sizeof err->message, "pusher answered %u", (unsigned)r.status);
  wk_call_response_free(&r);
  return false;
}

/* A number of at most `most`. */
static uint64_t rd_most(rd *r, uint64_t most) {
  uint64_t v = rd_num(r);
  if (v > most) r->bad = true;
  return r->bad ? 0 : v;
}

static wk_room_position rd_position(rd *r) {
  wk_room_position p;
  p.e = rd_num(r);
  p.n = rd_num(r);
  return p;
}

static void put_after(wk_writer *w, const wk_room_position *after) {
  wk_write_u64(w, after ? 1 : 0);
  if (after) {
    wk_write_u64(w, after->e);
    wk_write_u64(w, after->n);
  }
}

/* The pusher went idle and asks for a poke (ADR 0040, section 13). One that
 * fails three times is ignored: its own alarm (at most 60 s) covers it. */
static void room_poke(const wk_room *room) {
  char *pusher = wk_room_pusher(room);
  wk_writer w = {0};
  wk_write_u64(&w, 1);
  bool done = false;
  for (int i = 0; i < 3 && !done; i++) {
    char failure[512];
    wk_call_response r;
    if (!call(pusher, "POST", "/wasmkeep-pusher/v1/poke", NULL, 0, w.ptr, w.len, &r, failure, sizeof failure)) continue;
    done = r.status == 200;
    wk_call_response_free(&r);
  }
  free(w.ptr);
  free(pusher);
}

bool wk_room_publish(const wk_room *room, const wk_room_publish_message *messages, size_t count, wk_room_position *out,
                     wk_room_error *err) {
  wk_writer w = {0};
  wk_write_u64(&w, count);
  for (size_t i = 0; i < count; i++) {
    wk_write_u64(&w, messages[i].has_id ? 1 : 0);
    if (messages[i].has_id) wk_write_bytes(&w, messages[i].id.ptr, messages[i].id.len);
    wk_write_bytes(&w, messages[i].body.ptr, messages[i].body.len);
  }
  wk_call_response r;
  if (!room_do(room, "publish", &w, &r, err)) return false;
  rd b = rd_of(r.body.ptr, r.body.len, NULL);
  /* The room answers one position per message. */
  bool ok = rd_num(&b) == count;
  for (size_t i = 0; ok && i < count; i++) out[i] = rd_position(&b);
  /* A 0.6.0 room answers no poke field. */
  bool poke = ok && !wk_reader_empty(&b.r) && rd_most(&b, 1) == 1;
  ok = ok && !b.bad && wk_reader_empty(&b.r);
  wk_call_response_free(&r);
  if (!ok) return room_bad(err);
  if (poke) room_poke(room);
  return true;
}

void wk_room_history_free(wk_room_history_page *h) {
  mem_free(&h->mem_);
  memset(h, 0, sizeof *h);
}

bool wk_room_history(const wk_room *room, const wk_room_position *after, uint32_t limit, int64_t last,
                     wk_room_history_page *out, wk_room_error *err) {
  memset(out, 0, sizeof *out);
  wk_writer w = {0};
  put_after(&w, after);
  wk_write_u64(&w, limit);
  wk_write_u64(&w, last >= 0 ? 1 : 0);
  if (last >= 0) wk_write_u64(&w, (uint64_t)last);
  wk_call_response r;
  if (!room_do(room, "history", &w, &r, err)) return false;
  rd b = rd_of(r.body.ptr, r.body.len, &out->mem_);
  out->head = rd_position(&b);
  out->has_lost = rd_most(&b, 1) == 1;
  if (out->has_lost) {
    out->lost.e = rd_num(&b);
    out->lost.base = rd_num(&b);
  }
  out->has_reset = rd_most(&b, 1) == 1;
  if (out->has_reset) out->reset = rd_position(&b);
  out->more = rd_most(&b, 1) == 1;
  out->count = rd_most(&b, 2000);
  out->messages = mem_alloc(&out->mem_, sizeof *out->messages * (out->count ? out->count : 1));
  for (size_t i = 0; !b.bad && i < out->count; i++) {
    wk_room_message *m = &out->messages[i];
    m->position = rd_position(&b);
    m->at = rd_num(&b);
    m->has_id = rd_most(&b, 1) == 1;
    if (m->has_id) m->id = rd_bytes(&b);
    m->body = rd_bytes(&b);
    if (!wk_utf8_valid(m->id.ptr, m->id.len) || !wk_utf8_valid(m->body.ptr, m->body.len)) b.bad = true;
  }
  bool ok = !b.bad && wk_reader_empty(&b.r);
  wk_call_response_free(&r);
  if (ok) return true;
  wk_room_history_free(out);
  return room_bad(err);
}

bool wk_room_history_json(const wk_room *room, const wk_room_position *after, uint32_t limit, wk_call_response *out,
                          wk_room_error *err) {
  memset(out, 0, sizeof *out);
  wk_writer w = {0};
  put_after(&w, after);
  wk_write_u64(&w, limit);
  return room_do(room, "history-json", &w, out, err);
}

/* --------------------------------------------------------- the operator */

wk_map_operator wk_map_operator_of(const char *class_name, const char *map) {
  wk_map_operator o = {wk_shard_names_of(class_name, map)};
  return o;
}

void wk_map_answer_free(wk_map_answer *a) {
  mem_free(&a->mem_);
  memset(a, 0, sizeof *a);
}

const char *wk_map_no_operator(const wk_shard_names *n, char *out, size_t size) {
  snprintf(out, size,
           "the map %s has no operator, which checks and repairs it after a restore: deploy map-operator.wasm of "
           "the release as class operator",
           n->map);
  return out;
}

static void ask_begin(wk_writer *w, const wk_shard_names *n) {
  const char *names[] = {n->class_name, n->map, n->directory_class};
  for (int i = 0; i < 3; i++) wk_write_bytes(w, names[i], strlen(names[i]));
}

void wk_map_encode_check(wk_writer *w, const wk_shard_names *n, const uint64_t *highest) {
  ask_begin(w, n);
  wk_write_u64(w, highest ? sat_add(*highest, 1) : 0);
}

void wk_map_encode_repair(wk_writer *w, const wk_shard_names *n, uint64_t highest, wk_bytes accept, wk_bytes again) {
  ask_begin(w, n);
  wk_write_u64(w, highest);
  wk_write_bytes(w, accept.ptr, accept.len);
  wk_write_bytes(w, again.ptr, again.len);
}

void wk_map_encode_clear(wk_writer *w, const wk_shard_names *n, uint64_t highest, uint64_t shard, uint64_t lo,
                         const wk_map_drop *drop) {
  ask_begin(w, n);
  wk_write_u64(w, highest);
  wk_write_u64(w, shard);
  wk_write_u64(w, lo);
  wk_write_u64(w, drop ? 1 : 0);
  if (drop) {
    wk_write_u64(w, drop->rows);
    wk_write_bytes(w, drop->of, strlen(drop->of));
  }
}

/* A count of things that take at least `least` bytes each: no more than are left,
 * so that a count that lies allocates nothing. */
static size_t rd_count(rd *r, size_t least) {
  uint64_t n = rd_num(r);
  if (r->bad || n > r->r.len / least) {
    r->bad = true;
    return 0;
  }
  return (size_t)n;
}

static const char *const *rd_texts(rd *r, size_t *count) {
  *count = rd_count(r, 4);
  const char **all = mem_alloc(r->mem, sizeof *all * (*count ? *count : 1));
  for (size_t i = 0; i < *count && !r->bad; i++) all[i] = rd_text(r);
  return all;
}

bool wk_map_decode_answer(const void *p, size_t len, wk_map_answer *out) {
  memset(out, 0, sizeof *out);
  void *mem = NULL;
  rd r = rd_of(p, len, &mem);
  out->clean = rd_num(&r) == 1;
  out->line_count = rd_count(&r, 12);
  wk_map_finding *lines = mem_alloc(&mem, sizeof *lines * (out->line_count ? out->line_count : 1));
  for (size_t i = 0; i < out->line_count && !r.bad; i++) {
    lines[i].blocks = rd_num(&r) == 1;
    lines[i].text = rd_text(&r);
  }
  out->lines = lines;
  out->advice = rd_texts(&r, &out->advice_count);
  out->newer = rd_texts(&r, &out->newer_count);
  out->accept = rd_bytes(&r);
  out->again = rd_bytes(&r);
  out->waits = rd_text(&r);
  if (r.bad) {
    mem_free(&mem);
    memset(out, 0, sizeof *out);
    return false;
  }
  out->mem_ = mem;
  return true;
}

/* Sends w (freed) as op. */
static bool operate(const wk_map_operator *o, const char *op, wk_writer *w, wk_map_answer *out, wk_shard_error *err) {
  char address[WK_SHARD_ADDRESS_LEN], path[64], failure[512];
  wk_call_response r;
  snprintf(path, sizeof path, WK_MAP_OPERATOR_PREFIX "%s", op);
  bool sent = call(wk_shard_operator_address(&o->names, address), "POST", path, NULL, 0, w->ptr, w->len, &r, failure,
                   sizeof failure);
  free(w->ptr);
  if (!sent) {
    if (strncmp(failure, "invalid address", 15) != 0) return shard_fail(err, WK_SHARD_CALL, failure);
    return shard_fail(err, WK_SHARD_REFUSED, wk_map_no_operator(&o->names, failure, sizeof failure));
  }
  bool ok = false;
  if (r.status == 200) {
    ok = wk_map_decode_answer(r.body.ptr, r.body.len, out);
    if (!ok) shard_invalid(err);
  } else if (r.status == 503) {
    char text[512];
    wk_lossy(text, sizeof text, r.body.ptr, r.body.len);
    text[strcspn(text, "\n")] = 0;
    shard_fail(err, WK_SHARD_NOT_BUILT, text);
  } else {
    wk_shard_answer_error(r.status, r.body, err);
  }
  wk_call_response_free(&r);
  return ok;
}

bool wk_map_operator_check(const wk_map_operator *o, const uint64_t *highest, wk_map_answer *out,
                           wk_shard_error *err) {
  memset(out, 0, sizeof *out);
  if (!wk_shard_names_valid(&o->names)) return shard_invalid(err);
  wk_writer w = {0};
  wk_map_encode_check(&w, &o->names, highest);
  return operate(o, "check", &w, out, err);
}

bool wk_map_operator_repair(const wk_map_operator *o, uint64_t highest, wk_bytes accept, wk_bytes again,
                            wk_map_answer *out, wk_shard_error *err) {
  memset(out, 0, sizeof *out);
  if (!wk_shard_names_valid(&o->names)) return shard_invalid(err);
  wk_writer w = {0};
  wk_map_encode_repair(&w, &o->names, highest, accept, again);
  return operate(o, "repair", &w, out, err);
}

bool wk_map_operator_clear_aside(const wk_map_operator *o, uint64_t highest, uint64_t shard, uint64_t lo,
                                 const wk_map_drop *drop, wk_map_answer *out, wk_shard_error *err) {
  memset(out, 0, sizeof *out);
  if (!wk_shard_names_valid(&o->names)) return shard_invalid(err);
  wk_writer w = {0};
  wk_map_encode_clear(&w, &o->names, highest, shard, lo, drop);
  return operate(o, "clear-aside", &w, out, err);
}
