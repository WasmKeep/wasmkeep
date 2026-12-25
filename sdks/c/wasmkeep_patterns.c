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

/* The bytes as text, each invalid byte as U+FFFD (Go's strings.ToValidUTF8,
 * as the other SDKs show an answer), at most 400 bytes of it. */
static void lossy(char *out, size_t size, const void *p, size_t len) {
  const uint8_t *s = p;
  size_t o = 0;
  if (len > 400) len = 400;
  for (size_t i = 0; i < len && o + 4 < size;) {
    size_t n = s[i] < 0x80 ? 1 : (s[i] & 0xe0) == 0xc0 ? 2 : (s[i] & 0xf0) == 0xe0 ? 3 : (s[i] & 0xf8) == 0xf0 ? 4 : 0;
    if (n && i + n <= len && wk_utf8_valid(s + i, n)) {
      memcpy(out + o, s + i, n);
      o += n;
      i += n;
    } else {
      memcpy(out + o, "\xef\xbf\xbd", 3);
      o += 3;
      i++;
    }
  }
  out[o] = 0;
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
      lossy(said, sizeof said, r->body.ptr, r->body.len);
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

bool wk_directory_lookup(const wk_directory *d, uint64_t p, wk_directory_map *out, wk_directory_error *err) {
  memset(out, 0, sizeof *out);
  wk_writer w = {0};
  wk_write_u64(&w, p);
  wk_call_response r;
  bool ok = directory_do(d, "lookup", w.ptr, w.len, &r, err);
  free(w.ptr);
  if (!ok) return false;
  void *mem = NULL;
  rd rr = rd_of(r.body.ptr, r.body.len, &mem);
  wk_directory_entry *e = mem_alloc(&mem, sizeof *e);
  uint64_t version = rd_num(&rr);
  ok = !rr.bad && read_entry(&rr, e) && wk_reader_empty(&rr.r);
  wk_call_response_free(&r);
  if (!ok) {
    mem_free(&mem);
    directory_fail(err, 400, 0, INVALID_DIRECTORY);
    return false;
  }
  out->version = version;
  out->entries = e;
  out->count = 1;
  out->mem_ = mem;
  return true;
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
  lossy(text, sizeof text, r->body.ptr, r->body.len);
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
  char text[512];
  lossy(text, sizeof text, body.ptr, body.len);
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

static bool span_contains(wk_shard_span s, uint64_t p) { return s.lo <= p && (s.unbounded || p < s.hi); }
static bool span_eq(wk_shard_span a, wk_shard_span b) {
  return a.lo == b.lo && a.unbounded == b.unbounded && (a.unbounded || a.hi == b.hi);
}
static bool overlaps(wk_shard_span a, wk_shard_span b) {
  return (a.unbounded || b.lo < a.hi) && (b.unbounded || a.lo < b.hi);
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
  wk_kv_answered out = {m->answered[0] ? m->answered : NULL, m->has_answered_version, m->answered_version};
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
  const char *p = body.ptr;
  size_t n = body.len;
  while (n && (*p == ' ' || *p == '\t' || *p == '\n' || *p == '\r')) p++, n--;
  while (n && (p[n - 1] == ' ' || p[n - 1] == '\t' || p[n - 1] == '\n' || p[n - 1] == '\r')) n--;
  char text[512], message[600];
  lossy(text, sizeof text, p, n);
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
  snprintf(q->m->answered, sizeof q->m->answered, "%s", target);
  wk_bytes name, value;
  for (size_t i = 0; !q->m->has_answered_version && wk_call_response_header(&r, i, &name, &value); i++)
    q->m->has_answered_version = name.len == strlen(WK_SHARD_VERSION_HEADER) &&
                                 strncasecmp(name.ptr, WK_SHARD_VERSION_HEADER, name.len) == 0 &&
                                 decimal(value, &q->m->answered_version);
  bool get = strcmp(q->method, "GET") == 0, del = strcmp(q->method, "DELETE") == 0;
  wk_reader rr = wk_reader_of(r.body.ptr, r.body.len);
  q->result = -1;
  if (r.status == 200) {
    if (get) {
      if (wk_kv_map_decode_entry(r.body.ptr, r.body.len, &q->entry)) q->result = 1;
      else kv_bad_reply(q->err);
    } else if (wk_read_u64(&rr, &q->version)) {
      q->result = del ? (q->version == 1 ? 1 : 0) : 1;
    } else {
      kv_bad_reply(q->err);
    }
  } else if (r.status == 404 && get) {
    q->result = 0;
  } else if (r.status == 409 && !get) {
    kv_fail(q->err, WK_KV_CONFLICT, 0, "conflict: the key changed");
  } else {
    kv_refused(q->err, r.status, r.body);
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
  q->m->answered[0] = 0;
  q->m->has_answered_version = false;
  q->m->answered_version = 0;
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

/* ----------------------------------------------------------- the report */

bool wk_shard_line_blocks(const wk_shard_line *l) {
  return l->kind != WK_SHARD_LINE_ASIDE && l->kind != WK_SHARD_LINE_CHANGE && l->kind != WK_SHARD_LINE_NOT_HELD;
}

const char *wk_shard_line_format(const wk_shard_line *l, char *out, size_t size) {
  char sp[40];
  if (size == 0) return out; /* nothing may be written, not even a terminator */
  wk_shard_span_format(l->span, sp);
  switch (l->kind) {
    case WK_SHARD_LINE_NO_NUMBER: snprintf(out, size, "no-number"); break;
    case WK_SHARD_LINE_NO_MAP: snprintf(out, size, "no-map"); break;
    case WK_SHARD_LINE_NO_KEEPER: snprintf(out, size, "no-keeper"); break;
    case WK_SHARD_LINE_UNCONFIRMED: snprintf(out, size, "unconfirmed"); break;
    case WK_SHARD_LINE_SILENT: snprintf(out, size, "silent %" PRIu64, l->shard); break;
    case WK_SHARD_LINE_BEYOND: snprintf(out, size, "beyond %s", l->target); break;
    case WK_SHARD_LINE_TWO: {
      /* Bounded offsets: snprintf returns the length it wanted, so clamp the offset at the
       * end of the buffer instead of rescanning for a terminator. */
      int w = snprintf(out, size, "two %s ", sp);
      size_t at = w < 0 ? 0 : (size_t)w;
      for (size_t i = 0; i < l->shard_count && at < size - 1; i++) {
        w = snprintf(out + at, size - at, "%s%" PRIu64, i ? "," : "", l->shards[i]);
        if (w < 0) break;
        at += (size_t)w;
      }
      break;
    }
    case WK_SHARD_LINE_UNSERVED: snprintf(out, size, "none %s", sp); break;
    case WK_SHARD_LINE_INCOMING:
      snprintf(out, size, "incoming %" PRIu64 " %s sealed=%" PRIu64, l->shard, sp, l->sealed);
      break;
    case WK_SHARD_LINE_UNNAMED:
      snprintf(out, size, "unnamed %" PRIu64 " %s %s", l->shard, sp, l->named && *l->named ? l->named : "-");
      break;
    case WK_SHARD_LINE_GRANT: snprintf(out, size, "grant %" PRIu64 " %s", l->op, l->target); break;
    case WK_SHARD_LINE_UNGRANTED: snprintf(out, size, "ungranted %" PRIu64 " %" PRIu64, l->shard, l->op); break;
    case WK_SHARD_LINE_ORPHAN: snprintf(out, size, "orphan %" PRIu64 " %" PRIu64, l->shard, l->op); break;
    case WK_SHARD_LINE_BEHIND: snprintf(out, size, "behind %" PRIu64 " %" PRIu64, l->shard, l->op); break;
    case WK_SHARD_LINE_ASIDE: snprintf(out, size, "aside %" PRIu64 " %s", l->shard, sp); break;
    case WK_SHARD_LINE_CHANGE:
      snprintf(out, size, "change %" PRIu64 " %" PRIu64 " %s", l->shard, l->op, l->step);
      break;
    case WK_SHARD_LINE_NOT_HELD: snprintf(out, size, "not-held %" PRIu64, l->shard); break;
    case WK_SHARD_LINE_LOST: snprintf(out, size, "lost %" PRIu64 " %" PRIu64 " %s", l->shard, l->op, sp); break;
    case WK_SHARD_LINE_STALE: snprintf(out, size, "stale %" PRIu64 " %" PRIu64 " %s", l->shard, l->op, sp); break;
    default: snprintf(out, size, "?");
  }
  return out;
}

bool wk_shard_report_clean(const wk_shard_report *r) {
  if (!r->has_highest) return false;
  for (size_t i = 0; i < r->line_count; i++)
    if (wk_shard_line_blocks(&r->lines[i])) return false;
  return true;
}

void wk_shard_report_free(wk_shard_report *r) {
  for (size_t i = 0; r->shards && i < r->shard_count; i++)
    if (r->shards[i]) mem_free(&r->shards[i]->mem_);
  if (r->keeper) mem_free(&r->keeper->mem_);
  if (r->map) mem_free(&r->map->mem_);
  mem_free(&r->mem_);
  memset(r, 0, sizeof *r);
}

/* A growing list of lines (malloc'd while the analysis runs). */
typedef struct line_list {
  wk_shard_line *v;
  size_t n, cap;
} line_list;

static wk_shard_line *push_line(line_list *l, wk_shard_line_kind kind) {
  if (l->n == l->cap) {
    l->cap = l->cap ? 2 * l->cap : 16;
    l->v = xrealloc(l->v, sizeof *l->v * l->cap);
  }
  wk_shard_line *x = &l->v[l->n++];
  memset(x, 0, sizeof *x);
  x->kind = kind;
  x->target = x->named = x->step = "";
  return x;
}

/* Adds a segment's line, merged into the last one when they are the same
 * finding on adjacent segments. */
static void extend_line(line_list *l, const wk_shard_line *x) {
  if (l->n > 0) {
    wk_shard_line *last = &l->v[l->n - 1];
    if (last->kind == x->kind && !last->span.unbounded && last->span.hi == x->span.lo) {
      bool same = true;
      if (x->kind == WK_SHARD_LINE_TWO)
        same = last->shard_count == x->shard_count &&
               memcmp(last->shards, x->shards, sizeof(uint64_t) * x->shard_count) == 0;
      else if (x->kind == WK_SHARD_LINE_UNNAMED)
        same = last->shard == x->shard && strcmp(last->named, x->named) == 0;
      else if (x->kind == WK_SHARD_LINE_LOST || x->kind == WK_SHARD_LINE_STALE)
        same = last->shard == x->shard && last->op == x->op;
      if (same) {
        /* A range's count is the range's, not the segment's. */
        last->span.hi = x->span.hi;
        last->span.unbounded = x->span.unbounded;
        return;
      }
    }
  }
  *push_line(l, x->kind) = *x;
}

static void append_lines(line_list *to, const line_list *from) {
  for (size_t i = 0; i < from->n; i++) *push_line(to, from->v[i].kind) = from->v[i];
}

static int u64_cmp(const void *a, const void *b) {
  uint64_t x = *(const uint64_t *)a, y = *(const uint64_t *)b;
  return x < y ? -1 : x > y;
}

typedef struct analysis {
  const wk_shard_names *names;
  const wk_shard_report *r;
  uint64_t count;
} analysis;

static const wk_shard_view *seen_view(const analysis *a, uint64_t n) {
  return n < a->r->shard_count ? a->r->shards[n] : NULL;
}

static bool op_eq(bool ha, uint64_t a, bool hb, uint64_t b) { return ha && hb && a == b; }

/* A source's change in progress (not still asking for its grant). */
static bool moving_at(const analysis *a, uint64_t n) {
  const wk_shard_view *v = seen_view(a, n);
  return v && v->has_change && v->change.source && strcmp(v->change.step, "asked") != 0;
}

/* The keeper's grant of op to me, whose source asks again. */
static bool asked_again(const analysis *a, bool has_op, uint64_t op, const char *me) {
  const wk_shard_keeper_status *k = a->r->keeper;
  if (!k || !k->has_current || !has_op || k->current.op != op || strcmp(k->current.target, me) != 0) return false;
  uint64_t sn;
  if (!is_shard(a->names, k->current.source, &sn)) return false;
  const wk_shard_view *v = seen_view(a, sn);
  return v && v->has_change && v->change.source && strcmp(v->change.step, "asked") == 0 && !v->change.has_op;
}

static const wk_shard_range_view *range_at(const analysis *a, uint64_t n, uint64_t p) {
  const wk_shard_view *v = seen_view(a, n);
  if (!v) return NULL;
  for (size_t i = 0; i < v->range_count; i++)
    if (span_contains(v->ranges[i].span, p)) return &v->ranges[i];
  return NULL;
}

/* A change's target activated (an open change of that op, or the range
 * served there), or named by the map for all of the range. */
static bool activated_or_named(const analysis *a, const wk_shard_change_view *c, uint64_t op) {
  bool activated = false;
  uint64_t t;
  if (is_shard(a->names, c->peer, &t)) {
    const wk_shard_view *tv = seen_view(a, t);
    if (tv) {
      activated = tv->has_change && !tv->change.source && tv->change.has_op && tv->change.op == op &&
                  strcmp(tv->change.step, "open") == 0;
      for (size_t i = 0; i < tv->range_count; i++)
        if (strcmp(tv->ranges[i].state, "serving") == 0 && overlaps(tv->ranges[i].span, c->span)) activated = true;
    }
  }
  const wk_directory_map *m = a->r->map;
  bool named = m != NULL;
  for (size_t i = 0; m && i < m->count; i++)
    if (overlaps(entry_span(&m->entries[i]), c->span) && strcmp(m->entries[i].target, c->peer) != 0) named = false;
  return activated || named;
}

/* Past its commit, a change's range is the target's (#786). The target
 * holds the copy sealed in the source's round, which the source opens
 * again. */
static bool reopens(const analysis *a, const wk_shard_change_view *c) {
  uint64_t t;
  if (!is_shard(a->names, c->peer, &t)) return false;
  const wk_shard_view *v = seen_view(a, t);
  if (!v || !v->has_change) return false;
  const wk_shard_change_view *tc = &v->change;
  bool same_op = (!tc->has_op && !c->has_op) || (tc->has_op && c->has_op && tc->op == c->op);
  return !tc->source && same_op && strcmp(tc->step, "incoming") == 0 && tc->sealed != 0 && tc->sealed == c->round;
}

/* The newer of a found moving shard's change (-1: none) and shard n's: an
 * older one is a row a restore brought back with its shard. */
static int64_t newer(const analysis *a, int64_t found, uint64_t n) {
  if (found < 0) return (int64_t)n;
  const wk_shard_change_view *f = &seen_view(a, (uint64_t)found)->change, *c = &seen_view(a, n)->change;
  return c->has_op && (!f->has_op || c->op > f->op) ? (int64_t)n : found;
}

static bool past_seal(const char *step) {
  return strcmp(step, "sealed") == 0 || strcmp(step, "committed") == 0 || strcmp(step, "cleaning") == 0 ||
         strcmp(step, "finishing") == 0;
}

/* The moving shard whose change, past its seal, the server of p serves
 * from before it: no row of the change, not ended (-1: none). */
static int64_t stale_at(const analysis *a, uint64_t p, uint64_t server) {
  int64_t found = -1;
  for (uint64_t n = 0; n < a->count; n++) {
    if (!moving_at(a, n)) continue;
    const wk_shard_change_view *c = &seen_view(a, n)->change;
    uint64_t t;
    if (!span_contains(c->span, p) || !past_seal(c->step)) continue;
    if (!is_shard(a->names, c->peer, &t) || t != server) continue;
    const wk_shard_view *v = seen_view(a, server);
    if (!v || !c->has_op || v->ended >= c->op) continue;
    if (v->has_change && !v->change.source && v->change.has_op && v->change.op == c->op) continue;
    found = newer(a, found, n);
  }
  return found;
}

/* The moving shard whose change past its commit left p to a target that
 * serves none of it (-1: none). */
static int64_t lost_at(const analysis *a, uint64_t p) {
  int64_t found = -1;
  for (uint64_t n = 0; n < a->count; n++) {
    if (!moving_at(a, n)) continue;
    const wk_shard_change_view *c = &seen_view(a, n)->change;
    if (span_contains(c->span, p) && (strcmp(c->step, "cleaning") == 0 || strcmp(c->step, "finishing") == 0) &&
        !reopens(a, c))
      found = newer(a, found, n);
  }
  return found;
}

void wk_shard_analyze(const wk_shard_names *names, wk_shard_report *r) {
  analysis a = {names, r, r->has_highest ? sat_add(r->highest, 1) : r->shard_count};
  const wk_directory_map *m = r->map;
  const wk_shard_keeper_status *keeper = r->keeper;
  line_list lines = {0};
  char addr[WK_SHARD_ADDRESS_LEN];
  if (!r->has_highest) push_line(&lines, WK_SHARD_LINE_NO_NUMBER);
  if (!m) push_line(&lines, WK_SHARD_LINE_NO_MAP);
  if (!keeper) push_line(&lines, WK_SHARD_LINE_NO_KEEPER);
  else if (keeper->unconfirmed) push_line(&lines, WK_SHARD_LINE_UNCONFIRMED);
  for (uint64_t n = 0; n < a.count; n++)
    if (!seen_view(&a, n)) push_line(&lines, WK_SHARD_LINE_SILENT)->shard = n;
  /* Each target the map names beyond the shards, once, in the map's order. */
  for (size_t i = 0; m && i < m->count; i++) {
    uint64_t sn;
    if (is_shard(names, m->entries[i].target, &sn) && sn < a.count) continue;
    bool before = false;
    for (size_t j = 0; j < i; j++) before = before || strcmp(m->entries[j].target, m->entries[i].target) == 0;
    if (!before) push_line(&lines, WK_SHARD_LINE_BEYOND)->target = m->entries[i].target;
  }
  /* The elementary segments: every boundary any shard or the map holds. */
  size_t cut_count = 1, cut_cap = 16;
  uint64_t *cuts = xrealloc(NULL, sizeof *cuts * cut_cap);
  cuts[0] = 0;
#define ADD_CUT(p)                                                   \
  do {                                                               \
    if (cut_count == cut_cap) cuts = xrealloc(cuts, sizeof *cuts * (cut_cap *= 2)); \
    cuts[cut_count++] = (p);                                         \
  } while (0)
  for (uint64_t n = 0; n < a.count; n++) {
    const wk_shard_view *v = seen_view(&a, n);
    for (size_t i = 0; v && i < v->range_count; i++) {
      ADD_CUT(v->ranges[i].span.lo);
      if (!v->ranges[i].span.unbounded) ADD_CUT(v->ranges[i].span.hi);
    }
  }
  for (size_t i = 0; m && i < m->count; i++) {
    ADD_CUT(m->entries[i].lo);
    if (!m->entries[i].unbounded) ADD_CUT(m->entries[i].hi);
  }
  /* A source at its last step has no range left, and a merge leaves no
   * boundary in the map: the change alone says where its range began. */
  for (uint64_t n = 0; n < a.count; n++) {
    if (!moving_at(&a, n)) continue;
    const wk_shard_span *span = &seen_view(&a, n)->change.span;
    ADD_CUT(span->lo);
    if (!span->unbounded) ADD_CUT(span->hi);
  }
#undef ADD_CUT
  qsort(cuts, cut_count, sizeof *cuts, u64_cmp);
  size_t unique = 0;
  for (size_t i = 0; i < cut_count; i++)
    if (i == 0 || cuts[i] != cuts[unique - 1]) cuts[unique++] = cuts[i];
  line_list two = {0}, none = {0}, lost = {0}, stale = {0}, unnamed = {0};
  uint64_t *serving = xrealloc(NULL, sizeof *serving * (a.count ? (size_t)min64(a.count, 1u << 20) : 1));
  for (size_t i = 0; i < unique; i++) {
    uint64_t lo = cuts[i];
    wk_shard_span seg = {lo, 0, true};
    if (i + 1 < unique) seg = (wk_shard_span){lo, cuts[i + 1], false};
    size_t serving_count = 0;
    for (uint64_t n = 0; n < a.count; n++) {
      const wk_shard_range_view *g = range_at(&a, n, lo);
      if (g && strcmp(g->state, "serving") == 0) serving[serving_count++] = n;
    }
    const char *named = "";
    const wk_directory_entry *e = m ? wk_directory_map_lookup(m, lo) : NULL;
    if (e) named = e->target;
    bool in_change = false;
    for (uint64_t n = 0; n < a.count; n++)
      if (moving_at(&a, n) && span_contains(seen_view(&a, n)->change.span, lo)) in_change = true;
    wk_shard_line x;
    memset(&x, 0, sizeof x);
    x.target = x.named = x.step = "";
    x.span = seg;
    if (serving_count > 1) {
      uint64_t *list = mem_alloc(&r->mem_, sizeof *list * serving_count);
      memcpy(list, serving, sizeof *list * serving_count);
      x.kind = WK_SHARD_LINE_TWO;
      x.shards = list;
      x.shard_count = serving_count;
      extend_line(&two, &x);
    } else if (serving_count == 0) {
      int64_t mv = lost_at(&a, lo);
      if (mv >= 0) {
        const wk_shard_change_view *c = &seen_view(&a, (uint64_t)mv)->change;
        x.kind = WK_SHARD_LINE_LOST;
        x.shard = (uint64_t)mv;
        x.op = c->has_op ? c->op : 0;
        extend_line(&lost, &x);
      } else if (!in_change) {
        x.kind = WK_SHARD_LINE_UNSERVED;
        extend_line(&none, &x);
      }
    } else {
      int64_t mv = stale_at(&a, lo, serving[0]);
      if (mv >= 0) {
        x.kind = WK_SHARD_LINE_STALE;
        x.shard = (uint64_t)mv;
        x.op = seen_view(&a, (uint64_t)mv)->change.op;
        extend_line(&stale, &x);
      }
    }
    for (size_t k = 0; m && k < serving_count; k++) {
      if (strcmp(wk_shard_address(names, serving[k], addr), named) == 0) continue;
      const wk_shard_range_view *g = range_at(&a, serving[k], lo);
      wk_shard_line u;
      memset(&u, 0, sizeof u);
      u.kind = WK_SHARD_LINE_UNNAMED;
      u.target = u.step = "";
      u.shard = serving[k];
      u.span = seg;
      u.named = named;
      u.has_rows = g->has_rows;
      u.rows = g->rows;
      extend_line(&unnamed, &u);
    }
  }
  free(serving);
  free(cuts);
  append_lines(&lines, &two);
  append_lines(&lines, &none);
  append_lines(&lines, &lost);
  append_lines(&lines, &stale);
  append_lines(&lines, &unnamed);
  free(two.v), free(none.v), free(lost.v), free(stale.v), free(unnamed.v);
  /* Incoming ranges no change brings, and aside ranges. */
  for (uint64_t n = 0; n < a.count; n++) {
    const wk_shard_view *v = seen_view(&a, n);
    if (!v) continue;
    wk_shard_address(names, n, addr);
    for (size_t i = 0; i < v->range_count; i++) {
      const wk_shard_range_view *g = &v->ranges[i];
      if (strcmp(g->state, "incoming") == 0) {
        const wk_shard_change_view *c = v->has_change ? &v->change : NULL;
        bool has_op = false;
        uint64_t op = 0;
        if (c && !c->source && span_eq(c->span, g->span)) has_op = c->has_op, op = c->op;
        bool brings = false;
        for (uint64_t s = 0; s < a.count; s++)
          if (moving_at(&a, s)) {
            const wk_shard_change_view *mc = &seen_view(&a, s)->change;
            if (op_eq(has_op, op, mc->has_op, mc->op) && strcmp(mc->peer, addr) == 0) brings = true;
          }
        if (!brings && !asked_again(&a, has_op, op, addr)) {
          wk_shard_line *x = push_line(&lines, WK_SHARD_LINE_INCOMING);
          x->shard = n;
          x->span = g->span;
          x->sealed = has_op ? c->sealed : 0;
          x->has_rows = g->has_rows;
          x->rows = g->rows;
        }
      } else if (strcmp(g->state, "aside") == 0) {
        wk_shard_line *x = push_line(&lines, WK_SHARD_LINE_ASIDE);
        x->shard = n;
        x->span = g->span;
        x->has_rows = g->has_rows;
        x->rows = g->rows;
      }
    }
  }
  /* A target's change no source names. An unknown op (none) matches a
   * source's unknown one, as the other SDKs compare them. */
  for (uint64_t n = 0; n < a.count; n++) {
    const wk_shard_view *v = seen_view(&a, n);
    if (!v || !v->has_change || v->change.source) continue;
    wk_shard_address(names, n, addr);
    const wk_shard_change_view *c = &v->change;
    bool found = false;
    for (uint64_t s = 0; s < a.count; s++)
      if (moving_at(&a, s)) {
        const wk_shard_change_view *mc = &seen_view(&a, s)->change;
        if (strcmp(mc->peer, addr) == 0 &&
            ((!mc->has_op && !c->has_op) || (mc->has_op && c->has_op && mc->op == c->op)))
          found = true;
      }
    uint64_t op = c->has_op ? c->op : 0;
    if (!found && !asked_again(&a, true, op, addr)) {
      wk_shard_line *x = push_line(&lines, WK_SHARD_LINE_ORPHAN);
      x->shard = n;
      x->op = op;
    }
  }
  /* The sources' changes. */
  bool has_grant = keeper && keeper->has_current;
  const wk_shard_granted *grant = has_grant ? &keeper->current : NULL;
  uint64_t last_ended = keeper ? keeper->last_ended : 0;
  for (uint64_t s = 0; s < a.count; s++) {
    if (!moving_at(&a, s)) continue;
    const wk_shard_change_view *c = &seen_view(&a, s)->change;
    if (!c->has_op) continue;
    uint64_t op = c->op;
    /* Ending: the keeper has released the grant, the source finishes. */
    bool ending = (strcmp(c->step, "finishing") == 0 || strcmp(c->step, "cancelling") == 0) && op <= last_ended;
    bool granted = grant && grant->op == op && strcmp(grant->source, wk_shard_address(names, s, addr)) == 0;
    wk_shard_line *x;
    if (strcmp(c->step, "closed") == 0 && c->sealed != c->round && activated_or_named(&a, c, op)) {
      x = push_line(&lines, WK_SHARD_LINE_BEHIND);
    } else if (keeper && !granted && !ending) {
      x = push_line(&lines, WK_SHARD_LINE_UNGRANTED);
    } else {
      x = push_line(&lines, WK_SHARD_LINE_CHANGE);
      x->step = c->step;
    }
    x->shard = s;
    x->op = op;
  }
  if (grant) {
    uint64_t sn = 0;
    bool shard = is_shard(names, grant->source, &sn);
    const wk_shard_view *source = shard ? seen_view(&a, sn) : NULL;
    bool held = source && source->has_change && source->change.source &&
                (!source->change.has_op || source->change.op == grant->op);
    /* A silent source is reported as silent, not as an orphan. */
    bool silent = shard && sn < a.count && !seen_view(&a, sn);
    if (!held && !silent) {
      wk_shard_line *x = push_line(&lines, WK_SHARD_LINE_GRANT);
      x->op = grant->op;
      x->target = grant->source;
    }
  }
  for (uint64_t n = 0; n < a.count; n++) {
    const wk_shard_view *v = seen_view(&a, n);
    if (v && !v->held) push_line(&lines, WK_SHARD_LINE_NOT_HELD)->shard = n;
  }
  r->lines = mem_alloc(&r->mem_, sizeof(wk_shard_line) * (lines.n ? lines.n : 1));
  if (lines.n) memcpy(r->lines, lines.v, sizeof(wk_shard_line) * lines.n);
  r->line_count = lines.n;
  free(lines.v);
}

/* ----------------------------------------------------------- the repair */

const char *wk_shard_step_format(const wk_shard_step *s, char *out, size_t size) {
  char sp[40];
  wk_shard_span_format(s->span, sp);
  switch (s->kind) {
    case WK_SHARD_STEP_RAISE: snprintf(out, size, "raise op=%" PRIu64 " shard=%" PRIu64, s->op, s->shard); break;
    case WK_SHARD_STEP_ABANDON: snprintf(out, size, "abandon %" PRIu64, s->op); break;
    case WK_SHARD_STEP_END_TARGET: snprintf(out, size, "end-target %" PRIu64 " %" PRIu64, s->shard, s->op); break;
    case WK_SHARD_STEP_ADOPT:
      if (strcmp(s->how, "commit") == 0)
        snprintf(out, size, "adopt %" PRIu64 " %" PRIu64 " committed %" PRIu64, s->shard, s->op, s->version);
      else
        snprintf(out, size, "adopt %" PRIu64 " %" PRIu64 " %s", s->shard, s->op, s->how);
      break;
    case WK_SHARD_STEP_ASIDE:
      if (s->op > 0) snprintf(out, size, "aside %" PRIu64 " %s end %" PRIu64, s->shard, sp, s->op);
      else snprintf(out, size, "aside %" PRIu64 " %s", s->shard, sp);
      break;
    case WK_SHARD_STEP_OPEN:
      snprintf(out, size, "open %" PRIu64 " %s end %" PRIu64 " v%" PRIu64, s->shard, sp, s->op, s->version);
      break;
    case WK_SHARD_STEP_MOVE: snprintf(out, size, "move %" PRIu64 " %s", s->shard, sp); break;
    default: snprintf(out, size, "?");
  }
  return out;
}

/* The part two spans share, if any. */
static bool meet(wk_shard_span a, wk_shard_span b, wk_shard_span *out) {
  if (!overlaps(a, b)) return false;
  out->lo = max64(a.lo, b.lo);
  out->unbounded = a.unbounded && b.unbounded;
  out->hi = a.unbounded && b.unbounded ? 0 : a.unbounded ? b.hi : b.unbounded ? a.hi : min64(a.hi, b.hi);
  return true;
}

typedef struct step_list {
  wk_shard_step *v;
  size_t n, cap;
} step_list;

static wk_shard_step *push_step(step_list *l, wk_shard_step_kind kind, uint64_t shard) {
  if (l->n == l->cap) {
    l->cap = l->cap ? 2 * l->cap : 16;
    l->v = xrealloc(l->v, sizeof *l->v * l->cap);
  }
  wk_shard_step *s = &l->v[l->n++];
  memset(s, 0, sizeof *s);
  s->kind = kind;
  s->shard = shard;
  s->how = "";
  return s;
}

static void push_aside(step_list *l, uint64_t shard, wk_shard_span s) {
  for (size_t i = 0; i < l->n; i++)
    if (l->v[i].kind == WK_SHARD_STEP_ASIDE && l->v[i].shard == shard && span_eq(l->v[i].span, s) && l->v[i].op == 0)
      return;
  push_step(l, WK_SHARD_STEP_ASIDE, shard)->span = s;
}

static bool has_line(const wk_shard_report *r, wk_shard_line_kind kind, uint64_t shard, uint64_t op) {
  for (size_t i = 0; i < r->line_count; i++)
    if (r->lines[i].kind == kind && r->lines[i].shard == shard && r->lines[i].op == op) return true;
  return false;
}

typedef struct plan {
  const wk_shard_names *names;
  const wk_shard_report *r;
  const wk_shard_view **views;
  size_t count;
} plan;

static const wk_shard_view *plan_view_of(const plan *p, const char *address) {
  uint64_t t;
  if (!is_shard(p->names, address, &t) || t >= p->count) return NULL;
  return p->views[t];
}

/* The target peer of a change of op over s activated: an open change of
 * that op, or a serving range overlapping s. */
static bool activated_at(const plan *p, const char *peer, uint64_t op, wk_shard_span s) {
  const wk_shard_view *tv = plan_view_of(p, peer);
  if (!tv) return false;
  if (tv->has_change && !tv->change.source && tv->change.has_op && tv->change.op == op &&
      strcmp(tv->change.step, "open") == 0)
    return true;
  for (size_t i = 0; i < tv->range_count; i++)
    if (strcmp(tv->ranges[i].state, "serving") == 0 && overlaps(tv->ranges[i].span, s)) return true;
  return false;
}

/* A shard whose change holds part of s. */
static bool plan_moving(const plan *p, uint64_t n, wk_shard_span s) {
  const wk_shard_view *v = p->views[n];
  return v->has_change && overlaps(v->change.span, s);
}

/* Every entry of the map over s names shard. */
static bool all_named(const plan *p, wk_shard_span s, const char *shard) {
  const wk_directory_map *m = p->r->map;
  for (size_t i = 0; i < m->count; i++)
    if (overlaps(entry_span(&m->entries[i]), s) && strcmp(m->entries[i].target, shard) != 0) return false;
  return true;
}

bool wk_shard_repair_plan(const wk_shard_names *names, const wk_shard_report *r, wk_shard_step **steps_out,
                          size_t *count_out, wk_shard_error *err) {
  *steps_out = NULL;
  *count_out = 0;
  char text[600], line[512], addr[WK_SHARD_ADDRESS_LEN];
  for (size_t i = 0; i < r->line_count; i++) {
    wk_shard_line_kind k = r->lines[i].kind;
    if (k == WK_SHARD_LINE_NO_NUMBER || k == WK_SHARD_LINE_NO_MAP || k == WK_SHARD_LINE_NO_KEEPER ||
        k == WK_SHARD_LINE_SILENT || k == WK_SHARD_LINE_BEYOND) {
      snprintf(text, sizeof text, "check is not complete (%s): repair needs every shard, the keeper and the map",
               wk_shard_line_format(&r->lines[i], line, sizeof line));
      return shard_fail(err, WK_SHARD_REFUSED, text);
    }
    if (k == WK_SHARD_LINE_UNCONFIRMED)
      return shard_fail(err, WK_SHARD_REFUSED,
                        "the keeper or its directory was put back (unconfirmed), and this SDK's repair does not "
                        "confirm it: run the repair of the Rust or the TypeScript SDK");
  }
  for (size_t i = 0; i < r->line_count; i++)
    if (r->lines[i].kind == WK_SHARD_LINE_NOT_HELD) {
      snprintf(text, sizeof text, "shard %" PRIu64 " is not held: repair runs only while the hold names the map",
               r->lines[i].shard);
      return shard_fail(err, WK_SHARD_REFUSED, text);
    }
  /* A range lost or stale (#786) is the operator's: no rule brings its
   * writes back, and finishing its change would hide it. */
  for (size_t i = 0; i < r->line_count; i++)
    if (r->lines[i].kind == WK_SHARD_LINE_LOST || r->lines[i].kind == WK_SHARD_LINE_STALE) {
      snprintf(text, sizeof text,
               "%s: the range's writes are on no shard that serves it; restore its shards first (the target to "
               "after it opened the range, or the source to before its cleaning), then check again",
               wk_shard_line_format(&r->lines[i], line, sizeof line));
      return shard_fail(err, WK_SHARD_REFUSED, text);
    }
  const wk_directory_map *m = r->map;
  const wk_shard_keeper_status *keeper = r->keeper;
  if (!r->has_highest || !m || !keeper) return shard_fail(err, WK_SHARD_REFUSED, "check is not complete");
  size_t count = 0;
  for (size_t i = 0; i < r->shard_count; i++)
    if (r->shards[i]) count++;
  if ((uint64_t)count != r->highest + 1) return shard_fail(err, WK_SHARD_REFUSED, "check is not complete");
  const wk_shard_view **views = xrealloc(NULL, sizeof *views * (count ? count : 1));
  count = 0;
  for (size_t i = 0; i < r->shard_count; i++)
    if (r->shards[i]) views[count++] = r->shards[i];
  plan p = {names, r, views, count};
  step_list steps = {0};
  /* The keeper's counters, past what any shard or the keeper knows. */
  uint64_t op = keeper->last_ended;
  for (size_t i = 0; i < keeper->change_count; i++) op = max64(op, keeper->changes[i].op);
  if (keeper->has_current) op = max64(op, keeper->current.op);
  for (size_t i = 0; i < count; i++) {
    op = max64(op, max64(views[i]->seen, views[i]->ended));
    if (views[i]->has_change && views[i]->change.has_op) op = max64(op, views[i]->change.op);
  }
  wk_shard_step *raise = push_step(&steps, WK_SHARD_STEP_RAISE, r->highest + 1);
  raise->op = op;
  for (size_t i = 0; i < r->line_count; i++)
    if (r->lines[i].kind == WK_SHARD_LINE_GRANT) push_step(&steps, WK_SHARD_STEP_ABANDON, 0)->op = r->lines[i].op;
  /* A change still asking for its grant, which the keeper does not hold,
   * or whose grant's target was already activated: forgotten. */
  for (size_t n = 0; n < count; n++) {
    const wk_shard_view *v = views[n];
    bool asking = v->has_change && v->change.source && strcmp(v->change.step, "asked") == 0 && !v->change.has_op;
    const wk_shard_granted *grant =
        keeper->has_current && strcmp(keeper->current.source, wk_shard_address(names, n, addr)) == 0
            ? &keeper->current
            : NULL;
    wk_shard_span s = v->has_change ? v->change.span : (wk_shard_span){0, 0, true};
    bool activated = grant && activated_at(&p, grant->target, grant->op, s);
    /* The grant's target holding a copy of the grant's op (#835): the
     * source, put back to before it learnt the op, would find that copy
     * ahead of it once the hold is lifted, and the guard would empty it.
     * The ask is forgotten, then the copy set aside, its change ended. */
    const wk_shard_view *gv = grant ? plan_view_of(&p, grant->target) : NULL;
    uint64_t gt;
    bool copied = gv && gv->has_change && !gv->change.source && gv->change.has_op && gv->change.op == grant->op &&
                  strcmp(gv->change.step, "incoming") == 0 && is_shard(p.names, grant->target, &gt);
    if (asking && (!grant || activated || copied)) {
      wk_shard_step *x = push_step(&steps, WK_SHARD_STEP_ADOPT, n);
      x->how = "forget";
      x->version = m->version;
    }
    if (asking && copied) {
      wk_shard_step *x = push_step(&steps, WK_SHARD_STEP_ASIDE, gt);
      x->span = gv->change.span;
      x->op = grant->op;
    }
  }
  for (size_t i = 0; i < r->line_count; i++) {
    const wk_shard_line *l = &r->lines[i];
    if (l->kind != WK_SHARD_LINE_ORPHAN || l->shard >= count) continue;
    const wk_shard_view *v = views[l->shard];
    if (v->has_change && !v->change.source && strcmp(v->change.step, "open") == 0)
      push_step(&steps, WK_SHARD_STEP_END_TARGET, l->shard)->op = l->op;
  }
  /* Every source's change with an op. */
  for (size_t n = 0; n < count; n++) {
    const wk_shard_view *v = views[n];
    if (!v->has_change || !v->change.source || !v->change.has_op) continue;
    const wk_shard_change_view *c = &v->change;
    uint64_t cop = c->op;
    wk_shard_span s = c->span;
    bool ungranted = has_line(r, WK_SHARD_LINE_UNGRANTED, n, cop);
    bool behind = has_line(r, WK_SHARD_LINE_BEHIND, n, cop);
    const wk_shard_view *tv = plan_view_of(&p, c->peer);
    const wk_shard_change_view *tc = NULL;
    bool ended = false, serves = false, holds = false;
    if (tv) {
      if (tv->has_change && !tv->change.source && tv->change.has_op && tv->change.op == cop) tc = &tv->change;
      ended = tv->ended >= cop;
      for (size_t i = 0; i < tv->range_count; i++)
        if (overlaps(tv->ranges[i].span, s)) {
          holds = true;
          serves = serves || strcmp(tv->ranges[i].state, "serving") == 0;
        }
    }
    bool knows = tc != NULL;
    bool opened = (tc && strcmp(tc->step, "open") == 0) || (ended && serves);
    bool named = all_named(&p, s, c->peer);
    const char *forget = "forget-aside";
    wk_shard_address(names, n, addr);
    for (size_t i = 0; i < m->count; i++)
      if (overlaps(entry_span(&m->entries[i]), s) && strcmp(m->entries[i].target, addr) == 0) forget = "forget";
    /* The target holds a copy of this op it has not opened (#835). */
    bool copied = tc && strcmp(tc->step, "incoming") == 0;
    const char *how = NULL;
    const char *step = c->step;
    if (strcmp(step, "committed") == 0 || strcmp(step, "cleaning") == 0 || strcmp(step, "finishing") == 0) {
      if (ungranted || !named) how = "commit";
    } else if (strcmp(step, "cancelling") == 0) {
      if (ungranted) how = "cancel";
    } else if (strcmp(step, "closed") == 0 || strcmp(step, "sealed") == 0) {
      /* Its target's copy of a later round (#835): the source was put back
       * past a reopening, and the copy holds rows of the round it lost.
       * Taken on from its commit, the target would refuse its open as not
       * sealed and the guard would empty the copy: cancelled instead, the
       * copy set aside first. */
      if (copied && tc->round > c->round) how = "cancel";
      else if (opened || (named && !ended && (knows || !holds))) how = "commit";
      else if (serves) how = forget;
      else if (ungranted || behind) how = "cancel";
      /* Its target has ended the change and keeps rows aside: a repair was
       * cut off between the two. Left so, a shard before 0.19 would commit
       * once the hold is lifted, take "ended" for opened, and delete the only
       * rows that anybody serves. */
      else if (ended && !knows) how = strcmp(forget, "forget") == 0 ? "cancel" : "forget-aside";
    } else if (strcmp(step, "copying") == 0) {
      /* Ungranted, or its target holding a copy (#835): a source put back
       * inside its copy, the keeper still granting, would find that copy
       * ahead of it once the hold is lifted, and the guard would empty it.
       * Cancelled under the hold, the copy set aside first. One whose
       * target holds nothing is left alone. One whose target has ended the
       * change copies to nobody: a repair was cut off between the two. */
      if (opened || serves) how = forget;
      else if (ungranted || copied || (ended && !knows)) how = "cancel";
    }
    /* The source first, with `forget`: it asks the target nothing, so the copy
     * stays, which may hold rows newer than what the source serves (#830; no
     * line of `check` tells a source put back from a keeper put back). A cancel
     * would drop it. Then the copy goes aside, its change ended with it: kept,
     * reported, the operator's. The next round ends the grant that nobody is in.
     * The target first, and a repair cut off between the two, a source of an SDK
     * before 0.19 took "ended" for opened, and deleted its rows. One cancelling
     * already sent its target nothing past what it holds. */
    uint64_t t;
    bool parted = how && strcmp(how, "cancel") == 0 && copied && strcmp(step, "cancelling") != 0 &&
                  is_shard(p.names, c->peer, &t);
    /* A range that serves again after a reopening is held until the bucket has
     * it. A shard before 0.18.6 that forgets its change there never releases it,
     * if its store is the app's own. So that one is cancelled, after its target's
     * copy is aside: it still copies, so nothing is committed if a repair stops
     * between the two. */
    bool held = false;
    for (size_t i = 0; parted && strcmp(forget, "forget") == 0 && i < v->range_count; i++)
      if (v->ranges[i].held && overlaps(v->ranges[i].span, s)) held = true;
    if (parted && !held) how = forget;
    for (int turn = 0; turn < 2; turn++) {
      if (how && (turn == 1) == held) {
        wk_shard_step *x = push_step(&steps, WK_SHARD_STEP_ADOPT, n);
        x->op = cop;
        x->how = how;
        x->version = m->version;
      }
      if (parted && (turn == 0) == held) {
        wk_shard_step *x = push_step(&steps, WK_SHARD_STEP_ASIDE, t);
        x->span = tc->span;
        x->op = cop;
      }
    }
  }
  /* Incoming ranges no change brings: opened when sealed and the map names
   * their shard for all of them (any other shard serving some of them set
   * aside first); otherwise kept aside. */
  typedef struct piece {
    uint64_t shard;
    wk_shard_span span;
  } piece;
  for (size_t i = 0; i < r->line_count; i++) {
    const wk_shard_line *l = &r->lines[i];
    if (l->kind != WK_SHARD_LINE_INCOMING || l->shard >= count) continue;
    wk_shard_span s = l->span;
    char me[WK_SHARD_ADDRESS_LEN];
    wk_shard_address(names, l->shard, me);
    uint64_t iop = 0;
    const wk_shard_view *lv = views[l->shard];
    if (lv->has_change && !lv->change.source && span_eq(lv->change.span, l->span) && lv->change.has_op)
      iop = lv->change.op;
    piece *others = NULL;
    size_t other_count = 0, other_cap = 0;
    bool busy = false;
    for (size_t n = 0; n < count; n++) {
      if (n == l->shard) continue;
      if (plan_moving(&p, n, s)) busy = true;
      for (size_t k = 0; k < views[n]->range_count; k++) {
        const wk_shard_range_view *g = &views[n]->ranges[k];
        wk_shard_span x;
        if (strcmp(g->state, "serving") == 0 && meet(g->span, s, &x)) {
          if (other_count == other_cap) others = xrealloc(others, sizeof *others * (other_cap = other_cap ? 2 * other_cap : 8));
          others[other_count++] = (piece){n, x};
          if (plan_moving(&p, n, x)) busy = true;
        }
      }
    }
    /* Nothing opens while another shard holds part of the range in a change. */
    if (!busy) {
      if (l->sealed > 0 && iop > 0 && all_named(&p, s, me)) {
        for (size_t k = 0; k < other_count; k++) push_aside(&steps, others[k].shard, others[k].span);
        wk_shard_step *x = push_step(&steps, WK_SHARD_STEP_OPEN, l->shard);
        x->span = l->span;
        x->op = iop;
        x->version = m->version;
      } else {
        wk_shard_step *x = push_step(&steps, WK_SHARD_STEP_ASIDE, l->shard);
        x->span = l->span;
        x->op = iop;
      }
    }
    free(others);
  }
  /* Served by two: every shard the map does not name is set aside. */
  for (size_t i = 0; i < r->line_count; i++) {
    const wk_shard_line *l = &r->lines[i];
    if (l->kind != WK_SHARD_LINE_TWO) continue;
    for (size_t k = 0; k < l->shard_count; k++) {
      uint64_t n = l->shards[k];
      wk_shard_address(names, n, addr);
      for (size_t e = 0; e < m->count; e++) {
        if (strcmp(m->entries[e].target, addr) == 0) continue;
        wk_shard_span x;
        if (meet(entry_span(&m->entries[e]), l->span, &x) && n < count && !plan_moving(&p, n, x))
          push_aside(&steps, n, x);
      }
    }
  }
  /* Served by one shard the map does not name: moved to the shard it names
   * when that shard holds nothing of the range; set aside when it holds
   * some; left for later while that shard is in a change. */
  for (size_t n = 0; n < count; n++) {
    const wk_shard_view *v = views[n];
    wk_shard_address(names, n, addr);
    for (size_t k = 0; k < v->range_count; k++) {
      const wk_shard_range_view *g = &v->ranges[k];
      if (strcmp(g->state, "serving") != 0) continue;
      for (size_t e = 0; e < m->count; e++) {
        if (strcmp(m->entries[e].target, addr) == 0) continue;
        wk_shard_span x;
        if (!meet(entry_span(&m->entries[e]), g->span, &x)) continue;
        bool skip = plan_moving(&p, n, x);
        for (size_t t = 0; t < steps.n; t++)
          if (steps.v[t].kind == WK_SHARD_STEP_ASIDE && steps.v[t].shard == n && overlaps(steps.v[t].span, x))
            skip = true;
        /* A range two shards serve is the rule above's. */
        for (size_t t = 0; t < r->line_count; t++)
          if (r->lines[t].kind == WK_SHARD_LINE_TWO && overlaps(r->lines[t].span, x)) skip = true;
        const wk_shard_view *tv = plan_view_of(&p, m->entries[e].target);
        if (skip || !tv) continue;
        bool holds = false;
        for (size_t y = 0; y < tv->range_count; y++)
          if (overlaps(tv->ranges[y].span, x)) holds = true;
        if (holds) push_aside(&steps, n, x);
        else if (!tv->has_change && !v->has_change) push_step(&steps, WK_SHARD_STEP_MOVE, n)->span = x;
      }
    }
  }
  free(views);
  *steps_out = steps.v;
  *count_out = steps.n;
  return true;
}

bool wk_shard_encode_step(wk_writer *w, const wk_shard_step *s) {
  switch (s->kind) {
    case WK_SHARD_STEP_ASIDE:
      wk_write_u64(w, 0), wk_write_u64(w, s->span.lo), put_hi(w, s->span.hi, s->span.unbounded);
      wk_write_u64(w, s->op);
      return true;
    case WK_SHARD_STEP_OPEN:
      wk_write_u64(w, 1), wk_write_u64(w, s->span.lo), put_hi(w, s->span.hi, s->span.unbounded);
      wk_write_u64(w, s->op), wk_write_u64(w, s->version);
      return true;
    case WK_SHARD_STEP_END_TARGET:
      wk_write_u64(w, 2), wk_write_u64(w, s->op);
      return true;
    case WK_SHARD_STEP_MOVE:
      wk_write_u64(w, 3), wk_write_u64(w, s->span.lo), put_hi(w, s->span.hi, s->span.unbounded);
      return true;
    case WK_SHARD_STEP_ADOPT: {
      static const char *const hows[] = {"cancel", "commit", "forget", "forget-aside"};
      for (uint64_t i = 0; i < 4; i++)
        if (s->how && strcmp(s->how, hows[i]) == 0) {
          wk_write_u64(w, 4), wk_write_u64(w, s->op), wk_write_u64(w, i), wk_write_u64(w, s->version);
          return true;
        }
      return false;
    }
    default:
      return false;
  }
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

bool wk_shard_admin_check(const wk_shard_admin *a, const uint64_t *highest, wk_shard_report *out,
                          wk_shard_error *err) {
  memset(out, 0, sizeof *out);
  if (!wk_shard_names_valid(&a->names)) return shard_invalid(err);
  if (highest && *highest > WK_SHARD_MAX_CHECKED)
    return shard_fail(err, WK_SHARD_INVALID, "check visits at most 65535 shards");
  if (highest) out->has_highest = true, out->highest = *highest;
  /* Every failure here is a silent actor, which the report says. */
  wk_shard_keeper_status *k = mem_alloc(&out->mem_, sizeof *k);
  if (keeper_status(a, k, NULL)) out->keeper = k;
  wk_directory_map *m = mem_alloc(&out->mem_, sizeof *m);
  if (wk_shard_admin_entries(a, m, NULL)) out->map = m;
  /* Without the number, the shards the map names are read, and the report
   * says the inventory is unknown. */
  uint64_t visit = 0;
  bool has = false;
  if (highest) {
    visit = *highest, has = true;
  } else if (out->map) {
    for (size_t i = 0; i < out->map->count; i++) {
      uint64_t n;
      if (is_shard(&a->names, out->map->entries[i].target, &n) && (!has || n > visit)) visit = n, has = true;
    }
    has = has && visit <= WK_SHARD_MAX_CHECKED;
  }
  if (has) {
    out->shards = mem_alloc(&out->mem_, sizeof(wk_shard_view *) * (size_t)(visit + 1));
    out->shard_count = (size_t)visit + 1;
    char addr[WK_SHARD_ADDRESS_LEN];
    for (uint64_t n = 0; n <= visit; n++) {
      wk_shard_view *v = mem_alloc(&out->mem_, sizeof *v);
      if (inspect(wk_shard_address(&a->names, n, addr), v, NULL)) out->shards[n] = v;
    }
  }
  wk_shard_analyze(&a->names, out);
  return true;
}

/* Whether a change the repair started or took over is still running. */
static bool repairing(const wk_shard_report *r) {
  for (size_t i = 0; i < r->shard_count; i++) {
    const wk_shard_view *v = r->shards[i];
    if (v && v->has_change && v->change.source && strcmp(v->change.kind, "move") == 0) return true;
  }
  return false;
}

static bool apply_step(const wk_shard_admin *a, const wk_shard_step *s, wk_shard_error *err) {
  char address[WK_SHARD_ADDRESS_LEN];
  wk_writer w = {0};
  bool ok;
  if (s->kind == WK_SHARD_STEP_RAISE) {
    wk_write_u64(&w, s->op), wk_write_u64(&w, s->shard);
    ok = admin_send(wk_shard_keeper_address(&a->names, address), "raise", &w, err);
  } else if (s->kind == WK_SHARD_STEP_ABANDON) {
    wk_write_u64(&w, s->op);
    ok = admin_send(wk_shard_keeper_address(&a->names, address), "abandon", &w, err);
  } else if (!wk_shard_encode_step(&w, s)) {
    ok = shard_invalid(err);
  } else {
    ok = admin_send(wk_shard_address(&a->names, s->shard, address), "repair", &w, err);
  }
  free(w.ptr);
  return ok;
}

/* Rows of a shard in a range that the map gives another can be newer than what is
 * served. The Rust and the TypeScript SDK compare them, and stop with a list. This
 * one cannot, and would leave them aside without a word: it refuses instead
 * (repair-behind-vectors.txt).
 * True for the first of them: the shard, the range, and whose the map says it is. */
static bool left_behind(const wk_shard_names *names, const wk_shard_report *r, const wk_shard_step *steps,
                        size_t count, uint64_t *shard, wk_shard_span *span, uint64_t *named) {
  char addr[WK_SHARD_ADDRESS_LEN];
  for (size_t i = 0; r->map && i < r->map->count; i++) {
    const wk_directory_entry *e = &r->map->entries[i];
    uint64_t to;
    if (!is_shard(names, e->target, &to) || to >= r->shard_count || !r->shards[to]) continue;
    const wk_shard_view *sender = r->shards[to];
    for (size_t n = 0; n < r->shard_count; n++) {
      const wk_shard_view *v = r->shards[n];
      if (!v || n == to) continue;
      const wk_shard_change_view *c = v->has_change ? &v->change : NULL;
      bool stops = false, kept = false;
      for (size_t k = 0; k < count; k++) {
        const wk_shard_step *s = &steps[k];
        if (s->shard != n || (s->kind != WK_SHARD_STEP_ASIDE && s->kind != WK_SHARD_STEP_ADOPT)) continue;
        if (s->kind == WK_SHARD_STEP_ASIDE) kept = stops = true;
        else if (strcmp(s->how, "commit") != 0) stops = true;
      }
      /* The map's shard sends them this very copy, and goes on with it. */
      if (c && !c->source && strcmp(c->step, "incoming") == 0 && c->has_op && sender->has_change &&
          sender->change.source && sender->change.has_op && sender->change.op == c->op &&
          strcmp(sender->change.peer, wk_shard_address(names, n, addr)) == 0 && !kept)
        continue;
      /* On their way there, unless the plan stops them. */
      bool brings = c && c->source && strcmp(c->peer, e->target) == 0 && !stops &&
                    (strcmp(c->step, "closed") == 0 || strcmp(c->step, "sealed") == 0 ||
                     strcmp(c->step, "committed") == 0 || strcmp(c->step, "cleaning") == 0 ||
                     (strcmp(c->kind, "move") == 0 && strcmp(c->step, "copying") == 0));
      for (size_t k = 0; k < v->range_count; k++) {
        const wk_shard_range_view *g = &v->ranges[k];
        wk_shard_span part;
        if (!meet(g->span, entry_span(e), &part) || (g->has_rows && g->rows == 0) ||
            (brings && overlaps(c->span, part)))
          continue;
        bool moved = false;
        for (size_t s = 0; s < count; s++)
          if (steps[s].kind == WK_SHARD_STEP_MOVE && steps[s].shard == n && overlaps(steps[s].span, part)) moved = true;
        if (moved) continue;
        *shard = n, *span = part, *named = to;
        return true;
      }
    }
  }
  return false;
}

bool wk_shard_repair_run(const wk_shard_names *n, const wk_shard_repair_io *io, wk_shard_report *out,
                         wk_shard_error *err) {
  memset(out, 0, sizeof *out);
  char *last = NULL;
  for (;;) {
    wk_shard_report report;
    memset(&report, 0, sizeof report);
    if (!io->report(io->ctx, &report, err)) break;
    if (repairing(&report)) {
      wk_shard_report_free(&report);
      if (!io->wait(io->ctx)) {
        shard_fail(err, WK_SHARD_NOT_BUILT, "repair is moving a range: keep the map held, and run repair again");
        break;
      }
      continue;
    }
    /* A clean report may still hold a change the hold must end (#835: a
     * source put back inside its copy, the keeper still granting, its
     * target holding a copy the guard would empty once the hold is
     * lifted). Its plan runs when it has a step past the counters. A
     * refused plan (a shard not held) leaves it as it is; any other error
     * is raised (#850). */
    bool clean = wk_shard_report_clean(&report);
    wk_shard_step *steps = NULL;
    size_t count = 0;
    wk_shard_error planned = {0};
    bool ok = io->plan ? io->plan(io->ctx, n, &report, &steps, &count, &planned)
                       : wk_shard_repair_plan(n, &report, &steps, &count, &planned);
    if (!ok) {
      free(steps);
      if (clean && planned.kind == WK_SHARD_REFUSED) {
        *out = report;
        free(last);
        return true;
      }
      if (err) *err = planned;
      wk_shard_report_free(&report);
      break;
    }
    uint64_t behind, named;
    wk_shard_span part;
    if (left_behind(n, &report, steps, count, &behind, &part, &named)) {
      char text[400], sp[48];
      snprintf(text, sizeof text,
               "shard %" PRIu64 " has rows in %s, which the map gives to shard %" PRIu64 ", and this SDK's repair "
               "does not compare them: run the repair of the Rust or the TypeScript SDK",
               behind, wk_shard_span_format(part, sp), named);
      shard_fail(err, WK_SHARD_REFUSED, text);
      free(steps);
      wk_shard_report_free(&report);
      break;
    }
    if (clean) {
      bool acts = false;
      for (size_t i = 0; i < count; i++) acts = acts || steps[i].kind != WK_SHARD_STEP_RAISE;
      if (!acts) {
        /* Nothing else to do, but for the keeper's counters: one of an SDK before
         * 0.19, or in TypeScript, does not notice that it was put back, and would give
         * a number a second time. The counters alone, which change nothing if they
         * are high enough. Then the report is read again: a part can be put
         * back meanwhile, and the answer is from after the last step. */
        if (last) {
          free(steps);
          free(last);
          *out = report;
          return true;
        }
        for (size_t i = 0; ok && i < count; i++) ok = io->apply(io->ctx, &steps[i], err);
        free(steps);
        wk_shard_report_free(&report);
        if (!ok) break;
        last = xrealloc(NULL, 1);
        last[0] = 0;
        continue;
      }
    }
    /* The plan as text: the same plan twice means nothing more is done. */
    size_t key_len = 0;
    char *key = xrealloc(NULL, 1);
    key[0] = 0;
    bool abandons = false;
    for (size_t i = 0; i < count; i++) {
      char s[256];
      wk_shard_step_format(&steps[i], s, sizeof s);
      key = xrealloc(key, key_len + strlen(s) + 2);
      key_len += (size_t)sprintf(key + key_len, "%s%s", i ? ";" : "", s);
      abandons = abandons || steps[i].kind == WK_SHARD_STEP_ABANDON;
    }
    if (last && strcmp(key, last) == 0) {
      free(key), free(last), free(steps);
      *out = report;
      return true;
    }
    bool busy = report.keeper && report.keeper->has_current && !abandons;
    for (size_t i = 0; ok && i < count; i++) {
      if (steps[i].kind == WK_SHARD_STEP_MOVE && busy) continue;
      ok = io->apply(io->ctx, &steps[i], err);
      if (steps[i].kind == WK_SHARD_STEP_MOVE) break;
    }
    free(steps);
    wk_shard_report_free(&report);
    free(last);
    last = key;
    if (!ok) break;
  }
  free(last);
  return false;
}

/* The admin's repair io: its check, its calls, its clock. */
typedef struct admin_repair {
  const wk_shard_admin *a;
  uint64_t highest, deadline;
} admin_repair;

static bool admin_repair_report(void *ctx, wk_shard_report *out, wk_shard_error *err) {
  admin_repair *r = ctx;
  return wk_shard_admin_check(r->a, &r->highest, out, err);
}

static bool admin_repair_apply(void *ctx, const wk_shard_step *s, wk_shard_error *err) {
  return apply_step(((admin_repair *)ctx)->a, s, err);
}

static bool admin_repair_wait(void *ctx) {
  admin_repair *r = ctx;
  io_t io = admin_io(r->a);
  if (io_now(io) >= r->deadline) return false;
  io_sleep(io, 50);
  return true;
}

bool wk_shard_admin_repair(const wk_shard_admin *a, uint64_t highest, wk_shard_report *out, wk_shard_error *err) {
  memset(out, 0, sizeof *out);
  if (!wk_shard_names_valid(&a->names)) return shard_invalid(err);
  admin_repair r = {a, highest, io_now(admin_io(a)) + SETUP_FOR_MS};
  wk_shard_repair_io io = {admin_repair_report, admin_repair_apply, admin_repair_wait, NULL, &r};
  return wk_shard_repair_run(&a->names, &io, out, err);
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
  const char *slash = strchr(room->address, '/');
  char *pusher = format("%s%s", room->pusher ? "" : "pusher/",
                        room->pusher ? room->pusher : slash ? slash + 1 : room->address);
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
