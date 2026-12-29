/* The framing, codecs, shard hash and read cache of the kv and queue
 * clients, and the workflow status codec: pure, libc only. See wasmkeep_wire.h. */
#include "wasmkeep_wire.h"

#include <inttypes.h>
#include <stdlib.h>
#include <stdio.h>

static void *xrealloc(void *p, size_t n) {
  void *out = realloc(p, n ? n : 1);
  if (!out) abort();
  return out;
}

/* ------------------------------------------------------------- framing */

void wk_reserve(wk_writer *w, size_t more) {
  if (w->cap - w->len >= more) return;
  size_t cap = w->cap ? w->cap : 64;
  while (cap - w->len < more) cap *= 2;
  w->ptr = xrealloc(w->ptr, cap);
  w->cap = cap;
}

void wk_write_u64(wk_writer *w, uint64_t v) {
  wk_reserve(w, 8);
  for (int i = 7; i >= 0; i--) w->ptr[w->len++] = (uint8_t)(v >> (8 * i));
}

void wk_write_bytes(wk_writer *w, const void *p, size_t len) {
  /* Bodies are capped at 16 MB by actors.call, so a length always fits. */
  uint32_t n = len > UINT32_MAX ? UINT32_MAX : (uint32_t)len;
  wk_reserve(w, 4 + (size_t)n);
  for (int i = 3; i >= 0; i--) w->ptr[w->len++] = (uint8_t)(n >> (8 * i));
  if (n) memcpy(w->ptr + w->len, p, n);
  w->len += n;
}

bool wk_read_u64(wk_reader *r, uint64_t *v) {
  if (r->len < 8) return false;
  uint64_t out = 0;
  for (int i = 0; i < 8; i++) out = out << 8 | r->ptr[i];
  r->ptr += 8;
  r->len -= 8;
  *v = out;
  return true;
}

bool wk_read_bytes(wk_reader *r, const uint8_t **p, size_t *len) {
  if (r->len < 4) return false;
  uint32_t n = (uint32_t)r->ptr[0] << 24 | (uint32_t)r->ptr[1] << 16 | (uint32_t)r->ptr[2] << 8 | r->ptr[3];
  /* A length that runs past the end is refused, not truncated. */
  if (r->len - 4 < n) return false;
  *p = r->ptr + 4;
  *len = n;
  r->ptr += 4 + (size_t)n;
  r->len -= 4 + (size_t)n;
  return true;
}

char *wk_hex(char *out, const void *p, size_t len) {
  static const char digits[] = "0123456789abcdef";
  const uint8_t *b = p;
  for (size_t i = 0; i < len; i++) {
    out[2 * i] = digits[b[i] >> 4];
    out[2 * i + 1] = digits[b[i] & 0x0f];
  }
  out[2 * len] = 0;
  return out;
}

wk_bytes wk_bytes_dup(const void *p, size_t len) {
  char *out = xrealloc(NULL, len + 1);
  if (len) memcpy(out, p, len);
  out[len] = 0;
  wk_bytes b = {out, len};
  return b;
}

wk_bytes wk_trimmed(wk_bytes body) {
  const char *p = body.ptr, *space = " \t\n\r\f\v";
  size_t n = body.len;
  while (n && *p && strchr(space, *p)) p++, n--;
  while (n && p[n - 1] && strchr(space, p[n - 1])) n--;
  return wk_bytes_of(p, n > 400 ? 400 : n);
}

void wk_lossy(char *out, size_t size, const void *p, size_t len) {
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

int wk_bytes_compare(wk_bytes a, wk_bytes b) {
  size_t n = a.len < b.len ? a.len : b.len;
  int c = n ? memcmp(a.ptr, b.ptr, n) : 0;
  if (c) return c;
  return a.len < b.len ? -1 : a.len > b.len ? 1 : 0;
}

static int hex_digit(char c) {
  if (c >= '0' && c <= '9') return c - '0';
  if (c >= 'a' && c <= 'f') return c - 'a' + 10;
  if (c >= 'A' && c <= 'F') return c - 'A' + 10;
  return -1;
}

/* What the node never sends is outside, so that nothing passes for the front or
 * for an actor. */
wk_caller wk_caller_parse(const char *value, char **mem) {
  wk_caller outside = {WK_FROM_OUTSIDE, {NULL, NULL, NULL}}, out = outside;
  *mem = NULL;
  const char *class_name = value ? strchr(value, '/') : NULL;
  const char *name = class_name ? strchr(class_name + 1, '/') : NULL;
  if (!name || class_name == value || name == class_name + 1 || !name[1]) return outside;
  size_t class_len = (size_t)(name - class_name - 1);
  if (class_len == 6 && memcmp(class_name + 1, "_front", 6) == 0) {
    if (strcmp(name + 1, "main") == 0) out.from = WK_FROM_FRONT;
    return out;
  }
  bool scheduler = class_len == 5 && memcmp(class_name + 1, "_jobs", 5) == 0;
  if (!scheduler && (class_name[1] < 'a' || class_name[1] > 'z')) return outside;
  char *all = malloc(strlen(value) + 1);
  if (!all) abort();
  strcpy(all, value);
  all[class_name - value] = all[name - value] = 0;
  char *to = all + (name - value) + 1;
  const char *decoded = to;
  for (const char *p = name + 1; *p; p++) {
    char c = *p;
    if (c == '%') {
      int high = hex_digit(p[1]), low = high < 0 ? -1 : hex_digit(p[2]);
      c = (char)(low < 0 ? 0 : high * 16 + low);
      p += 2;
      /* A broken escape, or a NUL, at which the name would end. */
      if (!c) {
        free(all);
        return outside;
      }
    }
    *to++ = c;
  }
  *to = 0;
  if (!wk_utf8_valid(decoded, (size_t)(to - decoded))) {
    free(all);
    return outside;
  }
  *mem = all;
  out.from = WK_FROM_ACTOR;
  out.address.tenant = all;
  out.address.class_name = all + (class_name - value) + 1;
  out.address.name = decoded;
  return out;
}

const char *wk_scheme_parse(const char *forwarded_proto) {
  static const char https[] = "https";
  const char *p = forwarded_proto ? forwarded_proto : "";
  p += strspn(p, " \t");
  for (size_t i = 0; https[i]; i++, p++)
    if ((*p >= 'A' && *p <= 'Z' ? *p + 32 : *p) != https[i]) return "http";
  p += strspn(p, " \t");
  return *p == 0 || *p == ',' ? "https" : "http";
}

bool wk_call_may_work_again(const char *kind) { return strcmp(kind, "failed") == 0 || strcmp(kind, "timeout") == 0; }

bool wk_utf8_valid(const void *p, size_t len) {
  const uint8_t *s = p;
  size_t i = 0;
  while (i < len) {
    uint8_t c = s[i];
    size_t n;
    uint32_t cp;
    if (c < 0x80) {
      i++;
      continue;
    } else if ((c & 0xe0) == 0xc0) {
      n = 1;
      cp = c & 0x1f;
    } else if ((c & 0xf0) == 0xe0) {
      n = 2;
      cp = c & 0x0f;
    } else if ((c & 0xf8) == 0xf0) {
      n = 3;
      cp = c & 0x07;
    } else {
      return false;
    }
    if (len - i - 1 < n) return false;
    for (size_t k = 1; k <= n; k++) {
      if ((s[i + k] & 0xc0) != 0x80) return false;
      cp = cp << 6 | (s[i + k] & 0x3f);
    }
    /* Overlong forms, surrogates and code points past U+10FFFF. */
    if ((n == 1 && cp < 0x80) || (n == 2 && cp < 0x800) || (n == 3 && cp < 0x10000)) return false;
    if ((cp >= 0xd800 && cp <= 0xdfff) || cp > 0x10ffff) return false;
    i += n + 1;
  }
  return true;
}

/* ------------------------------------------------------------------ kv */

uint32_t wk_kv_shard_for(wk_bytes key, uint32_t shards) {
  uint64_t hash = 0xcbf29ce484222325ULL;
  const uint8_t *b = (const uint8_t *)key.ptr;
  for (size_t i = 0; i < key.len; i++) {
    hash ^= b[i];
    hash *= 0x00000100000001b3ULL;
  }
  /* The remainder is below `shards`, so it fits. */
  return (uint32_t)(hash % (shards ? shards : 1));
}

bool wk_kv_expect_allows(wk_kv_expect expect, bool present, uint64_t current) {
  switch (expect.kind) {
    case WK_KV_EXPECT_ANY: return true;
    case WK_KV_EXPECT_ABSENT: return !present;
    case WK_KV_EXPECT_VERSION: return present && current == expect.version;
  }
  return false;
}

const char *wk_kv_expect_encode(wk_kv_expect expect, char out[21]) {
  switch (expect.kind) {
    case WK_KV_EXPECT_ABSENT: memcpy(out, "absent", 7); return out;
    case WK_KV_EXPECT_VERSION: {
      char digits[21];
      size_t n = 0;
      uint64_t v = expect.version;
      do {
        digits[n++] = (char)('0' + v % 10);
        v /= 10;
      } while (v);
      for (size_t i = 0; i < n; i++) out[i] = digits[n - 1 - i];
      out[n] = 0;
      return out;
    }
    case WK_KV_EXPECT_ANY: break;
  }
  memcpy(out, "any", 4);
  return out;
}

bool wk_kv_expect_decode(const char *s, wk_kv_expect *out) {
  if (strcmp(s, "any") == 0) {
    *out = wk_kv_expect_any();
    return true;
  }
  if (strcmp(s, "absent") == 0) {
    *out = wk_kv_expect_absent();
    return true;
  }
  if (*s == '+') s++;
  if (!*s) return false;
  uint64_t v = 0;
  for (; *s; s++) {
    if (*s < '0' || *s > '9') return false;
    uint64_t d = (uint64_t)(*s - '0');
    if (v > (UINT64_MAX - d) / 10) return false;
    v = v * 10 + d;
  }
  *out = wk_kv_expect_version(v);
  return true;
}

void wk_kv_entry_free(wk_kv_entry *entry) {
  if (!entry) return;
  free((void *)entry->value.ptr);
  memset(entry, 0, sizeof *entry);
}

void wk_kv_encode_entry(wk_writer *w, const wk_kv_entry *entry) {
  wk_write_u64(w, entry->version);
  wk_write_u64(w, entry->expires_at);
  wk_write_bytes(w, entry->value.ptr, entry->value.len);
}

bool wk_kv_decode_entry(const void *p, size_t len, wk_kv_entry *out) {
  wk_reader r = wk_reader_of(p, len);
  uint64_t version, expires;
  const uint8_t *value;
  size_t value_len;
  if (!wk_read_u64(&r, &version) || !wk_read_u64(&r, &expires) || !wk_read_bytes(&r, &value, &value_len) ||
      !wk_reader_empty(&r))
    return false;
  out->version = version;
  out->expires_at = expires;
  out->value = wk_bytes_dup(value, value_len);
  return true;
}

void wk_kv_keys_free(wk_kv_keys *keys) {
  if (!keys) return;
  for (size_t i = 0; i < keys->count; i++) free((void *)keys->keys[i].ptr);
  free(keys->keys);
  keys->keys = NULL;
  keys->count = 0;
}

static void keys_push(wk_kv_keys *keys, size_t *cap, wk_bytes b) {
  if (keys->count == *cap) {
    *cap = *cap ? *cap * 2 : 8;
    keys->keys = xrealloc(keys->keys, *cap * sizeof *keys->keys);
  }
  keys->keys[keys->count++] = b;
}

void wk_kv_encode_keys(wk_writer *w, const wk_bytes *keys, size_t count) {
  wk_write_u64(w, count);
  for (size_t i = 0; i < count; i++) wk_write_bytes(w, keys[i].ptr, keys[i].len);
}

/* A count, then that many byte strings, into a fresh list. Grows as it
 * reads, so a count promising more than the buffer holds fails at the end
 * of the buffer instead of allocating it. */
static bool decode_byte_list(const void *p, size_t len, wk_kv_keys *out) {
  wk_reader r = wk_reader_of(p, len);
  wk_kv_keys keys = {NULL, 0};
  size_t cap = 0;
  uint64_t n;
  if (!wk_read_u64(&r, &n)) return false;
  for (uint64_t i = 0; i < n; i++) {
    const uint8_t *b;
    size_t b_len;
    if (!wk_read_bytes(&r, &b, &b_len)) {
      wk_kv_keys_free(&keys);
      return false;
    }
    keys_push(&keys, &cap, wk_bytes_dup(b, b_len));
  }
  if (!wk_reader_empty(&r)) {
    wk_kv_keys_free(&keys);
    return false;
  }
  *out = keys;
  return true;
}

bool wk_kv_decode_keys(const void *p, size_t len, wk_kv_keys *out) {
  wk_kv_keys page;
  if (!decode_byte_list(p, len, &page)) return false;
  if (page.count) {
    out->keys = xrealloc(out->keys, (out->count + page.count) * sizeof *out->keys);
    memcpy(out->keys + out->count, page.keys, page.count * sizeof *page.keys);
    out->count += page.count;
  }
  free(page.keys);
  return true;
}

static int compare_keys(const void *a, const void *b) {
  return wk_bytes_compare(*(const wk_bytes *)a, *(const wk_bytes *)b);
}

void wk_kv_merge_keys(wk_kv_keys *keys, uint32_t limit) {
  if (keys->count > 1) qsort(keys->keys, keys->count, sizeof *keys->keys, compare_keys);
  while (keys->count > limit) free((void *)keys->keys[--keys->count].ptr);
}

/* --------------------------------------------------------- read cache */

#define CACHE_BUCKETS 1024

typedef struct cache_node {
  struct cache_node *next;
  uint8_t *key;
  size_t len;
  uint64_t at;
  bool present;
  wk_kv_entry entry;
} cache_node;

struct wk_kv_cache {
  cache_node *buckets[CACHE_BUCKETS];
  size_t size;
  size_t capacity;
  size_t budget;
  size_t bytes;
};

/* The bytes one cached entry counts against the budget. */
static size_t cost(size_t key_len, const wk_kv_entry *entry) {
  return key_len + (entry ? entry->value.len : 0);
}

static size_t bucket(const void *key, size_t len) {
  return wk_kv_shard_for(wk_bytes_of(key, len), CACHE_BUCKETS);
}

static cache_node **find(wk_kv_cache *c, const void *key, size_t len) {
  cache_node **at = &c->buckets[bucket(key, len)];
  for (; *at; at = &(*at)->next)
    if ((*at)->len == len && (len == 0 || memcmp((*at)->key, key, len) == 0)) return at;
  return at;
}

static void drop(wk_kv_cache *c, cache_node **at) {
  cache_node *n = *at;
  *at = n->next;
  c->bytes -= cost(n->len, n->present ? &n->entry : NULL);
  free(n->key);
  wk_kv_entry_free(&n->entry);
  free(n);
  c->size--;
}

wk_kv_cache *wk_kv_cache_new(size_t capacity, size_t budget) {
  wk_kv_cache *c = calloc(1, sizeof *c);
  if (!c) abort();
  c->capacity = capacity;
  c->budget = budget;
  return c;
}

void wk_kv_cache_free(wk_kv_cache *c) {
  if (!c) return;
  for (size_t i = 0; i < CACHE_BUCKETS; i++)
    while (c->buckets[i]) drop(c, &c->buckets[i]);
  free(c);
}

size_t wk_kv_cache_size(const wk_kv_cache *c) { return c->size; }

size_t wk_kv_cache_bytes(const wk_kv_cache *c) { return c->bytes; }

static bool expired(const cache_node *n, uint64_t now) {
  return n->present && n->entry.expires_at != 0 && n->entry.expires_at <= now;
}

int wk_kv_cache_get(const wk_kv_cache *c, const void *key, size_t len, uint64_t now, uint64_t max_age,
                    wk_kv_entry *out) {
  cache_node *n = *find((wk_kv_cache *)c, key, len);
  if (!n) return -1;
  uint64_t age = now > n->at ? now - n->at : 0;
  if (age >= max_age) return -1;
  if (!n->present || expired(n, now)) return 0;
  out->version = n->entry.version;
  out->expires_at = n->entry.expires_at;
  out->value = wk_bytes_dup(n->entry.value.ptr, n->entry.value.len);
  return 1;
}

static bool cache_full(const wk_kv_cache *c, size_t size) {
  return c->size >= c->capacity || c->bytes + size > c->budget;
}

void wk_kv_cache_insert(wk_kv_cache *c, const void *key, size_t len, uint64_t now, const wk_kv_entry *entry) {
  wk_kv_cache_remove(c, key, len);
  size_t size = cost(len, entry);
  if (size > c->budget) return;
  if (cache_full(c, size)) {
    for (size_t i = 0; i < CACHE_BUCKETS; i++) {
      cache_node **p = &c->buckets[i];
      while (*p) {
        if (expired(*p, now)) drop(c, p);
        else p = &(*p)->next;
      }
    }
    if (cache_full(c, size)) {
      for (size_t i = 0; i < CACHE_BUCKETS; i++)
        while (c->buckets[i]) drop(c, &c->buckets[i]);
    }
  }
  cache_node **at = find(c, key, len);
  cache_node *n = calloc(1, sizeof *n);
  if (!n) abort();
  n->key = xrealloc(NULL, len);
  if (len) memcpy(n->key, key, len);
  n->len = len;
  *at = n;
  c->size++;
  c->bytes += size;
  n->at = now;
  n->present = entry != NULL;
  if (entry) {
    n->entry.version = entry->version;
    n->entry.expires_at = entry->expires_at;
    n->entry.value = wk_bytes_dup(entry->value.ptr, entry->value.len);
  }
}

void wk_kv_cache_remove(wk_kv_cache *c, const void *key, size_t len) {
  cache_node **at = find(c, key, len);
  if (*at) drop(c, at);
}

/* --------------------------------------------------------------- queue */

void wk_queue_messages_free(wk_queue_messages *m) {
  if (!m) return;
  for (size_t i = 0; i < m->count; i++) free((void *)m->items[i].body.ptr);
  free(m->items);
  m->items = NULL;
  m->count = 0;
}

void wk_queue_dead_letters_free(wk_queue_dead_letters *d) {
  if (!d) return;
  for (size_t i = 0; i < d->count; i++) {
    free((void *)d->items[i].message.body.ptr);
    free((void *)d->items[i].reason.ptr);
  }
  free(d->items);
  d->items = NULL;
  d->count = 0;
}

static void write_message(wk_writer *w, const wk_queue_message *m) {
  wk_write_u64(w, m->id);
  wk_write_u64(w, m->attempt);
  wk_write_u64(w, m->enqueued_at);
  wk_write_bytes(w, m->body.ptr, m->body.len);
}

/* A message; the body points into the reader's buffer. An attempt past
 * UINT32_MAX is malformed (Rust: u32::try_from). */
static bool read_message(wk_reader *r, wk_queue_message *m) {
  uint64_t attempt;
  const uint8_t *body;
  size_t body_len;
  if (!wk_read_u64(r, &m->id) || !wk_read_u64(r, &attempt) || attempt > UINT32_MAX ||
      !wk_read_u64(r, &m->enqueued_at) || !wk_read_bytes(r, &body, &body_len))
    return false;
  m->attempt = (uint32_t)attempt;
  m->body.ptr = (const char *)body;
  m->body.len = body_len;
  return true;
}

void wk_queue_encode_messages(wk_writer *w, const wk_queue_message *items, size_t count) {
  wk_write_u64(w, count);
  for (size_t i = 0; i < count; i++) write_message(w, &items[i]);
}

bool wk_queue_decode_messages(const void *p, size_t len, wk_queue_messages *out) {
  wk_reader r = wk_reader_of(p, len);
  wk_queue_messages list = {NULL, 0};
  size_t cap = 0;
  uint64_t n;
  if (!wk_read_u64(&r, &n)) return false;
  for (uint64_t i = 0; i < n; i++) {
    wk_queue_message m;
    if (!read_message(&r, &m)) {
      wk_queue_messages_free(&list);
      return false;
    }
    if (list.count == cap) {
      cap = cap ? cap * 2 : 8;
      list.items = xrealloc(list.items, cap * sizeof *list.items);
    }
    m.body = wk_bytes_dup(m.body.ptr, m.body.len);
    list.items[list.count++] = m;
  }
  if (!wk_reader_empty(&r)) {
    wk_queue_messages_free(&list);
    return false;
  }
  *out = list;
  return true;
}

void wk_queue_encode_settlements(wk_writer *w, const wk_queue_settlement *items, size_t count) {
  wk_write_u64(w, count);
  for (size_t i = 0; i < count; i++) {
    const wk_queue_outcome *o = &items[i].outcome;
    uint64_t kind = o->kind == WK_QUEUE_ACK ? 0 : 1;
    uint64_t delay = o->kind == WK_QUEUE_ACK ? 0 : o->kind == WK_QUEUE_RETRY ? UINT64_MAX : o->delay_ms;
    wk_write_u64(w, items[i].id);
    wk_write_u64(w, items[i].attempt);
    wk_write_u64(w, kind);
    wk_write_u64(w, delay);
  }
}

bool wk_queue_decode_settlements(const void *p, size_t len, wk_queue_settlement **items, size_t *count) {
  wk_reader r = wk_reader_of(p, len);
  wk_queue_settlement *list = NULL;
  size_t n_items = 0, cap = 0;
  uint64_t n;
  if (!wk_read_u64(&r, &n)) return false;
  for (uint64_t i = 0; i < n; i++) {
    uint64_t id, attempt, kind, delay;
    if (!wk_read_u64(&r, &id) || !wk_read_u64(&r, &attempt) || attempt > UINT32_MAX || !wk_read_u64(&r, &kind) ||
        !wk_read_u64(&r, &delay) || kind > 1) {
      free(list);
      return false;
    }
    if (n_items == cap) {
      cap = cap ? cap * 2 : 8;
      list = xrealloc(list, cap * sizeof *list);
    }
    wk_queue_settlement s = {id, (uint32_t)attempt, {WK_QUEUE_ACK, 0}};
    if (kind == 1) s.outcome = delay == UINT64_MAX ? wk_queue_retry_outcome() : wk_queue_retry_after(delay);
    list[n_items++] = s;
  }
  if (!wk_reader_empty(&r)) {
    free(list);
    return false;
  }
  *items = list;
  *count = n_items;
  return true;
}

void wk_queue_encode_counts(wk_writer *w, const uint64_t *counts, size_t count) {
  wk_write_u64(w, count);
  for (size_t i = 0; i < count; i++) wk_write_u64(w, counts[i]);
}

bool wk_queue_decode_counts(const void *p, size_t len, uint64_t **counts, size_t *count) {
  wk_reader r = wk_reader_of(p, len);
  uint64_t n;
  if (!wk_read_u64(&r, &n)) return false;
  /* Exactly n counts must follow: checked before allocating. */
  if (n > r.len / 8 || r.len != n * 8) return false;
  uint64_t *out = xrealloc(NULL, (size_t)n * sizeof *out);
  for (uint64_t i = 0; i < n; i++) wk_read_u64(&r, &out[i]);
  *counts = out;
  *count = (size_t)n;
  return true;
}

void wk_queue_encode_bodies(wk_writer *w, const wk_bytes *bodies, size_t count) {
  wk_kv_encode_keys(w, bodies, count);
}

bool wk_queue_decode_bodies(const void *p, size_t len, wk_kv_keys *out) { return decode_byte_list(p, len, out); }

void wk_queue_encode_dead(wk_writer *w, const wk_queue_dead_letter *items, size_t count, bool page) {
  wk_write_u64(w, count);
  for (size_t i = 0; i < count; i++) {
    write_message(w, &items[i].message);
    wk_write_u64(w, items[i].failed_at);
    wk_write_bytes(w, items[i].reason.ptr, items[i].reason.len);
    if (page) wk_write_u64(w, items[i].body_omitted);
  }
}

bool wk_queue_decode_dead(const void *p, size_t len, bool page, wk_queue_dead_letters *out) {
  static const char left_out[] = "too large: ";
  wk_reader r = wk_reader_of(p, len);
  wk_queue_dead_letters list = {NULL, 0};
  size_t cap = 0;
  uint64_t n;
  if (!wk_read_u64(&r, &n)) return false;
  for (uint64_t i = 0; i < n; i++) {
    wk_queue_dead_letter d;
    const uint8_t *reason;
    size_t reason_len;
    uint64_t omitted = 0;
    /* The reason must be UTF-8 (Rust: String::from_utf8). */
    if (!read_message(&r, &d.message) || !wk_read_u64(&r, &d.failed_at) || !wk_read_bytes(&r, &reason, &reason_len) ||
        !wk_utf8_valid(reason, reason_len) || (page && !wk_read_u64(&r, &omitted)) || omitted > 1) {
      wk_queue_dead_letters_free(&list);
      return false;
    }
    if (list.count == cap) {
      cap = cap ? cap * 2 : 8;
      list.items = xrealloc(list.items, cap * sizeof *list.items);
    }
    d.message.body = wk_bytes_dup(d.message.body.ptr, d.message.body.len);
    d.reason = wk_bytes_dup(reason, reason_len);
    /* The listing of before has no place for it but the reason. */
    d.body_omitted = page ? omitted == 1
                          : d.message.body.len == 0 && reason_len >= sizeof left_out - 1 &&
                                memcmp(reason, left_out, sizeof left_out - 1) == 0;
    list.items[list.count++] = d;
  }
  if (!wk_reader_empty(&r)) {
    wk_queue_dead_letters_free(&list);
    return false;
  }
  *out = list;
  return true;
}

/* ------------------------------------------------------------ workflow */

static const char *const STATE_NAMES[] = {"running", "waiting", "completed", "failed", "cancelled"};
#define STATE_COUNT (sizeof STATE_NAMES / sizeof *STATE_NAMES)

const char *wk_workflow_state_name(wk_workflow_state state) {
  return (unsigned)state < STATE_COUNT ? STATE_NAMES[state] : "unknown";
}

bool wk_workflow_state_is_finished(wk_workflow_state state) {
  return state == WK_WORKFLOW_COMPLETED || state == WK_WORKFLOW_FAILED || state == WK_WORKFLOW_CANCELLED;
}

void wk_workflow_status_free(wk_workflow_status *status) {
  if (!status) return;
  for (size_t i = 0; i < status->waiting_count; i++) free((void *)status->waiting_for[i].ptr);
  free(status->waiting_for);
  free((void *)status->output.ptr);
  free((void *)status->error.ptr);
  memset(status, 0, sizeof *status);
}

void wk_workflow_encode_status(wk_writer *w, const wk_workflow_status *s) {
  const char *state = wk_workflow_state_name(s->state);
  wk_write_bytes(w, state, strlen(state));
  wk_write_u64(w, s->wake_at);
  /* The names joined with '\n'. */
  wk_writer names = {0};
  for (size_t i = 0; i < s->waiting_count; i++) {
    size_t n = s->waiting_for[i].len;
    wk_reserve(&names, n + 1);
    if (i) names.ptr[names.len++] = '\n';
    if (n) memcpy(names.ptr + names.len, s->waiting_for[i].ptr, n);
    names.len += n;
  }
  wk_write_bytes(w, names.ptr, names.len);
  free(names.ptr);
  wk_write_u64(w, s->has_output ? 1 : 0);
  wk_write_bytes(w, s->output.ptr, s->has_output ? s->output.len : 0);
  wk_write_bytes(w, s->error.ptr, s->error.len);
  wk_write_u64(w, s->positions);
}

bool wk_workflow_decode_status(const void *p, size_t len, wk_workflow_status *out) {
  wk_reader r = wk_reader_of(p, len);
  const uint8_t *state, *names, *output, *error;
  size_t state_len, names_len, output_len, error_len;
  uint64_t wake_at, has_output, positions;
  if (!wk_read_bytes(&r, &state, &state_len) || !wk_read_u64(&r, &wake_at) ||
      !wk_read_bytes(&r, &names, &names_len) || !wk_read_u64(&r, &has_output) ||
      !wk_read_bytes(&r, &output, &output_len) || !wk_read_bytes(&r, &error, &error_len) ||
      !wk_read_u64(&r, &positions))
    return false;
  /* Text must be UTF-8 (Rust: str::from_utf8). Bytes left over are
   * ignored, as Rust's decode_status does. */
  if (!wk_utf8_valid(names, names_len) || !wk_utf8_valid(error, error_len)) return false;
  size_t s = 0;
  while (s < STATE_COUNT && !(strlen(STATE_NAMES[s]) == state_len && memcmp(STATE_NAMES[s], state, state_len) == 0))
    s++;
  if (s == STATE_COUNT) return false;
  wk_workflow_status st;
  memset(&st, 0, sizeof st);
  st.state = (wk_workflow_state)s;
  st.wake_at = wake_at;
  /* Split on '\n', dropping empty names (Rust filters them out). */
  size_t cap = 0;
  for (size_t at = 0; at < names_len;) {
    const uint8_t *nl = memchr(names + at, '\n', names_len - at);
    size_t n = nl ? (size_t)(nl - (names + at)) : names_len - at;
    if (n) {
      if (st.waiting_count == cap) {
        cap = cap ? cap * 2 : 4;
        st.waiting_for = xrealloc(st.waiting_for, cap * sizeof *st.waiting_for);
      }
      st.waiting_for[st.waiting_count++] = wk_bytes_dup(names + at, n);
    }
    at += n + 1;
  }
  /* Exactly 1 means an output (Rust: `== 1`). */
  st.has_output = has_output == 1;
  st.output = st.has_output ? wk_bytes_dup(output, output_len) : wk_bytes_dup("", 0);
  st.error = wk_bytes_dup(error, error_len);
  st.positions = positions;
  *out = st;
  return true;
}

/* ------------------------------------------------------- a stranger's JSON */

#define JSON_DEPTH 16
#define JSON_MEMBERS 64

typedef struct json {
  const char *at, *end;
  char *to; /* where the next string goes, unescaped: never longer than it was */
  bool bad;
} json;

static bool json_value(json *j, int depth, wk_bytes *text);

static char json_peek(const json *j) { return !j->bad && j->at < j->end ? *j->at : 0; }
/* The next byte is read: at the end there is none, and a pointer may not go further. */
static void json_step(json *j) {
  if (j->at < j->end) j->at++;
}

static void json_space(json *j) {
  for (char c; (c = json_peek(j)) == ' ' || c == '\t' || c == '\n' || c == '\r';) json_step(j);
}

static void json_eat(json *j, const char *word) {
  size_t n = strlen(word);
  if (j->bad || (size_t)(j->end - j->at) < n || memcmp(j->at, word, n) != 0) {
    j->bad = true;
    return;
  }
  j->at += n;
}

static uint32_t json_hex(json *j) {
  uint32_t v = 0;
  for (int i = 0; i < 4; i++, json_step(j)) {
    char c = json_peek(j), low = (char)(c | 0x20);
    if (c >= '0' && c <= '9')
      v = v << 4 | (uint32_t)(c - '0');
    else if (low >= 'a' && low <= 'f')
      v = v << 4 | (uint32_t)(low - 'a' + 10);
    else {
      j->bad = true;
      return 0;
    }
  }
  return v;
}

static void json_put(json *j, uint32_t c) {
  if (c < 0x80) {
    *j->to++ = (char)c;
  } else if (c < 0x800) {
    *j->to++ = (char)(0xc0 | c >> 6);
    *j->to++ = (char)(0x80 | (c & 0x3f));
  } else if (c < 0x10000) {
    *j->to++ = (char)(0xe0 | c >> 12);
    *j->to++ = (char)(0x80 | (c >> 6 & 0x3f));
    *j->to++ = (char)(0x80 | (c & 0x3f));
  } else {
    *j->to++ = (char)(0xf0 | c >> 18);
    *j->to++ = (char)(0x80 | (c >> 12 & 0x3f));
    *j->to++ = (char)(0x80 | (c >> 6 & 0x3f));
    *j->to++ = (char)(0x80 | (c & 0x3f));
  }
}

static wk_bytes json_text(json *j) {
  static const char marks[] = "\"\\/bfnrt", means[] = "\"\\/\b\f\n\r\t";
  char *from = j->to;
  json_eat(j, "\"");
  while (!j->bad && j->at < j->end) {
    char c = *j->at++;
    if (c == '"') return (wk_bytes){from, (size_t)(j->to - from)};
    if ((unsigned char)c < 0x20) break; /* a raw control character */
    if (c != '\\') {
      *j->to++ = c;
      continue;
    }
    c = json_peek(j);
    json_step(j);
    const char *mark = c ? strchr(marks, c) : NULL;
    if (mark) {
      *j->to++ = means[mark - marks];
    } else if (c == 'u') {
      uint32_t u = json_hex(j);
      if (u >= 0xd800 && u < 0xe000) {
        /* A high half, and then its low one. */
        if (u >= 0xdc00) j->bad = true;
        json_eat(j, "\\u");
        uint32_t low = j->bad ? 0 : json_hex(j);
        if (low < 0xdc00 || low >= 0xe000) j->bad = true;
        u = 0x10000 + ((u - 0xd800) << 10) + (low - 0xdc00);
      }
      if (!j->bad) json_put(j, u);
    } else {
      break;
    }
  }
  j->bad = true;
  return (wk_bytes){from, 0};
}

static bool json_digits(json *j) {
  const char *from = j->at;
  for (char c; (c = json_peek(j)) >= '0' && c <= '9';) json_step(j);
  return j->at > from;
}

static void json_number(json *j) {
  if (json_peek(j) == '-') json_step(j);
  if (json_peek(j) == '0')
    json_step(j);
  else if (!json_digits(j))
    j->bad = true;
  if (json_peek(j) == '.') {
    json_step(j);
    if (!json_digits(j)) j->bad = true;
  }
  if (json_peek(j) == 'e' || json_peek(j) == 'E') {
    json_step(j);
    if (json_peek(j) == '+' || json_peek(j) == '-') json_step(j);
    if (!json_digits(j)) j->bad = true;
  }
}

/* Whether what begins here has an element; and after one, whether there is one more. */
static bool json_open(json *j, int depth, char end) {
  if (depth >= JSON_DEPTH) j->bad = true;
  json_step(j);
  json_space(j);
  if (json_peek(j) != end) return !j->bad;
  json_step(j);
  return false;
}
static bool json_next(json *j, char end) {
  json_space(j);
  char c = json_peek(j);
  if (c != ',' && c != end) j->bad = true;
  json_step(j);
  return !j->bad && c == ',';
}

static void json_object(json *j, int depth, const char *const *keys, size_t count, wk_bytes *out) {
  wk_bytes seen[JSON_MEMBERS];
  size_t members = 0;
  for (bool more = json_open(j, depth, '}'); more; more = json_next(j, '}')) {
    json_space(j);
    wk_bytes key = json_text(j), value;
    json_space(j);
    json_eat(j, ":");
    bool text = json_value(j, depth + 1, &value);
    for (size_t i = 0; i < members; i++) j->bad |= wk_bytes_compare(seen[i], key) == 0;
    if (members == JSON_MEMBERS) j->bad = true;
    if (j->bad) return;
    seen[members++] = key;
    for (size_t i = 0; i < count; i++)
      if (text && key.len == strlen(keys[i]) && memcmp(key.ptr, keys[i], key.len) == 0) out[i] = value;
  }
}

/* Any value; true with its text if it is a string. */
static bool json_value(json *j, int depth, wk_bytes *text) {
  json_space(j);
  switch (json_peek(j)) {
    case '"': *text = json_text(j); return !j->bad;
    case '{': json_object(j, depth, NULL, 0, NULL); break;
    case '[':
      for (bool more = json_open(j, depth, ']'); more; more = json_next(j, ']')) json_value(j, depth + 1, text);
      break;
    case 't': json_eat(j, "true"); break;
    case 'f': json_eat(j, "false"); break;
    case 'n': json_eat(j, "null"); break;
    default: json_number(j);
  }
  return false;
}

bool wk_json_texts(const void *text, size_t len, const char *const *keys, size_t count, wk_bytes *out, char **memory) {
  for (size_t i = 0; i < count; i++) out[i] = (wk_bytes){0};
  *memory = NULL;
  if (len == 0 || !wk_utf8_valid(text, len)) return false;
  *memory = malloc(len);
  if (!*memory) abort();
  json j = {.at = text, .end = (const char *)text + len, .to = *memory};
  json_space(&j);
  if (json_peek(&j) != '{') return false;
  json_object(&j, 0, keys, count, out);
  json_space(&j);
  return !j.bad && j.at == j.end;
}

/* Named workflow steps. Names and event payloads need separate bounds. */
static bool step_read(wk_reader *r, wk_bytes *b, size_t max) {
  const uint8_t *p;
  if (!wk_read_bytes(r, &p, &b->len) || b->len > max)
    return false;
  b->ptr = (const char *)p;
  return true;
}
static bool step_text(wk_bytes b) {
  return b.len && !memchr(b.ptr, 0, b.len) && !memchr(b.ptr, '\n', b.len) && wk_utf8_valid(b.ptr, b.len);
}
static bool step_name(wk_reader *r, wk_bytes *b) {
  return step_read(r, b, 128) && step_text(*b);
}
bool wk_step_id(wk_bytes id) {
  return id.len <= 126 && step_text(id);
}
bool wk_step_decode(wk_bytes body, wk_step *s) {
  wk_reader r = wk_reader_of(body.ptr, body.len);
  uint64_t sig;
  *s = (wk_step){0};
  if (!step_name(&r, &s->definition) || !wk_read_u64(&r, &s->position) ||
      !step_name(&r, &s->name) || !step_name(&r, &s->key) || !step_read(&r, &s->input, 65536) ||
      !wk_read_u64(&r, &sig) || sig > 2)
    return false;
  s->signal = (wk_step_signal)sig;
  if (sig == 1 && !step_read(&r, &s->payload, 4096))
    return false;
  /* Match the last hyphen and the full decimal position. */
  char suffix[22];
  int n = snprintf(suffix, sizeof suffix, "-%" PRIu64, s->position);
  return wk_reader_empty(&r) && n > 0 && (size_t)n < sizeof suffix && s->key.len > (size_t)n &&
         !memcmp(s->key.ptr + s->key.len - n, suffix, (size_t)n);
}
bool wk_step_valid(wk_bytes body, bool saved) {
  wk_reader r = wk_reader_of(body.ptr, body.len);
  wk_bytes tag, b;
  uint64_t flag;
  if (!step_read(&r, &tag, 5))
    return false;
#define TAG(s) (tag.len == sizeof(s) - 1 && !memcmp(tag.ptr, s, sizeof(s) - 1))
  if (TAG("retry") || TAG("fail")) {
    if (!step_read(&r, &b, 1024) || !b.len || !wk_utf8_valid(b.ptr, b.len))
      return false;
    if (TAG("retry")) {
      if (saved || !wk_read_u64(&r, &flag) || flag > 1)
        return false;
      if (flag && (!step_name(&r, &b) || !step_read(&r, &b, 65536)))
        return false;
    }
  } else if (TAG("next") || TAG("sleep") || TAG("wait") || TAG("done")) {
    if (!step_read(&r, &b, 65536))
      return false;
    if (!TAG("done") && (!step_name(&r, &b) || !step_read(&r, &b, 65536)))
      return false;
    if (TAG("wait") && !step_name(&r, &b))
      return false;
    if ((TAG("wait") || TAG("sleep")) && (!wk_read_u64(&r, &flag) || flag > 31536000000ULL))
      return false;
  } else
    return false;
#undef TAG
  return wk_reader_empty(&r);
}
static void step_field(wk_step_reply *o, wk_bytes value) {
  if (value.len > 65536) {
    o->invalid = true;
    return;
  }
  wk_write_bytes(&o->frame, value.ptr, value.len);
}
static void step_begin(wk_step_reply *o, const char *tag, wk_bytes value) {
  step_field(o, wk_str(tag));
  step_field(o, value);
}
static void step_target(wk_step_reply *o, wk_step_target t) {
  step_field(o, t.name);
  step_field(o, t.input);
}
void wk_step_next(wk_step_reply *o, wk_bytes b, wk_step_target t) {
  step_begin(o, "next", b);
  step_target(o, t);
}
void wk_step_sleep(wk_step_reply *o, wk_bytes b, wk_step_target t, uint64_t ms) {
  step_begin(o, "sleep", b);
  step_target(o, t);
  wk_write_u64(&o->frame, ms);
}
void wk_step_wait(wk_step_reply *o, wk_bytes b, wk_step_target t, wk_bytes event, uint64_t ms) {
  step_begin(o, "wait", b);
  step_target(o, t);
  step_field(o, event);
  wk_write_u64(&o->frame, ms);
}
void wk_step_done(wk_step_reply *o, wk_bytes b) { step_begin(o, "done", b); }
void wk_step_fail(wk_step_reply *o, wk_bytes reason) { step_begin(o, "fail", reason); }
void wk_step_retry(wk_step_reply *o, wk_bytes reason, const wk_step_target *t) {
  /* An error returned after setting an answer must still roll back. */
  o->frame.len = 0;
  o->invalid = false;
  o->retry = true;
  step_begin(o, "retry", reason);
  wk_write_u64(&o->frame, t != NULL);
  if (t)
    step_target(o, *t);
}
