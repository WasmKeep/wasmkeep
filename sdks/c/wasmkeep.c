/* The WasmKeep C SDK, on top of the bindings `wit-bindgen c` generates for
 * the `actor` world (actor.h). See wasmkeep.h. */
#include "wasmkeep.h"
#include "wasmkeep_wire.h"

#include <stdio.h>
#include <stdlib.h>
#include <strings.h>
#include <time.h>

#include "actor.h"

#define WK_WEAK __attribute__((weak))

/* -------------------------------------------------------------- errors */

static char error_message[512];
static const char *error_kind = "";

static void set_error(const char *kind, const uint8_t *msg, size_t len) {
  error_kind = kind;
  if (len >= sizeof error_message) len = sizeof error_message - 1;
  memcpy(error_message, msg, len);
  error_message[len] = 0;
}

static void fail_with(const char *kind, const char *msg) { set_error(kind, (const uint8_t *)msg, strlen(msg)); }

void wk_set_error_(const char *kind, const char *message) { fail_with(kind, message); }

const char *wk_error(void) { return error_message; }
const char *wk_error_kind(void) { return error_kind; }

/* Frees a stream error, and drops the error handle a broken stream gives
 * (the generated free does not), or the host keeps it. */
static void release_stream_error(wasi_io_streams_stream_error_t *err) {
  if (err->tag == WASI_IO_STREAMS_STREAM_ERROR_LAST_OPERATION_FAILED) {
    wasi_io_error_error_drop_own(err->val.last_operation_failed);
  }
  wasi_io_streams_stream_error_free(err);
}

/* ------------------------------------------------------------- storage */

static actor_string_t str(const char *s) {
  actor_string_t out = {(uint8_t *)s, strlen(s)};
  return out;
}

#ifndef WK_FRONT
static wasmkeep_actor_storage_list_value_t to_params(const wk_value *params, size_t n) {
  wasmkeep_actor_storage_list_value_t list = {NULL, n};
  if (n == 0) return list;
  list.ptr = calloc(n, sizeof *list.ptr);
  for (size_t i = 0; i < n; i++) {
    wasmkeep_actor_types_value_t *v = &list.ptr[i];
    switch (params[i].type) {
      case WK_NULL: v->tag = WASMKEEP_ACTOR_TYPES_VALUE_NULL; break;
      case WK_INTEGER: v->tag = WASMKEEP_ACTOR_TYPES_VALUE_INTEGER; v->val.integer = params[i].as.integer; break;
      case WK_REAL: v->tag = WASMKEEP_ACTOR_TYPES_VALUE_REAL; v->val.real = params[i].as.real; break;
      case WK_TEXT:
        v->tag = WASMKEEP_ACTOR_TYPES_VALUE_TEXT;
        v->val.text.ptr = (uint8_t *)params[i].as.bytes.ptr;
        v->val.text.len = params[i].as.bytes.len;
        break;
      case WK_BLOB:
        v->tag = WASMKEEP_ACTOR_TYPES_VALUE_BLOB;
        v->val.blob.ptr = (uint8_t *)params[i].as.bytes.ptr;
        v->val.blob.len = params[i].as.bytes.len;
        break;
    }
  }
  return list;
}

static const char *sql_kind(wasmkeep_actor_types_sql_error_kind_t kind) {
  static const char *const names[] = {"syntax", "constraint", "bind", "multiple-statements",
                                      "quota-exceeded", "not-allowed", "internal"};
  return kind < sizeof names / sizeof *names ? names[kind] : "internal";
}

static void sql_failed(wasmkeep_actor_storage_sql_error_t *err) {
  set_error(sql_kind(err->kind), err->message.ptr, err->message.len);
  wasmkeep_actor_storage_sql_error_free(err);
}

typedef bool (*exec_fn)(actor_string_t *, wasmkeep_actor_storage_list_value_t *, uint64_t *,
                        wasmkeep_actor_storage_sql_error_t *);

static int64_t run_exec(exec_fn f, const char *sql, const wk_value *params, size_t n) {
  actor_string_t s = str(sql);
  wasmkeep_actor_storage_list_value_t list = to_params(params, n);
  uint64_t changed = 0;
  wasmkeep_actor_storage_sql_error_t err;
  bool ok = f(&s, &list, &changed, &err);
  free(list.ptr); /* the values themselves are borrowed */
  if (!ok) {
    sql_failed(&err);
    return -1;
  }
  return (int64_t)changed;
}

int64_t wk_exec_v(const char *sql, const wk_value *params, size_t n) {
  return run_exec(wasmkeep_actor_storage_exec, sql, params, n);
}

int64_t wk_exec_durable_v(const char *sql, const wk_value *params, size_t n) {
  return run_exec(wasmkeep_actor_storage_exec_durable, sql, params, n);
}

bool wk_query_v(wk_rows *rows, const char *sql, const wk_value *params, size_t n) {
  memset(rows, 0, sizeof *rows);
  actor_string_t s = str(sql);
  wasmkeep_actor_storage_list_value_t list = to_params(params, n);
  wasmkeep_actor_storage_rows_t *raw = calloc(1, sizeof *raw);
  wasmkeep_actor_storage_sql_error_t err;
  bool ok = wasmkeep_actor_storage_query(&s, &list, raw, &err);
  free(list.ptr);
  if (!ok) {
    free(raw);
    sql_failed(&err);
    return false;
  }
  rows->count = raw->values.len;
  rows->columns = raw->columns.len;
  rows->raw_ = raw;
  return true;
}

void wk_rows_free(wk_rows *rows) {
  if (rows->raw_) {
    wasmkeep_actor_storage_rows_free(rows->raw_);
    free(rows->raw_);
  }
  memset(rows, 0, sizeof *rows);
}

wk_value wk_get(const wk_rows *rows, size_t row, size_t column) {
  const wasmkeep_actor_storage_rows_t *raw = rows->raw_;
  if (!raw || row >= raw->values.len || column >= raw->values.ptr[row].len) return wk_null();
  const wasmkeep_actor_types_value_t *v = &raw->values.ptr[row].ptr[column];
  switch (v->tag) {
    case WASMKEEP_ACTOR_TYPES_VALUE_INTEGER: return wk_int(v->val.integer);
    case WASMKEEP_ACTOR_TYPES_VALUE_REAL: return wk_real(v->val.real);
    case WASMKEEP_ACTOR_TYPES_VALUE_TEXT: return wk_text_n((const char *)v->val.text.ptr, v->val.text.len);
    case WASMKEEP_ACTOR_TYPES_VALUE_BLOB: return wk_blob(v->val.blob.ptr, v->val.blob.len);
    default: return wk_null();
  }
}

long wk_column(const wk_rows *rows, const char *name) {
  const wasmkeep_actor_storage_rows_t *raw = rows->raw_;
  size_t len = strlen(name);
  for (size_t i = 0; raw && i < raw->columns.len; i++) {
    if (raw->columns.ptr[i].len == len && memcmp(raw->columns.ptr[i].ptr, name, len) == 0) return (long)i;
  }
  return -1;
}

bool wk_try_query_int_v(int64_t *value, const char *sql, const wk_value *params, size_t n) {
  wk_rows rows;
  *value = 0;
  if (!wk_query_v(&rows, sql, params, n)) return false;
  bool found = rows.count > 0;
  if (found) *value = wk_get_int(&rows, 0, 0);
  else fail_with("internal", "query returned no rows");
  wk_rows_free(&rows);
  return found;
}

int64_t wk_query_int_v(const char *sql, const wk_value *params, size_t n) {
  int64_t value;
  if (!wk_try_query_int_v(&value, sql, params, n)) {
    fprintf(stderr, "wk_query_int: %s: %s\n", error_kind, error_message);
    abort();
  }
  return value;
}

void wk_delete_self(void) { wasmkeep_actor_storage_delete_self(); }

bool wk_delete_self_durable(void) {
  wasmkeep_actor_storage_sql_error_t err;
  if (wasmkeep_actor_storage_delete_self_durable(&err)) return true;
  sql_failed(&err);
  return false;
}

bool wk_flush(void) {
  wasmkeep_actor_storage_sql_error_t err;
  if (wasmkeep_actor_storage_flush(&err)) return true;
  sql_failed(&err);
  return false;
}

#endif /* WK_FRONT */

static char *dup_str(const actor_string_t *s) {
  char *out = malloc(s->len + 1);
  if (!out) abort();
  memcpy(out, s->ptr, s->len);
  out[s->len] = 0;
  return out;
}

/* Values never change during an instance's life, so each name is fetched
 * once and kept (set or not) in a short list. */
typedef struct env_entry {
  struct env_entry *next;
  char *name;
  char *value; /* NULL: not set */
} env_entry;

const char *wk_env(const char *name) {
  static env_entry *cache;
  for (env_entry *e = cache; e; e = e->next)
    if (strcmp(e->name, name) == 0) return e->value;
  env_entry *e = malloc(sizeof *e);
  if (!e) abort();
  actor_string_t key, raw;
  actor_string_set(&key, name);
  e->name = dup_str(&key);
  e->value = wasmkeep_actor_env_get(&key, &raw) ? dup_str(&raw) : NULL;
  if (e->value) actor_string_free(&raw);
  e->next = cache;
  cache = e;
  return e->value;
}

wk_address wk_self_address(void) {
  /* An instance serves one actor, so the address never changes: fetch once. */
  static wk_address cached;
  if (!cached.tenant) {
    wasmkeep_actor_actors_actor_address_t raw;
    wasmkeep_actor_actors_self_address(&raw);
    cached.class_name = dup_str(&raw.class_);
    cached.name = dup_str(&raw.name);
    cached.tenant = dup_str(&raw.tenant);
    wasmkeep_actor_actors_actor_address_free(&raw);
  }
  return cached;
}

int64_t wk_now_ms(void) {
  struct timespec ts;
  clock_gettime(CLOCK_REALTIME, &ts);
  return (int64_t)ts.tv_sec * 1000 + ts.tv_nsec / 1000000;
}

/* --------------------------------------------------------------- files */

static void *copied(const void *from, size_t size) {
  void *out = malloc(size);
  if (!out) abort();
  memcpy(out, from, size);
  return out;
}

static actor_string_t borrowed(wk_bytes b) {
  actor_string_t out = {(uint8_t *)b.ptr, b.len};
  return out;
}

static wk_bytes viewed(const actor_string_t *s) {
  wk_bytes out = {(const char *)s->ptr, s->len};
  return out;
}

/* An empty text is none given. */
static actor_option_string_t optional_text(wk_bytes b) {
  actor_option_string_t out = {b.len > 0, borrowed(b)};
  return out;
}

/* The kind, and `kind: detail` (or the kind alone) as the message. */
static void blobs_failed(wasmkeep_actor_blobs_blob_error_t *err) {
  static const char *const kinds[] = {"invalid-key", "too-large", "quota-exceeded",
                                      "conflict", "not-allowed", "unavailable"};
  const char *kind = err->tag < sizeof kinds / sizeof *kinds ? kinds[err->tag] : "unavailable";
  const actor_string_t *detail = NULL;
  switch (err->tag) {
    case WASMKEEP_ACTOR_BLOBS_BLOB_ERROR_INVALID_KEY: detail = &err->val.invalid_key; break;
    case WASMKEEP_ACTOR_BLOBS_BLOB_ERROR_NOT_ALLOWED: detail = &err->val.not_allowed; break;
    case WASMKEEP_ACTOR_BLOBS_BLOB_ERROR_UNAVAILABLE: detail = &err->val.unavailable; break;
    default: break;
  }
  char said[sizeof error_message];
  if (detail && detail->len > 0) snprintf(said, sizeof said, "%s: %.*s", kind, (int)detail->len, (char *)detail->ptr);
  else snprintf(said, sizeof said, "%s", kind);
  fail_with(kind, said);
  wasmkeep_actor_blobs_blob_error_free(err);
}

static wk_blobs_info to_info(const wasmkeep_actor_blobs_blob_info_t *raw) {
  wk_blobs_info out = {viewed(&raw->key), raw->size, viewed(&raw->content_type), viewed(&raw->etag),
                       raw->modified_ms, NULL};
  return out;
}

void wk_blobs_info_free(wk_blobs_info *info) {
  if (info->raw_) {
    wasmkeep_actor_blobs_blob_info_free(info->raw_);
    free(info->raw_);
  }
  memset(info, 0, sizeof *info);
}

int wk_blobs_head(wk_bytes key, wk_blobs_info *out) {
  memset(out, 0, sizeof *out);
  actor_string_t k = borrowed(key);
  wasmkeep_actor_blobs_option_blob_info_t found;
  wasmkeep_actor_blobs_blob_error_t err;
  if (!wasmkeep_actor_blobs_head(&k, &found, &err)) {
    blobs_failed(&err);
    return -1;
  }
  if (!found.is_some) return 0;
  *out = to_info(&found.val);
  out->raw_ = copied(&found.val, sizeof found.val);
  return 1;
}

int wk_blobs_get(wk_bytes key, wk_blobs_file *out) {
  memset(out, 0, sizeof *out);
  actor_string_t k = borrowed(key);
  wasmkeep_actor_blobs_option_tuple2_blob_info_list_u8_t found;
  wasmkeep_actor_blobs_blob_error_t err;
  if (!wasmkeep_actor_blobs_get(&k, &found, &err)) {
    blobs_failed(&err);
    return -1;
  }
  if (!found.is_some) return 0;
  out->info = to_info(&found.val.f0);
  out->body.ptr = (const char *)found.val.f1.ptr;
  out->body.len = found.val.f1.len;
  out->raw_ = copied(&found.val, sizeof found.val);
  return 1;
}

void wk_blobs_file_free(wk_blobs_file *file) {
  if (file->raw_) {
    wasmkeep_actor_blobs_tuple2_blob_info_list_u8_free(file->raw_);
    free(file->raw_);
  }
  memset(file, 0, sizeof *file);
}

static bool write_options(const wk_blobs_put_options *options, wasmkeep_actor_blobs_write_options_t *how) {
  memset(how, 0, sizeof *how);
  if (!options) return true;
  if (options->if_absent && options->if_match.len > 0) {
    fail_with("not-allowed", "not-allowed: if-absent and if-match are exclusive");
    return false;
  }
  how->content_type = optional_text(options->content_type);
  if (options->if_absent) {
    how->condition.tag = WASMKEEP_ACTOR_BLOBS_CONDITION_ABSENT;
  } else if (options->if_match.len > 0) {
    how->condition.tag = WASMKEEP_ACTOR_BLOBS_CONDITION_ETAG;
    how->condition.val.etag = borrowed(options->if_match);
  }
  return true;
}

/* Takes the information of a file that was written. */
static void written(wasmkeep_actor_blobs_blob_info_t *info, wk_blobs_info *out) {
  if (out) {
    *out = to_info(info);
    out->raw_ = copied(info, sizeof *info);
  } else {
    wasmkeep_actor_blobs_blob_info_free(info);
  }
}

bool wk_blobs_put(wk_bytes key, const void *body, size_t len, const wk_blobs_put_options *options,
                  wk_blobs_info *out) {
  if (out) memset(out, 0, sizeof *out);
  wasmkeep_actor_blobs_write_options_t how;
  if (!write_options(options, &how)) return false;
  actor_string_t k = borrowed(key);
  actor_list_u8_t bytes = {(uint8_t *)body, len};
  wasmkeep_actor_blobs_blob_info_t info;
  wasmkeep_actor_blobs_blob_error_t err;
  if (!wasmkeep_actor_blobs_put(&k, &bytes, &how, &info, &err)) {
    blobs_failed(&err);
    return false;
  }
  written(&info, out);
  return true;
}

/* A stream's call failed: unavailable, with the host's words, or `closed` when
 * the stream is closed. */
static void blob_stream_failed(wasi_io_streams_stream_error_t *err, const char *closed) {
  char said[sizeof error_message];
  if (err->tag == WASI_IO_STREAMS_STREAM_ERROR_CLOSED) {
    snprintf(said, sizeof said, "unavailable: %s", closed);
  } else {
    actor_string_t why;
    wasi_io_error_method_error_to_debug_string(wasi_io_error_borrow_error(err->val.last_operation_failed), &why);
    snprintf(said, sizeof said, "unavailable: %.*s", (int)why.len, (char *)why.ptr);
    actor_string_free(&why);
  }
  release_stream_error(err);
  fail_with("unavailable", said);
}

static const char ENDED[] = "the file ended early: a reader works only within the event that opened it";

typedef struct reader_raw {
  wasi_io_streams_own_input_stream_t stream;
  bool open;
} reader_raw;

static void end_read(wk_blobs_reader *reader) {
  reader_raw *raw = reader->raw_;
  if (!raw || !raw->open) return;
  wasi_io_streams_input_stream_drop_own(raw->stream);
  raw->open = false;
}

int wk_blobs_open_read(wk_bytes key, uint64_t start, uint64_t length, wk_blobs_reader *out) {
  memset(out, 0, sizeof *out);
  actor_string_t k = borrowed(key);
  actor_tuple2_u64_u64_t range = {start, length ? length : UINT64_MAX - start};
  wasmkeep_actor_blobs_option_tuple2_blob_info_own_input_stream_t found;
  wasmkeep_actor_blobs_blob_error_t err;
  /* The whole file is asked for without a range: one request less. */
  if (!wasmkeep_actor_blobs_open_read(&k, start || length ? &range : NULL, &found, &err)) {
    blobs_failed(&err);
    return -1;
  }
  if (!found.is_some) return 0;
  out->info = to_info(&found.val.f0);
  out->info.raw_ = copied(&found.val.f0, sizeof found.val.f0);
  out->left = out->info.size - start < range.f1 ? out->info.size - start : range.f1;
  reader_raw raw = {found.val.f1, true};
  out->raw_ = copied(&raw, sizeof raw);
  return 1;
}

int64_t wk_blobs_read(wk_blobs_reader *reader, void *buf, size_t max) {
  reader_raw *raw = reader->raw_;
  while (reader->left > 0 && max > 0) {
    if (!raw || !raw->open) {
      char said[sizeof error_message];
      snprintf(said, sizeof said, "unavailable: %s", ENDED);
      fail_with("unavailable", said);
      return -1;
    }
    uint64_t want = max < 65536 ? max : 65536;
    if (want > reader->left) want = reader->left;
    actor_list_u8_t part;
    wasi_io_streams_stream_error_t err;
    if (!wasi_io_streams_method_input_stream_blocking_read(wasi_io_streams_borrow_input_stream(raw->stream), want, &part,
                                                           &err)) {
      blob_stream_failed(&err, ENDED);
      end_read(reader);
      return -1;
    }
    size_t n = part.len;
    if (n) memcpy(buf, part.ptr, n);
    actor_list_u8_free(&part);
    reader->left -= n;
    if (reader->left == 0) end_read(reader);
    if (n) return (int64_t)n;
  }
  return 0;
}

void wk_blobs_reader_close(wk_blobs_reader *reader) {
  end_read(reader);
  free(reader->raw_);
  wk_blobs_info_free(&reader->info);
  memset(reader, 0, sizeof *reader);
}

/* A write that is over says why again: `kind` and `message`. */
typedef struct writer_raw {
  wasmkeep_actor_blobs_own_upload_t upload;
  wasi_io_streams_own_output_stream_t stream;
  bool open;
  const char *kind;
  char message[sizeof error_message];
} writer_raw;

bool wk_blobs_open_write(wk_bytes key, const wk_blobs_put_options *options, wk_blobs_writer *out) {
  memset(out, 0, sizeof *out);
  wasmkeep_actor_blobs_write_options_t how;
  if (!write_options(options, &how)) return false;
  actor_string_t k = borrowed(key);
  writer_raw *raw = calloc(1, sizeof *raw);
  if (!raw) abort();
  wasmkeep_actor_blobs_blob_error_t err;
  if (!wasmkeep_actor_blobs_open_write(&k, &how, &raw->upload, &err)) {
    blobs_failed(&err);
    free(raw);
    return false;
  }
  if (!wasmkeep_actor_blobs_method_upload_body(wasmkeep_actor_blobs_borrow_upload(raw->upload), &raw->stream, &err)) {
    blobs_failed(&err);
    wasmkeep_actor_blobs_upload_drop_own(raw->upload);
    free(raw);
    return false;
  }
  raw->open = true;
  raw->kind = "not-allowed";
  snprintf(raw->message, sizeof raw->message, "not-allowed: the upload is closed");
  out->raw_ = raw;
  return true;
}

/* The writer, when it takes more; else false with why not. */
static bool writing(wk_blobs_writer *writer) {
  writer_raw *raw = writer->raw_;
  if (raw && raw->open) return true;
  if (raw) fail_with(raw->kind, raw->message);
  else fail_with("not-allowed", "not-allowed: the upload is closed");
  return false;
}

static bool end_write(writer_raw *raw, wasmkeep_actor_blobs_blob_info_t *info) {
  raw->open = false;
  /* The stream is the upload's child: dropped first. */
  wasi_io_streams_output_stream_drop_own(raw->stream);
  wasmkeep_actor_blobs_blob_error_t err;
  if (wasmkeep_actor_blobs_static_upload_finish(raw->upload, info, &err)) return true;
  blobs_failed(&err);
  return false;
}

bool wk_blobs_write(wk_blobs_writer *writer, const void *part, size_t len) {
  if (!writing(writer)) return false;
  writer_raw *raw = writer->raw_;
  const uint8_t *p = part;
  while (len > 0) {
    wasi_io_streams_borrow_output_stream_t stream = wasi_io_streams_borrow_output_stream(raw->stream);
    wasi_io_streams_stream_error_t err;
    uint64_t room;
    bool ok = wasi_io_streams_method_output_stream_check_write(stream, &room, &err);
    if (ok && room == 0) {
      ok = wasi_io_streams_method_output_stream_blocking_flush(stream, &err);
    } else if (ok) {
      actor_list_u8_t now = {(uint8_t *)p, room < len ? (size_t)room : len};
      ok = wasi_io_streams_method_output_stream_write(stream, &now, &err);
      p += now.len;
      len -= now.len;
    }
    if (ok) continue;
    blob_stream_failed(&err, "the write is closed");
    /* The host keeps a failed write from becoming the file, and says why. */
    wasmkeep_actor_blobs_blob_info_t info;
    if (end_write(raw, &info)) wasmkeep_actor_blobs_blob_info_free(&info);
    raw->kind = error_kind;
    memcpy(raw->message, error_message, sizeof raw->message);
    return false;
  }
  return true;
}

bool wk_blobs_writer_finish(wk_blobs_writer *writer, wk_blobs_info *out) {
  if (out) memset(out, 0, sizeof *out);
  wasmkeep_actor_blobs_blob_info_t info;
  if (!writing(writer) || !end_write(writer->raw_, &info)) return false;
  written(&info, out);
  return true;
}

void wk_blobs_writer_abandon(wk_blobs_writer *writer) {
  writer_raw *raw = writer->raw_;
  if (raw && raw->open) {
    wasi_io_streams_output_stream_drop_own(raw->stream);
    wasmkeep_actor_blobs_upload_drop_own(raw->upload);
  }
  free(raw);
  writer->raw_ = NULL;
}

bool wk_blobs_delete(wk_bytes key) {
  actor_string_t k = borrowed(key);
  wasmkeep_actor_blobs_blob_error_t err;
  if (wasmkeep_actor_blobs_delete(&k, &err)) return true;
  blobs_failed(&err);
  return false;
}

/* A listing's memory: the host's, then the entries as this SDK gives them. */
typedef struct listing_raw {
  wasmkeep_actor_blobs_listing_t host;
  wk_blobs_info entries[];
} listing_raw;

bool wk_blobs_list(wk_bytes prefix, wk_bytes after, uint32_t limit, wk_blobs_listing *out) {
  memset(out, 0, sizeof *out);
  actor_string_t p = borrowed(prefix), a = borrowed(after);
  wasmkeep_actor_blobs_listing_t page;
  wasmkeep_actor_blobs_blob_error_t err;
  if (!wasmkeep_actor_blobs_list(&p, after.len > 0 ? &a : NULL, limit ? limit : 1000, &page, &err)) {
    blobs_failed(&err);
    return false;
  }
  listing_raw *raw = malloc(sizeof *raw + page.entries.len * sizeof *raw->entries);
  if (!raw) abort();
  raw->host = page;
  for (size_t i = 0; i < page.entries.len; i++) raw->entries[i] = to_info(&page.entries.ptr[i]);
  out->entries = raw->entries;
  out->count = page.entries.len;
  if (page.next.is_some) out->next = viewed(&page.next.val);
  out->raw_ = raw;
  return true;
}

void wk_blobs_listing_free(wk_blobs_listing *listing) {
  if (listing->raw_) {
    wasmkeep_actor_blobs_listing_free(&((listing_raw *)listing->raw_)->host);
    free(listing->raw_);
  }
  memset(listing, 0, sizeof *listing);
}

bool wk_blobs_list_all(wk_bytes prefix, uint32_t page_size, bool (*each)(const wk_blobs_info *info, void *context),
                       void *context) {
  wk_blobs_listing page;
  wk_bytes start = {"", 0};
  if (!wk_blobs_list(prefix, start, page_size, &page)) return false;
  for (;;) {
    for (size_t i = 0; i < page.count; i++) {
      if (!each(&page.entries[i], context)) {
        wk_blobs_listing_free(&page);
        return true;
      }
    }
    if (page.next.len == 0) {
      wk_blobs_listing_free(&page);
      return true;
    }
    wk_blobs_listing more;
    bool ok = wk_blobs_list(prefix, page.next, page_size, &more);
    wk_blobs_listing_free(&page);
    if (!ok) return false;
    page = more;
  }
}

/* A link's memory: the host's, then the headers as this SDK gives them. */
typedef struct link_raw {
  wasmkeep_actor_blobs_upload_link_t host;
  wk_blobs_link_header headers[];
} link_raw;

/* Takes the link's memory. */
static void to_link(const wasmkeep_actor_blobs_upload_link_t *host, wk_blobs_link *out) {
  link_raw *raw = malloc(sizeof *raw + host->headers.len * sizeof *raw->headers);
  if (!raw) abort();
  raw->host = *host;
  for (size_t i = 0; i < host->headers.len; i++) {
    raw->headers[i].name = viewed(&host->headers.ptr[i].f0);
    raw->headers[i].value = viewed(&host->headers.ptr[i].f1);
  }
  out->url = viewed(&host->url);
  out->method = viewed(&host->method);
  out->headers = raw->headers;
  out->header_count = host->headers.len;
  out->expires_at_ms = host->expires_at_ms;
  out->raw_ = raw;
}

void wk_blobs_link_free(wk_blobs_link *link) {
  if (link->raw_) {
    wasmkeep_actor_blobs_upload_link_free(&((link_raw *)link->raw_)->host);
    free(link->raw_);
  }
  memset(link, 0, sizeof *link);
}

bool wk_blobs_link_download(wk_bytes key, const wk_blobs_download_options *options, wk_blobs_link *out) {
  memset(out, 0, sizeof *out);
  wasmkeep_actor_blobs_download_options_t how = {0};
  how.disposition.tag = WASMKEEP_ACTOR_BLOBS_DISPOSITION_ATTACHMENT;
  if (options) {
    how.expires_in_secs.is_some = options->expires_in_secs > 0;
    how.expires_in_secs.val = options->expires_in_secs;
    if (options->show_inline) how.disposition.tag = WASMKEEP_ACTOR_BLOBS_DISPOSITION_INLINE;
    else how.disposition.val.attachment = optional_text(options->filename);
  }
  actor_string_t k = borrowed(key);
  wasmkeep_actor_blobs_upload_link_t link = {0};
  wasmkeep_actor_blobs_blob_error_t err;
  if (!wasmkeep_actor_blobs_link_download(&k, &how, &link.url, &err)) {
    blobs_failed(&err);
    return false;
  }
  actor_string_dup(&link.method, "GET");
  to_link(&link, out);
  return true;
}

bool wk_blobs_link_upload(wk_bytes key, uint64_t size, wk_bytes content_type, uint32_t expires_in_secs,
                          wk_blobs_link *out) {
  memset(out, 0, sizeof *out);
  actor_string_t k = borrowed(key);
  wasmkeep_actor_blobs_upload_options_t how = {size, borrowed(content_type), {expires_in_secs > 0, expires_in_secs}};
  wasmkeep_actor_blobs_upload_link_t link;
  wasmkeep_actor_blobs_blob_error_t err;
  if (!wasmkeep_actor_blobs_link_upload(&k, &how, &link, &err)) {
    blobs_failed(&err);
    return false;
  }
  to_link(&link, out);
  return true;
}

#ifndef WK_FRONT
/* -------------------------------------------------------------- alarms */

void wk_alarm_set(int64_t at_ms) { wasmkeep_actor_alarms_set_alarm(at_ms < 0 ? 0 : (uint64_t)at_ms); }

bool wk_alarm_get(int64_t *at_ms) {
  uint64_t at;
  if (!wasmkeep_actor_alarms_get_alarm(&at)) return false;
  if (at_ms) *at_ms = (int64_t)at;
  return true;
}

void wk_alarm_clear(void) { wasmkeep_actor_alarms_clear_alarm(); }

/* ---------------------------------------------------------- WebSockets */

static bool send_message(uint64_t conn, wasmkeep_actor_websockets_message_t *msg) {
  wasmkeep_actor_websockets_send_error_t err;
  if (wasmkeep_actor_websockets_send(conn, msg, &err)) return true;
  if (err.tag == WASMKEEP_ACTOR_WEBSOCKETS_SEND_ERROR_BACKPRESSURE)
    fail_with("backpressure", "websocket send: backpressure");
  else
    fail_with("unknown-connection", "websocket send: unknown-connection");
  return false;
}

bool wk_send_n(uint64_t conn, const char *text, size_t len) {
  wasmkeep_actor_websockets_message_t msg = {.tag = WASMKEEP_ACTOR_WEBSOCKETS_MESSAGE_TEXT};
  msg.val.text.ptr = (uint8_t *)text;
  msg.val.text.len = len;
  return send_message(conn, &msg);
}

bool wk_send(uint64_t conn, const char *text) { return wk_send_n(conn, text, strlen(text)); }

bool wk_send_binary(uint64_t conn, const void *data, size_t len) {
  wasmkeep_actor_websockets_message_t msg = {.tag = WASMKEEP_ACTOR_WEBSOCKETS_MESSAGE_BINARY};
  msg.val.binary.ptr = (uint8_t *)data;
  msg.val.binary.len = len;
  return send_message(conn, &msg);
}

void wk_broadcast_n(const char *text, size_t len) {
  actor_list_u64_t conns;
  wasmkeep_actor_websockets_connections(&conns);
  /* A slow reader drops this message; the others still get it. */
  for (size_t i = 0; i < conns.len; i++) wk_send_n(conns.ptr[i], text, len);
  actor_list_u64_free(&conns);
}

void wk_broadcast(const char *text) { wk_broadcast_n(text, strlen(text)); }

void wk_close(uint64_t conn, uint16_t code, const char *reason) {
  actor_string_t r = str(reason ? reason : "");
  wasmkeep_actor_websockets_close(conn, code, &r);
}

size_t wk_connections(uint64_t *out, size_t max) {
  actor_list_u64_t conns;
  wasmkeep_actor_websockets_connections(&conns);
  size_t n = conns.len;
  for (size_t i = 0; out && i < n && i < max; i++) out[i] = conns.ptr[i];
  actor_list_u64_free(&conns);
  return n;
}

#endif /* WK_FRONT */

/* --------------------------------------------------------- actor calls */

/* A failed call's kind, and the host's words for it (the kind without any). */
static actor_string_t call_error_text(const wasmkeep_actor_actors_call_error_t *err, const char **kind) {
  static const char *const kinds[] = {"invalid-address", "reentrant", "too-large", "timeout", "failed"};
  *kind = err->tag < sizeof kinds / sizeof *kinds ? kinds[err->tag] : "failed";
  if (err->tag == WASMKEEP_ACTOR_ACTORS_CALL_ERROR_INVALID_ADDRESS) return err->val.invalid_address;
  if (err->tag == WASMKEEP_ACTOR_ACTORS_CALL_ERROR_FAILED) return err->val.failed;
  return str(*kind);
}

/* `headers` as the host takes them, its strings borrowed; free the list. */
static actor_tuple2_string_string_t *header_pairs(const wk_header *headers, size_t count) {
  if (!headers || !count) return NULL;
  actor_tuple2_string_string_t *pairs = calloc(count, sizeof *pairs);
  if (!pairs) abort();
  for (size_t i = 0; i < count; i++) {
    pairs[i].f0 = str(headers[i].name);
    pairs[i].f1 = str(headers[i].value ? headers[i].value : "");
  }
  return pairs;
}

/* An answer of the host's as the caller gets it: raw is the response's. */
static void call_answered(wk_call_response *out, wasmkeep_actor_actors_response_t *raw) {
  out->status = raw->status;
  out->body.ptr = (const char *)raw->body.ptr;
  out->body.len = raw->body.len;
  out->raw_ = raw;
}

bool wk_call(const char *address, const char *method, const char *path,
             const void *body, size_t body_len, wk_call_response *out) {
  return wk_call_with_headers(address, method, path, NULL, 0, body, body_len, out);
}

bool wk_call_with_headers(const char *address, const char *method, const char *path,
                          const wk_header *headers, size_t count,
                          const void *body, size_t body_len, wk_call_response *out) {
  memset(out, 0, sizeof *out);
  actor_string_t a = str(address);
  wasmkeep_actor_actors_request_t req = {0};
  req.method = str(method ? method : "GET");
  req.path = str(path ? path : "/");
  req.body.ptr = (uint8_t *)body;
  req.body.len = body ? body_len : 0;
  /* The request is borrowed by the call: the strings stay the caller's. */
  actor_tuple2_string_string_t *pairs = header_pairs(headers, count);
  req.headers.ptr = pairs;
  req.headers.len = pairs ? count : 0;
  wasmkeep_actor_actors_response_t *raw = calloc(1, sizeof *raw);
  if (!raw) abort();
  wasmkeep_actor_actors_call_error_t err;
  bool ok = wasmkeep_actor_actors_call(&a, &req, raw, &err);
  free(pairs);
  if (!ok) {
    free(raw);
    const char *kind;
    actor_string_t said = call_error_text(&err, &kind);
    set_error(kind, said.ptr, said.len);
    wasmkeep_actor_actors_call_error_free(&err);
    return false;
  }
  call_answered(out, raw);
  return true;
}

void wk_call_many(const wk_call_entry *calls, size_t count, wk_call_result *out) {
  if (count == 0) return;
  memset(out, 0, count * sizeof *out);
  wasmkeep_actor_calls_tuple2_string_request_t *entries = calloc(count, sizeof *entries);
  if (!entries) abort();
  for (size_t i = 0; i < count; i++) {
    const wk_call_entry *c = &calls[i];
    entries[i].f0 = str(c->address);
    entries[i].f1.method = str(c->method ? c->method : "GET");
    entries[i].f1.path = str(c->path ? c->path : "/");
    entries[i].f1.headers.ptr = header_pairs(c->headers, c->header_count);
    entries[i].f1.headers.len = entries[i].f1.headers.ptr ? c->header_count : 0;
    entries[i].f1.body.ptr = (uint8_t *)c->body;
    entries[i].f1.body.len = c->body ? c->body_len : 0;
  }
  wasmkeep_actor_calls_list_tuple2_string_request_t list = {entries, count};
  wasmkeep_actor_calls_list_result_response_call_error_t got;
  wasmkeep_actor_calls_call_many(&list, &got);
  /* The strings stay the caller's. */
  for (size_t i = 0; i < count; i++) free(entries[i].f1.headers.ptr);
  free(entries);
  /* One result for each entry, in order: each takes what it holds. */
  for (size_t i = 0; i < count && i < got.len; i++) {
    if (got.ptr[i].is_err) {
      actor_string_t said = call_error_text(&got.ptr[i].val.err, &out[i].error_kind);
      out[i].error = dup_str(&said);
      wasmkeep_actor_calls_call_error_free(&got.ptr[i].val.err);
      continue;
    }
    wasmkeep_actor_actors_response_t *raw = malloc(sizeof *raw);
    if (!raw) abort();
    *raw = got.ptr[i].val.ok;
    call_answered(&out[i].response, raw);
    out[i].ok = true;
  }
  if (got.len) free(got.ptr);
}

void wk_call_result_free(wk_call_result *result) {
  wk_call_response_free(&result->response);
  free((char *)result->error);
  memset(result, 0, sizeof *result);
}

void wk_call_response_free(wk_call_response *response) {
  if (response->raw_) {
    wasmkeep_actor_actors_response_free(response->raw_);
    free(response->raw_);
  }
  memset(response, 0, sizeof *response);
}

size_t wk_call_response_header_count(const wk_call_response *response) {
  const wasmkeep_actor_actors_response_t *raw = response->raw_;
  return raw ? raw->headers.len : 0;
}

bool wk_call_response_header(const wk_call_response *response, size_t i, wk_bytes *name, wk_bytes *value) {
  const wasmkeep_actor_actors_response_t *raw = response->raw_;
  if (!raw || i >= raw->headers.len) return false;
  name->ptr = (const char *)raw->headers.ptr[i].f0.ptr;
  name->len = raw->headers.ptr[i].f0.len;
  value->ptr = (const char *)raw->headers.ptr[i].f1.ptr;
  value->len = raw->headers.ptr[i].f1.len;
  return true;
}

/* ---------------------------------------------------------------- HTTP */

typedef struct request_state {
  wasi_http_types_own_response_outparam_t out;
  wasi_http_types_own_incoming_request_t handle;
  bool body_read;
  const char *body_error;
  char *body;
  size_t body_len;
  wasi_http_types_list_tuple2_field_name_field_value_t headers;
  char **values; /* what wk_request_header gave, by the index in headers */
  char *caller;       /* what wk_get_caller's address points to */
  char *host;
} request_state;

/* Whether a request body whose stream ended is complete: its trailers came
 * with no error. The trailers received, then the future, are released. */
static bool body_completed(wasi_http_types_own_future_trailers_t trailers) {
  wasi_http_types_borrow_future_trailers_t borrowed = wasi_http_types_borrow_future_trailers(trailers);
  wasi_http_types_result_result_option_own_trailers_error_code_void_t got;
  bool ready = wasi_http_types_method_future_trailers_get(borrowed, &got);
  if (!ready) {
    wasi_http_types_own_pollable_t pollable = wasi_http_types_method_future_trailers_subscribe(borrowed);
    wasi_io_poll_method_pollable_block(wasi_io_poll_borrow_pollable(pollable));
    wasi_io_poll_pollable_drop_own(pollable);
    ready = wasi_http_types_method_future_trailers_get(borrowed, &got);
  }
  bool ok = false;
  if (ready && !got.is_err) {
    if (got.val.ok.is_err) {
      wasi_http_types_error_code_free(&got.val.ok.val.err);
    } else {
      ok = true;
      if (got.val.ok.val.ok.is_some) wasi_http_types_fields_drop_own(got.val.ok.val.ok.val);
    }
  }
  wasi_http_types_future_trailers_drop_own(trailers);
  return ok;
}

/* The kind of a body that is longer than it may be. */
static const char TOO_LARGE[] = "request body too large";

bool wk_request_body_read(wk_request *req, wk_bytes *out) { return wk_request_body_read_up_to(req, SIZE_MAX - 1, out); }

bool wk_request_body_read_up_to(wk_request *req, size_t limit, wk_bytes *out) {
  request_state *st = req->raw_;
  *out = (wk_bytes){0};
  if (!st->body_read) {
    st->body_read = true;
    wasi_http_types_own_incoming_body_t body;
    bool finished = false;
    if (wasi_http_types_method_incoming_request_consume(wasi_http_types_borrow_incoming_request(st->handle), &body)) {
      wasi_http_types_own_input_stream_t stream;
      if (wasi_http_types_method_incoming_body_stream(wasi_http_types_borrow_incoming_body(body), &stream)) {
        for (;;) {
          if (st->body_len > limit) {
            st->body_error = TOO_LARGE;
            break;
          }
          /* One byte past the limit says that it is longer. */
          size_t left = limit - st->body_len, most = left < 65536 ? left + 1 : 65536;
          actor_list_u8_t chunk;
          wasi_io_streams_stream_error_t err;
          if (!wasi_io_streams_method_input_stream_blocking_read(wasi_io_streams_borrow_input_stream(stream), most,
                                                                 &chunk, &err)) {
            if (err.tag != WASI_IO_STREAMS_STREAM_ERROR_CLOSED)
              st->body_error = "request body read failed";
            release_stream_error(&err);
            break;
          }
          if (chunk.len > SIZE_MAX - st->body_len - 1) {
            st->body_error = TOO_LARGE;
            actor_list_u8_free(&chunk);
            break;
          }
          char *grown = realloc(st->body, st->body_len + chunk.len + 1);
          if (!grown) {
            st->body_error = "request body allocation failed";
            actor_list_u8_free(&chunk);
            break;
          }
          st->body = grown;
          if (chunk.len) memcpy(st->body + st->body_len, chunk.ptr, chunk.len);
          st->body_len += chunk.len;
          actor_list_u8_free(&chunk);
        }
        wasi_io_streams_input_stream_drop_own(stream);
        if (!st->body_error) {
          /* The stream ended: the body is complete only if its trailers say so. */
          finished = true; /* finish takes the body */
          if (!body_completed(wasi_http_types_static_incoming_body_finish(body)))
            st->body_error = "request body read failed";
        }
      } else {
        st->body_error = "request body stream unavailable";
      }
      if (!finished) wasi_http_types_incoming_body_drop_own(body);
    } else {
      st->body_error = "request body unavailable";
    }
    if (st->body) st->body[st->body_len] = 0;
  }
  if (st->body_error) {
    free(st->body);
    st->body = NULL;
    st->body_len = 0;
    fail_with(st->body_error == TOO_LARGE ? "too-large" : "body", st->body_error);
    return false;
  }
  if (st->body_len > limit) {
    fail_with("too-large", TOO_LARGE);
    return false;
  }
  *out = (wk_bytes){st->body ? st->body : "", st->body_len};
  return true;
}

wk_bytes wk_request_body(wk_request *req) {
  wk_bytes out;
  if (!wk_request_body_read(req, &out)) abort();
  return out;
}

const char *wk_request_header(wk_request *req, const char *name) {
  request_state *st = req->raw_;
  size_t len = strlen(name);
  for (size_t i = 0; i < st->headers.len; i++) {
    wasi_http_types_tuple2_field_name_field_value_t *h = &st->headers.ptr[i];
    if (h->f0.len == len && memcmp(h->f0.ptr, name, len) == 0) {
      /* Kept until the request ends, so that one value stays while others are read. */
      if (!st->values && !(st->values = calloc(st->headers.len, sizeof *st->values))) abort();
      if (!st->values[i]) {
        char *value = malloc(h->f1.len + 1);
        if (!value) abort();
        if (h->f1.len) memcpy(value, h->f1.ptr, h->f1.len);
        value[h->f1.len] = 0;
        st->values[i] = value;
      }
      return st->values[i];
    }
  }
  return NULL;
}

static bool webhook_failed(const char *kind) {
  fail_with(kind, kind);
  return false;
}

bool wk_webhook_verify(const wk_request *req, wk_bytes body, const wk_bytes *secrets, size_t count,
                       wk_webhook_format format, const char *header, const uint32_t *tolerance,
                       wk_webhook_verified *out) {
  *out = (wk_webhook_verified){0};
  actor_string_t keys[8];
  if (!secrets || !count || count > 8) return webhook_failed("bad-secret");
  for (size_t i = 0; i < count; i++) {
    if (!secrets[i].ptr) return webhook_failed("bad-secret");
    keys[i] = borrowed(secrets[i]);
  }
  actor_list_string_t list = {keys, count};
  wasmkeep_actor_webhook_format_t scheme = {0};
  switch (format) {
    case WK_WEBHOOK_HEX:
      scheme.tag = WASMKEEP_ACTOR_WEBHOOK_FORMAT_HEX;
      scheme.val.hex = str(header ? header : "");
      break;
    case WK_WEBHOOK_TIMESTAMPED:
      scheme.tag = WASMKEEP_ACTOR_WEBHOOK_FORMAT_TIMESTAMPED;
      scheme.val.timestamped = str(header ? header : "");
      break;
    case WK_WEBHOOK_STANDARD:
      scheme.tag = WASMKEEP_ACTOR_WEBHOOK_FORMAT_STANDARD;
      break;
    default: return webhook_failed("malformed");
  }

  const request_state *st = req->raw_;
  actor_list_tuple2_string_list_u8_t fields = {NULL, st->headers.len};
  if (fields.len && !(fields.ptr = calloc(fields.len, sizeof *fields.ptr))) abort();
  for (size_t i = 0; i < fields.len; i++) {
    const wasi_http_types_tuple2_field_name_field_value_t *h = &st->headers.ptr[i];
    fields.ptr[i].f0 = h->f0;
    fields.ptr[i].f1.ptr = h->f1.ptr;
    fields.ptr[i].f1.len = h->f1.len;
  }
  actor_list_u8_t bytes = {(uint8_t *)body.ptr, body.len};
  uint32_t seconds = tolerance ? *tolerance : 0;
  wasmkeep_actor_webhook_verified_t result;
  wasmkeep_actor_webhook_reason_t reason;
  bool ok = wasmkeep_actor_webhook_verify(&bytes, &fields, &list, &scheme, tolerance ? &seconds : NULL,
                                         &result, &reason);
  free(fields.ptr);
  if (!ok) {
    switch (reason) {
      case WASMKEEP_ACTOR_WEBHOOK_REASON_NO_SIGNATURE: return webhook_failed("no-signature");
      case WASMKEEP_ACTOR_WEBHOOK_REASON_NO_MATCH: return webhook_failed("no-match");
      case WASMKEEP_ACTOR_WEBHOOK_REASON_TOO_OLD: return webhook_failed("too-old");
      case WASMKEEP_ACTOR_WEBHOOK_REASON_TOO_FAR_IN_THE_FUTURE: return webhook_failed("too-far-in-the-future");
      case WASMKEEP_ACTOR_WEBHOOK_REASON_BAD_SECRET: return webhook_failed("bad-secret");
      default: return webhook_failed("malformed");
    }
  }
  if (result.id.is_some) out->id = viewed(&result.id.val);
  if (result.timestamp.is_some) {
    out->has_timestamp = true;
    out->timestamp = result.timestamp.val;
  }
  return true;
}

void wk_webhook_free(wk_webhook_verified *verified) {
  if (verified->id.ptr) {
    actor_string_t id = borrowed(verified->id);
    actor_string_free(&id);
  }
  *verified = (wk_webhook_verified){0};
}

/* What the request gave out ends with it. */
static void free_request(request_state *st) {
  if (st->values)
    for (size_t i = 0; i < st->headers.len; i++) free(st->values[i]);
  free(st->values);
  free(st->caller);
  free(st->host);
  free(st->body);
}

wk_caller wk_get_caller(wk_request *req) {
  request_state *st = req->raw_;
  char *mem;
  wk_caller caller = wk_caller_parse(wk_request_header(req, "x-wasmkeep-caller"), &mem);
  /* An address given before is the same one, and stays. */
  if (st->caller && mem) {
    ptrdiff_t name = caller.address.name - mem, class_name = caller.address.class_name - mem;
    free(mem);
    caller.address.tenant = st->caller;
    caller.address.class_name = st->caller + class_name;
    caller.address.name = st->caller + name;
  } else if (mem) {
    st->caller = mem;
  }
  return caller;
}

const char *wk_host(wk_request *req) {
  request_state *st = req->raw_;
  actor_string_t raw;
  if (!st->host &&
      wasi_http_types_method_incoming_request_authority(wasi_http_types_borrow_incoming_request(st->handle), &raw)) {
    st->host = malloc(raw.len + 1);
    if (!st->host) abort();
    memcpy(st->host, raw.ptr, raw.len);
    st->host[raw.len] = 0;
    actor_string_free(&raw);
  }
  return st->host;
}

const char *wk_scheme(wk_request *req) { return wk_scheme_parse(wk_request_header(req, "x-forwarded-proto")); }

wk_response wk_unavailable(void) {
  if (!wk_call_may_work_again(wk_error_kind())) return wk_reply(500, "internal error\n");
  wk_response r = wk_reply(503, "unavailable, retry\n");
  wk_response_header(&r, "retry-after", "1");
  return r;
}

/* wk_response_header's list, owned by the response. */
typedef struct response_header {
  struct response_header *next;
  char *name;
  char *value;
  size_t value_len;
} response_header;

void wk_response_header_n(wk_response *r, const char *name, const char *value, size_t value_len) {
  response_header *h = malloc(sizeof *h);
  if (!h) abort();
  h->name = dup_str(&(actor_string_t){(uint8_t *)name, strlen(name)});
  h->value = dup_str(&(actor_string_t){(uint8_t *)value, value_len});
  h->value_len = value_len;
  h->next = NULL;
  /* Appended, so headers go out in the order they were added. */
  response_header **at = (response_header **)&r->headers_;
  while (*at) at = &(*at)->next;
  *at = h;
}

static void free_headers(wk_response *r) {
  for (response_header *h = r->headers_, *next; h; h = next) {
    next = h->next;
    free(h->name);
    free(h->value);
    free(h);
  }
  r->headers_ = NULL;
}

wk_response wk_vreply(uint16_t status, const char *fmt, va_list args) {
  wk_response r = {status, NULL, {"", 0}, false, NULL};
  va_list copy;
  va_copy(copy, args);
  int n = vsnprintf(NULL, 0, fmt, copy);
  va_end(copy);
  if (n < 0) return r;
  char *buf = malloc((size_t)n + 1);
  if (!buf) return r;
  vsnprintf(buf, (size_t)n + 1, fmt, args);
  r.body.ptr = buf;
  r.body.len = (size_t)n;
  r.owned_ = true;
  return r;
}

wk_response wk_reply(uint16_t status, const char *fmt, ...) {
  va_list args;
  va_start(args, fmt);
  wk_response r = wk_vreply(status, fmt, args);
  va_end(args);
  return r;
}

wk_response wk_reply_static(uint16_t status, const char *content_type, const void *body, size_t len) {
  wk_response r = {status, content_type, {(const char *)body, len}, false, NULL};
  return r;
}

wk_response wk_reply_copy(uint16_t status, const char *content_type, const void *body, size_t len) {
  wk_response r = {status, content_type, {"", 0}, false, NULL};
  char *buf = malloc(len ? len : 1);
  if (!buf) return r;
  memcpy(buf, body, len);
  r.body.ptr = buf;
  r.body.len = len;
  r.owned_ = true;
  return r;
}

/* Adds a header to a response's; one the host refuses (its name or its value
 * is not a header's) is left out, and logged without its value. */
static void append_header(wasi_http_types_own_fields_t fields, const char *name, const char *value, size_t len) {
  actor_string_t n = str(name);
  wasi_http_types_field_value_t v = {(uint8_t *)value, len};
  wasi_http_types_header_error_t err;
  if (!wasi_http_types_method_fields_append(wasi_http_types_borrow_fields(fields), &n, &v, &err))
    fprintf(stderr, "response header \"%s\" left out: not a header's name or value\n", name);
}

static void send_response(wasi_http_types_own_response_outparam_t out, wk_response *r) {
  const char *type = r->content_type ? r->content_type : "text/plain; charset=utf-8";
  wasi_http_types_own_fields_t fields = wasi_http_types_constructor_fields();
  bool typed = false;
  for (response_header *h = r->headers_; h; h = h->next) typed = typed || strcasecmp(h->name, "content-type") == 0;
  /* A content type added as a header takes the place of the response's. */
  if (!typed) append_header(fields, "content-type", type, strlen(type));
  for (response_header *h = r->headers_; h; h = h->next) append_header(fields, h->name, h->value, h->value_len);

  wasi_http_types_own_outgoing_response_t resp = wasi_http_types_constructor_outgoing_response(fields);
  wasi_http_types_method_outgoing_response_set_status_code(wasi_http_types_borrow_outgoing_response(resp), r->status);
  wasi_http_types_own_outgoing_body_t body;
  wasi_http_types_method_outgoing_response_body(wasi_http_types_borrow_outgoing_response(resp), &body);
  wasi_http_types_result_own_outgoing_response_error_code_t result = {.is_err = false, .val = {.ok = resp}};
  wasi_http_types_static_response_outparam_set(out, &result);

  wasi_http_types_own_output_stream_t stream;
  if (wasi_http_types_method_outgoing_body_write(wasi_http_types_borrow_outgoing_body(body), &stream)) {
    for (size_t at = 0; at < r->body.len; at += 4096) {
      size_t n = r->body.len - at < 4096 ? r->body.len - at : 4096;
      actor_list_u8_t bytes = {(uint8_t *)r->body.ptr + at, n};
      wasi_io_streams_stream_error_t serr;
      if (!wasi_io_streams_method_output_stream_blocking_write_and_flush(
              wasi_io_streams_borrow_output_stream(stream), &bytes, &serr)) {
        release_stream_error(&serr);
        break;
      }
    }
    wasi_io_streams_output_stream_drop_own(stream);
  }
  wasi_http_types_error_code_t ferr;
  wasi_http_types_static_outgoing_body_finish(body, NULL, &ferr);
}

/* A panic hook can send its retry before the instance traps. */
void wk_step_abort_response(wk_request *req, wk_response response) {
  const request_state *st = req->raw_;
  send_response(st->out, &response);
}

static const char *const method_names[] = {"GET", "HEAD", "POST", "PUT", "DELETE",
                                           "CONNECT", "OPTIONS", "TRACE", "PATCH"};

static char *dup_n(const uint8_t *p, size_t n) {
  char *s = malloc(n + 1);
  if (!s) return NULL;
  memcpy(s, p, n);
  s[n] = 0;
  return s;
}

void exports_wasi_http_incoming_handler_handle(exports_wasi_http_incoming_handler_own_incoming_request_t request,
                                               exports_wasi_http_incoming_handler_own_response_outparam_t out) {
  wasi_http_types_borrow_incoming_request_t borrowed = wasi_http_types_borrow_incoming_request(request);
  request_state st = {.handle = request, .out = out};

  wasi_http_types_method_t method;
  wasi_http_types_method_incoming_request_method(borrowed, &method);
  char *method_name = method.tag == WASI_HTTP_TYPES_METHOD_OTHER
                          ? dup_n(method.val.other.ptr, method.val.other.len)
                          : dup_n((const uint8_t *)method_names[method.tag], strlen(method_names[method.tag]));
  wasi_http_types_method_free(&method);

  actor_string_t path_raw;
  char *path = wasi_http_types_method_incoming_request_path_with_query(borrowed, &path_raw)
                   ? dup_n(path_raw.ptr, path_raw.len)
                   : dup_n((const uint8_t *)"/", 1);
  if (path_raw.ptr && path) actor_string_free(&path_raw);

  wasi_http_types_own_headers_t headers = wasi_http_types_method_incoming_request_headers(borrowed);
  wasi_http_types_method_fields_entries(wasi_http_types_borrow_fields(headers), &st.headers);
  wasi_http_types_fields_drop_own(headers);

  wk_request req = {method_name ? method_name : "GET", path ? path : "/", &st};
  wk_response r = wk_fetch(&req);
  send_response(out, &r);

  if (r.owned_) free((void *)r.body.ptr);
  free_headers(&r);
  free_request(&st);
  wasi_http_types_list_tuple2_field_name_field_value_free(&st.headers);
  free(method_name);
  free(path);
  wasi_http_types_incoming_request_drop_own(request);
}

/* --------------------------------------------------------------- hooks */

#ifndef WK_FRONT
static const char *failure;

void wk_fail(const char *message) { failure = message ? message : "failed"; }

static bool finish(actor_string_t *err) {
  if (!failure) return true;
  actor_string_dup(err, failure);
  failure = NULL;
  return false;
}

WK_WEAK void wk_init(void) {}
WK_WEAK void wk_alarm(void) {}
#endif /* WK_FRONT */
WK_WEAK wk_response wk_fetch(wk_request *req) {
  (void)req;
  return wk_reply_static(404, NULL, "no fetch handler\n", strlen("no fetch handler\n"));
}
#ifndef WK_FRONT
/* NULL when the actor does not define them. */
WK_WEAK bool wk_ws_open(uint64_t conn, const char *path);
WK_WEAK void wk_ws_message(uint64_t conn, wk_bytes data, bool binary);
WK_WEAK void wk_ws_close(uint64_t conn, uint16_t code, const char *reason) {
  (void)conn;
  (void)code;
  (void)reason;
}

bool exports_actor_on_init(actor_string_t *err) {
  failure = NULL;
  wk_init();
  return finish(err);
}

bool exports_actor_on_alarm(actor_string_t *err) {
  failure = NULL;
  wk_alarm();
  return finish(err);
}

bool exports_actor_on_websocket_open(uint64_t conn, actor_string_t *path, actor_string_t *err) {
  char *p = dup_n(path->ptr, path->len);
  bool accepted = wk_ws_open ? wk_ws_open(conn, p ? p : "") : wk_ws_message != NULL;
  free(p);
  actor_string_free(path);
  if (!accepted) actor_string_dup(err, wk_ws_open ? "refused" : "this actor takes no WebSockets");
  return accepted;
}

void exports_actor_on_websocket_message(uint64_t conn, actor_message_t *msg) {
  bool binary = msg->tag == WASMKEEP_ACTOR_WEBSOCKETS_MESSAGE_BINARY;
  wk_bytes data = binary ? (wk_bytes){(const char *)msg->val.binary.ptr, msg->val.binary.len}
                         : (wk_bytes){(const char *)msg->val.text.ptr, msg->val.text.len};
  if (wk_ws_message) wk_ws_message(conn, data, binary);
  actor_message_free(msg);
}

void exports_actor_on_websocket_close(uint64_t conn, uint16_t code, actor_string_t *reason) {
  char *r = dup_n(reason->ptr, reason->len);
  wk_ws_close(conn, code, r ? r : "");
  free(r);
  actor_string_free(reason);
}

#endif /* WK_FRONT */

/* ------------------------------------------------------ outbound HTTP */

/* The batch driver of the Rust, TypeScript, Go and Python SDKs: each
 * request of a batch is a state machine moved on as far as it goes without
 * waiting, and the batch waits on all their pollables at once. */

/* Requests a batch keeps open at once: the host's limit per actor
 * (PER_ACTOR_REQUESTS in the server's egress rules). */
#define FETCH_MAX_OPEN 16
/* Times a request the host refused for having too many open is tried
 * again, FETCH_RETRY_WAIT_NS apart: the host frees a finished request's
 * place a moment after its body ends. */
#define FETCH_RETRIES 100
#define FETCH_RETRY_WAIT_NS 1000000ull
#define FETCH_DEFAULT_TIMEOUT_MS 10000u
#define FETCH_DEFAULT_LIMIT ((size_t)16 << 20)

enum fetch_phase { PHASE_QUEUED, PHASE_HEAD, PHASE_BODY, PHASE_TRAILERS, PHASE_DONE };

typedef struct fetch_item {
  const wk_http_request *request;
  wk_http_response *out;
  enum fetch_phase phase;
  int tries;     /* refusals for having too many open */
  char *sending; /* why writing the request body failed, if it did */
  bool has_outgoing, has_future, has_response, has_body, has_stream, has_trailers;
  wasi_http_types_own_outgoing_body_t outgoing;
  wasi_http_types_own_future_incoming_response_t future;
  wasi_http_types_own_incoming_response_t response;
  wasi_http_types_own_incoming_body_t body;
  wasi_http_types_own_input_stream_t stream;
  wasi_http_types_own_future_trailers_t trailers;
  wk_header *headers;
  size_t header_count;
  uint16_t status;
  char *data; /* the body read so far */
  size_t len, cap, limit;
} fetch_item;

/* wasi:http in WIT order. Only the response future uses the sent column. */
typedef struct {
  const char *name, *kind, *sent;
} fetch_code;

static const fetch_code fetch_codes[] = {
    {"DNS-timeout", "timeout", "no"},
    {"DNS-error", "unavailable", "no"},
    {"destination-not-found", "unavailable", "no"},
    {"destination-unavailable", "unavailable", "no"},
    {"destination-IP-prohibited", "not-allowed", "no"},
    {"destination-IP-unroutable", "unavailable", "no"},
    {"connection-refused", "unavailable", "no"},
    {"connection-terminated", "unavailable", "no"},
    {"connection-timeout", "timeout", "no"},
    {"connection-read-timeout", "timeout", "maybe"},
    {"connection-write-timeout", "timeout", "maybe"},
    {"connection-limit-reached", "unavailable", "no"},
    {"TLS-protocol-error", "unavailable", "no"},
    {"TLS-certificate-error", "unavailable", "no"},
    {"TLS-alert-received", "unavailable", "no"},
    {"HTTP-request-denied", "not-allowed", "no"},
    {"HTTP-request-length-required", "invalid-request", "no"},
    {"HTTP-request-body-size", "too-large", "maybe"},
    {"HTTP-request-method-invalid", "invalid-request", "no"},
    {"HTTP-request-URI-invalid", "invalid-request", "no"},
    {"HTTP-request-URI-too-long", "invalid-request", "no"},
    {"HTTP-request-header-section-size", "too-large", "maybe"},
    {"HTTP-request-header-size", "too-large", "maybe"},
    {"HTTP-request-trailer-section-size", "too-large", "maybe"},
    {"HTTP-request-trailer-size", "too-large", "maybe"},
    {"HTTP-response-incomplete", "unknown-outcome", "maybe"},
    {"HTTP-response-header-section-size", "too-large", "maybe"},
    {"HTTP-response-header-size", "too-large", "maybe"},
    {"HTTP-response-body-size", "too-large", "maybe"},
    {"HTTP-response-trailer-section-size", "too-large", "maybe"},
    {"HTTP-response-trailer-size", "too-large", "maybe"},
    {"HTTP-response-transfer-coding", "unknown-outcome", "maybe"},
    {"HTTP-response-content-coding", "unknown-outcome", "maybe"},
    {"HTTP-response-timeout", "timeout", "maybe"},
    {"HTTP-upgrade-failed", "unknown-outcome", "maybe"},
    {"HTTP-protocol-error", "unknown-outcome", "maybe"},
    {"loop-detected", "unknown-outcome", "maybe"},
    {"configuration-error", "unknown-outcome", "maybe"},
    {"internal-error", "unknown-outcome", "maybe"},
};

static fetch_code take_code(wasi_http_types_error_code_t *code) {
  fetch_code result = code->tag < sizeof fetch_codes / sizeof *fetch_codes
                          ? fetch_codes[code->tag]
                          : (fetch_code){"internal-error", "unknown-outcome", "maybe"};
  wasi_http_types_error_code_free(code);
  return result;
}

static char *xstrdup(const char *s) {
  char *out = dup_n((const uint8_t *)s, strlen(s));
  if (!out) abort();
  return out;
}

/* A broken stream's cause, as a heap string: its HTTP error code when the
 * host gives one, else its debug text. Releases the error. */
static char *stream_error_text(wasi_io_streams_stream_error_t *err) {
  char *why;
  if (err->tag == WASI_IO_STREAMS_STREAM_ERROR_LAST_OPERATION_FAILED) {
    wasi_io_error_borrow_error_t borrowed = wasi_io_error_borrow_error(err->val.last_operation_failed);
    wasi_http_types_error_code_t code;
    if (wasi_http_types_http_error_code(borrowed, &code)) {
      why = xstrdup(take_code(&code).name);
    } else {
      actor_string_t text;
      wasi_io_error_method_error_to_debug_string(borrowed, &text);
      why = dup_n(text.ptr, text.len);
      if (!why) abort();
      actor_string_free(&text);
    }
  } else {
    why = xstrdup("closed");
  }
  release_stream_error(err);
  return why;
}

static bool fetch_open(const fetch_item *it) {
  return it->phase == PHASE_HEAD || it->phase == PHASE_BODY || it->phase == PHASE_TRAILERS;
}

/* Ends the request: drops what it still holds, each resource before the
 * one it came from, and fills its response, or its error (`<url>: a b`). */
static void fetch_end(fetch_item *it, const char *a, const char *b) {
  if (it->has_stream) wasi_io_streams_input_stream_drop_own(it->stream);
  if (it->has_body) wasi_http_types_incoming_body_drop_own(it->body);
  if (it->has_trailers) wasi_http_types_future_trailers_drop_own(it->trailers);
  if (it->has_response) wasi_http_types_incoming_response_drop_own(it->response);
  if (it->has_future) wasi_http_types_future_incoming_response_drop_own(it->future);
  if (it->has_outgoing) wasi_http_types_outgoing_body_drop_own(it->outgoing);
  it->has_stream = it->has_body = it->has_trailers = it->has_response = it->has_future = it->has_outgoing = false;
  free(it->sending);
  it->sending = NULL;
  bool local = it->phase == PHASE_QUEUED;
  it->phase = PHASE_DONE;
  wk_http_response *out = it->out;
  if (a == NULL) {
    /* The body is always the response's own allocation, even empty. */
    if (!it->data) {
      it->data = malloc(1);
      if (!it->data) abort();
      it->data[0] = 0;
    }
    out->ok = true;
    out->status = it->status;
    out->body = (wk_bytes){it->data ? it->data : "", it->len};
    out->headers = it->headers;
    out->header_count = it->header_count;
    out->error = NULL;
  } else {
    for (size_t i = 0; i < it->header_count; i++) {
      free((char *)it->headers[i].name);
      free((char *)it->headers[i].value);
    }
    free(it->headers);
    free(it->data);
    const char *url = it->request->url ? it->request->url : "";
    size_t n = strlen(url) + strlen(a) + strlen(b) + 3;
    char *m = malloc(n);
    if (!m) abort();
    snprintf(m, n, "%s: %s%s", url, a, b);
    *out = (wk_http_response){0};
    out->body = (wk_bytes){"", 0};
    out->error = m;
    out->kind = local ? "invalid-request" : "unknown-outcome";
    out->sent = local ? "no" : "maybe";
    if (!local && *b) {
      /* A stream may give just Wasmtime's debug text. It never proves no send. */
      if (!strcmp(b, "connection read timeout") || !strcmp(b, "HTTP response timeout"))
        out->kind = "timeout";
      for (size_t i = 0; i < sizeof fetch_codes / sizeof *fetch_codes; i++) {
        const fetch_code *code = &fetch_codes[i];
        if (!strcmp(b, code->name) && (!strcmp(code->kind, "timeout") || !strcmp(code->kind, "too-large")))
          out->kind = code->kind;
      }
    }
  }
  it->headers = NULL;
  it->header_count = 0;
  it->data = NULL;
}

/* `url` split into scheme, authority and path with query (pointers into
 * scratch, which it fills); the error, or NULL. */
static const char *split_url(const char *url, char *scratch, bool *https, char **authority, char **path) {
  const char *sep = strstr(url, "://");
  if (!sep || sep == url) return "not an absolute URL";
  size_t scheme_len = (size_t)(sep - url);
  if (scheme_len == 4 && strncasecmp(url, "http", 4) == 0) {
    *https = false;
  } else if (scheme_len == 5 && strncasecmp(url, "https", 5) == 0) {
    *https = true;
  } else {
    return "unsupported scheme";
  }
  const char *rest = sep + 3;
  size_t end = strcspn(rest, "#");
  size_t cut = strcspn(rest, "/?#");
  if (cut > end) cut = end;
  if (cut == 0) return "no host";
  memcpy(scratch, rest, cut);
  scratch[cut] = 0;
  *authority = scratch;
  char *p = scratch + cut + 1;
  size_t path_len = end - cut;
  if (path_len == 0) {
    strcpy(p, "/");
  } else if (rest[cut] != '/') {
    p[0] = '/';
    memcpy(p + 1, rest + cut, path_len);
    p[path_len + 1] = 0;
  } else {
    memcpy(p, rest + cut, path_len);
    p[path_len] = 0;
  }
  *path = p;
  return NULL;
}

static wasi_http_types_method_t outgoing_method(const char *m) {
  static const struct { const char *name; uint8_t tag; } known[] = {
      {"GET", WASI_HTTP_TYPES_METHOD_GET},       {"HEAD", WASI_HTTP_TYPES_METHOD_HEAD},
      {"POST", WASI_HTTP_TYPES_METHOD_POST},     {"PUT", WASI_HTTP_TYPES_METHOD_PUT},
      {"DELETE", WASI_HTTP_TYPES_METHOD_DELETE}, {"PATCH", WASI_HTTP_TYPES_METHOD_PATCH},
      {"OPTIONS", WASI_HTTP_TYPES_METHOD_OPTIONS},
  };
  wasi_http_types_method_t out = {0};
  if (!m || !*m) {
    out.tag = WASI_HTTP_TYPES_METHOD_GET;
    return out;
  }
  for (size_t i = 0; i < sizeof known / sizeof *known; i++) {
    if (strcasecmp(m, known[i].name) == 0) {
      out.tag = known[i].tag;
      return out;
    }
  }
  out.tag = WASI_HTTP_TYPES_METHOD_OTHER;
  out.val.other.ptr = (uint8_t *)m;
  out.val.other.len = strlen(m);
  return out;
}

/* Builds the request and hands it to the host; false (and done) if it
 * could not. */
static bool fetch_start(fetch_item *it) {
  const wk_http_request *r = it->request;
  const char *url = r->url ? r->url : "";
  size_t url_len = strlen(url);
  char *scratch = malloc(url_len * 2 + 4);
  if (!scratch) abort();
  bool https = false;
  char *authority = NULL, *path = NULL;
  const char *bad = split_url(url, scratch, &https, &authority, &path);
  if (bad) {
    if (strcmp(bad, "unsupported scheme") == 0) {
      size_t n = (size_t)(strstr(url, "://") - url);
      char scheme[32];
      if (n >= sizeof scheme) n = sizeof scheme - 1;
      memcpy(scheme, url, n);
      scheme[n] = 0;
      fetch_end(it, "unsupported scheme ", scheme);
    } else {
      fetch_end(it, bad, "");
    }
    free(scratch);
    return false;
  }
  it->limit = r->limit ? r->limit : FETCH_DEFAULT_LIMIT;

  /* The headers, then a known length rather than a chunked body: some
   * servers refuse requests without one. */
  bool sized = false;
  for (size_t i = 0; i < r->header_count; i++) sized = sized || strcasecmp(r->headers[i].name, "content-length") == 0;
  size_t count = r->header_count + (r->body_len > 0 && !sized ? 1 : 0);
  wasi_http_types_tuple2_field_name_field_value_t *pairs = calloc(count ? count : 1, sizeof *pairs);
  if (!pairs) abort();
  char length[24];
  for (size_t i = 0; i < r->header_count; i++) {
    pairs[i].f0 = (actor_string_t){(uint8_t *)r->headers[i].name, strlen(r->headers[i].name)};
    pairs[i].f1 = (wasi_http_types_field_value_t){(uint8_t *)r->headers[i].value, strlen(r->headers[i].value)};
  }
  if (count > r->header_count) {
    snprintf(length, sizeof length, "%zu", r->body_len);
    pairs[count - 1].f0 = (actor_string_t){(uint8_t *)"content-length", 14};
    pairs[count - 1].f1 = (wasi_http_types_field_value_t){(uint8_t *)length, strlen(length)};
  }
  wasi_http_types_list_tuple2_field_name_field_value_t list = {pairs, count};
  wasi_http_types_own_fields_t fields;
  wasi_http_types_header_error_t herr;
  bool fields_ok = wasi_http_types_static_fields_from_list(&list, &fields, &herr);
  free(pairs);
  if (!fields_ok) {
    free(scratch);
    fetch_end(it, "invalid headers", "");
    return false;
  }
  /* Takes `fields`. */
  wasi_http_types_own_outgoing_request_t request = wasi_http_types_constructor_outgoing_request(fields);
  wasi_http_types_borrow_outgoing_request_t borrowed = wasi_http_types_borrow_outgoing_request(request);
  wasi_http_types_method_t method = outgoing_method(r->method);
  wasi_http_types_scheme_t scheme = {https ? WASI_HTTP_TYPES_SCHEME_HTTPS : WASI_HTTP_TYPES_SCHEME_HTTP, {{0}}};
  actor_string_t auth = {(uint8_t *)authority, strlen(authority)};
  actor_string_t pq = {(uint8_t *)path, strlen(path)};
  bool set = wasi_http_types_method_outgoing_request_set_method(borrowed, &method) &&
             wasi_http_types_method_outgoing_request_set_scheme(borrowed, &scheme) &&
             wasi_http_types_method_outgoing_request_set_authority(borrowed, &auth) &&
             wasi_http_types_method_outgoing_request_set_path_with_query(borrowed, &pq);
  free(scratch);
  wasi_http_types_own_outgoing_body_t outgoing;
  if (!set || !wasi_http_types_method_outgoing_request_body(borrowed, &outgoing)) {
    wasi_http_types_outgoing_request_drop_own(request);
    fetch_end(it, "invalid request", "");
    return false;
  }

  wasi_http_types_own_request_options_t options = wasi_http_types_constructor_request_options();
  wasi_http_types_borrow_request_options_t opts = wasi_http_types_borrow_request_options(options);
  wasi_http_types_duration_t timeout =
      (wasi_http_types_duration_t)(r->timeout_ms ? r->timeout_ms : FETCH_DEFAULT_TIMEOUT_MS) * 1000000ull;
  /* A host without one of these keeps its own default. */
  (void)wasi_http_types_method_request_options_set_connect_timeout(opts, &timeout);
  (void)wasi_http_types_method_request_options_set_first_byte_timeout(opts, &timeout);
  (void)wasi_http_types_method_request_options_set_between_bytes_timeout(opts, &timeout);

  /* Takes `request` and `options`. */
  wasi_http_types_error_code_t err;
  if (!wasi_http_outgoing_handler_handle(request, &options, &it->future, &err)) {
    wasi_http_types_outgoing_body_drop_own(outgoing);
    fetch_code code = take_code(&err);
    fetch_end(it, code.name, "");
    if (strcmp(code.kind, "unknown-outcome")) it->out->kind = code.kind;
    return false;
  }
  it->has_future = true;
  it->outgoing = outgoing;
  it->has_outgoing = true;
  it->phase = PHASE_HEAD;
  return true;
}

/* Writes the request body and finishes it. */
static void fetch_send_body(fetch_item *it) {
  wasi_http_types_own_outgoing_body_t outgoing = it->outgoing;
  it->has_outgoing = false;
  const wk_http_request *r = it->request;
  if (r->body_len > 0) {
    wasi_http_types_own_output_stream_t stream;
    char *failure = NULL;
    if (!wasi_http_types_method_outgoing_body_write(wasi_http_types_borrow_outgoing_body(outgoing), &stream)) {
      failure = xstrdup("request body unavailable");
    } else {
      const uint8_t *body = r->body;
      for (size_t at = 0; at < r->body_len && !failure; at += 4096) {
        size_t n = r->body_len - at < 4096 ? r->body_len - at : 4096;
        actor_list_u8_t chunk = {(uint8_t *)body + at, n};
        wasi_io_streams_stream_error_t err;
        if (!wasi_io_streams_method_output_stream_blocking_write_and_flush(
                wasi_io_streams_borrow_output_stream(stream), &chunk, &err))
          failure = stream_error_text(&err);
      }
      wasi_io_streams_output_stream_drop_own(stream);
    }
    if (failure) {
      /* The body's stream closes when the request ends before the guest
       * is done with it: either it failed, and the response says why, or
       * the server already answered and closed, and that answer is the
       * result. */
      wasi_http_types_outgoing_body_drop_own(outgoing);
      it->sending = failure;
      return;
    }
  }
  /* Takes `outgoing`. */
  wasi_http_types_error_code_t err;
  if (!wasi_http_types_static_outgoing_body_finish(outgoing, NULL, &err))
    fetch_end(it, "sending the body: ", take_code(&err).name);
}

static void fetch_append(fetch_item *it, const uint8_t *p, size_t n) {
  if (it->len + n > it->cap) {
    size_t cap = it->cap ? it->cap * 2 : 4096;
    while (cap < it->len + n) cap *= 2;
    char *grown = realloc(it->data, cap + 1);
    if (!grown) abort();
    it->data = grown;
    it->cap = cap;
  }
  memcpy(it->data + it->len, p, n);
  it->len += n;
  it->data[it->len] = 0;
}

/* Moves the request on as far as it goes without waiting. */
static void fetch_advance(fetch_item *it) {
  for (;;) {
    if (it->phase == PHASE_HEAD) {
      wasi_http_types_result_result_own_incoming_response_error_code_void_t got;
      if (!wasi_http_types_method_future_incoming_response_get(
              wasi_http_types_borrow_future_incoming_response(it->future), &got))
        return;
      if (got.is_err) {
        if (it->sending) {
          char *why = it->sending;
          it->sending = NULL;
          fetch_end(it, "sending the body: ", why);
          free(why);
        } else {
          fetch_end(it, "response already taken", "");
        }
        continue;
      }
      if (got.val.ok.is_err) {
        wasi_http_types_error_code_t *code = &got.val.ok.val.err;
        if (code->tag == WASI_HTTP_TYPES_ERROR_CODE_CONNECTION_LIMIT_REACHED && it->tries < FETCH_RETRIES) {
          wasi_http_types_error_code_free(code);
          wasi_http_types_future_incoming_response_drop_own(it->future);
          it->has_future = false;
          free(it->sending);
          it->sending = NULL;
          it->tries++;
          it->phase = PHASE_QUEUED;
          return;
        }
        fetch_code reason = take_code(code);
        fetch_end(it, reason.name, "");
        it->out->kind = reason.kind;
        it->out->sent = reason.sent;
        continue;
      }
      it->response = got.val.ok.val.ok;
      it->has_response = true;
      wasi_http_types_borrow_incoming_response_t response = wasi_http_types_borrow_incoming_response(it->response);
      it->status = wasi_http_types_method_incoming_response_status(response);
      wasi_http_types_own_headers_t headers = wasi_http_types_method_incoming_response_headers(response);
      wasi_http_types_list_tuple2_field_name_field_value_t entries;
      wasi_http_types_method_fields_entries(wasi_http_types_borrow_fields(headers), &entries);
      wasi_http_types_fields_drop_own(headers);
      it->headers = calloc(entries.len ? entries.len : 1, sizeof *it->headers);
      if (!it->headers) abort();
      for (size_t i = 0; i < entries.len; i++) {
        it->headers[i].name = dup_n(entries.ptr[i].f0.ptr, entries.ptr[i].f0.len);
        it->headers[i].value = dup_n(entries.ptr[i].f1.ptr, entries.ptr[i].f1.len);
        if (!it->headers[i].name || !it->headers[i].value) abort();
      }
      it->header_count = entries.len;
      wasi_http_types_list_tuple2_field_name_field_value_free(&entries);
      if (!wasi_http_types_method_incoming_response_consume(response, &it->body)) {
        fetch_end(it, "response body already taken", "");
        continue;
      }
      it->has_body = true;
      if (!wasi_http_types_method_incoming_body_stream(wasi_http_types_borrow_incoming_body(it->body), &it->stream)) {
        fetch_end(it, "incomplete body: ", "its stream was already taken");
        continue;
      }
      it->has_stream = true;
      it->phase = PHASE_BODY;
    } else if (it->phase == PHASE_BODY) {
      bool ended = false;
      for (;;) {
        bool full = it->len == it->limit;
        size_t want = it->limit - it->len < 65536 ? it->limit - it->len : 65536;
        if (full) want = 1; /* Nonblocking EOF probe. */
        actor_list_u8_t chunk;
        wasi_io_streams_stream_error_t err;
        if (!wasi_io_streams_method_input_stream_read(wasi_io_streams_borrow_input_stream(it->stream), want, &chunk,
                                                       &err)) {
          /* `closed` is the body's own end; a failed operation is a broken
           * one (a reset, a close short of the Content-Length or inside a
           * chunk, a timeout between bytes). */
          if (err.tag == WASI_IO_STREAMS_STREAM_ERROR_CLOSED) {
            release_stream_error(&err);
            ended = true;
            break;
          }
          if (full) {
            release_stream_error(&err);
            break;
          }
          char *why = stream_error_text(&err);
          fetch_end(it, "incomplete body: ", why);
          free(why);
          return;
        }
        size_t n = chunk.len;
        if (n && !full) fetch_append(it, chunk.ptr, n);
        actor_list_u8_free(&chunk);
        if (full) break;
        if (n == 0) return; /* nothing yet */
      }
      if (!ended) {
        it->out->truncated = true;
        fetch_end(it, NULL, NULL);
        return;
      }
      /* Closed before the limit: the end, unless the trailers carry an error. */
      wasi_io_streams_input_stream_drop_own(it->stream);
      it->has_stream = false;
      it->has_body = false;
      /* Takes the body. */
      it->trailers = wasi_http_types_static_incoming_body_finish(it->body);
      it->has_trailers = true;
      it->phase = PHASE_TRAILERS;
    } else if (it->phase == PHASE_TRAILERS) {
      wasi_http_types_result_result_option_own_trailers_error_code_void_t got;
      if (!wasi_http_types_method_future_trailers_get(wasi_http_types_borrow_future_trailers(it->trailers), &got))
        return;
      if (got.is_err) {
        fetch_end(it, "incomplete body: ", "its trailers were already taken");
      } else if (got.val.ok.is_err) {
        fetch_end(it, "incomplete body: ", take_code(&got.val.ok.val.err).name);
      } else {
        /* Trailers received are the future's child: dropped first. */
        if (got.val.ok.val.ok.is_some) wasi_http_types_fields_drop_own(got.val.ok.val.ok.val);
        fetch_end(it, NULL, NULL);
      }
      return;
    } else {
      return;
    }
  }
}

void wk_http_fetch_all(const wk_http_request *requests, size_t count, wk_http_response *out) {
  if (count == 0) return;
  fetch_item *items = calloc(count, sizeof *items);
  wasi_io_poll_borrow_pollable_t *borrowed = calloc(count + 1, sizeof *borrowed);
  wasi_io_poll_own_pollable_t *owned = calloc(count + 1, sizeof *owned);
  if (!items || !borrowed || !owned) abort();
  for (size_t i = 0; i < count; i++) {
    items[i].request = &requests[i];
    items[i].out = &out[i];
    out[i] = (wk_http_response){0};
  }
  /* A refused request is started again only once a retry wait has passed. */
  bool waited = false;
  for (;;) {
    /* Start what fits: every `handle` first, then the bodies. */
    size_t open = 0;
    for (size_t i = 0; i < count; i++) open += fetch_open(&items[i]);
    size_t first_started = count, started = 0;
    bool *just = calloc(count, sizeof *just);
    if (!just) abort();
    for (size_t i = 0; i < count && open < FETCH_MAX_OPEN; i++) {
      fetch_item *it = &items[i];
      if (it->phase != PHASE_QUEUED || (it->tries > 0 && !waited)) continue;
      if (fetch_start(it)) {
        open++;
        started++;
        just[i] = true;
        if (first_started == count) first_started = i;
      }
    }
    for (size_t i = first_started; started && i < count; i++)
      if (just[i]) fetch_send_body(&items[i]);
    free(just);

    /* Advance each as far as it goes without waiting. */
    bool retrying = false, pending = false;
    for (size_t i = 0; i < count; i++) {
      fetch_advance(&items[i]);
      if (items[i].phase == PHASE_QUEUED && items[i].tries > 0) retrying = true;
      if (items[i].phase != PHASE_DONE) pending = true;
    }
    if (!pending) break;
    /* Places freed and a request waiting that may start now: start it
     * before waiting, or it waits behind the slowest open one. (One the
     * host just refused waits for its retry instead.) */
    size_t still_open = 0;
    bool startable = false;
    for (size_t i = 0; i < count; i++) {
      still_open += fetch_open(&items[i]);
      startable = startable || (items[i].phase == PHASE_QUEUED && items[i].tries == 0);
    }
    if (still_open < FETCH_MAX_OPEN && startable) {
      waited = false;
      continue;
    }
    /* Wait for any of them, and for a moment when one is to be retried
     * (then something is always waited for: polling nothing traps). */
    size_t n = 0;
    for (size_t i = 0; i < count; i++) {
      fetch_item *it = &items[i];
      if (it->phase == PHASE_HEAD)
        owned[n++] = wasi_http_types_method_future_incoming_response_subscribe(
            wasi_http_types_borrow_future_incoming_response(it->future));
      else if (it->phase == PHASE_BODY)
        owned[n++] = wasi_io_streams_method_input_stream_subscribe(wasi_io_streams_borrow_input_stream(it->stream));
      else if (it->phase == PHASE_TRAILERS)
        owned[n++] = wasi_http_types_method_future_trailers_subscribe(
            wasi_http_types_borrow_future_trailers(it->trailers));
    }
    if (n == 0 && !retrying) {
      /* Every request that was open is done, and others are still to
       * start: there is nothing to wait for, so start them. */
      waited = false;
      continue;
    }
    size_t clock = (size_t)-1;
    if (retrying) {
      owned[n] = wasi_clocks_monotonic_clock_subscribe_duration(FETCH_RETRY_WAIT_NS);
      clock = n++;
    }
    for (size_t i = 0; i < n; i++) borrowed[i] = wasi_io_poll_borrow_pollable(owned[i]);
    wasi_io_poll_list_borrow_pollable_t list = {borrowed, n};
    actor_list_u32_t ready;
    wasi_io_poll_poll(&list, &ready);
    waited = false;
    for (size_t i = 0; i < ready.len; i++) waited = waited || ready.ptr[i] == clock;
    actor_list_u32_free(&ready);
    /* Pollables are their resources' children: dropped before any of
     * those changes. */
    for (size_t i = 0; i < n; i++) wasi_io_poll_pollable_drop_own(owned[i]);
  }
  free(items);
  free(borrowed);
  free(owned);
}

bool wk_http_fetch(const wk_http_request *request, wk_http_response *out) {
  wk_http_fetch_all(request, 1, out);
  if (!out->ok) set_error("fetch", (const uint8_t *)out->error, strlen(out->error));
  return out->ok;
}

const char *wk_http_header(const wk_http_response *response, const char *name) {
  for (size_t i = 0; i < response->header_count; i++)
    if (strcasecmp(response->headers[i].name, name) == 0) return response->headers[i].value;
  return NULL;
}

void wk_http_response_free(wk_http_response *response) {
  for (size_t i = 0; i < response->header_count; i++) {
    free((char *)response->headers[i].name);
    free((char *)response->headers[i].value);
  }
  free((wk_header *)response->headers);
  if (response->ok) free((char *)response->body.ptr);
  free((char *)response->error);
  *response = (wk_http_response){0};
}

static bool stream_failure(wk_http_stream *s, wasmkeep_actor_http_stream_failure_t f) {
  static const char *const kinds[] = {
    "not-allowed", "unavailable", "timeout", "unknown-outcome", "invalid-request", "too-large"
  };
  s->kind = kinds[f.kind];
  s->sent = f.sent == WASMKEEP_ACTOR_HTTP_STREAM_SENT_NO ? "no" : "maybe";
  s->bytes_read = f.bytes_read;
  s->done = true;
  fail_with("fetch", s->kind);
  return false;
}

bool wk_http_open(const wk_http_request *request, wk_http_stream *s) {
  *s = (wk_http_stream){0};
  actor_string_t method = str(request->method ? request->method : "GET");
  actor_string_t url = str(request->url ? request->url : "");
  actor_list_tuple2_string_string_t pairs = {
    header_pairs(request->headers, request->header_count), request->headers ? request->header_count : 0
  };
  actor_list_u8_t body = {(uint8_t *)request->body, request->body ? request->body_len : 0};
  wasmkeep_actor_http_stream_head_t head;
  wasmkeep_actor_http_stream_failure_t f;
  bool ok = wasmkeep_actor_http_stream_open(&method, &url, &pairs, &body, request->timeout_ms,
                                            request->limit, &head, &f);
  free(pairs.ptr);
  if (!ok) return stream_failure(s, f);
  s->handle = head.handle;
  wk_header *headers = calloc(head.headers.len, sizeof *headers);
  if (!headers && head.headers.len) abort();
  for (size_t i = 0; i < head.headers.len; i++) {
    headers[i].name = dup_str(&head.headers.ptr[i].f0);
    headers[i].value = dup_str(&head.headers.ptr[i].f1);
  }
  s->head = (wk_http_response){.ok = true, .status = head.status,
                              .headers = headers, .header_count = head.headers.len};
  wasmkeep_actor_http_stream_head_free(&head);
  return true;
}

static void stream_clear(wk_http_stream *s) {
  if (s->batch) {
    wasmkeep_actor_http_stream_list_server_event_t batch = {s->batch, s->count};
    wasmkeep_actor_http_stream_list_server_event_free(&batch);
  }
  free((void *)s->events);
  if (s->bytes.len) free((void *)s->bytes.ptr);
  s->events = NULL;
  s->count = 0;
  s->batch = NULL;
  s->bytes = (wk_bytes){0};
}

bool wk_http_read(wk_http_stream *s) {
  stream_clear(s);
  if (s->done) return true;
  actor_option_list_u8_t result;
  wasmkeep_actor_http_stream_failure_t f;
  if (!wasmkeep_actor_http_stream_read(s->handle, &result, &f)) return stream_failure(s, f);
  s->done = !result.is_some;
  if (!s->done) s->bytes = (wk_bytes){(const char *)result.val.ptr, result.val.len};
  return true;
}

static wk_bytes event_text(actor_string_t field) {
  return (wk_bytes){(const char *)field.ptr, field.len};
}

bool wk_http_events(wk_http_stream *s) {
  stream_clear(s);
  if (s->done) return true;
  wasmkeep_actor_http_stream_option_list_server_event_t result;
  wasmkeep_actor_http_stream_failure_t f;
  if (!wasmkeep_actor_http_stream_events(s->handle, &result, &f)) return stream_failure(s, f);
  s->done = !result.is_some;
  if (s->done || !result.val.len) return true;
  s->batch = result.val.ptr;
  s->count = result.val.len;
  wk_server_event *events = calloc(s->count, sizeof *events);
  if (!events) abort();
  for (size_t i = 0; i < s->count; i++) {
    wasmkeep_actor_http_stream_server_event_t *e = &result.val.ptr[i];
    events[i] = (wk_server_event){event_text(e->event), event_text(e->data), event_text(e->id),
                                  e->retry.is_some, e->retry.is_some ? e->retry.val : 0};
  }
  s->events = events;
  return true;
}

void wk_http_close(wk_http_stream *s) {
  if (!s->done) wasmkeep_actor_http_stream_close(s->handle);
  s->done = true;
}

void wk_http_stream_free(wk_http_stream *s) {
  wk_http_close(s);
  stream_clear(s);
  wk_http_response_free(&s->head);
}
