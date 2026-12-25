/* The files routes (../files-rust says what each does): what every SDK's files
 * must do alike. crates/wasmkeep-server/tests/cluster/blobs.rs asks. */
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#include "wasmkeep.h"

static wk_response failed(void) {
  static const struct {
    const char *kind;
    uint16_t status;
  } statuses[] = {{"invalid-key", 400}, {"not-allowed", 403}, {"conflict", 409},
                  {"too-large", 413},   {"quota-exceeded", 507}};
  uint16_t status = 503;
  for (size_t i = 0; i < sizeof statuses / sizeof *statuses; i++)
    if (strcmp(wk_error_kind(), statuses[i].kind) == 0) status = statuses[i].status;
  return wk_reply(status, "err:%s", wk_error());
}

/* The value of `name` in `query`, as it came; empty when it is not there. */
static wk_bytes param(const char *query, const char *name) {
  size_t n = strlen(name);
  for (const char *p = query; *p; p += *p == '&') {
    size_t len = strcspn(p, "&");
    if (len > n && strncmp(p, name, n) == 0 && p[n] == '=') return (wk_bytes){p + n + 1, len - n - 1};
    p += len;
  }
  return (wk_bytes){"", 0};
}

/* The page being built: 1,000 keys of 512 bytes at most, and their ends. */
typedef struct keys {
  char *ptr;
  size_t len;
} keys;

static bool add_key(const wk_blobs_info *info, void *context) {
  keys *all = context;
  all->ptr = realloc(all->ptr, all->len + info->key.len + 1);
  if (!all->ptr) abort();
  memcpy(all->ptr + all->len, info->key.ptr, info->key.len);
  all->len += info->key.len;
  all->ptr[all->len++] = '\n';
  return true;
}

static wk_response put_file(wk_request *req, wk_bytes key, const char *query) {
  const char *none = wk_request_header(req, "if-none-match"), *match = wk_request_header(req, "if-match");
  wk_blobs_put_options how = {.content_type = param(query, "type"), .if_absent = none && strcmp(none, "*") == 0};
  if (match) how.if_match = wk_str(match);
  wk_bytes body = wk_request_body(req);
  wk_blobs_info i;
  if (!wk_blobs_put(key, body.ptr, body.len, &how, &i)) return failed();
  wk_response r = wk_reply(200, "ok %.*s %llu %.*s", (int)i.etag.len, i.etag.ptr, (unsigned long long)i.size,
                           (int)i.content_type.len, i.content_type.ptr);
  wk_blobs_info_free(&i);
  return r;
}

static wk_response get_file(wk_bytes key) {
  wk_blobs_file file;
  int got = wk_blobs_get(key, &file);
  if (got < 0) return failed();
  if (got == 0) return wk_reply(404, "none");
  wk_response r = wk_reply_copy(200, NULL, file.body.ptr, file.body.len);
  wk_blobs_file_free(&file);
  return r;
}

static wk_response link_url(bool ok, wk_blobs_link *link) {
  if (!ok) return failed();
  wk_response r = wk_reply(200, "%.*s", (int)link->url.len, link->url.ptr);
  wk_blobs_link_free(link);
  return r;
}

/* Answers a files route into *out; false for another path. */
bool files(wk_request *req, const char *query, wk_response *out) {
  size_t path_len = strcspn(req->path, "?");
  size_t route = strcspn(req->path + 1, "/?");
  wk_bytes key = {"", 0};
  if (route + 1 < path_len) key = (wk_bytes){req->path + route + 2, path_len - route - 2};
#define ROUTE(name) (route == sizeof name - 1 && strncmp(req->path + 1, name, route) == 0)
  wk_blobs_link link;
  if (ROUTE("files") && strcmp(req->method, "PUT") == 0) {
    *out = put_file(req, key, query);
  } else if (ROUTE("files") && strcmp(req->method, "DELETE") == 0) {
    *out = wk_blobs_delete(key) ? wk_reply(200, "ok") : failed();
  } else if (ROUTE("files")) {
    *out = get_file(key);
  } else if (ROUTE("info")) {
    wk_blobs_info i;
    int got = wk_blobs_head(key, &i);
    if (got < 0) *out = failed();
    else if (got == 0) *out = wk_reply(404, "none");
    else *out = wk_reply(200, "%llu %.*s", (unsigned long long)i.size, (int)i.content_type.len, i.content_type.ptr);
    if (got > 0) wk_blobs_info_free(&i);
  } else if (ROUTE("all")) {
    keys all = {0};
    uint32_t page = (uint32_t)atoi(param(query, "page").ptr);
    bool ok = wk_blobs_list_all(param(query, "prefix"), page, add_key, &all);
    *out = ok ? wk_reply_copy(200, NULL, all.ptr, all.len ? all.len - 1 : 0) : failed();
    free(all.ptr);
  } else if (ROUTE("page")) {
    wk_blobs_listing page;
    uint32_t limit = (uint32_t)atoi(param(query, "limit").ptr);
    if (!wk_blobs_list(param(query, "prefix"), param(query, "after"), limit, &page)) {
      *out = failed();
      return true;
    }
    keys all = {0};
    for (size_t i = 0; i < page.count; i++) add_key(&page.entries[i], &all);
    wk_bytes next = page.next.len ? page.next : wk_str("-");
    *out = wk_reply(200, "%.*snext=%.*s", (int)all.len, all.len ? all.ptr : "", (int)next.len, next.ptr);
    free(all.ptr);
    wk_blobs_listing_free(&page);
  } else if (ROUTE("link")) {
    wk_blobs_download_options how = {.show_inline = strncmp(query, "inline", 6) == 0};
    *out = link_url(wk_blobs_link_download(key, &how, &link), &link);
  } else if (ROUTE("upload-link")) {
    *out = link_url(wk_blobs_link_upload(key, 10, wk_str("image/png"), 0, &link), &link);
  } else {
    return false;
  }
  return true;
}
