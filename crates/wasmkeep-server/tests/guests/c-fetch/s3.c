/* The S3 questions in connect_langs.rs. */
#include "said.h"
#include <string.h>

static wk_response failure(void) {
  wk_s3_error e = wk_s3_last_error();
  return wk_reply(200, "%s %s %s", wk_error_kind(), e.unknown_outcome ? "true" : "false",
                  e.safe_to_retry ? "true" : "false");
}

static bool contains(wk_bytes text, const char *word) {
  size_t n = strlen(word);
  for (size_t i = 0; i + n <= text.len; i++) if (!memcmp(text.ptr + i, word, n)) return true;
  return false;
}

wk_response bucket(const char *q, const char *name) {
  (void)name;
  const char *key = "a//b +.jpg";
  wk_response r;
  wk_bytes text;
  if (!strcmp(q, "put") || !strcmp(q, "conflict") || !strcmp(q, "lost")) {
    wk_s3_put_options o = {.content_type = "image/jpeg", .if_absent = true};
    if (!wk_s3_put(&text, "main", !strcmp(q, "put") ? key : q, "abc", 3, &o)) return failure();
    r = wk_reply(200, "%.*s", (int)text.len, text.ptr);
    wk_s3_text_free(&text);
  } else if (!strcmp(q, "head") || !strcmp(q, "get") || !strcmp(q, "broken")) {
    bool head = !strcmp(q, "head");
    wk_s3_object obj;
    wk_s3_range range = {1, 2};
    if (head ? !wk_s3_head(&obj, "main", key, 0)
             : !wk_s3_get(&obj, "main", !strcmp(q, "broken") ? q : key, &range, 0)) return failure();
    wk_bytes part = head ? obj.content_type : obj.body;
    r = obj.found ? wk_reply(200, "%llu %.*s", (unsigned long long)obj.size, (int)part.len, part.ptr)
                  : wk_reply(200, "none");
    wk_s3_object_free(&obj);
  } else if (!strcmp(q, "list")) {
    wk_s3_page page;
    if (!wk_s3_list(&page, "main", "a/", NULL, 1, 0)) return failure();
    wk_bytes first = page.count ? page.entries[0].key : wk_str("");
    r = wk_reply(200, "%.*s %.*s", (int)first.len, first.ptr, (int)page.next.len, page.next.ptr);
    wk_s3_page_free(&page);
  } else if (!strcmp(q, "download") || !strcmp(q, "upload")) {
    bool up = !strcmp(q, "upload");
    if (up ? !wk_s3_link_upload(&text, "main", key, 3, "image/jpeg", 0, 0)
           : !wk_s3_link_download(&text, "main", key, NULL)) return failure();
    const char *word = up ? "content-length%3Bcontent-type%3Bhost" : "X-Amz-Expires=300&";
    r = wk_reply(200, "%s", contains(text, word) ? "true" : "false");
    wk_s3_text_free(&text);
  } else {
    if (!wk_s3_delete("main", key, 0)) return failure();
    r = wk_reply(200, "ok");
  }
  return r;
}
