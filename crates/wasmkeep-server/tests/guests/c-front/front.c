/* A front written with the C SDK, for the script that every SDK's front must answer
 * alike: crates/wasmkeep-server/tests/front_langs.rs says what each route is asked, and
 * holds the answers. Rust has the same routes (../sdk-front). */
#include <inttypes.h>
#include <stdio.h>
#include <stdlib.h>

#include "wasmkeep.h"

/* The value of `name` in the query, decoded or as it is, in *out (its size); false
 * without it. */
static bool param(const char *query, const char *name, bool decode, char *out, size_t size) {
  size_t n = strlen(name);
  for (const char *p = query; p && *p; p = strchr(p, '&') ? strchr(p, '&') + 1 : NULL) {
    if (strncmp(p, name, n) != 0 || p[n] != '=') continue;
    size_t at = 0;
    for (const char *v = p + n + 1; *v && *v != '&' && at + 1 < size; v++) {
      char hex[3] = {0};
      if (decode && v[0] == '%' && v[1] && v[2]) {
        memcpy(hex, v + 1, 2);
        out[at++] = (char)strtol(hex, NULL, 16);
        v += 2;
      } else {
        out[at++] = *v;
      }
    }
    out[at] = 0;
    return true;
  }
  return false;
}

static void param_or(const char *query, const char *name, const char *without, char *out, size_t size) {
  if (!param(query, name, true, out, size)) snprintf(out, size, "%s", without);
}

#define TEXT(...) wk_reply(200, __VA_ARGS__)
#define REST(b) (int)(b).len, (b).ptr

static wk_bytes trimmed(wk_bytes b) {
  while (b.len && b.ptr[b.len - 1] == '\n') b.len--;
  return b;
}

static wk_response call(const char *query) {
  char to[256], path[256];
  param_or(query, "to", "", to, sizeof to);
  param_or(query, "path", "/", path, sizeof path);
  wk_call_response r;
  if (!wk_call(to, "GET", path, NULL, 0, &r)) return TEXT("%s", wk_error_kind());
  wk_response out = TEXT("%u:%.*s", (unsigned)r.status, REST(trimmed(r.body)));
  wk_call_response_free(&r);
  return out;
}

static wk_response calls(void) {
  static const char *const all[] = {"t/one", "nowhere/x", "_front/main", "t/two"};
  wk_call_entry asked[4] = {{0}};
  wk_call_result got[4];
  for (int i = 0; i < 4; i++) asked[i] = (wk_call_entry){.address = all[i], .path = "/opened"};
  wk_call_many(asked, 4, got);
  char said[512] = "";
  for (int i = 0; i < 4; i++) {
    size_t at = strlen(said);
    if (got[i].ok) {
      snprintf(said + at, sizeof said - at, "%s%u:%.*s", i ? " | " : "", (unsigned)got[i].response.status,
               REST(trimmed(got[i].response.body)));
    } else {
      snprintf(said + at, sizeof said - at, "%s%s", i ? " | " : "", got[i].error_kind);
    }
    wk_call_result_free(&got[i]);
  }
  return TEXT("%s", said);
}

static wk_response fetched(const char *query) {
  char url[256];
  param_or(query, "url", "", url, sizeof url);
  wk_http_request ask = {.url = url};
  wk_http_response r;
  wk_response out;
  if (wk_http_fetch(&ask, &r)) {
    out = TEXT("%u:%.*s %s", (unsigned)r.status, REST(r.body), wk_http_header(&r, "x-twice"));
  } else {
    out = TEXT("%s", r.error);
  }
  wk_http_response_free(&r);
  return out;
}

/* A key-value store: a version, what was put, a condition that does not hold, the keys. */
static wk_response stores(void) {
  wk_kv store = wk_kv_client("kv", 2);
  wk_kv_error err;
  uint64_t version, other;
  wk_kv_entry got;
  wk_kv_keys keys;
  if (!wk_kv_put(&store, wk_str("a"), wk_str("one"), &version, &err)) return TEXT("%s", err.message);
  if (wk_kv_get(&store, wk_str("a"), &got, &err) != 1) return TEXT("no value: %s", err.message);
  uint64_t stale = version + 7;
  bool put = wk_kv_compare_and_set(&store, wk_str("a"), &stale, wk_str("two"), &other, &err);
  char refused[600];
  snprintf(refused, sizeof refused, "%s", put ? "ran" : err.message);
  if (!wk_kv_list(&store, wk_str(""), NULL, 10, &keys, &err)) return TEXT("%s", err.message);
  wk_response out = TEXT("%" PRIu64 " %.*s | %s | %zu", version, REST(got.value), refused, keys.count);
  wk_kv_keys_free(&keys);
  wk_kv_entry_free(&got);
  return out;
}

static wk_response mapped(void) {
  wk_kv_map map = wk_kv_map_client("kv", "nowhere");
  wk_kv_error err = {0};
  wk_kv_entry got;
  int found = wk_kv_map_get(&map, wk_str("a"), &got, &err);
  wk_kv_map_free(&map);
  return TEXT("%s", found < 0 ? err.message : "ran");
}

/* What a map's directory and its keeper say of a map that is not there. */
/* A database whose schema the client brings: an integer that a double does not hold, a
 * blob, and a statement that fails. */
static wk_response database(void) {
  static const char *const schema[] = {"CREATE TABLE front (n INTEGER UNIQUE, r REAL, b BLOB)"};
  static const wk_db main_db = {.address = "db/main", .migrations = schema, .migration_count = 1};
  static const char add[] = "INSERT INTO front VALUES (?, ?, ?)";
  const wk_value big = wk_int(9007199254740993);
  wk_db_error err = {0}, again = {0};
  uint64_t n;
  wk_db_rows rows;
  if (!wk_db_exec(&main_db, &n, &err, add, big, wk_real(0.5), wk_blob("ab", 2))) return TEXT("%s", err.message);
  wk_db_exec(&main_db, NULL, &again, add, big, wk_real(0.5), wk_null());
  if (!wk_db_query(&main_db, &rows, &err, "SELECT CAST(n AS TEXT), r * 2, length(b) FROM front"))
    return TEXT("%s", err.message);
  wk_response out = TEXT("%" PRIu64 " %.*s %g %" PRId64 " | %s", n, REST(wk_db_get_text(&rows, 0, 0)),
                         wk_db_get(&rows, 0, 1).as.real, wk_db_get_int(&rows, 0, 2), again.message);
  wk_db_rows_free(&rows);
  return out;
}

static wk_response no_map(void) {
  wk_directory d = wk_directory_client("directory/none");
  wk_directory_map m;
  wk_directory_error no_directory = {0};
  wk_directory_entries(&d, &m, &no_directory);
  wk_shard_admin a = wk_shard_admin_of("kv", "none");
  wk_shard_admin_status s;
  wk_shard_error no_keeper = {0};
  wk_shard_admin_summary(&a, &s, &no_keeper);
  return TEXT("%s | %s", no_directory.message, no_keeper.message);
}

static wk_response queues(void) {
  wk_queue inbox = wk_queue_client("queue/inbox");
  wk_queue_error err;
  uint64_t id;
  wk_queue_messages leased;
  if (!wk_queue_send(&inbox, wk_str("hello"), &id, &err)) return TEXT("%s", err.message);
  if (!wk_queue_lease(&inbox, 10, 5000, &leased, &err)) return TEXT("%s", err.message);
  wk_queue_message m = leased.items[0];
  bool first = false, again = false;
  if (!wk_queue_ack(&inbox, m.id, m.attempt, &first, &err) || !wk_queue_ack(&inbox, m.id, m.attempt, &again, &err))
    return TEXT("%s", err.message);
  wk_response out = TEXT("%" PRIu64 " %.*s %s %s", id, REST(m.body), first ? "true" : "false", again ? "true" : "false");
  wk_queue_messages_free(&leased);
  return out;
}

static wk_response workflows(void) {
  wk_workflow orders = wk_workflow_client("orders");
  wk_workflow_error none = {0}, err = {0};
  wk_workflow_status s;
  wk_workflow_get_status(&orders, wk_str("nobody"), &s, &none);
  if (!wk_workflow_start(&orders, wk_str("o-1"), wk_str("item=tea"), &s, &err)) return TEXT("%s", err.message);
  bool finished = wk_workflow_state_is_finished(s.state);
  wk_workflow_status_free(&s);
  if (!wk_workflow_cancel(&orders, wk_str("o-1"), &s, &err)) return TEXT("%s", err.message);
  wk_response out = TEXT("%s | %s | %s", none.message, finished ? "true" : "false", wk_workflow_state_name(s.state));
  wk_workflow_status_free(&s);
  return out;
}

static wk_response join(const char *query) {
  char name[64], address[80], directory[96], client[64], e[32], n[32];
  param_or(query, "room", "r", name, sizeof name);
  snprintf(address, sizeof address, "room/%s", name);
  if (!param(query, "directory", true, directory, sizeof directory))
    snprintf(directory, sizeof directory, "directory/bg:%s", name);
  /* As the others take it from the query: the script gives it unescaped. */
  if (!param(query, "c", false, client, sizeof client)) client[0] = 0;
  bool at = param(query, "e", true, e, sizeof e) && param(query, "n", true, n, sizeof n);
  wk_room_position after = {at ? strtoull(e, NULL, 10) : 0, at ? strtoull(n, NULL, 10) : 0};
  wk_room room = wk_room_client(address);
  wk_response out;
  wk_room_error err;
  if (wk_room_join(&room, directory, client, at ? &after : NULL, &out, &err)) return out;
  return wk_reply(503, "%s", err.message);
}

/* Who asks for a room of a page: `?name=`. */
static wk_room_access page_who(const char *room, wk_request *req, void *context) {
  (void)context;
  static char name[64];
  const char *query = strchr(req->path, '?');
  if (!param(query ? query + 1 : "", "name", true, name, sizeof name)) return (wk_room_access){.status = 401};
  if (strcmp(name, "fails") == 0) {
    fprintf(stderr, "sdk-test-secret\n");
    abort();
  }
  if (strcmp(name, "nothing") == 0) return (wk_room_access){0};
  bool writes = strcmp(name, "ann") == 0;
  if (strcmp(room, "new") != 0 || (!writes && strcmp(name, "reader") != 0)) return (wk_room_access){.status = 403};
  return (wk_room_access){.name = name, .write = writes};
}

static bool page_line(wk_bytes text, const char *name, const char *room, void *context, wk_bytes *out) {
  (void)context;
  if (text.len == 2 && memcmp(text.ptr, "no", 2) == 0) return false;
  size_t head = strlen(name) + strlen(room) + 3;
  char *line = malloc(head + text.len + 1);
  sprintf(line, "%s@%s: ", name, room);
  memcpy(line + head, text.ptr, text.len);
  *out = (wk_bytes){line, head + text.len};
  return true;
}

wk_response wk_fetch(wk_request *req) {
  char path[256];
  const char *mark = strchr(req->path, '?'), *query = mark ? mark + 1 : "";
  snprintf(path, sizeof path, "%.*s", (int)(mark ? mark - req->path : (long)strlen(req->path)), req->path);
  static const char *const origins[] = {"https://app.example"};
  const wk_rooms rooms = {
      .path = "/rooms/", .who = page_who, .message = page_line, .origins = origins, .origin_count = 1};
  wk_response page;
  if (wk_rooms_serve(req, &rooms, &page)) return page;
  if (strncmp(path, "/ws/", 4) == 0) {
    char class_name[64], to[128], name[128], escaped[160];
    if (!wk_is_websocket(req)) return wk_reply(404, "no websocket");
    param_or(query, "class", "r", class_name, sizeof class_name);
    param_or(query, "to", "/ws?from=front", to, sizeof to);
    snprintf(escaped, sizeof escaped, "name=%s", path + 4);
    param_or(escaped, "name", "", name, sizeof name);
    return wk_hand_off(class_name, name, to);
  }
  if (strncmp(path, "/sub/", 5) == 0) {
    if (!wk_is_channel(req)) return wk_reply(404, "no channel");
    const char *cookie = wk_request_header(req, "cookie");
    if (!cookie || strcmp(cookie, "session=1") != 0) return wk_reply(401, "who are you");
    return wk_hand_off("r", path + 5, "/ws?from=channel");
  }
#define IS(route) (strcmp(path, (route)) == 0)
  if (IS("/who")) {
    static const char *const who[] = {"outside", "front", "actor"};
    return TEXT("%s %s %s", who[wk_get_caller(req).from], wk_host(req), wk_scheme(req));
  }
  if (IS("/self")) {
    wk_address a = wk_self_address();
    return TEXT("%s/%s/%s", a.tenant, a.class_name, a.name);
  }
  if (IS("/random")) return TEXT("%u-%u", arc4random(), arc4random());
  if (IS("/env")) {
    char greeting[64];
    const char *v = wk_env("GREETING");
    snprintf(greeting, sizeof greeting, "%s", v ? v : "none");
    v = wk_env("NOT_SET");
    return TEXT("%s %s", greeting, v ? v : "none");
  }
  if (IS("/call")) return call(query);
  if (IS("/calls")) return calls();
  if (IS("/unavailable")) {
    wk_call_response r;
    return wk_call("nowhere/x", "GET", "/", NULL, 0, &r) ? TEXT("ran") : wk_unavailable();
  }
  if (IS("/fetch")) return fetched(query);
  if (IS("/kv")) return stores();
  if (IS("/kv-map")) return mapped();
  if (IS("/db")) return database();
  if (IS("/no-map")) return no_map();
  if (IS("/queue")) return queues();
  if (IS("/workflow")) return workflows();
  if (IS("/twice")) return TEXT("%s", wk_request_header(req, "x-twice"));
  if (IS("/headers")) {
    wk_response r = wk_reply_static(200, "a/b", "ok", 2);
    wk_response_header(&r, "x-good", "1");
    wk_response_header(&r, "bad name", "2");
    wk_response_header(&r, "x-after", "3");
    return r;
  }
  if (IS("/echo")) {
    wk_bytes body = wk_request_body(req);
    char type[64];
    const char *given = wk_request_header(req, "content-type");
    snprintf(type, sizeof type, "%s", given ? given : "");
    wk_response r = wk_reply_copy(201, NULL, body.ptr, body.len);
    wk_response_header(&r, "content-type", type);
    return r;
  }
  if (IS("/fails")) {
    fprintf(stderr, "sdk-test-secret\n");
    abort();
  }
  /* Without a look at what the request is: the node says no. */
  if (IS("/hand-off-anything")) return wk_hand_off("r", "x", "/ws");
  if (IS("/channels")) {
    static const char *const paths[] = {"/sub/" "*", "/rooms/" "*"}, *const keep[] = {"cookie"};
    return wk_accept_channels(req, paths, 2, keep, 1);
  }
  if (IS("/disconnect")) {
    char name[64];
    param_or(query, "name", "", name, sizeof name);
    wk_room_disconnected done;
    wk_room_error err;
    if (!wk_rooms_disconnect("new", name, &done, &err)) return TEXT("%s", err.message);
    return TEXT("%" PRIu64 ",%" PRIu64, done.closed, done.moved);
  }
  if (IS("/join")) return join(query);
  return wk_reply(404, "not found");
}
