/* Tests of an app whose node dies, at the moment of a write that no request from outside can
 * choose. For this machine (Linux, macOS), not for a component: compile wasmkeep_test_kit.c
 * with your tests, and no other file of this SDK.
 *
 *   static int an_order_sent_again_is_kept_once(wk_test_app *app, void *data) {
 *     (void)data;
 *     wk_test_request order = {.method = "POST", .path = "/actor/orders/main",
 *                              .headers = "idempotency-key: k1\r\n", .body = "tea"};
 *     wk_test_response r;
 *     wk_test_node_dies(app, WK_AFTER_SAVE, "orders/main"); // at its next durable write, once
 *     if (wk_test_send(app, &order, &r) == 0) return 1;     // no answer: it may have happened
 *     if (wk_test_send_until_answered(app, &order, &r) != 0) return 1; // on a new node
 *     wk_test_response_free(&r);
 *     if (wk_test_get_until_answered(app, "/actor/orders/main", &r) != 0) return 1;
 *     int wrong = strcmp(r.body, "tea\n") != 0;
 *     wk_test_response_free(&r);
 *     return wrong;
 *   }
 *
 *   int main(void) {
 *     return wk_with_app("wasmkeep.toml", NULL, an_order_sent_again_is_kept_once, NULL) != 0;
 *   }
 *
 * wk_every_death takes such a test too, one that asks for no death: it tries each.
 *
 * It builds the project and runs it on a real node, with a bucket in memory, and needs the
 * `wasmkeep` command of this version: on PATH, or named by WASMKEEP_BIN. The app's language
 * does not matter, so an app in C can be tested from another language's kit just as well.
 * What it does not promise: docs/build/testing.md.
 *
 * What fails says why on stderr, and in wk_test_error(). Not for several threads at once. */
#ifndef WASMKEEP_TEST_KIT_H
#define WASMKEEP_TEST_KIT_H

#include <stddef.h>

/* An app of a wasmkeep.toml on a node of its own. */
typedef struct wk_test_app wk_test_app;

/* What a test gives its project; each list ends with NULL, and may be NULL. */
typedef struct {
  /* "NAME=VALUE", read by the front and every class with wk_env: over .env.local, which
   * reaches them as with `wasmkeep dev`. What the project `requires` needs one. */
  const char *const *values;
  /* Flags of `wasmkeep serve`, such as "--allow-outbound", "127.0.0.1" for a server of the
   * test's own. */
  const char *const *serve;
} wk_test_options;

/* Builds the project (a wasmkeep.toml, or its directory), starts it, hands it to `test` with
 * `data`, and ends it; `options` may be NULL. 0 if `test` returned 0 and each death that it
 * asked for came: one that did not has tested nothing. */
int wk_with_app(const char *project, const wk_test_options *options,
                int (*test)(wk_test_app *app, void *data), void *data);

/* The same in two steps, for a runner that needs them: NULL if it does not start. Look at what
 * wk_test_end returns. */
wk_test_app *wk_test_start(const char *project, const wk_test_options *options);

/* Ends the app and frees it. Not 0 if a death that was asked for has not come, or if the kit
 * cannot say: the test then has to fail. */
int wk_test_end(wk_test_app *app);

/* Where the app answers, the same through every death. A request that comes while a node is
 * dead waits for the next one. */
const char *wk_test_url(const wk_test_app *app);

typedef enum {
  WK_BEFORE_SAVE, /* the write is not in the bucket yet: nothing of it is left */
  WK_AFTER_SAVE,  /* the write is in the bucket, and nobody hears of it */
} wk_test_moment;

/* Kills the node at the next durable write of `actor` ("orders/main"), once. The next one
 * starts by itself, with an empty disk: what it has is what the bucket has. 0, or not. */
int wk_test_node_dies(wk_test_app *app, wk_test_moment at, const char *actor);

/* Kills the node now, and returns when the next one is there. 0, or not. */
int wk_test_node_dies_now(wk_test_app *app);

/* How many nodes have died; -1 if the kit ended. */
int wk_test_deaths(wk_test_app *app);

/* The app's answer: free it with wk_test_response_free. */
typedef struct {
  int status;
  char *body; /* with a 0 behind it */
  size_t len;
  char *head; /* its headers, a line for each */
} wk_test_response;

typedef struct {
  const char *method;  /* NULL is GET */
  const char *path;
  const char *headers; /* lines that end with "\r\n", or NULL */
  const void *body;    /* or NULL */
  size_t len;          /* the body's length; at 0 it is text, up to its 0 */
} wk_test_request;

/* Sends a request once. Not 0 is no answer: the node died, or a minute went by, and what was
 * asked for may have happened. `out` is set, and to be freed, only at 0. */
int wk_test_send(wk_test_app *app, const wk_test_request *request, wk_test_response *out);

/* The same until an answer comes, a minute at most: as a client does that may send it again. */
int wk_test_send_until_answered(wk_test_app *app, const wk_test_request *request, wk_test_response *out);

/* Both for a GET without headers. */
int wk_test_get(wk_test_app *app, const char *path, wk_test_response *out);
int wk_test_get_until_answered(wk_test_app *app, const char *path, wk_test_response *out);

/* The value of a header, its name in any case, and its length; NULL without one. */
const char *wk_test_header(const wk_test_response *r, const char *name, size_t *len);

void wk_test_response_free(wk_test_response *r);

/* Runs `test` twice without a death, and then once for each death that can come: before each
 * write that the app saved in the first run, and after it. Each run has the app as it was
 * deployed. Allow some 3 s for each. `data` is handed to each.
 *
 * `test` returns 0 when all is well. It has to return: an assert() that ends the process ends
 * this too. Write it as the app's clients behave: one that has no answer sends the same again.
 * And have it save the same each time: no random number of requests, no alarm that may come or
 * not.
 *
 * 0 if each run was well. If not, it says where the node died; or that the app does not save
 * the same in each run, or nothing. If the machine stood still, or was too busy, meanwhile, the
 * run is made again; the third time it says so, and nothing of the app. */
int wk_every_death(const char *project, const wk_test_options *options,
                   int (*test)(wk_test_app *app, void *data), void *data);

/* Why the last of these calls that failed did. */
const char *wk_test_error(void);

#endif
