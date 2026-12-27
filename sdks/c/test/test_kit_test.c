/* The test kit against examples/orders, where WASMKEEP_BIN names a wasmkeep command: what
 * every SDK's kit is asked, with one list of what comes of it (sdks/test-kit-story.txt). Run
 * with sdks/c/test/run.sh. */
#include <stdarg.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#include "wasmkeep_test_kit.h"

#define PROJECT "../../../examples/orders"
#define ORDERS "/actor/orders/main"
#define KEY "idempotency-key: k1\r\n"

static char told[4096], last[1024];
static int failures;

/* One line of what came; the same again is noted once. */
static void note(const char *format, ...) {
  char now[1024];
  va_list args;
  va_start(args, format);
  vsnprintf(now, sizeof now, format, args);
  va_end(args);
  if (strcmp(now, last) == 0) return;
  strcpy(last, now);
  strncat(told, now, sizeof told - strlen(told) - 1);
  strncat(told, "\n", sizeof told - strlen(told) - 1);
}

/* What was noted is this part of the file. */
static void is(const char *name) {
  static char file[16384];
  FILE *f = fopen("../../test-kit-story.txt", "r");
  file[f ? fread(file, 1, sizeof file - 1, f) : 0] = 0;
  if (f) fclose(f);
  char head[128];
  snprintf(head, sizeof head, "\n[%s]\n", name);
  char *part = strstr(file, head), *stop = part ? strstr(part + strlen(head), "\n\n") : NULL;
  if (stop) stop[1] = 0;
  if (!part || strcmp(part + strlen(head), told) != 0) {
    failures++;
    fprintf(stderr, "%s: it came to\n%snot to\n%s", name, told, part ? part + strlen(head) : "(no such part)\n");
  }
  told[0] = last[0] = 0;
}

/* The orders, with `,` between them. */
static const char *orders(wk_test_app *app) {
  static char all[256];
  wk_test_response r;
  if (wk_test_get_until_answered(app, ORDERS, &r) != 0) return "no answer";
  snprintf(all, sizeof all, "%s", r.body);
  wk_test_response_free(&r);
  for (char *c = all; *c; c++) {
    if (*c == '\n') *c = c[1] ? ',' : 0;
  }
  return all;
}

/* The status of a POST, 0 without an answer. */
static int post(wk_test_app *app, const char *headers, const char *body) {
  wk_test_response r;
  if (wk_test_send(app, &(wk_test_request){"POST", ORDERS, headers, body, 0}, &r) != 0) return 0;
  int status = r.status;
  wk_test_response_free(&r);
  return status;
}

static int post_until_answered(wk_test_app *app, const char *headers) {
  wk_test_response r;
  if (wk_test_send_until_answered(app, &(wk_test_request){"POST", ORDERS, headers, "tea", 0}, &r) != 0) return 0;
  size_t n = 0;
  const char *type = wk_test_header(&r, "Content-Type", &n);
  if (!type || n < 10 || strncmp(type, "text/plain", 10) != 0) failures++;
  int status = r.status;
  wk_test_response_free(&r);
  return status;
}

static int an_order_sent_again(wk_test_app *app, void *data) {
  (void)data;
  wk_test_node_dies(app, WK_AFTER_SAVE, "orders/main");
  note("after-save: %s", post(app, KEY, "tea") ? "an answer" : "no answer");
  note("orders: %s", orders(app));
  note("sent again: %d", post(app, KEY, "tea"));
  note("orders: %s", orders(app));
  wk_test_node_dies(app, WK_BEFORE_SAVE, "orders/main");
  note("before-save: %s", post(app, NULL, "milk") ? "an answer" : "no answer");
  note("orders: %s", orders(app));
  wk_test_node_dies_now(app);
  note("deaths: %d", wk_test_deaths(app));
  return 0;
}

static int a_death_that_does_not_come(wk_test_app *app, void *data) {
  (void)data;
  if (wk_test_node_dies(app, WK_AFTER_SAVE, "x/y") != 0) {
    const char *in = strstr(wk_test_error(), " in ");
    note("refused: %.*s", in ? (int)(in - wk_test_error()) : 0, wk_test_error());
  }
  wk_test_node_dies(app, WK_AFTER_SAVE, "orders/other");
  note("sent: %d", post_until_answered(app, NULL));
  return 0;
}

static int answers_that_are_not_whole(wk_test_app *app, void *data) {
  (void)data;
  wk_test_response r;
  const char *paths[] = {"/refused", "/cut"};
  for (int i = 0; i < 2; i++) {
    int once = wk_test_get(app, paths[i], &r);
    note("%s, once: %s", paths[i] + 1, once ? "no answer" : r.body);
    if (!once) wk_test_response_free(&r);
    if (wk_test_get_until_answered(app, paths[i], &r) != 0) return 1;
    note("%s, until answered: %.*s", paths[i] + 1, (int)strcspn(r.body, "\n"), r.body);
    wk_test_response_free(&r);
  }
  if (wk_test_send(app, &(wk_test_request){"POST", "/echo", NULL, "\0\xff" "A", 3}, &r) != 0) return 1;
  if (r.len != 3) return 1;
  note("echo: %02x%02x%02x", r.body[0] & 255, r.body[1] & 255, r.body[2] & 255);
  wk_test_response_free(&r);
  note("deaths: %d", wk_test_deaths(app));
  return 0;
}

static int a_forgotten_step(wk_test_app *app, void *data) {
  (void)data;
  return wk_test_node_dies(app, WK_AFTER_SAVE, "orders/main");
}

static int one_that_fails(wk_test_app *app, void *data) {
  (void)app, (void)data;
  return 1;
}

typedef struct {
  const char *key;
  int died;
} order;

static int one_order(wk_test_app *app, void *data) {
  order *o = data;
  post_until_answered(app, o->key);
  const char *all = orders(app);
  int died = wk_test_deaths(app);
  note("%s death: %s", died > o->died ? "a" : "no", all);
  o->died = died;
  return strcmp(all, "tea") != 0;
}

static int nothing(wk_test_app *app, void *data) {
  (void)app, (void)data;
  return 0;
}

static int more_each_time(wk_test_app *app, void *data) {
  int runs = ++*(int *)data;
  for (int i = 0; i < runs; i++) post_until_answered(app, NULL);
  return 0;
}

int main(void) {
  char before[1024] = "";
  if (getenv("WASMKEEP_BIN")) snprintf(before, sizeof before, "%s", getenv("WASMKEEP_BIN"));
  setenv("WASMKEEP_BIN", "/nowhere/wasmkeep", 1);
  if (!wk_test_start(PROJECT, NULL)) {
    const char *here = strstr(wk_test_error(), " (here");
    note("fails: %.*s", here ? (int)(here - wk_test_error()) : 0, wk_test_error());
  }
  is("without the command");

  setenv("WASMKEEP_BIN", "../../test-kit-fake.py", 1);
  const char *values[] = {"A=x=y", "B=", NULL}, *serve[] = {"--no-alarms", NULL};
  const wk_test_options given = {.values = values, .serve = serve};
  if (wk_with_app("plain", &given, answers_that_are_not_whole, NULL) != 0) failures++;
  is("an answer that does not come whole (plain)");
  if (wk_with_app("plain", NULL, a_forgotten_step, NULL) != 0) note("fails: %s", wk_test_error());
  is("a forgotten last step (plain)");
  if (wk_with_app("gone", NULL, nothing, NULL) != 0) note("fails: %s", wk_test_error());
  is("a kit that cannot be asked (gone)");
  if (wk_every_death("no-count", NULL, nothing, NULL) != 0) note("fails: %s", wk_test_error());
  is("every death, without a count (no-count)");
  if (wk_every_death("plain", NULL, one_that_fails, NULL) != 0) note("fails: %s", wk_test_error());
  is("every death, no word on a failure (plain)");
  if (!before[0]) {
    printf("test kit: WASMKEEP_BIN names no wasmkeep: the rest is skipped\n");
    return failures != 0;
  }
  setenv("WASMKEEP_BIN", before, 1);

  if (wk_with_app(PROJECT, NULL, an_order_sent_again, NULL) != 0) failures++;
  is("an order sent again");
  values[1] = NULL;
  if (wk_with_app(PROJECT, &given, a_death_that_does_not_come, NULL) != 0) note("fails: %s", wk_test_error());
  is("a death that does not come");
  note(wk_every_death(PROJECT, NULL, one_order, &(order){.key = KEY}) == 0 ? "passes" : "fails");
  is("every death, with a key");
  note(wk_every_death(PROJECT, NULL, one_order, &(order){0}) == 0 ? "passes" : "fails");
  is("every death, without a key");
  note("%s", wk_test_error());
  is("where it was");
  if (wk_every_death(PROJECT, NULL, nothing, NULL) != 0) note("fails: %s", wk_test_error());
  is("every death, nothing saved");
  if (wk_every_death(PROJECT, NULL, more_each_time, &(int){0}) != 0) note("fails: %s", wk_test_error());
  is("every death, otherwise each time");
  printf("test kit: %s\n", failures ? "FAILED" : "all as sdks/test-kit-story.txt has it");
  return failures != 0;
}
