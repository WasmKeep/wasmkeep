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
  if (wk_test_send_until_answered(app, "GET", ORDERS, NULL, NULL, &r) != 0) return "no answer";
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
  if (wk_test_send(app, "POST", ORDERS, headers, body, &r) != 0) return 0;
  int status = r.status;
  wk_test_response_free(&r);
  return status;
}

static int post_until_answered(wk_test_app *app, const char *headers) {
  wk_test_response r;
  if (wk_test_send_until_answered(app, "POST", ORDERS, headers, "tea", &r) != 0) return 0;
  size_t n = 0;
  const char *type = wk_test_header(&r, "Content-Type", &n);
  if (!type || n < 10 || strncmp(type, "text/plain", 10) != 0) failures++;
  int status = r.status;
  wk_test_response_free(&r);
  return status;
}

static void an_order_sent_again(void) {
  wk_test_app *app = wk_test_start(PROJECT, NULL);
  if (!app) {
    failures++;
    return;
  }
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
  if (wk_test_end(app) != 0) failures++;
  is("an order sent again");
}

static void a_death_that_does_not_come(void) {
  const char *values[] = {"A=x=y", NULL}, *serve[] = {"--no-alarms", NULL};
  wk_test_app *app = wk_test_start(PROJECT, &(wk_test_options){.values = values, .serve = serve});
  if (!app) {
    failures++;
    return;
  }
  if (wk_test_node_dies(app, WK_AFTER_SAVE, "x/y") != 0) {
    const char *in = strstr(wk_test_error(), " in ");
    note("refused: %.*s", in ? (int)(in - wk_test_error()) : 0, wk_test_error());
  }
  wk_test_node_dies(app, WK_AFTER_SAVE, "orders/other");
  note("sent: %d", post_until_answered(app, NULL));
  if (wk_test_end(app) != 0) note("fails: %s", wk_test_error());
  is("a death that does not come");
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
  if (!before[0]) {
    printf("test kit: WASMKEEP_BIN names no wasmkeep: the rest is skipped\n");
    return failures != 0;
  }
  setenv("WASMKEEP_BIN", before, 1);

  an_order_sent_again();
  a_death_that_does_not_come();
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
