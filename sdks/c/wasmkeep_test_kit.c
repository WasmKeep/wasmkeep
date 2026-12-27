/* The client of `wasmkeep test-kit`: lines of JSON over one socket, which is the kit's input
 * and output, and plain HTTP/1.1 to the app. POSIX. */
#if !defined(_POSIX_C_SOURCE) && !defined(__APPLE__)
#define _POSIX_C_SOURCE 200809L
#endif
#include "wasmkeep_test_kit.h"

#include <arpa/inet.h>
#include <errno.h>
#include <fcntl.h>
#include <netinet/in.h>
#include <spawn.h>
#include <stdarg.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <strings.h>
#include <sys/socket.h>
#include <sys/time.h>
#include <sys/wait.h>
#include <time.h>
#include <unistd.h>

/* A peer that is gone is an error, not a signal. */
#ifndef MSG_NOSIGNAL
#define MSG_NOSIGNAL 0
#endif

extern char **environ;

struct wk_test_app {
  pid_t kit;
  int fd;
  char url[64];
};

#define MISFIT "this SDK and the wasmkeep command do not fit each other: use the same version"

static char why[1024];

const char *wk_test_error(void) { return why; }

static int fail(const char *format, ...) {
  va_list args;
  va_start(args, format);
  vsnprintf(why, sizeof why, format, args);
  va_end(args);
  fprintf(stderr, "test kit: %s\n", why);
  return -1;
}

/* Bytes that grow, always with a 0 behind them. */
typedef struct {
  char *at;
  size_t len, cap;
} text;

static void add(text *t, const char *bytes, size_t n) {
  if (t->len + n + 1 > t->cap) {
    t->cap = (t->len + n + 1) * 2;
    t->at = realloc(t->at, t->cap);
    if (!t->at) abort(); /* a test on a machine without memory */
  }
  if (n) memcpy(t->at + t->len, bytes, n);
  t->len += n;
  t->at[t->len] = 0;
}

static void adds(text *t, const char *s) { add(t, s, strlen(s)); }

static int send_all(int fd, const text *t) {
  for (size_t sent = 0; sent < t->len;) {
    ssize_t n = send(fd, t->at + sent, t->len - sent, MSG_NOSIGNAL);
    if (n < 0 && errno == EINTR) continue;
    if (n <= 0) return -1;
    sent += (size_t)n;
  }
  return 0;
}

static void no_signal(int fd) {
#ifdef SO_NOSIGPIPE
  setsockopt(fd, SOL_SOCKET, SO_NOSIGPIPE, &(int){1}, sizeof(int));
#endif
  fcntl(fd, F_SETFD, FD_CLOEXEC);
}

/* ---- the kit's lines ---- */

/* What follows `"key":` in this JSON, or NULL. A quote inside a string is escaped, so the
 * key's own closing quote is found in no string. */
static const char *value(const char *json, const char *key) {
  char name[32];
  snprintf(name, sizeof name, "\"%s\":", key);
  const char *at = json ? strstr(json, name) : NULL;
  return at ? at + strlen(name) : NULL;
}

/* The string that follows `"key":`, into `out`; false if there is none. */
static int string_of(const char *json, const char *key, char *out, size_t cap) {
  const char *s = value(json, key);
  if (!s || *s++ != '"') return 0;
  size_t n = 0;
  for (; *s && *s != '"'; s++) {
    char c = *s;
    if (c == '\\') {
      c = *++s;
      if (!c) break;
      if (c == 'n') c = '\n';
      if (c == 't') c = '\t';
      if (c == 'u') { /* a control character: the kit writes no other this way */
        for (int i = 0; i < 4 && s[1]; i++) s++;
        c = ' ';
      }
    }
    if (n + 1 < cap) out[n++] = c;
  }
  out[n] = 0;
  return 1;
}

/* The kit's next line, to be freed; NULL once it has ended. */
static char *line(wk_test_app *app) {
  text t = {0};
  char c;
  for (;;) {
    ssize_t n = recv(app->fd, &c, 1, 0);
    if (n < 0 && errno == EINTR) continue;
    if (n <= 0) {
      free(t.at);
      return NULL;
    }
    if (c == '\n') return t.at ? t.at : calloc(1, 1);
    add(&t, &c, 1);
  }
}

/* The answer to one line, to be freed; NULL if it is an error. */
static char *ask(wk_test_app *app, const char *asked) {
  text t = {0};
  adds(&t, asked);
  adds(&t, "\n");
  send_all(app->fd, &t); /* a kit that ended says so in its next line */
  free(t.at);
  char *said = line(app), error[900];
  if (!said) fail("the test kit ended: its log is above");
  if (said && strncmp(said, "{\"error\":", 9) == 0) {
    string_of(said, "error", error, sizeof error);
    fail("%s", error);
    free(said);
    return NULL;
  }
  return said;
}

static int told(wk_test_app *app, const char *asked) {
  char *said = ask(app, asked);
  free(said);
  return said ? 0 : -1;
}

/* The end of its input ends the kit, and its node. */
static int end(wk_test_app *app) {
  int status = 0;
  shutdown(app->fd, SHUT_WR);
  while (waitpid(app->kit, &status, 0) < 0 && errno == EINTR) {}
  close(app->fd);
  free(app);
  return status;
}

static wk_test_app *no_command(const char *program, const char *reason) {
  fail("the test kit needs the wasmkeep command, on PATH or named by WASMKEEP_BIN (here %s): %s", program, reason);
  return NULL;
}

static size_t count(const char *const *list) {
  size_t n = 0;
  while (list && list[n]) n++;
  return n;
}

wk_test_app *wk_test_start(const char *project, const wk_test_options *options) {
  wk_test_options none = {0}, given = options ? *options : none;
  const char *program = getenv("WASMKEEP_BIN");
  if (!program || !*program) program = "wasmkeep";
  size_t values = count(given.values), flags = count(given.serve), n = 0;
  char **argv = calloc(6 + values + flags, sizeof *argv);
  int fds[2];
  if (!argv || socketpair(AF_UNIX, SOCK_STREAM, 0, fds) != 0) {
    free(argv);
    fail("no socket: %s", strerror(errno));
    return NULL;
  }
  text forms = {0}; /* "--value=NAME=VALUE", one behind the other */
  for (size_t i = 0; i < values; i++) {
    adds(&forms, "--value=");
    add(&forms, given.values[i], strlen(given.values[i]) + 1);
  }
  argv[n++] = (char *)program;
  argv[n++] = "test-kit";
  argv[n++] = "--project";
  argv[n++] = (char *)project;
  for (size_t i = 0, at = 0; i < values; i++, at += strlen(forms.at + at) + 1) argv[n++] = forms.at + at;
  argv[n++] = "--";
  for (size_t i = 0; i < flags; i++) argv[n++] = (char *)given.serve[i];
  no_signal(fds[0]);
  no_signal(fds[1]);
  posix_spawn_file_actions_t actions;
  posix_spawn_file_actions_init(&actions);
  posix_spawn_file_actions_adddup2(&actions, fds[1], 0);
  posix_spawn_file_actions_adddup2(&actions, fds[1], 1);
  pid_t kit;
  int wrong = posix_spawnp(&kit, program, &actions, NULL, argv, environ);
  posix_spawn_file_actions_destroy(&actions);
  free(argv);
  free(forms.at);
  close(fds[1]);
  if (wrong) {
    close(fds[0]);
    return no_command(program, strerror(wrong));
  }
  wk_test_app *app = calloc(1, sizeof *app);
  if (!app) abort();
  app->kit = kit;
  app->fd = fds[0];
  char *ready = line(app);
  const char *form = value(ready, "form");
  int fits = form && atoi(form) == 1 && string_of(ready, "url", app->url, sizeof app->url);
  int spoke = ready != NULL;
  free(ready);
  if (fits) return app;
  int status = end(app);
  /* How posix_spawnp may say, only then, that there was nothing to run. */
  if (WIFEXITED(status) && WEXITSTATUS(status) == 127) return no_command(program, "it cannot be run");
  fail("%s", spoke ? MISFIT : "the test kit ended: its log is above");
  return NULL;
}

const char *wk_test_url(const wk_test_app *app) { return app->url; }

int wk_test_end(wk_test_app *app) {
  if (!app) return -1;
  char actor[512] = "", *status = ask(app, "{\"do\":\"status\"}");
  const char *armed = value(status, "armed");
  int missed = armed && *armed == '{' && string_of(armed, "actor", actor, sizeof actor);
  int asked = status != NULL;
  free(status);
  end(app);
  if (missed) return fail("the node was to die at a write of %s, and that actor saved nothing since", actor);
  return asked ? 0 : -1;
}

int wk_with_app(const char *project, const wk_test_options *options,
                int (*test)(wk_test_app *app, void *data), void *data) {
  wk_test_app *app = wk_test_start(project, options);
  if (!app) return -1;
  int wrong = test(app, data);
  if (!wrong) return wk_test_end(app);
  end(app); /* it failed by itself: a death that did not come is not why */
  return wrong;
}

int wk_test_node_dies(wk_test_app *app, wk_test_moment at, const char *actor) {
  text t = {0};
  adds(&t, "{\"do\":\"die\",\"at\":\"");
  adds(&t, at == WK_BEFORE_SAVE ? "before-save" : "after-save");
  adds(&t, "\",\"actor\":\"");
  for (const char *c = actor; *c; c++) {
    char escaped[8];
    snprintf(escaped, sizeof escaped, "\\u%04x", (unsigned char)*c);
    if (*c == '"' || *c == '\\' || (unsigned char)*c < 32) adds(&t, escaped);
    else add(&t, c, 1);
  }
  adds(&t, "\"}");
  int wrong = told(app, t.at);
  free(t.at);
  return wrong;
}

int wk_test_node_dies_now(wk_test_app *app) { return told(app, "{\"do\":\"die\",\"at\":\"now\"}"); }

int wk_test_deaths(wk_test_app *app) {
  char *status = ask(app, "{\"do\":\"status\"}");
  if (!status) return -1;
  int n = 0, depth = 0, quoted = 0;
  /* The objects of this array, and nothing behind it. */
  for (const char *c = value(status, "deaths"); c && *c; c++) {
    if (quoted) {
      if (*c == '\\' && c[1]) c++;
      else if (*c == '"') quoted = 0;
    } else if (*c == '"') quoted = 1;
    else if (*c == '{' && depth == 1) n++, depth++;
    else if (*c == '[' || *c == '{') depth++;
    else if ((*c == ']' || *c == '}') && --depth == 0) break;
  }
  free(status);
  return n;
}

/* ---- HTTP ---- */

const char *wk_test_header(const wk_test_response *r, const char *name, size_t *len) {
  size_t n = strlen(name);
  for (const char *at = r->head; at && *at; at = strchr(at, '\n') ? strchr(at, '\n') + 1 : NULL) {
    if (strncasecmp(at, name, n) != 0 || at[n] != ':') continue;
    at += n + 1;
    at += strspn(at, " \t");
    *len = strcspn(at, "\r\n");
    return at;
  }
  return NULL;
}

void wk_test_response_free(wk_test_response *r) {
  free(r->body);
  free(r->head);
  *r = (wk_test_response){0};
}

/* Takes the chunks' own bytes out of `t`; false if the last one is not there. */
static int unchunk(text *t) {
  size_t from = 0, to = 0;
  for (;;) {
    char *digits = t->at + from, *after;
    unsigned long long n = strtoull(digits, &after, 16);
    char *start = after == digits ? NULL : strstr(after, "\r\n");
    if (!start) return 0;
    from = (size_t)(start - t->at) + 2;
    if (n > t->len - from) return 0;
    if (n == 0) break;
    memmove(t->at + to, t->at + from, (size_t)n);
    to += (size_t)n;
    from += (size_t)n;
    if (t->len - from < 2) return 0;
    from += 2;
  }
  t->len = to;
  t->at[to] = 0;
  return 1;
}

/* The answer in `all`; false if it is not whole. */
static int answer_of(const text *all, wk_test_response *out) {
  const char *blank = all->at ? strstr(all->at, "\r\n\r\n") : NULL;
  if (!blank || strncmp(all->at, "HTTP/1.1 ", 9) != 0) return 0;
  text head = {0}, body = {0};
  add(&head, all->at, (size_t)(blank - all->at) + 2);
  add(&body, blank + 4, all->len - (size_t)(blank + 4 - all->at));
  *out = (wk_test_response){.status = atoi(all->at + 9), .head = head.at};
  size_t n;
  const char *length = wk_test_header(out, "content-length", &n);
  const char *coding = wk_test_header(out, "transfer-encoding", &n);
  int whole = coding ? unchunk(&body) : !length || body.len >= strtoull(length, NULL, 10);
  out->body = body.at;
  out->len = body.len;
  if (!whole) wk_test_response_free(out);
  return whole;
}

/* What is left of a minute that began then, in milliseconds. */
static long left_of(const struct timespec *began) {
  struct timespec now;
  clock_gettime(CLOCK_MONOTONIC, &now);
  return 60000 - (now.tv_sec - began->tv_sec) * 1000 - (now.tv_nsec - began->tv_nsec) / 1000000;
}

int wk_test_send(wk_test_app *app, const wk_test_request *request, wk_test_response *out) {
  const char *host = app->url + strlen("http://"), *method = request->method ? request->method : "GET";
  struct sockaddr_in to = {.sin_family = AF_INET, .sin_addr.s_addr = htonl(INADDR_LOOPBACK)};
  to.sin_port = htons((unsigned short)atoi(strrchr(host, ':') + 1));
  size_t len = request->len || !request->body ? request->len : strlen(request->body);
  char length[48];
  snprintf(length, sizeof length, "Content-Length: %zu\r\n\r\n", len);
  text asked = {0}, all = {0};
  const char *parts[] = {method, " ", request->path, " HTTP/1.1\r\nHost: ", host,
                         "\r\nConnection: close\r\n", request->headers ? request->headers : "", length};
  for (size_t i = 0; i < sizeof parts / sizeof *parts; i++) adds(&asked, parts[i]);
  if (len) add(&asked, request->body, len);
  struct timespec began;
  clock_gettime(CLOCK_MONOTONIC, &began);
  int fd = socket(AF_INET, SOCK_STREAM, 0), whole = 0;
  if (fd >= 0) {
    no_signal(fd);
    setsockopt(fd, SOL_SOCKET, SO_SNDTIMEO, &(struct timeval){.tv_sec = 60}, sizeof(struct timeval));
    if (connect(fd, (struct sockaddr *)&to, sizeof to) == 0 && send_all(fd, &asked) == 0) {
      char some[4096];
      ssize_t n = 1;
      for (long left; n > 0 && (left = left_of(&began)) > 0;) {
        struct timeval wait = {.tv_sec = left / 1000, .tv_usec = left % 1000 * 1000 + 1};
        setsockopt(fd, SOL_SOCKET, SO_RCVTIMEO, &wait, sizeof wait);
        do n = recv(fd, some, sizeof some, 0);
        while (n < 0 && errno == EINTR);
        if (n > 0) add(&all, some, (size_t)n);
      }
      whole = n == 0 && answer_of(&all, out);
    }
    close(fd);
  }
  free(asked.at);
  free(all.at);
  if (!whole) snprintf(why, sizeof why, "no answer to %s %s: it may have happened", method, request->path);
  return whole ? 0 : -1;
}

int wk_test_send_until_answered(wk_test_app *app, const wk_test_request *request, wk_test_response *out) {
  struct timespec began;
  clock_gettime(CLOCK_MONOTONIC, &began);
  while (wk_test_send(app, request, out) != 0) {
    if (left_of(&began) <= 0) return fail("no answer to %s in a minute", request->path);
    nanosleep(&(struct timespec){.tv_nsec = 10000000}, NULL);
  }
  return 0;
}

int wk_test_get(wk_test_app *app, const char *path, wk_test_response *out) {
  return wk_test_send(app, &(wk_test_request){.path = path}, out);
}

int wk_test_get_until_answered(wk_test_app *app, const char *path, wk_test_response *out) {
  return wk_test_send_until_answered(app, &(wk_test_request){.path = path}, out);
}

/* ---- every death ---- */

int wk_every_death(const char *project, const wk_test_options *options,
                   int (*test)(wk_test_app *app, void *data), void *data) {
  wk_test_app *app = wk_test_start(project, options);
  if (!app) return -1;
  int wrong = 0, failed = 0;
  char *said = ask(app, "{\"do\":\"case\"}"), words[900];
  while (said && !wrong) {
    const char *next = value(said, "case"), *deaths = value(said, "deaths");
    if (string_of(said, "says", words, sizeof words) || (failed && string_of(said, "failed", words, sizeof words))) {
      wrong = fail("%s", words);
    } else if (next && *next == '{') {
      free(said);
      failed = test(app, data) != 0;
      said = ask(app, failed ? "{\"do\":\"case\",\"failed\":true}" : "{\"do\":\"case\"}");
    } else {
      /* The end. After a run that failed there is none, and it has a count. */
      if (failed || !deaths || *deaths < '0' || *deaths > '9') wrong = fail(MISFIT);
      else if (atoi(deaths) == 0) wrong = fail("the app saved nothing in this test, so no node died");
      break;
    }
  }
  if (!said) wrong = -1;
  free(said);
  end(app);
  return wrong;
}
