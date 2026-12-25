/* An answer, built up: for the connectors' questions (pg.c, mysql.c, ...). */
#ifndef SAID_H
#define SAID_H

#include <stdarg.h>
#include <stdio.h>
#include <stdlib.h>

#include "wasmkeep.h"

typedef struct said {
  char text[2048];
  size_t len;
} said;

__attribute__((format(printf, 2, 3))) static inline void say(said *s, const char *fmt, ...) {
  va_list args;
  va_start(args, fmt);
  int n = vsnprintf(s->text + s->len, sizeof s->text - s->len, fmt, args);
  va_end(args);
  if (n < 0 || (size_t)n >= sizeof s->text - s->len) abort();
  s->len += (size_t)n;
}

static inline void say_hex(said *s, wk_bytes b) {
  for (size_t i = 0; i < b.len; i++) say(s, "%02x", (unsigned char)b.ptr[i]);
}

static inline const char *yes(bool b) { return b ? "yes" : "no"; }

#endif
