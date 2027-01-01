/* The client of a database kept by one actor (ADR 0029): the Rust SDK's
 * db::Client, over wk_call_with_headers. See wasmkeep_db.h. */
#include "wasmkeep_db.h"

#include <math.h>
#include <stdio.h>
#include <stdlib.h>

#include "wasmkeep_wire.h"

/* ------------------------------------------------------------- writing */

static void put(wk_writer *w, const void *p, size_t n) {
  wk_reserve(w, n);
  if (n) memcpy(w->ptr + w->len, p, n);
  w->len += n;
}
static void puts_(wk_writer *w, const char *s) { put(w, s, strlen(s)); }

/* As JSON.stringify writes it. */
static void put_string(wk_writer *w, const char *s, size_t n) {
  puts_(w, "\"");
  size_t from = 0;
  for (size_t i = 0; i < n; i++) {
    unsigned char c = (unsigned char)s[i];
    if (c >= 0x20 && c != '"' && c != '\\') continue;
    put(w, s + from, i - from);
    from = i + 1;
    const char *plain = "\b\f\n\r\t\"\\", *at = c ? strchr(plain, c) : NULL;
    char escape[8];
    if (at) snprintf(escape, sizeof escape, "\\%c", "bfnrt\"\\"[at - plain]);
    else snprintf(escape, sizeof escape, "\\u%04x", c);
    puts_(w, escape);
  }
  put(w, s + from, n - from);
  puts_(w, "\"");
}

/* The next decimal above `digits`, of the same length ("199" to "200"); false
 * if there is none. */
static bool next_up(char *digits) {
  for (size_t i = strlen(digits); i-- > 0;) {
    if (digits[i] != '9') {
      digits[i]++;
      return true;
    }
    digits[i] = '0';
  }
  return false;
}

static double read_back(const char *digits, int exponent) {
  char text[40];
  snprintf(text, sizeof text, "%c.%se%d", digits[0], digits + 1, exponent);
  return strtod(text, NULL);
}

/* The shortest digits that read back as v (over 0, finite), first digit times
 * 10^*exponent, as JavaScript picks them: of those as short, the nearest. */
static void shortest(double v, char digits[20], int *exponent) {
  int binary;
  bool power_of_two = frexp(v, &binary) == 0.5;
  /* Up to 15 digits always survive a normal double, so one that needs fewer has
   * zeros after them. */
  for (int n = isnormal(v) ? 15 : 1; n <= 17; n++) {
    char text[40];
    snprintf(text, sizeof text, "%.*e", n - 1, v);
    size_t at = 0;
    const char *p = text;
    for (; *p != 'e'; p++)
      if (*p != '.') digits[at++] = *p;
    digits[at] = 0;
    *exponent = atoi(p + 1);
    if (read_back(digits, *exponent) == v) break;
    /* The double below a power of two is half as far as the one above, so the
     * nearest digits may read back as that one, and the next ones up as v. */
    char up[20];
    memcpy(up, digits, at + 1);
    if (power_of_two && next_up(up) && read_back(up, *exponent) == v) {
      memcpy(digits, up, at + 1);
      break;
    }
  }
  for (size_t n = strlen(digits); n > 1 && digits[n - 1] == '0';) digits[--n] = 0;
}

/* As JavaScript's String writes it, and -0 as `-0`. */
static void put_real(wk_writer *w, double v) {
  if (isnan(v)) {
    puts_(w, "NaN");
    return;
  }
  if (signbit(v)) puts_(w, "-");
  v = fabs(v);
  if (isinf(v) || v == 0) {
    puts_(w, v == 0 ? "0" : "Infinity");
    return;
  }
  static const char zeros[] = "00000000000000000000";
  char digits[20], exponent[16];
  int e;
  shortest(v, digits, &e);
  int n = (int)strlen(digits), point = e + 1;
  if (n <= point && point <= 21) {
    puts_(w, digits);
    put(w, zeros, (size_t)(point - n));
  } else if (0 < point && point <= 21) {
    put(w, digits, (size_t)point);
    puts_(w, ".");
    puts_(w, digits + point);
  } else if (-6 < point && point <= 0) {
    puts_(w, "0.");
    put(w, zeros, (size_t)-point);
    puts_(w, digits);
  } else {
    put(w, digits, 1);
    if (n > 1) puts_(w, ".");
    puts_(w, digits + 1);
    snprintf(exponent, sizeof exponent, "e%+d", e);
    puts_(w, exponent);
  }
}

static void put_param(wk_writer *w, const wk_value *v) {
  char integer[24];
  switch (v->type) {
    case WK_NULL: puts_(w, "null"); break;
    case WK_INTEGER:
      snprintf(integer, sizeof integer, "%lld", (long long)v->as.integer);
      puts_(w, "{\"integer\":\"");
      puts_(w, integer);
      puts_(w, "\"}");
      break;
    case WK_REAL:
      puts_(w, "{\"real\":\"");
      put_real(w, v->as.real);
      puts_(w, "\"}");
      break;
    case WK_TEXT: put_string(w, v->as.bytes.ptr, v->as.bytes.len); break;
    case WK_BLOB:
      puts_(w, "{\"blob\":\"");
      wk_reserve(w, 2 * v->as.bytes.len + 1);
      wk_hex((char *)w->ptr + w->len, v->as.bytes.ptr, v->as.bytes.len);
      w->len += 2 * v->as.bytes.len;
      puts_(w, "\"}");
      break;
  }
}

void wk_db_encode_request(wk_writer *w, const wk_db_statement *statements, size_t count) {
  puts_(w, "{\"statements\":[");
  for (size_t i = 0; i < count; i++) {
    const wk_db_statement *s = &statements[i];
    puts_(w, i ? ",{\"sql\":" : "{\"sql\":");
    put_string(w, s->sql, strlen(s->sql));
    puts_(w, ",\"params\":[");
    for (size_t j = 0; j < s->param_count; j++) {
      if (j) puts_(w, ",");
      put_param(w, &s->params[j]);
    }
    puts_(w, s->rows ? "],\"rows\":true}" : "],\"rows\":false}");
  }
  puts_(w, "]}");
}

/* ------------------------------------------------------------- reading */

/* How deep arrays and objects may nest: the protocol needs four. */
enum { MAX_DEPTH = 16 };

typedef enum node_type { NODE_NULL, NODE_BOOL, NODE_NUMBER, NODE_STRING, NODE_ARRAY, NODE_OBJECT } node_type;

/* A JSON value. What an array or an object holds follows it, up to `end`; an
 * object's keys and values take turns. A string is decoded where it stood in
 * the text, and ends with a NUL. */
typedef struct node {
  node_type type;
  size_t end;
  union {
    double number;
    wk_bytes string;
  } as;
} node;

typedef struct tree {
  char *p; /* what is left of the text, which ends with a NUL */
  node *at;
  size_t count, cap;
  bool no_room; /* an allocation failed: not that the text is malformed */
} tree;

/* p, and that there was room for it. */
static void *room(tree *t, void *p) {
  if (!p) t->no_room = true;
  return p;
}

/* The new value, until the next one is added; NULL without room for it. */
static node *add(tree *t, node_type type) {
  if (t->count == t->cap) {
    size_t cap = t->cap ? 2 * t->cap : 64;
    node *more = room(t, realloc(t->at, cap * sizeof *t->at));
    if (!more) return NULL;
    t->at = more;
    t->cap = cap;
  }
  memset(&t->at[t->count], 0, sizeof *t->at);
  t->at[t->count].type = type;
  t->at[t->count].end = t->count + 1;
  return &t->at[t->count++];
}

static void skip_space(tree *t) { t->p += strspn(t->p, " \t\n\r"); }

static bool eat(tree *t, const char *word) {
  size_t n = strlen(word);
  if (strncmp(t->p, word, n) != 0) return false;
  t->p += n;
  return true;
}

static int hex_digit(char c) {
  if (c >= '0' && c <= '9') return c - '0';
  if (c >= 'a' && c <= 'f') return c - 'a' + 10;
  if (c >= 'A' && c <= 'F') return c - 'A' + 10;
  return -1;
}

static long hex4(tree *t) {
  long v = 0;
  for (int i = 0; i < 4; i++) {
    int d = hex_digit(t->p[i]);
    if (d < 0) return -1;
    v = 16 * v + d;
  }
  t->p += 4;
  return v;
}

/* The character of an escape, past its backslash; negative if it is not one, or
 * is half of a surrogate pair. */
static long escape(tree *t) {
  static const char names[] = "\"\\/bfnrt", chars[] = "\"\\/\b\f\n\r\t";
  char c = *t->p;
  const char *at = c ? strchr(names, c) : NULL;
  if (at) {
    t->p++;
    return chars[at - names];
  }
  if (!eat(t, "u")) return -1;
  long v = hex4(t);
  if (v >= 0xd800 && v < 0xdc00) {
    if (!eat(t, "\\u")) return -1;
    long low = hex4(t);
    return low < 0xdc00 || low > 0xdfff ? -1 : 0x10000 + ((v - 0xd800) << 10) + (low - 0xdc00);
  }
  return v >= 0xdc00 && v <= 0xdfff ? -1 : v;
}

static bool read_string(tree *t) {
  if (!eat(t, "\"")) return false;
  char *start = t->p, *out = start;
  while (*t->p != '"') {
    if ((unsigned char)*t->p < 0x20) return false; /* and the end of the text */
    if (*t->p != '\\') {
      *out++ = *t->p++;
      continue;
    }
    t->p++;
    long c = escape(t);
    if (c < 0) return false;
    /* No longer than the escape it stands for. */
    if (c < 0x80) *out++ = (char)c;
    else if (c < 0x800) *out++ = (char)(0xc0 | c >> 6), *out++ = (char)(0x80 | (c & 0x3f));
    else if (c < 0x10000)
      *out++ = (char)(0xe0 | c >> 12), *out++ = (char)(0x80 | (c >> 6 & 0x3f)), *out++ = (char)(0x80 | (c & 0x3f));
    else
      *out++ = (char)(0xf0 | c >> 18), *out++ = (char)(0x80 | (c >> 12 & 0x3f)),
      *out++ = (char)(0x80 | (c >> 6 & 0x3f)), *out++ = (char)(0x80 | (c & 0x3f));
  }
  t->p++;
  *out = 0;
  node *n = add(t, NODE_STRING);
  if (n) n->as.string = wk_bytes_of(start, (size_t)(out - start));
  return n != NULL;
}

static size_t digits_of(const char *s) { return strspn(s, "0123456789"); }

/* The length of the exponent at s: 0 if there is none, or it has no digits. */
static size_t exponent_of(const char *s) {
  if (*s != 'e' && *s != 'E') return 0;
  size_t sign = s[1] == '+' || s[1] == '-';
  size_t n = digits_of(s + 1 + sign);
  return n ? 1 + sign + n : 0;
}

static bool read_number(tree *t) {
  char *start = t->p;
  if (*t->p == '-') t->p++;
  size_t whole = digits_of(t->p);
  if (!whole || (whole > 1 && *t->p == '0')) return false;
  t->p += whole;
  if (*t->p == '.') {
    size_t fraction = digits_of(t->p + 1);
    if (!fraction) return false;
    t->p += 1 + fraction;
  }
  t->p += exponent_of(t->p);
  char *end;
  double v = strtod(start, &end);
  if (end != t->p) return false; /* 0x10 */
  node *n = add(t, NODE_NUMBER);
  if (n) n->as.number = v;
  return n != NULL;
}

static bool read_value(tree *t, int depth) {
  skip_space(t);
  char open = *t->p;
  if (open == '"') return read_string(t);
  if (open == '-' || (open >= '0' && open <= '9')) return read_number(t);
  if (eat(t, "null")) return add(t, NODE_NULL) != NULL;
  if (eat(t, "true") || eat(t, "false")) return add(t, NODE_BOOL) != NULL;
  if ((open != '[' && open != '{') || depth == MAX_DEPTH) return false;
  t->p++;
  size_t self = t->count;
  if (!add(t, open == '[' ? NODE_ARRAY : NODE_OBJECT)) return false;
  const char *close = open == '[' ? "]" : "}";
  for (bool first = true; skip_space(t), !eat(t, close); first = false) {
    if (!first && !eat(t, ",")) return false;
    if (open == '{') {
      skip_space(t);
      if (!read_string(t)) return false;
      skip_space(t);
      if (!eat(t, ":")) return false;
    }
    if (!read_value(t, depth + 1)) return false;
  }
  t->at[self].end = t->count;
  return true;
}

/* The whole of `text` (which it overwrites, and which ends with a NUL at len)
 * as JSON; false if it is not. */
static bool read_tree(tree *t, char *text, size_t len) {
  memset(t, 0, sizeof *t);
  t->p = text;
  if (!wk_utf8_valid(text, len) || !read_value(t, 0)) return false;
  skip_space(t);
  return t->p == text + len;
}

static bool is(wk_bytes s, const char *word) { return s.len == strlen(word) && memcmp(s.ptr, word, s.len) == 0; }

/* The members of the object at `i`, one for each of the `n` keys (NULL if it
 * has none; the last of a repeated key); false if it is not an object, or has
 * another key. */
static bool members(const tree *t, size_t i, const char *const *keys, size_t n, const node **out) {
  for (size_t k = 0; k < n; k++) out[k] = NULL;
  if (t->at[i].type != NODE_OBJECT) return false;
  for (size_t at = i + 1; at < t->at[i].end;) {
    size_t k = 0;
    while (k < n && !is(t->at[at].as.string, keys[k])) k++;
    if (k == n) return false;
    out[k] = &t->at[at + 1];
    at = t->at[at + 1].end;
  }
  return true;
}

static size_t index_of(const tree *t, const node *n) { return (size_t)(n - t->at); }

/* How many values the array has. */
static size_t length(const tree *t, const node *array) {
  size_t n = 0;
  for (size_t i = index_of(t, array) + 1; i < array->end; i = t->at[i].end) n++;
  return n;
}

/* A whole number from 0 to 2^53 - 1. */
static bool count_of(const node *n, uint64_t *out) {
  if (!n || n->type != NODE_NUMBER || !(n->as.number >= 0 && n->as.number <= 9007199254740991.0)) return false;
  *out = (uint64_t)n->as.number;
  return (double)*out == n->as.number;
}

static bool integer_of(wk_bytes s, int64_t *out) {
  bool negative = s.len && s.ptr[0] == '-';
  const char *p = s.ptr + negative;
  size_t n = s.len - negative;
  if (!n || n > 19 || digits_of(p) != n || (p[0] == '0' && (n > 1 || negative))) return false;
  uint64_t v = strtoull(p, NULL, 10), most = (uint64_t)INT64_MAX + negative;
  if (v > most) return false;
  *out = negative ? (int64_t)(0 - v) : (int64_t)v;
  return true;
}

/* A decimal number with a point anywhere; strtod alone would take 0x10, inf, a
 * space or a + before it too. */
static bool real_of(wk_bytes s, double *out) {
  if (is(s, "NaN")) return *out = NAN, true;
  if (is(s, "Infinity")) return *out = INFINITY, true;
  if (is(s, "-Infinity")) return *out = -INFINITY, true;
  const char *p = s.ptr + (*s.ptr == '-');
  size_t whole = digits_of(p), fraction = 0;
  p += whole;
  if (*p == '.') {
    fraction = digits_of(p + 1);
    p += 1 + fraction;
  }
  p += exponent_of(p);
  if (whole + fraction == 0 || p != s.ptr + s.len) return false;
  *out = strtod(s.ptr, NULL);
  return true;
}

/* Hex into its bytes, where it stands. */
static bool blob_of(wk_bytes *s) {
  char *p = (char *)s->ptr;
  if (s->len % 2) return false;
  for (size_t i = 0; i < s->len / 2; i++) {
    int high = hex_digit(p[2 * i]), low = hex_digit(p[2 * i + 1]);
    if (high < 0 || low < 0) return false;
    p[i] = (char)(high * 16 + low);
  }
  s->len /= 2;
  return true;
}

static bool value_of(const tree *t, size_t i, wk_value *out) {
  const node *n = &t->at[i];
  *out = wk_null();
  if (n->type == NODE_NULL) return true;
  if (n->type == NODE_STRING) return *out = wk_text_n(n->as.string.ptr, n->as.string.len), true;
  static const char *const tags[] = {"integer", "real", "blob"};
  const node *tagged[3];
  if (!members(t, i, tags, 3, tagged)) return false;
  int tag = tagged[0] ? 0 : tagged[1] ? 1 : 2;
  if (!tagged[tag] || tagged[tag]->type != NODE_STRING) return false;
  for (int other = tag + 1; other < 3; other++)
    if (tagged[other]) return false;
  wk_bytes s = tagged[tag]->as.string;
  if (tag == 0) return out->type = WK_INTEGER, integer_of(s, &out->as.integer);
  if (tag == 1) return out->type = WK_REAL, real_of(s, &out->as.real);
  if (!blob_of(&s)) return false;
  *out = wk_blob(s.ptr, s.len);
  return true;
}

/* ---------------------------------------------------------------- rows */

/* The text of an answer, which the rows of all its statements point into. */
typedef struct text {
  size_t holders;
  char chars[];
} text;

typedef struct raw_rows {
  text *text;
  wk_bytes *names;
  wk_value *cells; /* row after row */
} raw_rows;

static void text_drop(text *t) {
  if (--t->holders == 0) free(t);
}

void wk_db_rows_free(wk_db_rows *rows) {
  raw_rows *raw = rows->raw_;
  if (raw) {
    text_drop(raw->text);
    free(raw->names);
    free(raw->cells);
    free(raw);
  }
  memset(rows, 0, sizeof *rows);
}

wk_value wk_db_get(const wk_db_rows *rows, size_t row, size_t column) {
  const raw_rows *raw = rows->raw_;
  return raw && row < rows->count && column < rows->columns ? raw->cells[row * rows->columns + column] : wk_null();
}

wk_bytes wk_db_column_name(const wk_db_rows *rows, size_t column) {
  const raw_rows *raw = rows->raw_;
  return raw && column < rows->columns ? raw->names[column] : wk_bytes_of("", 0);
}

long wk_db_column(const wk_db_rows *rows, const char *name) {
  for (size_t i = 0; i < rows->columns; i++)
    if (is(wk_db_column_name(rows, i), name)) return (long)i;
  return -1;
}

void wk_db_outcomes_free(wk_db_outcome *out, size_t count) {
  for (size_t i = 0; i < count; i++) {
    wk_db_rows_free(&out[i].rows);
    memset(&out[i], 0, sizeof out[i]);
  }
}

static bool rows_of(tree *t, size_t i, text *text, wk_db_rows *out) {
  static const char *const keys[] = {"columns", "rows"};
  const node *m[2];
  if (!members(t, i, keys, 2, m) || !m[0] || !m[1] || m[0]->type != NODE_ARRAY || m[1]->type != NODE_ARRAY)
    return false;
  size_t columns = length(t, m[0]), count = length(t, m[1]);
  /* First: their product is then no more than the values in the text. */
  for (size_t at = index_of(t, m[1]) + 1; at < m[1]->end; at = t->at[at].end)
    if (t->at[at].type != NODE_ARRAY || length(t, &t->at[at]) != columns) return false;
  raw_rows *raw = room(t, calloc(1, sizeof *raw));
  if (!raw) return false;
  raw->text = text;
  text->holders++;
  out->raw_ = raw;
  out->columns = columns;
  out->count = count;
  raw->names = room(t, calloc(columns + 1, sizeof *raw->names));
  raw->cells = room(t, calloc(columns * count + 1, sizeof *raw->cells));
  if (!raw->names || !raw->cells) return false;
  size_t at = index_of(t, m[0]) + 1;
  for (size_t c = 0; c < columns; c++, at++) {
    if (t->at[at].type != NODE_STRING) return false;
    raw->names[c] = t->at[at].as.string;
  }
  wk_value *cell = raw->cells;
  for (at = index_of(t, m[1]) + 1; at < m[1]->end; at = t->at[at].end)
    for (size_t v = at + 1; v < t->at[at].end; v = t->at[v].end)
      if (!value_of(t, v, cell++)) return false;
  return true;
}

static bool outcome_of(tree *t, size_t i, bool rows, text *text, wk_db_outcome *out) {
  static const char *const keys[] = {"changes"};
  const node *changes;
  out->has_rows = rows;
  if (rows) return rows_of(t, i, text, &out->rows);
  return members(t, i, keys, 1, &changes) && count_of(changes, &out->changed);
}

/* -------------------------------------------------------------- errors */

static void set(wk_db_error *err, wk_db_error_kind kind, uint16_t status, const char *before, wk_bytes message) {
  err->kind = kind;
  err->status = status;
  int n = snprintf(err->message, sizeof err->message, "%s", before);
  size_t room = sizeof err->message - 1 - (size_t)n;
  if (message.len > room) {
    /* Cut between two characters. */
    message.len = room;
    while (message.len && ((unsigned char)message.ptr[message.len] & 0xc0) == 0x80) message.len--;
  }
  if (message.len) memcpy(err->message + n, message.ptr, message.len);
  err->message[(size_t)n + message.len] = 0;
}

static void refused(wk_db_error *err, uint16_t status, wk_bytes message) {
  char before[40];
  snprintf(before, sizeof before, "database answered %u: ", (unsigned)status);
  set(err, WK_DB_REFUSED, status, before, message);
}

/* A 200 that cannot be read. It says that the statements ran, so it is no
 * refusal. */
static void bad_reply(wk_db_error *err) {
  set(err, WK_DB_CALL, 0, "", wk_str("database answered 200: malformed reply from database"));
}

/* An error of the protocol; false if the answer is not one. */
static bool error_of(const tree *t, uint16_t status, wk_db_error *err) {
  static const char *const keys[] = {"error", "kind", "statement", "message"};
  static const char *const kinds[] = {"syntax",         "constraint",  "bind",    "multiple-statements",
                                      "quota-exceeded", "not-allowed", "internal"};
  const node *m[4];
  if (!members(t, 0, keys, 4, m) || !m[0] || m[0]->type != NODE_STRING || !m[3] || m[3]->type != NODE_STRING)
    return false;
  uint64_t statement = 0;
  if (m[2] && (!count_of(m[2], &statement) || statement > INT32_MAX)) return false;
  wk_bytes code = m[0]->as.string, message = m[3]->as.string;
  char before[64];
  if (is(code, "sql")) {
    size_t k = 0, n = sizeof kinds / sizeof *kinds;
    while (k < n && !(m[1] && m[1]->type == NODE_STRING && is(m[1]->as.string, kinds[k]))) k++;
    if (k == n) return false;
    if (m[2]) snprintf(before, sizeof before, "statement %u: %s error: ", (unsigned)statement, kinds[k]);
    else snprintf(before, sizeof before, "transaction: %s error: ", kinds[k]);
    set(err, WK_DB_SQL, 0, before, message);
    err->sql_kind = kinds[k];
    if (m[2]) err->statement = (int)statement;
  } else if (is(code, "not-allowed")) {
    if (!m[2]) return false;
    snprintf(before, sizeof before, "statement %u: ", (unsigned)statement);
    set(err, WK_DB_NOT_ALLOWED, 0, before, message);
    err->statement = (int)statement;
  } else if (is(code, "too-large")) {
    set(err, WK_DB_TOO_LARGE, 0, "too large: ", message);
  } else if (is(code, "unknown-outcome")) {
    set(err, WK_DB_CALL, 0, "", message);
  } else {
    refused(err, status, message);
  }
  return true;
}

bool wk_db_decode_reply(uint16_t status, wk_bytes body, const wk_db_statement *statements, size_t count,
                        wk_db_outcome *out, wk_db_error *err) {
  if (count) memset(out, 0, count * sizeof *out);
  /* Not WK_DB_TOO_LARGE, which says that nothing was kept: the database
   * answered, so a write was. */
  static const char NO_ROOM[] = "no memory left for the database's answer: a write has been kept";
  text *copy = malloc(sizeof *copy + body.len + 1);
  if (!copy) {
    set(err, WK_DB_CALL, 0, "", wk_str(NO_ROOM));
    return false;
  }
  copy->holders = 1;
  if (body.len) memcpy(copy->chars, body.ptr, body.len);
  copy->chars[body.len] = 0;
  tree t;
  bool valid = read_tree(&t, copy->chars, body.len), ok = false;
  if (status != 200) {
    if (!valid || !error_of(&t, status, err)) {
      char said[1300]; /* 400 bytes, each perhaps a U+FFFD */
      wk_bytes trimmed = wk_trimmed(body);
      wk_lossy(said, sizeof said, trimmed.ptr, trimmed.len);
      refused(err, status, wk_str(said));
    }
  } else {
    static const char *const keys[] = {"results"};
    const node *results;
    ok = valid && members(&t, 0, keys, 1, &results) && results && results->type == NODE_ARRAY &&
         length(&t, results) == count;
    size_t at = ok ? index_of(&t, results) + 1 : 0;
    for (size_t i = 0; ok && i < count; i++, at = t.at[at].end) ok = outcome_of(&t, at, statements[i].rows, copy, &out[i]);
    if (!ok) {
      wk_db_outcomes_free(out, count);
      if (t.no_room) set(err, WK_DB_CALL, 0, "", wk_str(NO_ROOM));
      else bad_reply(err);
    }
  }
  free(t.at);
  text_drop(copy);
  return ok;
}

/* -------------------------------------------------------------- client */

wk_db wk_db_client(const char *address) {
  wk_db db = {.address = address};
  return db;
}

/* `err`, or `unread` without one, as it is before anything has failed. */
static wk_db_error *fresh(wk_db_error *err, wk_db_error *unread) {
  if (!err) err = unread;
  memset(err, 0, sizeof *err);
  err->sql_kind = "";
  err->statement = -1;
  return err;
}

/* False: no answer, as err says. */
static bool post(const wk_db *db, const char *path, const wk_writer *w, wk_call_response *r, wk_db_error *err) {
  static const wk_header headers[] = {{"content-type", "application/json"}};
  char failure[512];
  bool ok = wk_call_known(db->address, "POST", path, headers, 1, w->ptr, w->len, r, failure, sizeof failure);
  if (!ok) set(err, WK_DB_CALL, 0, "", wk_str(failure));
  return ok;
}

/* ---------------------------------------------------------- migrations */

/* The point of a directory (wk_directory_point), of text that comes in pieces. */
static uint64_t hashed(uint64_t h, const char *s) {
  for (; *s; s++) h = (h ^ (unsigned char)*s) * 0x100000001b3u;
  return h;
}

/* The digest of the list: a chain over the exact bytes of each statement, against
 * accidents and not attacks. */
static void digest_of(const wk_db *db, char last[17]) {
  last[0] = 0;
  for (size_t i = 0; i < db->migration_count; i++) {
    uint64_t h = hashed(hashed(hashed(0xcbf29ce484222325u, last), ":"), db->migrations[i]);
    h = (h ^ h >> 33) * 0xff51afd7ed558ccdu;
    h = (h ^ h >> 33) * 0xc4ceb9fe1a85ec53u;
    snprintf(last, 17, "%016llx", (unsigned long long)(h ^ h >> 33));
  }
}

/* Names the list at the end of a request; nothing without one. */
static void put_named(wk_writer *w, const wk_db *db) {
  if (!db->migration_count) return;
  char last[17], named[96];
  digest_of(db, last);
  snprintf(named, sizeof named, ",\"migrations\":{\"count\":%zu,\"digest\":\"%s\"}}", db->migration_count, last);
  w->len--;
  puts_(w, named);
}

static void put_list(wk_writer *w, const wk_db *db) {
  puts_(w, "{\"migrations\":[");
  for (size_t i = 0; i < db->migration_count; i++) {
    if (i) puts_(w, ",");
    put_string(w, db->migrations[i], strlen(db->migrations[i]));
  }
  puts_(w, "]}");
}

/* The members of an answer that is an object; `t->at` and the text that is given
 * back are to be freed. NULL if there is no room for it. */
static char *read_copy(tree *t, wk_bytes body, bool *valid) {
  memset(t, 0, sizeof *t);
  char *text = malloc(body.len + 1);
  if (!text) return NULL;
  if (body.len) memcpy(text, body.ptr, body.len);
  text[body.len] = 0;
  *valid = read_tree(t, text, body.len);
  return text;
}

/* Whether the answer is an error with this code. */
static bool code_is(wk_bytes body, const char *code) {
  tree t;
  bool valid = false, same = false;
  char *text = read_copy(&t, body, &valid);
  if (text && valid && t.at[0].type == NODE_OBJECT)
    for (size_t at = 1; at < t.at[0].end; at = t.at[at + 1].end)
      if (is(t.at[at].as.string, "error"))
        same = t.at[at + 1].type == NODE_STRING && is(t.at[at + 1].as.string, code);
  free(t.at);
  free(text);
  return same;
}

/* What a client with migrations says of an answer that a class of before them
 * gives. */
static void explain(wk_bytes body, wk_db_error *err) {
  if (err->kind != WK_DB_REFUSED || !(code_is(body, "bad-request") || code_is(body, "not-found"))) return;
  size_t n = strlen(err->message);
  snprintf(err->message + n, sizeof err->message - n, "%s",
           " (a database class that is older than this client takes no migrations from it: deploy db.wasm of 0.21 or "
           "later, or leave them out of the client)");
}

/* What came of a call to migrate that failed, or whose outcome is not known. */
static void migrate_failed(wk_db_error *err) {
  static const char AFTER[] =
      ". Nothing else of this request ran, and each migration is applied once: it is safe to send again";
  char why[sizeof err->message];
  memcpy(why, err->message, sizeof why);
  wk_bytes said = wk_str(why);
  /* What is cut is why it failed, not what to do. */
  size_t most = sizeof why - sizeof AFTER - (sizeof "migrations: " - 1);
  if (said.len > most) {
    said.len = most;
    while (said.len && ((unsigned char)why[said.len] & 0xc0) == 0x80) said.len--;
  }
  set(err, WK_DB_CALL, 0, "migrations: ", said);
  size_t n = strlen(err->message);
  snprintf(err->message + n, sizeof err->message - n, "%s", AFTER);
}

static bool decode_migrated(uint16_t status, wk_bytes body, uint64_t *applied, wk_db_error *err) {
  if (status != 200) {
    wk_db_decode_reply(status, body, NULL, 0, NULL, err);
    explain(body, err);
    return false;
  }
  static const char *const keys[] = {"applied", "count"};
  const node *m[2];
  tree t;
  uint64_t count;
  bool valid = false;
  char *text = read_copy(&t, body, &valid);
  bool ok = text && valid && members(&t, 0, keys, 2, m) && count_of(m[0], applied) && count_of(m[1], &count);
  if (!text || t.no_room) {
    set(err, WK_DB_CALL, 0, "", wk_str("no memory left for the database's answer"));
    migrate_failed(err);
  } else if (!ok) {
    bad_reply(err);
    migrate_failed(err);
  }
  free(t.at);
  free(text);
  return ok;
}

bool wk_db_migrate(const wk_db *db, uint64_t *applied, wk_db_error *err) {
  wk_db_error unread;
  uint64_t n = 0;
  err = fresh(err, &unread);
  bool ok = true;
  if (db->migration_count) {
    wk_writer w = {0};
    put_list(&w, db);
    wk_call_response r;
    ok = post(db, "/wasmkeep-db/v1/migrate", &w, &r, err);
    free(w.ptr);
    if (ok) {
      ok = decode_migrated(r.status, r.body, &n, err);
      wk_call_response_free(&r);
    } else {
      migrate_failed(err);
    }
  }
  if (applied) *applied = ok ? n : 0;
  return ok;
}

/* ------------------------------------------------------------ requests */

static bool send_(const wk_db *db, const char *path, const wk_db_statement *statements, size_t count,
                  wk_db_outcome *out, wk_db_error *err) {
  wk_db_error unread;
  err = fresh(err, &unread);
  if (count) memset(out, 0, count * sizeof *out);
  /* Over what a call carries even before it is encoded: said as the host says it
   * of the encoded one, without the memory for that. */
  size_t left = 16 << 20;
  for (size_t i = 0; i < count; i++)
    for (size_t j = 0; j < statements[i].param_count; j++) {
      const wk_value *v = &statements[i].params[j];
      size_t n = v->type == WK_TEXT || v->type == WK_BLOB ? v->as.bytes.len : 0;
      if (n > left) {
        char failure[512];
        snprintf(failure, sizeof failure, "call to %s: body too large", db->address);
        set(err, WK_DB_CALL, 0, "", wk_str(failure));
        return false;
      }
      left -= n;
    }
  wk_writer w = {0};
  wk_db_encode_request(&w, statements, count);
  put_named(&w, db);
  wk_call_response r;
  bool ok = post(db, path, &w, &r, err);
  /* Nothing ran: the migrations, then the same request. */
  if (ok && db->migration_count && r.status == 409 && code_is(r.body, "migrate-first")) {
    wk_call_response_free(&r);
    ok = wk_db_migrate(db, NULL, err) && post(db, path, &w, &r, err);
  }
  free(w.ptr);
  if (!ok) return false;
  ok = wk_db_decode_reply(r.status, r.body, statements, count, out, err);
  if (!ok && db->migration_count) explain(r.body, err);
  wk_call_response_free(&r);
  return ok;
}

bool wk_db_batch(const wk_db *db, const wk_db_statement *statements, size_t count, wk_db_outcome *out,
                 wk_db_error *err) {
  return send_(db, "/wasmkeep-db/v1/write", statements, count, out, err);
}

bool wk_db_read(const wk_db *db, const wk_db_statement *statements, size_t count, wk_db_outcome *out,
                wk_db_error *err) {
  return send_(db, "/wasmkeep-db/v1/read", statements, count, out, err);
}

bool wk_db_query_v(const wk_db *db, wk_db_rows *rows, wk_db_error *err, const char *sql, const wk_value *params,
                   size_t n) {
  wk_db_statement s = {sql, params, n, true};
  wk_db_outcome out;
  bool ok = wk_db_read(db, &s, 1, &out, err);
  *rows = out.rows;
  return ok;
}

bool wk_db_exec_v(const wk_db *db, uint64_t *changed, wk_db_error *err, const char *sql, const wk_value *params,
                  size_t n) {
  wk_db_statement s = {sql, params, n, false};
  wk_db_outcome out;
  bool ok = wk_db_batch(db, &s, 1, &out, err);
  if (changed) *changed = out.changed;
  return ok;
}
