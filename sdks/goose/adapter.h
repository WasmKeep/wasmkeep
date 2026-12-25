/* What wasmkeep.goose declares as extern: Goose's slices and builders on one
 * side, the flat C SDK (sdks/c/flat/flat.c) on the other. Included in the C
 * that Goose writes, whose types it uses (sl_u8, gs_rref). */
#pragma once
#include <stdbool.h>
#include <stddef.h>
#include <stdint.h>

void wk_flat_take(uint8_t *into, size_t n);
size_t wk_flat_given(void);
size_t wk_flat_error_kind(void);
size_t wk_flat_error(void);
void wk_flat_param_null(void);
void wk_flat_param_int(int64_t v);
void wk_flat_param_real(double v);
void wk_flat_param_text(const uint8_t *p, size_t n);
void wk_flat_param_blob(const uint8_t *p, size_t n);
int64_t wk_flat_exec(const uint8_t *sql, size_t n);
int64_t wk_flat_exec_durable(const uint8_t *sql, size_t n);
int64_t wk_flat_flush(void);
int64_t wk_flat_delete_self_durable(void);
int32_t wk_flat_query(const uint8_t *sql, size_t n);
uint32_t wk_flat_row_count(uint32_t set);
uint32_t wk_flat_column_count(uint32_t set);
uint32_t wk_flat_cell_type(uint32_t set, uint32_t row, uint32_t column);
int64_t wk_flat_cell_int(uint32_t set, uint32_t row, uint32_t column);
double wk_flat_cell_real(uint32_t set, uint32_t row, uint32_t column);
size_t wk_flat_cell_bytes(uint32_t set, uint32_t row, uint32_t column);
void wk_flat_alarm_set(int64_t at_ms);
void wk_flat_alarm_clear(void);
int64_t wk_flat_alarm_get(void);
int64_t wk_flat_now_ms(void);
size_t wk_flat_self(uint32_t part);
bool wk_flat_env(const uint8_t *name, size_t n);
void wk_flat_fail(const uint8_t *p, size_t n);
size_t wk_flat_method(void);
size_t wk_flat_path(void);
bool wk_flat_header(const uint8_t *name, size_t n);
bool wk_flat_body(void);
void wk_flat_reply(uint32_t status, const uint8_t *type, size_t type_len, const uint8_t *body, size_t n);
void wk_flat_reply_header(const uint8_t *name, size_t name_len, const uint8_t *value, size_t value_len);
void wk_flat_fetch_header(const uint8_t *name, size_t name_len, const uint8_t *value, size_t value_len);
int32_t wk_flat_fetch(const uint8_t *method, size_t method_len, const uint8_t *url, size_t url_len, const uint8_t *body,
                      size_t body_len, uint32_t timeout_ms, uint32_t limit);
uint32_t wk_flat_fetched_status(uint32_t i);
size_t wk_flat_fetched_body(uint32_t i);
bool wk_flat_fetched_header(uint32_t i, const uint8_t *name, size_t n);

#define GWK_IN(s) (s).data, (size_t)(s).len

/* The n bytes the last call gave, appended to a u8[>..]. They are written at
 * the top of its stack, so the end of that stack is checked first. */
static inline void gwk_take(gs_rref out, size_t n) {
  if (!n) return;
  __asan_storeN((uintptr_t)out.stk->top, n);
  wk_flat_take(out.stk->top, n);
  out.stk->top += n;
  out.hdr->len += (int64_t)n;
}

static inline void gwk_error_kind(gs_rref out) { gwk_take(out, wk_flat_error_kind()); }
static inline void gwk_error(gs_rref out) { gwk_take(out, wk_flat_error()); }
static inline void gwk_param_text(sl_u8 v) { wk_flat_param_text(GWK_IN(v)); }
static inline void gwk_param_blob(sl_u8 v) { wk_flat_param_blob(GWK_IN(v)); }
static inline int64_t gwk_exec(sl_u8 sql) { return wk_flat_exec(GWK_IN(sql)); }
static inline int64_t gwk_exec_durable(sl_u8 sql) { return wk_flat_exec_durable(GWK_IN(sql)); }
static inline int32_t gwk_query(sl_u8 sql) { return wk_flat_query(GWK_IN(sql)); }
static inline void gwk_cell(uint32_t set, uint32_t row, uint32_t column, gs_rref out) {
  gwk_take(out, wk_flat_cell_bytes(set, row, column));
}
static inline void gwk_self(uint32_t part, gs_rref out) { gwk_take(out, wk_flat_self(part)); }
static inline uint8_t gwk_given(bool found, gs_rref out) {
  if (found) gwk_take(out, wk_flat_given());
  return found;
}
static inline uint8_t gwk_env(sl_u8 name, gs_rref out) { return gwk_given(wk_flat_env(GWK_IN(name)), out); }
static inline void gwk_fail(sl_u8 message) { wk_flat_fail(GWK_IN(message)); }
static inline void gwk_method(gs_rref out) { gwk_take(out, wk_flat_method()); }
static inline void gwk_path(gs_rref out) { gwk_take(out, wk_flat_path()); }
static inline uint8_t gwk_header(sl_u8 name, gs_rref out) { return gwk_given(wk_flat_header(GWK_IN(name)), out); }
static inline uint8_t gwk_body(gs_rref out) { return gwk_given(wk_flat_body(), out); }
static inline void gwk_reply(uint32_t status, sl_u8 type, sl_u8 body) {
  wk_flat_reply(status, GWK_IN(type), GWK_IN(body));
}
static inline void gwk_reply_header(sl_u8 name, sl_u8 value) { wk_flat_reply_header(GWK_IN(name), GWK_IN(value)); }
static inline void gwk_fetch_header(sl_u8 name, sl_u8 value) { wk_flat_fetch_header(GWK_IN(name), GWK_IN(value)); }
static inline int32_t gwk_fetch(sl_u8 method, sl_u8 url, sl_u8 body, uint32_t timeout_ms, uint32_t limit) {
  return wk_flat_fetch(GWK_IN(method), GWK_IN(url), GWK_IN(body), timeout_ms, limit);
}
static inline void gwk_fetched_body(uint32_t i, gs_rref out) { gwk_take(out, wk_flat_fetched_body(i)); }
static inline uint8_t gwk_fetched_header(uint32_t i, sl_u8 name, gs_rref out) {
  return gwk_given(wk_flat_fetched_header(i, GWK_IN(name)), out);
}
