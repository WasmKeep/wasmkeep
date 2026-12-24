/* Included in the C that Goose writes (--include), before the program's code.
 *
 * A Goose program keeps its data on a few stacks of a fixed reservation, and
 * counts on a protected page behind each to stop it when one is outgrown.
 * WebAssembly has no protected pages, so guard.c stands in for them:
 *
 * - every write of this C is checked first (clang's address sanitizer pass,
 *   which calls __asan_store*), and traps in the gap behind a stack;
 * - a step that could clear the gap without writing in it (an array whose
 *   capacity is reserved and not filled) is checked against its stack's end.
 *   build.sh turns each `tN += n;` of the program's code into GS_BUMP. */
#pragma once
#include <stddef.h>
#include <stdint.h>

#define GWK_GAP 65536
void gwk_step(uintptr_t at, int64_t n);
void __asan_storeN(uintptr_t at, size_t n);

static inline void gwk_bump(uintptr_t at, int64_t n) {
  if (__builtin_expect((uint64_t)n >= GWK_GAP, 0)) gwk_step(at, n);
}
/* p += n, where p is a stack's cursor (uint8_t *) or a plain number. The
 * 64-bit n is checked whole: added to a 32-bit pointer it would wrap. */
#define GS_BUMP(p, n)                                                                            \
  do {                                                                                           \
    __auto_type gwk_n = (n);                                                                     \
    _Generic((p), uint8_t *: gwk_bump((uintptr_t)(p), (int64_t)gwk_n), default: (void)0);        \
    (p) += gwk_n;                                                                                \
  } while (0)
/* p + n, for a stack's new top. */
static inline uint8_t *gwk_after(uint8_t *p, int64_t n) {
  gwk_bump((uintptr_t)p, n);
  return p + n;
}
