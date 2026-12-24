/* The end of Goose's data stacks in WebAssembly (guard.h says how it is
 * called), and the runtime's printing. Built with the same flags: the
 * pass leaves the functions named __asan_* as they are. */
#include <stdarg.h>
#include <stdbool.h>
#include <stddef.h>
#include <stdint.h>
#include <stdio.h>
#include <string.h>

#include <sys/mman.h>

#define PAGE 65536

void wk_flat_log(const uint8_t *p, size_t n);

/* Whether a 64 KiB page of the memory is a gap behind a stack. */
static uint8_t gap[PAGE];

/* The stacks, in the order they were reserved, so by address. */
static struct {
  uintptr_t base, end, after; /* [base, end) holds data, [end, after) is the gap */
} stacks[1024];                /* the most Goose allows (GS_MAX_STACKS) */
static size_t stack_count;

void *mmap(void *at, size_t n, int protection, int flags, int fd, off_t offset) {
  (void)at, (void)protection, (void)flags, (void)fd, (void)offset;
  if (stack_count == sizeof stacks / sizeof *stacks || n > SIZE_MAX - PAGE) return MAP_FAILED;
  size_t page = __builtin_wasm_memory_grow(0, (n + PAGE - 1) / PAGE);
  if (page == SIZE_MAX) return MAP_FAILED; /* the runtime tries half the size */
  stacks[stack_count].base = page * PAGE;
  stacks[stack_count].end = stacks[stack_count].after = page * PAGE + n;
  stack_count++;
  return (void *)(page * PAGE);
}

/* Called once per stack, for its gap: whole pages, at the end of what the
 * last mmap gave. Anything else would leave a stack without its end. */
int mprotect(void *at, size_t n, int protection) {
  uintptr_t start = (uintptr_t)at;
  if (!stack_count || protection != PROT_NONE || start % PAGE || n < PAGE || n % PAGE ||
      start + n != stacks[stack_count - 1].after)
    __builtin_trap();
  stacks[stack_count - 1].end = start;
  memset(&gap[start / PAGE], 1, n / PAGE);
  return 0;
}

static _Noreturn __attribute__((cold, noinline)) void overrun(void) {
  static const char message[] =
      "goose: a data stack outgrew its reservation (GOOSE_STACK, sdks/goose/README.md); the event ends here\n";
  wk_flat_log((const uint8_t *)message, sizeof message - 1);
  __builtin_trap();
}

/* A step of n bytes from `at`. Outside every stack it is not a cursor. */
void gwk_step(uintptr_t at, int64_t n) {
  for (size_t i = 0; i < stack_count; i++) {
    if (at < stacks[i].base || at >= stacks[i].after) continue;
    int64_t to = (int64_t)(at - stacks[i].base);
    if (__builtin_add_overflow(to, n, &to) || to < 0 || to > (int64_t)(stacks[i].end - stacks[i].base)) overrun();
    return;
  }
}

static inline __attribute__((always_inline)) void check(uintptr_t at, size_t n) {
  if (!n) return;
  uintptr_t first = at / PAGE, last = (at + n - 1) / PAGE;
  if (__builtin_expect(gap[first] | gap[last], 0)) overrun();
  /* The pages between, for a write long enough to have some. */
  if (n > PAGE && memchr(&gap[first], 1, last - first + 1)) overrun();
}

/* The first byte is enough: a store that starts before a gap leaves at most
 * 15 bytes in it, where nothing is, and the next one starts there. */
#define STORE(n) \
  void __asan_store##n(uintptr_t at) { \
    if (__builtin_expect(gap[at / PAGE], 0)) overrun(); \
  }
STORE(1) STORE(2) STORE(4) STORE(8) STORE(16)
void __asan_storeN(uintptr_t at, size_t n) { check(at, n); }
void *__asan_memcpy(void *to, const void *from, size_t n) { return check((uintptr_t)to, n), memcpy(to, from, n); }
void *__asan_memmove(void *to, const void *from, size_t n) { return check((uintptr_t)to, n), memmove(to, from, n); }
void *__asan_memset(void *to, int c, size_t n) { return check((uintptr_t)to, n), memset(to, c, n); }
void __asan_handle_no_return(void) {}
/* Reads need no check, but the pass still announces some. */
void __asan_loadN(uintptr_t at, size_t n) { (void)at, (void)n; }

/* ------------------------------------------------------------ printing */

size_t gwk_fwrite(const void *p, size_t size, size_t n, FILE *f) {
  if (f != stdout && f != stderr) return 0;
  wk_flat_log(p, size * n);
  return n;
}
int gwk_fprintf(FILE *f, const char *format, ...) {
  char line[1024];
  va_list args;
  va_start(args, format);
  int n = vsnprintf(line, sizeof line, format, args);
  va_end(args);
  if (n > 0) gwk_fwrite(line, 1, (size_t)n < sizeof line ? (size_t)n : sizeof line - 1, f);
  return n;
}
/* exit() and a failed check end the event, as a trap in any language. */
_Noreturn void gwk_exit(int code) {
  (void)code;
  __builtin_trap();
}
