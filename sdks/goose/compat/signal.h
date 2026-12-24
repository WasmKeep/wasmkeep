/* No signals in wasm: the runtime's data stack overrun handler never runs. */
#pragma once
#include <stddef.h>
typedef struct { void *si_addr; } siginfo_t;
typedef struct { void *ss_sp; int ss_flags; size_t ss_size; } stack_t;
struct sigaction { void (*sa_sigaction)(int, siginfo_t *, void *); int sa_flags; };
#define pause() __builtin_trap()
#define SIGSEGV 11
#define SIGBUS 7
#define SA_SIGINFO 4
#define SA_ONSTACK 8
#define SS_DISABLE 2
#define SIGSTKSZ 8192
static inline int sigaction(int s, const struct sigaction *a, struct sigaction *o) { (void)s; (void)a; (void)o; return 0; }
static inline int sigaltstack(const stack_t *s, stack_t *o) { (void)s; (void)o; return -1; }
