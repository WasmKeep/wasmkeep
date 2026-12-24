/* Goose's data stacks in linear memory (guard.c): mmap grows the memory, and
 * mprotect marks the gap after a stack, which the writes are checked for. */
#pragma once
#include <stddef.h>
#include <sys/types.h>
#define PROT_NONE 0
#define PROT_READ 1
#define PROT_WRITE 2
#define MAP_PRIVATE 2
#define MAP_ANONYMOUS 32
#define MAP_FAILED ((void *)-1)
#define MADV_DONTNEED 4
void *mmap(void *at, size_t n, int protection, int flags, int fd, off_t offset);
int mprotect(void *at, size_t n, int protection);
/* The stacks live as long as the instance, and its memory cannot shrink. */
static inline int munmap(void *at, size_t n) { (void)at; (void)n; return 0; }
static inline int madvise(void *at, size_t n, int advice) { (void)at; (void)n; (void)advice; return -1; }
