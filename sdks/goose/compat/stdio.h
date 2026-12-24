/* What the runtime prints goes to the node's log (guard.c). Through libc's
 * stdio it would make the component import wasi:filesystem, which is not in
 * the actor world. Writing to any other file fails: an actor has none. */
#pragma once
#include_next <stdio.h>
#undef stdout
#undef stderr
#define stdout ((FILE *)1)
#define stderr ((FILE *)2)
size_t gwk_fwrite(const void *p, size_t size, size_t n, FILE *f);
__attribute__((format(printf, 2, 3))) int gwk_fprintf(FILE *f, const char *format, ...);
#define fwrite gwk_fwrite
#define fprintf gwk_fprintf
#undef fputc
#define fputc(c, f) ((void)gwk_fwrite(&(char){(char)(c)}, 1, 1, (f)))
#define fputs(s, f) ((void)gwk_fwrite((s), 1, strlen(s), (f)))
#define fflush(f) ((void)(f), 0)
#define setvbuf(f, b, m, n) ((void)(f), 0)
#define flockfile(f) ((void)(f))
#define funlockfile(f) ((void)(f))
