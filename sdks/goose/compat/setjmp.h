/* setjmp needs wasm exceptions, which the node is built without. Goose only
 * longjmps out of a contained worker thread, and there are no threads. */
#pragma once
typedef int jmp_buf[1];
#define setjmp(b) 0
#define _setjmp(b) 0
#define longjmp(b, v) __builtin_trap()
#define _longjmp(b, v) __builtin_trap()
