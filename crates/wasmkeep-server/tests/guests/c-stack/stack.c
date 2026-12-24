/* A test guest for tests/languages.rs: an actor that uses more call stack
 * than it has. Built with the link flags of the C examples and the C SDK's
 * README, it must trap there: a stack above the static data runs into it, and
 * the event goes on with damaged values.
 *
 * GET /deep?N calls N deep with 1 KiB in each frame; GET /array?N has one
 * local array of N KiB, all zeros. Both answer how many bytes of `kept` changed. */
#include <stdlib.h>
#include <string.h>

#include "wasmkeep.h"

/* Static data, as a table or a cache an actor keeps: filled at the start of
 * an instance. */
static volatile char kept[8192];
static bool filled;

static __attribute__((noinline)) int deep(int n) {
  volatile char frame[1024];
  for (size_t i = 0; i < sizeof frame; i++) frame[i] = 0;
  return n > 1 ? deep(n - 1) + frame[n % 1024] : frame[0];
}

static __attribute__((noinline)) int array(int kib) {
  volatile char local[kib * 1024];
  for (int i = 0; i < kib * 1024; i++) local[i] = 0;
  return local[kib];
}

static int damaged(void) {
  int n = 0;
  for (size_t i = 0; i < sizeof kept; i++) n += kept[i] != 7;
  return n;
}

wk_response wk_fetch(wk_request *req) {
  if (!filled) memset((char *)kept, 7, sizeof kept);
  filled = true;
  const char *q = strchr(req->path, '?');
  int n = q ? atoi(q + 1) : 0;
  if (n > 0 && strncmp(req->path, "/deep?", 6) == 0) deep(n);
  if (n > 0 && strncmp(req->path, "/array?", 7) == 0) array(n);
  return wk_reply(200, "%d\n", damaged());
}
