/* Starts Goose's runtime, the program's globals and its main, if it has one,
 * before an instance's first hook. actor_init is not that hook at every
 * wake: on-init runs once per actor and version. */
#include <stdbool.h>
#include <stddef.h>

#include "app.h"

void actor_start(void) {
  static bool started;
  static char *argv[] = {"actor", NULL};
  if (started) return;
  started = true;
  goose_init(1, argv);
}
