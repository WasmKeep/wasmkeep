/* Named steps for workflow.wasm. Link wasmkeep_steps.c and wasmkeep_wire.c. */
#ifndef WASMKEEP_STEPS_H
#define WASMKEEP_STEPS_H
#include "wasmkeep.h"

#ifdef __cplusplus
extern "C" {
#endif

typedef enum wk_step_signal { WK_STEP_NONE, WK_STEP_EVENT, WK_STEP_TIMEOUT } wk_step_signal;

/* Borrowed until the callback returns. Forward key to outside providers. */
typedef struct wk_step {
  wk_bytes definition, name, key, input, payload;
  uint64_t position;
  wk_step_signal signal;
} wk_step;

typedef struct wk_step_target {
  wk_bytes name, input;
} wk_step_target;

typedef struct wk_step_reply wk_step_reply;
typedef void (*wk_step_handler)(const wk_step *step, wk_step_reply *out);

/* Initialize in wk_init. Use a dedicated actor. */
bool wk_step_init_handler(void) WK_ACTOR_ONLY;
wk_response wk_step_handle(const char *engine, wk_request *req, wk_step_handler work) WK_ACTOR_ONLY;

/* Answer once. These functions copy their arguments. No answer means missing
 * work. Plain SQL commits with the answer, except on retry or error. */
void wk_step_next(wk_step_reply *out, wk_bytes result, wk_step_target to);
void wk_step_sleep(wk_step_reply *out, wk_bytes result, wk_step_target to, uint64_t delay_ms);
void wk_step_wait(wk_step_reply *out, wk_bytes result, wk_step_target to, wk_bytes event,
                  uint64_t timeout_ms);
void wk_step_done(wk_step_reply *out, wk_bytes output);
void wk_step_retry(wk_step_reply *out, wk_bytes reason, const wk_step_target *exhausted);
void wk_step_fail(wk_step_reply *out, wk_bytes reason);
/* For a language panic hook. Send a retry before trapping. */
void wk_step_panic(wk_bytes reason) WK_ACTOR_ONLY;
#ifdef __cplusplus
}
#endif
#endif
