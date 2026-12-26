/* Writing a front in C (ADR 0023): the app's stateless component, which gets every
 * request outside `/actor/` and `/_wasmkeep/`, and calls the app's actors as an
 * inside caller, so that their classes can be `internal`.
 *
 * It is wk_fetch alone, in a component built for the front's world: bindings from
 * `wit-bindgen c WIT --world front --rename-world actor`, every C file compiled with
 * -DWK_FRONT, and wasmkeep_front.c with the SDK's others
 * (examples/c-todo-front/build.sh). wasmkeep.h includes this header.
 *
 *     wk_response wk_fetch(wk_request *req) {
 *       wk_call_response r;
 *       if (!wk_call("todos/alice", "GET", "/", NULL, 0, &r)) return wk_unavailable();
 *       wk_response out = wk_reply_copy(200, NULL, r.body.ptr, r.body.len);
 *       wk_call_response_free(&r);
 *       return out;
 *     }
 *
 * Each request gets a new instance: a front has no storage, alarms or WebSockets of
 * its own, and one that uses them does not compile. */
#ifndef WASMKEEP_FRONT_H
#define WASMKEEP_FRONT_H

#include "wasmkeep_patterns.h"

#ifdef __cplusplus
extern "C" {
#endif

/* Whether the request, received by the front, is a client's WebSocket upgrade, which
 * the front may wk_hand_off to an actor (ADR 0027). The node says so; a client
 * cannot send that header. */
bool wk_is_websocket(wk_request *req);

/* Whether it is a channel's `sub` (ADR 0050): a request that the node made for one
 * channel of a channel socket, which the front decides on its own and may
 * wk_hand_off to an actor. wk_is_websocket is false for it: hand a `sub` off only
 * where you mean to. */
bool wk_is_channel(wk_request *req);

/* Whether it is a client's handshake for a channel socket (ADR 0050), which the
 * front may accept with wk_accept_channels. */
bool wk_is_channel_handshake(wk_request *req);

/* The answer that accepts a channel socket (ADR 0050): its `sub`s may name the
 * `path_count` paths (one to eight: exact, or a prefix ending in the two characters
 * slash and star), and each `sub` shows the front again the handshake's headers named
 * in keep (at most eight; NULL and 0: none). Accepting authorizes no actor: each `sub`
 * comes to the front, which decides it. Check the session and the `Origin` here, as
 * for any socket that a browser opens with cookies; a kept cookie must be checked
 * again at each `sub`. A request that is no channel handshake is refused (400). A
 * list that is too long, or no path, is a mistake of the front's: a 500, and the log
 * says which. */
wk_response wk_accept_channels(wk_request *req, const char *const *paths, size_t path_count, const char *const *keep,
                               size_t keep_count);

/* The answer that hands the client's WebSocket to the actor class_name/name (ADR
 * 0027): the node opens the socket on that actor of the app as an inside caller, so
 * the class can be `internal`, and its wk_ws_open gets path (starting with `/`, query
 * included). Return it only when wk_is_websocket: to any other request the node
 * passes it on as a plain 426. Check what you must (a token, the name) first: the
 * actor trusts the path when its class is `internal`. If the actor refuses, the
 * client gets a 403 with the actor's error. The strings are copied. */
wk_response wk_hand_off(const char *class_name, const char *name, const char *path);

/* The answer in *out that hands client's WebSocket to the edge of the big room that
 * has it: return it from a front, to a request that wk_is_websocket. `directory` is
 * the address of the room's directory, and after the browser's last position (NULL:
 * none). Authorize the client first, and give it a name. A room that nobody opened
 * before is made on its pusher's alarm, so a first join can fail until that ran; the
 * reconnecting client tries again. False when it cannot be made; err says why. */
bool wk_room_join(const wk_room *room, const char *directory, const char *client, const wk_room_position *after,
                  wk_response *out, wk_room_error *err);

/* The same for a client whose edge, target (`class/name`), is known. For
 * wk_room_join. */
bool wk_room_joined(const char *client, const char *target, const wk_room_position *after, wk_response *out,
                    wk_room_error *err);

#ifdef __cplusplus
}
#endif

#endif
