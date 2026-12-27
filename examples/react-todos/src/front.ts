// The front: it lets the page into the room of its list, to read. Everything else that is no
// file and no actor is not here.
import { defineFront, room } from "@wasmkeep/sdk/front";

export default defineFront({
  fetch(req) {
    const answer = room.serve(req, {
      path: "/rooms/",
      // The lists are open, so are their rooms. With users, check the session here:
      // 401 for nobody, 403 for a list that is not theirs, and their own name.
      who: (list) => (/^[a-z0-9-]{1,32}$/.test(list) ? { name: "page" } : 403),
    });
    return answer ?? { status: 404, body: "not found\n" };
  },
});
