import { actors, defineFront, unavailable } from "@wasmkeep/sdk/front";

// POST /book/A1 with a name asks the actor of tonight's show for that seat.
export default defineFront({
  fetch(req) {
    const [, page, seat] = req.path.split("/");
    const known = page === "book" && /^[A-Z][0-9]{1,2}$/.test(seat ?? "");
    if (req.method !== "POST" || !known) return { status: 404, body: "not found\n" };
    const who = req.text(); // a real app takes it from the session
    try {
      const answer = actors.call("show/tonight", {
        method: "POST",
        path: "/",
        body: JSON.stringify({ seat, who }),
      });
      return { status: answer.status, body: answer.text() };
    } catch (error) {
      return unavailable(error); // 503: try again
    }
  },
});
