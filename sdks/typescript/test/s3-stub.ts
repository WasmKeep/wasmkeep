export function put() { throw { payload: { tag: "connect", val: { tag: "unknown-outcome", val: "lost" } } }; }
export function get() { throw { payload: { tag: "connect", val: { tag: "unavailable", val: "lost" } } }; }
export function head() { throw { payload: { tag: "bucket", val: { status: 403, code: "AccessDenied" } } }; }
function unused(): never { throw new Error("unexpected call"); }
export { unused as delete, unused as list, unused as linkDownload, unused as linkUpload };
