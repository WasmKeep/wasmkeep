// A front has no storage: the build says why.
import { defineFront, storage } from "@wasmkeep/sdk/front";

export default defineFront({ fetch: () => String(storage.query("SELECT 1")) });
