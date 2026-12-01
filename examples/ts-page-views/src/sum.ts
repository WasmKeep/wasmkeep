import { aggregate } from '@wasmkeep/sdk';
// The same node as the leaf, deployed again as the sum class: it is the
// root of the tree (and a middle once the tree has more than 64 leaves).
// Deploy it `--access sum=internal --writes sum=batched`.
export default aggregate.define({ flushEveryMs: 2000 });
