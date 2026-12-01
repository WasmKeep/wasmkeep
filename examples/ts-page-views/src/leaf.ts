import { aggregate } from '@wasmkeep/sdk';
// A leaf takes a share of the adds and sends them up on its alarm.
// Deploy it `--access leaf=internal --writes leaf=batched`.
export default aggregate.define({ flushEveryMs: 2000 });
