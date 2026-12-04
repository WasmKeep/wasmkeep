import { broadcast } from '@wasmkeep/sdk';
// One sequencer per room (`room/cha-0`, `room/chb-7`): numbers, the window,
// history and the pusher's pull, as in examples/ts-big-room.
export default broadcast.define();
