/** A big room's positions and messages, as an actor and a front have them: every number
 * a `bigint`. The browser's are in ./room-history.ts. */
export interface Position {
    e: bigint;
    n: bigint;
}
export interface Epoch {
    e: bigint;
    base: bigint;
}
export interface Publish {
    body: string;
    id?: string;
}
export interface Message {
    position: Position;
    at: bigint;
    id?: string;
    body: string;
}
export interface History {
    head: Position;
    lost?: Epoch;
    reset?: Position;
    messages: Message[];
    more: boolean;
}
