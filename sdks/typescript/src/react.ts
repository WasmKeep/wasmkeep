/** React hooks over `@wasmkeep/sdk/browser`. React is the app's own (18 or later). */
import { useEffect, useRef, useState, useSyncExternalStore } from "react";
import { live, openRoom, type Live, type LiveOptions, type OpenRoom, type Position, type RoomMessage, type RoomOptions, type State } from "./browser";

interface Whose {
    /** Who is signed in (any text that is theirs). When it changes, the room is closed and opened
     * anew: nothing that one user wrote goes out as another. */
    user?: string;
}
export interface UseRoom {
    /** Oldest first. */
    messages: readonly RoomMessage[];
    state: State;
    /** See `RoomClient.send`. */
    send(body: string, id?: string): Promise<Position | undefined>;
    /** Joins again after `signed-out` or `ended`. */
    connect(): void;
}
const EMPTY: readonly RoomMessage[] = [], NOTHING = { messages: EMPTY, state: "connecting" as State };
const never = () => () => { };
const closed = () => Promise.reject(Error("the room is not open"));
/** The messages of the room at `url`, and `send`. `undefined` opens none. The options are read
 * when the room is opened. */
export function useRoom(url: string | undefined, options: RoomOptions & Whose = {}): UseRoom {
    const whose = JSON.stringify([url, options.user]), latest = useRef(options);
    latest.current = options;
    const [open, setOpen] = useState<{ whose: string; room: OpenRoom }>();
    useEffect(() => {
        if (url === undefined)
            return;
        const room = openRoom(url, latest.current);
        setOpen({ whose, room });
        return () => room.close();
    }, [whose]);
    // One of another user, or of another room, is on its way out: nothing of it shows.
    const room = open?.whose === whose ? open.room : undefined;
    const view = useSyncExternalStore(room?.subscribe ?? never, room?.get ?? (() => NOTHING), () => NOTHING);
    return { messages: view.messages, state: view.state, send: room?.send ?? closed, connect: room?.connect ?? (() => { }) };
}
export interface UseLive<T> {
    /** The last that was loaded; `undefined` before the first. */
    data: T | undefined;
    /** Why the last load failed; it is tried again. */
    error: unknown;
    state: State;
    /** Loads again now. */
    refresh(): void;
    /** Goes on after `signed-out` or `ended`. */
    connect(): void;
}
/** What `load` gives, loaded again each time that something is published into the room at `url`. The `load` of the last render
 * is the one that is called. */
export function useLive<T>(url: string | undefined, load: (signal: AbortSignal) => Promise<T>, options: LiveOptions & Whose = {}): UseLive<T> {
    const whose = JSON.stringify([url, options.user]), latest = useRef({ load, options }), running = useRef<Live>(undefined);
    latest.current = { load, options };
    const [got, setGot] = useState<{ whose: string; data?: T; error?: unknown; state: State }>();
    useEffect(() => {
        if (url === undefined)
            return;
        const set = (change: object) => setGot(old => ({ state: "connecting" as State, ...(old?.whose === whose ? old : {}), whose, ...change }));
        const { onState, onError, ...options } = latest.current.options;
        const l = running.current = live(url, async signal => {
            const data = await latest.current.load(signal);
            if (!signal.aborted)
                set({ data, error: undefined });
        }, { ...options,
            onState: state => { if (state !== "closed") set({ state }); onState?.(state); },
            onError: error => { set({ error }); onError?.(error); } });
        return () => l.close();
    }, [whose]);
    const mine = got?.whose === whose ? got : undefined;
    return { data: mine?.data, error: mine?.error, state: mine?.state ?? "connecting", refresh: () => running.current?.refresh(), connect: () => running.current?.connect() };
}
