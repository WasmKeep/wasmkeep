// The parts of React that src/react.ts uses: an app has its own types of it.
declare module "react" {
  export function useEffect(effect: () => void | (() => void), deps?: readonly unknown[]): void;
  export function useRef<T>(value: T): { current: T };
  export function useRef<T>(value: undefined): { current: T | undefined };
  export function useState<T>(): [T | undefined, (value: T | undefined | ((old: T | undefined) => T | undefined)) => void];
  export function useSyncExternalStore<T>(subscribe: (changed: () => void) => () => void, get: () => T, server?: () => T): T;
}
