import { useSyncExternalStore } from "react";
import { getStore, subscribe } from "./stream";

/** Subscribe a component to the live StreamDB observation store. */
export function useStreamStore() {
  return useSyncExternalStore(subscribe, getStore, getStore);
}
