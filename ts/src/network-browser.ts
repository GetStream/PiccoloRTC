import type { PiccoloClient } from "./client.ts";

interface NetworkInformationLike {
  addEventListener(type: "change", listener: () => void, options?: { signal?: AbortSignal }): void;
}

/**
 * Watches browser connectivity (`online`/`offline` and `navigator.connection`)
 * and triggers debounced make-before-break `client.networkChanged()`.
 */
export class BrowserNetworkWatcher {
  private readonly client: PiccoloClient;
  private readonly debounceMs: number;
  private controller: AbortController | undefined;
  private timer: ReturnType<typeof setTimeout> | undefined;

  constructor(client: PiccoloClient, debounceMs = 200) {
    this.client = client;
    this.debounceMs = debounceMs;
  }

  start(): void {
    if (this.controller || typeof window === "undefined") return;
    const controller = new AbortController();
    this.controller = controller;
    const trigger = (): void => {
      if (this.timer !== undefined) clearTimeout(this.timer);
      this.timer = setTimeout(() => {
        this.timer = undefined;
        void this.client.networkChanged();
      }, this.debounceMs);
    };
    window.addEventListener("online", trigger, { signal: controller.signal });
    const nav = navigator as Navigator & { connection?: NetworkInformationLike };
    nav.connection?.addEventListener("change", trigger, { signal: controller.signal });
  }

  stop(): void {
    if (this.timer !== undefined) {
      clearTimeout(this.timer);
      this.timer = undefined;
    }
    this.controller?.abort();
    this.controller = undefined;
  }
}
