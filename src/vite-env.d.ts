/// <reference types="vite/client" />
import type { MessageSmithApi } from '../shared/ipc';

declare global {
  interface Window {
    messagesmith?: MessageSmithApi;
  }
  const __APP_VERSION__: string;
}
