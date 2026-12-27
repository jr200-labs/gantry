import type {
  Browser,
  BrowserContext,
  Page,
  Locator,
  WebSocket,
} from "playwright-core";
import type { Profile } from "./profile.js";
export interface Target extends Profile {
  strategy?: string;
  requireDigest?: boolean;
  identity?: string;
  rehearsal?: {
    signIn(context: BrowserContext, existing: boolean): Promise<string>;
    prepare(page: Page): Promise<void>;
    resume(page: Page): Promise<void>;
  };
}
export interface Attempt {
  revision: number;
  candidate: string;
  step: "arm" | "verify" | "restore";
}
export interface State {
  identity?: string;
  revision: number;
  candidate: string;
  created: number;
  previous?: string;
  done?: boolean;
  repair?: string;
  session?: {
    browser: Browser;
    page: Page;
    connected: Locator;
    live: Set<WebSocket>;
    original: Set<WebSocket>;
    origin: number;
  };
}
export interface Deployment {
  metadata: { generation: number; deletionTimestamp?: string };
  spec: {
    replicas: number;
    template: { spec: { containers: Array<{ name: string; image: string }> } };
  };
  status?: {
    observedGeneration: number;
    updatedReplicas: number;
    readyReplicas: number;
    availableReplicas: number;
    replicas: number;
  };
}
