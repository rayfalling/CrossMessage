/**
 * Public entry point for the DSH plugin module.
 *
 * Cordis loads `dist/index.js` (a thin re-export of this file; see the
 * repository root `index.ts`) and uses the named exports `name`, `inject`,
 * and `apply`, plus the default export with the same shape.
 */

import type { DshPluginContext } from "./types.js";
import { apply as applyPlugin } from "./plugin.js";

export const name = "crossmessage";
export const inject = ["agents"];

/** Cordis entry point. Configuration is read from the harness environment. */
export function apply(ctx: DshPluginContext): void {
  applyPlugin(ctx);
}

const plugin = { name, inject, apply };
export default plugin;

export {
  PLUGIN_NAME,
  configFromEnv,
  createRuntime,
  fallbackAgentName,
  injectionMessage,
} from "./plugin.js";
export type {
  AgentState,
  DshPluginOptions,
  PluginConfig,
  PluginHooks,
  PluginRuntime,
} from "./plugin.js";

export { HubClient, HubError, describeError, normalizeHubUrl } from "./client.js";
export type {
  HubClientLike,
  HubClientOptions,
  Logger,
  LogLevel,
} from "./client.js";

export {
  buildInjection,
  formatAgentList,
  formatBufferedMessages,
  formatEnvelope,
  formatRoomResponse,
  isValidComponent,
  isValidRoomName,
  parseAgentAddress,
  parseTarget,
  roomNameError,
  sanitizeComponent,
} from "./format.js";

export type * from "./types.js";
