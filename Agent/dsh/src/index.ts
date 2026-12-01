/**
 * Public entry point for the DSH plugin module.
 *
 * Cordis loads `dist/index.js` (a thin re-export of this file; see the
 * repository root `index.ts`) and uses the named exports `name`, `inject`,
 * and `apply`, plus the default export with the same shape.
 */

import type { DshPluginContext } from "./types.js";
import { apply as applyPlugin, configFromObject } from "./plugin.js";

export const name = "crossmessage";
export const inject = ["agents"];

/**
 * Cordis entry point.
 *
 * The DSH profile patch passes the insert's `config:` block here. When it is
 * present it is the source of truth (Desktop profiles store plugin settings
 * this way); when it is absent the plugin falls back to `CM_*` environment
 * variables for CLI and headless runs.
 */
export function apply(ctx: DshPluginContext, config?: unknown): void {
  if (config === undefined) {
    applyPlugin(ctx);
    return;
  }
  applyPlugin(ctx, { config: configFromObject(config) });
}

const plugin = { name, inject, apply };
export default plugin;

export {
  PLUGIN_NAME,
  configFromEnv,
  configFromObject,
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
  isChildSessionAgent,
  isChildSessionHeader,
  isValidComponent,
  isValidRoomName,
  parseAgentAddress,
  parseTarget,
  roomNameError,
  sanitizeComponent,
} from "./format.js";

export {
  DshTelemetryTracker,
  deterministicEventId,
  hubHttpUrl,
  postTelemetryEvents,
} from "./telemetry.js";
export type {
  TelemetryEventPayload,
  TelemetryIdentity,
  TelemetryTransport,
  TrackerOutput,
} from "./telemetry.js";

export type * from "./types.js";
