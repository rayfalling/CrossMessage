/**
 * Entry-layout shim: TypeScript compiles `src/` to `dist/src/` and this file to
 * `dist/index.js`, so the Cordis patch can point at the stable `dist/index.js`
 * path used by the documentation.
 */
export * from "./src/index.js";
export { default } from "./src/index.js";
