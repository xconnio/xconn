# JavaScript and TypeScript

The package runs in browsers and in Node.js 24.

## Install

```sh
npm install @xconnio/xconn
```

## Use TypeScript

Types are included, so there's nothing else to install. The examples in these docs are valid
TypeScript as they are: save them as `.mts` instead of `.mjs`. Node.js 24 runs them directly:

```sh
node --import ./setup.mjs caller.mts
```

## Use it in Node.js

The package contains a WebAssembly file, which Node.js has to load before you connect. Save
this as `setup.mjs`:

```js title="setup.mjs"
import { readFile } from "node:fs/promises";

import { initializeWasm } from "@xconnio/xconn";

const wasm = new URL("./wasm/xconn_browser_bg.wasm", import.meta.resolve("@xconnio/xconn"));
await initializeWasm(await readFile(wasm));
```

Then load it before any program:

```sh
node --import ./setup.mjs caller.mjs
```

## Use it in a browser

Browsers load the WebAssembly file themselves, so you don't need `setup.mjs`. The same
example code works in a `<script type="module">`, and prints to the browser console.

With Vite, exclude the package from dependency pre-bundling so the development server can
find the file. In `vite.config.js`:

```js
export default {
    optimizeDeps: { exclude: ["@xconnio/xconn"] },
};
```

Pages served over HTTPS can only connect to `wss://` addresses.

## Examples

- [RPC](../rpc.md)
- [Pub/Sub](../pubsub.md)
- [Progressive calls](../progressive-calls.md)
- [Serializers](../serializers.md)
- [Authentication](../authentication/README.md)
- [WebTransport, WebRTC and cancellation in the browser](https://github.com/xconnio/xconn/blob/main/bindings/js/README.md#cancellation-and-progressive-results)
