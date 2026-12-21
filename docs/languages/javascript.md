# JavaScript

The package runs in browsers and in Node.js 24. Choose the setup for your runtime below.

## Install

```sh
mkdir demo
cd demo
npm install @xconnio/xconn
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

## Use TypeScript

The package includes types. After saving [setup.mjs](#use-it-in-nodejs),
save the [RPC caller](../rpc.md#call-it) as `caller.mts`. Node.js 24 can run it directly:

```sh
node --import ./setup.mjs caller.mts
```

## Use it in a browser

Browsers load the WebAssembly file themselves, so you don't need `setup.mjs`. Use a bundler or an import map to resolve
`@xconnio/xconn`. For example, serve the project directory over HTTP on
localhost and save this page beside the [RPC caller](../rpc.md#call-it).
Start the router and the greeting service before opening the page.

```html title="index.html"
<script type="importmap">
{
  "imports": {
    "@xconnio/xconn": "./node_modules/@xconnio/xconn/dist/index.js"
  }
}
</script>
<script type="module" src="./caller.mjs"></script>
```

Open the browser console to see `Hello, Alice!`. Serve the WebAssembly
file with the `application/wasm` content type.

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
- [Streaming calls](../streaming-calls.md)
- [Serializers](../serializers.md)
- [Authentication](../authentication/README.md)
- [WebTransport, WebRTC and cancellation in the browser](https://github.com/xconnio/xconn/blob/main/bindings/js/README.md#cancellation-and-progressive-results)
