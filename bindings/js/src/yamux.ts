import { ProtocolError } from "./exception.js";
import { getNative } from "./native.js";
import { MultiplexedStreams } from "./rpc-streams.js";
import type { Serializer } from "./serializers.js";
import { SocketInbox, sendPayload } from "./transport.js";
import { ByteStream, RawSocketPeer } from "./webtransport.js";
import type { YamuxStream } from "./wasm/xconn_browser.js";

export const yamuxProtocol = "io.xconn.1";

// The stream controllers serialize writes and FIN, and pull only as fast as
// the consumer reads so yamux can apply its per-stream receive window.
function byteStream(stream: YamuxStream): ByteStream {
    return new ByteStream(
        {
            readable: new ReadableStream<Uint8Array>({
                async pull(controller) {
                    const bytes = await stream.read();
                    if (bytes) controller.enqueue(bytes);
                    else controller.close();
                },
            }),
            writable: new WritableStream<Uint8Array>({
                write: (bytes) => stream.write(bytes),
                close: () => stream.finish(),
            }),
        },
        () => stream.close(),
    );
}

export async function connectYamux(socket: WebSocket, inbox: SocketInbox, serializer: Serializer, signal: AbortSignal) {
    const mux = new (getNative().Yamux)();
    const open = async () => byteStream(await mux.open());
    const streams = new MultiplexedStreams(open);
    let closed = false;
    function close() {
        if (closed) return;
        closed = true;
        mux.close();
        streams.close();
        inbox.stop(new ProtocolError("Yamux connection closed"));
        if (socket.readyState < WebSocket.CLOSING) socket.close();
    }

    async function receive() {
        while (!closed) {
            const bytes = await inbox.receive();
            if (typeof bytes === "string") throw new ProtocolError("io.xconn.1 requires binary messages");
            await mux.feed(bytes);
        }
    }

    async function send() {
        while (!closed) {
            const bytes = await mux.output();
            if (!bytes) return;
            // The WebSocket API has no drain event. Bound its queue when a peer is slow.
            while (socket.bufferedAmount > 1024 * 1024 && !closed) {
                await new Promise((resolve) => setTimeout(resolve, 10));
            }
            if (!closed) sendPayload(socket, bytes);
        }
    }

    async function accept() {
        while (!closed) {
            const stream = await mux.accept();
            if (!stream) return;
            streams.receive(byteStream(stream));
        }
    }

    // A blocked writer may still have queued bytes when the socket disappears.
    inbox.onDisconnect(close);
    void Promise.race([receive(), send(), accept()]).then(close, close);
    let peer: RawSocketPeer | undefined;
    try {
        peer = new RawSocketPeer(await open(), serializer, close);
        await peer.negotiate(signal);
        return { peer, streams };
    } catch (error) {
        await peer?.close();
        close();
        throw error;
    }
}
