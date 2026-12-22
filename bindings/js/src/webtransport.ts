import { ProtocolError } from "./exception.js";
import { ByteStream, RawSocketPeer } from "./multiplex.js";
import type { MessagePeer } from "./peer.js";
import { MultiplexedStreams } from "./rpc-streams.js";
import type { Serializer } from "./serializers.js";
import { abortable, timeoutValue } from "./util.js";

export interface WebTransportOptions {
    serverCertificateHashes?: WebTransportHash[];
    connectTimeout?: number;
    signal?: AbortSignal;
}

/** Browsers reach QUIC through HTTP/3 WebTransport. `connect("xconn://...")` uses this connection. */
export class WebTransportConnection {
    private readonly streams = new MultiplexedStreams(() => this.openTransportStream());
    private readonly incoming: ReadableStreamDefaultReader<WebTransportBidirectionalStream>;
    private closed = false;
    private constructor(private readonly transport: WebTransport) {
        this.incoming = transport.incomingBidirectionalStreams.getReader();
        void this.receiveStreams();
        void transport.closed
            .catch(() => undefined)
            .finally(() => {
                this.closed = true;
                this.streams.close();
            });
    }

    private static async connect(url: string, options: WebTransportOptions): Promise<WebTransportConnection> {
        if (typeof WebTransport === "undefined") {
            throw new ProtocolError("WebTransport is unavailable in this browser");
        }

        const timeout = timeoutValue(options.connectTimeout ?? 20000, "connectTimeout");
        const controller = new AbortController();
        const abort = () => controller.abort(options.signal?.reason);
        options.signal?.addEventListener("abort", abort, { once: true });
        if (options.signal?.aborted) {
            abort();
        }

        const timer =
            timeout > 0
                ? setTimeout(() => controller.abort(new ProtocolError("WebTransport connection timed out")), timeout)
                : undefined;
        let transport: WebTransport | undefined;
        try {
            controller.signal.throwIfAborted();
            transport = new WebTransport(url, { serverCertificateHashes: options.serverCertificateHashes });
            await abortable(transport.ready, controller.signal);
            return new WebTransportConnection(transport);
        } catch (error) {
            transport?.close();
            // Suppress a ready/closed rejection even when abort won the race.
            void transport?.closed.catch(() => undefined);
            throw error;
        } finally {
            clearTimeout(timer);
            options.signal?.removeEventListener("abort", abort);
        }
    }

    /**
     * Connect and open one WAMP peer, whose close also closes the connection.
     * The returned streams carry the session's RPC streams.
     */
    static async connectPeer(
        url: string,
        options: WebTransportOptions,
        serializer: Serializer,
        signal: AbortSignal,
    ): Promise<{ peer: MessagePeer; streams: MultiplexedStreams }> {
        const connection = await WebTransportConnection.connect(url, { ...options, signal });
        try {
            const peer = await connection.openPeer(serializer, signal);
            return {
                peer: {
                    send: (data) => peer.send(data),
                    receive: () => peer.receive(),
                    onDisconnect: (callback) => peer.onDisconnect(callback),
                    isConnected: () => peer.isConnected(),
                    close: async () => {
                        await peer.close().catch(() => undefined);
                        await connection.close();
                    },
                },
                streams: connection.streams,
            };
        } catch (error) {
            await connection.close();
            throw error;
        }
    }

    private async openPeer(serializer: Serializer, signal: AbortSignal): Promise<MessagePeer> {
        const stream = await abortable(
            this.openTransportStream().then(async (value) => {
                if (signal.aborted) {
                    await value.close();
                    signal.throwIfAborted();
                }

                return value;
            }),
            signal,
        );
        const peer = new RawSocketPeer(stream, serializer);
        try {
            await peer.negotiate(signal);
            return peer;
        } catch (error) {
            await peer.close();
            throw error;
        }
    }

    private async openTransportStream(): Promise<ByteStream> {
        if (this.closed) {
            throw new ProtocolError("WebTransport connection closed");
        }

        return new ByteStream(await this.transport.createBidirectionalStream());
    }

    private async receiveStreams() {
        while (!this.closed) {
            const result = await this.incoming.read().catch(() => undefined);
            if (!result || result.done) return;
            this.streams.receive(new ByteStream(result.value));
        }
    }

    async close(): Promise<void> {
        if (this.closed) {
            return;
        }

        this.closed = true;
        this.transport.close();
        await this.incoming.cancel().catch(() => undefined);
        await this.transport.closed.catch(() => undefined);
    }
}
