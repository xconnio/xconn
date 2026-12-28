import { ProtocolError } from "./exception.js";
import { ByteStream } from "./multiplex.js";
import { MultiplexedStreams } from "./rpc-streams.js";
import { abortable } from "./util.js";

// TypeScript’s DOM declarations do not yet include waitUntilAvailable.
const streamOptions: WebTransportSendStreamOptions & { waitUntilAvailable: boolean } = { waitUntilAvailable: true };

/** Browsers reach QUIC through HTTP/3 WebTransport. `connect("xconn://...")` uses this connection. */
export class WebTransportConnection {
    readonly streams = new MultiplexedStreams(() => this.open());
    private readonly incoming: ReadableStreamDefaultReader<WebTransportBidirectionalStream>;
    readonly disconnected: Promise<void>;
    private closed = false;
    private constructor(private readonly transport: WebTransport) {
        this.incoming = transport.incomingBidirectionalStreams.getReader();
        void this.receiveStreams();
        this.disconnected = transport.closed
            .catch(() => undefined)
            .then(() => {
                this.closed = true;
                this.streams.close();
            });
    }

    static async connect(
        url: string,
        signal: AbortSignal,
        serverCertificateHashes?: WebTransportHash[],
    ): Promise<WebTransportConnection> {
        if (typeof WebTransport === "undefined") {
            throw new ProtocolError("WebTransport is unavailable in this browser");
        }

        let transport: WebTransport | undefined;
        try {
            signal.throwIfAborted();
            transport = new WebTransport(url, { serverCertificateHashes });
            await abortable(transport.ready, signal);
            return new WebTransportConnection(transport);
        } catch (error) {
            transport?.close();
            // Suppress a ready/closed rejection even when abort won the race.
            void transport?.closed.catch(() => undefined);
            throw error;
        }
    }

    connected(): boolean {
        return !this.closed;
    }

    async open(): Promise<ByteStream> {
        if (this.closed) {
            throw new ProtocolError("WebTransport connection closed");
        }

        return new ByteStream(await this.transport.createBidirectionalStream(streamOptions));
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
