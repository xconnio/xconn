import { IncomingStream, MultiplexedStreams, type RPCStream } from "./rpc-streams.js";
import type { ClientOptions } from "./client.js";
import { ProtocolError } from "./exception.js";
import { Inbox } from "./inbox.js";
import type { Dictionary } from "./message.js";
import { getNative, initializeWasm, rustCall } from "./native.js";
import { connectPeer, payloadBytes } from "./peer.js";
import type { MessagePeer } from "./peer.js";
import { getSubProtocol } from "./serializers.js";
import type { Payload, Serializer } from "./serializers.js";
import { Session } from "./session.js";
import type { SessionOptions } from "./session.js";
import type { BaseSession, Subscription } from "./types.js";
import { abortable, timeoutValue, waitAtMost } from "./util.js";
import type { ChannelFraming, RawSocketFraming } from "./wasm/xconn_browser.js";

// How long ICE may stay disconnected before an established connection restarts it, as in Rust.
const RESTART_DELAY = 2000;
// How long an offer waits for a first candidate to carry; the others follow it.
const BUNDLE_DELAY = 5;

function byteLength(data: string | Uint8Array): number {
    return typeof data === "string" ? new TextEncoder().encode(data).length : data.length;
}

function asError(error: unknown): Error {
    return error instanceof Error ? error : new ProtocolError(String(error));
}

/** Limits chosen for channels, read when the first chunked message arrives. */
const receiveLimits = new WeakMap<DataChannel, number>();

/** Browser-owned RTCDataChannel with Rust-owned chunk framing. */
export class DataChannel {
    readonly opened: Promise<void>;
    private readonly inbox = new Inbox<string | Uint8Array>(byteLength, 32 * 1024 * 1024, 256);
    private readonly listeners = new Set<(reason?: string) => void>();
    private decoder?: ChannelFraming;
    private encoder?: ChannelFraming;
    private writes = Promise.resolve();
    private writeError?: Error;
    private closing?: Promise<void>;
    private closed = false;
    private reading = false;
    private queuedBytes = 0;
    private queuedWrites = 0;
    private readonly bufferWaiters = new Map<symbol, number>();
    private resolveOpen!: () => void;
    private rejectOpen!: (error: Error) => void;

    /** `receiveLimit` is the most bytes `readMessage` accepts in one message. */
    constructor(
        private readonly channel: RTCDataChannel,
        receiveLimit?: number,
    ) {
        setReceiveLimit(this, receiveLimit);
        this.opened = new Promise((resolve, reject) => {
            this.resolveOpen = resolve;
            this.rejectOpen = reject;
        });
        void this.opened.catch(() => undefined);
        channel.binaryType = "arraybuffer";
        channel.addEventListener("open", this.onOpen);
        channel.addEventListener("message", this.onMessage);
        channel.addEventListener("error", this.onError);
        channel.addEventListener("close", this.onClose);
        if (channel.readyState === "open") {
            this.onOpen();
        } else if (channel.readyState === "closed") {
            this.onClose();
        }
    }

    get label(): string {
        return this.channel.label;
    }

    get protocol(): string {
        return this.channel.protocol;
    }

    isConnected(): boolean {
        return !this.closed && this.channel.readyState === "open";
    }

    private readonly onOpen = () => this.resolveOpen();

    private readonly onClose = () => this.stop(new ProtocolError("Data channel closed"));

    private readonly onError = () => {
        this.stop(new ProtocolError("Data channel failed"));
        this.channel.close();
    };

    private readonly onMessage = (event: MessageEvent) => {
        try {
            const value =
                typeof event.data === "string"
                    ? event.data
                    : event.data instanceof ArrayBuffer
                      ? new Uint8Array(event.data)
                      : undefined;
            if (value === undefined) {
                throw new ProtocolError("Unsupported data-channel packet");
            }

            if (typeof value === "string" && value.length > getNative().channel_packet_limit()) {
                throw new ProtocolError("Data-channel packet exceeds its limit");
            }

            const size = byteLength(value);
            if (size > getNative().channel_packet_limit()) {
                throw new ProtocolError("Data-channel packet exceeds its limit");
            }

            this.inbox.push(value);
        } catch (error) {
            this.stop(asError(error));
            this.channel.close();
        }
    };

    private stop(error: Error): void {
        if (this.closed) {
            return;
        }

        this.closed = true;
        this.rejectOpen(error);
        this.inbox.close(error);
        this.decoder?.free();
        this.encoder?.free();
        this.decoder = undefined;
        this.encoder = undefined;
        this.channel.removeEventListener("open", this.onOpen);
        this.channel.removeEventListener("message", this.onMessage);
        this.channel.removeEventListener("close", this.onClose);
        this.channel.removeEventListener("error", this.onError);
        for (const callback of this.listeners) {
            callback(error.message);
        }

        this.listeners.clear();
    }

    onDisconnect(callback: (reason?: string) => void): void {
        if (this.closed) {
            callback("Data channel closed");
        } else {
            this.listeners.add(callback);
        }
    }

    /** Bytes waiting in both the owned write queue and the browser transport. */
    get bufferedAmount(): number {
        return this.queuedBytes + this.channel.bufferedAmount;
    }

    /** Wait for preceding writes and browser backpressure to drain. */
    async waitBufferedBelow(threshold: number): Promise<void> {
        if (!Number.isFinite(threshold) || threshold < 0) {
            throw new RangeError("Buffer threshold must be a nonnegative finite number");
        }

        await this.writes;
        if (!this.isConnected()) {
            throw new ProtocolError("Data channel closed");
        }

        await this.bufferedBelow(threshold);
    }

    private bufferedBelow(threshold: number): Promise<void> {
        if (this.channel.bufferedAmount <= threshold) {
            return Promise.resolve();
        }

        return new Promise((resolve, reject) => {
            const token = Symbol();
            const refreshThreshold = () => {
                this.channel.bufferedAmountLowThreshold = this.bufferWaiters.size
                    ? Math.min(...this.bufferWaiters.values())
                    : 256 * 1024;
            };

            this.bufferWaiters.set(token, threshold);
            refreshThreshold();
            const cleanup = () => {
                this.channel.removeEventListener("bufferedamountlow", low);
                this.channel.removeEventListener("close", closed);
                this.bufferWaiters.delete(token);
                refreshThreshold();
            };

            const low = () => {
                if (this.channel.bufferedAmount <= threshold) {
                    cleanup();
                    resolve();
                }
            };

            const closed = () => {
                cleanup();
                reject(new ProtocolError("Data channel closed"));
            };

            this.channel.addEventListener("bufferedamountlow", low);
            this.channel.addEventListener("close", closed);
            if (this.channel.readyState === "closed") {
                closed();
            } else {
                low();
            }
        });
    }

    private async packet(data: string | Uint8Array): Promise<void> {
        const size = byteLength(data);
        if (size > getNative().channel_packet_limit()) {
            throw new ProtocolError("Data-channel packet exceeds its limit");
        }

        await this.bufferedBelow(256 * 1024);
        if (!this.isConnected()) {
            throw new ProtocolError("Data channel closed");
        }

        if (typeof data === "string") {
            this.channel.send(data);
        } else {
            this.channel.send(new Uint8Array(data));
        }
    }

    private enqueue(data: string | Uint8Array, write: (owned: string | Uint8Array) => Promise<void>): Promise<void> {
        if (this.closed || this.closing) {
            return Promise.reject(new ProtocolError("Data channel closed"));
        }

        const size = byteLength(data);
        if (this.queuedWrites >= 256 || this.queuedBytes + size > 32 * 1024 * 1024) {
            return Promise.reject(new ProtocolError("Data-channel write queue exceeded its limit"));
        }

        const owned = typeof data === "string" ? data : data.slice();
        this.queuedBytes += size;
        this.queuedWrites++;
        const result = this.writes
            .then(() => {
                if (this.closed) {
                    throw new ProtocolError("Data channel closed");
                }

                return write(owned);
            })
            .finally(() => {
                this.queuedBytes -= size;
                this.queuedWrites--;
            });
        this.writes = result.catch((error) => {
            this.writeError ??= asError(error);
            this.stop(this.writeError);
            this.channel.close();
        });
        return result;
    }

    send(data: string | Uint8Array): Promise<void> {
        return this.enqueue(data, (owned) => this.packet(owned));
    }

    private reliable(): void {
        if (!this.channel.ordered || this.channel.maxRetransmits !== null || this.channel.maxPacketLifeTime !== null) {
            throw new ProtocolError("Chunked messages require an ordered, reliable channel");
        }
    }

    writeMessage(data: Uint8Array): Promise<void> {
        this.reliable();
        return this.enqueue(data, async (owned) => {
            this.encoder ??= new (getNative().ChannelFraming)();
            const chunks = rustCall(() => this.encoder!.encode(owned as Uint8Array)) as Uint8Array[];
            for (const chunk of chunks) {
                await this.packet(chunk);
            }
        });
    }

    async receive(signal?: AbortSignal): Promise<string | Uint8Array> {
        if (this.closed) {
            throw new ProtocolError("Data channel closed");
        }

        if (this.reading) {
            throw new ProtocolError("A channel read is already pending");
        }

        this.reading = true;
        try {
            return await this.inbox.receive(signal);
        } finally {
            this.reading = false;
        }
    }

    async readMessage(signal?: AbortSignal): Promise<Uint8Array> {
        if (this.closed) {
            throw new ProtocolError("Data channel closed");
        }

        this.reliable();
        if (this.reading) {
            throw new ProtocolError("A channel read is already pending");
        }

        this.reading = true;
        try {
            this.decoder ??= new (getNative().ChannelFraming)(receiveLimits.get(this));
            for (;;) {
                const packet = await this.inbox.receive(signal);
                if (this.closed) {
                    throw new ProtocolError("Data channel closed");
                }

                if (typeof packet === "string") {
                    throw new ProtocolError("Text packet in a chunked message");
                }

                const result = rustCall(() => this.decoder!.feed(packet));
                if (result !== undefined) {
                    return result;
                }
            }
        } catch (error) {
            if (!signal?.aborted) {
                this.stop(asError(error));
                this.channel.close();
            }

            throw error;
        } finally {
            this.reading = false;
        }
    }

    /**
     * Send queued data, then close. Waits at most two seconds by default. With `timeout`, in
     * milliseconds, rejects if a write failed or some data is still queued after it; 0 does not wait.
     * The channel is closed either way.
     */
    close({ timeout }: { timeout?: number } = {}): Promise<void> {
        const milliseconds = timeoutValue(timeout ?? 2000, "close timeout");
        return (this.closing ??= (async () => {
            let timer: ReturnType<typeof setTimeout> | undefined;
            try {
                await Promise.race([
                    this.writes.then(() => {
                        if (timeout !== undefined && this.writeError) {
                            throw this.writeError;
                        }
                        return this.bufferedBelow(0);
                    }),
                    new Promise<void>((resolve, reject) => {
                        timer = setTimeout(() => {
                            if (timeout === undefined) {
                                resolve();
                            } else {
                                reject(new ProtocolError("Data channel closed before its queued data was sent"));
                            }
                        }, milliseconds);
                    }),
                ]);
            } finally {
                clearTimeout(timer);
                this.stop(new ProtocolError("Data channel closed"));
                this.channel.close();
            }
        })());
    }
}

class ChannelPeer implements MessagePeer {
    private readonly framing: RawSocketFraming;
    private accepted?: Promise<void>;

    constructor(
        private readonly channel: DataChannel,
        serializer: Serializer,
    ) {
        this.framing = new (getNative().RawSocketFraming)(
            getSubProtocol(serializer).slice("wamp.2.".length),
            getNative().channel_message_limit(),
        );
        channel.onDisconnect(() => this.framing.free());
    }

    /** Sends the handshake without waiting for its reply: HELLO may follow at once. */
    async negotiate(signal: AbortSignal, timeout: number): Promise<void> {
        await abortable(this.channel.opened, signal);
        await abortable(this.channel.send(rustCall(() => this.framing.handshake())), signal);
        this.accepted = this.accept(timeout);
        void this.accepted.catch(() => undefined);
    }

    private async accept(timeout: number): Promise<void> {
        const controller = new AbortController();
        const timer = setTimeout(() => controller.abort(new ProtocolError("WebRTC handshake timed out")), timeout);
        try {
            const response = await this.channel.receive(controller.signal);
            if (typeof response === "string") {
                throw new ProtocolError("Text RawSocket handshake");
            }

            rustCall(() => this.framing.accept_handshake(response));
        } finally {
            clearTimeout(timer);
        }
    }

    send(payload: Payload): Promise<void> {
        const data = payloadBytes(payload);
        // Zero until the handshake's reply, which receive() waits for: only HELLO goes before it.
        const limit = this.framing.send_limit();
        if (limit > 0 && data.length > limit) {
            throw new ProtocolError("WAMP payload exceeds peer limit");
        }

        return this.channel.writeMessage(data);
    }

    async receive(): Promise<Uint8Array> {
        await this.accepted;
        return this.channel.readMessage();
    }

    onDisconnect(callback: (reason?: string) => void): void {
        this.channel.onDisconnect(callback);
    }

    isConnected(): boolean {
        return this.channel.isConnected();
    }

    close(): Promise<void> {
        return this.channel.close();
    }
}

export interface WebRTCOptions extends ClientOptions {
    offerProcedure: string;
    remoteCandidatesTopic: string;
    localCandidatesTopic: string;
    iceServers?: RTCIceServer[];
    openTimeout?: number;
    handshakeTimeout?: number;
}

export interface ChannelOptions extends RTCDataChannelInit {
    openTimeout?: number;
    signal?: AbortSignal;
    /** The most bytes `readMessage` accepts in one message: 1 to 16 MiB, the default. */
    receiveLimit?: number;
}

function setReceiveLimit(channel: DataChannel, limit?: number): void {
    if (limit !== undefined) {
        receiveLimits.set(channel, limit);
    }
}

function receiveLimitValue(limit?: number): number | undefined {
    if (
        limit !== undefined &&
        !(Number.isInteger(limit) && limit >= 1 && limit <= getNative().channel_message_limit())
    ) {
        throw new RangeError("receiveLimit must be between 1 byte and 16 MiB");
    }
    return limit;
}

export class WebRTCSession extends Session {
    constructor(
        base: BaseSession,
        readonly connection: WebRTCConnection,
        options: SessionOptions = {},
    ) {
        super(base, { ...options, transport: "webrtc" });
    }
}

/** Browser ICE, DTLS and SCTP; WAMP and message framing remain in Rust/WASM. */
export class WebRTCConnection {
    private readonly streams = new MultiplexedStreams(() => this.openRPCStream());
    private readonly incoming = new Inbox<DataChannel>(() => 1, 256, 256);
    private readonly channels = new Set<DataChannel>();
    private initial?: DataChannel;
    private subscription?: Subscription;
    private closing?: Promise<void>;
    private closed = false;
    private setup?: AbortController;
    private requestID?: string;
    private publishingActive = false;
    private remoteQueued = 0;
    private remote = Promise.resolve();
    private publishing = Promise.resolve();
    private readonly remotePending: Array<[string, RTCIceCandidateInit]> = [];
    private readonly localPending: RTCIceCandidateInit[] = [];
    // Authorizes ICE restarts; absent when the provider cannot restart.
    private restartToken?: string;
    private established = false;
    // Remote candidates wait for the answer they belong to.
    private awaitingAnswer = true;
    private restarted = false;
    private stall?: ReturnType<typeof setTimeout>;
    private recovery?: Promise<void>;

    private constructor(
        private readonly peer: RTCPeerConnection,
        private signaling: Session,
        private readonly options: WebRTCOptions,
    ) {
        peer.addEventListener("datachannel", (event) => {
            const channelInfo = event.channel;
            if (channelInfo.protocol === rpcProtocol) {
                if (
                    !channelInfo.ordered ||
                    channelInfo.maxRetransmits != null ||
                    channelInfo.maxPacketLifeTime != null
                ) {
                    channelInfo.close();
                    return;
                }
                this.streams.receive(new ChannelStream(this.track(channelInfo)));
                return;
            }
            if (event.channel.protocol !== getNative().raw_channel_protocol()) {
                event.channel.close();
                return;
            }

            const channel = this.track(event.channel);
            try {
                this.incoming.push(channel);
            } catch {
                void channel.close();
                void this.close();
            }
        });
        peer.addEventListener("connectionstatechange", () => this.stateChanged());
        peer.addEventListener("icecandidate", (event) => {
            if (this.closed) {
                return;
            }

            const candidate = event.candidate?.toJSON() ?? { candidate: "" };
            if (!this.publishingActive) {
                if (this.localPending.length >= 256) {
                    void this.close();
                    return;
                }

                this.localPending.push(candidate);
            } else {
                this.publish(candidate);
            }
        });
    }

    private track(channel: RTCDataChannel, receiveLimit?: number): DataChannel {
        const wrapped = new DataChannel(channel, receiveLimit);
        this.channels.add(wrapped);
        wrapped.onDisconnect(() => this.channels.delete(wrapped));
        return wrapped;
    }

    private publish(candidate: RTCIceCandidateInit): void {
        let signaling = this.signaling;
        this.publishing = this.publishing
            .then(async () => {
                if (this.closed) {
                    return;
                }

                signaling = this.signaling;
                const json = rustCall(() => getNative().signaling_encode(candidate));
                await signaling.publish(this.options.localCandidatesTopic).args(this.requestID, json).send();
            })
            .catch(() => {
                // A closed signaling session (a network change) waits for replaceSignaling instead.
                if (signaling.isConnected()) {
                    void this.close();
                }
            });
    }

    private listen(signaling: Session, sent: () => void = () => undefined): Promise<Subscription> {
        return signaling
            .subscribe(this.options.remoteCandidatesTopic, (event) => {
                const [id, json] = event.args ?? [];
                if (typeof id === "string" && typeof json === "string") {
                    this.candidate(id, json);
                }
            })
            .onSent(sent)
            .send();
    }

    private startPublishing(): void {
        for (const candidate of this.localPending.splice(0)) {
            this.publish(candidate);
        }

        this.publishingActive = true;
    }

    // Host candidates arrive just after setLocalDescription: carry those that are ready.
    private async bundle(): Promise<RTCIceCandidateInit[]> {
        if (!this.localPending.length) {
            const first = new Promise((resolve) => this.peer.addEventListener("icecandidate", resolve, { once: true }));
            await waitAtMost(first, BUNDLE_DELAY);
        }

        return this.localPending.splice(0);
    }

    /** The answer, with the discovery values after it when `caller` asks for them. */
    private async exchange(signal: AbortSignal, caller?: number): Promise<unknown[]> {
        const offer = await abortable(this.peer.createOffer(), signal);
        await abortable(this.peer.setLocalDescription(offer), signal);
        const candidates = await abortable(this.bundle(), signal);
        const payload = rustCall(() => getNative().signaling_encode({ description: offer, candidates }));
        const call = await this.signaling
            .call(this.options.offerProcedure)
            .args(...(caller === undefined ? [payload] : [payload, caller]))
            .signal(signal)
            .stream();
        for await (const result of call.results()) {
            if (!result.progress) {
                return result.args ?? [];
            }

            // The provider's request ID, ahead of its answer: candidates can follow at once.
            const id = result.args?.[0];
            if (typeof id !== "string" || !id || this.requestID) {
                throw new ProtocolError("Invalid early signaling request ID");
            }

            this.requestID = id;
            this.startPublishing();
        }

        throw new ProtocolError("Missing WebRTC offer response");
    }

    private candidate(id: string, json: string): void {
        if (this.closed) {
            return;
        }

        if (++this.remoteQueued > 256) {
            void this.close();
            return;
        }

        // A single chain preserves ordering across early-candidate activation and live trickle.
        this.remote = this.remote
            .then(async () => {
                if (this.closed) {
                    return;
                }

                const candidate = rustCall(() => getNative().signaling_decode(json)) as RTCIceCandidateInit;
                if (typeof candidate.candidate !== "string") {
                    throw new ProtocolError("Invalid ICE candidate");
                }

                if (this.awaitingAnswer) {
                    if (this.remotePending.length >= 256) {
                        throw new ProtocolError("Too many pending ICE candidates");
                    }

                    this.remotePending.push([id, candidate]);
                } else if (id === this.requestID) {
                    await this.addRemote(candidate);
                }
            })
            .catch(() => {
                void this.close();
            })
            .finally(() => {
                this.remoteQueued--;
            });
    }

    static connect(signaling: Session, realm: string, options: WebRTCOptions): Promise<WebRTCSession> {
        return this.dial(signaling, realm, options);
    }

    /**
     * @internal A function for `realm` picks it from the provider's discovery values, which come
     * with the answer.
     */
    static async dial(
        signaling: Session,
        realm: string | ((discovery: unknown[]) => Promise<string>),
        options: WebRTCOptions,
    ): Promise<WebRTCSession> {
        if (typeof RTCPeerConnection === "undefined") {
            throw new ProtocolError("WebRTC is unavailable in this runtime");
        }

        for (const value of [options.offerProcedure, options.remoteCandidatesTopic, options.localCandidatesTopic]) {
            if (typeof value !== "string" || !value) {
                throw new ProtocolError("WebRTC offer and candidate endpoints are required");
            }
        }

        const timeout = timeoutValue(options.connectTimeout ?? 20000, "connectTimeout");
        timeoutValue(options.openTimeout ?? 20000, "openTimeout");
        timeoutValue(options.handshakeTimeout ?? 5000, "handshakeTimeout");
        const controller = new AbortController();
        const abort = () => controller.abort(options.signal?.reason);
        options.signal?.addEventListener("abort", abort, { once: true });
        if (options.signal?.aborted) {
            abort();
        }

        const timer =
            timeout > 0
                ? setTimeout(() => controller.abort(new ProtocolError("WebRTC connection timed out")), timeout)
                : undefined;
        let connection: WebRTCConnection | undefined;
        try {
            controller.signal.throwIfAborted();
            await abortable(initializeWasm(), controller.signal);
            connection = new WebRTCConnection(
                new RTCPeerConnection({ iceServers: options.iceServers }),
                signaling,
                options,
            );
            const current = connection;
            current.setup = controller;
            current.initial = current.track(current.peer.createDataChannel("data"));
            let submitted!: () => void;
            const sent = new Promise<void>((resolve) => (submitted = resolve));
            const subscribed = current.listen(signaling, submitted).then((subscription) => {
                if (current.closed) {
                    void subscription.unsubscribe().catch(() => undefined);
                } else {
                    current.subscription = subscription;
                }
            });
            // The hub handles SUBSCRIBE before the offer sent after it: no need to wait for its reply.
            const answered = Promise.race([sent, subscribed]).then(() =>
                current.exchange(
                    controller.signal,
                    typeof realm === "string" ? undefined : signaling.details.sessionID,
                ),
            );
            const [answer, ...discovery] = (await abortable(Promise.all([answered, subscribed]), controller.signal))[0];
            const target = typeof realm === "string" ? realm : await abortable(realm(discovery), controller.signal);
            if (typeof answer !== "string") {
                throw new ProtocolError("Invalid WebRTC offer response");
            }

            const response = rustCall(() => getNative().signaling_decode(answer));
            if (
                typeof response.requestID !== "string" ||
                !response.requestID ||
                (current.requestID !== undefined && current.requestID !== response.requestID) ||
                response.answer?.description?.type !== "answer"
            ) {
                throw new ProtocolError("Invalid WebRTC answer");
            }

            await abortable(current.peer.setRemoteDescription(response.answer.description), controller.signal);
            if (typeof response.restartToken === "string" && response.restartToken) {
                current.restartToken = response.restartToken;
            }

            current.remote = current.remote.then(async () => {
                current.requestID = response.requestID;
                current.awaitingAnswer = false;
                for (const candidate of response.answer.candidates ?? []) {
                    await current.peer.addIceCandidate(candidate.candidate ? candidate : null);
                }

                for (const [id, candidate] of current.remotePending.splice(0)) {
                    if (id === current.requestID) {
                        await current.peer.addIceCandidate(candidate.candidate ? candidate : null);
                    }
                }
            });
            await abortable(current.remote, controller.signal);
            current.startPublishing();
            const session = await current.openSession(target, { ...options, signal: controller.signal });
            return session;
        } catch (error) {
            await connection?.close();
            throw error;
        } finally {
            if (connection) {
                connection.setup = undefined;
            }

            clearTimeout(timer);
            options.signal?.removeEventListener("abort", abort);
        }
    }

    openSession(realm: string, options: ClientOptions = {}): Promise<WebRTCSession> {
        const streamOpener = this.streams;
        return connectPeer(
            async (serializer, signal) => {
                if (this.closed) {
                    throw new ProtocolError("WebRTC connection closed");
                }

                const channel = this.initial ?? this.track(this.peer.createDataChannel("data"));
                this.initial = undefined;
                const peer = new ChannelPeer(channel, serializer);
                try {
                    await this.waitChannel(channel, this.options.openTimeout, signal);
                    await peer.negotiate(
                        signal,
                        timeoutValue(this.options.handshakeTimeout ?? 5000, "handshakeTimeout"),
                    );
                    return peer;
                } catch (error) {
                    await peer.close();
                    throw error;
                }
            },
            realm,
            { connectTimeout: this.options.openTimeout ?? 20000, ...options },
            (base, config) => new WebRTCSession(base, this, { ...config, streamOpener }),
        );
    }

    /**
     * Moves signaling to another session of the same realm, e.g. after a network change closed the
     * previous one, and restarts ICE through it so the connection follows the new network.
     */
    async replaceSignaling(signaling: Session): Promise<void> {
        if (this.closed) {
            throw new ProtocolError("WebRTC connection closed");
        }

        const subscription = await this.listen(signaling);
        if (this.closed) {
            void subscription.unsubscribe().catch(() => undefined);
            throw new ProtocolError("WebRTC connection closed");
        }

        const previous = this.subscription;
        this.subscription = subscription;
        this.signaling = signaling;
        void previous?.unsubscribe().catch(() => undefined);
        if (this.established && this.restartToken) {
            this.recover(true);
        }
    }

    async openRPCStream(): Promise<RPCStream> {
        if (this.closed) throw new ProtocolError("WebRTC connection closed");
        const channel = this.track(
            this.peer.createDataChannel(rpcProtocol, {
                ordered: true,
                protocol: rpcProtocol,
            }),
        );
        try {
            await this.waitChannel(channel);
            return new ChannelStream(channel);
        } catch (error) {
            await channel.close();
            throw error;
        }
    }

    async openChannel(label: string, options: ChannelOptions = {}): Promise<DataChannel> {
        if (this.closed) {
            throw new ProtocolError("WebRTC connection closed");
        }

        const { signal, openTimeout, receiveLimit, ...config } = options;
        const limit = receiveLimitValue(receiveLimit);
        const channel = this.track(
            this.peer.createDataChannel(label, { ...config, protocol: getNative().raw_channel_protocol() }),
            limit,
        );
        try {
            await this.waitChannel(channel, openTimeout, signal);
            return channel;
        } catch (error) {
            await channel.close();
            throw error;
        }
    }

    async acceptChannel(
        options: Pick<ChannelOptions, "openTimeout" | "signal" | "receiveLimit"> = {},
    ): Promise<DataChannel> {
        const limit = receiveLimitValue(options.receiveLimit);
        const channel = await this.incoming.receive(options.signal);
        setReceiveLimit(channel, limit);
        try {
            await this.waitChannel(channel, options.openTimeout, options.signal);
            return channel;
        } catch (error) {
            await channel.close();
            throw error;
        }
    }

    private async waitChannel(channel: DataChannel, timeout?: number, signal?: AbortSignal): Promise<void> {
        const milliseconds = timeoutValue(timeout ?? this.options.openTimeout ?? 20000, "openTimeout");
        const controller = new AbortController();
        const abort = () => controller.abort(signal?.reason);
        signal?.addEventListener("abort", abort, { once: true });
        if (signal?.aborted) {
            abort();
        }

        const timer =
            milliseconds > 0
                ? setTimeout(() => controller.abort(new ProtocolError("Data channel open timed out")), milliseconds)
                : undefined;
        try {
            await abortable(channel.opened, controller.signal);
        } finally {
            clearTimeout(timer);
            signal?.removeEventListener("abort", abort);
        }
    }

    /**
     * The path is down, though the connection may still recover it: prefer another for new work.
     * An ICE restart reports "connecting" until the path is back.
     */
    get interrupted(): boolean {
        return this.closed || this.peer.connectionState !== "connected";
    }

    /**
     * The address of the peer, or of its TURN relay, that the connection currently sends to.
     * Undefined if the connection has no route or the browser hides the address.
     */
    async selectedRemoteAddress(): Promise<string | undefined> {
        if (this.interrupted) {
            return undefined;
        }

        const stats = (await this.peer.getStats()) as unknown as Map<string, Dictionary>;
        const reports = [...stats.values()];
        const transport = reports.find((report) => report.type === "transport" && report.selectedCandidatePairId);
        // Older Firefox versions mark the pair instead.
        const pair = transport
            ? stats.get(transport.selectedCandidatePairId)
            : reports.find((report) => report.type === "candidate-pair" && report.selected);
        return stats.get(pair?.remoteCandidateId)?.address || undefined;
    }

    /** Observe changes that can affect `interrupted`. */
    onStateChange(callback: () => void): void {
        this.peer.addEventListener("connectionstatechange", callback);
    }

    private stateChanged(): void {
        const state = this.peer.connectionState;
        if (state === "connected") {
            this.established = true;
            clearTimeout(this.stall);
            this.stall = undefined;
            return;
        }

        if (state === "closed") {
            void this.close();
            return;
        }

        if (state !== "disconnected" && state !== "failed") {
            return;
        }

        // A slow first connection is not a network change: restart only a path that worked.
        if (!this.established || !this.restartToken) {
            if (state === "failed") {
                void this.close();
            }

            return;
        }

        if (!this.recovery && !this.stall) {
            this.stall = setTimeout(
                () => {
                    this.stall = undefined;
                    this.recover();
                },
                state === "failed" ? 0 : RESTART_DELAY,
            );
        }
    }

    // Restarts ICE until the path is back, giving up (and closing) after connectTimeout.
    private recover(force = false): void {
        if (this.closed || this.recovery || (!force && this.peer.connectionState === "connected")) {
            return;
        }

        clearTimeout(this.stall);
        this.stall = undefined;
        this.recovery = (async () => {
            const deadline = Date.now() + timeoutValue(this.options.connectTimeout ?? 20000, "connectTimeout");
            while (!this.closed && Date.now() < deadline) {
                if (this.signaling.isConnected() && (await this.restart())) {
                    if (await this.waitConnected(deadline - Date.now())) {
                        return;
                    }
                } else {
                    await this.waitConnected(Math.min(RESTART_DELAY, deadline - Date.now()));
                    if (this.peer.connectionState === "connected") {
                        return;
                    }
                }
            }

            await this.close();
        })().finally(() => {
            this.recovery = undefined;
        });
    }

    // One ICE restart: new credentials offered with the token, the answer applied.
    private async restart(): Promise<boolean> {
        const deadline = timeoutValue(this.options.handshakeTimeout ?? 5000, "handshakeTimeout");
        const controller = new AbortController();
        const timer = setTimeout(() => controller.abort(new ProtocolError("ICE restart timed out")), deadline);
        this.awaitingAnswer = true;
        this.restarted = true;
        // New-generation candidates must not reach the provider before the offer they belong to.
        this.publishingActive = false;
        let answer: { description: RTCSessionDescriptionInit; candidates?: RTCIceCandidateInit[] } | undefined;
        try {
            const offer = await abortable(this.peer.createOffer({ iceRestart: true }), controller.signal);
            await abortable(this.peer.setLocalDescription(offer), controller.signal);
            const payload = rustCall(() => getNative().signaling_encode({ description: offer, candidates: [] }));
            const result = await this.signaling
                .call(`${this.options.offerProcedure}.restart`)
                .args(this.requestID, this.restartToken, payload)
                .signal(controller.signal)
                .send();
            const json = result.args?.[0];
            if (typeof json !== "string") {
                throw new ProtocolError("Invalid ICE restart response");
            }

            answer = rustCall(() => getNative().signaling_decode(json));
            if (answer?.description?.type !== "answer") {
                throw new ProtocolError("Invalid ICE restart answer");
            }

            await abortable(this.peer.setRemoteDescription(answer.description), controller.signal);
        } catch {
            answer = undefined;
            this.localPending.length = 0;
            if (!this.closed && this.peer.signalingState === "have-local-offer") {
                await this.peer.setLocalDescription({ type: "rollback" }).catch(() => undefined);
            }
        } finally {
            clearTimeout(timer);
        }

        const candidates = answer?.candidates ?? [];
        this.remote = this.remote
            .then(async () => {
                this.awaitingAnswer = false;
                for (const candidate of candidates) {
                    await this.addRemote(candidate);
                }

                for (const [id, candidate] of this.remotePending.splice(0)) {
                    if (id === this.requestID) {
                        await this.addRemote(candidate);
                    }
                }
            })
            .catch(() => undefined);
        await this.remote;
        this.startPublishing();
        return answer !== undefined;
    }

    private waitConnected(milliseconds: number): Promise<boolean> {
        return new Promise((resolve) => {
            const done = () => {
                clearTimeout(timer);
                this.peer.removeEventListener("connectionstatechange", changed);
                resolve(this.peer.connectionState === "connected" && !this.closed);
            };
            const changed = () => {
                if (this.peer.connectionState === "connected") {
                    done();
                }
            };
            const timer = setTimeout(done, Math.max(0, milliseconds));
            this.peer.addEventListener("connectionstatechange", changed);
            changed();
        });
    }

    // After a restart, a candidate of the replaced generation can be refused; that is harmless.
    private async addRemote(candidate: RTCIceCandidateInit): Promise<void> {
        try {
            await this.peer.addIceCandidate(candidate.candidate ? candidate : null);
        } catch (error) {
            if (!this.restarted) {
                throw error;
            }
        }
    }

    close(): Promise<void> {
        return (this.closing ??= (async () => {
            this.closed = true;
            clearTimeout(this.stall);
            this.setup?.abort(new ProtocolError("WebRTC connection closed"));
            this.peer.onicecandidate = null;
            this.peer.close();
            this.streams.close();
            this.incoming.close(new ProtocolError("WebRTC connection closed"));
            await Promise.allSettled([...this.channels].map((channel) => channel.close()));
            // Not awaited: a stalled signaling session may never answer.
            void this.subscription?.unsubscribe().catch(() => undefined);
            this.remotePending.length = 0;
            this.localPending.length = 0;
        })());
    }
}

/** SCTP carries independent streams; one marker distinguishes bytes from write EOF. */
const rpcProtocol = "xconn.rpc.stream.v2";

class ChannelStream extends IncomingStream implements RPCStream {
    private writes = Promise.resolve();
    private eof = false;
    private finished = false;

    constructor(private readonly channel: DataChannel) {
        super();
    }

    protected async readChunk(): Promise<Uint8Array | undefined> {
        if (this.eof) return undefined;
        const packet = await this.channel.receive();
        if (!(packet instanceof Uint8Array) || packet.length === 0 || packet.length > 16385) {
            throw new ProtocolError("Invalid RPC stream packet");
        }
        if (packet[0] === 1 && packet.length === 1) {
            this.eof = true;
            return undefined;
        }
        if (packet[0] !== 0 || packet.length === 1) throw new ProtocolError("Invalid RPC stream packet");
        return packet.subarray(1);
    }

    write(data: Uint8Array): Promise<void> {
        if (this.finished) return Promise.reject(new ProtocolError("RPC stream write side closed"));
        return (this.writes = this.writes.then(async () => {
            for (let offset = 0; offset < data.length; offset += 16384) {
                await this.channel.send(new Uint8Array([0, ...data.subarray(offset, offset + 16384)]));
            }
        }));
    }

    writeEof(): Promise<void> {
        if (!this.finished) {
            this.finished = true;
            this.writes = this.writes.then(() => this.channel.send(new Uint8Array([1])));
        }
        return this.writes;
    }

    close(): Promise<void> {
        this.remaining = undefined;
        return this.channel.close();
    }
}
