import type { ClientAuthenticator } from "./auth.js";
import { ProtocolError } from "./exception.js";
import type { Serializer } from "./serializers.js";
import type { Session } from "./session.js";
import { abortable, timeoutValue } from "./util.js";
import { WebRTCConnection } from "./webrtc.js";
import type { WebRTCSession } from "./webrtc.js";

// Realm-scoped signaling, as in crates/xconn-webrtc/src/peer.rs.
const RESOLVE = "io.xconn.peer.edge.resolve";
const OFFER = "io.xconn.peer.edge.offer";
const OFFERER_CANDIDATES = "io.xconn.peer.edge.offerer_candidates";
const ANSWERER_CANDIDATES = "io.xconn.peer.edge.answerer_candidates";
// The router of the hub answers these.
const HUB_PROCEDURES = ["io.xconn.probe", "io.xconn.history"];

export type ConnectionPath = "routed" | "direct" | "closed";

export interface ManagedPeerOptions {
    /** Called for each attempt, so renewed credentials are picked up. The manager frees the result. */
    authenticator?: () => ClientAuthenticator | Promise<ClientAuthenticator>;
    /** Called for each attempt. The manager frees the result. */
    serializer?: () => Serializer;
    /** Defaults to Google's STUN server; an empty list disables external servers. */
    iceServers?: RTCIceServer[];
    /** Bounds discovery plus connection establishment, and ICE restarts. Default 20 seconds. */
    connectTimeout?: number;
    /** Delay after the first failed attempt, doubled after each one. Default 1 second. */
    retryInterval?: number;
    /** Default 30 seconds. */
    maxRetryInterval?: number;
}

/**
 * Keeps a direct WebRTC session to the hub realm's edge next to the hub session, and selects one
 * of them for each new operation. It borrows the hub session and owns the direct ones.
 *
 * An operation stays on the session it was started on: if that session is lost it fails, and is
 * never replayed on the other. Subscriptions and registrations belong on the hub session.
 */
export class ManagedPeer {
    private readonly stopping = new AbortController();
    private readonly hubLost = new AbortController();
    private readonly callbacks: Array<(path: ConnectionPath) => void> = [];
    private readonly done: Promise<void>;
    private readonly connectTimeout: number;
    private readonly retryInterval: number;
    private readonly maxRetryInterval: number;
    private current?: WebRTCSession;
    private error?: Error;
    private reported: ConnectionPath = "routed";

    constructor(
        readonly hub: Session,
        private readonly options: ManagedPeerOptions = {},
    ) {
        this.connectTimeout = timeoutValue(options.connectTimeout ?? 20000, "connectTimeout");
        this.retryInterval = timeoutValue(options.retryInterval ?? 1000, "retryInterval");
        this.maxRetryInterval = timeoutValue(options.maxRetryInterval ?? 30000, "maxRetryInterval");
        if (!this.connectTimeout || !this.retryInterval || this.maxRetryInterval < this.retryInterval) {
            throw new RangeError("Invalid peer retry policy");
        }

        if (!hub.isConnected()) {
            throw new ProtocolError("Hub session is disconnected");
        }

        hub.onDisconnect(() => {
            this.hubLost.abort(new ProtocolError("Hub session is disconnected"));
            this.changed();
        });
        this.done = this.run();
    }

    /** The direct session, while new operations may use it: not while ICE reports it interrupted. */
    get direct(): WebRTCSession | undefined {
        const session = this.current;
        return session?.isConnected() && !session.connection.interrupted && !this.stopping.signal.aborted
            ? session
            : undefined;
    }

    /** A direct session outlives the hub session; the peer closes once neither is left. */
    get path(): ConnectionPath {
        if (this.stopping.signal.aborted || !(this.hub.isConnected() || this.current?.isConnected())) {
            return "closed";
        }

        return this.direct ? "direct" : "routed";
    }

    /** Why the last attempt failed; cleared once one succeeds. */
    get directError(): Error | undefined {
        return this.error;
    }

    onPathChange(callback: (path: ConnectionPath) => void): void {
        this.callbacks.push(callback);
    }

    /**
     * The session a new operation should use. Select once, then keep to it for all the operation
     * does. Meta procedures and signaling stay on the hub, whose identity they are about,
     * and so do probes and event history.
     */
    sessionFor(procedure = ""): Session {
        if (this.path === "closed") {
            throw new ProtocolError("Peer is closed");
        }

        if (
            procedure.startsWith("wamp.") ||
            procedure.startsWith("io.xconn.peer.") ||
            HUB_PROCEDURES.includes(procedure)
        ) {
            return this.hub;
        }

        return this.direct ?? this.hub;
    }

    /** Stops negotiating and closes the direct session. The hub session stays open. */
    close(): Promise<void> {
        this.stopping.abort(new ProtocolError("Peer is closed"));
        this.changed();
        return this.done;
    }

    private changed(): void {
        const path = this.path;
        if (path === this.reported) {
            return;
        }

        this.reported = path;
        for (const callback of [...this.callbacks]) {
            // A callback closed the peer, which has told them all.
            if (this.reported !== path) {
                return;
            }

            try {
                callback(path);
            } catch (error) {
                console.error(error);
            }
        }
    }

    private async run(): Promise<void> {
        const ended = AbortSignal.any([this.stopping.signal, this.hubLost.signal]);
        let delay = this.retryInterval;
        while (!ended.aborted) {
            try {
                await this.serve(await this.dial(ended));
                delay = this.retryInterval;
            } catch (error) {
                this.error = error instanceof Error ? error : new ProtocolError(String(error));
            }

            await new Promise<void>((resolve) => {
                const wake = () => {
                    clearTimeout(timer);
                    ended.removeEventListener("abort", wake);
                    resolve();
                };
                const timer = setTimeout(wake, delay);
                ended.addEventListener("abort", wake);
                if (ended.aborted) {
                    wake();
                }
            });
            delay = Math.min(delay * 2, this.maxRetryInterval);
        }
    }

    /** Offers a direct session for new operations until it is lost or the peer is closed. */
    private async serve(session: WebRTCSession): Promise<void> {
        this.error = undefined;
        this.current = session;
        session.connection.onStateChange(() => this.changed());
        const lost = new Promise<void>((resolve) => session.onDisconnect(() => resolve()));
        this.changed();
        await abortable(lost, this.stopping.signal).catch(() => undefined);
        this.current = undefined;
        this.changed();
        // A dead path can't answer a goodbye.
        if (!session.connection.interrupted) {
            await session.close().catch(() => undefined);
        }

        await session.connection.close();
    }

    private async resolve(signal: AbortSignal): Promise<string> {
        return this.edgeRealm((await this.hub.call(RESOLVE).signal(signal).send()).args);
    }

    /** Checks the values an edge advertises, and returns the realm to join on it. */
    private edgeRealm([transport, sessionID, realm]: unknown[]): string {
        if (transport !== "webrtc" || typeof realm !== "string") {
            throw new ProtocolError("Realm does not advertise a supported direct transport");
        }

        if (sessionID === this.hub.details.sessionID) {
            throw new ProtocolError("Realm endpoint belongs to this session");
        }

        return realm;
    }

    private async dial(ended: AbortSignal): Promise<WebRTCSession> {
        const controller = new AbortController();
        const abort = () => controller.abort(ended.reason);
        ended.addEventListener("abort", abort, { once: true });
        const timer = setTimeout(
            () => controller.abort(new ProtocolError("Direct connection timed out")),
            this.connectTimeout,
        );
        const { signal } = controller;
        let authenticator: ClientAuthenticator | undefined;
        let serializer: Serializer | undefined;
        try {
            // The offer's answer has the discovery values too. Once an attempt has failed, look first:
            // a missing or own edge then costs a call, not another ICE setup.
            if (this.error) {
                await this.resolve(signal);
            }

            const pending = Promise.resolve(this.options.authenticator?.());
            try {
                authenticator = await abortable(pending, signal);
            } catch (error) {
                void pending.then((late) => late?.free?.()).catch(() => undefined);
                throw error;
            }

            serializer = this.options.serializer?.();
            const session = await WebRTCConnection.dial(
                this.hub,
                // An edge that only answers is looked up.
                async (discovery) => (discovery.length ? this.edgeRealm(discovery) : this.resolve(signal)),
                {
                    offerProcedure: OFFER,
                    localCandidatesTopic: OFFERER_CANDIDATES,
                    remoteCandidatesTopic: ANSWERER_CANDIDATES,
                    iceServers: this.options.iceServers ?? [{ urls: "stun:stun.l.google.com:19302" }],
                    connectTimeout: this.connectTimeout,
                    // ICE takes seconds to notice a dead path; close() shouldn't wait the default 10 on one.
                    closeTimeout: 1000,
                    authenticator,
                    serializer,
                    signal,
                },
            );
            const codec = serializer;
            serializer = undefined;
            session.onDisconnect(() => codec?.free?.());
            return session;
        } finally {
            clearTimeout(timer);
            ended.removeEventListener("abort", abort);
            authenticator?.free?.();
            serializer?.free?.();
        }
    }
}
