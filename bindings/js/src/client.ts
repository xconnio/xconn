import { TicketAuthenticator, WAMPCRAAuthenticator, CryptoSignAuthenticator } from "./auth.js";
import type { ClientAuthenticator } from "./auth.js";
import { getSubProtocol } from "./serializers.js";
import type { Serializer } from "./serializers.js";
import { ProtocolError } from "./exception.js";
import { SocketInbox, sendPayload } from "./transport.js";
import { Session } from "./session.js";
import { connectPeer } from "./peer.js";
import type { MessagePeer } from "./peer.js";
import type { MultiplexedStreams } from "./rpc-streams.js";
import { abortable } from "./util.js";
import { WebTransportConnection } from "./webtransport.js";

/** How long WebTransport has to connect before WebSocket starts too. */
const FALLBACK_DELAY = 300;
/** How much longer WebTransport may take once WebSocket has failed. */
const WEBTRANSPORT_GRACE = 3000;

export interface ClientOptions {
    authenticator?: ClientAuthenticator;
    serializer?: Serializer;
    connectTimeout?: number;
    closeTimeout?: number;
    signal?: AbortSignal;
    webSocketFactory?: (uri: string, protocols: string[]) => WebSocket;
    /** Trust a WebTransport certificate by its SHA-256 hash, as `new WebTransport()` does. */
    serverCertificateHashes?: WebTransportHash[];
}

export class Client {
    constructor(private readonly options: ClientOptions = {}) {}

    connect(uri: string, realm: string): Promise<Session> {
        return connect(uri, realm, this.options);
    }
}

/**
 * Connect and join `realm`. An `xconn://host[:port]` URL uses WebTransport where the browser
 * has it, and WebSocket otherwise or when WebTransport doesn't connect in time. An address
 * without a scheme, such as `localhost:8080`, is an `xconn://` URL. An `https://` URL uses
 * WebTransport only. Other URLs are WebSocket URLs.
 */
export async function connect(uri: string, realm: string, options: ClientOptions = {}): Promise<Session> {
    if (!uri.includes("://")) {
        if (!uri.startsWith("[") && uri.split(":").length > 2) {
            throw new ProtocolError(`Put an IPv6 address in brackets, as in [::1]:8080: ${uri}`);
        }

        uri = `xconn://${uri}`;
    }

    if (uri.startsWith("xconn://")) {
        return connectXConn(uri, realm, options);
    }

    if (uri.startsWith("https://")) {
        return connectWebTransport(uri, realm, options);
    }

    return connectPeer(
        (serializer, signal) => webSocketPeer(uri, serializer, signal, options),
        realm,
        options,
        (base, config) => new Session(base, { ...config, transport: "websocket" }),
    );
}

async function webSocketPeer(
    uri: string,
    serializer: Serializer,
    signal: AbortSignal,
    options: ClientOptions,
): Promise<MessagePeer> {
    const subprotocol = getSubProtocol(serializer);
    const socket = options.webSocketFactory?.(uri, [subprotocol]) ?? new WebSocket(uri, [subprotocol]);
    const inbox = new SocketInbox(socket);
    try {
        await abortable(inbox.opened, signal);
        if (socket.protocol !== subprotocol) {
            throw new ProtocolError("Router did not negotiate the requested WAMP subprotocol");
        }

        return {
            send: (data) => sendPayload(socket, data),
            receive: () => inbox.receive(),
            onDisconnect: (callback) => inbox.onDisconnect(callback),
            isConnected: () => inbox.connected(),
            close: async () => {
                inbox.stop(new ProtocolError("Connection closed"));
                if (socket.readyState < WebSocket.CLOSING) {
                    socket.close();
                }
            },
        };
    } catch (error) {
        inbox.stop(new ProtocolError("Connection setup failed"));
        if (socket.readyState < WebSocket.CLOSING) {
            socket.close();
        }

        throw error;
    }
}

function connectWebTransport(uri: string, realm: string, options: ClientOptions): Promise<Session> {
    let streams: MultiplexedStreams | undefined;
    return connectPeer(
        async (serializer, signal) => {
            const connected = await WebTransportConnection.connectPeer(
                uri,
                { serverCertificateHashes: options.serverCertificateHashes, connectTimeout: 0 },
                serializer,
                signal,
            );
            streams = connected.streams;
            return connected.peer;
        },
        realm,
        options,
        (base, config) =>
            new Session(base, { ...config, transport: streams ? "webtransport" : "websocket", streamOpener: streams }),
    );
}

interface Connected {
    peer: MessagePeer;
    streams?: MultiplexedStreams;
}

/**
 * WebTransport at `https://host:port/xconn`, then WebSocket at the same address if WebTransport
 * hasn't connected within FALLBACK_DELAY. A loopback host uses the router's generated certificate
 * by its fingerprint, and plain `ws://`: its traffic stays on this machine.
 */
function connectXConn(uri: string, realm: string, options: ClientOptions): Promise<Session> {
    const url = new URL(uri);
    if (url.pathname !== "" && url.pathname !== "/") {
        throw new ProtocolError(`An xconn:// URL has no path: ${uri}`);
    }

    const authority = `${url.hostname}:${url.port || "443"}`;
    const loopback = isLoopback(url.hostname);
    const webSocketURL = `${loopback ? "ws" : "wss"}://${authority}`;
    let streams: MultiplexedStreams | undefined;
    return connectPeer(
        async (serializer, signal) => {
            if (typeof WebTransport === "undefined") {
                return webSocketPeer(webSocketURL, serializer, signal, options);
            }

            const connected = await race(authority, loopback, webSocketURL, serializer, signal, options);
            streams = connected.streams;
            return connected.peer;
        },
        realm,
        options,
        (base, config) =>
            new Session(base, { ...config, transport: streams ? "webtransport" : "websocket", streamOpener: streams }),
    );
}

async function race(
    authority: string,
    loopback: boolean,
    webSocketURL: string,
    serializer: Serializer,
    signal: AbortSignal,
    options: ClientOptions,
): Promise<Connected> {
    const webTransport = new AbortController();
    const webSocket = new AbortController();
    const abort = () => {
        webTransport.abort(signal.reason);
        webSocket.abort(signal.reason);
    };
    signal.addEventListener("abort", abort, { once: true });
    let grace: ReturnType<typeof setTimeout> | undefined;
    let winner: Connected | undefined;
    // The first to connect wins; a later one is closed.
    const claim = async (connected: Connected): Promise<Connected> => {
        if (winner) {
            await connected.peer.close().catch(() => undefined);
            throw new ProtocolError("Another transport connected first");
        }

        winner = connected;
        return connected;
    };

    try {
        const overWebTransport = (async () => {
            const serverCertificateHashes =
                options.serverCertificateHashes ??
                (loopback ? await certificateHashes(authority, webTransport.signal) : undefined);
            return WebTransportConnection.connectPeer(
                `https://${authority}/xconn`,
                { serverCertificateHashes, connectTimeout: 0 },
                serializer,
                webTransport.signal,
            );
        })().then(claim);
        const overWebSocket = (async () => {
            await Promise.race([delay(FALLBACK_DELAY), overWebTransport.catch(() => undefined)]);
            webSocket.signal.throwIfAborted();
            if (winner) throw new ProtocolError("Another transport connected first");
            return { peer: await webSocketPeer(webSocketURL, serializer, webSocket.signal, options) };
        })()
            .catch((error: unknown) => {
                grace = setTimeout(
                    () => webTransport.abort(new ProtocolError("WebTransport got no answer")),
                    WEBTRANSPORT_GRACE,
                );
                throw error;
            })
            .then(claim);
        const connected = await Promise.any([overWebTransport, overWebSocket]).catch((error: unknown) => {
            const [first, second] = error instanceof AggregateError ? error.errors : [error, error];
            throw new ProtocolError(
                `Could not connect to ${authority}: WebTransport failed (${message(first)}), WebSocket failed (${message(second)})`,
            );
        });
        (connected.streams ? webSocket : webTransport).abort(new ProtocolError("Another transport connected first"));
        return connected;
    } finally {
        clearTimeout(grace);
        signal.removeEventListener("abort", abort);
    }
}

/** The fingerprint of a loopback router's generated WebTransport certificate, if it has one. */
async function certificateHashes(authority: string, signal: AbortSignal): Promise<WebTransportHash[] | undefined> {
    try {
        const response = await fetch(`http://${authority}/wt-cert-hash`, { signal, cache: "no-store" });
        const { hash } = (await response.json()) as { hash: string };
        const value = Uint8Array.from(atob(hash), (character) => character.charCodeAt(0));
        return [{ algorithm: "sha-256", value }];
    } catch {
        signal.throwIfAborted();
        return undefined;
    }
}

function isLoopback(hostname: string): boolean {
    const host = hostname.toLowerCase();
    return host === "localhost" || /^127\.\d+\.\d+\.\d+$/.test(host) || host === "[::1]";
}

function delay(milliseconds: number): Promise<void> {
    return new Promise((resolve) => setTimeout(resolve, milliseconds));
}

function message(error: unknown): string {
    return error instanceof Error ? error.message : String(error);
}

export function connectAnonymous(uri: string, realm: string): Promise<Session> {
    return connect(uri, realm);
}

export function connectTicket(uri: string, realm: string, authid: string, ticket: string): Promise<Session> {
    const authenticator = new TicketAuthenticator(authid, ticket, null);
    return connect(uri, realm, { authenticator }).finally(() => authenticator.free());
}

export function connectCRA(uri: string, realm: string, authid: string, secret: string): Promise<Session> {
    const authenticator = new WAMPCRAAuthenticator(authid, secret, null);
    return connect(uri, realm, { authenticator }).finally(() => authenticator.free());
}

export function connectCryptosign(uri: string, realm: string, authid: string, key: string): Promise<Session> {
    const authenticator = new CryptoSignAuthenticator(authid, key, {});
    return connect(uri, realm, { authenticator }).finally(() => authenticator.free());
}
