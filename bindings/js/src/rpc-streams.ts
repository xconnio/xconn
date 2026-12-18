import { ProtocolError } from "./exception.js";

/** Reliable byte I/O, independent of the connection carrying it. */
export interface RPCStream {
    read(): Promise<Uint8Array | undefined>;
    write(data: Uint8Array): Promise<void>;
    writeEof(): Promise<void>;
    close(): Promise<void>;
}

type Open = () => Promise<RPCStream>;
export abstract class IncomingStream {
    protected remaining?: Uint8Array;
    protected abstract readChunk(): Promise<Uint8Array | undefined>;

    async read(): Promise<Uint8Array | undefined> {
        if (this.remaining) {
            const chunk = this.remaining;
            this.remaining = undefined;
            return chunk;
        }
        return this.readChunk();
    }

    async readStreamId(): Promise<number> {
        let id = 0;
        let shift = -7;
        for (;;) {
            const chunk = await this.read();
            if (!chunk) throw new ProtocolError("Incomplete RPC stream prefix");
            for (let i = 0; i < chunk.length; i++, shift += 7) {
                const byte = chunk[i];
                if (shift < 0) {
                    if (byte !== 1) throw new ProtocolError("Unsupported stream type");
                    continue;
                }
                id += (byte & 127) * 2 ** shift;
                if (byte < 128) {
                    if (!Number.isSafeInteger(id) || (shift && !byte)) throw new ProtocolError("Invalid stream ID");
                    if (i + 1 < chunk.length) this.remaining = chunk.subarray(i + 1);
                    return id;
                }
                if (shift >= 49) throw new ProtocolError("Invalid stream ID");
            }
        }
    }
}

type Pending = {
    timer: ReturnType<typeof setTimeout>;
} & ({ stream: RPCStream } | { resolve: (stream: RPCStream) => void; reject: (error: Error) => void });

export class MultiplexedStreams {
    private next = 0;
    private readonly pending = new Map<number, Pending>();

    constructor(private readonly open: Open) {}

    async offer() {
        const id = this.next++;
        if (!Number.isSafeInteger(id)) throw new ProtocolError("RPC stream IDs exhausted");
        const bytes = [1];
        let n = id;
        while (n >= 128) {
            bytes.push(128 + (n % 128));
            n = Math.floor(n / 128);
        }
        bytes.push(n);
        const stream = await this.open();
        try {
            await stream.write(Uint8Array.from(bytes));
            return { reference: { $s: id }, stream };
        } catch (error) {
            await stream.close();
            throw error;
        }
    }

    private closed = false;

    receive(stream: IncomingStream & RPCStream) {
        const timer = setTimeout(() => void stream.close(), 10000);
        void stream
            .readStreamId()
            .then((id) => (this.closed ? stream.close() : this.arrive(id, stream)))
            .catch(() => stream.close())
            .finally(() => clearTimeout(timer));
    }

    private arrive(id: number, stream: RPCStream) {
        const entry = this.pending.get(id);
        if (entry && "resolve" in entry) {
            clearTimeout(entry.timer);
            this.pending.delete(id);
            entry.resolve(stream);
        } else if (entry || this.pending.size >= 8192) {
            void stream.close();
        } else {
            const timer = setTimeout(() => {
                this.pending.delete(id);
                void stream.close();
            }, 30000);
            this.pending.set(id, { stream, timer });
        }
    }

    async take(reference: unknown): Promise<RPCStream> {
        if (
            typeof reference !== "object" ||
            !reference ||
            Object.keys(reference).length !== 1 ||
            !("$s" in reference)
        ) {
            throw new ProtocolError("Argument is not a stream");
        }
        const id = reference.$s;
        if (typeof id !== "number" || !Number.isSafeInteger(id) || id < 0) throw new ProtocolError("Invalid stream ID");
        const entry = this.pending.get(id);
        if (entry && "stream" in entry) {
            clearTimeout(entry.timer);
            this.pending.delete(id);
            return entry.stream;
        }
        if (entry || this.pending.size >= 8192) throw new ProtocolError("Duplicate or excess RPC stream");
        return new Promise((resolve, reject) => {
            const timer = setTimeout(() => {
                this.pending.delete(id);
                reject(new ProtocolError("RPC stream association timeout"));
            }, 30000);
            this.pending.set(id, { resolve, reject, timer });
        });
    }

    close() {
        this.closed = true;
        for (const entry of this.pending.values()) {
            clearTimeout(entry.timer);
            if ("stream" in entry) void entry.stream.close();
            else entry.reject(new ProtocolError("Connection closed"));
        }
        this.pending.clear();
    }
}
