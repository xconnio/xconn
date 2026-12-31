import { ProtocolError } from "./exception.js";
import { Request, type RequestOperations } from "./requests.js";
import type { CallControl, Result } from "./types.js";

type ProbeOperations = Pick<RequestOperations, "call" | "watchProbe" | "report">;

/** An open watch started by `ProbeRequest.watch()`. */
export interface ProbeWatcher {
    /** End the watch. A handler call that is running finishes. */
    cancel(): void;
}

/** Choose what to probe a URI for. */
export class Probe {
    constructor(
        private readonly operations: ProbeOperations,
        private readonly uri: string,
    ) {}

    /** Look for a callee that a call to this procedure can reach. */
    callees(): ProbeRequest {
        return new ProbeRequest(this.operations, this.uri, "callees");
    }

    /** Look for another session subscribed to this topic, directly or by a pattern. */
    subscribers(): ProbeRequest {
        return new ProbeRequest(this.operations, this.uri, "subscribers");
    }
}

function available(result: Result): boolean {
    const [value] = result.args;
    if (result.args.length !== 1 || typeof value !== "boolean") {
        throw new ProtocolError("Invalid probe result");
    }
    return value;
}

/** Await it to check once, or use `wait()` or `watch()`. */
export class ProbeRequest extends Request<boolean> {
    private readonly args: unknown[];

    constructor(
        private readonly operations: ProbeOperations,
        uri: string,
        kind: "callees" | "subscribers",
    ) {
        super();
        this.args = [uri, kind];
    }

    /** Checks again each time, because availability changes. Other requests keep their first outcome. */
    override send(): Promise<boolean> {
        return this.run();
    }

    protected async run(): Promise<boolean> {
        return available(await this.operations.call("io.xconn.probe", this.args, {}, {}, {}));
    }

    /**
     * Wait until there is a callee or subscriber, and return at once if there already is.
     * Rejects with a `TimeoutError` after `timeout` milliseconds; 0, the default, sets no limit.
     */
    wait({ timeout, signal }: CallControl = {}): Promise<void> {
        const found = new AbortController();
        return new Promise((resolve, reject) => {
            this.operations
                .watchProbe(
                    this.args,
                    (result) => {
                        if (available(result)) {
                            resolve();
                            found.abort();
                        }
                    },
                    { timeout, signal: signal ? AbortSignal.any([signal, found.signal]) : found.signal },
                )
                .catch(reject);
        });
    }

    /**
     * Call `handler` with whether there is a callee or subscriber, then with each change. Calls
     * never overlap, and changes that are undone while the handler runs are skipped.
     * The watch ends when it is cancelled, `signal` aborts or the session disconnects.
     */
    watch(
        handler: (available: boolean) => void | Promise<void>,
        { signal }: Pick<CallControl, "signal"> = {},
    ): Promise<ProbeWatcher> {
        const cancelled = new AbortController();
        const watcher = { cancel: () => cancelled.abort() };
        const ending = signal ? AbortSignal.any([signal, cancelled.signal]) : cancelled.signal;
        let latest: boolean | undefined;
        let last: boolean | undefined;
        let running = false;
        let ended = false;
        const deliver = async () => {
            if (running) return;
            running = true;
            // Leave the session's receive loop first.
            await Promise.resolve();
            while (!ended && !ending.aborted && latest !== undefined && latest !== last) {
                last = latest;
                try {
                    await handler(latest);
                } catch (error) {
                    this.operations.report(error);
                }
            }
            running = false;
        };
        return new Promise((resolve, reject) => {
            this.operations
                .watchProbe(
                    this.args,
                    (result) => {
                        latest = available(result);
                        resolve(watcher);
                        void deliver();
                    },
                    { signal: ending },
                )
                .catch((error) => {
                    ended = true;
                    reject(error);
                });
        });
    }
}
