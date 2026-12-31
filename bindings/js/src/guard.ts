import { getNative, rustCall } from "./native.js";
import { Request, type RequestOperations } from "./requests.js";
import { Result, type Invocation, type Registration } from "./types.js";

const PROCEDURE = "io.xconn.guard.subscription.";

/** A subscription to decide on. The router supplies the identity, so the subscriber cannot forge it. */
export interface SubscriptionGuardRequest {
    /** The exact topic. */
    readonly topic: string;
    readonly sessionID: number;
    readonly authid: string;
    readonly authrole: string;
}

export type SubscriptionGuardHandler = (request: SubscriptionGuardRequest) => boolean | Promise<boolean>;

/** A declared guard. It stays active if this object is dropped. */
export class SubscriptionGuard {
    constructor(private readonly registration: Registration) {}

    /**
     * Stop guarding. The router rejects new subscriptions to the topics until another guard is
     * available, and keeps approved ones.
     */
    remove(): Promise<void> {
        return this.registration.unregister();
    }
}

/** Declares a guard for one exact topic, unless prefix() or wildcard() is set. */
export class GuardRequest extends Request<SubscriptionGuard> {
    constructor(
        private readonly operations: Pick<RequestOperations, "register">,
        private readonly topic: string,
        private readonly handler: SubscriptionGuardHandler,
    ) {
        super();
        if (typeof handler !== "function") throw new TypeError("subscription guard handler must be a function");
    }

    /** Guard every topic that starts with the URI. */
    prefix(): this {
        return this.option("match", "prefix");
    }

    /** Guard every topic that matches the URI, in which an empty component matches any. */
    wildcard(): this {
        return this.option("match", "wildcard");
    }

    protected async run(): Promise<SubscriptionGuard> {
        const { handler } = this;
        const decide = async (invocation: Invocation) => {
            // Only an explicit true approves, also for callers without type checks.
            return new Result([(await handler(guardRequest(invocation))) === true]);
        };
        return new SubscriptionGuard(
            await this.operations.register(PROCEDURE + this.topic, decide, this.requestOptions),
        );
    }
}

function guardRequest({ kwargs }: Invocation): SubscriptionGuardRequest {
    const { topic, session: sessionID, authid, authrole } = rustCall(() => getNative().guard_request(kwargs));
    return { topic, sessionID, authid, authrole };
}
