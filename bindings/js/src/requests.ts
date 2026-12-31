import type { Call, StreamOptions } from "./call.js";
import type { HistoricalEvent } from "./history.js";
import { ProtocolError } from "./exception.js";
import { timeoutValue } from "./util.js";
import type { Dictionary } from "./message.js";
import type { CallControl, EventHandler, InvocationHandler, Registration, Result, Subscription } from "./types.js";

export interface RequestOperations {
    call(
        procedure: string,
        args: unknown[],
        kwargs: Dictionary,
        options: Dictionary,
        control: CallControl,
    ): Promise<Result>;
    stream(
        procedure: string,
        args: unknown[],
        kwargs: Dictionary,
        options: Dictionary,
        control: CallControl,
        stream: StreamOptions,
    ): Promise<Call>;
    publish(topic: string, args: unknown[], kwargs: Dictionary, options: Dictionary): Promise<void | null>;
    /** Open a watching probe. Settles only when it ends, always with an error. */
    watchProbe(args: unknown[], onResult: (result: Result) => void, control: CallControl): Promise<never>;
    history(topic: string, filters: Dictionary): Promise<HistoricalEvent[]>;
    report(error: unknown): void;
    register(procedure: string, handler: InvocationHandler, options: Dictionary): Promise<Registration>;
    subscribe(topic: string, handler: EventHandler, options: Dictionary, sent?: () => void): Promise<Subscription>;
}

/** Configure an operation, then await it or call send(). */
export abstract class Request<T> implements PromiseLike<T> {
    protected readonly requestOptions: Dictionary = {};
    private completion?: Promise<T>;
    private streaming = false;

    protected abstract run(): Promise<T>;

    send(): Promise<T> {
        if (this.streaming) {
            return Promise.reject(new Error("Request already started with stream()"));
        }
        if (this.completion) {
            return this.completion;
        }

        let resolve!: (value: Promise<T>) => void;
        let reject!: (reason: unknown) => void;
        const completion = new Promise<T>((onfulfilled, onrejected) => {
            resolve = onfulfilled;
            reject = onrejected;
        });
        // A synchronous transport hook can call send() again during dispatch.
        this.completion = completion;
        try {
            resolve(this.run());
        } catch (error) {
            reject(error);
        }
        return completion;
    }

    protected startStream(): void {
        if (this.streaming || this.completion) {
            throw new Error("Request already started");
        }
        this.streaming = true;
    }

    then<TResult1 = T, TResult2 = never>(
        onfulfilled?: ((value: T) => TResult1 | PromiseLike<TResult1>) | null,
        onrejected?: ((reason: unknown) => TResult2 | PromiseLike<TResult2>) | null,
    ): Promise<TResult1 | TResult2> {
        return this.send().then(onfulfilled, onrejected);
    }

    option(key: string, value: unknown): this {
        this.requestOptions[key] = value;
        return this;
    }

    options(values: Dictionary): this {
        Object.assign(this.requestOptions, values);
        return this;
    }
}

abstract class OutgoingRequest<T> extends Request<T> {
    protected readonly arguments: unknown[] = [];
    protected readonly keywordArguments: Dictionary = {};

    arg(value: unknown): this {
        this.arguments.push(value);
        return this;
    }

    args(...values: unknown[]): this {
        this.arguments.push(...values);
        return this;
    }

    kwarg(key: string, value: unknown): this {
        this.keywordArguments[key] = value;
        return this;
    }

    kwargs(values: Dictionary): this {
        Object.assign(this.keywordArguments, values);
        return this;
    }
}

export class CallRequest extends OutgoingRequest<Result> {
    private readonly control: CallControl = {};

    constructor(
        private readonly operations: Pick<RequestOperations, "call" | "stream">,
        private readonly procedure: string,
    ) {
        super();
    }

    timeout(milliseconds: number): this {
        this.control.timeout = milliseconds;
        return this;
    }

    /**
     * Ask the router to end the call with `wamp.error.timeout` after this time, rounded up to a millisecond.
     * Zero sets no limit. This is separate from `timeout()`, which limits how long this client waits.
     */
    callTimeout(milliseconds: number): this {
        return this.option("timeout", Math.ceil(timeoutValue(milliseconds, "call timeout")));
    }

    signal(signal: AbortSignal): this {
        this.control.signal = signal;
        return this;
    }

    async stream(options: StreamOptions = {}): Promise<Call> {
        const capacity = options.bufferSize ?? 32;

        if (!Number.isInteger(capacity) || capacity < 1 || capacity > 65536) {
            throw new ProtocolError("result buffer size must be between 1 and 65536");
        }

        if (options.progressiveInput !== undefined && typeof options.progressiveInput !== "boolean") {
            throw new TypeError("progressiveInput must be a boolean");
        }

        if (options.progressiveResults !== undefined && typeof options.progressiveResults !== "boolean") {
            throw new TypeError("progressiveResults must be a boolean");
        }

        timeoutValue(this.control.timeout ?? 0, "call timeout");
        this.startStream();
        return this.operations.stream(
            this.procedure,
            this.arguments,
            this.keywordArguments,
            this.requestOptions,
            this.control,
            options,
        );
    }

    protected run(): Promise<Result> {
        return this.operations.call(
            this.procedure,
            this.arguments,
            this.keywordArguments,
            this.requestOptions,
            this.control,
        );
    }
}

export class PublishRequest extends OutgoingRequest<void | null> {
    constructor(
        private readonly operations: Pick<RequestOperations, "publish">,
        private readonly topic: string,
    ) {
        super();
    }

    acknowledge(value = true): this {
        return this.option("acknowledge", value);
    }

    excludeMe(value = true): this {
        return this.option("exclude_me", value);
    }

    /** Ask the router to tell subscribers who published the event. */
    discloseMe(value = true): this {
        return this.option("disclose_me", value);
    }

    protected run(): Promise<void | null> {
        return this.operations.publish(this.topic, this.arguments, this.keywordArguments, this.requestOptions);
    }
}

/**
 * How the router chooses between the sessions that share a procedure.
 * The default, `single`, allows only one session to register it.
 */
export type InvocationPolicy = "single" | "first" | "last" | "roundrobin" | "random";

export class RegisterRequest extends Request<Registration> {
    constructor(
        private readonly operations: Pick<RequestOperations, "register">,
        private readonly procedure: string,
        private readonly handler: InvocationHandler,
    ) {
        super();
    }

    /** Register for every procedure that starts with the URI. */
    prefix(): this {
        return this.option("match", "prefix");
    }

    /** Register for every procedure that matches the URI, in which an empty component matches any. */
    wildcard(): this {
        return this.option("match", "wildcard");
    }

    /**
     * Let several sessions register the procedure and choose which one gets each call.
     * Every session must use the same policy.
     */
    invoke(policy: InvocationPolicy): this {
        return this.option("invoke", policy);
    }

    protected run(): Promise<Registration> {
        return this.operations.register(this.procedure, this.handler, this.requestOptions);
    }
}

export class SubscribeRequest extends Request<Subscription> {
    private sent?: () => void;

    constructor(
        private readonly operations: Pick<RequestOperations, "subscribe">,
        private readonly topic: string,
        private readonly handler: EventHandler,
    ) {
        super();
    }

    /** Subscribe to every topic that starts with the URI. */
    prefix(): this {
        return this.option("match", "prefix");
    }

    /** Subscribe to every topic that matches the URI, in which an empty component matches any. */
    wildcard(): this {
        return this.option("match", "wildcard");
    }

    /** @internal Reports that the request left, before its reply: a later request stays behind it. */
    onSent(callback: () => void): this {
        this.sent = callback;
        return this;
    }

    protected run(): Promise<Subscription> {
        return this.operations.subscribe(this.topic, this.handler, this.requestOptions, this.sent);
    }
}
