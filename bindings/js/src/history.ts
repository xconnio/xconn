import { ProtocolError } from "./exception.js";
import type { Dictionary } from "./message.js";
import { Payload } from "./payload.js";
import { Request, type RequestOperations } from "./requests.js";

/** An event kept by the router. The publisher fields are undefined unless the publisher was disclosed. */
export class HistoricalEvent extends Payload {
    constructor(
        readonly publication: number,
        readonly topic: string,
        /** When the router received the publication. */
        readonly timestamp: Date,
        args: unknown[] = [],
        kwargs: Dictionary = {},
        /** The publisher's session ID. */
        readonly publisher?: number,
        readonly publisherAuthid?: string,
        readonly publisherAuthrole?: string,
    ) {
        super(args, kwargs);
    }
}

/** Convert events that Rust has decoded, or null for a malformed result. */
export function historicalEvents(events: Dictionary[] | null): HistoricalEvent[] {
    if (!events) {
        throw new ProtocolError("Invalid event history result");
    }
    return events.map(
        (fields) =>
            new HistoricalEvent(
                fields.publication,
                fields.topic,
                new Date(fields.timestamp),
                fields.args,
                fields.kwargs,
                fields.publisher,
                fields.publisher_authid,
                fields.publisher_authrole,
            ),
    );
}

/** Reads the events the router kept for a topic. An event must match every filter set. */
export class HistoryRequest extends Request<HistoricalEvent[]> {
    private readonly filters: Dictionary = {};

    constructor(
        private readonly operations: Pick<RequestOperations, "history">,
        private readonly topic: string,
    ) {
        super();
    }

    protected run(): Promise<HistoricalEvent[]> {
        return this.operations.history(this.topic, this.filters);
    }

    private filter(key: string, value: unknown): this {
        this.filters[key] = value;
        return this;
    }

    /** Return at most this many events. */
    limit(limit: number): this {
        return this.filter("limit", limit);
    }

    /** Set whether to return the newest events first. */
    reverse(reverse = true): this {
        return this.filter("reverse", reverse);
    }

    /** Return events published at or after this time. */
    fromTime(time: Date): this {
        return this.filter("from_time", time.toISOString());
    }

    /** Return events published after this time. */
    afterTime(time: Date): this {
        return this.filter("after_time", time.toISOString());
    }

    /** Return events published before this time. */
    beforeTime(time: Date): this {
        return this.filter("before_time", time.toISOString());
    }

    /** Return events published at or before this time. */
    untilTime(time: Date): this {
        return this.filter("until_time", time.toISOString());
    }

    /** Return the event with this publication ID and later ones. */
    fromPublication(publication: number): this {
        return this.filter("from_publication", publication);
    }

    /** Return events later than this publication ID. */
    afterPublication(publication: number): this {
        return this.filter("after_publication", publication);
    }

    /** Return events earlier than this publication ID. */
    beforePublication(publication: number): this {
        return this.filter("before_publication", publication);
    }

    /** Return the event with this publication ID and earlier ones. */
    untilPublication(publication: number): this {
        return this.filter("until_publication", publication);
    }
}
