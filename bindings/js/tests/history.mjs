import { check, rejects } from "./helpers.mjs";

/** Exercise event history against the xconn CLI. */
export async function exerciseHistory(api, uri) {
    await exerciseMalformedReplies(api);
    if (!uri) return undefined;
    const client = new api.Client();
    const session = await client.connect(uri, "realm");
    const plain = await client.connect(uri, "plain");
    try {
        await exerciseFilters(session);
        await exerciseErrors(api, session, plain);
    } finally {
        await Promise.all([session.close(), plain.close()]);
    }
    return true;
}

async function exerciseFilters(session) {
    const topic = "app.history.lamp";
    for (let i = 0; i < 5; i++) {
        await session
            .publish(topic)
            .arg(i)
            .kwarg("unit", "C")
            .acknowledge()
            .discloseMe(i === 4);
        // Give each event its own timestamp, which has millisecond precision.
        await new Promise((resolve) => setTimeout(resolve, 3));
    }

    const history = () => session.history(topic);
    const events = await history();
    check(events.length === 5, `kept ${events.length} events`);
    const [, , middle, , last] = events;
    check(middle.topic === topic && middle.kwargString("unit") === "C", "event changed");
    check(Math.abs(Date.now() - middle.timestamp.getTime()) < 60_000, `timestamp changed: ${middle.timestamp}`);
    check(
        middle.publisher === undefined &&
            middle.publisherAuthid === undefined &&
            middle.publisherAuthrole === undefined,
        "undisclosed publisher shown",
    );
    const { sessionID, authid } = session.details;
    check(
        last.publisher === sessionID && last.publisherAuthid === authid && last.publisherAuthrole === "user",
        "disclosed publisher lost",
    );

    const { publication: id, timestamp: at } = middle;
    for (const [name, request, expected] of [
        ["limit", history().limit(2), "0,1"],
        ["reverse", history().reverse(), "4,3,2,1,0"],
        ["newest", history().reverse().limit(2), "4,3"],
        ["not reversed", history().reverse().reverse(false).limit(1), "0"],
        ["from publication", history().fromPublication(id), "2,3,4"],
        ["after publication", history().afterPublication(id), "3,4"],
        ["before publication", history().beforePublication(id), "0,1"],
        ["until publication", history().untilPublication(id), "0,1,2"],
        ["from time", history().fromTime(at), "2,3,4"],
        ["after time", history().afterTime(at), "3,4"],
        ["before time", history().beforeTime(at), "0,1"],
        ["until time", history().untilTime(at), "0,1,2"],
        ["combined", history().afterTime(at).untilPublication(events[3].publication), "3"],
        ["no match", history().afterPublication(last.publication), ""],
        ["no events", session.history("app.history.unused"), ""],
    ]) {
        const actual = (await request).map((event) => event.argFloat64(0)).join();
        check(actual === expected, `${name} returned ${actual}`);
    }
}

async function exerciseErrors({ ApplicationError }, session, plain) {
    for (const [request, uri] of [
        [session.history("secret"), "wamp.error.not_authorized"],
        [session.history("app.history").limit(0), "wamp.error.invalid_argument"],
        [session.history("app.history").fromPublication(-1), "wamp.error.invalid_argument"],
        [plain.history("app.history"), "wamp.error.no_such_procedure"],
    ]) {
        await rejects(
            () => request,
            (error) => error instanceof ApplicationError && error.message === uri,
            uri,
        );
    }
}

/** Read history from a peer that answers every call with these arguments. */
async function readReply({ BaseSession, JSONSerializer, Session }, args) {
    const serializer = new JSONSerializer();
    const replies = [];
    let waiting;
    class Base extends BaseSession {
        serializer = () => serializer;
        isConnected = () => true;
        onDisconnect() {}
        async close() {}
        send(payload) {
            const [code, id] = JSON.parse(payload);
            replies.push(JSON.stringify(code === 48 ? [50, id, {}, args] : [6, {}, "wamp.close.goodbye_and_out"]));
            waiting?.();
        }
        async receive() {
            if (!replies.length) await new Promise((resolve) => (waiting = resolve));
            return replies.shift();
        }
    }
    const session = new Session(new Base());
    try {
        return await session.history("app");
    } finally {
        check(session.isConnected(), "a history reply closed the session");
        await session.close();
        serializer.free();
    }
}

async function exerciseMalformedReplies(api) {
    const event = { publication: 1, topic: "app", timestamp: "2026-12-30T10:00:00.123Z" };
    const [minimal] = await readReply(api, [[event]]);
    check(
        minimal.publication === 1 &&
            minimal.timestamp.getTime() === Date.UTC(2026, 11, 30, 10, 0, 0, 123) &&
            minimal.args.length === 0 &&
            Object.keys(minimal.kwargs).length === 0 &&
            minimal.publisher === undefined &&
            minimal.publisherAuthid === undefined &&
            minimal.publisherAuthrole === undefined,
        "event without optional fields changed",
    );
    const [offset] = await readReply(api, [[{ ...event, timestamp: "2026-12-31T03:30:00+05:30" }]]);
    check(offset.timestamp.getTime() === Date.UTC(2026, 11, 30, 22), `time zone lost: ${offset.timestamp}`);
    check((await readReply(api, [[]])).length === 0, "empty history refused");
    for (const args of [
        [],
        [null],
        [[], []],
        [[null]],
        [[{}]],
        ...Object.entries({
            publication: ["1", 1.5, true, null],
            topic: [1, null],
            timestamp: ["yesterday", "0", "2026-12-31", "2026-02-30T00:00:00Z", 1, null],
            args: ["text", {}, null],
            kwargs: ["text", [], null],
            publisher: [true, "1", 1.5, null],
            publisher_authid: [1, null],
            publisher_authrole: [1, null],
        }).flatMap(([key, values]) => values.map((value) => [[{ ...event, [key]: value }]])),
    ]) {
        await rejects(
            () => readReply(api, args),
            (error) => error instanceof api.ProtocolError,
            `malformed history ${JSON.stringify(args)}`,
        );
    }
}
