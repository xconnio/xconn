import { check, deferred, rejects } from "./helpers.mjs";

/** Exercise the request helpers against a Rust router. */
export async function exerciseRequests(api, uri) {
    exerciseMerging(api);
    if (!uri) return undefined;
    const client = new api.Client();
    const caller = await client.connect(uri, "realm");
    const callee = await client.connect(uri, "realm");
    try {
        await exerciseCallTimeout(api, caller, callee);
        await exercisePublishHelpers(caller, callee);
        await exerciseMatching(api, callee, caller);
        await exerciseInvocationPolicies(api, callee, caller);
    } finally {
        await Promise.all([caller.close(), callee.close()]);
    }
    return true;
}

function exerciseMerging({ CallRequest, PublishRequest, RegisterRequest, SubscribeRequest }) {
    let sent;
    const send = (...values) => {
        sent = values;
        return Promise.resolve();
    };
    const operations = { call: send, publish: send, register: send, subscribe: send };
    const handler = () => undefined;
    const call = () => new CallRequest(operations, "test");
    const publish = () => new PublishRequest(operations, "test");
    const register = () => new RegisterRequest(operations, "test", handler);
    const subscribe = () => new SubscribeRequest(operations, "test", handler);
    const sends = (request, index, expected) => {
        void request.send();
        const actual = JSON.stringify(sent[index]);
        check(actual === JSON.stringify(expected), `request sent ${actual}`);
    };

    // Calls and publications pass the URI, args, kwargs and options; the others the URI, handler and options.
    const shared = { a: 1, b: 1 };
    for (const [create, options] of [
        [call, 3],
        [publish, 3],
        [register, 2],
        [subscribe, 2],
    ]) {
        const request = create().option("a", 0).options(shared).option("b", 2).options({ c: false });
        sends(request, options, { a: 1, b: 2, c: false });
    }
    check(shared.b === 1, "a builder changed the caller's object");

    // Helpers and options follow the same rule.
    const publication = publish().acknowledge().discloseMe(false).options({ exclude_me: true, disclose_me: true });
    sends(publication.excludeMe(false), 3, { acknowledge: true, disclose_me: true, exclude_me: false });
    sends(register().prefix().invoke("last").options({ match: "wildcard" }), 2, { match: "wildcard", invoke: "last" });
    sends(subscribe().option("match", "prefix").wildcard(), 2, { match: "wildcard" });
    sends(call().callTimeout(5000).options({ x_test: 1 }), 3, { timeout: 5000, x_test: 1 });

    for (const create of [call, publish]) {
        const request = () =>
            create()
                .arg("a")
                .args("b", "c")
                .args()
                .arg("d")
                .kwarg("x", "0")
                .kwargs({ x: "1", y: "1" })
                .kwarg("y", "2")
                .kwargs({ z: false });
        sends(request(), 1, ["a", "b", "c", "d"]);
        sends(request(), 2, { x: "1", y: "2", z: false });
    }
}

async function exerciseCallTimeout({ ApplicationError, Result }, caller, callee) {
    const registration = await callee.register("requests.slow", async () => {
        await new Promise((resolve) => setTimeout(resolve, 200));
        return new Result(["done"]);
    });
    // The router takes 0 as no limit, so a shorter limit must not become 0.
    for (const limit of [0.001, 20]) {
        await rejects(
            () => caller.call("requests.slow").callTimeout(limit),
            (error) => error instanceof ApplicationError && error.message === "wamp.error.timeout",
            "router call timeout",
        );
    }
    for (const limit of [0, 10_000]) {
        const result = await caller.call("requests.slow").callTimeout(limit);
        check(result.args[0] === "done", "a call within its timeout failed");
    }
    for (const limit of [-1, NaN, Infinity]) {
        await rejects(
            async () => caller.call("requests.slow").callTimeout(limit),
            (error) => error instanceof RangeError,
            "invalid router call timeout",
        );
    }
    await registration.unregister();
}

async function exercisePublishHelpers(publisher, other) {
    const own = [];
    const others = [];
    const ownReceived = deferred();
    const othersReceived = deferred();
    const subscriptions = [
        await publisher.subscribe("requests.events", (event) => {
            own.push(event.args[0]);
            if (event.args[0] === 3) ownReceived.resolve();
        }),
        await other.subscribe("requests.events", (event) => {
            others.push([event.args[0], event.details.publisher]);
            if (event.args[0] === 3) othersReceived.resolve();
        }),
    ];
    await publisher.publish("requests.events").arg(1).acknowledge();
    await publisher.publish("requests.events").arg(2).acknowledge().excludeMe().discloseMe(false);
    await publisher.publish("requests.events").arg(3).acknowledge().excludeMe(false).discloseMe();
    await Promise.all([ownReceived.promise, othersReceived.promise]);
    check(own.join() === "3", `excludeMe changed: ${own}`);
    const expected = [
        [1, undefined],
        [2, undefined],
        [3, publisher.details.sessionID],
    ];
    check(JSON.stringify(others) === JSON.stringify(expected), `discloseMe changed: ${JSON.stringify(others)}`);
    for (const subscription of subscriptions) await subscription.unsubscribe();
}

async function exerciseMatching({ ApplicationError, Result }, session, other) {
    for (const [name, uri, configure, matching, others] of [
        ["exact", "app.lamp", (r) => r, ["app.lamp"], ["app.lamp.on", "app.lamps", "app"]],
        ["prefix", "app.lamp.", (r) => r.prefix(), ["app.lamp.on", "app.lamp.on.now"], ["app.lamp", "app.fan.on"]],
        [
            "wildcard",
            "app..on",
            (r) => r.wildcard(),
            ["app.lamp.on", "app.fan.on"],
            ["app.lamp.off", "app.on", "app.lamp.on.now"],
        ],
    ]) {
        const events = [];
        const received = deferred();
        const registration = await configure(session.register(uri, () => new Result(["done"])));
        const subscription = await configure(
            session.subscribe(uri, (event) => {
                events.push(event.args[0]);
                if (events.length === matching.length) received.resolve();
            }),
        );
        for (const uri of others) {
            await rejects(
                () => other.call(uri),
                (error) => error instanceof ApplicationError && error.message === "wamp.error.no_such_procedure",
                `${name} registration received ${uri}`,
            );
            await other.publish(uri).arg(uri).acknowledge();
        }
        for (const uri of matching) {
            check((await other.call(uri)).args[0] === "done", `${name} registration missed ${uri}`);
            await other.publish(uri).arg(uri).acknowledge();
        }
        // Events arrive in order, so the others were not delivered.
        await received.promise;
        check(events.join() === matching.join(), `${name} subscription received ${events}`);
        await registration.unregister();
        await subscription.unsubscribe();
    }
}

async function exerciseInvocationPolicies({ ApplicationError, Result }, session, other) {
    for (const [policy, expected] of [
        ["first", /^aaaa$/],
        ["last", /^bbbb$/],
        ["roundrobin", /^abab$/],
        ["random", /^[ab]{4}$/],
    ]) {
        const first = await session.register("work", () => new Result(["a"])).invoke(policy);
        const second = await other.register("work", () => new Result(["b"])).invoke(policy);
        let callees = "";
        for (let i = 0; i < 4; i++) callees += (await session.call("work")).args[0];
        check(expected.test(callees), `${policy} chose ${callees}`);
        await first.unregister();
        await second.unregister();
    }
    const single = await session.register("work", () => new Result()).invoke("single");
    await rejects(
        () => other.register("work", () => new Result()).invoke("single"),
        (error) => error instanceof ApplicationError && error.message === "wamp.error.procedure_already_exists",
        "single allowed two sessions",
    );
    await single.unregister();
}
