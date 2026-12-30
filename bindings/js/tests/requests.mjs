import { check, deferred, rejects } from "./helpers.mjs";

/** Exercise the request helpers against a Rust router. */
export async function exerciseRequests(api, uri) {
    if (!uri) return undefined;
    const client = new api.Client();
    const caller = await client.connect(uri, "realm");
    const callee = await client.connect(uri, "realm");
    try {
        await exerciseCallTimeout(api, caller, callee);
        await exercisePublishHelpers(caller, callee);
    } finally {
        await Promise.all([caller.close(), callee.close()]);
    }
    return true;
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
