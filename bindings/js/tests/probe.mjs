import { check, deferred, rejects } from "./helpers.mjs";

const pause = (milliseconds) => new Promise((resolve) => setTimeout(resolve, milliseconds));

/** Exercise probes against the xconn CLI, whose `app.` role permission includes `probe`. */
export async function exerciseProbe(api, uri) {
    await exerciseMalformedReplies(api);
    if (!uri) return undefined;
    const client = new api.Client();
    const session = await client.connect(uri, "realm");
    const other = await client.connect(uri, "realm");
    try {
        await exerciseChecks(api, session, other);
        await exerciseWait(session, other);
        await exerciseWatch(api, session, other, await client.connect(uri, "realm"));
        await exerciseSlowHandler(api, session, other);
        await exerciseCancelInHandler(api, session, other);
    } finally {
        await Promise.all([session.close(), other.close()]);
    }
    await exerciseDisconnect(api, await client.connect(uri, "realm"));
    return true;
}

async function exerciseMalformedReplies({ Probe, ProtocolError, Result }) {
    const malformed = (error) => error instanceof ProtocolError;
    for (const args of [[], [1], ["true"], [true, true]]) {
        const operations = {
            call: async () => new Result(args),
            watchProbe: async (_, onResult) => onResult(new Result(args)),
            report: () => undefined,
        };
        const probe = () => new Probe(operations, "app").callees();
        await rejects(() => probe(), malformed, "malformed probe");
        await rejects(() => probe().wait(), malformed, "malformed wait");
        await rejects(() => probe().watch(() => undefined), malformed, "malformed watch");
    }
}

/** Records what a watch reports. */
function recorder() {
    const seen = [];
    let changed = deferred();
    return {
        seen,
        add(available) {
            seen.push(available);
            changed.resolve();
            changed = deferred();
        },
        async expect(...states) {
            const timeout = AbortSignal.timeout(5000);
            while (seen.length < states.length && !timeout.aborted) await Promise.race([changed.promise, pause(100)]);
            check(seen.join() === states.join(), `watch reported ${seen}, not ${states}`);
        },
    };
}

async function exerciseChecks({ ApplicationError, Result }, session, other) {
    const handler = () => new Result();
    const callees = () => session.probe("app.lamp.on").callees();
    const subscribers = () => session.probe("app.lamp.on").subscribers();
    for (const [pattern, configure] of [
        ["app.lamp.on", (request) => request],
        ["app.lamp.", (request) => request.prefix()],
        ["app..on", (request) => request.wildcard()],
    ]) {
        check((await callees()) === false && (await subscribers()) === false, "found an absent peer");
        const registration = await configure(other.register(pattern, handler));
        const subscription = await configure(other.subscribe(pattern, handler));
        check((await callees()) === true && (await subscribers()) === true, `missed ${pattern}`);
        await registration.unregister();
        await subscription.unsubscribe();
    }

    // A saved request asks again each time.
    for (const [request, make, undo] of [
        [session.probe("app.saved").callees(), () => other.register("app.saved", handler), "unregister"],
        [session.probe("app.saved").subscribers(), () => other.subscribe("app.saved", handler), "unsubscribe"],
    ]) {
        check((await request) === false, "found an absent peer");
        const found = await make();
        check((await request) === true && (await request.send()) === true, "a saved probe kept its first answer");
        await found[undo]();
        check((await request) === false, "a saved probe kept its last answer");
    }

    const registration = await session.register("app.own", handler);
    const subscription = await session.subscribe("app.own", handler);
    check((await session.probe("app.own").callees()) === true, "own registration left out");
    check((await session.probe("app.own").subscribers()) === false, "own subscription included");
    check((await other.probe("app.own").subscribers()) === true, "another session's subscription left out");
    await registration.unregister();
    await subscription.unsubscribe();

    const denied = (error) => error instanceof ApplicationError && error.message === "wamp.error.not_authorized";
    await rejects(() => session.probe("secret").callees(), denied, "denied probe");
    await rejects(() => session.probe("secret").subscribers().wait(), denied, "denied wait");
    await rejects(
        () =>
            session
                .probe("secret")
                .callees()
                .watch(() => undefined),
        denied,
        "denied watch",
    );
}

async function exerciseWait(session, other) {
    const callees = () => session.probe("app.wait").callees();
    let done = false;
    const waiting = callees()
        .wait({ timeout: 5000 })
        .then(() => (done = true));
    await pause(50);
    check(!done, "wait returned without a callee");
    const registration = await other.register("app.wait", () => undefined);
    await waiting;
    await callees().wait({ timeout: 5000 });
    await registration.unregister();

    await rejects(
        () => callees().wait({ timeout: 50 }),
        (error) => error.name === "TimeoutError",
        "wait timeout",
    );
    const controller = new AbortController();
    const reason = new Error("stop waiting");
    const aborted = callees().wait({ signal: controller.signal });
    setTimeout(() => controller.abort(reason), 50);
    await rejects(
        () => aborted,
        (error) => error === reason,
        "aborted wait",
    );
}

async function exerciseWatch({ Result }, session, other, third) {
    const handler = () => new Result();
    const states = recorder();
    const watcher = await session.probe("app.watch").subscribers().watch(states.add);
    await states.expect(false);
    const own = await session.subscribe("app.watch", handler);
    const first = await other.subscribe("app.watch", handler);
    await states.expect(false, true);
    // Another subscriber remains until the third session disconnects.
    await third.subscribe("app.watch", handler);
    await first.unsubscribe();
    await third.close();
    await states.expect(false, true, false);
    watcher.cancel();
    watcher.cancel();
    const late = await other.subscribe("app.watch", handler);
    await pause(50);
    await states.expect(false, true, false);
    await own.unsubscribe();
    await late.unsubscribe();

    const controller = new AbortController();
    const signalled = recorder();
    await session.probe("app.watch").callees().watch(signalled.add, { signal: controller.signal });
    await signalled.expect(false);
    controller.abort();
    const registration = await other.register("app.watch", handler);
    await pause(50);
    await signalled.expect(false);
    await registration.unregister();
}

async function exerciseSlowHandler({ Result }, session, other) {
    const errors = [];
    session.onError((error) => errors.push(error));
    const release = deferred();
    const states = recorder();
    let running = 0;
    const watcher = await session
        .probe("app.slow")
        .callees()
        .watch(async (available) => {
            check(++running === 1, "handler calls overlapped");
            states.add(available);
            await release.promise;
            running--;
            throw new Error("handler failed");
        });
    await states.expect(false);
    for (let i = 0; i < 50; i++) await (await other.register("app.slow", () => new Result())).unregister();
    const registration = await other.register("app.slow", () => new Result());
    check((await session.probe("app.slow").callees()) === true, "missing callee");
    release.resolve();
    // Changes that were undone meanwhile are skipped, and a failing handler does not end the watch.
    await states.expect(false, true);
    await registration.unregister();
    await states.expect(false, true, false);
    await pause(10);
    check(errors.length === 3 && errors.every((error) => error.message === "handler failed"), "handler errors lost");
    watcher.cancel();
}

/** Cancel from inside the handler while a newer state is waiting. */
async function exerciseCancelInHandler({ Result }, session, other) {
    for (const useSignal of [false, true]) {
        const controller = new AbortController();
        const release = deferred();
        const states = recorder();
        const probe = session.probe("app.cancel").callees();
        const watcher = await probe.watch(
            async (available) => {
                states.add(available);
                await release.promise;
                if (useSignal) controller.abort();
                else watcher.cancel();
            },
            { signal: controller.signal },
        );
        await states.expect(false);
        const registration = await other.register("app.cancel", () => new Result());
        check((await session.probe("app.cancel").callees()) === true, "missing callee");
        release.resolve();
        await pause(20);
        await states.expect(false);
        await registration.unregister();
    }
}

async function exerciseDisconnect({ ProtocolError }, session) {
    const states = recorder();
    const watcher = await session.probe("app.gone").callees().watch(states.add);
    await states.expect(false);
    const waiting = rejects(
        () => session.probe("app.gone").callees().wait(),
        (error) => error instanceof ProtocolError,
        "wait after a disconnect",
    );
    await session.close();
    await waiting;
    await states.expect(false);
    watcher.cancel();
    await rejects(
        () => session.probe("app.gone").callees(),
        (error) => error instanceof ProtocolError,
        "probe after a disconnect",
    );
}
