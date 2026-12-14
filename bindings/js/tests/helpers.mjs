export function check(condition, message) {
    if (!condition) throw new Error(message);
}

export function deferred() {
    let resolve, reject;
    const promise = new Promise((yes, no) => {
        resolve = yes;
        reject = no;
    });
    return { promise, resolve, reject };
}

export async function rejects(action, predicate, message) {
    try {
        await action();
    } catch (error) {
        check(predicate(error), `${message}: unexpected ${String(error)}`);
        return error;
    }
    throw new Error(`${message}: operation succeeded`);
}

export function rejectsWithMessage(operation, fragment) {
    return rejects(operation, (error) => String(error).includes(fragment), `Expected rejection: ${fragment}`);
}
