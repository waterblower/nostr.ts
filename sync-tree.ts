import type { NostrEvent, NostrFilter, RelayResponse_REQ_Message } from "./nostr.ts";

type SyncTreeMessage = RelayResponse_REQ_Message | {
    res: RelayResponse_REQ_Message;
    url?: URL;
};

type SyncTreeSubscription = {
    chan: AsyncIterable<SyncTreeMessage>;
};

export type SyncTreePool = {
    newSub(
        subID: string,
        ...filters: NostrFilter[]
    ): Promise<Error | SyncTreeSubscription>;
    closeSub(subID: string): Promise<unknown>;
    getRelays?(): Iterable<unknown>;
};

function relayCount(pool: SyncTreePool) {
    if (pool.getRelays == undefined) {
        return 1;
    }

    return Array.from(pool.getRelays()).length;
}

function responseFromMessage(msg: SyncTreeMessage) {
    if ("res" in msg) {
        return msg.res;
    }

    return msg;
}

function relayKeyFromMessage(msg: SyncTreeMessage) {
    if ("res" in msg) {
        return msg.url?.toString();
    }

    return undefined;
}

async function* collectEvents(
    pool: SyncTreePool,
    subID: string,
    filter: NostrFilter,
): AsyncGenerator<NostrEvent> {
    const expectedEOSE = relayCount(pool);
    if (expectedEOSE === 0) {
        return;
    }

    const subscription = await pool.newSub(subID, filter);
    if (subscription instanceof Error) {
        throw subscription;
    }

    let eoseCount = 0;
    const eoseRelays = new Set<string>();

    try {
        for await (const msg of subscription.chan) {
            const response = responseFromMessage(msg);

            if (response.type === "EVENT") {
                yield response.event;
            }

            if (response.type === "EOSE") {
                const relayKey = relayKeyFromMessage(msg);
                if (relayKey == undefined) {
                    eoseCount++;
                } else {
                    eoseRelays.add(relayKey);
                    eoseCount = eoseRelays.size;
                }
                if (eoseCount >= expectedEOSE) {
                    break;
                }
            }
        }
    } finally {
        await pool.closeSub(subID);
    }
}

export async function* syncTree(
    eventID: string,
    pool: SyncTreePool,
): AsyncGenerator<NostrEvent> {
    const seen = new Set<string>();
    const queue: string[] = [];
    let subIndex = 0;

    const visit = function* (event: NostrEvent): Generator<NostrEvent> {
        if (seen.has(event.id)) {
            return;
        }

        seen.add(event.id);
        queue.push(event.id);
        yield event;
    };

    for await (const event of collectEvents(pool, `sync-tree-${subIndex++}`, { ids: [eventID] })) {
        yield* visit(event);
    }

    while (queue.length > 0) {
        const parents = queue.splice(0, queue.length);
        for await (const event of collectEvents(pool, `sync-tree-${subIndex++}`, { "#e": parents })) {
            yield* visit(event);
        }
    }
}
