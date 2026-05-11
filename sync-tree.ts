import { NoteID } from "./nip19.ts";
import type { NostrEvent, NostrFilter, RelayResponse_REQ_Message } from "./nostr.ts";

type TreeSyncStream = {
    chan: AsyncIterable<{ res: RelayResponse_REQ_Message; url: URL }>;
};

export type TreeSyncPool = {
    getRelays(): Iterable<unknown>;
    newSub(
        subID: string,
        ...filters: NostrFilter[]
    ): Promise<Error | TreeSyncStream>;
    closeSub(subID: string): Promise<Error | void>;
};

function eventIDToString(eventID: NoteID | string) {
    return eventID instanceof NoteID ? eventID.hex : eventID;
}

export async function* syncTree(eventID: NoteID | string, pool: TreeSyncPool): AsyncGenerator<NostrEvent> {
    const seen = new Set<string>();
    const queried = new Set<string>();
    const queue = [eventIDToString(eventID)];
    const relayCount = Array.from(pool.getRelays()).length;
    if (relayCount === 0) {
        return;
    }

    while (queue.length > 0) {
        const id = queue.shift()!;
        if (queried.has(id)) {
            continue;
        }
        queried.add(id);

        const subID = `sync-tree:${id}:${Date.now()}:${Math.random()}`;
        const stream = await pool.newSub(
            subID,
            { ids: [id] },
            { "#e": [id] },
        );
        if (stream instanceof Error) {
            throw stream;
        }

        try {
            let eoseCount = 0;
            for await (const msg of stream.chan) {
                if (msg.res.type == "EOSE") {
                    eoseCount++;
                    if (eoseCount >= relayCount) {
                        break;
                    }
                    continue;
                }
                if (msg.res.type == "NOTICE") {
                    throw new Error(msg.res.note);
                }

                const event = msg.res.event;
                if (seen.has(event.id)) {
                    continue;
                }
                seen.add(event.id);
                queue.push(event.id);
                yield event;
            }
        } finally {
            await pool.closeSub(subID);
        }
    }
}
