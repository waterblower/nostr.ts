import { chan } from "@blowater/csp";
import { assertEquals } from "@std/assert";
import { syncTree, type TreeSyncPool } from "./sync-tree.ts";
import type { NostrEvent, NostrFilter, RelayResponse_REQ_Message, Tag } from "./nostr.ts";

function event(id: string, tags: Tag[] = []): NostrEvent {
    return {
        id,
        pubkey: "pubkey",
        created_at: 0,
        kind: 1,
        tags,
        content: "",
        sig: "sig",
    };
}

class MockPool implements TreeSyncPool {
    readonly closedSubs: string[] = [];
    readonly relays = [new URL("wss://relay.example")];

    constructor(private readonly events: NostrEvent[]) {}

    getRelays() {
        return this.relays.values();
    }

    async newSub(_subID: string, ...filters: NostrFilter[]) {
        const stream = chan<{ res: RelayResponse_REQ_Message; url: URL }>();
        const ids = new Set(filters.flatMap((filter) => filter.ids ?? []));
        const refs = new Set(filters.flatMap((filter) => filter["#e"] ?? []));

        (async () => {
            for (const event of this.events) {
                const matchesID = ids.has(event.id);
                const matchesRef = event.tags.some((tag) => tag[0] == "e" && refs.has(tag[1]));
                if (matchesID || matchesRef) {
                    await stream.put({
                        res: { type: "EVENT", subID: _subID, event },
                        url: this.relays[0],
                    });
                }
            }
            await stream.put({ res: { type: "EOSE", subID: _subID }, url: this.relays[0] });
        })();

        return { chan: stream };
    }

    async closeSub(subID: string) {
        this.closedSubs.push(subID);
    }
}

Deno.test("syncTree yields the root event and descendants without duplicates", async () => {
    const root = event("root");
    const child = event("child", [["e", "root"]]);
    const grandchild = event("grandchild", [["e", "root"], ["e", "child"]]);
    const unrelated = event("unrelated");
    const pool = new MockPool([root, child, grandchild, child, unrelated]);

    const synced: string[] = [];
    for await (const event of syncTree("root", pool)) {
        synced.push(event.id);
    }

    assertEquals(synced, ["root", "child", "grandchild"]);
    assertEquals(pool.closedSubs.length, 3);
});

Deno.test("syncTree closes the active subscription when the caller stops early", async () => {
    const root = event("root");
    const child = event("child", [["e", "root"]]);
    const pool = new MockPool([root, child]);

    for await (const event of syncTree("root", pool)) {
        assertEquals(event.id, "root");
        break;
    }

    assertEquals(pool.closedSubs.length, 1);
});
