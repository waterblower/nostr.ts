import { chan } from "@blowater/csp";
import { assertEquals } from "@std/assert";
import { syncTree, type SyncTreePool } from "./sync-tree.ts";
import { type NostrEvent, NostrKind, type RelayResponse_REQ_Message } from "./nostr.ts";

function event(id: string, eTags: string[] = []): NostrEvent {
    return {
        id,
        sig: `${id}-sig`,
        pubkey: `${id}-pubkey`,
        created_at: 1,
        kind: NostrKind.TEXT_NOTE,
        tags: eTags.map((eventID) => ["e", eventID]),
        content: id,
    };
}

class TestPool implements SyncTreePool {
    readonly filters: Array<{ subID: string; filters: unknown[] }> = [];
    readonly closedSubIDs: string[] = [];
    readonly url = new URL("wss://relay.test");

    constructor(private readonly events: NostrEvent[]) {}

    getRelays() {
        return [this.url];
    }

    async newSub(subID: string, ...filters: unknown[]) {
        this.filters.push({ subID, filters });
        const stream = chan<{ res: RelayResponse_REQ_Message; url: URL }>();
        const filter = filters[0] as { ids?: string[]; "#e"?: string[] };

        queueMicrotask(async () => {
            for (const event of this.events) {
                const matchesID = filter.ids?.includes(event.id) === true;
                const matchesParent = event.tags.some((tag) => {
                    return tag[0] === "e" && filter["#e"]?.includes(tag[1]) === true;
                });

                if (matchesID || matchesParent) {
                    await stream.put({
                        res: { type: "EVENT", subID, event },
                        url: this.url,
                    });
                }
            }

            await stream.put({
                res: { type: "EOSE", subID },
                url: this.url,
            });
        });

        return {
            chan: stream,
        };
    }

    async closeSub(subID: string) {
        this.closedSubIDs.push(subID);
    }
}

Deno.test("syncTree yields root and descendants without duplicates", async () => {
    const root = event("root");
    const reply = event("reply", ["root"]);
    const sibling = event("sibling", ["root"]);
    const nestedReply = event("nested", ["root", "reply"]);
    const unrelated = event("unrelated");
    const pool = new TestPool([root, reply, sibling, nestedReply, unrelated]);

    const events = [];
    for await (const event of syncTree(root.id, pool)) {
        events.push(event.id);
    }

    assertEquals(events, ["root", "reply", "sibling", "nested"]);
    assertEquals(pool.filters.map((entry) => entry.filters), [
        [{ ids: ["root"] }],
        [{ "#e": ["root"] }],
        [{ "#e": ["reply", "sibling", "nested"] }],
    ]);
    assertEquals(pool.closedSubIDs, ["sync-tree-0", "sync-tree-1", "sync-tree-2"]);
});
