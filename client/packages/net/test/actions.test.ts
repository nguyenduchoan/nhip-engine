import { Currency, ErrorCode, RoundOp } from "@bzn/protocol";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import {
  ActionMismatchError,
  type ActionSettled,
  type Connection,
  InsufficientFundsError,
  type KeyValueStorage,
  MemoryStorage,
  type PendingAction,
  PendingActionStore,
  type PendingOwner,
  PersistError,
  pendingActionsKey,
} from "../src/index.js";
import { betBody, OP_PLACE_BET } from "./support/fake-gateway.js";
import { makeRig, tick } from "./support/rig.js";

const USER = BigInt(42);
const ROOM = BigInt(7);
/** Khoá kho lệnh chờ của user 42 ở môi trường "test" (rig dùng tiền tố mặc định). */
const KEY = "bzn.pending.test.42";
const dec = new TextDecoder();

class BrowserStorage implements KeyValueStorage {
  private readonly data = new Map<string, string>();
  get length() {
    return this.data.size;
  }
  key(index: number) {
    return [...this.data.keys()][index] ?? null;
  }
  getItem(key: string) {
    return this.data.get(key) ?? null;
  }
  setItem(key: string, value: string) {
    this.data.set(key, value);
  }
  removeItem(key: string) {
    this.data.delete(key);
  }
}

function action(actionId: string): PendingAction {
  return { actionId, op: 2010, room: ROOM, body: new Uint8Array([1]), createdAt: 1 };
}

beforeEach(() => {
  vi.useFakeTimers();
});
afterEach(() => {
  vi.useRealTimers();
});

function bets(r: ReturnType<typeof makeRig>): number {
  return r.net.world.commandLog.filter((c) => c.op === OP_PLACE_BET).length;
}

async function ready(
  r: ReturnType<typeof makeRig>,
  overrides: Partial<ConstructorParameters<typeof Connection>[0]> = {},
) {
  r.net.world.set(USER, Currency.VIN, 1000, false);
  const conn = r.make(overrides);
  conn.start();
  await tick();
  expect(conn.state).toBe("ready");
  return conn;
}

describe("lệnh đang chờ (actionId lưu bền)", () => {
  it("giữ đúng nội dung đã lưu khi app dùng lại Buffer hoặc sửa bản xem trước khi gửi lại", async () => {
    const r = makeRig();
    const conn = await ready(r, { storage: new BrowserStorage() });
    r.a.failNext(OP_PLACE_BET, { kind: "error", code: ErrorCode.UNAVAILABLE, retryAfterMs: 500 });
    const body = Buffer.from(betBody("act-1", 100));
    const reply = conn.sendAction(OP_PLACE_BET, ROOM, body, "act-1");
    await tick(10);
    body.fill(0);
    conn.pendingActions()[0]?.body.fill(0);
    await tick(1000);
    await expect(reply).resolves.toBeDefined();
    const commands = r.net.world.commandLog.filter((c) => c.op === OP_PLACE_BET);
    expect(commands.map((c) => c.body)).toEqual([betBody("act-1", 100), betBody("act-1", 100)]);
    conn.stop();
  });

  it("từ chối mã phòng mất độ chính xác trước khi lưu và gửi", async () => {
    const r = makeRig();
    const conn = await ready(r);
    for (const room of [Number.MAX_SAFE_INTEGER + 1, -1n, 1n << 64n]) {
      await expect(conn.sendAction(OP_PLACE_BET, room, betBody("act-1", 100), "act-1")).rejects.toThrow();
    }
    expect(conn.pendingActionCount).toBe(0);
    expect(bets(r)).toBe(0);
    conn.stop();
  });

  it("thẻ gốc vẫn nhận kết quả khi thẻ mở sau đã xác nhận và xoá cùng một lệnh", async () => {
    const r = makeRig();
    const storage = new BrowserStorage();
    const first = await ready(r, { storage });
    r.a.failNext(OP_PLACE_BET, { kind: "silent" });
    const settled: ActionSettled[] = [];
    first.on("actionSettled", (event) => settled.push(event));
    const reply = first.sendAction(OP_PLACE_BET, ROOM, betBody("act-1", 100), "act-1");
    await tick(10);
    const second = r.make({ storage });
    second.start();
    await tick(100);
    expect(second.pendingActionCount).toBe(0);
    expect(storage.length).toBe(0);
    await tick(15000);
    expect(settled).toHaveLength(1);
    await expect(reply).resolves.toBeDefined();
    expect(r.net.world.executions.get("act-1")).toBe(1);
    expect(first.pendingActionCount).toBe(0);
    first.stop();
    second.stop();
  });

  it("giữ lại lệnh cũ sai mã để đối soát và không lặp gửi", async () => {
    const r = makeRig();
    const store = new PendingActionStore(r.storage, KEY, { environment: "test", userId: USER });
    store.add({ actionId: "x", op: RoundOp.BET, room: ROOM, body: new Uint8Array([10, 1, 121]), createdAt: 0 });
    const conn = r.make();
    const failures: string[] = [];
    conn.on("error", ({ where }) => failures.push(where));
    conn.start();
    await tick(5000);
    expect(conn.state).toBe("ready");
    expect(failures.filter((s) => s === "replay action")).toHaveLength(1);
    expect(conn.pendingActionCount).toBe(1);
    expect(r.net.world.commandLog.filter((c) => c.op === RoundOp.BET)).toHaveLength(0);
    conn.stop();
  });

  it("lưu bền TRƯỚC khi gửi, xoá khi có trả lời dứt khoát, báo đúng một lần", async () => {
    const r = makeRig();
    const order: string[] = [];
    const backing = new MemoryStorage();
    const spy: KeyValueStorage = {
      getItem: (k) => backing.getItem(k),
      setItem: (k, v) => {
        order.push(`persist(bets-on-wire=${bets(r)})`);
        backing.setItem(k, v);
      },
      removeItem: (k) => {
        order.push("remove");
        backing.removeItem(k);
      },
    };
    const conn = await ready(r, { storage: spy });
    const settled: ActionSettled[] = [];
    conn.on("actionSettled", (e) => settled.push(e));
    const reply = await Promise.all([conn.sendAction(OP_PLACE_BET, ROOM, betBody("act-1", 100), "act-1"), tick()]).then(
      ([x]) => x,
    );
    expect(dec.decode(reply.body)).toBe("OK:act-1");
    expect(order).toEqual(["persist(bets-on-wire=0)", "remove"]);
    expect(conn.pendingActionCount).toBe(0);
    expect(settled).toHaveLength(1);
    expect(settled[0]).toMatchObject({ actionId: "act-1", ok: true });
    expect(r.net.world.executions.get("act-1")).toBe(1);
    conn.stop();
  });

  it("lưu bền thất bại thì KHÔNG gửi", async () => {
    const r = makeRig();
    const storage: KeyValueStorage = {
      getItem: () => null,
      setItem: () => {
        throw new Error("QuotaExceeded");
      },
      removeItem: () => {},
    };
    const conn = await ready(r, { storage });
    await expect(conn.sendAction(OP_PLACE_BET, ROOM, betBody("act-1", 1), "act-1")).rejects.toBeInstanceOf(
      PersistError,
    );
    await tick(5000);
    expect(bets(r)).toBe(0);
    expect(conn.pendingActionCount).toBe(0);
    conn.stop();
  });

  it("INTERNAL (trả lời hỏng từ phòng): kết quả chưa rõ nên giữ lệnh và gửi lại cùng actionId", async () => {
    const r = makeRig();
    const conn = await ready(r);
    r.a.failNext(OP_PLACE_BET, { kind: "error", code: ErrorCode.INTERNAL });
    const reply = conn.sendAction(OP_PLACE_BET, ROOM, betBody("act-1", 100), "act-1");
    await tick(100);
    expect(conn.pendingActionCount).toBe(1);
    await tick(5000);
    await expect(reply).resolves.toBeDefined();
    expect(bets(r)).toBe(2);
    expect(r.net.world.executions.get("act-1")).toBe(1);
    expect(conn.pendingActionCount).toBe(0);
    conn.stop();
  });

  it("gọi lại sendAction khi đang chờ hẹn gửi lại: không gửi thêm bản thứ hai", async () => {
    const r = makeRig();
    const conn = await ready(r);
    r.a.failNext(OP_PLACE_BET, { kind: "error", code: ErrorCode.UNAVAILABLE, retryAfterMs: 1000 });
    const p1 = conn.sendAction(OP_PLACE_BET, ROOM, betBody("act-1", 100), "act-1");
    await tick(10);
    expect(bets(r)).toBe(1);
    const p2 = conn.sendAction(OP_PLACE_BET, ROOM, betBody("act-1", 100), "act-1");
    await tick(10);
    expect(bets(r)).toBe(1); // tôn trọng retry_after_ms, không gửi ngay
    await tick(1000);
    expect(bets(r)).toBe(2);
    await expect(p1).resolves.toBeDefined();
    expect(p2).toBe(p1);
    await tick(5000);
    expect(bets(r)).toBe(2);
    conn.stop();
  });

  it("không ghi được việc xoá lệnh đã xong: báo lỗi qua sự kiện error", async () => {
    const r = makeRig();
    let failWrites = false;
    const inner = new MemoryStorage();
    const storage: KeyValueStorage = {
      getItem: (k) => inner.getItem(k),
      setItem: (k, v) => {
        if (failWrites) throw new Error("disk full");
        inner.setItem(k, v);
      },
      removeItem: (k) => {
        if (failWrites) throw new Error("disk full");
        inner.removeItem(k);
      },
    };
    const conn = await ready(r, { storage });
    const errors: string[] = [];
    conn.on("error", (e) => errors.push(e.where));
    r.a.failNext(OP_PLACE_BET, { kind: "silent" });
    const reply = conn.sendAction(OP_PLACE_BET, ROOM, betBody("act-1", 100), "act-1");
    await tick(10);
    failWrites = true;
    await tick(15_000); // hết giờ, gửi lại, thành công
    await expect(reply).resolves.toBeDefined();
    expect(errors).toContain("pending-actions persist");
    expect(inner.getItem(KEY)).not.toBeNull(); // còn trong kho: lần sau gửi lại, server dedupe
    conn.stop();
  });

  it("rớt kết nối khi lệnh đang bay: gửi lại đúng body + actionId, server chạy đúng một lần", async () => {
    const r = makeRig();
    const conn = await ready(r);
    // Lệnh tới server nhưng không có trả lời (mạng rớt giữa chừng).
    r.a.failNext(OP_PLACE_BET, { kind: "silent" });
    const p = conn.sendAction(OP_PLACE_BET, ROOM, betBody("act-1", 100), "act-1");
    await tick();
    expect(bets(r)).toBe(1);
    expect(conn.pendingActionCount).toBe(1);
    r.a.dropConnections();
    await tick(2000); // nối lại (RESUME), gửi lại
    const reply = await p;
    expect(dec.decode(reply.body)).toBe("OK:act-1");
    expect(bets(r)).toBe(2);
    expect(r.net.world.executions.get("act-1")).toBe(1);
    expect(conn.pendingActionCount).toBe(0);
    const [first, second] = r.net.world.commandLog.filter((c) => c.op === OP_PLACE_BET);
    expect([...(first?.body ?? [])]).toEqual([...(second?.body ?? [])]);
    conn.stop();
  });

  it("OUTCOME_UNKNOWN giữ lệnh và gửi lại cùng actionId; server đã chạy rồi nên dedupe", async () => {
    const r = makeRig();
    const conn = await ready(r);
    const settled: ActionSettled[] = [];
    conn.on("actionSettled", (e) => settled.push(e));
    r.a.failNext(OP_PLACE_BET, { kind: "executeThenUnknown" });
    const p = conn.sendAction(OP_PLACE_BET, ROOM, betBody("act-1", 100), "act-1");
    await tick();
    expect(conn.pendingActionCount).toBe(1);
    expect(settled).toHaveLength(0);
    await tick(1000);
    const reply = await p;
    expect(dec.decode(reply.body)).toBe("OK:act-1");
    expect(r.net.world.executions.get("act-1")).toBe(1);
    expect(r.net.world.balance(USER, Currency.VIN)?.amount).toBe(BigInt(900)); // trừ một lần, không hai
    expect(settled).toHaveLength(1);
    expect(conn.pendingActionCount).toBe(0);
    conn.stop();
  });

  it("UNAVAILABLE kèm retry_after_ms: chờ đúng hạn rồi mới gửi lại", async () => {
    const r = makeRig();
    const conn = await ready(r);
    r.a.failNext(OP_PLACE_BET, { kind: "error", code: ErrorCode.UNAVAILABLE, retryAfterMs: 3000 });
    const p = conn.sendAction(OP_PLACE_BET, ROOM, betBody("act-1", 100), "act-1");
    await tick();
    expect(bets(r)).toBe(1);
    await tick(2900);
    expect(bets(r)).toBe(1);
    await tick(200);
    expect(bets(r)).toBe(2);
    expect(dec.decode((await p).body)).toBe("OK:act-1");
    expect(r.net.world.executions.get("act-1")).toBe(1);
    conn.stop();
  });

  it("RATE_LIMITED được thử lại sau retry_after_ms", async () => {
    const r = makeRig();
    const conn = await ready(r);
    r.a.rateLimitNext = 2;
    const p = conn.sendAction(OP_PLACE_BET, ROOM, betBody("act-1", 100), "act-1");
    await tick(5000);
    expect(dec.decode((await p).body)).toBe("OK:act-1");
    expect(bets(r)).toBe(3);
    expect(r.net.world.executions.get("act-1")).toBe(1);
    conn.stop();
  });

  it("hết giờ phía client: giữ lệnh và gửi lại", async () => {
    const r = makeRig();
    const conn = await ready(r, { requestTimeoutMs: 2000 });
    r.a.failNext(OP_PLACE_BET, { kind: "silent" });
    const p = conn.sendAction(OP_PLACE_BET, ROOM, betBody("act-1", 100), "act-1");
    await tick(2100);
    expect(conn.pendingActionCount).toBe(1);
    await tick(3000);
    expect(dec.decode((await p).body)).toBe("OK:act-1");
    expect(bets(r)).toBe(2);
    conn.stop();
  });

  it("lỗi nghiệp vụ dứt khoát (thiếu tiền): xoá lệnh, từ chối promise, không gửi lại", async () => {
    const r = makeRig();
    const conn = await ready(r);
    const p = conn.sendAction(OP_PLACE_BET, ROOM, betBody("act-1", 5000), "act-1");
    const assertion = expect(p).rejects.toBeInstanceOf(InsufficientFundsError);
    await tick(5000);
    await assertion;
    expect(conn.pendingActionCount).toBe(0);
    expect(bets(r)).toBe(1);
    conn.stop();
  });

  it("gọi lại sendAction cùng actionId trả cùng một promise, không gửi hai lệnh", async () => {
    const r = makeRig();
    const conn = await ready(r);
    const a = conn.sendAction(OP_PLACE_BET, ROOM, betBody("act-1", 100), "act-1");
    const b = conn.sendAction(OP_PLACE_BET, ROOM, betBody("act-1", 100), "act-1");
    // Cùng actionId nhưng nội dung khác khi lệnh còn chờ: từ chối ngay.
    await expect(conn.sendAction(OP_PLACE_BET, ROOM, betBody("act-1", 999), "act-1")).rejects.toMatchObject({
      name: "ActionMismatchError",
    });
    await tick();
    expect(b).toBe(a);
    expect(bets(r)).toBe(1);
    conn.stop();
  });

  it("khởi động lại app: Connection mới cùng storage gửi lại lệnh chưa xong, kết quả ra qua actionSettled", async () => {
    const r = makeRig();
    const first = await ready(r);
    // Mất mạng khi người chơi bấm: lệnh vào kho của tài khoản đã xác thực, chưa tới server.
    r.a.abort();
    r.b.abort();
    await tick(100);
    expect(first.state).not.toBe("ready");
    const lost = first.sendAction(OP_PLACE_BET, ROOM, betBody("act-1", 100), "act-1");
    const lostAssertion = expect(lost).rejects.toMatchObject({ name: "ClosedError" });
    await tick();
    expect(first.pendingActionCount).toBe(1);
    expect(bets(r)).toBe(0);
    first.stop(); // app bị tắt
    await lostAssertion;

    r.a.restart();
    r.b.restart();
    const second = r.make(); // app mở lại, cùng storage
    // Chưa xác thực thì chưa biết tài khoản: chưa đọc lệnh của ai.
    expect(second.pendingActionCount).toBe(0);
    expect(second.pendingOwner).toBeUndefined();
    const settled: ActionSettled[] = [];
    second.on("actionSettled", (e) => settled.push(e));
    second.start();
    await tick(2000);
    expect(second.pendingOwner).toEqual({ environment: "test", userId: USER });
    expect(settled).toHaveLength(1);
    expect(settled[0]).toMatchObject({ actionId: "act-1", ok: true });
    expect(r.net.world.executions.get("act-1")).toBe(1);
    expect(second.pendingActionCount).toBe(0);
    expect(r.storage.getItem(KEY)).toBeNull();
    second.stop();

    // Lần mở sau nữa: không còn gì để gửi.
    const third = r.make();
    third.start();
    await tick(2000);
    expect(third.state).toBe("ready");
    expect(third.pendingActionCount).toBe(0);
    expect(bets(r)).toBe(1);
    third.stop();
  });

  it("app tắt giữa lúc lệnh đã tới server: mở lại gửi lại, server dedupe (chạy một lần)", async () => {
    const r = makeRig();
    const first = await ready(r);
    r.a.failNext(OP_PLACE_BET, { kind: "executeThenUnknown" });
    first.sendAction(OP_PLACE_BET, ROOM, betBody("act-1", 100), "act-1").catch(() => {});
    await tick(1); // lệnh đã chạy ở server, client chưa kịp nhận kết quả dứt khoát
    expect(r.net.world.executions.get("act-1")).toBe(1);
    first.stop();
    const second = r.make();
    second.start();
    await tick(2000);
    expect(second.pendingActionCount).toBe(0);
    expect(r.net.world.executions.get("act-1")).toBe(1);
    expect(r.net.world.balance(USER, Currency.VIN)?.amount).toBe(BigInt(900));
    second.stop();
  });

  it("gửi lại theo thứ tự tạo lệnh sau khi nối lại", async () => {
    const r = makeRig();
    const conn = await ready(r);
    r.a.abort();
    r.b.abort();
    await tick(10);
    expect(conn.state).not.toBe("ready");
    for (const id of ["a1", "a2", "a3"]) conn.sendAction(OP_PLACE_BET, ROOM, betBody(id, 1), id).catch(() => {});
    await tick();
    expect(conn.pendingActionCount).toBe(3);
    r.a.restart();
    r.b.restart();
    await tick(3000);
    const ids = r.net.world.commandLog
      .filter((c) => c.op === OP_PLACE_BET)
      .map((c) => dec.decode(c.body).split("|")[0]);
    expect(ids).toEqual(["a1", "a2", "a3"]);
    expect(conn.pendingActionCount).toBe(0);
    conn.stop();
  });
});

describe("PendingActionStore", () => {
  const OWNER: PendingOwner = { environment: "test", userId: USER };

  it("dữ liệu hỏng được giữ lại ở khoá .corrupt, không mất lặng lẽ", () => {
    const storage = new MemoryStorage();
    storage.setItem("k", "{not json");
    const store = new PendingActionStore(storage, "k", OWNER);
    expect(store.size).toBe(0);
    expect(store.loadError).toBeDefined();
    expect(JSON.parse(storage.getItem("k.corrupt") ?? "[]")[0].raw).toBe("{not json");
    expect(storage.getItem("k")).toBeNull();
  });

  it("một mục hỏng không làm mất các lệnh khác; phần hỏng được nối thêm vào .corrupt", () => {
    const storage = new MemoryStorage();
    const good = (id: string) => ({ id, op: 2010, room: "7", body: "0aff", at: 1 });
    storage.setItem("k.corrupt", JSON.stringify([{ at: 1, raw: "lần trước" }]));
    storage.setItem(
      "k",
      JSON.stringify({
        v: 2,
        env: "test",
        user: "42",
        actions: [good("a"), { id: "bad", op: 2010, room: "7", body: "zz", at: 2 }, null, good("b")],
      }),
    );
    const store = new PendingActionStore(storage, "k", OWNER);
    expect(store.list().map((a) => a.actionId)).toEqual(["a", "b"]);
    expect(store.loadError).toBeDefined();
    const corrupt = JSON.parse(storage.getItem("k.corrupt") ?? "[]");
    expect(corrupt).toHaveLength(2);
    expect(corrupt[0].raw).toBe("lần trước");
    expect(JSON.parse(corrupt[1].raw).map((x: { id?: string } | null) => x?.id ?? null)).toEqual(["bad", null]);
  });

  it("hai thẻ cùng tài khoản không ghi đè hay xoá lệnh của nhau", () => {
    const storage = new BrowserStorage();
    const a = new PendingActionStore(storage, "k", OWNER);
    const b = new PendingActionStore(storage, "k", OWNER);
    a.add(action("x"));
    b.add(action("y"));
    expect(new PendingActionStore(storage, "k", OWNER).list().map((x) => x.actionId)).toEqual(["x", "y"]);
    expect(a.remove("x")).toBe(true);
    expect(new PendingActionStore(storage, "k", OWNER).list().map((x) => x.actionId)).toEqual(["y"]);
    expect(b.get("y")?.body).toEqual(new Uint8Array([1]));
  });

  it("kiểm nội dung theo mã ngay cả khi thẻ khác mới thêm lệnh", () => {
    const storage = new BrowserStorage();
    const a = new PendingActionStore(storage, "k", OWNER);
    const b = new PendingActionStore(storage, "k", OWNER);
    a.add(action("x"));
    expect(() => b.add({ ...action("x"), room: 8n })).toThrow(ActionMismatchError);
    expect(b.add(action("x"))).toEqual(action("x"));
    expect(a.remove("x")).toBe(true);
    b.remove("x");
    expect(storage.length).toBe(0);
  });

  it("chuyển kho cũ sang từng lệnh mà không mất biên nhận nếu ghi dở", () => {
    const storage = new BrowserStorage();
    const legacy = new MemoryStorage();
    const before = new PendingActionStore(legacy, "k", OWNER);
    before.add(action("old"));
    before.add(action("next"));
    const raw = legacy.getItem("k") ?? "";
    storage.setItem("k", raw);
    const write = storage.setItem.bind(storage);
    const spy = vi.spyOn(storage, "setItem").mockImplementation((key, value) => {
      if (key === "k.action.next") throw new Error("full");
      write(key, value);
    });
    const partial = new PendingActionStore(storage, "k", OWNER);
    expect(partial.loadError).toBeDefined();
    expect(storage.getItem("k")).toBe(raw);
    expect(() => partial.add(action("new"))).toThrow(PersistError);
    spy.mockRestore();
    const store = new PendingActionStore(storage, "k", OWNER);
    expect(store.list().map((a) => a.actionId)).toEqual(["old", "next"]);
    expect(storage.getItem("k")).toBeNull();
    expect(storage.getItem("k.action.old")).not.toBeNull();
    store.remove("old");
    store.remove("next");
    expect(new PendingActionStore(storage, "k", OWNER).size).toBe(0);
  });

  it("giữ cả hai bản khi chuyển dở gặp cùng mã khác nội dung", () => {
    const storage = new BrowserStorage();
    new PendingActionStore(storage, "k", OWNER).add(action("x"));
    const current = storage.getItem("k.action.x");
    const old = JSON.stringify({
      v: 2,
      env: "test",
      user: "42",
      actions: [{ id: "x", op: 2010, room: "7", body: "02", at: 1 }],
    });
    storage.setItem("k", old);
    const store = new PendingActionStore(storage, "k", OWNER);
    expect(store.loadError).toBeInstanceOf(ActionMismatchError);
    expect(store.size).toBe(0);
    expect(storage.getItem("k")).toBe(old);
    expect(storage.getItem("k.action.x")).toBe(current);
  });

  it("cách ly các mục trùng mã khác nội dung trong kho cũ, giữ lệnh độc lập", () => {
    const storage = new BrowserStorage();
    // Một lần chuyển dở đã ghi riêng x trước khi phát hiện bản x mâu thuẫn trong kho cũ.
    new PendingActionStore(storage, "k", OWNER).add(action("x"));
    const entry = { id: "x", op: 2010, room: "7", body: "01", at: 1 };
    const actions = [entry, { ...entry, body: "ff" }, entry, { ...entry, id: "y" }];
    storage.setItem("k", JSON.stringify({ v: 2, env: "test", user: "42", actions }));
    const store = new PendingActionStore(storage, "k", OWNER);
    expect(store.loadError).toBeInstanceOf(ActionMismatchError);
    expect(store.list()).toEqual([action("y")]);
    expect(storage.getItem("k.corrupt")).toContain("ff");
    expect(new PendingActionStore(storage, "k", OWNER).list()).toEqual([action("y")]);
  });

  it("tách thân lệnh trong kho khỏi cả đầu vào và các bản trả về cho ứng dụng", () => {
    for (const storage of [new BrowserStorage(), new MemoryStorage()]) {
      const store = new PendingActionStore(storage, "k", OWNER);
      const input = { ...action("x"), body: Buffer.from([1]) };
      const saved = store.add(input);
      input.body.fill(2);
      saved.body.fill(3);
      store.get("x")?.body.fill(4);
      store.list()[0]?.body.fill(5);
      expect(store.get("x")).toEqual(action("x"));
      store.add(action("x")).body.fill(6);
      store.add(action("y"));
      expect(store.get("x")).toEqual(action("x"));
      expect(new PendingActionStore(storage, "k", OWNER).get("x")).toEqual(action("x"));
    }
  });

  it("lỗi đọc kho khi thêm hoặc xoá không làm mất bản lưu hay kết quả đã nhận", () => {
    const storage = new BrowserStorage();
    const errors: unknown[] = [];
    const store = new PendingActionStore(storage, "k", OWNER, (e) => errors.push(e));
    store.add(action("x"));
    const read = vi.spyOn(storage, "getItem").mockImplementation(() => {
      throw new Error("blocked");
    });
    expect(() => store.add(action("y"))).toThrow(PersistError);
    expect(store.remove("x")).toBe(true);
    expect(store.size).toBe(0);
    expect(errors).toHaveLength(1);
    read.mockRestore();
    expect(new PendingActionStore(storage, "k", OWNER).list()).toEqual([action("x")]);
  });

  it("giữ thứ tự khi cùng thời điểm dù trình duyệt liệt kê khoá ngược", () => {
    const storage = new BrowserStorage();
    const store = new PendingActionStore(storage, "k", OWNER);
    store.add(action("z"));
    store.add(action("a"));
    const getKey = storage.key.bind(storage);
    vi.spyOn(storage, "key").mockImplementation((i) => getKey(storage.length - i - 1));
    expect(new PendingActionStore(storage, "k", OWNER).list().map((x) => x.actionId)).toEqual(["z", "a"]);
  });

  it("cách ly lệnh riêng sai chủ, sai khoá hoặc hỏng đúng một lần", () => {
    const storage = new BrowserStorage();
    const a = new PendingActionStore(storage, "a", OWNER);
    a.add(action("x"));
    const b = new PendingActionStore(storage, "k", OWNER);
    b.add(action("good"));
    storage.setItem("k.action.broken", "{");
    storage.setItem("k.action.wrong", storage.getItem("a.action.x") ?? "");
    const other = new PendingActionStore(storage, "other", { ...OWNER, userId: 43n });
    other.add(action("y"));
    storage.setItem("k.action.y", storage.getItem("other.action.y") ?? "");
    const restored = new PendingActionStore(storage, "k", OWNER);
    expect(restored.loadError).toBeDefined();
    expect(restored.list()).toEqual([action("good")]);
    const backup = storage.getItem("k.corrupt");
    expect(JSON.parse(backup ?? "[]")).toHaveLength(3);
    expect(new PendingActionStore(storage, "k", OWNER).loadError).toBeUndefined();
    expect(storage.getItem("k.corrupt")).toBe(backup);
    expect(storage.length).toBe(4);
  });

  it("không gửi lại lệnh có mã phòng hoặc mã lệnh ngoài phạm vi giao thức", () => {
    const storage = new BrowserStorage();
    const actions = [
      { room: "", op: 2010 },
      { room: "-1", op: 2010 },
      { room: "18446744073709551616", op: 2010 },
      { room: "1", op: 4294967296 },
    ].map((fields, i) => ({ id: String(i), body: "01", at: 1, ...fields }));
    storage.setItem("k", JSON.stringify({ v: 2, env: "test", user: "42", actions }));
    expect(new PendingActionStore(storage, "k", OWNER).size).toBe(0);
    expect(storage.getItem("k.corrupt")).toBeTruthy();
  });

  it("cách ly cả cặp hex có tiền tố hợp lệ nhưng ký tự sau hỏng", () => {
    const storage = new MemoryStorage();
    storage.setItem(
      "k",
      JSON.stringify({
        v: 2,
        env: "test",
        user: "42",
        actions: [
          { id: "bad", op: 2010, room: "7", body: "1g", at: 1 },
          { id: "good", op: 2010, room: "7", body: "1f", at: 2 },
        ],
      }),
    );
    const store = new PendingActionStore(storage, "k", OWNER);
    expect(store.list().map((a) => a.actionId)).toEqual(["good"]);
    expect(JSON.parse(storage.getItem("k.corrupt") ?? "[]")[0].raw).toContain("1g");
  });

  it("khứ hồi qua storage giữ nguyên byte của thân, room 64 bit và thứ tự; ghi rõ chủ", () => {
    const storage = new MemoryStorage();
    const a = new PendingActionStore(storage, "k", OWNER);
    const body = new Uint8Array([0, 1, 255, 128]);
    a.add({ actionId: "x", op: 2010, room: BigInt("18446744073709551615"), body, createdAt: 5 });
    a.add({ actionId: "y", op: 2011, room: BigInt(1), body: new Uint8Array(), createdAt: 6 });
    expect(JSON.parse(storage.getItem("k") ?? "{}")).toMatchObject({ v: 2, env: "test", user: "42" });
    const b = new PendingActionStore(storage, "k", OWNER);
    expect(b.list().map((x) => x.actionId)).toEqual(["x", "y"]);
    expect(b.get("x")?.room).toBe(BigInt("18446744073709551615"));
    expect([...(b.get("x")?.body ?? [])]).toEqual([0, 1, 255, 128]);
    expect(b.remove("x")).toBe(true);
    expect(b.remove("x")).toBe(false);
  });

  it("định dạng 1 (không ghi chủ) bị cách ly nguyên khối, không nạp lệnh nào", () => {
    const storage = new MemoryStorage();
    const raw = JSON.stringify({ v: 1, actions: [{ id: "a", op: 2010, room: "7", body: "0aff", at: 1 }] });
    storage.setItem("k", raw);
    const store = new PendingActionStore(storage, "k", OWNER);
    expect(store.size).toBe(0);
    expect(String(store.loadError)).toContain("định dạng 1");
    expect(storage.getItem("k")).toBeNull();
    expect(JSON.parse(storage.getItem("k.corrupt") ?? "[]")[0].raw).toBe(raw);
  });

  it("dữ liệu ghi chủ khác (môi trường hoặc tài khoản) bị cách ly, không nạp", () => {
    for (const [env, user] of [
      ["test", "43"],
      ["prod", "42"],
    ] as const) {
      const storage = new MemoryStorage();
      const actions = [{ id: "a", op: 2010, room: "7", body: "0aff", at: 1 }];
      const raw = JSON.stringify({ v: 2, env, user, actions });
      storage.setItem("k", raw);
      const store = new PendingActionStore(storage, "k", OWNER);
      expect(store.size).toBe(0);
      expect(String(store.loadError)).toContain("chủ khác");
      expect(storage.getItem("k")).toBeNull();
      expect(JSON.parse(storage.getItem("k.corrupt") ?? "[]")[0].raw).toBe(raw);
    }
  });

  it("không ghi được phần cách ly: giữ nguyên khoá chính để không mất gì, báo lỗi ghi", () => {
    const backing = new MemoryStorage();
    const raw = JSON.stringify({ v: 1, actions: [] });
    backing.setItem("k", raw);
    const persistErrors: unknown[] = [];
    const storage: KeyValueStorage = {
      getItem: (k) => backing.getItem(k),
      setItem: () => {
        throw new Error("disk full");
      },
      removeItem: (k) => backing.removeItem(k),
    };
    const store = new PendingActionStore(storage, "k", OWNER, (e) => persistErrors.push(e));
    expect(store.size).toBe(0);
    expect(store.loadError).toBeDefined();
    expect(persistErrors).toHaveLength(1);
    expect(backing.getItem("k")).toBe(raw);
  });

  it("không ghi đè dữ liệu chưa cách ly hoặc nhân bản khi không xoá được khoá cũ", () => {
    const backing = new MemoryStorage();
    const raw = JSON.stringify({ v: 1, actions: [] });
    backing.setItem("k", raw);
    let full = true;
    const storage: KeyValueStorage = {
      getItem: (key) => backing.getItem(key),
      setItem(key, value) {
        if (full && key === "k.corrupt") throw new Error("full");
        backing.setItem(key, value);
      },
      removeItem() {
        throw new Error("read-only");
      },
    };
    const store = new PendingActionStore(storage, "k", OWNER);
    expect(() => store.add({ actionId: "a", room: ROOM, op: 2010, body: new Uint8Array(), createdAt: 0 })).toThrow(
      PersistError,
    );
    expect(backing.getItem("k")).toBe(raw);
    expect(String(PendingActionStore.quarantineUnowned(storage, "k"))).toContain("không thể cách ly");
    full = false;
    for (let i = 0; i < 2; i++) {
      expect(String(PendingActionStore.quarantineUnowned(storage, "k"))).toContain("chưa xoá");
    }
    expect(JSON.parse(backing.getItem("k.corrupt") ?? "[]")).toHaveLength(1);
    expect(backing.getItem("k")).toBe(raw);
  });

  it("mỗi chủ một khoá, kể cả khi tên môi trường chứa dấu chấm hay ký tự lạ", () => {
    const key = (environment: string, user: number) =>
      pendingActionsKey("bzn.pending", { environment, userId: BigInt(user) });
    const keys = new Set([key("prod", 42), key("prod", 43), key("staging", 42), key("a.1", 2), key("a", 12)]);
    expect(keys.size).toBe(5);
    expect(key("a.1", 2)).toBe("bzn.pending.a%2E1.2");
    expect(key("x y/z", 7)).toBe("bzn.pending.x%20y%2Fz.7");
  });

  it("quarantineUnowned chuyển khoá cũ sang .corrupt rồi xoá; khoá trống thì không báo gì", () => {
    const storage = new MemoryStorage();
    expect(PendingActionStore.quarantineUnowned(storage)).toBeUndefined();
    const raw = JSON.stringify({ v: 1, actions: [{ id: "a", op: 2010, room: "7", body: "0aff", at: 1 }] });
    storage.setItem("bzn.pending-actions", raw);
    expect(PendingActionStore.quarantineUnowned(storage)).toBeInstanceOf(Error);
    expect(storage.getItem("bzn.pending-actions")).toBeNull();
    expect(JSON.parse(storage.getItem("bzn.pending-actions.corrupt") ?? "[]")[0].raw).toBe(raw);
    // Gọi lại (lần khởi động sau): không còn gì để cách ly, phần đã cách ly giữ nguyên.
    expect(PendingActionStore.quarantineUnowned(storage)).toBeUndefined();
    expect(JSON.parse(storage.getItem("bzn.pending-actions.corrupt") ?? "[]")).toHaveLength(1);
  });
});
