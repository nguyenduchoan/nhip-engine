import { ActionMismatchError, PersistError } from "./errors.js";
import type { KeyValueStorage } from "./storage.js";

/** Lệnh đổi trạng thái/tiền đang chờ kết quả dứt khoát. `body` là byte của thân lệnh, đã chứa `actionId` của game. */
export interface PendingAction {
  readonly actionId: string;
  readonly op: number;
  /** 0n nếu không gắn phòng. */
  readonly room: bigint;
  readonly body: Uint8Array;
  readonly createdAt: number;
}

/**
 * Chủ của một kho lệnh chờ: môi trường server và tài khoản đã được gateway xác thực (`AuthResponse.user_id`). Lệnh chỉ
 * được gửi lại trên phiên của đúng chủ này; hai môi trường hoặc hai tài khoản trên cùng máy không bao giờ dùng chung.
 */
export interface PendingOwner {
  readonly environment: string;
  readonly userId: bigint;
}

interface StoredAction {
  id: string;
  op: number;
  room: string;
  body: string;
  at: number;
}

/** Định dạng 2: ghi rõ chủ để khi nạp chứng minh được dữ liệu thuộc đúng môi trường và tài khoản. */
interface StoredShape {
  v: 2;
  env: string;
  user: string;
  actions: StoredAction[];
  order?: number;
}

/** Khoá mặc định của bản trước (định dạng 1, không ghi chủ, dùng chung mọi tài khoản trên máy). */
export const LEGACY_PENDING_KEY = "bzn.pending-actions";

/**
 * Khoá lưu của một chủ: `<tiền tố>.<môi trường>.<userId>`. Môi trường được mã hoá (kể cả dấu chấm) nên phần cuối luôn
 * là userId thập phân và hai chủ khác nhau không bao giờ trùng khoá.
 */
export function pendingActionsKey(prefix: string, owner: PendingOwner): string {
  return `${prefix}.${encodeURIComponent(owner.environment).replaceAll(".", "%2E")}.${owner.userId.toString()}`;
}

const HEX = "0123456789abcdef".split("");

function toHex(bytes: Uint8Array): string {
  let out = "";
  for (const b of bytes) out += `${HEX[b >> 4]}${HEX[b & 15]}`;
  return out;
}

function fromHex(text: string): Uint8Array {
  if (text.length % 2 !== 0) throw new Error("hex lẻ");
  if (!/^[0-9a-f]*$/i.test(text)) throw new Error("hex sai");
  const out = new Uint8Array(text.length / 2);
  for (let i = 0; i < out.length; i++) {
    out[i] = Number.parseInt(text.slice(i * 2, i * 2 + 2), 16);
  }
  return out;
}

function copyAction(action: PendingAction): PendingAction {
  // Buffer.slice() vẫn dùng chung vùng nhớ với đầu vào.
  return { ...action, body: new Uint8Array(action.body) };
}

function sameBytes(a: Uint8Array, b: Uint8Array): boolean {
  if (a.length !== b.length) return false;
  for (let i = 0; i < a.length; i++) if (a[i] !== b[i]) return false;
  return true;
}

function requireSameAction(a: PendingAction, b: PendingAction): void {
  if (a.op !== b.op || a.room !== b.room || !sameBytes(a.body, b.body)) throw new ActionMismatchError(a.actionId);
}

function checkTarget(op: number, room: bigint): void {
  if (!Number.isInteger(op) || op <= 0 || op > 0xffffffff) throw new Error("op sai");
  if (room < BigInt(0) || room > BigInt("18446744073709551615")) throw new Error("room sai");
}

function parseStored(a: unknown): PendingAction {
  const x = a as Partial<StoredAction> | null;
  if (!x || typeof x.id !== "string" || x.id === "") throw new Error("thiếu id");
  // Mã phải dùng được trong khoá, kể cả lúc chuyển dữ liệu từ định dạng cũ.
  encodeURIComponent(x.id);
  if (typeof x.op !== "number" || typeof x.room !== "string" || !/^(0|[1-9][0-9]{0,19})$/.test(x.room)) {
    throw new Error("op/room sai");
  }
  if (typeof x.body !== "string") throw new Error("body sai");
  const room = BigInt(x.room);
  checkTarget(x.op, room);
  return {
    actionId: x.id,
    op: x.op,
    room,
    body: fromHex(x.body),
    createdAt: typeof x.at === "number" && Number.isFinite(x.at) ? x.at : 0,
  };
}

/**
 * Nối dữ liệu không dùng được vào `<key>.corrupt` (danh sách `{at, reason, raw}`), giữ các lần trước. Trả true nếu đã
 * ghi được; khi đó người gọi mới được xoá bản gốc.
 */
function quarantine(
  storage: KeyValueStorage,
  key: string,
  raw: string,
  reason: string,
  onPersistError: (error: unknown) => void,
): boolean {
  const corruptKey = `${key}.corrupt`;
  try {
    let list: unknown[];
    try {
      const old = storage.getItem(corruptKey);
      const parsed: unknown = old ? JSON.parse(old) : [];
      list = Array.isArray(parsed) ? parsed : [{ at: 0, raw: old }];
    } catch {
      list = [{ at: 0, raw: storage.getItem(corruptKey) }];
    }
    // Lần trước đã sao lưu nhưng xoá khoá chính thất bại: không nhân bản dữ liệu sau mỗi lần mở app.
    const last = list.at(-1) as { raw?: unknown; reason?: unknown } | undefined;
    if (last?.raw === raw && last.reason === reason) return true;
    list.push({ at: Date.now(), reason, raw });
    storage.setItem(corruptKey, JSON.stringify(list));
    return true;
  } catch (e) {
    onPersistError(e);
    return false;
  }
}

function messageOf(e: unknown): string {
  return e instanceof Error ? e.message : String(e);
}

/**
 * Kho lệnh đang chờ của MỘT chủ (môi trường + tài khoản), lưu bền qua `KeyValueStorage`. Kho có thể liệt kê
 * khoá lưu mỗi lệnh riêng; kho cũ không liệt kê được dùng một khoá JSON. `add` ghi
 * xuống trước khi trả về: người gọi chỉ được gửi lệnh sau khi `add` thành công. `remove` chỉ gọi khi có trả lời dứt
 * khoát. Thứ tự chèn được giữ để gửi lại theo thứ tự tạo lệnh.
 */
export class PendingActionStore {
  private readonly actions = new Map<string, PendingAction>();
  private readonly individualKeys: boolean = false;
  private nextOrder = 0;
  /**
   * Lỗi đọc dữ liệu cũ. Dữ liệu không chứng minh được thuộc chủ này (định dạng cũ, ghi chủ khác) bị cách ly nguyên
   * khối; mục hỏng bị cách ly từng mục (các lệnh còn đọc được vẫn giữ và gửi lại). Phần cách ly được NỐI THÊM vào
   * khoá `<key>.corrupt`, không ghi đè lần trước, rồi mới bỏ khỏi khoá chính để lần mở sau không cách ly lại.
   */
  readonly loadError: unknown;
  private readonly writable: boolean;

  constructor(
    private readonly storage: KeyValueStorage,
    private readonly key: string,
    readonly owner: PendingOwner,
    /** Ghi xuống kho lỗi ở chỗ không ném được cho người gọi (xoá lệnh đã xong, cách ly dữ liệu). */
    private readonly onPersistError: (error: unknown) => void = () => {},
  ) {
    let loadError: unknown;
    let moved = false;
    let movedAll = true;
    const conflicts = new Set<string>();
    try {
      this.individualKeys = typeof storage.key === "function" && typeof storage.length === "number";
      const raw = storage.getItem(key);
      if (raw !== null) {
        let entries: unknown[] | undefined;
        try {
          entries = this.entriesOf(JSON.parse(raw));
        } catch (e) {
          loadError = e;
          moved = true;
          movedAll = quarantine(storage, key, raw, messageOf(e), onPersistError) && movedAll;
        }
        if (entries) {
          const { bad, error } = this.loadEntries(entries, conflicts);
          if (bad.length > 0) {
            loadError = error;
            moved = true;
            movedAll = quarantine(storage, key, JSON.stringify(bad), "mục hỏng", onPersistError);
          }
        }
      }
      if (this.individualKeys && movedAll) {
        const error = this.loadIndividual(raw, conflicts);
        loadError ??= error;
      }
    } catch (e) {
      loadError ??= e;
      movedAll = false;
    }
    // Khi chuyển dở, bản cũ có thể mâu thuẫn với khoá riêng. Đợi lần nạp thành công để đối chiếu cả hai.
    if (!movedAll && this.individualKeys) this.actions.clear();
    this.loadError = loadError;
    // Đọc hoặc cách ly thất bại: cả lần thêm/xoá sau đó cũng không được ghi đè dữ liệu chưa sao lưu.
    this.writable = movedAll;
    // Chỉ viết lại khoá chính khi phần cách ly đã nằm an toàn ở `.corrupt`; ghi lỗi thì giữ nguyên để không mất gì.
    if (moved && movedAll && !this.individualKeys) {
      try {
        this.persist();
      } catch (e) {
        onPersistError(e);
      }
    }
  }

  /**
   * Cách ly khoá không ghi chủ (định dạng 1 của bản trước, mặc định `bzn.pending-actions`): không chứng minh được thuộc
   * môi trường và tài khoản nào nên không bao giờ gửi lại. Chuyển nguyên văn sang `<key>.corrupt` rồi xoá khoá cũ.
   * Trả lỗi mô tả để báo app; `undefined` nếu khoá không có dữ liệu.
   */
  static quarantineUnowned(
    storage: KeyValueStorage,
    key: string = LEGACY_PENDING_KEY,
    onPersistError: (error: unknown) => void = () => {},
  ): unknown {
    let raw: string | null;
    try {
      raw = storage.getItem(key);
    } catch (e) {
      return e;
    }
    if (!raw) return undefined;
    if (!quarantine(storage, key, raw, "không rõ môi trường và tài khoản", onPersistError)) {
      return new Error(`không thể cách ly lệnh chờ ở khoá ${key}; giữ nguyên, không gửi lại`);
    }
    try {
      storage.removeItem(key);
    } catch (e) {
      onPersistError(e);
      return new Error(`đã sao lưu nhưng chưa xoá được khoá ${key}; không gửi lại`);
    }
    return new Error(`lệnh chờ ở khoá ${key} không ghi môi trường và tài khoản; đã cách ly, không gửi lại`);
  }

  private entriesOf(parsed: unknown): unknown[] {
    const shape = parsed as { v?: unknown; env?: unknown; user?: unknown; actions?: unknown } | null;
    if (shape?.v === 1) throw new Error("lệnh chờ định dạng 1 không ghi môi trường và tài khoản");
    if (shape?.v !== 2 || !Array.isArray(shape.actions)) throw new Error("định dạng không hỗ trợ");
    if (shape.env !== this.owner.environment || shape.user !== this.owner.userId.toString()) {
      throw new Error("lệnh chờ ghi chủ khác môi trường hoặc tài khoản của khoá này");
    }
    return shape.actions;
  }

  private loadEntries(entries: unknown[], conflicts: Set<string>) {
    const bad: unknown[] = [];
    const originals = new Map<string, unknown>();
    let error: unknown;
    for (const entry of entries) {
      try {
        const action = parseStored(entry);
        const id = action.actionId;
        const old = this.actions.get(id);
        if (old) {
          requireSameAction(old, action);
        } else if (conflicts.has(id)) {
          // Đã cách ly mã này do hai bản khác nhau. Không chọn bản thứ ba để gửi.
          bad.push(entry);
        } else {
          originals.set(id, entry);
          this.actions.set(id, action);
        }
      } catch (e) {
        error ??= e;
        if (e instanceof ActionMismatchError) {
          const id = (entry as StoredAction).id;
          conflicts.add(id);
          bad.push(originals.get(id));
          this.actions.delete(id);
        }
        bad.push(entry);
      }
    }
    return { bad, error };
  }

  get size(): number {
    return this.actions.size;
  }

  has(actionId: string): boolean {
    return this.actions.has(actionId);
  }

  get(actionId: string): PendingAction | undefined {
    const action = this.actions.get(actionId);
    return action && copyAction(action);
  }

  /** Theo thứ tự tạo. */
  list(): PendingAction[] {
    return Array.from(this.actions.values(), copyAction);
  }

  /**
   * Lưu lệnh mới. Cùng actionId và cùng nội dung: không làm gì (trả lệnh cũ). Khác nội dung: `ActionMismatchError`.
   * Ghi xuống kho lỗi thì ném `PersistError` và không giữ lệnh trong bộ nhớ.
   */
  add(action: PendingAction): PendingAction {
    if (!this.writable) throw new PersistError(new Error("chưa đọc hoặc cách ly được dữ liệu cũ"));
    checkTarget(action.op, action.room);
    const old = this.actions.get(action.actionId);
    if (old) {
      requireSameAction(old, action);
      return copyAction(old);
    }
    try {
      const snapshot = copyAction(action);
      const saved = this.individualKeys ? this.saveIndividual(snapshot).action : snapshot;
      this.actions.set(saved.actionId, saved);
      if (!this.individualKeys) this.persist();
      return copyAction(saved);
    } catch (e) {
      this.actions.delete(action.actionId);
      if (e instanceof ActionMismatchError) throw e;
      throw new PersistError(e);
    }
  }

  /** Xoá khi đã có trả lời dứt khoát. Trả true nếu có lệnh bị xoá. */
  remove(actionId: string): boolean {
    // Giữ biên nhận của kết nối này cho tới khi chính nó có kết quả, kể cả khi thẻ khác đã xoá khoá.
    const action = this.actions.get(actionId);
    if (!action) return false;
    this.actions.delete(actionId);
    try {
      if (!this.writable) throw new Error("chưa đọc hoặc cách ly được dữ liệu cũ; cần nạp lại kho");
      if (this.individualKeys) {
        const key = this.actionKey(actionId);
        const raw = this.storage.getItem(key);
        if (raw !== null) {
          requireSameAction(action, this.parseIndividual(key, raw).action);
          this.storage.removeItem(key);
        }
      } else this.persist();
    } catch (e) {
      // Lần khởi động sau lệnh được gửi lại (server chống trùng theo actionId, trả lại cùng kết quả) và được báo
      // `actionSettled` thêm một lần: app phải xử lý kết quả theo actionId một cách idempotent. Báo lỗi để app biết.
      this.onPersistError(e);
    }
    return true;
  }

  private actionKey(id: string): string {
    return `${this.key}.action.${encodeURIComponent(id)}`;
  }

  private serialize(actions: PendingAction[], order?: number): string {
    const shape: StoredShape = {
      v: 2,
      env: this.owner.environment,
      user: this.owner.userId.toString(),
      actions: actions.map((a) => ({
        id: a.actionId,
        op: a.op,
        room: a.room.toString(),
        body: toHex(a.body),
        at: a.createdAt,
      })),
    };
    if (order !== undefined) shape.order = order;
    return JSON.stringify(shape);
  }

  private parseIndividual(key: string, raw: string) {
    const shape: StoredShape = JSON.parse(raw);
    const entries = this.entriesOf(shape);
    if (entries.length !== 1) throw new Error("cần đúng một lệnh mỗi khoá");
    const action = parseStored(entries[0]);
    if (this.actionKey(action.actionId) !== key) throw new Error("id không khớp khoá");
    const order = shape.order ?? 0;
    if (!Number.isSafeInteger(order) || order < 0 || order >= Number.MAX_SAFE_INTEGER) throw new Error("thứ tự sai");
    return { action, order };
  }

  private saveIndividual(action: PendingAction) {
    const key = this.actionKey(action.actionId);
    const raw = this.storage.getItem(key);
    if (raw !== null) {
      const saved = this.parseIndividual(key, raw);
      requireSameAction(saved.action, action);
      this.nextOrder = Math.max(this.nextOrder, saved.order + 1);
      return saved;
    }
    const order = this.nextOrder++;
    this.storage.setItem(key, this.serialize([action], order));
    return { action, order };
  }

  private loadIndividual(legacy: string | null, conflicts: ReadonlySet<string>): unknown {
    // Chỉ quét khi mở kho. Quét lại lúc gửi hoặc nhận có thể làm mất lệnh đang chờ của thẻ này.
    const prefix = `${this.key}.action.`;
    const keys: string[] = [];
    for (let i = 0; i < (this.storage.length ?? 0); i++) {
      const key = this.storage.key?.(i);
      if (key?.startsWith(prefix)) keys.push(key);
    }
    let loadError: unknown;
    const found: { action: PendingAction; order: number }[] = [];
    for (const key of keys) {
      const raw = this.storage.getItem(key);
      if (raw === null) continue;
      try {
        const entry = this.parseIndividual(key, raw);
        // Mã đã mâu thuẫn trong kho cũ cũng không được gửi lại từ bản chuyển dở.
        if (conflicts.has(entry.action.actionId)) throw new ActionMismatchError(entry.action.actionId);
        this.nextOrder = Math.max(this.nextOrder, entry.order + 1);
        found.push(entry);
      } catch (e) {
        loadError ??= e;
        // Kho cách ly nằm ngoài tiền tố quét, không bị đọc lại như một lệnh ở lần mở sau.
        if (!quarantine(this.storage, this.key, raw, `${key}: ${messageOf(e)}`, this.onPersistError)) throw e;
        if (this.storage.getItem(key) === raw) this.storage.removeItem(key);
      }
    }
    // Đã ghi dở ở lần trước: giữ bản trùng khớp, dừng nếu cùng mã mà nội dung khác nhau.
    for (const { action } of found) {
      const old = this.actions.get(action.actionId);
      if (old) {
        this.actions.delete(action.actionId);
        requireSameAction(old, action);
      }
    }
    if (legacy !== null) {
      for (const action of this.actions.values()) {
        if (this.storage.getItem(this.key) !== legacy) break;
        found.push(this.saveIndividual(action));
      }
      if (this.storage.getItem(this.key) === legacy) this.storage.removeItem(this.key);
    }
    this.actions.clear();
    found.sort(
      (a, b) =>
        a.action.createdAt - b.action.createdAt ||
        a.order - b.order ||
        a.action.actionId.localeCompare(b.action.actionId),
    );
    for (const { action } of found) this.actions.set(action.actionId, action);
    return loadError;
  }

  private persist(): void {
    if (this.actions.size === 0) this.storage.removeItem(this.key);
    else this.storage.setItem(this.key, this.serialize([...this.actions.values()]));
  }
}
