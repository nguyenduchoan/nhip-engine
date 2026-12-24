import {
  create,
  fromBinary,
  type Message,
  type MessageInitShape,
  type MessageShape,
  toBinary,
} from "@bufbuild/protobuf";
import type { GenMessage } from "@bufbuild/protobuf/codegenv2";
import {
  AuthRequestSchema,
  AuthResponseSchema,
  type Balance,
  BalanceEventSchema,
  BalancesGetRequestSchema,
  BalancesGetResponseSchema,
  type Envelope,
  EnvelopeSchema,
  ErrorCode,
  HelloRequestSchema,
  HelloResponseSchema,
  ResumeRequestSchema,
  ResumeResponseSchema,
  RoomMembershipSchema,
  RoomSnapshotRequestSchema,
  type RoomSnapshotResponse,
  RoomSnapshotResponseSchema,
  SystemOp,
  WalletOp,
} from "@bzn/protocol";
import { backoffDelay } from "./backoff.js";
import { ServerClock } from "./clock.js";
import { checkActionSize, encodeFrame, FRAME_LIMIT, validateAction } from "./contract.js";
import { Emitter } from "./emitter.js";
import {
  AccountChangedError,
  type BznNetError,
  ClosedError,
  ConnectionLostError,
  GatewayError,
  gatewayErrorFrom,
  NotConnectedError,
  RequestTimeoutError,
} from "./errors.js";
import {
  LEGACY_PENDING_KEY,
  type PendingAction,
  PendingActionStore,
  type PendingOwner,
  pendingActionsKey,
} from "./pending-actions.js";
import { defaultSocketFactory, defaultTimers, type SocketFactory, type SocketLike, type Timers } from "./socket.js";
import { type KeyValueStorage, MemoryStorage } from "./storage.js";

/** Dải phiên bản giao thức máy khách hỗ trợ. */
export const MIN_PROTOCOL_VERSION = 1;
export const PROTOCOL_VERSION = 2;

export type ConnectionState =
  | "idle"
  | "connecting"
  | "handshaking"
  | "resuming"
  | "authenticating"
  | "resyncing"
  | "ready"
  | "backoff"
  | "stopped";

export interface ConnectionOptions {
  /** Đồng bộ số dư khi kết nối và khi quay lại trang. Không ảnh hưởng quyền đọc ví của người chơi. */
  autoSyncBalances?: boolean;
  /** @deprecated Dùng autoSyncBalances để chỉ bỏ đồng bộ tự động. */
  wallet?: boolean;
  /** Danh sách gateway (ws:// hoặc wss://, đường dẫn /ws). Xoay vòng khi lỗi hoặc rút êm. Token không bao giờ nằm trên URL. */
  urls: readonly string[];
  /** Lấy JWT mới cho mỗi lần AUTH (có thể làm mới phiên đăng nhập). */
  getToken: () => Promise<string>;
  clientVersion: string;
  platform: string;
  /**
   * Tên ổn định của môi trường server (ví dụ "prod", "staging"; nên lấy từ cấu hình đã ký). Bắt buộc. Lệnh đang chờ
   * được lưu và gửi lại theo cặp môi trường + tài khoản đã xác thực, nên lệnh tạo ở môi trường này không bao giờ được
   * gửi sang môi trường khác, kể cả khi trùng userId.
   */
  environment: string;
  /** Kho lưu bền cho lệnh đang chờ. Mặc định: trong bộ nhớ (KHÔNG sống qua khởi động lại app). */
  storage?: KeyValueStorage;
  /**
   * Tiền tố khoá lưu lệnh đang chờ (mặc định "bzn.pending"). Khoá thật luôn là `<tiền tố>.<môi trường>.<userId>` của
   * tài khoản gateway đã xác thực; app không tự chọn khoá theo user. Khoá cũ `bzn.pending-actions` của bản trước (không
   * ghi chủ) bị cách ly khi khởi tạo; khoá tuỳ chọn cũ thì app tự cách ly bằng `PendingActionStore.quarantineUnowned`.
   */
  storagePrefix?: string;
  socketFactory?: SocketFactory;
  timers?: Timers;
  /** Trả số trong [0, 1). Mặc định Math.random. */
  random?: () => number;
  /** Giờ máy (ms). Mặc định Date.now. */
  now?: () => number;
  backoffBaseMs?: number;
  backoffCapMs?: number;
  requestTimeoutMs?: number;
  /** Thời gian chờ mở socket. */
  connectTimeoutMs?: number;
  /** Không có khung nào trong `heartbeat_ms * hệ số này` thì coi socket đã chết. Mặc định 2. */
  deadAfterHeartbeats?: number;
  /** Thử RESUME cả khi đã đổi sang URL gateway khác (mặc định false: phiên chỉ sống ở một gateway nên đi thẳng AUTH). */
  tryResumeOnOtherGateway?: boolean;
  /** Lùi khi gửi lại lệnh đang chờ gặp lỗi tạm thời. */
  actionRetryBaseMs?: number;
  actionRetryCapMs?: number;
  onStateChange?: (state: ConnectionState, previous: ConnectionState) => void;
  /** Lỗi trong handler sự kiện của ứng dụng. Mặc định: console.error. */
  onHandlerError?: (error: unknown) => void;
}

export interface ResyncedEvent {
  /** Vì sao đồng bộ lại: "connect", "resume-failed", "gateway-switch", "gap", "server", ... */
  reason: string;
  balances: Balance[];
  /** Phân biệt việc bỏ qua tải số dư với ảnh chụp ví rỗng. */
  balancesSkipped?: boolean;
  snapshots: RoomSnapshotResponse[];
  /** Phòng chưa có ảnh hợp lệ: bỏ khỏi kho hiển thị. Lỗi tạm thời được thử lại riêng và phát `roomSnapshot`. */
  failedRooms: bigint[];
}

export interface ActionSettled {
  actionId: string;
  ok: boolean;
  /** Phản hồi thành công. */
  reply?: Envelope;
  /** Lỗi dứt khoát của server. */
  error?: GatewayError;
}

export interface ConnectionEvents {
  state: { state: ConnectionState; previous: ConnectionState };
  authenticated: { userId: bigint; sessionId: string };
  /** `signOut()`: đã bỏ phiên và kho lệnh chờ của `userId` (nếu đã từng xác thực); kho hiển thị nên xoá dữ liệu người cũ. */
  signedOut: { userId: bigint | undefined };
  /** `resyncPending`: còn một lượt đồng bộ lại chưa xong từ trước khi rớt (thiếu seq, server đòi, đồng bộ dở); nó chạy ngay sau đó. */
  resumed: { nextSeq: bigint; resyncPending: boolean };
  resumeFailed: { reason: string };
  resynced: ResyncedEvent;
  /** Lấy lại số dư ngoài quy trình đồng bộ (trở lại tiền cảnh, gọi tay `refreshBalances`). */
  balances: { balances: Balance[]; reason: string };
  balance: { eventId: string; balance: Balance };
  /** Ảnh chụp của một phòng vừa vào (`joinRoom`). Đồng bộ lại đi qua `resynced`. */
  roomSnapshot: { snapshot: RoomSnapshotResponse };
  /** Yêu cầu vào lại bị từ chối dứt khoát. Lỗi tạm thời vẫn được thử lại riêng. */
  roomRemoved: { room: bigint; reason: string; membershipId: string };
  roomRejected: { room: bigint; error: GatewayError };
  disconnected: { reason: string; url: string };
  draining: { url: string };
  gap: { expected: bigint; received: bigint };
  actionSettled: ActionSettled;
  error: { error: unknown; where: string };
}

interface PendingRequest {
  resolve(env: Envelope): void;
  reject(error: unknown): void;
  timer: unknown;
  op: number;
  onReply: ((env: Envelope) => void) | undefined;
}

interface SessionInfo {
  id: string;
  resumeToken: string;
  url: string;
  guest: boolean;
  userId: bigint;
}

interface Deferred<T> {
  promise: Promise<T>;
  resolve(v: T): void;
  reject(e: unknown): void;
}

const ZERO = BigInt(0);
const EMPTY = new Uint8Array(0);
const DEFAULT_HEARTBEAT_MS = 15_000;
/** Số lần thử lại một yêu cầu của bước đồng bộ lại khi gặp RATE_LIMITED/UNAVAILABLE. */
const RESYNC_RETRIES = 3;

function deferred<T>(): Deferred<T> {
  let resolve!: (v: T) => void;
  let reject!: (e: unknown) => void;
  const promise = new Promise<T>((res, rej) => {
    resolve = res;
    reject = rej;
  });
  return { promise, resolve, reject };
}

/** int64 từ protobuf-es là bigint, trừ khi môi trường thiếu BigInt đầy đủ (khi đó là chuỗi): luôn đưa về bigint. */
function big(value: bigint | number | string): bigint {
  return typeof value === "bigint" ? value : BigInt(value);
}

function toBytes(data: unknown): Uint8Array | undefined {
  if (data instanceof ArrayBuffer) return new Uint8Array(data);
  if (ArrayBuffer.isView(data)) return new Uint8Array(data.buffer, data.byteOffset, data.byteLength);
  return undefined;
}

/**
 * Lỗi tạm thời của lệnh đang chờ: giữ lệnh, gửi lại đúng actionId (server chống trùng). `INTERNAL` thuộc nhóm này vì
 * gateway trả nó cả khi phòng đã chạy lệnh nhưng trả lời hỏng ("bad reply from upstream"): kết quả chưa rõ, không
 * được báo thất bại. `ROOM_MOVED`: phòng đổi chủ, lệnh chưa được chủ mới nhận; gửi lại khi định tuyến cập nhật.
 */
function isTransientForAction(error: GatewayError): boolean {
  return (
    error.code === ErrorCode.OUTCOME_UNKNOWN ||
    error.code === ErrorCode.INTERNAL ||
    error.code === ErrorCode.ROOM_MOVED ||
    error.code === ErrorCode.UNAVAILABLE ||
    error.code === ErrorCode.RATE_LIMITED ||
    error.code === ErrorCode.SERVER_DRAINING ||
    error.code === ErrorCode.UNAUTHENTICATED
  );
}

/**
 * Một kết nối WebSocket tới gateway cho mọi game (ADR-0002, ADR-0003, ADR-0010).
 *
 * Vòng đời một socket: HELLO, rồi RESUME (nếu còn phiên) hoặc AUTH + đồng bộ lại, rồi `ready`. Mọi chuyển
 * trạng thái đi qua `setState`. Mỗi socket có một "thế hệ" (`gen`); callback của socket cũ bị bỏ qua.
 */
export class Connection {
  private readonly opts: Required<
    Pick<
      ConnectionOptions,
      | "backoffBaseMs"
      | "backoffCapMs"
      | "requestTimeoutMs"
      | "connectTimeoutMs"
      | "deadAfterHeartbeats"
      | "tryResumeOnOtherGateway"
      | "actionRetryBaseMs"
      | "actionRetryCapMs"
    >
  >;
  private readonly autoSyncBalances: boolean;
  private readonly urls: readonly string[];
  private readonly getToken: () => Promise<string>;
  private readonly socketFactory: SocketFactory;
  private readonly timers: Timers;
  private readonly random: () => number;
  private readonly now: () => number;
  private readonly emitter: Emitter<ConnectionEvents>;
  private readonly clock: ServerClock;
  private readonly environment: string;
  private readonly storage: KeyValueStorage;
  private readonly storagePrefix: string;
  /** Kho lệnh chờ của tài khoản đã xác thực gần nhất; `null` trước lần AUTH đầu tiên (chưa biết tài khoản). */
  private store: PendingActionStore | null = null;
  private readonly clientVersion: string;
  private readonly platform: string;

  private currentState: ConnectionState = "idle";
  private gen = 0;
  private socket: SocketLike | null = null;
  private urlIndex = 0;
  private attempt = 0;
  private linkEstablished = false;
  private reconnectTimer: unknown;
  private connectTimer: unknown;
  private pingTimer: unknown;
  private deadTimer: unknown;
  private heartbeatMs = DEFAULT_HEARTBEAT_MS;
  private selectedVersion = 0;
  private frameLimit = FRAME_LIMIT;

  get protocolVersion(): number {
    return this.selectedVersion;
  }
  get maxFrameBytes(): number {
    return this.frameLimit;
  }
  private lastRx = 0;
  private ridCounter = 0;
  private readonly requests = new Map<bigint, PendingRequest>();
  private session: SessionInfo | null = null;
  private lastSeq = ZERO;
  private readonly joined = new Map<bigint, Uint8Array>();
  // Chưa vào lại được: không gửi lệnh của phòng này. Mỗi lần thử có định danh riêng để bỏ phản hồi muộn.
  private readonly recovering = new Map<bigint, { body: Uint8Array; timer?: unknown; paused?: boolean }>();
  private readonly subscribers = new Map<number, Set<(env: Envelope) => void>>();
  /** Lý do của lượt đồng bộ lại đang chạy (chặn hoặc nền). */
  private resyncRunning: string | undefined;
  /**
   * Lượt đồng bộ lại còn nợ: yêu cầu tới khi chưa `ready` hoặc khi đang chạy một lượt, hoặc lượt đang chạy bị cắt
   * ngang vì rớt kết nối. Giữ qua các lần nối lại: RESUME chỉ phát lại sau `lastSeq`, không bù phần đã thiếu trước đó.
   */
  private resyncOwed: string | undefined;
  private readonly pauses = new Map<unknown, (e: unknown) => void>();

  private readonly waiters = new Map<string, Deferred<Envelope>>();
  private readonly inFlight = new Set<string>();
  private readonly actionAttempts = new Map<string, number>();
  private readonly actionTimers = new Map<string, unknown>();

  constructor(options: ConnectionOptions) {
    if (options.urls.length === 0) throw new Error("cần ít nhất một URL gateway");
    if (typeof options.environment !== "string" || options.environment.trim() === "") {
      throw new Error("cần environment: tên môi trường server để tách lệnh đang chờ");
    }
    this.autoSyncBalances = options.autoSyncBalances ?? options.wallet ?? true;
    this.urls = [...options.urls];
    this.getToken = options.getToken;
    this.clientVersion = options.clientVersion;
    this.platform = options.platform;
    this.socketFactory = options.socketFactory ?? defaultSocketFactory;
    this.timers = options.timers ?? defaultTimers;
    this.random = options.random ?? Math.random;
    this.now = options.now ?? (() => Date.now());
    this.opts = {
      backoffBaseMs: options.backoffBaseMs ?? 500,
      backoffCapMs: options.backoffCapMs ?? 30_000,
      requestTimeoutMs: options.requestTimeoutMs ?? 10_000,
      connectTimeoutMs: options.connectTimeoutMs ?? 10_000,
      deadAfterHeartbeats: options.deadAfterHeartbeats ?? 2,
      tryResumeOnOtherGateway: options.tryResumeOnOtherGateway ?? false,
      actionRetryBaseMs: options.actionRetryBaseMs ?? 500,
      actionRetryCapMs: options.actionRetryCapMs ?? 10_000,
    };
    this.emitter = new Emitter<ConnectionEvents>(
      options.onHandlerError ?? ((e) => console.error("[bzn/net] handler lỗi", e)),
    );
    this.clock = new ServerClock(this.now);
    this.environment = options.environment;
    this.storage = options.storage ?? new MemoryStorage();
    this.storagePrefix = options.storagePrefix ?? "bzn.pending";
    try {
      // Kiểm ngay: khoá được dựng lại lúc AUTH, giữa lúc xử lý phản hồi, nơi không được phép ném lỗi.
      pendingActionsKey(this.storagePrefix, { environment: this.environment, userId: ZERO });
    } catch {
      throw new Error("environment không dựng được khoá lưu (chuỗi UTF-16 hỏng)");
    }
    // Khoá cũ không ghi chủ: không biết thuộc ai nên cách ly, không bao giờ gửi lại. Báo sau khi app kịp đăng ký `error`.
    const startup: unknown[] = [];
    const legacy = PendingActionStore.quarantineUnowned(this.storage, LEGACY_PENDING_KEY, (e) => startup.push(e));
    if (legacy !== undefined) startup.push(legacy);
    if (startup.length > 0) {
      queueMicrotask(() => {
        for (const error of startup) this.emitter.emit("error", { error, where: "pending-actions" });
      });
    }
    if (options.onStateChange) this.emitter.on("state", (e) => options.onStateChange?.(e.state, e.previous));
  }

  // ---------------------------------------------------------------- API công khai

  get state(): ConnectionState {
    return this.currentState;
  }

  /**
   * Số lệnh đang chờ của tài khoản đã xác thực gần nhất (kể cả đã nạp lại từ kho sau khi khởi động). Trước lần xác
   * thực đầu tiên là 0: chưa biết tài khoản nên không đọc lệnh của ai.
   */
  get pendingActionCount(): number {
    return this.store?.size ?? 0;
  }

  /** Lệnh đang chờ của tài khoản đã xác thực gần nhất, theo thứ tự tạo. */
  pendingActions(): PendingAction[] {
    return this.store?.list() ?? [];
  }

  /** Chủ của kho lệnh chờ đang dùng (môi trường + tài khoản đã xác thực); `undefined` trước lần xác thực đầu tiên. */
  get pendingOwner(): PendingOwner | undefined {
    return this.store?.owner;
  }

  get sessionId(): string | undefined {
    return this.session?.id;
  }

  /** Seq cuối đã nhận trong phiên hiện tại. */
  get lastSeqReceived(): bigint {
    return this.lastSeq;
  }

  /** URL đang dùng hoặc sẽ dùng cho lần nối kế tiếp. */
  get currentUrl(): string {
    return this.urls[this.urlIndex % this.urls.length] as string;
  }

  /** Giờ server ước lượng (ms kể từ epoch). */
  serverNow(): number {
    return this.clock.serverNow();
  }

  get clockOffsetMs(): number {
    return this.clock.offsetMs;
  }

  get clockRttMs(): number | undefined {
    return this.clock.rttMs;
  }

  on<K extends keyof ConnectionEvents>(event: K, handler: (payload: ConnectionEvents[K]) => void): () => void {
    return this.emitter.on(event, handler);
  }

  /** Nhận sự kiện (khung không phải trả lời) theo mã lệnh. Trả hàm huỷ. */
  subscribe(op: number, handler: (env: Envelope) => void): () => void {
    let set = this.subscribers.get(op);
    if (!set) {
      set = new Set();
      this.subscribers.set(op, set);
    }
    set.add(handler);
    return () => {
      set.delete(handler);
    };
  }

  /** Như `subscribe` nhưng giải mã thân theo schema; thân hỏng được báo qua sự kiện `error`. */
  subscribeMessage<D extends GenMessage<Message>>(
    op: number,
    schema: D,
    handler: (message: MessageShape<D>, env: Envelope) => void,
  ): () => void {
    return this.subscribe(op, (env) => {
      let msg: MessageShape<D>;
      try {
        msg = fromBinary(schema, env.body);
      } catch (e) {
        this.emitter.emit("error", { error: e, where: `decode op ${op}` });
        return;
      }
      handler(msg, env);
    });
  }

  start(): void {
    if (this.currentState !== "idle" && this.currentState !== "stopped") return;
    this.connect();
  }

  /** Dừng hẳn: đóng socket, không nối lại. Lệnh đang chờ vẫn nằm trong kho cho lần khởi động sau. */
  stop(): void {
    if (this.currentState === "stopped") return;
    this.gen++;
    this.clearLinkTimers();
    this.clearTimer("reconnectTimer");
    this.clearPauses();
    for (const t of this.actionTimers.values()) this.timers.clearTimeout(t);
    this.actionTimers.clear();
    this.inFlight.clear();
    if (this.resyncRunning !== undefined) this.resyncOwed ??= this.resyncRunning;
    this.resyncRunning = undefined;
    const sock = this.socket;
    this.socket = null;
    this.detach(sock);
    this.failRequests(new ClosedError());
    for (const d of this.waiters.values()) d.reject(new ClosedError());
    this.waiters.clear();
    this.setState("stopped");
  }

  /**
   * Đăng xuất trên kết nối này, khi app đổi người dùng mà vẫn giữ đối tượng `Connection`. Dừng hẳn như `stop()`, rồi bỏ
   * phiên (lần `start()` sau AUTH bằng token mới, không RESUME phiên của người trước), bỏ danh sách phòng đã vào và bỏ
   * gắn kho lệnh chờ. Lệnh đang chờ ở lại kho của tài khoản cũ, chỉ gửi lại khi tài khoản đó đăng nhập lại; người đang
   * chờ nhận `AccountChangedError`. Từ đây tới lần xác thực kế tiếp, `sendAction` bị từ chối (chưa biết tài khoản).
   * App phải gọi hàm này TRƯỚC khi `getToken` bắt đầu trả token của người khác.
   */
  signOut(): void {
    const userId = this.store?.owner.userId ?? this.session?.userId;
    const waiting = [...this.waiters.values()];
    this.waiters.clear();
    for (const w of waiting) w.reject(new AccountChangedError());
    this.stop();
    this.session = null;
    this.lastSeq = ZERO;
    this.store = null;
    this.joined.clear();
    this.recovering.clear();
    this.actionAttempts.clear();
    this.resyncOwed = undefined;
    this.emitter.emit("signedOut", { userId });
  }

  /** Chờ tới khi `ready`. Từ chối nếu kết nối bị dừng. */
  whenReady(): Promise<void> {
    if (this.currentState === "ready") return Promise.resolve();
    if (this.currentState === "stopped") return Promise.reject(new ClosedError());
    return new Promise((resolve, reject) => {
      const off = this.on("state", (e) => {
        if (e.state === "ready") {
          off();
          resolve();
        } else if (e.state === "stopped") {
          off();
          reject(new ClosedError());
        }
      });
    });
  }

  /**
   * Yêu cầu/trả lời theo `rid`. Dùng cho lệnh CHỈ ĐỌC: nếu socket rớt khi yêu cầu đang bay, yêu cầu bị từ chối
   * với `ConnectionLostError` (có thể thử lại), không bao giờ tự gửi lại. Lệnh đổi trạng thái/tiền phải dùng
   * `sendAction`.
   */
  request(
    op: number,
    body: Uint8Array = EMPTY,
    opts?: { room?: bigint | number; timeoutMs?: number },
  ): Promise<Envelope> {
    if (this.currentState !== "ready") return Promise.reject(new NotConnectedError(this.currentState));
    return this.send(this.gen, op, body, opts?.room, opts?.timeoutMs);
  }

  /** `request` với thân và phản hồi protobuf có kiểu. */
  async requestMessage<I extends GenMessage<Message>, O extends GenMessage<Message>>(
    op: number,
    inSchema: I,
    init: MessageInitShape<I>,
    outSchema: O,
    opts?: { room?: bigint | number; timeoutMs?: number },
  ): Promise<MessageShape<O>> {
    const reply = await this.request(op, toBinary(inSchema, create(inSchema, init)), opts);
    return fromBinary(outSchema, reply.body);
  }

  /**
   * Gửi lệnh đổi trạng thái/tiền. `body` đã chứa `actionId` theo schema của game (Envelope không có trường riêng).
   * Thứ tự: (1) lưu bền, (2) gửi. Lệnh nằm trong kho cho tới khi có trả lời DỨT KHOÁT (thành công hoặc lỗi
   * nghiệp vụ); `OUTCOME_UNKNOWN`, `UNAVAILABLE`, `RATE_LIMITED`, hết giờ, rớt kết nối đều giữ lệnh và gửi lại
   * đúng nội dung + actionId (server chống trùng). Promise trả về xong khi có kết quả dứt khoát; nếu app khởi động
   * lại thì kết quả của lệnh nạp lại từ kho chỉ ra qua sự kiện `actionSettled`.
   *
   * Lệnh thuộc tài khoản đã xác thực gần nhất và chỉ được gửi trên phiên của tài khoản đó. Trước lần xác thực đầu tiên
   * của kết nối này chưa biết tài khoản: từ chối ngay bằng `NotConnectedError`, lệnh chưa được lưu hay gửi. Nếu kết nối
   * xác thực sang tài khoản khác khi lệnh còn chờ, promise bị từ chối bằng `AccountChangedError` và lệnh ở lại kho cũ.
   */
  sendAction(op: number, room: bigint | number, body: Uint8Array, actionId: string): Promise<Envelope> {
    if (this.currentState === "stopped") return Promise.reject(new ClosedError());
    if (!actionId) return Promise.reject(new Error("actionId rỗng"));
    const store = this.store;
    if (!store) return Promise.reject(new NotConnectedError(this.currentState));
    const existing = this.waiters.get(actionId);
    try {
      // Chừa đủ chỗ cho rid lớn nhất khi gửi lại sau khi đổi kết nối.
      if (typeof room === "number" && !Number.isSafeInteger(room)) throw new Error("mã phòng cần số nguyên chính xác");
      const roomId = big(room);
      checkActionSize(op, body, roomId, this.frameLimit);
      validateAction(op, body, actionId);
      // Chép body: người gọi có thể dùng lại bộ đệm; bản trong bộ nhớ phải giống bản đã lưu bền.
      store.add({ actionId, op, room: roomId, body, createdAt: this.now() });
    } catch (e) {
      return Promise.reject(e);
    }
    let waiter = existing;
    if (!waiter) {
      waiter = deferred<Envelope>();
      this.waiters.set(actionId, waiter);
    }
    this.dispatchAction(actionId);
    return waiter.promise;
  }

  /**
   * Vào phòng rồi lấy ảnh chụp phòng (sự kiện phòng đã tới từ lúc JOIN, nên kho cần ảnh chụp để lọc theo phiên bản).
   * `body` (tuỳ chọn) được lưu để JOIN lại đúng nội dung khi đồng bộ lại. Phát `roomSnapshot`.
   */
  async joinRoom(room: bigint | number, body: Uint8Array = EMPTY): Promise<RoomSnapshotResponse> {
    const id = big(room);
    const gen = this.gen;
    await this.request(SystemOp.ROOM_JOIN, body, { room: id });
    this.assertLive(gen);
    this.joined.set(id, body);
    const snapshot = await this.getRoomSnapshot(id);
    this.assertLive(gen);
    if (this.joined.get(id) !== body) throw new ConnectionLostError("đã rời phòng");
    const wasRecovering = this.cancelRecovery(id);
    this.emitter.emit("roomSnapshot", { snapshot });
    if (wasRecovering && gen === this.gen) this.dispatchAllActions(id);
    return snapshot;
  }

  async leaveRoom(room: bigint | number): Promise<void> {
    const id = big(room);
    this.detachRoom(id);
    if (this.currentState === "ready") await this.request(SystemOp.ROOM_LEAVE, EMPTY, { room: id });
  }

  private detachRoom(id: bigint) {
    this.joined.delete(id);
    this.cancelRecovery(id);
    // Rời phòng không xác nhận kết quả một lệnh tiền đang chờ. Không gửi lại khi chưa vào lại phòng.
    if (this.hasPendingIn(id)) this.recovering.set(id, { body: EMPTY, paused: true });
  }

  get joinedRooms(): bigint[] {
    return [...this.joined.keys()];
  }

  async getRoomSnapshot(room: bigint | number): Promise<RoomSnapshotResponse> {
    return this.requestMessage(SystemOp.ROOM_SNAPSHOT, RoomSnapshotRequestSchema, {}, RoomSnapshotResponseSchema, {
      room,
    });
  }

  /** Lấy số dư của MỌI loại tiền (WALLET_OP_BALANCES_GET). */
  async getBalances(): Promise<Balance[]> {
    if (this.session?.guest) return [];
    const res = await this.requestMessage(
      WalletOp.BALANCES_GET,
      BalancesGetRequestSchema,
      {},
      BalancesGetResponseSchema,
    );
    return res.balances;
  }

  /** Lấy lại số dư và phát `balances` (kho áp ảnh chụp, xoá cờ cần đồng bộ). */
  async refreshBalances(reason = "manual"): Promise<Balance[]> {
    const gen = this.gen;
    const balances = await this.getBalances();
    this.assertLive(gen);
    this.emitter.emit("balances", { balances, reason });
    return balances;
  }

  /**
   * App trở lại tiền cảnh (kế hoạch 7.3): lấy lại số dư; nếu đang chờ nối lại thì nối ngay, không chờ hết lùi;
   * nếu socket có vẻ đã chết (lấy số dư hết giờ) thì bỏ socket và nối lại.
   */
  async onForeground(): Promise<void> {
    if (this.currentState === "backoff") {
      this.clearTimer("reconnectTimer");
      this.attempt = 0;
      this.connect();
      return;
    }
    if (this.currentState !== "ready" || !this.autoSyncBalances) return;
    const gen = this.gen;
    try {
      await this.refreshBalances("foreground");
    } catch (e) {
      if (gen !== this.gen) return;
      if (e instanceof RequestTimeoutError) this.linkLost(gen, "foreground check timed out", false);
      else this.emitter.emit("error", { error: e, where: "foreground" });
    }
  }

  /** Làm mới JWT trên kết nối đang sống (AUTH lại, cùng user). Gọi trước khi JWT hết hạn. */
  async reauthenticate(): Promise<void> {
    if (this.currentState !== "ready") throw new NotConnectedError(this.currentState);
    const token = await this.getToken();
    await this.requestMessage(SystemOp.AUTH, AuthRequestSchema, { accessToken: token }, AuthResponseSchema);
  }

  // ---------------------------------------------------------------- vòng đời socket

  private setState(next: ConnectionState): void {
    const previous = this.currentState;
    if (previous === next) return;
    this.currentState = next;
    this.emitter.emit("state", { state: next, previous });
  }

  private clearTimer(name: "reconnectTimer" | "connectTimer" | "pingTimer" | "deadTimer"): void {
    const t = this[name];
    if (t !== undefined) this.timers.clearTimeout(t);
    this[name] = undefined;
  }

  private clearLinkTimers(): void {
    this.clearTimer("connectTimer");
    this.clearTimer("pingTimer");
    this.clearTimer("deadTimer");
    for (const recovery of this.recovering.values()) {
      if (recovery.timer !== undefined) this.timers.clearTimeout(recovery.timer);
      this.resyncOwed ??= "room-recovery";
    }
  }

  private detach(sock: SocketLike | null): void {
    if (!sock) return;
    sock.onopen = null;
    sock.onmessage = null;
    sock.onclose = null;
    sock.onerror = null;
    try {
      sock.close(1000, "client");
    } catch {
      // đã đóng
    }
  }

  private connect(): void {
    this.clearTimer("reconnectTimer");
    const gen = ++this.gen;
    const url = this.currentUrl;
    this.setState("connecting");
    let sock: SocketLike;
    try {
      sock = this.socketFactory(url);
      sock.binaryType = "arraybuffer";
    } catch (e) {
      this.emitter.emit("error", { error: e, where: "socketFactory" });
      this.linkLost(gen, "socket creation failed", true);
      return;
    }
    this.socket = sock;
    this.lastRx = this.now();
    sock.onopen = () => {
      if (gen !== this.gen) return;
      this.clearTimer("connectTimer");
      void this.runLink(gen, url);
    };
    sock.onmessage = (ev) => {
      if (gen === this.gen) this.onFrame(gen, ev.data);
    };
    sock.onclose = () => this.linkLost(gen, "socket closed", false);
    sock.onerror = () => {
      // `onclose` luôn theo sau; xử lý ở đó.
    };
    this.connectTimer = this.timers.setTimeout(() => {
      this.connectTimer = undefined;
      this.linkLost(gen, "connect timeout", true);
    }, this.opts.connectTimeoutMs);
  }

  private async runLink(gen: number, url: string): Promise<void> {
    try {
      this.selectedVersion = 0;
      this.frameLimit = FRAME_LIMIT;
      this.setState("handshaking");
      const sentAt = this.now();
      const hello = await this.send(
        gen,
        SystemOp.HELLO,
        toBinary(
          HelloRequestSchema,
          create(HelloRequestSchema, {
            clientVersion: this.clientVersion,
            platform: this.platform,
            protocolVersion: MIN_PROTOCOL_VERSION,
            maxProtocolVersion: PROTOCOL_VERSION,
          }),
        ),
      );
      if (gen !== this.gen) return;
      const helloBody = fromBinary(HelloResponseSchema, hello.body);
      const { protocolVersion, maxFrameBytes } = helloBody;
      if (
        protocolVersion < MIN_PROTOCOL_VERSION ||
        protocolVersion > PROTOCOL_VERSION ||
        ((protocolVersion >= 2 || maxFrameBytes !== 0) && maxFrameBytes < 64)
      ) {
        const error = gatewayErrorFrom(
          {
            code: ErrorCode.VERSION_UNSUPPORTED,
            message: "Phiên bản hoặc giới hạn khung không hợp lệ",
            retryAfterMs: 0,
          },
          SystemOp.HELLO,
        );
        this.emitter.emit("error", { error, where: "handshake" });
        this.stop();
        return;
      }
      this.selectedVersion = protocolVersion;
      this.frameLimit = Math.min(FRAME_LIMIT, maxFrameBytes || FRAME_LIMIT);
      this.clock.sample(sentAt, this.now(), Number(big(helloBody.serverTimeMs)));
      this.heartbeatMs = helloBody.heartbeatMs > 0 ? helloBody.heartbeatMs : DEFAULT_HEARTBEAT_MS;
      this.startHeartbeat(gen);

      let reason = "connect";
      const session = this.session;
      if (session) {
        reason = "resume-failed";
        if (session.url === url || this.opts.tryResumeOnOtherGateway) {
          if (await this.tryResume(gen, session)) {
            const owed = this.resyncOwed;
            if (owed !== undefined) await this.resyncLink(gen, owed);
            this.linkReady(gen);
            return;
          }
        } else {
          reason = "gateway-switch";
          this.emitter.emit("resumeFailed", { reason: "gateway-switch" });
        }
        this.session = null;
      }

      await this.authenticate(gen, url);
      await this.resyncLink(gen, reason);
      this.linkReady(gen);
    } catch (e) {
      if (gen !== this.gen) return;
      this.emitter.emit("error", { error: e, where: "link" });
      this.linkLost(gen, e instanceof Error ? e.message : "link failed", !this.linkEstablished);
    }
  }

  /** Hoàn tất vào lại phòng trước khi phát `ready` và gửi các lệnh đang chờ. */
  private async resyncLink(gen: number, reason: string): Promise<void> {
    this.assertLive(gen);
    this.resyncOwed = undefined;
    this.resyncRunning = reason;
    await this.resync(gen, reason, true);
    if (gen === this.gen) this.resyncRunning = undefined;
  }

  private async tryResume(gen: number, session: SessionInfo): Promise<boolean> {
    this.assertLive(gen);
    this.setState("resuming");
    try {
      const reply = await this.send(
        gen,
        SystemOp.RESUME,
        toBinary(
          ResumeRequestSchema,
          create(ResumeRequestSchema, {
            sessionId: session.id,
            resumeToken: session.resumeToken,
            lastSeq: this.lastSeq,
          }),
        ),
      );
      const body = fromBinary(ResumeResponseSchema, reply.body);
      this.assertLive(gen);
      this.emitter.emit("resumed", { nextSeq: big(body.nextSeq), resyncPending: this.resyncOwed !== undefined });
      return true;
    } catch (e) {
      // RESUME_FAILED: gateway giữ socket mở để AUTH ngay trên đó.
      if (e instanceof GatewayError && e.code === ErrorCode.RESUME_FAILED) {
        this.emitter.emit("resumeFailed", { reason: "rejected" });
        return false;
      }
      throw e;
    }
  }

  private async authenticate(gen: number, url: string): Promise<void> {
    this.assertLive(gen);
    this.setState("authenticating");
    const token = await this.getToken();
    // Trong lúc chờ token có thể đã `stop()` hoặc rớt: dừng ở đây, không đổi trạng thái của thế hệ mới.
    this.assertLive(gen);
    await this.send(
      gen,
      SystemOp.AUTH,
      toBinary(AuthRequestSchema, create(AuthRequestSchema, { accessToken: token })),
      undefined,
      undefined,
      (env) => {
        // Chạy đồng bộ khi nhận phản hồi, trước khi khung sự kiện kế tiếp được xử lý: seq của phiên mới bắt đầu từ 1,
        // và kho lệnh chờ đổi sang đúng tài khoản trước khi đồng bộ lại hoặc gửi lại bất kỳ lệnh nào.
        const body = fromBinary(AuthResponseSchema, env.body);
        const userId = big(body.userId);
        this.session = { id: body.sessionId, resumeToken: body.resumeToken, guest: body.guest, url, userId };
        this.lastSeq = ZERO;
        this.bindAccount(userId);
        // Đổi cả kho hiển thị trước khi xử lý sự kiện số dư đầu tiên của phiên mới.
        this.emitter.emit("authenticated", { userId, sessionId: body.sessionId });
      },
    );
  }

  /**
   * Gắn kho lệnh chờ với tài khoản gateway vừa xác thực. Cùng tài khoản thì giữ kho. Đổi tài khoản trên cùng kết nối
   * (RESUME hỏng rồi AUTH bằng token của người khác): lệnh của tài khoản trước ở lại kho của nó và chỉ được gửi lại
   * khi tài khoản đó đăng nhập lại; người đang chờ trong bộ nhớ nhận `AccountChangedError`.
   */
  private bindAccount(userId: bigint): void {
    const previous = this.store;
    if (previous && previous.owner.userId === userId) return;
    const owner: PendingOwner = { environment: this.environment, userId };
    // Lỗi ghi lúc nạp (cách ly) chưa phát ngay: đang ở giữa xử lý khung phản hồi AUTH.
    const deferred: unknown[] = [];
    let loading = true;
    const store = new PendingActionStore(this.storage, pendingActionsKey(this.storagePrefix, owner), owner, (error) => {
      if (loading) deferred.push(error);
      else this.emitter.emit("error", { error, where: "pending-actions persist" });
    });
    loading = false;
    this.store = store;
    if (previous) {
      for (const t of this.actionTimers.values()) this.timers.clearTimeout(t);
      this.actionTimers.clear();
      this.inFlight.clear();
      this.actionAttempts.clear();
      // Phòng của người trước không được vào lại bằng tài khoản mới ở bước đồng bộ lại ngay sau AUTH.
      this.joined.clear();
      this.recovering.clear();
      const waiting = [...this.waiters.values()];
      this.waiters.clear();
      for (const w of waiting) w.reject(new AccountChangedError());
    }
    if (store.loadError !== undefined) deferred.unshift(store.loadError);
    if (deferred.length > 0) {
      queueMicrotask(() => {
        for (const error of deferred) this.emitter.emit("error", { error, where: "pending-actions" });
      });
    }
  }

  /**
   * Đồng bộ lại: vào lại các phòng, lấy ảnh chụp từng phòng và số dư MỌI loại tiền; phát một sự kiện `resynced`.
   * `blocking`: đang dựng kết nối (trạng thái `resyncing`); ngược lại chạy nền khi đang `ready` (thiếu seq, server yêu cầu).
   */
  private async resync(gen: number, reason: string, blocking: boolean): Promise<void> {
    this.assertLive(gen);
    if (blocking) this.setState("resyncing");
    const failedRooms: bigint[] = [];
    const snapshots: RoomSnapshotResponse[] = [];
    const rooms = new Map(this.joined);
    if (blocking) {
      // Sau khi mở lại ứng dụng chỉ còn kho bền của đúng tài khoản. Cổng đòi JOIN trước lệnh game.
      for (const action of this.store?.list() ?? []) {
        if (action.room !== ZERO && !rooms.has(action.room)) rooms.set(action.room, EMPTY);
      }
      for (const [room, recovery] of this.recovering) {
        if (recovery.paused) rooms.delete(room);
        else rooms.set(room, recovery.body);
      }
    }
    const [balances] = await Promise.all([
      this.fetchBalances(gen),
      ...Array.from(rooms, async ([room, body]) => {
        const snapshot = await this.restoreRoom(gen, room, body, 0);
        if (snapshot) snapshots.push(snapshot);
        else failedRooms.push(room);
      }),
    ]);
    if (gen !== this.gen) return;
    // Trong lúc đợi số dư, phòng có thể đã tự phục hồi hoặc người chơi đã rời phòng.
    this.emitter.emit("resynced", {
      reason,
      balances,
      balancesSkipped: !this.autoSyncBalances,
      snapshots: snapshots.filter((s) => this.joined.has(big(s.roomId))),
      failedRooms: failedRooms.filter((room) => !this.joined.has(room)),
    });
    if (!blocking && gen === this.gen) this.dispatchAllActions();
  }

  private hasPendingIn(room: bigint): boolean {
    return this.store?.list().some((action) => action.room === room) ?? false;
  }

  private cancelRecovery(room: bigint): boolean {
    const recovery = this.recovering.get(room);
    if (recovery?.timer !== undefined) this.timers.clearTimeout(recovery.timer);
    return this.recovering.delete(room);
  }

  /** Thử lại từng phòng, không đóng kết nối chung vì một phòng bị cô lập. */
  private async restoreRoom(gen: number, room: bigint, body: Uint8Array, attempt: number) {
    this.cancelRecovery(room);
    const recovery: { body: Uint8Array; timer?: unknown } = { body };
    this.recovering.set(room, recovery);
    const current = () => gen === this.gen && this.recovering.get(room) === recovery;
    try {
      await this.sendForResync(gen, SystemOp.ROOM_JOIN, body, room, current);
      if (!current()) return;
      const reply = await this.sendForResync(gen, SystemOp.ROOM_SNAPSHOT, EMPTY, room, current);
      if (!current()) return;
      const snapshot = fromBinary(RoomSnapshotResponseSchema, reply.body);
      this.joined.set(room, body);
      this.recovering.delete(room);
      return snapshot;
    } catch (error) {
      if (!current()) return;
      if (!(error instanceof RequestTimeoutError)) {
        if (
          !(error instanceof GatewayError) ||
          error.code === ErrorCode.UNAUTHENTICATED ||
          error.code === ErrorCode.SERVER_DRAINING
        ) {
          throw error;
        }
      }
      this.joined.delete(room);
      // JOIN bị từ chối không phải biên nhận của lệnh tiền: giữ lệnh cho lần vào lại thành công.
      if (error instanceof GatewayError && !isTransientForAction(error)) {
        if (this.hasPendingIn(room)) this.recovering.set(room, { body, paused: true });
        else this.recovering.delete(room);
        this.emitter.emit("roomRejected", { room, error });
        this.emitter.emit("error", { error, where: `room ${room}` });
        return;
      }
      const hint = error instanceof GatewayError ? error.retryAfterMs : 0;
      const delay = Math.max(500, hint, backoffDelay(attempt, 2000, 30000, this.random));
      recovery.timer = this.timers.setTimeout(() => {
        if (!current()) return;
        this.restoreRoom(gen, room, body, attempt + 1).then(
          (snapshot) => {
            if (!snapshot || gen !== this.gen) return;
            this.emitter.emit("roomSnapshot", { snapshot });
            if (gen === this.gen) this.dispatchAllActions(room);
          },
          (e) => this.linkLost(gen, `room recovery failed: ${String(e)}`, false),
        );
      }, delay);
    }
  }

  private async fetchBalances(gen: number): Promise<Balance[]> {
    if (!this.autoSyncBalances || this.session?.guest) return [];
    const reply = await this.sendForResync(
      gen,
      WalletOp.BALANCES_GET,
      toBinary(BalancesGetRequestSchema, create(BalancesGetRequestSchema, {})),
    );
    return fromBinary(BalancesGetResponseSchema, reply.body).balances;
  }

  private linkReady(gen: number): void {
    if (gen !== this.gen) return;
    this.linkEstablished = true;
    this.attempt = 0;
    this.setState("ready");
    this.dispatchAllActions();
    // Còn nợ đồng bộ lại (yêu cầu tới lúc đang dựng kết nối, hoặc lượt trước bị cắt ngang): chạy ngay.
    const owed = this.resyncOwed;
    if (owed !== undefined) this.requestResync(owed);
  }

  /**
   * Yêu cầu đồng bộ lại (thiếu seq, server đòi, nợ từ lần trước). Đang `ready` và không có lượt nào chạy thì chạy
   * nền ngay; còn lại ghi nợ để chạy khi `ready`. Các yêu cầu chồng nhau gộp thành một lượt kế tiếp.
   */
  private requestResync(reason: string): void {
    if (this.currentState === "idle" || this.currentState === "stopped") return;
    if (this.currentState !== "ready" || this.resyncRunning !== undefined) {
      this.resyncOwed = reason;
      return;
    }
    const gen = this.gen;
    this.resyncOwed = undefined;
    this.resyncRunning = reason;
    this.resync(gen, reason, false).then(
      () => {
        if (gen !== this.gen) return; // bị cắt ngang: `linkLost`/`stop` đã ghi nợ
        this.resyncRunning = undefined;
        const again = this.resyncOwed;
        if (again !== undefined) this.requestResync(again);
      },
      (e) => {
        if (gen === this.gen) this.linkLost(gen, `resync failed: ${String(e)}`, false);
      },
    );
  }

  /** Ném nếu thế hệ `gen` đã bị thay (dừng, rớt): bước bắt tay cũ không được đổi trạng thái của kết nối nữa. */
  private assertLive(gen: number): void {
    if (gen !== this.gen) throw new ConnectionLostError("liên kết đã bị thay");
  }

  /** Thử lại các lệnh đồng bộ có thể lặp, kể cả khi gateway cũ trả OUTCOME_UNKNOWN cho ROOM_JOIN. */
  private async sendForResync(
    gen: number,
    op: number,
    body: Uint8Array,
    room?: bigint,
    current?: () => boolean,
  ): Promise<Envelope> {
    for (let attempt = 0; ; attempt++) {
      if (current && !current()) throw new ConnectionLostError("đã huỷ phục hồi phòng");
      try {
        return await this.send(gen, op, body, room);
      } catch (e) {
        const retry =
          e instanceof GatewayError &&
          (e.outcomeUnknown ||
            e.code === ErrorCode.RATE_LIMITED ||
            (room === undefined && e.code === ErrorCode.UNAVAILABLE) ||
            e.code === ErrorCode.ROOM_MOVED);
        if (!retry || attempt >= RESYNC_RETRIES) throw e;
        await this.pause(gen, Math.max(e.retryAfterMs, 100));
      }
    }
  }

  /** Chờ `ms` trên đồng hồ được tiêm; bị huỷ (từ chối) khi rớt hoặc `stop()`. */
  private pause(gen: number, ms: number): Promise<void> {
    return new Promise((resolve, reject) => {
      const timer = this.timers.setTimeout(() => {
        this.pauses.delete(timer);
        if (gen === this.gen) resolve();
        else reject(new ConnectionLostError("liên kết đã bị thay"));
      }, ms);
      this.pauses.set(timer, reject);
    });
  }

  private clearPauses(): void {
    const all = [...this.pauses.entries()];
    this.pauses.clear();
    for (const [timer, reject] of all) {
      this.timers.clearTimeout(timer);
      reject(new ConnectionLostError("liên kết đã bị thay"));
    }
  }

  /**
   * Mất liên kết (đóng, lỗi, chết heartbeat, rút êm): đóng socket, từ chối yêu cầu đang bay (chỉ đọc), giữ lệnh đang
   * chờ, rồi hẹn nối lại. `rotate`: đổi sang URL kế tiếp. Socket vừa mất sau khi đã `ready` thì thử lại cùng URL trước.
   */
  private linkLost(gen: number, reason: string, rotate: boolean, delayMs?: number): void {
    if (gen !== this.gen || this.currentState === "stopped") return;
    this.gen++;
    this.clearLinkTimers();
    const sock = this.socket;
    this.socket = null;
    this.detach(sock);
    this.failRequests(new ConnectionLostError(reason));
    this.clearPauses();
    for (const t of this.actionTimers.values()) this.timers.clearTimeout(t);
    this.actionTimers.clear();
    this.inFlight.clear();
    if (this.resyncRunning !== undefined) this.resyncOwed ??= this.resyncRunning;
    this.resyncRunning = undefined;
    const wasEstablished = this.linkEstablished;
    this.linkEstablished = false;
    this.emitter.emit("disconnected", { reason, url: this.currentUrl });
    if (rotate || !wasEstablished) this.urlIndex = (this.urlIndex + 1) % this.urls.length;
    const delay = delayMs ?? backoffDelay(this.attempt++, this.opts.backoffBaseMs, this.opts.backoffCapMs, this.random);
    this.setState("backoff");
    this.reconnectTimer = this.timers.setTimeout(() => {
      this.reconnectTimer = undefined;
      this.connect();
    }, delay);
  }

  // ---------------------------------------------------------------- heartbeat

  private startHeartbeat(gen: number): void {
    this.clearTimer("pingTimer");
    this.clearTimer("deadTimer");
    const hb = this.heartbeatMs;
    const deadAfter = hb * this.opts.deadAfterHeartbeats;
    const ping = () => {
      if (gen !== this.gen) return;
      this.pingTimer = this.timers.setTimeout(ping, hb);
      this.sendRaw(gen, encodeFrame(SystemOp.PING, EMPTY, ZERO, ++this.ridCounter, this.frameLimit));
    };
    this.pingTimer = this.timers.setTimeout(ping, hb);
    const check = () => {
      if (gen !== this.gen) return;
      const silent = this.now() - this.lastRx;
      if (silent >= deadAfter) {
        this.linkLost(gen, "heartbeat timeout", false);
        return;
      }
      this.deadTimer = this.timers.setTimeout(check, deadAfter - silent);
    };
    this.deadTimer = this.timers.setTimeout(check, deadAfter);
  }

  // ---------------------------------------------------------------- gửi và nhận khung

  private sendRaw(gen: number, frame: Uint8Array): boolean {
    const sock = this.socket;
    if (!sock || gen !== this.gen) return false;
    try {
      sock.send(frame);
      return true;
    } catch {
      return false;
    }
  }

  /** Gửi một yêu cầu và chờ trả lời theo `rid`. Lỗi trong `Envelope.error` thành `GatewayError` có kiểu. */
  private send(
    gen: number,
    op: number,
    body: Uint8Array,
    room?: bigint | number,
    timeoutMs?: number,
    onReply?: (env: Envelope) => void,
  ): Promise<Envelope> {
    if (gen !== this.gen || !this.socket) return Promise.reject(new ConnectionLostError());
    const rid = ++this.ridCounter;
    const ms = timeoutMs ?? this.opts.requestTimeoutMs;
    return new Promise<Envelope>((resolve, reject) => {
      const frame = encodeFrame(op, body, room === undefined ? ZERO : big(room), rid, this.frameLimit);
      const key = BigInt(rid);
      const timer = this.timers.setTimeout(() => {
        this.requests.delete(key);
        reject(new RequestTimeoutError(op, ms));
      }, ms);
      this.requests.set(key, { resolve, reject, timer, op, onReply });
      if (!this.sendRaw(gen, frame)) {
        this.timers.clearTimeout(timer);
        this.requests.delete(key);
        reject(new ConnectionLostError("không gửi được khung"));
      }
    });
  }

  private failRequests(error: BznNetError): void {
    const all = [...this.requests.values()];
    this.requests.clear();
    for (const r of all) {
      this.timers.clearTimeout(r.timer);
      r.reject(error);
    }
  }

  private onFrame(gen: number, data: unknown): void {
    this.lastRx = this.now();
    const bytes = toBytes(data);
    if (!bytes) {
      // Khung văn bản: không thuộc giao thức.
      this.emitter.emit("error", { error: new Error("nhận khung văn bản"), where: "frame" });
      this.linkLost(gen, "text frame", true);
      return;
    }
    if (bytes.byteLength > FRAME_LIMIT) {
      this.linkLost(gen, "oversized response", true);
      return;
    }
    let env: Envelope;
    try {
      env = fromBinary(EnvelopeSchema, bytes);
    } catch (e) {
      this.emitter.emit("error", { error: e, where: "decode envelope" });
      return;
    }
    const rid = big(env.rid);
    if (rid !== ZERO) {
      this.onReply(rid, env);
      return;
    }
    const seq = big(env.seq);
    if (seq !== ZERO) {
      const expected = this.lastSeq + BigInt(1);
      if (seq <= this.lastSeq) return; // trùng
      this.lastSeq = seq;
      if (seq > expected) {
        this.emitter.emit("gap", { expected, received: seq });
        this.requestResync("gap");
      }
    }
    this.onEvent(gen, env);
  }

  private onReply(rid: bigint, env: Envelope): void {
    const req = this.requests.get(rid);
    if (!req) return; // đã hết giờ hoặc là PONG
    this.requests.delete(rid);
    this.timers.clearTimeout(req.timer);
    if (env.error && env.error.code !== ErrorCode.UNSPECIFIED) {
      const error = gatewayErrorFrom(env.error, req.op);
      req.reject(error);
      // Gateway gửi lỗi rồi mới đóng socket, nên phải xử lý ngay tại đây (trước khi sự kiện đóng làm đổi thế hệ).
      if (req.op === SystemOp.HELLO || req.op === SystemOp.AUTH) {
        this.emitter.emit("error", { error, where: "handshake" });
      }
      if (error.code === ErrorCode.VERSION_UNSUPPORTED) this.stop(); // nối lại không giúp được: app báo "cần cập nhật"
      return;
    }
    try {
      req.onReply?.(env);
    } catch (e) {
      req.reject(e);
      return;
    }
    req.resolve(env);
  }

  private onEvent(gen: number, env: Envelope): void {
    switch (env.op) {
      case SystemOp.SERVER_DRAINING: {
        const url = this.currentUrl;
        this.emitter.emit("draining", { url });
        const retry = env.error?.retryAfterMs ? env.error.retryAfterMs : 1000;
        // Chuyển sang gateway khác; rải ngẫu nhiên để các client không nối lại cùng lúc.
        this.linkLost(gen, "server draining", true, Math.floor(this.random() * retry));
        return;
      }
      case SystemOp.RESYNC_REQUIRED:
        this.requestResync("server");
        return;
      case SystemOp.PONG:
        return;
      case SystemOp.ROOM_REMOVED: {
        try {
          const { reason, membershipId } = fromBinary(RoomMembershipSchema, env.body);
          const room = big(env.room);
          this.detachRoom(room);
          this.emitter.emit("roomRemoved", { room, membershipId, reason });
        } catch (error) {
          this.emitter.emit("error", { error, where: "decode RoomMembership" });
        }
        break;
      }
      case WalletOp.BALANCE_EVENT: {
        try {
          const ev = fromBinary(BalanceEventSchema, env.body);
          if (ev.balance) this.emitter.emit("balance", { eventId: ev.eventId, balance: ev.balance });
        } catch (e) {
          this.emitter.emit("error", { error: e, where: "decode BalanceEvent" });
        }
        break;
      }
      default:
        break;
    }
    const subs = this.subscribers.get(env.op);
    if (!subs) return;
    for (const handler of [...subs]) {
      try {
        handler(env);
      } catch (e) {
        this.emitter.emit("error", { error: e, where: `subscriber op ${env.op}` });
      }
    }
  }

  // ---------------------------------------------------------------- lệnh đang chờ

  private dispatchAllActions(room?: bigint): void {
    for (const a of this.store?.list() ?? []) {
      if (room === undefined || a.room === room) this.dispatchAction(a.actionId);
    }
  }

  private dispatchAction(actionId: string): void {
    // Đang chờ hẹn gửi lại (lùi, `retry_after_ms`): để hẹn đó gửi, không gửi thêm một bản.
    if (this.currentState !== "ready" || this.inFlight.has(actionId) || this.actionTimers.has(actionId)) return;
    // Chỉ lệnh trong kho của tài khoản đang xác thực: lệnh của tài khoản khác không có ở đây nên không bao giờ được gửi.
    const action = this.store?.get(actionId);
    if (!action || this.recovering.has(action.room)) return;
    try {
      checkActionSize(action.op, action.body, action.room, this.frameLimit);
      validateAction(action.op, action.body, actionId);
    } catch (error) {
      // Có thể đã thực thi ở lần trước. Giữ biên nhận chờ đối chiếu, không lặp gửi trên liên kết lỗi.
      this.waiters.get(actionId)?.reject(error);
      this.waiters.delete(actionId);
      this.emitter.emit("error", { error, where: "replay action" });
      return;
    }
    const gen = this.gen;
    this.inFlight.add(actionId);
    this.actionAttempts.set(actionId, (this.actionAttempts.get(actionId) ?? 0) + 1);
    this.send(gen, action.op, action.body, action.room).then(
      (reply) => {
        if (gen === this.gen) this.settleAction(actionId, { actionId, ok: true, reply });
      },
      (error) => this.onActionFailure(gen, actionId, error),
    );
  }

  private onActionFailure(gen: number, actionId: string, error: unknown): void {
    if (gen !== this.gen) return; // socket đã đổi: lệnh được gửi lại khi `ready`
    this.inFlight.delete(actionId);
    if (error instanceof GatewayError && !isTransientForAction(error)) {
      this.settleAction(actionId, { actionId, ok: false, error });
      return;
    }
    // Hết giờ, OUTCOME_UNKNOWN, UNAVAILABLE, RATE_LIMITED, ...: giữ lệnh, gửi lại đúng actionId sau một lúc.
    const hint = error instanceof GatewayError ? error.retryAfterMs : 0;
    const attempts = this.actionAttempts.get(actionId) ?? 1;
    const delay = Math.max(
      hint,
      backoffDelay(attempts - 1, this.opts.actionRetryBaseMs, this.opts.actionRetryCapMs, this.random),
    );
    const old = this.actionTimers.get(actionId);
    if (old !== undefined) this.timers.clearTimeout(old);
    const timer = this.timers.setTimeout(() => {
      this.actionTimers.delete(actionId);
      this.dispatchAction(actionId);
    }, delay);
    this.actionTimers.set(actionId, timer);
  }

  private settleAction(actionId: string, result: ActionSettled): void {
    this.inFlight.delete(actionId);
    this.actionAttempts.delete(actionId);
    const timer = this.actionTimers.get(actionId);
    if (timer !== undefined) this.timers.clearTimeout(timer);
    this.actionTimers.delete(actionId);
    // Xoá khỏi kho đúng một lần, rồi mới báo.
    if (!this.store?.remove(actionId)) return;
    const waiter = this.waiters.get(actionId);
    this.waiters.delete(actionId);
    if (result.ok && result.reply) waiter?.resolve(result.reply);
    else waiter?.reject(result.error);
    this.emitter.emit("actionSettled", result);
  }
}
