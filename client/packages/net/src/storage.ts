/**
 * Kho khoá–giá trị đồng bộ, cùng hình dạng với `localStorage` (web) và `sys.localStorage` (Cocos).
 * Dùng cho kho lệnh đang chờ; `setItem` ném lỗi (đầy bộ nhớ, bị chặn) thì lệnh KHÔNG được gửi đi.
 */
export interface KeyValueStorage {
  getItem(key: string): string | null;
  setItem(key: string, value: string): void;
  removeItem(key: string): void;
  /** Có trên localStorage: cho phép lưu mỗi lệnh dưới một khoá riêng để nhiều thẻ không ghi đè nhau. */
  readonly length?: number;
  key?(index: number): string | null;
}

/** Bản trong bộ nhớ cho test; chia sẻ cùng một thể hiện giữa hai `Connection` để mô phỏng khởi động lại app. */
export class MemoryStorage implements KeyValueStorage {
  private readonly data = new Map<string, string>();

  getItem(key: string): string | null {
    return this.data.get(key) ?? null;
  }

  setItem(key: string, value: string): void {
    this.data.set(key, value);
  }

  removeItem(key: string): void {
    this.data.delete(key);
  }
}
