export class SidDBError extends Error {}

export interface BatchOp {
  op: "put" | "del" | "delete";
  key: string;
  value?: unknown;
}

export class SidDB {
  namespace: string;
  static connect(uri?: string): Promise<SidDB>;
  use(namespace: string): this;
  ping(): Promise<boolean>;
  put(key: string, value: unknown): Promise<boolean>;
  get<T = unknown>(key: string): Promise<T | null>;
  delete(key: string): Promise<boolean>;
  batch(ops: BatchOp[]): Promise<number>;
  scan(prefix?: string): Promise<Record<string, unknown>>;
  close(): void;
}
