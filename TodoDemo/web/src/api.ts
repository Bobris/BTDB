// The .NET server's API (TodoEndpoints.cs); every node of the cluster answers it the same way.

export type Todo = {
  id: number;
  title: string;
  done: boolean;
  createdAt: string;
  /** When this done todo goes away by itself (a delayed backend action), if it does. */
  removeAt: string | null;
};

export type NodeInfo = {
  node: string;
  role: string;
  ready: boolean;
  storageKind: string;
  storageLocation: string;
  lastCleanup: { node: string; removed: number; at: string } | null;
};

export type StorageReport = {
  kind: string;
  location: string;
  node: string;
  readAt: string;
  database: {
    name: string;
    prefix: string;
    files: { key: string; type: string; length: number; sealed: boolean; deleteAfter: string | null }[];
    error: string | null;
  };
  eventLog: {
    prefix: string;
    objects: { key: string; topic: string; level: number; length: number }[];
    metadataKey: string;
    metadataLength: number | null;
    error: string | null;
  };
};

async function call<T>(method: string, path: string, body?: unknown): Promise<T> {
  const response = await fetch(path, {
    method,
    headers: body === undefined ? undefined : { "content-type": "application/json" },
    body: body === undefined ? undefined : JSON.stringify(body)
  });
  if (!response.ok) {
    const text = await response.text();
    throw new Error(text.replace(/^"|"$/g, "") || `${method} ${path}: ${response.status}`);
  }
  return response.status === 204 || response.status === 202 ? (undefined as T) : ((await response.json()) as T);
}

export const api = {
  list: () => call<Todo[]>("GET", "/api/todos"),
  add: (title: string) => call<{ id: number }>("POST", "/api/todos", { title }),
  change: (id: number, change: { title?: string; done?: boolean }) => call<void>("PATCH", `/api/todos/${id}`, change),
  remove: (id: number) => call<void>("DELETE", `/api/todos/${id}`),
  clearCompleted: () => call<void>("POST", "/api/todos/clear-completed"),
  node: () => call<NodeInfo>("GET", "/api/node"),
  storage: () => call<StorageReport>("GET", "/api/storage")
};
