# CryptPad Browser SDK `postMessage` Proxy Bridge — LLM Integration Guide

Use this document to integrate with a browser `<iframe>` running the `cryptpad-browser-sdk` `postMessage` proxy bridge when the host/plugin environment cannot open WebSockets directly.

## Architecture & Security Contract

- **Role:** The iframe owns the `cryptpad-browser-sdk` client, active `session`, and WebSocket/HTTP connections to CryptPad.
- **Transport:** `window.postMessage` using the Structured Clone algorithm (`File` and `Blob` objects can be sent and received natively without base64 encoding).
- **Origin enforcement:** The iframe checks `event.origin` against an allowlist (`ALLOWED_ORIGINS`). Always pass the exact iframe origin as `targetOrigin` when calling `iframe.contentWindow.postMessage(...)`.
- **Scope:** All public SDK methods **except** `session.admin` are exposed. Admin RPC/decree methods are intentionally excluded.
- **Session lifecycle:** Call `createClient` once, then `connect` or `connectWithSSO`. After `close`, drive reads, mutations, uploads, and downloads fail until a new connection is established.

## Message Envelope Formats

### Outbound request (Host -> Iframe)

```ts
interface ProxyRequest {
  target: 'cryptpad-sdk-proxy';
  id: string; // Unique correlation ID per call
  action:
    | 'createClient'
    | 'connect'
    | 'connectWithSSO'
    | 'getDriveTree'
    | 'createFolder'
    | 'moveItem'
    | 'deleteFile'
    | 'uploadFile'
    | 'downloadFile'
    | 'close';
  payload?: Record<string, unknown>;
}

```

### Inbound lifecycle signal (Iframe -> Host)

```ts
interface ProxyReadyMessage {
  source: 'cryptpad-sdk-proxy';
  type: 'ready';
}

```

### Inbound stream event (Iframe -> Host, during `uploadFile`)

```ts
interface ProxyEventMessage {
  source: 'cryptpad-sdk-proxy';
  type: 'event';
  id: string; // Matches the uploadFile request id
  event: 'uploadProgress' | 'uploadPending';
  data: { percent: number } | { id: string; size: number };
}

```

### Outbound callback reply (Host -> Iframe, for `uploadPending`)

```ts
interface ProxyPendingResponse {
  target: 'cryptpad-sdk-proxy';
  type: 'pendingResponse';
  id: string; // Matches the uploadFile request id
  cancel: boolean; // true to cancel the previous pending upload and proceed
}

```

### Inbound RPC response (Iframe -> Host)

```ts
type ProxyResponse =
  | {
      source: 'cryptpad-sdk-proxy';
      type: 'response';
      id: string;
      ok: true;
      result: unknown;
    }
  | {
      source: 'cryptpad-sdk-proxy';
      type: 'response';
      id: string;
      ok: false;
      error: {
        name?: string;
        message: string;
      };
    };

```

## Action Reference

| `action` | `payload` shape | `result` shape | Notes |
| --- | --- | --- | --- |
| `createClient` | `{ serverUrl: string; fileHost?: string; loginSalt?: string; websocketUrl?: string; websocketPath?: string }` | `{ ok: true }` | Closes any existing session first. |
| `connect` | `{ username: string; password: string; sessionToken?: string; loginSalt?: string }` | `{ ok: true }` | Requires prior `createClient`. |
| `connectWithSSO` | `{ seed: string; password?: string; sessionToken?: string }` | `{ ok: true }` | Requires prior `createClient`. |
| `getDriveTree` | `{}` (optional) | Raw CryptPad drive tree snapshot | Detached JSON-compatible snapshot; personal drive only. |
| `createFolder` | `{ path: string[]; name: string }` | `string[]` | `path` starts with `'root'`. |
| `moveItem` | `{ fromPath: string[]; destinationPath: string[] }` | `{ ok: true }` | `destinationPath` must be an existing personal folder. |
| `deleteFile` | `{ path: string[] }` | `{ ok: true }` | Permanent deletion (bypasses trash); files only. |
| `uploadFile` | `{ file: File | Blob; name?: string; path?: string[]; handlePending?: boolean }` | `{ id: string; channel: string; href: string; metadata: unknown }` | `path` is relative to root (e.g. `['Documents', 'Reports']`), not prefixed with `'root'`. |
| `downloadFile` | `{ path: string[] }` | `File` | Path starts with `'root'`. |
| `close` | `{}` (optional) | `{ ok: true }` | Idempotent; closes WebSocket/realtime connections. |

## Path Convention Differences (Important)

* **`createFolder`, `moveItem`, `deleteFile`, `downloadFile`:** Paths **must** start with `'root'` (e.g., `['root', 'Documents', 'report.pdf']`).
* **`uploadFile`:** `payload.path` is **relative to root** (e.g., `['Documents', 'Reports']` or `[]`).

## Host Client Implementation Pattern

```ts
export class CryptPadIframeClient {
  private pending = new Map<
    string,
    {
      resolve: (value: unknown) => void;
      reject: (reason?: unknown) => void;
      onProgress?: (percent: number) => void;
      onPending?: (pending: { id: string; size: number }) => Promise<boolean> | boolean;
    }
  >();

  constructor(
    private iframe: HTMLIFrameElement,
    private proxyOrigin: string,
  ) {
    window.addEventListener('message', this.handleMessage);
  }

  private handleMessage = async (event: MessageEvent) => {
    if (event.origin !== this.proxyOrigin) return;
    const msg = event.data;
    if (!msg || msg.source !== 'cryptpad-sdk-proxy') return;

    if (msg.type === 'event') {
      const entry = this.pending.get(msg.id);
      if (!entry) return;
      if (msg.event === 'uploadProgress' && entry.onProgress) {
        entry.onProgress(msg.data.percent);
      } else if (msg.event === 'uploadPending') {
        const cancel = entry.onPending ? await entry.onPending(msg.data) : false;
        this.iframe.contentWindow?.postMessage(
          {
            target: 'cryptpad-sdk-proxy',
            type: 'pendingResponse',
            id: msg.id,
            cancel: Boolean(cancel),
          },
          this.proxyOrigin,
        );
      }
      return;
    }

    if (msg.type === 'response') {
      const entry = this.pending.get(msg.id);
      if (!entry) return;
      this.pending.delete(msg.id);
      if (msg.ok) entry.resolve(msg.result);
      else entry.reject(new Error(msg.error?.message || 'Proxy RPC error'));
    }
  };

  call<T unknown>(
    action: ProxyRequest['action'],
    payload: Record<string, unknown> = {},
    callbacks?: {
      onProgress?: (percent: number) => void;
      onPending?: (pending: { id: string; size: number }) => Promise<boolean> | boolean;
    },
  ): Promise<T> {
    const win = this.iframe.contentWindow;
    if (!win) return Promise.reject(new Error('Iframe window is not available.'));

    const id = crypto.randomUUID();
    return new Promise<T>((resolve, reject) => {
      this.pending.set(id, {
        resolve: resolve as (value: unknown) => void,
        reject,
        onProgress: callbacks?.onProgress,
        onPending: callbacks?.onPending,
      });
      win.postMessage({ target: 'cryptpad-sdk-proxy', id, action, payload }, this.proxyOrigin);
    });
  }

  dispose() {
    window.removeEventListener('message', this.handleMessage);
    for (const [id, entry] of this.pending) {
      entry.reject(new Error('Client disposed before response.'));
      this.pending.delete(id);
    }
  }
}

```

## Minimal Usage Sequence

```ts
const client = new CryptPadIframeClient(iframe, '[https://proxy.example.com](https://proxy.example.com)');

await client.call('createClient', {
  serverUrl: '[https://cryptpad.example](https://cryptpad.example)',
  fileHost: '[https://files.cryptpad.example](https://files.cryptpad.example)',
});

await client.call('connect', {
  username: 'alice',
  password: secretPassword,
});

const tree = await client.call('getDriveTree');

const uploadResult = await client.call(
  'uploadFile',
  { file, name: 'report.pdf', path: ['Documents'], handlePending: true },
  {
    onProgress: (pct) => console.log(pct),
    onPending: (pending) => pending.size < 10_000_000,
  },
);

const downloaded = await client.call<File>('downloadFile', {
  path: ['root', 'Documents', 'report.pdf'],
});

await client.call('close');
client.dispose();

```

## Error Handling & Constraints

* Always ignore messages where `event.origin` does not match the trusted proxy origin or `msg.source !== 'cryptpad-sdk-proxy'`.
* Always correlate responses and events by `id`; concurrent calls are supported.
* When `handlePending` is `true` on `uploadFile`, the host **must** reply with `pendingResponse` for every `uploadPending` event or the upload promise in the iframe will stay pending.
* Configure CryptPad and reverse-proxy CORS/WebSocket allowlists for the **iframe's origin**, not the host plugin's origin.