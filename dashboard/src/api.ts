export type LogItem = {
  index: number;
  term: number;
  command: string;
  committed: boolean;
  applied: boolean;
};

export type NodeStatus = {
  nodeId: string;
  status: "UP" | "DOWN";
  role: string;
  term: number;
  leaderId: string | null;
  commitIndex: number;
  lastApplied: number;
  logSize: number;
  snapshotIndex: number;
  paused: boolean;
  adminEnabled: boolean;
  log: LogItem[];
  values: Record<string, string>;
  replicationLag: Record<string, number>;
  blockedPeers: string[];
  baseUrl: string;
  eventsUrl: string;
};

export type MetricLine = { name: string; labels: Record<string, string>; value: number };

const configuredNodes = (import.meta.env.VITE_RAFT_NODES as string | undefined)
  ?? "http://localhost:8001,http://localhost:8002,http://localhost:8003";

export const nodeUrls = configuredNodes.split(",").map((value) => value.trim()).filter(Boolean);
if (nodeUrls.length === 0) {
  nodeUrls.push("http://localhost:8001", "http://localhost:8002", "http://localhost:8003");
}

function eventsUrl(baseUrl: string): string {
  const url = new URL(baseUrl);
  url.protocol = url.protocol === "https:" ? "wss:" : "ws:";
  url.port = String(Number(url.port) + 1000);
  url.pathname = "/events";
  return url.toString();
}

export async function fetchNode(baseUrl: string): Promise<NodeStatus> {
  const response = await fetch(`${baseUrl}/api/status`, {
    signal: AbortSignal.timeout(1500),
  });
  if (!response.ok) throw new Error(`status HTTP ${response.status}`);
  const body = await response.json() as Omit<NodeStatus, "baseUrl" | "eventsUrl">;
  return { ...body, baseUrl, eventsUrl: eventsUrl(baseUrl) };
}

export async function fetchMetrics(baseUrl: string): Promise<MetricLine[]> {
  const response = await fetch(`${baseUrl}/metrics`, {
    signal: AbortSignal.timeout(1500),
  });
  if (!response.ok) throw new Error(`metrics HTTP ${response.status}`);
  const text = await response.text();
  return text.split(/\r?\n/).flatMap((line) => {
    if (!line || line.startsWith("#")) return [];
    const match = /^([a-zA-Z_:][a-zA-Z0-9_:]*)(?:\{([^}]*)\})?\s+([-+0-9.eE]+)$/.exec(line);
    if (!match) return [];
    const labels: Record<string, string> = {};
    for (const label of match[2]?.matchAll(/([a-zA-Z_][a-zA-Z0-9_]*)="((?:\\.|[^"])*)"/g) ?? []) {
      labels[label[1]] = label[2].replaceAll('\\"', '"').replaceAll("\\\\", "\\");
    }
    return [{ name: match[1], labels, value: Number(match[3]) }];
  });
}

export async function adminAction(
  node: NodeStatus,
  action: string,
  body: Record<string, unknown> = {},
): Promise<void> {
  const response = await fetch(`${node.baseUrl}/api/admin/${action}`, {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify(body),
    signal: AbortSignal.timeout(3000),
  });
  if (!response.ok) throw new Error(`admin ${action}: HTTP ${response.status}`);
}

export async function kvRequest(
  node: NodeStatus,
  request: { op: string; key: string; value?: string; expected?: string; clientId: string; seq: number },
): Promise<Record<string, unknown>> {
  const response = request.op === "GET"
    ? await fetch(`${node.baseUrl}/api/kv?key=${encodeURIComponent(request.key)}`, {
      signal: AbortSignal.timeout(4000),
    })
    : await fetch(`${node.baseUrl}/api/kv`, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify(request),
      signal: AbortSignal.timeout(4000),
    });
  const result = await response.json() as Record<string, unknown>;
  if (!response.ok) throw new Error(String(result.error ?? result.status ?? response.status));
  return result;
}
