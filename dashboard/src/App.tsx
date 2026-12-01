import { useEffect, useMemo, useRef, useState } from "react";
import type { FormEvent, ReactNode } from "react";
import {
  CartesianGrid,
  Line,
  LineChart,
  ResponsiveContainer,
  Tooltip,
  XAxis,
  YAxis,
} from "recharts";
import {
  adminAction,
  fetchMetrics,
  fetchNode,
  kvRequest,
  nodeUrls,
  type MetricLine,
  type NodeStatus,
} from "./api";

type Screen = "cluster" | "logs" | "kv" | "timeline" | "metrics" | "benchmark";
type TimelineEntry = { id: string; at: string; node: string; text: string; kind: string };
type MetricPoint = {
  time: string;
  operationsPerSecond: number;
  p50LatencyMs: number;
  p95LatencyMs: number;
  p99LatencyMs: number;
  walFsyncP95Ms: number;
  maxReplicationLag: number;
  elections: number;
  leaderChanges: number;
  leaderUptimeSeconds: number;
  committed: number;
};

const screens: Array<{ id: Screen; label: string; icon: string }> = [
  { id: "cluster", label: "Cluster", icon: "◉" },
  { id: "logs", label: "Log inspector", icon: "▤" },
  { id: "kv", label: "KV console", icon: "⌘" },
  { id: "timeline", label: "Timeline", icon: "◷" },
  { id: "metrics", label: "Metrics", icon: "▥" },
  { id: "benchmark", label: "Benchmark runner", icon: "▶" },
];

function placeholderNode(baseUrl: string, index: number): NodeStatus {
  const parsed = new URL(baseUrl);
  const httpPort = Number(parsed.port);
  const socketUrl = new URL(baseUrl);
  socketUrl.protocol = socketUrl.protocol === "https:" ? "wss:" : "ws:";
  socketUrl.port = String(httpPort + 1000);
  socketUrl.pathname = "/events";
  return {
    nodeId: `n${index + 1}`,
    status: "DOWN",
    role: "DOWN",
    term: 0,
    leaderId: null,
    commitIndex: 0,
    lastApplied: 0,
    logSize: 0,
    snapshotIndex: 0,
    paused: false,
    adminEnabled: false,
    log: [],
    values: {},
    replicationLag: {},
    blockedPeers: [],
    baseUrl,
    eventsUrl: socketUrl.toString(),
  };
}

function numeric(lines: MetricLine[], name: string): number {
  return lines.filter((line) => line.name === name).reduce((sum, line) => sum + line.value, 0);
}

function quantile(lines: MetricLine[], metricName: string, percentile: number): number {
  const buckets = new Map<number, number>();
  for (const line of lines) {
    if (line.name !== `${metricName}_bucket`) continue;
    const upperBound = line.labels.le === "+Inf" ? Number.POSITIVE_INFINITY : Number(line.labels.le);
    buckets.set(upperBound, (buckets.get(upperBound) ?? 0) + line.value);
  }
  const ordered = [...buckets.entries()].sort((left, right) => left[0] - right[0]);
  const count = buckets.get(Number.POSITIVE_INFINITY) ?? 0;
  if (count === 0) return 0;
  const target = count * percentile;
  for (const [upper, cumulative] of ordered) {
    if (cumulative >= target) return upper;
  }
  return 0;
}

function quantileValue(values: number[], percentile: number): number {
  if (values.length === 0) return 0;
  const ordered = [...values].sort((left, right) => left - right);
  return ordered[Math.min(ordered.length - 1, Math.ceil(percentile * ordered.length) - 1)];
}

function App() {
  const [screen, setScreen] = useState<Screen>("cluster");
  const [nodes, setNodes] = useState<NodeStatus[]>(nodeUrls.map(placeholderNode));
  const [metrics, setMetrics] = useState<MetricLine[]>([]);
  const [timeline, setTimeline] = useState<TimelineEntry[]>([]);
  const [metricSeries, setMetricSeries] = useState<MetricPoint[]>([]);
  const [lastFailoverMs, setLastFailoverMs] = useState<number | null>(null);
  const [selectedNode, setSelectedNode] = useState("n1");
  const [darkMode, setDarkMode] = useState(true);
  const [filter, setFilter] = useState("");
  const [notice, setNotice] = useState("");
  const previous = useRef(new Map<string, Pick<NodeStatus, "role" | "term" | "commitIndex">>());
  const previousRequests = useRef({ total: 0, at: Date.now() });
  const leaderSince = useRef({
    identity: "",
    startedAt: Date.now(),
    outageStartedAt: null as number | null,
    observedAt: Date.now(),
  });

  const selected = nodes.find((node) => node.nodeId === selectedNode) ?? nodes[0];
  const active = nodes.find((node) => node.status === "UP") ?? selected;
  const adminNodes = nodes.filter((node) => node.adminEnabled);
  const socketState = nodes.map((node) => `${node.nodeId}:${node.status}`).join(",");

  useEffect(() => {
    let activeEffect = true;
    const refresh = async () => {
      const results = await Promise.all(nodeUrls.map(async (url, index) => {
        try {
          const node = await fetchNode(url);
          let samples: MetricLine[] = [];
          try {
            samples = await fetchMetrics(url);
          } catch {
            setNotice(`Metrics endpoint is unavailable on ${node.nodeId}.`);
          }
          return { node, samples };
        } catch {
          return { node: placeholderNode(url, index), samples: [] as MetricLine[] };
        }
      }));
      if (!activeEffect) return;
      const nextNodes = results.map((result) => result.node);
      const nextMetrics = results.flatMap((result) => result.samples);
      setNodes(nextNodes);
      setMetrics(nextMetrics);
      const total = numeric(nextMetrics, "client_requests_total");
      const now = Date.now();
      const elapsedSeconds = Math.max(0.001, (now - previousRequests.current.at) / 1000);
      const requestRate = Math.max(0, (total - previousRequests.current.total) / elapsedSeconds);
      previousRequests.current = { total, at: now };
      const currentLeader = nextNodes.find((node) => node.status === "UP" && node.role === "LEADER");
      const identity = currentLeader ? `${currentLeader.nodeId}:${currentLeader.term}` : "";
      let outageStartedAt = leaderSince.current.outageStartedAt;
      if (!identity && leaderSince.current.identity) outageStartedAt = now;
      if (identity && !leaderSince.current.identity && outageStartedAt !== null) {
        setLastFailoverMs(now - outageStartedAt);
        outageStartedAt = null;
      } else if (identity && leaderSince.current.identity
        && identity !== leaderSince.current.identity) {
        setLastFailoverMs(now - leaderSince.current.observedAt);
      }
      if (identity !== leaderSince.current.identity) {
        leaderSince.current = {
          identity, startedAt: now, outageStartedAt, observedAt: now,
        };
      } else {
        leaderSince.current = { ...leaderSince.current, outageStartedAt, observedAt: now };
      }
      setMetricSeries((current) => [...current.slice(-59), {
        time: new Date(now).toLocaleTimeString(),
        operationsPerSecond: requestRate,
        p50LatencyMs: quantile(nextMetrics, "client_request_latency_seconds", 0.50) * 1000,
        p95LatencyMs: quantile(nextMetrics, "client_request_latency_seconds", 0.95) * 1000,
        p99LatencyMs: quantile(nextMetrics, "client_request_latency_seconds", 0.99) * 1000,
        walFsyncP95Ms: quantile(nextMetrics, "wal_fsync_latency_seconds", 0.95) * 1000,
        maxReplicationLag: Math.max(0, ...nextNodes.flatMap(
          (node) => Object.values(node.replicationLag))),
        elections: numeric(nextMetrics, "raft_elections_total"),
        leaderChanges: numeric(nextMetrics, "raft_leader_changes_total"),
        leaderUptimeSeconds: identity ? (now - leaderSince.current.startedAt) / 1000 : 0,
        committed: Math.max(0, ...nextNodes.map((node) => node.commitIndex)),
      }]);
    };

    void refresh();
    const interval = window.setInterval(() => void refresh(), 1000);
    return () => {
      activeEffect = false;
      window.clearInterval(interval);
    };
  }, []);

  useEffect(() => {
    const sockets = nodeUrls.map((_url, index) => {
      const node = nodes[index];
      if (!node || node.status !== "UP") return null;
      const socket = new WebSocket(node.eventsUrl);
      socket.onmessage = (message) => {
        try {
          const payload = JSON.parse(String(message.data)) as {
            timestamp: string;
            node: Pick<NodeStatus, "nodeId" | "role" | "term" | "commitIndex">;
          };
          const current = payload.node;
          const old = previous.current.get(current.nodeId);
          const entries: TimelineEntry[] = [];
          if (old && (old.role !== current.role || old.term !== current.term)) {
            entries.push({
              id: `${current.nodeId}-${current.term}-${current.role}-${payload.timestamp}`,
              at: payload.timestamp,
              node: current.nodeId,
              text: `${old.role} → ${current.role} (term ${current.term})`,
              kind: current.role.toLowerCase(),
            });
          }
          if (old && current.commitIndex > old.commitIndex) {
            entries.push({
              id: `${current.nodeId}-commit-${current.commitIndex}`,
              at: payload.timestamp,
              node: current.nodeId,
              text: `Commit index advanced to ${current.commitIndex}`,
              kind: "commit",
            });
          }
          previous.current.set(current.nodeId, {
            role: current.role,
            term: current.term,
            commitIndex: current.commitIndex,
          });
          if (entries.length > 0) {
            setTimeline((currentEntries) => [...entries, ...currentEntries].slice(0, 300));
          }
        } catch {
          setNotice("Received an unreadable event from a node WebSocket.");
        }
      };
      return socket;
    });
    return () => sockets.forEach((socket) => socket?.close());
  }, [socketState]);

  useEffect(() => {
    if (!notice) return undefined;
    const timeout = window.setTimeout(() => setNotice(""), 5000);
    return () => window.clearTimeout(timeout);
  }, [notice]);

  const filteredTimeline = useMemo(() => timeline.filter((event) =>
    `${event.node} ${event.text} ${event.kind}`.toLowerCase().includes(filter.toLowerCase())),
  [filter, timeline]);

  async function invokeAdmin(action: string, body?: Record<string, unknown>, node = selected) {
    if (!node || !node.adminEnabled) {
      setNotice("Admin controls are disabled. Start the server with --enable-admin.");
      return;
    }
    try {
      await adminAction(node, action, body);
      setNotice(`${action} requested on ${node.nodeId}.`);
    } catch (error) {
      setNotice(error instanceof Error ? error.message : String(error));
    }
  }

  return (
    <div className={`app-shell ${darkMode ? "theme-dark" : "theme-light"}`}>
      <aside className="sidebar">
        <div className="brand">
          <div className="brand-mark">R</div>
          <div><strong>RaftKV</strong><span>Control room</span></div>
        </div>
        <div className="sidebar-section">OBSERVE</div>
        <nav className="navigation" aria-label="Dashboard screens">
          {screens.map((item) => (
            <button
              className={`nav-item ${screen === item.id ? "selected" : ""}`}
              key={item.id}
              onClick={() => setScreen(item.id)}
            >
              <span className="nav-icon">{item.icon}</span>{item.label}
              {item.id === "cluster" && <span className="nav-count">{nodes.length}</span>}
            </button>
          ))}
        </nav>
        <div className="sidebar-bottom">
          <div className="connection-indicator">
            <span className={nodes.some((node) => node.status === "UP") ? "live-dot" : "dead-dot"} />
            {nodes.filter((node) => node.status === "UP").length}/{nodes.length} nodes reachable
          </div>
          <button className="theme-toggle" onClick={() => setDarkMode((current) => !current)}>
            {darkMode ? "☼  Light appearance" : "◐  Dark appearance"}
          </button>
          <div className="sidebar-footnote">Raft consensus · single group</div>
        </div>
      </aside>

      <main className="main-content">
        <header className="topbar">
          <div className="breadcrumb"><span>RAFTKV</span><b>/</b>{screens.find((item) => item.id === screen)?.label}</div>
          <div className="topbar-right">
            <span className="stream-status"><span className="live-dot" /> LIVE STREAM</span>
            <span className="topbar-divider" />
            <span className="cluster-label">LOCAL CLUSTER</span>
          </div>
        </header>
        {notice && <div className="notice" role="status">{notice}<button onClick={() => setNotice("")}>×</button></div>}

        {screen === "cluster" && (
          <ClusterScreen
            nodes={nodes}
            selectedNode={selectedNode}
            onSelect={setSelectedNode}
            onAdmin={invokeAdmin}
            adminNodes={adminNodes}
          />
        )}
        {screen === "logs" && <LogScreen nodes={nodes} />}
        {screen === "kv" && <KeyValueScreen node={active} onNotice={setNotice} />}
        {screen === "timeline" && (
          <TimelineScreen entries={filteredTimeline} filter={filter} onFilter={setFilter}
            onSelect={(node) => { setSelectedNode(node); setScreen("cluster"); }} />
        )}
        {screen === "metrics" && <MetricsScreen data={metricSeries} metrics={metrics}
          nodes={nodes} lastFailoverMs={lastFailoverMs} />}
        {screen === "benchmark" && <BenchmarkScreen node={active} onNotice={setNotice} />}
      </main>
    </div>
  );
}

function PageHeader({ eyebrow, title, detail, action }: {
  eyebrow: string; title: string; detail: string; action?: ReactNode;
}) {
  return (
    <div className="page-header">
      <div><div className="eyebrow">{eyebrow}</div><h1>{title}</h1><p>{detail}</p></div>
      {action}
    </div>
  );
}

function ClusterScreen({
  nodes, selectedNode, onSelect, onAdmin, adminNodes,
}: {
  nodes: NodeStatus[];
  selectedNode: string;
  onSelect: (node: string) => void;
  onAdmin: (action: string, body?: Record<string, unknown>, node?: NodeStatus) => Promise<void>;
  adminNodes: NodeStatus[];
}) {
  const [peer, setPeer] = useState("");
  const [latency, setLatency] = useState(0);
  const [loss, setLoss] = useState(0);
  const [monkey, setMonkey] = useState(false);
  const [animationsPaused, setAnimationsPaused] = useState(false);
  const [animationSpeed, setAnimationSpeed] = useState(1);
  const selected = nodes.find((node) => node.nodeId === selectedNode) ?? nodes[0];
  const adminNodeIds = adminNodes.map((node) => node.nodeId).join(",");
  const adminNodesRef = useRef(adminNodes);
  const topologyRef = useRef<SVGSVGElement>(null);
  const onAdminRef = useRef(onAdmin);
  const timers = useRef<number[]>([]);
  const stoppedNodes = useRef(new Set<string>());
  useEffect(() => { onAdminRef.current = onAdmin; }, [onAdmin]);
  useEffect(() => { adminNodesRef.current = adminNodes; }, [adminNodes]);
  useEffect(() => {
    if (animationsPaused) topologyRef.current?.pauseAnimations();
    else topologyRef.current?.unpauseAnimations();
  }, [animationsPaused]);

  async function runPreset(preset: string) {
    const enabled = adminNodes.filter((node) => node.adminEnabled);
    if (enabled.length === 0) return;
    if (preset === "kill-leader") {
      const leader = enabled.find((node) => node.role === "LEADER") ?? enabled[0];
      await onAdmin("kill", undefined, leader);
    } else if (preset === "split-brain") {
      const minority = enabled.slice(0, Math.max(1, Math.floor(enabled.length / 2)));
      const majority = enabled.filter((node) => !minority.includes(node));
      for (const left of minority) {
        for (const right of majority) {
          await onAdmin("partition", { peer: right.nodeId }, left);
          await onAdmin("partition", { peer: left.nodeId }, right);
        }
      }
    } else if (preset === "rolling-restart") {
      for (const node of enabled) {
        await onAdmin("kill", undefined, node);
        await new Promise((resolve) => window.setTimeout(resolve, 500));
        await onAdmin("restart", undefined, node);
        await new Promise((resolve) => window.setTimeout(resolve, 500));
      }
    } else if (preset === "slow-follower") {
      const follower = enabled.find((node) => node.role === "FOLLOWER") ?? enabled[0];
      await onAdmin("faults", { latencyMillis: 250, packetLossPercent: 0 }, follower);
    } else if (preset === "lose-majority") {
      const stopped = enabled.slice(0, Math.floor(enabled.length / 2) + 1);
      for (const node of stopped) await onAdmin("kill", undefined, node);
      await new Promise((resolve) => window.setTimeout(resolve, 5000));
      for (const node of stopped) await onAdmin("restart", undefined, node);
    }
  }

  async function applyNetworkFaults(clear = false) {
    for (const node of adminNodes) {
      await onAdmin(clear ? "clear-faults" : "faults", clear ? undefined : {
        latencyMillis: latency,
        packetLossPercent: loss,
      }, node);
    }
  }

  useEffect(() => {
    if (!monkey || adminNodes.length === 0) return undefined;
    const interval = window.setInterval(() => {
      const available = adminNodesRef.current.filter((node) => node.status === "UP");
      if (available.length === 0) return;
      const node = available[Math.floor(Math.random() * available.length)];
      const action = Math.floor(Math.random() * 4);
      if (action === 0) {
        void onAdminRef.current(node.paused ? "resume" : "pause", undefined, node);
        if (!node.paused) timers.current.push(window.setTimeout(
          () => void onAdminRef.current("resume", undefined, node), 1800));
      } else if (action === 1) {
        void onAdminRef.current("kill", undefined, node);
        stoppedNodes.current.add(node.nodeId);
        timers.current.push(window.setTimeout(() => {
          void onAdminRef.current("restart", undefined, node);
          stoppedNodes.current.delete(node.nodeId);
        }, 2200));
      } else if (action === 2) {
        const peerNode = adminNodes.find((candidate) => candidate.nodeId !== node.nodeId);
        if (peerNode) {
          void onAdminRef.current("partition", { peer: peerNode.nodeId }, node);
          timers.current.push(window.setTimeout(
            () => void onAdminRef.current("heal", { peer: peerNode.nodeId }, node), 1800));
        }
      } else {
        void onAdminRef.current("faults", {
          latencyMillis: 100 + Math.floor(Math.random() * 200),
          packetLossPercent: 1 + Math.floor(Math.random() * 5),
        }, node);
        timers.current.push(window.setTimeout(
          () => void onAdminRef.current("clear-faults", undefined, node), 1800));
      }
    }, 5000);
    return () => {
      window.clearInterval(interval);
      for (const timer of timers.current) window.clearTimeout(timer);
      timers.current = [];
      for (const node of adminNodesRef.current) {
        if (stoppedNodes.current.has(node.nodeId)) {
          void onAdminRef.current("restart", undefined, node);
          stoppedNodes.current.delete(node.nodeId);
        }
        if (node.paused) void onAdminRef.current("resume", undefined, node);
        void onAdminRef.current("clear-faults", undefined, node);
        for (const peerNode of adminNodesRef.current) {
          if (peerNode.nodeId !== node.nodeId) {
            void onAdminRef.current("heal", { peer: peerNode.nodeId }, node);
          }
        }
      }
    };
  }, [adminNodeIds, monkey]);

  const center = 180;
  const radius = 124;
  const coordinates = nodes.map((node, index) => {
    const angle = -Math.PI / 2 + (Math.PI * 2 * index) / Math.max(nodes.length, 1);
    return { node, x: center + radius * Math.cos(angle), y: center + radius * Math.sin(angle) };
  });
  const selectedPeers = nodes.filter((node) => node.nodeId !== selected?.nodeId);

  return (
    <div className={animationsPaused ? "animations-paused" : ""}>
      <PageHeader eyebrow="CONSENSUS OVERVIEW" title="Cluster view"
        detail="Live node state, replication health, and controlled fault injection."
        action={<span className="updated-label"><span className="live-dot" /> Refreshes every second</span>} />
      <div className="cluster-layout">
        <section className="panel topology-panel">
          <div className="panel-heading">
            <div><h2>Topology</h2><p>Heartbeat and replication links</p></div>
            <div className="topology-tools">
              <button className="button quiet" aria-pressed={animationsPaused}
                onClick={() => setAnimationsPaused((paused) => !paused)}>
                {animationsPaused ? "Resume animation" : "Pause animation"}
              </button>
              <label>Speed {animationSpeed.toFixed(2)}×
                <input aria-label="Animation speed" type="range" min="0.25" max="4" step="0.25"
                  value={animationSpeed}
                  onChange={(event) => setAnimationSpeed(Number(event.target.value))} />
              </label>
              <span className="pill neutral">{nodes.length} nodes</span>
            </div>
          </div>
          <div className="topology">
            <svg ref={topologyRef} viewBox="0 0 360 360" role="img" aria-label="Raft node topology">
              {coordinates.map((point, index) => coordinates.slice(index + 1).map((other) => {
                const blocked = point.node.blockedPeers.includes(other.node.nodeId)
                  || other.node.blockedPeers.includes(point.node.nodeId);
                return (
                  <g key={`${point.node.nodeId}-${other.node.nodeId}`}>
                    <line x1={point.x} y1={point.y} x2={other.x} y2={other.y}
                      className={blocked ? "link-line partitioned" : "link-line"} />
                    {!blocked && <circle r="3" className="link-pulse">
                      <animateMotion dur={`${2.4 / animationSpeed}s`} repeatCount="indefinite"
                        path={`M ${point.x} ${point.y} L ${other.x} ${other.y}`} />
                    </circle>}
                  </g>
                );
              }))}
            </svg>
            {coordinates.map(({ node, x, y }) => (
              <button
                key={node.nodeId}
                className={`node-orbit ${node.role.toLowerCase()} ${node.status.toLowerCase()} ${selectedNode === node.nodeId ? "focused" : ""}`}
                style={{ left: `${(x / 360) * 100}%`, top: `${(y / 360) * 100}%` }}
                onClick={() => onSelect(node.nodeId)}
                aria-label={`${node.nodeId}, ${node.role}, term ${node.term}`}
              >
                <span className="node-symbol">{node.role === "LEADER" ? "♛" : node.status === "DOWN" ? "×" : "●"}</span>
                <strong>{node.nodeId}</strong>
                <span>{node.role === "DOWN" ? "unreachable" : node.role.toLowerCase()}</span>
                {node.paused && <i className="paused-badge">PAUSED</i>}
              </button>
            ))}
            <div className="topology-caption">Raft group · one leader per term</div>
          </div>
          <div className="topology-legend">
            <span><i className="legend-dot leader" />Leader</span>
            <span><i className="legend-dot follower" />Follower</span>
            <span><i className="legend-dot candidate" />Candidate</span>
            <span><i className="legend-dot down" />Down</span>
            <span><i className="legend-line" />Partitioned link</span>
          </div>
        </section>

        <section className="panel node-detail-panel">
          <div className="panel-heading">
            <div><h2>{selected?.nodeId ?? "Node"} details</h2><p>Selected node diagnostics</p></div>
            <span className={`pill ${selected?.status === "UP" ? "success" : "danger"}`}>
              {selected?.status ?? "DOWN"}
            </span>
          </div>
          {selected && (
            <>
              <div className="stat-grid">
                <Stat label="TERM" value={selected.term} />
                <Stat label="COMMIT INDEX" value={selected.commitIndex} />
                <Stat label="LAST APPLIED" value={selected.lastApplied} />
                <Stat label="LOG ENTRIES" value={selected.logSize} />
                <Stat label="SNAPSHOT INDEX" value={selected.snapshotIndex} />
                <Stat label="LEADER ID" value={selected.leaderId ?? "—"} />
              </div>
              <div className="panel-subtitle">Replication lag</div>
              <div className="lag-list">
                {Object.entries(selected.replicationLag).map(([follower, lag]) => (
                  <div className="lag-row" key={follower}>
                    <span>{follower}</span><div className="lag-track"><i style={{ width: `${Math.min(100, lag * 4)}%` }} /></div>
                    <b>{lag} entries</b>
                  </div>
                ))}
                {Object.keys(selected.replicationLag).length === 0 && <span className="muted">Available on the leader node.</span>}
              </div>
            </>
          )}
        </section>
      </div>

      <section className="panel fault-panel">
        <div className="panel-heading">
          <div><h2>Fault controls</h2><p>Admin controls are opt-in and disabled unless the server was started with <code>--enable-admin</code>.</p></div>
          <span className={`pill ${adminNodes.length > 0 ? "warning" : "neutral"}`}>
            {adminNodes.length > 0 ? "ADMIN ENABLED" : "ADMIN DISABLED"}
          </span>
        </div>
        {adminNodes.length > 0 ? (
          <div className="fault-controls">
            <div className="control-block">
              <label>Node lifecycle</label>
              <div className="button-row">
                <button className="button danger-button" disabled={!selected?.adminEnabled}
                  onClick={() => selected && void onAdmin("kill", undefined, selected)}>Stop node</button>
                <button className="button" disabled={!selected?.adminEnabled}
                  onClick={() => selected && void onAdmin("restart", undefined, selected)}>Restart</button>
                <button className="button" disabled={!selected?.adminEnabled || selected?.paused}
                  onClick={() => selected && void onAdmin("pause", undefined, selected)}>Pause</button>
                <button className="button" disabled={!selected?.adminEnabled || !selected?.paused}
                  onClick={() => selected && void onAdmin("resume", undefined, selected)}>Resume</button>
              </div>
            </div>
            <div className="control-block">
              <label htmlFor="peer-select">Cut / heal one-way link from {selected?.nodeId}</label>
              <div className="inline-control">
                <select id="peer-select" value={peer} onChange={(event) => setPeer(event.target.value)}>
                  <option value="">Select peer</option>
                  {selectedPeers.map((node) => <option key={node.nodeId}>{node.nodeId}</option>)}
                </select>
                <button className="button" disabled={!peer || !selected?.adminEnabled}
                  onClick={() => selected && void onAdmin("partition", { peer }, selected)}>Cut link</button>
                <button className="button" disabled={!peer || !selected?.adminEnabled}
                  onClick={() => selected && void onAdmin("heal", { peer }, selected)}>Heal link</button>
              </div>
            </div>
            <div className="control-block">
              <label>Network impairment · all nodes</label>
              <div className="impairment-control">
                <label>Latency <b>{latency} ms</b><input type="range" min="0" max="500" step="10"
                  value={latency} onChange={(event) => setLatency(Number(event.target.value))} /></label>
                <label>Packet loss <b>{loss}%</b><input type="range" min="0" max="50" step="1"
                  value={loss} onChange={(event) => setLoss(Number(event.target.value))} /></label>
                <button className="button" disabled={adminNodes.length === 0}
                  onClick={() => void applyNetworkFaults()}>Apply to all</button>
                <button className="button quiet" disabled={adminNodes.length === 0}
                  onClick={() => void applyNetworkFaults(true)}>Clear all</button>
              </div>
            </div>
            <div className="control-block monkey-block">
              <label>Chaos monkey</label>
              <button className={`toggle ${monkey ? "on" : ""}`} onClick={() => setMonkey((value) => !value)}>
                <span />{monkey ? "Running · auto-resumes paused nodes" : "Off"}
              </button>
              <small>Only enabled admin nodes are affected.</small>
            </div>
          </div>
        ) : (
          <div className="admin-locked"><span className="lock-icon">⌑</span>
            <div><strong>Fault injection is locked</strong><p>Restart the node with <code>--enable-admin</code>. Admin is off by default.</p></div>
          </div>
        )}
      </section>

      {adminNodes.length > 0 && (
        <section className="panel scenario-panel">
          <div className="panel-heading"><div><h2>Scenario presets</h2>
            <p>Controlled demonstrations; split-brain partitions the cluster into a minority and majority.</p></div>
          </div>
          <div className="button-row">
            <button className="button danger-button" title="Stop the current leader and observe a new election."
              onClick={() => void runPreset("kill-leader")}>Kill the leader</button>
            <button className="button" title="Cut both directions between a minority and the remaining majority."
              onClick={() => void runPreset("split-brain")}>Split brain attempt</button>
            <button className="button" title="Stop and restart nodes one at a time."
              onClick={() => void runPreset("rolling-restart")}>Rolling restart</button>
            <button className="button" title="Add 250 ms outbound transport latency to one follower."
              onClick={() => void runPreset("slow-follower")}>Slow follower</button>
            <button className="button" title="Stop a quorum for five seconds, then restore it."
              onClick={() => void runPreset("lose-majority")}>Lose majority · 5s</button>
          </div>
        </section>
      )}

      <section className="node-card-grid">
        {nodes.map((node) => (
          <button className={`panel node-card ${selectedNode === node.nodeId ? "active-card" : ""}`}
            onClick={() => onSelect(node.nodeId)} key={node.nodeId}>
            <div className="card-title"><span className={`role-dot ${node.role.toLowerCase()}`} />
              <strong>{node.nodeId}</strong><span className="card-role">{node.status === "DOWN" ? "down" : node.role.toLowerCase()}</span></div>
            <div className="card-metrics">
              <span>term <b>{node.term}</b></span><span>commit <b>{node.commitIndex}</b></span>
              <span>applied <b>{node.lastApplied}</b></span><span>log <b>{node.logSize}</b></span>
            </div>
          </button>
        ))}
      </section>
    </div>
  );
}

function Stat({ label, value }: { label: string; value: string | number }) {
  return <div className="stat-cell"><span>{label}</span><strong>{value}</strong></div>;
}

function LogScreen({ nodes }: { nodes: NodeStatus[] }) {
  return (
    <>
      <PageHeader eyebrow="REPLICATION DETAIL" title="Log inspector"
        detail="Compare retained entries across nodes. The display is bounded to the latest 200 entries per node." />
      <div className="log-grid">
        {nodes.map((node) => (
          <section className="panel log-node" key={node.nodeId}>
            <div className="panel-heading"><div><h2>{node.nodeId}</h2><p>{node.role} · commit {node.commitIndex}</p></div>
              <span className={`pill ${node.status === "UP" ? "success" : "danger"}`}>{node.status}</span></div>
            {node.log.length === 0 ? <div className="empty-state">No retained entries available.</div> : (
              <div className="log-strip">
                {node.log.map((entry) => (
                  <div key={`${node.nodeId}-${entry.index}`}
                    className={`log-entry term-${entry.term % 6} ${entry.committed ? "committed" : "uncommitted"}`}
                    title={`${entry.command}\nindex=${entry.index}, term=${entry.term}`}>
                    <div className="log-entry-index">{entry.index}:{entry.term}</div>
                    <div className="log-entry-state">{entry.applied ? "✓ applied" : entry.committed ? "● committed" : "○ pending"}</div>
                    <code>{entry.command.slice(0, 80)}</code>
                  </div>
                ))}
              </div>
            )}
          </section>
        ))}
      </div>
    </>
  );
}

function KeyValueScreen({ node, onNotice }: { node: NodeStatus; onNotice: (message: string) => void }) {
  const [operation, setOperation] = useState("PUT");
  const [key, setKey] = useState("demo-key");
  const [value, setValue] = useState("raftkv");
  const [expected, setExpected] = useState("");
  const [response, setResponse] = useState<Record<string, unknown> | null>(null);
  const [busy, setBusy] = useState(false);
  const [sequence, setSequence] = useState(0);
  const values = node?.values ?? {};

  async function submit(event: FormEvent) {
    event.preventDefault();
    if (!node || node.status !== "UP") return;
    setBusy(true);
    try {
      const result = await kvRequest(node, {
        op: operation, key, value, expected,
        clientId: "dashboard-console", seq: sequence + 1,
      });
      setSequence((current) => current + 1);
      setResponse(result);
      onNotice(`${operation} completed through the cluster API.`);
    } catch (error) {
      setResponse({ status: "ERROR", error: error instanceof Error ? error.message : String(error) });
    } finally {
      setBusy(false);
    }
  }

  return (
    <>
      <PageHeader eyebrow="CLIENT API" title="Key-value console"
        detail="Issue client operations through the server's retrying gRPC client and inspect the response." />
      <div className="console-layout">
        <section className="panel console-form-panel">
          <h2>Request</h2>
          <form onSubmit={(event) => void submit(event)}>
            <label>Operation<select value={operation} onChange={(event) => setOperation(event.target.value)}>
              {["PUT", "GET", "DELETE", "CAS"].map((item) => <option key={item}>{item}</option>)}
            </select></label>
            <label>Key<input value={key} onChange={(event) => setKey(event.target.value)} required /></label>
            {operation !== "GET" && operation !== "DELETE" && (
              <label>Value<input value={value} onChange={(event) => setValue(event.target.value)} /></label>
            )}
            {operation === "CAS" && <label>Expected value<input value={expected}
              onChange={(event) => setExpected(event.target.value)} /></label>}
            <div className="request-meta"><span>Client ID</span><code>dashboard-console</code>
              <span>Next sequence</span><code>{sequence + 1}</code></div>
            <button className="button primary-button" disabled={busy || node?.status !== "UP"}>
              {busy ? "Waiting for commit…" : `Execute ${operation}`}
            </button>
          </form>
        </section>
        <section className="panel response-panel">
          <div className="panel-heading"><div><h2>Response</h2><p>Includes the node and log indexes reported by the API.</p></div>
            <span className="pill neutral">{node?.status ?? "DOWN"}</span></div>
          {response ? <pre className="response-json">{JSON.stringify(response, null, 2)}</pre>
            : <div className="empty-state">Run an operation to see its response.</div>}
        </section>
      </div>
      <section className="panel values-panel">
        <div className="panel-heading"><div><h2>Observed keyspace</h2>
          <p>Snapshot of {node?.nodeId ?? "the selected node"} state, refreshed every second.</p></div>
          <span className="pill neutral">{Object.keys(values).length} keys</span></div>
        {Object.keys(values).length === 0 ? <div className="empty-state">No applied keys on the selected node.</div> : (
          <div className="table-scroll"><table><thead><tr><th>Key</th><th>Value</th><th>State source</th></tr></thead>
            <tbody>{Object.entries(values).map(([itemKey, itemValue]) => (
              <tr key={itemKey}><td><code>{itemKey}</code></td><td>{itemValue}</td><td>{node.nodeId}</td></tr>
            ))}</tbody></table></div>
        )}
      </section>
    </>
  );
}

function TimelineScreen({ entries, filter, onFilter, onSelect }: {
  entries: TimelineEntry[]; filter: string; onFilter: (filter: string) => void;
  onSelect: (node: string) => void;
}) {
  return (
    <>
      <PageHeader eyebrow="EVENT STREAM" title="Timeline"
        detail="Role, term, and commit-index transitions reconstructed from node WebSocket snapshots."
        action={<input className="search-input" placeholder="Filter node or event…" value={filter}
          onChange={(event) => onFilter(event.target.value)} />} />
      <section className="panel timeline-panel">
        {entries.length === 0 ? <div className="empty-state">Waiting for node transitions. The /events stream sends a snapshot every 250 ms.</div>
          : <div className="timeline-list">{entries.map((event) => (
            <button className="timeline-row" key={event.id} onClick={() => onSelect(event.node)}>
              <time>{new Date(event.at).toLocaleTimeString()}</time>
              <span className={`event-marker ${event.kind}`} />
              <strong>{event.node}</strong><span>{event.text}</span>
              <small>{event.kind}</small>
            </button>
          ))}</div>}
      </section>
    </>
  );
}

function MetricsScreen({ data, metrics, nodes, lastFailoverMs }: {
  data: MetricPoint[]; metrics: MetricLine[]; nodes: NodeStatus[];
  lastFailoverMs: number | null;
}) {
  const cards = [
    { title: "Requests / sec", value: data.at(-1)?.operationsPerSecond.toFixed(1) ?? "0.0", unit: "req/s" },
    { title: "Client latency p50", value: data.at(-1)?.p50LatencyMs.toFixed(2) ?? "0.00", unit: "ms · bucket estimate" },
    { title: "Client latency p95", value: data.at(-1)?.p95LatencyMs.toFixed(2) ?? "0.00", unit: "ms" },
    { title: "Client latency p99", value: data.at(-1)?.p99LatencyMs.toFixed(2) ?? "0.00", unit: "ms" },
    { title: "Max follower lag", value: data.at(-1)?.maxReplicationLag ?? 0, unit: "entries" },
    { title: "Elections", value: numeric(metrics, "raft_elections_total"), unit: "total" },
    { title: "Leader changes", value: numeric(metrics, "raft_leader_changes_total"), unit: "total" },
    { title: "Last failover", value: lastFailoverMs === null ? "—" : lastFailoverMs.toFixed(0),
      unit: "ms · dashboard-observed" },
    { title: "WAL fsync p95", value: `${(data.at(-1)?.walFsyncP95Ms ?? 0).toFixed(2)}`, unit: "ms · bucket estimate" },
    { title: "Leader uptime", value: data.at(-1)?.leaderUptimeSeconds.toFixed(0) ?? "0", unit: "seconds since observed term" },
  ];
  return (
    <>
      <PageHeader eyebrow="PROMETHEUS TELEMETRY" title="Metrics"
        detail="Live samples are read from each node's /metrics endpoint; latency is estimated from exported histogram buckets." />
      <div className="metric-card-grid">{cards.map((card) => (
        <div className="panel metric-card" key={card.title}><span>{card.title}</span>
          <strong>{card.value}</strong><small>{card.unit}</small></div>
      ))}</div>
      <div className="chart-grid">
        <MetricChart title="Client request rate" unit="req/s" data={data} dataKey="operationsPerSecond" color="#69d3bd" />
        <MetricChart title="Client latency p50 (bucket estimate)" unit="ms" data={data} dataKey="p50LatencyMs" color="#70a9ff" />
        <MetricChart title="Client latency p95" unit="ms" data={data} dataKey="p95LatencyMs" color="#f0bb62" />
        <MetricChart title="Client latency p99" unit="ms" data={data} dataKey="p99LatencyMs" color="#ef747d" />
        <MetricChart title="WAL fsync p95 (bucket estimate)" unit="ms" data={data} dataKey="walFsyncP95Ms" color="#b89aff" />
        <MetricChart title="Follower replication lag" unit="entries" data={data} dataKey="maxReplicationLag" color="#b99aff" />
        <MetricChart title="Election count" unit="elections" data={data} dataKey="elections" color="#ef9c65" />
        <MetricChart title="Leader changes" unit="changes" data={data} dataKey="leaderChanges" color="#f0bb62" />
        <MetricChart title="Leader uptime (observed)" unit="seconds" data={data} dataKey="leaderUptimeSeconds" color="#69d3bd" />
      </div>
      <section className="panel metrics-table-panel">
        <div className="panel-heading"><div><h2>Node telemetry</h2><p>Current metric labels and node status</p></div></div>
        <div className="table-scroll"><table><thead><tr><th>Node</th><th>Role</th><th>Term</th><th>Commit</th><th>Applied</th><th>Log</th><th>Snapshot</th><th>Requests</th></tr></thead>
          <tbody>{nodes.map((node) => (
            <tr key={node.nodeId}><td>{node.nodeId}</td><td>{node.role}</td><td>{node.term}</td>
              <td>{node.commitIndex}</td><td>{node.lastApplied}</td><td>{node.logSize}</td>
              <td>{node.snapshotIndex}</td><td>{metrics.filter((line) => line.name === "client_requests_total"
                && line.labels.node_id === node.nodeId).reduce((sum, line) => sum + line.value, 0)}</td></tr>
          ))}</tbody></table></div>
      </section>
    </>
  );
}

function MetricChart({ title, unit, data, dataKey, color }: {
  title: string; unit: string; data: MetricPoint[]; dataKey: keyof MetricPoint; color: string;
}) {
  return (
    <section className="panel chart-panel"><div className="panel-heading"><div><h2>{title}</h2><p>One-second scrape interval</p></div>
      <span className="chart-unit">{unit}</span></div>
      <div className="chart-area"><ResponsiveContainer width="100%" height="100%">
        <LineChart data={data} margin={{ left: -20, right: 12, top: 8, bottom: 0 }}>
          <CartesianGrid strokeDasharray="3 5" stroke="var(--line)" />
          <XAxis dataKey="time" tick={{ fill: "var(--muted)", fontSize: 10 }} axisLine={false} tickLine={false} />
          <YAxis tick={{ fill: "var(--muted)", fontSize: 10 }} axisLine={false} tickLine={false} />
          <Tooltip contentStyle={{ background: "var(--panel-raised)", border: "1px solid var(--line)", borderRadius: 8 }} />
          <Line type="monotone" dataKey={dataKey} stroke={color} strokeWidth={2}
            dot={false} isAnimationActive={false} />
        </LineChart>
      </ResponsiveContainer></div>
    </section>
  );
}

function BenchmarkScreen({ node, onNotice }: { node: NodeStatus; onNotice: (message: string) => void }) {
  const [workload, setWorkload] = useState("mixed");
  const [clients, setClients] = useState(4);
  const [duration, setDuration] = useState(10);
  const [running, setRunning] = useState(false);
  const [series, setSeries] = useState<Array<{ second: number; operations: number }>>([]);
  const [report, setReport] = useState<Record<string, unknown> | null>(null);

  async function run() {
    if (!node || node.status !== "UP") return;
    setRunning(true);
    setReport(null);
    setSeries([]);
    const started = Date.now();
    const deadline = started + duration * 1000;
    const latencies: number[] = [];
    let successful = 0;
    let errors = 0;
    let sequence = 0;
    let lastChart = started;
    const reportSeries: Array<{ second: number; operations: number }> = [];
    const workers = Array.from({ length: clients }, async (_, clientIndex) => {
      while (Date.now() < deadline) {
        const isRead = workload === "read-heavy" ? Math.random() < 0.8
          : workload === "write-heavy" ? Math.random() < 0.05 : Math.random() < 0.5;
        const key = `dashboard-bench-${clientIndex % 8}`;
        const before = performance.now();
        try {
          await kvRequest(node, {
            op: isRead ? "GET" : "PUT",
            key,
            value: `v-${clientIndex}-${++sequence}`,
            clientId: `dashboard-bench-${clientIndex}`,
            seq: sequence,
          });
          latencies.push(performance.now() - before);
          successful++;
        } catch {
          errors++;
        }
        const now = Date.now();
        if (now - lastChart >= 1000) {
          const point = { second: Math.floor((now - started) / 1000), operations: successful };
          reportSeries.push(point);
          setSeries([...reportSeries]);
          lastChart = now;
        }
      }
    });
    await Promise.all(workers);
    const elapsedSeconds = (Date.now() - started) / 1000;
    const result = {
      startedAt: new Date(started).toISOString(),
      node: node.nodeId,
      workload,
      clients,
      requestedSeconds: duration,
      actualSeconds: elapsedSeconds,
      successfulOperations: successful,
      errors,
      throughputOpsPerSecond: successful / elapsedSeconds,
      latencyMs: {
        p50: quantileValue(latencies, 0.5),
        p95: quantileValue(latencies, 0.95),
        p99: quantileValue(latencies, 0.99),
      },
      series: reportSeries,
    };
    setReport(result);
    setRunning(false);
    onNotice(`Browser benchmark complete: ${successful} successful operations, ${errors} errors.`);
  }

  function download() {
    if (!report) return;
    const blob = new Blob([JSON.stringify(report, null, 2)], { type: "application/json" });
    const link = document.createElement("a");
    link.href = URL.createObjectURL(blob);
    link.download = "raftkv-dashboard-benchmark.json";
    link.click();
    URL.revokeObjectURL(link.href);
  }

  function downloadMarkdown() {
    if (!report) return;
    const latency = report.latencyMs as Record<string, number>;
    const markdown = [
      "# RaftKV browser benchmark",
      "",
      `- Started: ${report.startedAt}`,
      `- Node: ${report.node}`,
      `- Workload: ${report.workload}`,
      `- Clients: ${report.clients}`,
      `- Requested duration: ${report.requestedSeconds} s`,
      `- Actual duration: ${Number(report.actualSeconds).toFixed(3)} s`,
      `- Successful operations: ${report.successfulOperations}`,
      `- Errors: ${report.errors}`,
      `- Throughput: ${Number(report.throughputOpsPerSecond).toFixed(2)} ops/s`,
      `- Latency p50 / p95 / p99: ${latency.p50.toFixed(2)} / ${latency.p95.toFixed(2)} / ${latency.p99.toFixed(2)} ms`,
      "",
      "This is a single browser-driven run, not a multi-run median.",
    ].join("\n");
    const blob = new Blob([markdown], { type: "text/markdown" });
    const link = document.createElement("a");
    link.href = URL.createObjectURL(blob);
    link.download = "raftkv-dashboard-benchmark.md";
    link.click();
    URL.revokeObjectURL(link.href);
  }

  return (
    <>
      <PageHeader eyebrow="CLOSED-LOOP CLIENT" title="Benchmark runner"
        detail="Browser-driven request loop for quick experiments. Use bench/run.sh for reproducible multi-run measurements." />
      <div className="benchmark-layout">
        <section className="panel benchmark-controls">
          <h2>Run configuration</h2>
          <label>Workload<select value={workload} onChange={(event) => setWorkload(event.target.value)}>
            <option value="read-heavy">Read-heavy · 80/20</option>
            <option value="mixed">Mixed · 50/50</option>
            <option value="write-heavy">Write-heavy · 95/5</option>
          </select></label>
          <label>Concurrent clients <b>{clients}</b><input type="range" min="1" max="16" value={clients}
            onChange={(event) => setClients(Number(event.target.value))} /></label>
          <label>Duration <b>{duration}s</b><input type="range" min="5" max="60" step="5" value={duration}
            onChange={(event) => setDuration(Number(event.target.value))} /></label>
          <div className="benchmark-target">Target node <strong>{node?.nodeId ?? "unavailable"}</strong>
            <span>{node?.status ?? "DOWN"}</span></div>
          <button className="button primary-button" disabled={running || node?.status !== "UP"}
            onClick={() => void run()}>{running ? "Benchmark running…" : "Run workload"}</button>
          {report && <div className="button-row">
            <button className="button export-button" onClick={download}>Download JSON report</button>
            <button className="button export-button" onClick={downloadMarkdown}>Download Markdown report</button>
          </div>}
        </section>
        <section className="panel benchmark-chart">
          <div className="panel-heading"><div><h2>Live operations</h2><p>Completed requests during this browser run</p></div>
            {running && <span className="pill success">RUNNING</span>}</div>
          <MetricChart title="Cumulative successful operations" unit="ops" data={series.map((point) => ({
            ...point,
            time: `${point.second}s`,
            operationsPerSecond: point.operations,
            p95LatencyMs: 0,
            p50LatencyMs: 0,
            p99LatencyMs: 0,
            walFsyncP95Ms: 0,
            maxReplicationLag: 0,
            elections: 0,
            leaderChanges: 0,
            leaderUptimeSeconds: 0,
            committed: point.operations,
          }))} dataKey="operationsPerSecond" color="#69d3bd" />
        </section>
      </div>
      {report && <section className="panel benchmark-report"><div className="panel-heading">
        <div><h2>Measured result</h2><p>This one run is not a benchmark median.</p></div>
        <span className="pill warning">SINGLE RUN</span></div>
        <div className="report-stats">
          <Stat label="SUCCESSFUL OPS" value={String(report.successfulOperations)} />
          <Stat label="ERRORS" value={String(report.errors)} />
          <Stat label="THROUGHPUT" value={`${Number(report.throughputOpsPerSecond).toFixed(2)} ops/s`} />
          <Stat label="P50" value={`${Number((report.latencyMs as Record<string, number>).p50).toFixed(2)} ms`} />
          <Stat label="P95" value={`${Number((report.latencyMs as Record<string, number>).p95).toFixed(2)} ms`} />
          <Stat label="P99" value={`${Number((report.latencyMs as Record<string, number>).p99).toFixed(2)} ms`} />
        </div>
      </section>}
    </>
  );
}

export default App;
