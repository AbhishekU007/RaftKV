import { expect, test } from "@playwright/test";
import { mkdirSync } from "node:fs";
import { dirname, resolve } from "node:path";
import { fileURLToPath } from "node:url";

test("navigates through all six dashboard screens", async ({ page }) => {
  page.on("pageerror", (error) => console.error("browser page error:", error.stack));
  await page.goto("/");

  const screens = [
    { button: "Cluster", heading: "Cluster view" },
    { button: "Log inspector", heading: "Log inspector" },
    { button: "KV console", heading: "Key-value console" },
    { button: "Timeline", heading: "Timeline" },
    { button: "Metrics", heading: "Metrics" },
    { button: "Benchmark runner", heading: "Benchmark runner" },
  ];

  for (const screen of screens) {
    await page.getByRole("button", { name: new RegExp(screen.button) }).click();
    await expect(page.locator("h1")).toHaveText(screen.heading);
  }
});

test("keeps admin controls locked when the server does not enable them", async ({ page }) => {
  await page.goto("/");

  await expect(page.getByText("Fault injection is locked")).toBeVisible();
  await expect(page.getByText("ADMIN DISABLED")).toBeVisible();
});

test("kills the current leader from the dashboard and observes a new election", async ({ page }) => {
  test.skip(process.env.RAFTKV_LIVE_CLUSTER_E2E !== "true",
    "requires an admin-enabled three-node Compose cluster");
  const nodeUrls = (process.env.VITE_RAFT_NODES ?? "")
    .split(",").map((url) => url.trim()).filter(Boolean);
  expect(nodeUrls).toHaveLength(3);

  const statuses = async () => Promise.all(nodeUrls.map(async (url) => {
    const response = await page.request.get(`${url}/api/status`);
    if (!response.ok()) throw new Error(`status HTTP ${response.status()} from ${url}`);
    return await response.json() as {
      nodeId: string; status: string; role: string; term: number; adminEnabled: boolean;
    };
  }));
  const oneLeader = async () => {
    const current = await statuses();
    return current.filter((node) => node.status === "UP" && node.role === "LEADER");
  };

  await page.goto("/");
  await expect(page.getByText("ADMIN ENABLED")).toBeVisible();
  await expect.poll(async () => (await oneLeader()).length, { timeout: 30_000 }).toBe(1);
  const before = (await oneLeader())[0];
  expect((await statuses()).every((node) => node.adminEnabled)).toBe(true);

  const imageDirectory = resolve(dirname(fileURLToPath(import.meta.url)), "../../docs/img");
  mkdirSync(imageDirectory, { recursive: true });
  await page.screenshot({ path: resolve(imageDirectory, "dashboard-before-leader-kill.png"),
    fullPage: true });

  await page.getByRole("button", { name: "Kill the leader" }).click();
  await expect.poll(async () => {
    const leaders = await oneLeader();
    return leaders.length === 1 && leaders[0].nodeId !== before.nodeId
      && leaders[0].term > before.term;
  }, { timeout: 30_000 }).toBe(true);
  const after = (await oneLeader())[0];
  await expect(page.getByRole("button", {
    name: `${after.nodeId}, LEADER, term ${after.term}`,
  })).toBeVisible();
  await page.screenshot({ path: resolve(imageDirectory, "dashboard-after-leader-election.png"),
    fullPage: true });
});
