import assert from "node:assert/strict";
import test from "node:test";
import { ErrorCode, NervURIError } from "@nerv/sdk-ts";
import { boundedSwarmPark, MAX_SWARM_PARK_MS, PiUplinkBridgeClient } from "../src/index";

test("Pi Bridged 客座边界：允许 Detach，严格拒绝 TerminateOwned 与 SubmitTurn", () => {
  const bridge = new PiUplinkBridgeClient({
    sessionId: "pi-sess-1",
    nodeId: "node-mac",
    ownerId: "owner-alice",
  });
  assert.equal(bridge.handshake.ownershipMode, "BRIDGED");
  assert.equal(bridge.isAttached(), true);

  assert.throws(
    () => bridge.terminateOwned(),
    (err: unknown) => err instanceof NervURIError && err.code === ErrorCode.UNSUPPORTED_FEATURE,
  );
  assert.throws(
    () => bridge.submitTurn(),
    (err: unknown) => err instanceof NervURIError && err.code === ErrorCode.UNSUPPORTED_FEATURE,
  );

  const res = bridge.detach();
  assert.equal(res.detached, true);
  assert.equal(bridge.isAttached(), false);
});

test("boundedSwarmPark 强制上限校验、事件唤醒与超时返回", async () => {
  await assert.rejects(() =>
    boundedSwarmPark(async () => undefined, { timeoutMs: MAX_SWARM_PARK_MS + 1 }),
  );

  let ticks = 0;
  const woke = await boundedSwarmPark(
    async () => {
      ticks += 1;
      return ticks >= 2 ? "new-event" : undefined;
    },
    { timeoutMs: 200, intervalMs: 10 },
  );
  assert.equal(woke.woke, true);
  assert.equal(woke.reason, "event");
  assert.equal(woke.payload, "new-event");

  const timedOut = await boundedSwarmPark(async () => undefined, {
    timeoutMs: 30,
    intervalMs: 10,
  });
  assert.equal(timedOut.woke, false);
  assert.equal(timedOut.reason, "timeout");
});
