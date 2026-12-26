import assert from "node:assert/strict";
import test from "node:test";
import { create } from "@bufbuild/protobuf";
import { ErrorCode, NervURIError, RequestKeySchema } from "@nerv/sdk-ts";
import { DshCordisBridgeClient, DshPermissionDeduper } from "../src/index";

test("dsh Cordis 权限卡 10 元组去重与 Bridged 客座边界", () => {
  const deduper = new DshPermissionDeduper();
  const rk = create(RequestKeySchema, {
    ownerId: "owner-a",
    nodeId: "node-1",
    instanceId: "inst-1",
    runEpoch: 1n,
    connEpoch: 2n,
    nativeRequestId: "req-7",
    requestGeneration: 1n,
    requestDigest: new Uint8Array(32).fill(0x01),
    optionsDigest: new Uint8Array(32).fill(0x02),
    cardRev: 1n,
  });

  assert.equal(deduper.claim(rk), true);
  assert.equal(deduper.claim(rk), false); // 严禁重复上报
  deduper.release(rk);
  assert.equal(deduper.claim(rk), true);

  const client = new DshCordisBridgeClient({ baseUrl: "https://hub.example.ts.net" });
  assert.equal(client.ownershipMode, "BRIDGED");
  assert.throws(
    () => client.submitTurn(),
    (err: unknown) => err instanceof NervURIError && err.code === ErrorCode.UNSUPPORTED_FEATURE,
  );
  assert.throws(
    () => client.terminateOwned(),
    (err: unknown) => err instanceof NervURIError && err.code === ErrorCode.UNSUPPORTED_FEATURE,
  );
  assert.equal(client.detach().detached, true);
  assert.equal(client.isAttached(), false);
});
