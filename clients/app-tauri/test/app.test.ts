import assert from "node:assert/strict";
import test from "node:test";
import { create } from "@bufbuild/protobuf";
import { TimestampSchema } from "@bufbuild/protobuf/wkt";
import {
  BlockedKind,
  CardState,
  computeActionDigest,
  PendingConfirmationCardSchema,
  PresenceTier,
  SovereignActionClass,
} from "@nerv/sdk-ts";
import {
  DeviceBoundKeyManager,
  TauriConsoleBridge,
  TauriTcbWindowController,
} from "../src/index";

const encoder = new TextEncoder();

test("Tauri DEVICE_BOUND Ed25519 签字、验签与独立 TCB 窗口提交流程", async () => {
  const keyManager = new DeviceBoundKeyManager();
  const device = await keyManager.enrollNewDevice("macbook-pro-1");
  assert.equal(device.publicKeyRaw.length, 32);

  const nonce = encoder.encode("nonce-tauri-1");
  const expiresSec = 1700000000n;
  const digest = await computeActionDigest(
    "accept_federation",
    encoder.encode("peer=bob"),
    1n,
    2n,
    nonce,
    expiresSec * 1_000_000_000n,
  );

  const card = create(PendingConfirmationCardSchema, {
    cardId: "card-tauri-1",
    cardRev: 1n,
    kind: BlockedKind.SOVEREIGN_SIGNOFF,
    sovereignClass: SovereignActionClass.ACCEPT_FEDERATION,
    ownerId: "owner-alice",
    authorityId: "hub-alice",
    authorityName: "Alice Hub",
    actionType: "accept_federation",
    actionDigest: digest,
    resourceRev: 1n,
    policyRev: 2n,
    nonce,
    requiredPresence: PresenceTier.DEVICE_BOUND,
    requiredSigners: ["owner-alice", "owner-bob"],
    expiresAt: create(TimestampSchema, { seconds: expiresSec, nanos: 0 }),
  });

  const proof = await keyManager.signCard("macbook-pro-1", card);
  assert.equal(proof.tier, PresenceTier.DEVICE_BOUND);
  assert.equal(proof.deviceSignature.length, 64);
  assert.equal(await keyManager.verifyProof("macbook-pro-1", card, proof), true);

  let calledUrl = "";
  const mockFetch: typeof globalThis.fetch = async (input) => {
    calledUrl = typeof input === "string" ? input : input instanceof URL ? input.href : input.url;
    return new Response(
      JSON.stringify({ cardState: CardState.DECIDED, newCardRev: "2" }),
      { status: 200, headers: { "content-type": "application/json" } },
    );
  };

  const tcbWin = new TauriTcbWindowController(
    { baseUrl: "https://hub.example.ts.net", fetch: mockFetch },
    keyManager,
  );
  const view = tcbWin.inspectCard(card);
  assert.equal(view.crossOwner, true);
  assert.equal(view.allowSessionOnly, false);

  const res = await tcbWin.approveWithDeviceKey({
    deviceId: "macbook-pro-1",
    card,
    optionId: "approve",
    opId: "op-tauri-1",
  });
  assert.equal(calledUrl, "https://hub.example.ts.net/nerv.v1.InboxService/DecideCard");
  assert.equal(res.cardState, CardState.DECIDED);
  assert.equal(res.newCardRev, 2n);

  const bridge = new TauriConsoleBridge({
    baseUrl: "https://hub.example.ts.net",
    fetch: async () =>
      new Response(JSON.stringify({}), {
        status: 200,
        headers: { "content-type": "application/json" },
      }),
  });
  const l1 = await bridge.refreshL1("tauri-main-1");
  assert.equal(l1.swarms.length, 0);
});
