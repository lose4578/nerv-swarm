import assert from "node:assert/strict";
import test from "node:test";
import {
  AntigravityPaneController,
  buildAntigravityAppManifest,
  buildTcbConfirmLink,
} from "../src/index";

test("Antigravity SEP-1865 清单严格标注 visibility=['app'] 与 TCB 规范跳转", () => {
  const manifest = buildAntigravityAppManifest();
  assert.equal(manifest.extensionKey, "com.google.antigravity/ui");
  assert.equal(manifest.surfaces.aux_pane.uri, "ui://nerv/aux-pane");
  assert.equal(manifest.surfaces.global.uri, "ui://nerv/global");
  for (const tool of manifest.tools) {
    assert.deepEqual(tool.visibility, ["app"]);
  }

  assert.equal(
    buildTcbConfirmLink("https://hub.example.ts.net/ignored", "card-99"),
    "https://hub.example.ts.net/tcb/confirm?card_id=card-99",
  );
  assert.throws(() => buildTcbConfirmLink("https://hub.example.ts.net", "bad/card"));
});

test("AntigravityPaneController L1 刷新与 L2 SurfaceInterest 单调递增", async () => {
  const called: string[] = [];
  const mockFetch: typeof globalThis.fetch = async (input) => {
    const url = typeof input === "string" ? input : input instanceof URL ? input.href : input.url;
    called.push(url);
    return new Response(JSON.stringify({}), {
      status: 200,
      headers: { "content-type": "application/json" },
    });
  };
  const ctrl = new AntigravityPaneController({
    baseUrl: "https://hub.example.ts.net",
    fetch: mockFetch,
  });
  await ctrl.refreshL1("agy-pane-1");
  const rev1 = await ctrl.focusSurface("sub-1", { scopeRefs: ["board://hub-a/sw-1/1"] });
  const rev2 = await ctrl.focusSurface("sub-1", { agentIds: ["ag-2"] });
  assert.equal(rev1, 1n);
  assert.equal(rev2, 2n);
  assert.ok(called.some((u) => u.endsWith("/nerv.v1.SwarmService/GetMeshOverview")));
  assert.ok(called.some((u) => u.endsWith("/nerv.v1alpha1.SurfaceDetailService/UpdateSurfaceInterest")));
  assert.equal(
    ctrl.openTcbConfirmUrl("card-1"),
    "https://hub.example.ts.net/tcb/confirm?card_id=card-1",
  );
});
