import assert from "node:assert/strict";
import test from "node:test";
import { create } from "@bufbuild/protobuf";
import { TimestampSchema } from "@bufbuild/protobuf/wkt";
import {
  AgentDisplayMetaSchema,
  AgentSchema,
  BlockedKind,
  BoardMessageSchema,
  ChannelInfoSchema,
  ChannelKind,
  DelegationSchema,
  EventRefSchema,
  NodeLifecycleState,
  NodeSchema,
  NodeTrack,
  PrincipalKind,
  PrincipalSchema,
  ProjectSchema,
  QuiesceState,
  RevocationPhase,
  RoomParticipantSchema,
  RoomRhythm,
  RoomRole,
  RoomSummarySchema,
  RuntimeState,
  ScopeConfigSchema,
  ScopeKind,
  StopPhase,
  SwarmBriefSchema,
  SwarmSchema,
  SwarmSummarySchema,
  TopologyEdgeSchema,
  WorkspaceBindingSchema,
} from "@nerv/sdk-ts";
import { PeerStatusSchema, SwarmHomeSchema } from "@nerv/sdk-ts/v1alpha1";
import {
  buildInterSwarmGraph,
  buildSwarmAgentGraph,
  createInitialConsoleState,
  encodeDmChannel,
  replaceActiveStops,
  type ConsoleState,
} from "../src/index";

function boxesOverlap(
  a: { x: number; y: number; width: number; height: number },
  b: { x: number; y: number; width: number; height: number },
): boolean {
  return a.x < b.x + b.width && a.x + a.width > b.x && a.y < b.y + b.height && a.y + a.height > b.y;
}

function assertZeroOverlaps(
  items: readonly { id: string; x: number; y: number; width: number; height: number }[],
): void {
  for (let i = 0; i < items.length; i++) {
    for (let j = i + 1; j < items.length; j++) {
      assert.equal(
        boxesOverlap(items[i], items[j]),
        false,
        `元素 ${items[i].id} 与 ${items[j].id} 发生坐标重叠`,
      );
    }
  }
}

function tsAt(ms: number) {
  return create(TimestampSchema, {
    seconds: BigInt(Math.floor(ms / 1000)),
    nanos: (ms % 1000) * 1_000_000,
  });
}

function makeRichState(): ConsoleState {
  const base = createInitialConsoleState("dark");
  const withData: ConsoleState = {
    ...base,
    authorityId: "hub-alpha",
    authorityName: "Alpha Hub",
    principal: create(PrincipalSchema, {
      issuer: "hub-alpha",
      subjectId: "user-alice",
      ownerId: "owner-alice",
      kind: PrincipalKind.HUMAN,
    }),
    projects: [
      create(ProjectSchema, { projectId: "proj-core", name: "核心引擎", ownerId: "owner-alice" }),
      create(ProjectSchema, { projectId: "proj-web", name: "前端控制台", ownerId: "owner-alice" }),
    ],
    swarms: [
      create(SwarmSchema, {
        swarmId: "sw-1",
        projectId: "proj-core",
        authorityId: "hub-alpha",
        brief: create(SwarmBriefSchema, { swarmId: "sw-1", title: "分布式存储重构" }),
      }),
      create(SwarmSchema, {
        swarmId: "sw-2",
        projectId: "proj-core",
        authorityId: "hub-alpha",
        brief: create(SwarmBriefSchema, { swarmId: "sw-2", title: "一致性压测" }),
      }),
      create(SwarmSchema, {
        swarmId: "sw-3",
        projectId: "proj-web",
        authorityId: "hub-alpha",
        brief: create(SwarmBriefSchema, { swarmId: "sw-3", title: "星图可视化" }),
      }),
    ],
    dashboard: {
      ...base.dashboard,
      swarms: [
        create(SwarmSummarySchema, {
          swarmId: "sw-1",
          projectId: "proj-core",
          statusBadge: "working",
          workingAgents: 2,
          waitingAgents: 1,
          blockedAgents: 0,
          unreadInboxCount: 1,
        }),
        create(SwarmSummarySchema, {
          swarmId: "sw-2",
          projectId: "proj-core",
          statusBadge: "blocked",
          workingAgents: 0,
          waitingAgents: 0,
          blockedAgents: 1,
          pendingSovereignCards: 1,
        }),
        create(SwarmSummarySchema, {
          swarmId: "sw-3",
          projectId: "proj-web",
          statusBadge: "stopped",
          workingAgents: 0,
          waitingAgents: 1,
        }),
      ],
    },
    agents: [
      create(AgentSchema, {
        agentId: "ag-coord",
        swarmId: "sw-1",
        name: "lead-coord",
        role: "coordinator",
        roleFlags: ["envoy"],
        harness: "claude",
        model: "sonnet-4",
        ownerId: "owner-alice",
        nodeId: "node-gpu1",
        runtimeState: RuntimeState.WORKING,
        turnOpen: true,
        quiesceState: QuiesceState.BACKGROUND_ACTIVE,
        workspaceBinding: create(WorkspaceBindingSchema, {
          repoId: "repo/nerv",
          worktreeId: "/srv/nerv/wt-coord",
        }),
      }),
      create(AgentSchema, {
        agentId: "ag-w1",
        swarmId: "sw-1",
        name: "worker-api",
        role: "worker",
        harness: "codex",
        model: "gpt-5",
        ownerId: "owner-alice",
        nodeId: "node-gpu1",
        runtimeState: RuntimeState.WORKING,
        quiesceState: QuiesceState.QUIESCENT,
        displayMeta: create(AgentDisplayMetaSchema, {
          displayAgent: "Worker API",
          tokens: { work_dir: "/srv/nerv/api" },
        }),
      }),
      create(AgentSchema, {
        agentId: "ag-v1",
        swarmId: "sw-1",
        name: "qa-verifier",
        role: "verifier",
        harness: "claude",
        model: "haiku-4",
        ownerId: "owner-alice",
        nodeId: "node-cpu2",
        runtimeState: RuntimeState.WAITING,
        quiesceState: QuiesceState.QUIESCENT,
      }),
      create(AgentSchema, {
        agentId: "ag-dead",
        swarmId: "sw-1",
        name: "old-monitor",
        role: "monitor",
        harness: "claude",
        model: "haiku-4",
        ownerId: "owner-alice",
        nodeId: "node-cpu2",
        runtimeState: RuntimeState.DEAD,
        quiesceState: QuiesceState.UNOBSERVABLE,
      }),
      create(AgentSchema, {
        agentId: "ag-sw2-lead",
        swarmId: "sw-2",
        name: "stress-lead",
        role: "coordinator",
        ownerId: "owner-alice",
        nodeId: "node-cpu2",
        runtimeState: RuntimeState.BLOCKED,
        blockedKind: BlockedKind.PERMISSION,
        blockedReason: "等待写磁盘授权",
      }),
      create(AgentSchema, {
        agentId: "ag-sw3-ui",
        swarmId: "sw-3",
        name: "ui-dev",
        role: "worker",
        ownerId: "owner-alice",
        nodeId: "node-gpu1",
        runtimeState: RuntimeState.WAITING,
      }),
    ],
    nodes: [
      create(NodeSchema, {
        nodeId: "node-gpu1",
        ownerId: "owner-alice",
        track: NodeTrack.USER_OWNED,
        state: NodeLifecycleState.ACTIVE,
        directLatencyMs: 12,
        online: true,
      }),
      create(NodeSchema, {
        nodeId: "node-cpu2",
        ownerId: "owner-alice",
        track: NodeTrack.TAGGED,
        state: NodeLifecycleState.QUARANTINED,
        directLatencyMs: 0,
        relayRegion: "ap-east",
        online: true,
      }),
      create(NodeSchema, {
        nodeId: "node-pending",
        ownerId: "owner-alice",
        track: NodeTrack.STANDALONE,
        state: NodeLifecycleState.PENDING,
        online: false,
      }),
    ],
    topologyEdges: [
      create(TopologyEdgeSchema, {
        fromNodeId: "node-gpu1",
        toNodeId: "node-cpu2",
        direct: true,
        latencyMs: 18,
      }),
    ],
    swarmHomes: [
      create(SwarmHomeSchema, { swarmId: "sw-1", homeNodeId: "node-gpu1", homeEpoch: 2n }),
      create(SwarmHomeSchema, { swarmId: "sw-2", homeNodeId: "node-cpu2", homeEpoch: 1n }),
      create(SwarmHomeSchema, { swarmId: "sw-3", homeNodeId: "node-gpu1", homeEpoch: 1n }),
    ],
    channelsBySwarm: {
      "sw-1": [
        create(ChannelInfoSchema, { swarmId: "sw-1", channel: "main", kind: ChannelKind.TOPIC }),
        create(ChannelInfoSchema, { swarmId: "sw-1", channel: "arch", kind: ChannelKind.TOPIC }),
      ],
    },
    rooms: [
      create(RoomSummarySchema, {
        roomScopeRef: "room://hub-alpha/rm-cross",
        projectId: "proj-core",
        closed: false,
        config: create(ScopeConfigSchema, {
          preset: "room_blind_round",
          scopeKind: ScopeKind.ROOM,
          scopeId: "rm-cross",
          topic: "跨群架构评审",
          rhythm: RoomRhythm.BLIND_ROUND,
          participants: [
            create(RoomParticipantSchema, { participantId: "ag-coord", role: RoomRole.MODERATOR }),
            create(RoomParticipantSchema, { participantId: "ag-sw2-lead", role: RoomRole.MEMBER }),
          ],
        }),
      }),
      create(RoomSummarySchema, {
        roomScopeRef: "room://hub-alpha/rm-direct",
        projectId: "proj-web",
        closed: false,
        config: create(ScopeConfigSchema, {
          preset: "direct_link_room",
          scopeKind: ScopeKind.ROOM,
          scopeId: "rm-direct",
          topic: "Web 联调直连",
          rhythm: RoomRhythm.FREE_FLOOR,
          participants: [],
        }),
      }),
    ],
    peers: [
      create(PeerStatusSchema, {
        peerOwnerId: "owner-bob",
        peerAuthorityId: "hub-bob",
        authEpoch: 3n,
        revocationPhase: RevocationPhase.ACTIVE,
      }),
    ],
    delegations: [
      create(DelegationSchema, {
        delegationId: "del-1",
        ownerId: "owner-bob",
        projects: ["proj-core"],
        targetNodes: ["node-gpu1"],
        actions: ["agent.spawn", "board.post"],
      }),
    ],
  };

  return replaceActiveStops(withData, {
    "swarm:sw-3": {
      scopeKey: "swarm:sw-3",
      scopeKind: "swarm",
      targetId: "sw-3",
      phase: StopPhase.STOPPED,
      stopEpoch: 4n,
    },
  });
}

test("buildSwarmAgentGraph：无消息时保留清晰指挥结构基准线、支持无 Coordinator 回落与 includeDead 切换", () => {
  const state = makeRichState();
  const graph = buildSwarmAgentGraph(state, "sw-1", [], { layoutMode: "hierarchy", includeDead: true });

  assert.equal(graph.kind, "swarm-agents");
  assert.equal(graph.swarmName, "核心引擎");
  assert.equal(graph.nodes.length, 5); // Owner + 4 agents
  assert.equal(graph.stats.aliveAgents, 3);
  assert.equal(graph.stats.deadAgents, 1);
  assert.equal(graph.stats.hiddenDeadAgents, 0);

  // 无消息时全部为 structure 边：owner -> ag-coord，ag-coord -> ag-w1/ag-v1/ag-dead
  assert.equal(graph.edges.every((e) => e.kind === "structure"), true);
  assert.ok(graph.edges.some((e) => e.source === "owner" && e.target === "ag-coord"));
  assert.ok(graph.edges.some((e) => e.source === "ag-coord" && e.target === "ag-w1"));
  assert.ok(graph.edges.some((e) => e.source === "ag-coord" && e.target === "ag-v1"));
  assert.ok(graph.edges.some((e) => e.source === "ag-coord" && e.target === "ag-dead"));

  // 分层 Y 坐标严格递增且零重叠
  const owner = graph.nodes.find((n) => n.id === "owner")!;
  const coord = graph.nodes.find((n) => n.id === "ag-coord")!;
  const worker = graph.nodes.find((n) => n.id === "ag-w1")!;
  assert.ok(owner.y < coord.y && coord.y < worker.y);
  assert.equal(worker.displayName, "Worker API");
  assert.equal(worker.workDir, "/srv/nerv/api");
  assert.equal(coord.workDir, "/srv/nerv/wt-coord");
  assertZeroOverlaps(graph.nodes);

  // includeDead=false 隐藏已终止 Agent 并更新计数
  const aliveOnly = buildSwarmAgentGraph(state, "sw-1", [], { includeDead: false });
  assert.equal(aliveOnly.nodes.length, 4);
  assert.equal(aliveOnly.nodes.some((n) => n.id === "ag-dead"), false);
  assert.equal(aliveOnly.stats.hiddenDeadAgents, 1);

  // 无 Coordinator 的 Swarm：Owner 直接连接存活 Agent
  const noCoordGraph = buildSwarmAgentGraph(state, "sw-3", []);
  assert.equal(noCoordGraph.nodes.length, 2);
  assert.ok(noCoordGraph.edges.some((e) => e.source === "owner" && e.target === "ag-sw3-ui" && e.kind === "structure"));
});

test("buildSwarmAgentGraph：真实聚合 BoardMessage（@mention / DM / 隐式主对话 / parents / recentActive）与 by_node 聚类布局", () => {
  const state = makeRichState();
  const nowMs = 1_750_000_000_000;
  const dmChan = encodeDmChannel("user-alice", "ag-v1");

  const msgs = [
    // 人类在 #main 隐式发给领路 coordinator（10 分钟前，非 recentActive）
    create(BoardMessageSchema, {
      ref: create(EventRefSchema, { seq: 1n }),
      channel: "main",
      from: "user-alice",
      principal: create(PrincipalSchema, { subjectId: "user-alice", ownerId: "owner-alice", kind: PrincipalKind.HUMAN }),
      body: "请拆分 API 与测试任务",
      createdAt: tsAt(nowMs - 10 * 60 * 1000),
    }),
    // Coordinator 在 #arch @worker-api（20 秒前，recentActive=true）
    create(BoardMessageSchema, {
      ref: create(EventRefSchema, { seq: 2n }),
      channel: "arch",
      from: "ag-coord",
      resolvedMentions: ["ag-w1"],
      body: "请先实现存储索引接口",
      createdAt: tsAt(nowMs - 20 * 1000),
    }),
    // Worker 在 #arch 双向回复 Coordinator（10 秒前，recentActive=true）
    create(BoardMessageSchema, {
      ref: create(EventRefSchema, { seq: 3n }),
      channel: "arch",
      from: "ag-w1",
      explicitMentions: ["@lead-coord"],
      body: "接口已就绪，请核对",
      createdAt: tsAt(nowMs - 10 * 1000),
    }),
    // Owner 与 Verifier 私信 DM（5 秒前，recentActive=true）
    create(BoardMessageSchema, {
      ref: create(EventRefSchema, { seq: 4n }),
      channel: dmChan,
      from: "user-alice",
      body: "请重点回归边界条件",
      createdAt: tsAt(nowMs - 5 * 1000),
    }),
    // Verifier 通过 parents 回复 Worker 的 seq #3
    create(BoardMessageSchema, {
      ref: create(EventRefSchema, { seq: 5n }),
      channel: "arch",
      from: "ag-v1",
      parents: [create(EventRefSchema, { seq: 3n })],
      body: "已拉取分支开始验证",
      createdAt: tsAt(nowMs - 3 * 1000),
    }),
  ];

  const graph = buildSwarmAgentGraph(state, "sw-1", msgs, {
    layoutMode: "by_node",
    includeDead: false,
    nowMs,
  });

  // 校验真实聚合边
  const ownerToCoord = graph.edges.find(
    (e) => e.kind === "mention" && e.source === "owner" && e.target === "ag-coord",
  );
  assert.ok(ownerToCoord, "应从主对话隐式消息聚合 Owner -> Coordinator 边");
  assert.equal(ownerToCoord.count, 1);
  assert.deepEqual(ownerToCoord.channels, ["#main"]);
  assert.equal(ownerToCoord.recentActive, false);

  const coordWorker = graph.edges.find(
    (e) =>
      e.kind === "mention" &&
      ((e.source === "ag-coord" && e.target === "ag-w1") ||
        (e.source === "ag-w1" && e.target === "ag-coord")),
  );
  assert.ok(coordWorker, "应聚合 Coordinator <-> Worker 双向协作边");
  assert.equal(coordWorker.count, 2);
  assert.equal(coordWorker.bidirectional, true);
  assert.deepEqual(coordWorker.channels, ["#arch"]);
  assert.equal(coordWorker.lastSeq, 3n);
  assert.equal(coordWorker.lastSnippet, "接口已就绪，请核对");
  assert.equal(coordWorker.recentActive, true);

  const dmEdge = graph.edges.find((e) => e.kind === "dm");
  assert.ok(dmEdge, "应从 dm.v2.* 频道解析出真实 DM 边");
  assert.equal(dmEdge.source, "owner");
  assert.equal(dmEdge.target, "ag-v1");
  assert.deepEqual(dmEdge.channels, ["DM"]);
  assert.equal(dmEdge.recentActive, true);

  const causalEdge = graph.edges.find(
    (e) => e.kind === "mention" && e.source === "ag-v1" && e.target === "ag-w1",
  );
  assert.ok(causalEdge, "应从 parents 因果链解析出 Verifier -> Worker 边");

  // 校验 by_node 聚类容器与确定性不重叠布局
  assert.equal(graph.clusters.length, 2);
  assert.deepEqual(
    graph.clusters.map((c) => c.id),
    ["node-cpu2", "node-gpu1"],
  );
  assertZeroOverlaps(graph.clusters);
  assertZeroOverlaps(graph.nodes);

  // 每个 Agent 卡片必须完整位于其所属物理节点容器框内部
  for (const cluster of graph.clusters) {
    for (const memberId of cluster.memberIds) {
      const node = graph.nodes.find((n) => n.id === memberId)!;
      assert.ok(node.x >= cluster.x && node.x + node.width <= cluster.x + cluster.width);
      assert.ok(node.y >= cluster.y && node.y + node.height <= cluster.y + cluster.height);
    }
  }
});

test("buildInterSwarmGraph：多 Project/Swarm/Node/跨群 Room/联邦 Peer 全量真实关联、图层开关与零重叠", () => {
  const state = makeRichState();
  const full = buildInterSwarmGraph(state);

  assert.equal(full.kind, "inter-swarm");
  assert.equal(full.stats.projectCount, 2);
  assert.equal(full.stats.swarmCount, 3);
  assert.equal(full.stats.stoppedSwarmCount, 1);
  assert.equal(full.stats.nodeCount, 3);
  assert.equal(full.stats.roomCount, 2);
  assert.equal(full.stats.crossSwarmRoomCount, 1);
  assert.equal(full.stats.peerCount, 1);

  // Project 容器框零重叠，全部节点卡片零重叠
  assertZeroOverlaps(full.clusters);
  assertZeroOverlaps(full.nodes);

  // Swarm 状态与微缩点阵校验
  const sw1 = full.nodes.find((n) => n.id === "swarm:sw-1")!;
  assert.equal(sw1.swarmStatus, "WORKING");
  assert.equal(sw1.agentDots?.length, 4);
  assert.equal(sw1.channelCount, 2);

  const sw3 = full.nodes.find((n) => n.id === "swarm:sw-3")!;
  assert.equal(sw3.swarmStatus, "STOPPED");
  assert.equal(sw3.stopEpoch, 4n);

  // Swarm <-> Node：sw-1 HOME 在 node-gpu1，跨机 Worker 在 node-cpu2
  const homeEdge = full.edges.find(
    (e) => e.kind === "swarm_home" && e.source === "swarm:sw-1" && e.target === "node:node-gpu1",
  );
  assert.ok(homeEdge);
  assert.match(homeEdge.label, /HOME/);

  const crossNodeWorkerEdge = full.edges.find(
    (e) => e.kind === "swarm_worker_node" && e.source === "swarm:sw-1" && e.target === "node:node-cpu2",
  );
  assert.ok(crossNodeWorkerEdge);
  assert.equal(crossNodeWorkerEdge.count, 1);

  // 跨群 Room 通过 agentId 反查串联 sw-1 与 sw-2，且标记 crossSwarm=true
  const crossRoomLinks = full.edges.filter(
    (e) => e.kind === "room_link" && e.source === "room:room://hub-alpha/rm-cross",
  );
  assert.equal(crossRoomLinks.length, 2);
  assert.equal(crossRoomLinks.every((e) => e.crossSwarm === true), true);

  // 无显式 participant 的 direct_link_room 按 projectId 关联 proj-web 下的 sw-3
  const directRoomNode = full.nodes.find((n) => n.id === "room:room://hub-alpha/rm-direct")!;
  assert.equal(directRoomNode.roomKind, "direct_link_room");
  assert.deepEqual(directRoomNode.connectedSwarmIds, ["sw-3"]);

  // 联邦 Peer 通过 Delegation 关联 proj-core 下 Swarm 与 targetNodes
  const fedEdges = full.edges.filter((e) => e.kind === "federation");
  assert.ok(fedEdges.some((e) => e.target === "swarm:sw-1"));
  assert.ok(fedEdges.some((e) => e.target === "node:node-gpu1"));

  // 图层开关过滤验证
  const filtered = buildInterSwarmGraph(state, {
    showNodes: false,
    showRooms: false,
    showFederation: false,
    showStopped: false,
  });
  assert.equal(filtered.stats.nodeCount, 0);
  assert.equal(filtered.stats.roomCount, 0);
  assert.equal(filtered.stats.peerCount, 0);
  assert.equal(filtered.stats.swarmCount, 2);
  assert.equal(filtered.stats.hiddenStoppedSwarmCount, 1);
  assert.equal(filtered.nodes.some((n) => n.id === "swarm:sw-3"), false);

  // 空集群边界（0 Swarm / 0 Node / 0 Room / 0 Peer）
  const empty = buildInterSwarmGraph(createInitialConsoleState());
  assert.equal(empty.nodes.length, 0);
  assert.equal(empty.edges.length, 0);
  assert.ok(empty.viewBox.width > 0 && empty.viewBox.height > 0);
});
