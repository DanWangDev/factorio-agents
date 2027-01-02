import { useCallback, useEffect, useMemo, useRef, useState } from "react";
import { downsampleMarkers } from "../lib/replay";
import type {
  AgentSummary,
  CommEventFlash,
  DashboardMode,
  DiscreteEventMarker,
  Landmark,
  Position,
  ReservationArea,
  ReservationRecord,
  RunIndex,
} from "../types/events";

interface LiveMapCanvasProps {
  mode: DashboardMode;
  agents: AgentSummary[];
  landmarks: Landmark[];
  reservations?: ReservationRecord[];
  activeComms?: CommEventFlash[];
  focusedComm?: CommEventFlash | null;
  trails: Record<string, Position[]>;
  selectedAgentId: string | null;
  onSelectAgent: (agentId: string | null) => void;
  fitSignal: number;
  centerTarget?: { x: number; y: number; seq: number } | null;
  liveMutationsAllowed?: boolean;
  onMoveAgentTo?: (agentId: string, x: number, y: number) => Promise<boolean>;
  onSendDirective?: (agentId: string, text: string, pause: boolean) => Promise<boolean>;
  onReserveZone?: (agentId: string, label: string, area: ReservationArea) => Promise<boolean>;
  // Replay scrubber props
  replayIndex: RunIndex | null;
  replayCursorIndex: number;
  replayTotalEvents: number;
  replayPlaying: boolean;
  replaySpeed: number;
  replayLoading: boolean;
  replayError: string | null;
  replayStride: number;
  currentTick: number;
  currentSeq: number | null;
  markers: DiscreteEventMarker[];
  onSeekIndex: (index: number) => void;
  onSeekSeq: (seq: number) => void;
  onTogglePlay: () => void;
  onChangeSpeed: (speed: number) => void;
  onChangeStride: (stride: number) => void;
  onPrevEvent: () => void;
  onNextEvent: () => void;
}

interface CameraState {
  cx: number;
  cy: number;
  scale: number; // pixels per Factorio tile
}

const DEFAULT_CAMERA: CameraState = { cx: 0, cy: 0, scale: 8 };
const MIN_SCALE = 1.5;
const MAX_SCALE = 48;
const SPEEDS = [1, 2, 5, 10] as const;
const STRIDES = [1, 5, 10] as const;

function markerKindClass(kind: string): string {
  switch (kind) {
    case "error":
      return "kind-error";
    case "control":
      return "kind-control";
    case "agent_action":
      return "kind-agent_action";
    case "map_landmark":
      return "kind-map_landmark";
    case "reservation":
      return "kind-reservation";
    default:
      return "kind-other";
  }
}

export function LiveMapCanvas({
  mode,
  agents,
  landmarks,
  reservations = [],
  activeComms = [],
  focusedComm = null,
  trails,
  selectedAgentId,
  onSelectAgent,
  fitSignal,
  centerTarget = null,
  liveMutationsAllowed = false,
  onMoveAgentTo,
  onSendDirective,
  onReserveZone,
  replayIndex,
  replayCursorIndex,
  replayTotalEvents,
  replayPlaying,
  replaySpeed,
  replayLoading,
  replayError,
  replayStride,
  currentTick,
  currentSeq,
  markers,
  onSeekIndex,
  onSeekSeq,
  onTogglePlay,
  onChangeSpeed,
  onChangeStride,
  onPrevEvent,
  onNextEvent,
}: LiveMapCanvasProps) {
  const viewportRef = useRef<HTMLDivElement | null>(null);
  const canvasRef = useRef<HTMLCanvasElement | null>(null);
  const [camera, setCamera] = useState<CameraState>(DEFAULT_CAMERA);
  const [lockSelected, setLockSelected] = useState(false);
  const [showDelegationLines, setShowDelegationLines] = useState(true);
  const [showZones, setShowZones] = useState(true);
  const [hoverWorld, setHoverWorld] = useState<Position | null>(null);
  const [isDragging, setIsDragging] = useState(false);
  const [viewportSize, setViewportSize] = useState({ width: 800, height: 420 });
  const [contextMenu, setContextMenu] = useState<{
    screenX: number;
    screenY: number;
    worldX: number;
    worldY: number;
  } | null>(null);
  const [pingRing, setPingRing] = useState<{
    x: number;
    y: number;
    startedAt: number;
  } | null>(null);
  const [pingFrame, setPingFrame] = useState(0);
  const viewportSizeRef = useRef(viewportSize);
  viewportSizeRef.current = viewportSize;

  const dragStateRef = useRef<{
    active: boolean;
    moved: boolean;
    startX: number;
    startY: number;
    originCx: number;
    originCy: number;
  }>({
    active: false,
    moved: false,
    startX: 0,
    startY: 0,
    originCx: 0,
    originCy: 0,
  });

  // Track container size cleanly via ResizeObserver
  useEffect(() => {
    const el = viewportRef.current;
    if (!el) return;
    const update = () => {
      const rect = el.getBoundingClientRect();
      if (rect.width > 0 && rect.height > 0) {
        setViewportSize({ width: Math.floor(rect.width), height: Math.floor(rect.height) });
      }
    };
    update();
    if (typeof ResizeObserver === "undefined") {
      return;
    }
    const ro = new ResizeObserver(update);
    ro.observe(el);
    return () => ro.disconnect();
  }, []);

  const fitAll = useCallback(() => {
    const points: Position[] = [];
    for (const agent of agents) {
      points.push(agent.position);
    }
    for (const lm of landmarks) {
      points.push({ x: lm.x, y: lm.y });
    }
    for (const res of reservations) {
      if (res.area) {
        points.push(res.area.left_top, res.area.right_bottom);
      }
    }
    if (points.length === 0) {
      const autoScale = Math.max(
        MIN_SCALE,
        Math.min(12, Math.min(viewportSize.width, viewportSize.height) / 128),
      );
      setCamera({ cx: 0, cy: 0, scale: autoScale });
      return;
    }
    let minX = Infinity;
    let maxX = -Infinity;
    let minY = Infinity;
    let maxY = -Infinity;
    for (const pt of points) {
      if (pt.x < minX) minX = pt.x;
      if (pt.x > maxX) maxX = pt.x;
      if (pt.y < minY) minY = pt.y;
      if (pt.y > maxY) maxY = pt.y;
    }
    const spanX = Math.max(24, maxX - minX + 16);
    const spanY = Math.max(24, maxY - minY + 16);
    const nextScale = Math.max(
      MIN_SCALE,
      Math.min(MAX_SCALE, Math.min(viewportSize.width / spanX, viewportSize.height / spanY)),
    );
    setCamera({
      cx: (minX + maxX) / 2,
      cy: (minY + maxY) / 2,
      scale: nextScale,
    });
  }, [agents, landmarks, reservations, viewportSize.height, viewportSize.width]);

  // Trigger Fit All when parent fires fitSignal (e.g., 'f' hotkey)
  useEffect(() => {
    if (fitSignal > 0) {
      fitAll();
    }
  }, [fitSignal, fitAll]);

  // Center on explicit coordinate when Roster fires "Center Map"
  useEffect(() => {
    if (!centerTarget) return;
    setLockSelected(false);
    setCamera((prev) => ({
      ...prev,
      cx: centerTarget.x,
      cy: centerTarget.y,
      scale: Math.max(prev.scale, 10),
    }));
  }, [centerTarget]);

  // Animate amber ping ring for 1.2s after a tile command
  useEffect(() => {
    if (!pingRing) return;
    let rafId = 0;
    const step = () => {
      if (Date.now() - pingRing.startedAt > 1200) {
        setPingRing(null);
        return;
      }
      setPingFrame((f) => f + 1);
      rafId = window.requestAnimationFrame(step);
    };
    rafId = window.requestAnimationFrame(step);
    return () => window.cancelAnimationFrame(rafId);
  }, [pingRing]);

  // Close tile context menu on Escape (capture phase so App does not also clear selectedAgentId)
  useEffect(() => {
    if (!contextMenu) return;
    const onEsc = (e: KeyboardEvent) => {
      if (e.key === "Escape") {
        e.preventDefault();
        setContextMenu(null);
      }
    };
    window.addEventListener("keydown", onEsc, true);
    return () => window.removeEventListener("keydown", onEsc, true);
  }, [contextMenu]);

  // Follow selected agent when Lock Selected is enabled
  useEffect(() => {
    if (!lockSelected || !selectedAgentId) return;
    const target = agents.find((a) => a.id === selectedAgentId);
    if (!target) return;
    setCamera((prev) => ({
      ...prev,
      cx: target.position.x,
      cy: target.position.y,
    }));
  }, [agents, lockSelected, selectedAgentId]);

  const worldToScreen = useCallback(
    (wx: number, wy: number, cam: CameraState): Position => ({
      x: viewportSize.width / 2 + (wx - cam.cx) * cam.scale,
      y: viewportSize.height / 2 + (wy - cam.cy) * cam.scale,
    }),
    [viewportSize.height, viewportSize.width],
  );

  const screenToWorld = useCallback(
    (sx: number, sy: number, cam: CameraState): Position => ({
      x: cam.cx + (sx - viewportSize.width / 2) / cam.scale,
      y: cam.cy + (sy - viewportSize.height / 2) / cam.scale,
    }),
    [viewportSize.height, viewportSize.width],
  );

  // Canvas 2D rendering
  useEffect(() => {
    const canvas = canvasRef.current;
    if (!canvas) return;
    const ctx = canvas.getContext("2d");
    if (!ctx) return;

    const dpr = Math.min(window.devicePixelRatio || 1, 2);
    const { width, height } = viewportSize;
    if (canvas.width !== Math.floor(width * dpr) || canvas.height !== Math.floor(height * dpr)) {
      canvas.width = Math.floor(width * dpr);
      canvas.height = Math.floor(height * dpr);
    }

    ctx.save();
    ctx.scale(dpr, dpr);

    // Background canvas fill
    ctx.fillStyle = "#111316";
    ctx.fillRect(0, 0, width, height);

    const topLeft = screenToWorld(0, 0, camera);
    const bottomRight = screenToWorld(width, height, camera);

    // Fine 8-tile subgrid when zoomed in
    if (camera.scale >= 10) {
      ctx.strokeStyle = "rgba(42, 47, 56, 0.35)";
      ctx.lineWidth = 1;
      ctx.beginPath();
      const startX = Math.floor(topLeft.x / 8) * 8;
      const startY = Math.floor(topLeft.y / 8) * 8;
      for (let x = startX; x <= bottomRight.x; x += 8) {
        const sx = Math.round(worldToScreen(x, 0, camera).x) + 0.5;
        ctx.moveTo(sx, 0);
        ctx.lineTo(sx, height);
      }
      for (let y = startY; y <= bottomRight.y; y += 8) {
        const sy = Math.round(worldToScreen(0, y, camera).y) + 0.5;
        ctx.moveTo(0, sy);
        ctx.lineTo(width, sy);
      }
      ctx.stroke();
    }

    // 32x32 Factorio chunk grid
    ctx.strokeStyle = "rgba(58, 66, 80, 0.65)";
    ctx.lineWidth = 1;
    ctx.beginPath();
    const chunkStartX = Math.floor(topLeft.x / 32) * 32;
    const chunkStartY = Math.floor(topLeft.y / 32) * 32;
    for (let x = chunkStartX; x <= bottomRight.x; x += 32) {
      const sx = Math.round(worldToScreen(x, 0, camera).x) + 0.5;
      ctx.moveTo(sx, 0);
      ctx.lineTo(sx, height);
    }
    for (let y = chunkStartY; y <= bottomRight.y; y += 32) {
      const sy = Math.round(worldToScreen(0, y, camera).y) + 0.5;
      ctx.moveTo(0, sy);
      ctx.lineTo(width, sy);
    }
    ctx.stroke();

    // (0, 0) world origin crosshair
    const origin = worldToScreen(0, 0, camera);
    ctx.strokeStyle = "rgba(232, 155, 45, 0.5)";
    ctx.lineWidth = 1;
    ctx.beginPath();
    ctx.moveTo(origin.x - 10, origin.y);
    ctx.lineTo(origin.x + 10, origin.y);
    ctx.moveTo(origin.x, origin.y - 10);
    ctx.lineTo(origin.x, origin.y + 10);
    ctx.stroke();
    ctx.fillStyle = "rgba(232, 155, 45, 0.72)";
    ctx.font = '10px "JetBrains Mono", Consolas, monospace';
    ctx.fillText("(0,0)", origin.x + 6, origin.y - 4);

    // Zone reservation rectangles (Y-down world coordinates)
    if (showZones && reservations.length > 0) {
      for (const res of reservations) {
        if (!res.area) continue;
        const lt = worldToScreen(res.area.left_top.x, res.area.left_top.y, camera);
        const rb = worldToScreen(res.area.right_bottom.x, res.area.right_bottom.y, camera);
        const rectW = rb.x - lt.x;
        const rectH = rb.y - lt.y;
        if (rb.x < -20 || lt.x > width + 20 || rb.y < -20 || lt.y > height + 20) {
          continue;
        }

        const isSelectedOwner = selectedAgentId === res.agent_id;
        ctx.save();
        ctx.fillStyle = res.color;
        ctx.globalAlpha = isSelectedOwner ? 0.18 : 0.11;
        ctx.fillRect(lt.x, lt.y, rectW, rectH);

        ctx.globalAlpha = isSelectedOwner ? 0.95 : 0.8;
        ctx.strokeStyle = res.color;
        ctx.lineWidth = res.strict ? 2 : 1.5;
        if (!res.strict) {
          ctx.setLineDash([6, 4]);
        }
        ctx.strokeRect(lt.x, lt.y, rectW, rectH);
        ctx.setLineDash([]);

        const tagLabel = res.strict
          ? `[LOCK] ${res.agent_id}: ${res.label}`
          : `${res.agent_id}: ${res.label}`;
        ctx.font = '600 10px "JetBrains Mono", Consolas, monospace';
        const labelW = ctx.measureText(tagLabel).width + 8;
        const labelH = 15;
        const lx = Math.round(lt.x + 3);
        const ly = Math.round(lt.y + 3);

        ctx.globalAlpha = 0.85;
        ctx.fillStyle = "#141619";
        ctx.fillRect(lx, ly, labelW, labelH);
        ctx.globalAlpha = 1;
        ctx.fillStyle = res.color;
        ctx.fillText(tagLabel, lx + 4, ly + 11);
        ctx.restore();
      }
    }

    // Spatial landmarks (resource patches & placed entities) with label collision avoidance
    const occupiedLabelRects: Array<{ x: number; y: number; w: number; h: number }> = [
      { x: origin.x + 4, y: origin.y - 16, w: 38, h: 14 },
    ];
    const rectsOverlap = (
      a: { x: number; y: number; w: number; h: number },
      b: { x: number; y: number; w: number; h: number },
    ) => a.x < b.x + b.w && a.x + a.w > b.x && a.y < b.y + b.h && a.y + a.h > b.y;

    // Pre-reserve agent nameplate rects so landmark labels never paint behind/over agent names
    for (const agent of agents) {
      const pt = worldToScreen(agent.position.x, agent.position.y, camera);
      const radius = agent.parent_agent_id ? 6 : 8;
      const label = agent.parent_agent_id ? `${agent.id} [${agent.role}]` : agent.id;
      ctx.font = '600 11px "JetBrains Mono", Consolas, monospace';
      const boxW = ctx.measureText(label).width + 12;
      const boxH = 18;
      occupiedLabelRects.push({
        x: Math.round(pt.x - boxW / 2) - 2,
        y: Math.round(pt.y - radius - boxH - 6) - 2,
        w: boxW + 4,
        h: boxH + 4,
      });
    }

    for (const lm of landmarks) {
      const pt = worldToScreen(lm.x, lm.y, camera);
      if (pt.x < -40 || pt.x > width + 40 || pt.y < -40 || pt.y > height + 40) {
        continue;
      }
      if (lm.kind === "resource_patch_discovered") {
        const oreColor = lm.name.includes("copper")
          ? "#E07A5F"
          : lm.name.includes("coal")
            ? "#8B949E"
            : lm.name.includes("stone")
              ? "#C9B79C"
              : "#7FB3D5";
        ctx.fillStyle = oreColor;
        ctx.strokeStyle = "#141619";
        ctx.lineWidth = 1.5;
        ctx.beginPath();
        ctx.moveTo(pt.x, pt.y - 6);
        ctx.lineTo(pt.x + 6, pt.y);
        ctx.lineTo(pt.x, pt.y + 6);
        ctx.lineTo(pt.x - 6, pt.y);
        ctx.closePath();
        ctx.fill();
        ctx.stroke();
      } else {
        ctx.fillStyle = "#E89B2D";
        ctx.strokeStyle = "#141619";
        ctx.lineWidth = 1.2;
        ctx.fillRect(pt.x - 4, pt.y - 4, 8, 8);
        ctx.strokeRect(pt.x - 4, pt.y - 4, 8, 8);
      }

      if (camera.scale >= 5) {
        ctx.font = '10px "JetBrains Mono", Consolas, monospace';
        const tw = ctx.measureText(lm.name).width;
        const candidate = { x: pt.x + 6, y: pt.y - 7, w: tw + 6, h: 13 };
        if (!occupiedLabelRects.some((r) => rectsOverlap(r, candidate))) {
          occupiedLabelRects.push(candidate);
          ctx.fillStyle = "rgba(230, 237, 243, 0.72)";
          ctx.fillText(lm.name, pt.x + 8, pt.y + 3);
        }
      }
    }

    // 60-step agent trails
    for (const agent of agents) {
      const trail = trails[agent.id];
      if (!trail || trail.length < 2) continue;
      ctx.save();
      ctx.strokeStyle = agent.color;
      ctx.globalAlpha = selectedAgentId === agent.id ? 0.65 : 0.3;
      ctx.lineWidth = selectedAgentId === agent.id ? 2 : 1.5;
      ctx.beginPath();
      for (let i = 0; i < trail.length; i += 1) {
        const pt = worldToScreen(trail[i].x, trail[i].y, camera);
        if (i === 0) ctx.moveTo(pt.x, pt.y);
        else ctx.lineTo(pt.x, pt.y);
      }
      ctx.stroke();
      ctx.restore();
    }

    // Dashed parent-to-subagent delegation lines
    if (showDelegationLines) {
      const agentById = new Map(agents.map((a) => [a.id, a]));
      for (const child of agents) {
        if (!child.parent_agent_id) continue;
        const parent = agentById.get(child.parent_agent_id);
        if (!parent) continue;

        const isHighlighted =
          selectedAgentId === parent.id || selectedAgentId === child.id;
        const pPt = worldToScreen(parent.position.x, parent.position.y, camera);
        const cPt = worldToScreen(child.position.x, child.position.y, camera);

        ctx.save();
        ctx.setLineDash([6, 4]);
        ctx.strokeStyle = isHighlighted ? "#E89B2D" : parent.color;
        ctx.globalAlpha = isHighlighted ? 0.95 : 0.45;
        ctx.lineWidth = isHighlighted ? 2.2 : 1.4;
        ctx.beginPath();
        ctx.moveTo(pPt.x, pPt.y);
        ctx.lineTo(cPt.x, cPt.y);
        ctx.stroke();

        // Midpoint delegation chevron pointing from parent -> sub-agent
        const mx = (pPt.x + cPt.x) / 2;
        const my = (pPt.y + cPt.y) / 2;
        const angle = Math.atan2(cPt.y - pPt.y, cPt.x - pPt.x);
        ctx.setLineDash([]);
        ctx.fillStyle = isHighlighted ? "#E89B2D" : parent.color;
        ctx.beginPath();
        ctx.moveTo(mx + Math.cos(angle) * 5, my + Math.sin(angle) * 5);
        ctx.lineTo(mx + Math.cos(angle + 2.4) * 5, my + Math.sin(angle + 2.4) * 5);
        ctx.lineTo(mx + Math.cos(angle - 2.4) * 5, my + Math.sin(angle - 2.4) * 5);
        ctx.closePath();
        ctx.fill();
        ctx.restore();
      }
    }

    // Active path waypoint lines
    for (const agent of agents) {
      if (!agent.path_waypoints || agent.path_waypoints.length === 0) continue;
      const startPt = worldToScreen(agent.position.x, agent.position.y, camera);
      ctx.save();
      ctx.setLineDash([3, 3]);
      ctx.strokeStyle = agent.color;
      ctx.globalAlpha = selectedAgentId === agent.id ? 0.9 : 0.55;
      ctx.lineWidth = 1.5;
      ctx.beginPath();
      ctx.moveTo(startPt.x, startPt.y);
      let lastPt = startPt;
      for (const wp of agent.path_waypoints) {
        const wPt = worldToScreen(wp.x, wp.y, camera);
        ctx.lineTo(wPt.x, wPt.y);
        lastPt = wPt;
      }
      ctx.stroke();
      ctx.setLineDash([]);
      ctx.strokeRect(lastPt.x - 3, lastPt.y - 3, 6, 6);
      ctx.restore();
    }

    // Agents + dark translucent callsign nameplates
    for (const agent of agents) {
      const pt = worldToScreen(agent.position.x, agent.position.y, camera);
      const isSelected = selectedAgentId === agent.id;
      const radius = agent.parent_agent_id ? 6 : 8;

      if (isSelected) {
        ctx.beginPath();
        ctx.arc(pt.x, pt.y, radius + 5, 0, Math.PI * 2);
        ctx.strokeStyle = "#E89B2D";
        ctx.lineWidth = 2;
        ctx.stroke();
      }

      if (agent.paused) {
        ctx.beginPath();
        ctx.arc(pt.x, pt.y, radius + 2.5, 0, Math.PI * 2);
        ctx.strokeStyle = "#D29922";
        ctx.lineWidth = 2;
        ctx.stroke();
      }

      ctx.beginPath();
      ctx.arc(pt.x, pt.y, radius, 0, Math.PI * 2);
      ctx.fillStyle = agent.color;
      ctx.fill();
      ctx.strokeStyle = "#141619";
      ctx.lineWidth = 1.8;
      ctx.stroke();

      // Nameplate with dark translucent backing and 2px agent-color left bar
      const label = agent.parent_agent_id ? `${agent.id} [${agent.role}]` : agent.id;
      ctx.font = '600 11px "JetBrains Mono", Consolas, monospace';
      const textWidth = ctx.measureText(label).width;
      const boxW = textWidth + 12;
      const boxH = 18;
      const boxX = Math.round(pt.x - boxW / 2);
      const boxY = Math.round(pt.y - radius - boxH - 6);

      ctx.fillStyle = "rgba(16, 18, 22, 0.85)";
      ctx.fillRect(boxX, boxY, boxW, boxH);
      ctx.fillStyle = agent.color;
      ctx.fillRect(boxX, boxY, 2, boxH);
      ctx.strokeStyle = isSelected ? "#E89B2D" : "rgba(42, 47, 56, 0.9)";
      ctx.lineWidth = 1;
      ctx.strokeRect(boxX, boxY, boxW, boxH);

      ctx.fillStyle = "#E6EDF3";
      ctx.fillText(label, boxX + 6, boxY + 12.5);
    }

    // Transient 3-second inter-bot communication lines + vertically staggered mini speech bubbles
    const commsToRender: CommEventFlash[] = focusedComm
      ? [
          ...activeComms.filter((c) => c.id !== focusedComm.id),
          focusedComm,
        ]
      : activeComms;
    if (commsToRender.length > 0) {
      const agentById = new Map(agents.map((a) => [a.id, a]));
      const placedBubbles: Array<{ x: number; y: number; w: number; h: number }> = [];
      for (const comm of commsToRender) {
        const isFocused = focusedComm !== null && comm.id === focusedComm.id;
        const fromPos = agentById.get(comm.fromAgentId)?.position ?? comm.fromPosition;
        const toPos = comm.toAgentId
          ? (agentById.get(comm.toAgentId)?.position ?? comm.toPosition)
          : null;
        if (!fromPos) continue;
        const fromPt = worldToScreen(fromPos.x, fromPos.y, camera);

        ctx.save();
        if (comm.commKind === "direct" && toPos) {
          const toPt = worldToScreen(toPos.x, toPos.y, camera);
          ctx.strokeStyle = isFocused ? "#E89B2D" : comm.color;
          ctx.lineWidth = isFocused ? 3.4 : 2.6;
          ctx.globalAlpha = isFocused ? 1 : 0.9;
          ctx.beginPath();
          ctx.moveTo(fromPt.x, fromPt.y);
          ctx.lineTo(toPt.x, toPt.y);
          ctx.stroke();

          // Directional arrowhead at midpoint
          const mx = (fromPt.x + toPt.x) / 2;
          const my = (fromPt.y + toPt.y) / 2;
          const angle = Math.atan2(toPt.y - fromPt.y, toPt.x - fromPt.x);
          ctx.fillStyle = isFocused ? "#E89B2D" : comm.color;
          ctx.beginPath();
          ctx.moveTo(mx + Math.cos(angle) * 6, my + Math.sin(angle) * 6);
          ctx.lineTo(mx + Math.cos(angle + 2.5) * 6, my + Math.sin(angle + 2.5) * 6);
          ctx.lineTo(mx + Math.cos(angle - 2.5) * 6, my + Math.sin(angle - 2.5) * 6);
          ctx.closePath();
          ctx.fill();
        }

        const bubbleRaw = comm.toAgentId
          ? `→ ${comm.toAgentId}: ${comm.message}`
          : comm.message;
        const bubbleText =
          bubbleRaw.length > 38 ? `${bubbleRaw.slice(0, 35)}...` : bubbleRaw;
        ctx.font = '600 10px "JetBrains Mono", Consolas, monospace';
        const bw = ctx.measureText(bubbleText).width + 10;
        const bh = 16;
        const bx = Math.max(6, Math.min(width - bw - 6, Math.round(fromPt.x - bw / 2)));
        let by = Math.round(fromPt.y - 46);
        // Vertical staggering so overlapping speech bubbles never collide
        for (let tries = 0; tries < 6; tries += 1) {
          const rect = { x: bx, y: by, w: bw, h: bh };
          if (!placedBubbles.some((b) => rectsOverlap(b, rect))) {
            break;
          }
          by -= bh + 4;
        }
        placedBubbles.push({ x: bx, y: by, w: bw, h: bh });
        ctx.globalAlpha = 0.94;
        ctx.fillStyle = "#161920";
        ctx.fillRect(bx, by, bw, bh);
        ctx.strokeStyle = isFocused ? "#E89B2D" : comm.color;
        ctx.lineWidth = isFocused ? 1.8 : 1.2;
        ctx.strokeRect(bx, by, bw, bh);
        ctx.fillStyle = isFocused ? "#FFD38A" : comm.color;
        ctx.fillText(bubbleText, bx + 5, by + 11.5);
        ctx.restore();
      }
    }

    // Amber ping ring animation on commanded target tile
    if (pingRing) {
      const elapsed = Math.min(1, Math.max(0, (Date.now() - pingRing.startedAt) / 1200));
      const pt = worldToScreen(pingRing.x, pingRing.y, camera);
      ctx.save();
      ctx.strokeStyle = "#E89B2D";
      ctx.globalAlpha = Math.max(0, 1 - elapsed);
      ctx.lineWidth = 2.5;
      ctx.beginPath();
      ctx.arc(pt.x, pt.y, 6 + elapsed * 24, 0, Math.PI * 2);
      ctx.stroke();
      ctx.restore();
    }

    // Bottom-right scale indicator (tiles) — measured against label width so it never clips
    const barTiles = camera.scale >= 12 ? 8 : camera.scale >= 4 ? 16 : 32;
    const barPx = barTiles * camera.scale;
    const scaleLabel = `${barTiles} tiles (Y-down)`;
    ctx.font = '10px "JetBrains Mono", Consolas, monospace';
    const labelW = ctx.measureText(scaleLabel).width;
    const rightEdge = width - 16;
    const barStartX = Math.max(12, rightEdge - barPx);
    const labelX = Math.max(12, rightEdge - Math.max(barPx, labelW));
    const by = height - 16;
    ctx.strokeStyle = "#8B949E";
    ctx.lineWidth = 1.5;
    ctx.beginPath();
    ctx.moveTo(barStartX, by - 4);
    ctx.lineTo(barStartX, by);
    ctx.lineTo(rightEdge, by);
    ctx.lineTo(rightEdge, by - 4);
    ctx.stroke();
    ctx.fillStyle = "#9AA4B2";
    ctx.fillText(scaleLabel, labelX, by - 6);

    ctx.restore();
  }, [
    activeComms,
    agents,
    camera,
    focusedComm,
    landmarks,
    pingFrame,
    pingRing,
    reservations,
    screenToWorld,
    selectedAgentId,
    showDelegationLines,
    showZones,
    trails,
    viewportSize,
    worldToScreen,
  ]);

  // Native non-passive wheel listener so preventDefault() never triggers passive warnings
  useEffect(() => {
    const canvas = canvasRef.current;
    if (!canvas) return;

    const onWheel = (e: WheelEvent) => {
      e.preventDefault();
      if (e.deltaY === 0) return;
      const rect = canvas.getBoundingClientRect();
      const sx = e.clientX - rect.left;
      const sy = e.clientY - rect.top;
      const zoomFactor = e.deltaY < 0 ? 1.15 : 1 / 1.15;
      const { width, height } = viewportSizeRef.current;

      setCamera((prev) => {
        const nextScale = Math.max(MIN_SCALE, Math.min(MAX_SCALE, prev.scale * zoomFactor));
        const worldX = prev.cx + (sx - width / 2) / prev.scale;
        const worldY = prev.cy + (sy - height / 2) / prev.scale;
        const nextCx = worldX - (sx - width / 2) / nextScale;
        const nextCy = worldY - (sy - height / 2) / nextScale;
        return { cx: nextCx, cy: nextCy, scale: nextScale };
      });
    };

    canvas.addEventListener("wheel", onWheel, { passive: false });
    return () => {
      canvas.removeEventListener("wheel", onWheel);
    };
  }, []);

  const openTileContextMenu = (e: React.MouseEvent<HTMLCanvasElement>) => {
    const rect = e.currentTarget.getBoundingClientRect();
    const sx = e.clientX - rect.left;
    const sy = e.clientY - rect.top;
    const world = screenToWorld(sx, sy, camera);
    setContextMenu({
      screenX: Math.min(Math.max(8, sx), Math.max(8, viewportSize.width - 210)),
      screenY: Math.min(Math.max(8, sy), Math.max(8, viewportSize.height - 140)),
      worldX: Math.round(world.x * 10) / 10,
      worldY: Math.round(world.y * 10) / 10,
    });
  };

  const triggerPing = (x: number, y: number) => {
    setPingRing({ x, y, startedAt: Date.now() });
  };

  const handleMouseDown = (e: React.MouseEvent<HTMLCanvasElement>) => {
    if (e.button === 2) {
      return;
    }
    if (e.shiftKey) {
      e.preventDefault();
      openTileContextMenu(e);
      return;
    }
    setContextMenu(null);
    dragStateRef.current = {
      active: true,
      moved: false,
      startX: e.clientX,
      startY: e.clientY,
      originCx: camera.cx,
      originCy: camera.cy,
    };
    setIsDragging(true);
  };

  const handleMouseMove = (e: React.MouseEvent<HTMLCanvasElement>) => {
    const rect = e.currentTarget.getBoundingClientRect();
    const sx = e.clientX - rect.left;
    const sy = e.clientY - rect.top;
    setHoverWorld(screenToWorld(sx, sy, camera));

    if (!dragStateRef.current.active) return;
    const dx = e.clientX - dragStateRef.current.startX;
    const dy = e.clientY - dragStateRef.current.startY;
    if (Math.abs(dx) > 3 || Math.abs(dy) > 3) {
      dragStateRef.current.moved = true;
      setLockSelected(false);
    }
    setCamera((prev) => ({
      ...prev,
      cx: dragStateRef.current.originCx - dx / prev.scale,
      cy: dragStateRef.current.originCy - dy / prev.scale,
    }));
  };

  const handleMouseUp = (e: React.MouseEvent<HTMLCanvasElement>) => {
    const wasClick = dragStateRef.current.active && !dragStateRef.current.moved;
    dragStateRef.current.active = false;
    setIsDragging(false);

    if (wasClick) {
      const rect = e.currentTarget.getBoundingClientRect();
      const sx = e.clientX - rect.left;
      const sy = e.clientY - rect.top;
      let hit: AgentSummary | null = null;
      let bestDist = 18;
      for (const agent of agents) {
        const pt = worldToScreen(agent.position.x, agent.position.y, camera);
        const dist = Math.hypot(pt.x - sx, pt.y - sy);
        if (dist < bestDist) {
          bestDist = dist;
          hit = agent;
        }
      }
      onSelectAgent(hit ? hit.id : null);
    }
  };

  const scrubberMarkers = useMemo(
    () =>
      replayIndex?.markers && replayIndex.markers.length > 0
        ? replayIndex.markers
        : markers,
    [markers, replayIndex?.markers],
  );
  const visibleMarkers = useMemo(
    () => downsampleMarkers(scrubberMarkers, 200),
    [scrubberMarkers],
  );
  const firstSeq = replayIndex?.first_seq ?? (scrubberMarkers[0]?.seq ?? 1);
  const lastSeq =
    replayIndex?.last_seq ??
    (scrubberMarkers[scrubberMarkers.length - 1]?.seq ?? Math.max(1, replayTotalEvents));
  const seqSpan = Math.max(1, lastSeq - firstSeq);

  return (
    <section className="map-panel" aria-label="2D Factory World Map">
      <div className="map-viewport" ref={viewportRef}>
        <canvas
          ref={canvasRef}
          className={`map-canvas${isDragging ? " is-dragging" : ""}`}
          onMouseDown={handleMouseDown}
          onMouseMove={handleMouseMove}
          onMouseUp={handleMouseUp}
          onContextMenu={(e) => {
            e.preventDefault();
            openTileContextMenu(e);
          }}
          onMouseLeave={() => {
            dragStateRef.current.active = false;
            setIsDragging(false);
            setHoverWorld(null);
          }}
        />

        {contextMenu && (
          <div
            className="map-context-menu"
            role="menu"
            aria-label="Tile actions"
            style={{ left: `${contextMenu.screenX}px`, top: `${contextMenu.screenY}px` }}
          >
            <div className="map-context-head mono">
              Tile ({contextMenu.worldX.toFixed(1)}, {contextMenu.worldY.toFixed(1)})
            </div>
            <button
              type="button"
              role="menuitem"
              disabled={!liveMutationsAllowed || !selectedAgentId || !onMoveAgentTo}
              title={
                mode === "replay"
                  ? "Disabled in Replay mode (read-only)"
                  : !selectedAgentId
                    ? "Select an agent first"
                    : `Move ${selectedAgentId} here`
              }
              onClick={() => {
                if (selectedAgentId && onMoveAgentTo) {
                  triggerPing(contextMenu.worldX, contextMenu.worldY);
                  void onMoveAgentTo(selectedAgentId, contextMenu.worldX, contextMenu.worldY);
                }
                setContextMenu(null);
              }}
            >
              Move {selectedAgentId || "selected bot"} here
            </button>
            <button
              type="button"
              role="menuitem"
              disabled={!liveMutationsAllowed || !selectedAgentId || !onSendDirective}
              title={
                mode === "replay"
                  ? "Disabled in Replay mode (read-only)"
                  : !selectedAgentId
                    ? "Select an agent first"
                    : `Send directive at (${contextMenu.worldX}, ${contextMenu.worldY})`
              }
              onClick={() => {
                if (selectedAgentId && onSendDirective) {
                  triggerPing(contextMenu.worldX, contextMenu.worldY);
                  void onSendDirective(
                    selectedAgentId,
                    `Operate at (${contextMenu.worldX.toFixed(1)}, ${contextMenu.worldY.toFixed(1)})`,
                    false,
                  );
                }
                setContextMenu(null);
              }}
            >
              Send directive at ({contextMenu.worldX.toFixed(0)}, {contextMenu.worldY.toFixed(0)})
            </button>
            <button
              type="button"
              role="menuitem"
              disabled={!liveMutationsAllowed || !selectedAgentId || !onReserveZone}
              title={
                mode === "replay"
                  ? "Disabled in Replay mode (read-only)"
                  : !selectedAgentId
                    ? "Select an agent first"
                    : "Reserve a 16x16 work zone centered here"
              }
              onClick={() => {
                if (selectedAgentId && onReserveZone) {
                  triggerPing(contextMenu.worldX, contextMenu.worldY);
                  void onReserveZone(selectedAgentId, "Console Zone", {
                    left_top: { x: contextMenu.worldX - 8, y: contextMenu.worldY - 8 },
                    right_bottom: { x: contextMenu.worldX + 8, y: contextMenu.worldY + 8 },
                  });
                }
                setContextMenu(null);
              }}
            >
              Reserve 16×16 zone here
            </button>
            <button
              type="button"
              role="menuitem"
              onClick={() => {
                const coordsText = `${contextMenu.worldX.toFixed(1)}, ${contextMenu.worldY.toFixed(1)}`;
                if (navigator.clipboard?.writeText) {
                  void navigator.clipboard.writeText(coordsText);
                }
                triggerPing(contextMenu.worldX, contextMenu.worldY);
                setContextMenu(null);
              }}
            >
              Copy coords
            </button>
          </div>
        )}

        <div className="map-overlay-toolbar">
          <div className="map-toolbar-cluster">
            <button type="button" onClick={fitAll} title="Fit all agents and landmarks (hotkey: f)">
              Fit All
            </button>
            <button
              type="button"
              className={lockSelected ? "btn-active" : ""}
              aria-pressed={lockSelected}
              disabled={!selectedAgentId}
              onClick={() => setLockSelected((v) => !v)}
              title="Keep camera locked to the selected agent"
            >
              Lock Selected
            </button>
            <button
              type="button"
              className={showDelegationLines ? "btn-active" : ""}
              aria-pressed={showDelegationLines}
              onClick={() => setShowDelegationLines((v) => !v)}
              title="Show dashed parent-to-subagent delegation lines"
            >
              Delegation Lines
            </button>
            <button
              type="button"
              className={showZones ? "btn-active" : ""}
              aria-pressed={showZones}
              onClick={() => setShowZones((v) => !v)}
              title="Show active multi-agent zone reservation rectangles"
            >
              Zones ({reservations.filter((r) => r.area !== null).length})
            </button>
          </div>

          <div className="map-toolbar-cluster mono">
            <span className="map-coords">
              {hoverWorld
                ? `X ${hoverWorld.x.toFixed(1)}, Y ${hoverWorld.y.toFixed(1)}`
                : `Agents: ${agents.length} | Landmarks: ${landmarks.length}`}
            </span>
          </div>
        </div>

        {agents.length === 0 && (
          <div className="map-empty-chip" role="status">
            Waiting for agents (spawn via CLI, SDK, or MCP)
          </div>
        )}
      </div>

      {mode === "replay" && (
        <div className="replay-scrubber" role="region" aria-label="Replay timeline controls">
          {replayLoading && (
            <div className="replay-progress-line" aria-label="Loading replay chunks">
              <div className="replay-progress-bar" />
            </div>
          )}

          {replayError && (
            <div style={{ color: "var(--status-error)", fontSize: "12px" }}>{replayError}</div>
          )}

          <div className="scrubber-controls-row">
            <div className="control-group">
              <button
                type="button"
                className="btn-info"
                disabled={replayTotalEvents <= 1}
                onClick={onTogglePlay}
                title="Play or pause replay (hotkey: Space)"
              >
                {replayPlaying ? "Pause" : "Play"}
              </button>
              <button
                type="button"
                disabled={replayCursorIndex <= 0}
                onClick={onPrevEvent}
                title="Previous discrete event (hotkey: ArrowLeft)"
              >
                Prev Event
              </button>
              <button
                type="button"
                disabled={replayCursorIndex >= replayTotalEvents - 1}
                onClick={onNextEvent}
                title="Next discrete event (hotkey: ArrowRight)"
              >
                Next Event
              </button>

              <div className="window-pills" role="group" aria-label="Replay playback speed">
                {SPEEDS.map((spd) => (
                  <button
                    key={spd}
                    type="button"
                    className={replaySpeed === spd ? "is-active" : ""}
                    onClick={() => onChangeSpeed(spd)}
                  >
                    {spd}x
                  </button>
                ))}
              </div>

              <div className="window-pills" role="group" aria-label="Replay quick phase jumps">
                <button
                  type="button"
                  disabled={replayTotalEvents === 0}
                  onClick={() => onSeekIndex(0)}
                  title="Jump to start of run"
                >
                  Start
                </button>
                {scrubberMarkers.find((m) => m.kind === "dag_update") && (
                  <button
                    type="button"
                    onClick={() => {
                      const m = scrubberMarkers.find((mk) => mk.kind === "dag_update");
                      if (m) onSeekSeq(m.seq);
                    }}
                    title="Jump to first DAG update"
                  >
                    First DAG
                  </button>
                )}
                {scrubberMarkers.find((m) => m.kind === "error" || m.kind === "alert") && (
                  <button
                    type="button"
                    onClick={() => {
                      const m = scrubberMarkers.find(
                        (mk) => mk.kind === "error" || mk.kind === "alert",
                      );
                      if (m) onSeekSeq(m.seq);
                    }}
                    title="Jump to first error or alert"
                  >
                    First Alert
                  </button>
                )}
                <button
                  type="button"
                  disabled={replayTotalEvents === 0}
                  onClick={() => onSeekIndex(Math.max(0, replayTotalEvents - 1))}
                  title="Jump to end of run"
                >
                  End
                </button>
              </div>
            </div>

            <div className="control-group mono" style={{ fontSize: "11px" }}>
              <span className="replay-readonly-tag">REPLAY READ-ONLY</span>
              <label>
                Stride{" "}
                <select
                  className="run-picker mono"
                  style={{ maxWidth: "64px", padding: "2px 4px" }}
                  aria-label="Telemetry downsample stride"
                  value={replayStride}
                  onChange={(e) => onChangeStride(Number(e.target.value))}
                >
                  {STRIDES.map((s) => (
                    <option key={s} value={s}>
                      {s}x
                    </option>
                  ))}
                </select>
              </label>
              <span>
                Seq {currentSeq ?? 0} / Tick {currentTick.toLocaleString()} (
                {Math.max(0, replayCursorIndex + 1)}/{replayTotalEvents})
              </span>
            </div>
          </div>

          <div className="scrubber-track-wrap">
            <input
              type="range"
              className="scrubber-range"
              aria-label="Replay timeline scrubber"
              min={0}
              max={Math.max(0, replayTotalEvents - 1)}
              value={Math.max(0, replayCursorIndex)}
              disabled={replayTotalEvents === 0}
              onChange={(e) => onSeekIndex(Number(e.target.value))}
            />
            <div className="scrubber-markers" aria-label="Discrete event markers">
              {visibleMarkers.map((marker) => {
                const pct = Math.max(
                  0,
                  Math.min(100, ((marker.seq - firstSeq) / seqSpan) * 100),
                );
                return (
                  <button
                    key={marker.seq}
                    type="button"
                    className={`scrubber-marker-tick ${markerKindClass(marker.kind)}`}
                    style={{ left: `${pct}%` }}
                    title={`#${marker.seq} [${marker.kind}] ${marker.agent_id ? `${marker.agent_id}: ` : ""}${marker.summary}`}
                    aria-label={`Jump to event ${marker.seq}: ${marker.kind}`}
                    onClick={() => onSeekSeq(marker.seq)}
                  />
                );
              })}
            </div>
          </div>
        </div>
      )}
    </section>
  );
}
