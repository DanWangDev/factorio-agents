import { useEffect, useState } from "react";
import type {
  DagSnapshot,
  DashboardMode,
  DrillKind,
  LlmSummary,
  MacroStatus,
  ResetAndRunMacroRequest,
  RunMetadataRecord,
  RunMetadataRequest,
  SwarmControlState,
  SwarmControlUpdatePayload,
  SwarmLaunchRequest,
  SwarmMode,
  SwarmPreset,
  SwarmRunnerStatus,
  WorldResetRequest,
} from "../types/events";

export const PRESET_GOALS: readonly { preset: SwarmPreset; label: string; goal: string }[] = [
  {
    preset: "green_science",
    label: "Green Science",
    goal: "Build planned base, 1.8 MW steam power, 4 Labs, 6+ Assemblers, Red & Green Science",
  },
  {
    preset: "steam_power",
    label: "Steam Power",
    goal: "Bootstrap iron/copper smelting, shared depot, and connected steam power",
  },
  {
    preset: "smelting",
    label: "Iron + Copper Smelting",
    goal: "Smelt 10 iron-plate and 10 copper-plate concurrently",
  },
  {
    preset: "red_science",
    label: "Red Science",
    goal: "Build steam power, lab, and produce 10 automation-science-pack",
  },
  {
    preset: "automation",
    label: "Research Automation",
    goal: "Reach Automation technology from fresh spawn via multi-agent swarm",
  },
];

export interface EffectiveModeDisplay {
  label: string;
  badgeClass: string;
}

function parseNonNegative(raw: string, fallback: number): number {
  const trimmed = raw.trim();
  if (!trimmed) return fallback;
  const n = Number(trimmed);
  return Number.isFinite(n) ? Math.max(0, n) : fallback;
}

function parsePositiveInt(raw: string, fallback: number): number {
  const trimmed = raw.trim();
  if (!trimmed) return fallback;
  const n = Number(trimmed);
  return Number.isFinite(n) ? Math.max(1, Math.round(n)) : fallback;
}

export function deriveEffectiveModeDisplay(
  swarmControl: SwarmControlState | null,
  llmSummary: LlmSummary | null,
  fallbackMode?: string | null,
): EffectiveModeDisplay {
  if (swarmControl?.llm_frozen) {
    return { label: "FROZEN", badgeClass: "llm-status-badge is-frozen" };
  }
  const normalizedFallback = fallbackMode?.trim().toLowerCase() || null;
  const inferredFromLlm =
    !swarmControl &&
    (!normalizedFallback || normalizedFallback === "auto") &&
    llmSummary &&
    llmSummary.total_calls > 0
      ? "gemini"
      : null;
  const requested =
    swarmControl?.policy_mode ??
    swarmControl?.mode ??
    (normalizedFallback && normalizedFallback !== "auto" ? normalizedFallback : null) ??
    inferredFromLlm ??
    "heuristic";
  const effective = swarmControl?.effective_policy_mode ?? requested;
  if (
    (requested === "gemini" && effective === "heuristic") ||
    (requested === "gemini" &&
      llmSummary &&
      llmSummary.error_calls > 0 &&
      llmSummary.error_calls >= llmSummary.total_calls)
  ) {
    return { label: "LLM ERR → Heuristic", badgeClass: "llm-status-badge is-frozen" };
  }
  if (effective === "gemini") {
    return { label: "Gemini", badgeClass: "llm-status-badge is-gemini" };
  }
  return { label: "Heuristic", badgeClass: "llm-status-badge is-heuristic" };
}

const MACRO_STEP_LABELS: Record<string, string> = {
  stop_swarm: "1. Stop Swarm",
  world_reset: "2. Reset Factorio World",
  broker_reset: "3. Reset Broker & Run Log",
  apply_goal_and_control: "4. Apply Goal & Control Plane",
  launch_swarm: "5. Launch Swarm",
};

interface MissionControlModalProps {
  open: boolean;
  onClose: () => void;
  mode: DashboardMode;
  liveMutationsAllowed: boolean;
  activeRunId: string;
  activeMapSeed: number | null;
  swarmControl: SwarmControlState | null;
  swarmRunner: SwarmRunnerStatus | null;
  activeMacro: MacroStatus | null;
  llmSummary: LlmSummary | null;
  runMetadata: RunMetadataRecord | null;
  dagSnapshot?: DagSnapshot | null;
  activeGoalText: string;
  preFreezePolicyMode: "gemini" | "heuristic";
  onUpdateGoal: (
    goal: string,
    preset?: string,
    strategy?: "append" | "replan_tail",
  ) => Promise<boolean>;
  onUpdateSwarmControl: (patch: SwarmControlUpdatePayload) => Promise<boolean>;
  onToggleFreezeLlm: () => Promise<boolean>;
  onForceReplan: (note?: string) => Promise<boolean>;
  onSaveCheckpoint: (name: string) => Promise<boolean>;
  onTriggerDrill: (kind: DrillKind) => Promise<boolean>;
  onResetWorld: (req: WorldResetRequest) => Promise<boolean>;
  onLaunchSwarm: (req: SwarmLaunchRequest) => Promise<boolean>;
  onStopSwarm: () => Promise<boolean>;
  onStartResetAndRunMacro: (req: ResetAndRunMacroRequest) => Promise<boolean>;
  onUpdateRunMetadata: (runId: string, req: RunMetadataRequest) => Promise<boolean>;
}

export function MissionControlModal({
  open,
  onClose,
  mode,
  liveMutationsAllowed,
  activeRunId,
  activeMapSeed,
  swarmControl,
  swarmRunner,
  activeMacro,
  llmSummary,
  runMetadata,
  dagSnapshot = null,
  activeGoalText,
  preFreezePolicyMode,
  onUpdateGoal,
  onUpdateSwarmControl,
  onToggleFreezeLlm,
  onForceReplan,
  onSaveCheckpoint,
  onTriggerDrill,
  onResetWorld,
  onLaunchSwarm,
  onStopSwarm,
  onStartResetAndRunMacro,
  onUpdateRunMetadata,
}: MissionControlModalProps) {
  const serverGoal = swarmControl?.goal || activeGoalText || "";
  const [goalDraft, setGoalDraft] = useState(serverGoal);
  const [goalDirty, setGoalDirty] = useState(false);

  const serverPreset =
    PRESET_GOALS.find((p) => p.preset === (swarmControl?.preset || dagSnapshot?.preset))?.preset ??
    null;
  const [preset, setPreset] = useState<SwarmPreset>(
    (serverPreset ?? "green_science") as SwarmPreset,
  );
  const [presetDirty, setPresetDirty] = useState(false);
  const [swarmMode, setSwarmMode] = useState<SwarmMode>("auto");
  const [strategy, setStrategy] = useState<"replan_tail" | "append">("replan_tail");
  const [seedInput, setSeedInput] = useState("");
  const [durationS, setDurationS] = useState("180");
  const [budgetCapUsd, setBudgetCapUsd] = useState(
    String(swarmControl?.budget_cap_usd ?? 5.0),
  );
  const [budgetCapDirty, setBudgetCapDirty] = useState(false);
  const [maxRpm, setMaxRpm] = useState(String(swarmControl?.max_rpm ?? 30));
  const [maxRpmDirty, setMaxRpmDirty] = useState(false);
  const [injectFault, setInjectFault] = useState(false);
  const [autoExpandPhases, setAutoExpandPhases] = useState(
    swarmControl?.auto_expand_phases ?? true,
  );
  const [autoExpandDirty, setAutoExpandDirty] = useState(false);
  const [checkpointDraft, setCheckpointDraft] = useState("ops-checkpoint");
  const [notesDraft, setNotesDraft] = useState(runMetadata?.notes ?? "");
  const [notesDirty, setNotesDirty] = useState(false);

  // 2-click confirmations for destructive / disruptive actions
  const [confirmAction, setConfirmAction] = useState<string | null>(null);
  const [busy, setBusy] = useState(false);

  // Dirty-draft guards: sync from server control-plane when user hasn't edited locally
  useEffect(() => {
    if (!goalDirty) {
      setGoalDraft(serverGoal);
    }
  }, [goalDirty, serverGoal]);

  useEffect(() => {
    if (!presetDirty && serverPreset) {
      setPreset(serverPreset);
    }
  }, [presetDirty, serverPreset]);

  useEffect(() => {
    if (!budgetCapDirty && swarmControl?.budget_cap_usd !== undefined) {
      setBudgetCapUsd(String(swarmControl.budget_cap_usd));
    }
  }, [budgetCapDirty, swarmControl?.budget_cap_usd]);

  useEffect(() => {
    if (!maxRpmDirty && swarmControl?.max_rpm !== undefined) {
      setMaxRpm(String(swarmControl.max_rpm));
    }
  }, [maxRpmDirty, swarmControl?.max_rpm]);

  useEffect(() => {
    if (!autoExpandDirty && swarmControl?.auto_expand_phases !== undefined) {
      setAutoExpandPhases(swarmControl.auto_expand_phases);
    }
  }, [autoExpandDirty, swarmControl?.auto_expand_phases]);

  useEffect(() => {
    if (!notesDirty) {
      setNotesDraft(runMetadata?.notes ?? "");
    }
  }, [notesDirty, runMetadata?.notes]);

  useEffect(() => {
    if (!confirmAction) return;
    const t = window.setTimeout(() => setConfirmAction(null), 5000);
    return () => window.clearTimeout(t);
  }, [confirmAction]);

  if (!open) return null;

  const isReplay = mode === "replay";
  const canCommand = !isReplay && liveMutationsAllowed && !busy;
  const disabledTip = isReplay
    ? "Disabled in Replay mode (read-only)"
    : !liveMutationsAllowed
      ? "Disabled while Factorio or bridge is offline"
      : undefined;

  const llmFrozen = Boolean(swarmControl?.llm_frozen);
  const policyMode = swarmControl?.policy_mode ?? "heuristic";
  const effectiveMode = deriveEffectiveModeDisplay(
    swarmControl,
    llmSummary,
    dagSnapshot?.mode || runMetadata?.mode || null,
  );
  const runnerState =
    swarmRunner?.state ?? swarmControl?.runner_state ?? dagSnapshot?.runner_state ?? "idle";
  const runnerRunning = runnerState === "running" || runnerState === "starting";

  const parsedSeed = (): number | null => {
    const trimmed = seedInput.trim();
    if (!trimmed) return null;
    const n = Number(trimmed);
    return Number.isInteger(n) && n >= 0 && n <= 4_294_967_295 ? n : null;
  };

  const runBusy = async (fn: () => Promise<boolean>) => {
    setBusy(true);
    try {
      await fn();
    } finally {
      setBusy(false);
    }
  };

  const runTwoClick = (key: string, fn: () => Promise<boolean>) => {
    if (confirmAction !== key) {
      setConfirmAction(key);
      return;
    }
    setConfirmAction(null);
    void runBusy(fn);
  };

  const buildLaunchPayload = (): SwarmLaunchRequest => ({
    mode: swarmMode,
    preset,
    goal: goalDraft.trim() || undefined,
    duration_s: parseNonNegative(durationS, 180),
    inject_fault: injectFault,
    budget_cap_usd: parseNonNegative(budgetCapUsd, 5.0),
    max_rpm: parsePositiveInt(maxRpm, 30),
  });

  const buildMacroPayload = (): ResetAndRunMacroRequest => ({
    seed: parsedSeed(),
    mode: swarmMode,
    preset,
    goal: goalDraft.trim() || undefined,
    duration_s: parseNonNegative(durationS, 180),
    inject_fault: injectFault,
    budget_cap_usd: parseNonNegative(budgetCapUsd, 5.0),
    max_rpm: parsePositiveInt(maxRpm, 30),
    auto_expand_phases: autoExpandPhases,
  });

  return (
    <div
      className="modal-backdrop"
      role="dialog"
      aria-modal="true"
      aria-label="Mission Control"
      onClick={onClose}
    >
      <div className="mission-modal" onClick={(e) => e.stopPropagation()}>
        <div className="mission-popover-head">
          <div className="control-group" style={{ gap: "8px" }}>
            <strong>Mission Control</strong>
            <span className={effectiveMode.badgeClass}>{effectiveMode.label}</span>
            <span className="badge mono">RUNNER: {runnerState.toUpperCase()}</span>
            {activeMapSeed !== null && (
              <span className="badge mono">SEED {activeMapSeed}</span>
            )}
          </div>
          <button
            type="button"
            className="chevron-btn"
            onClick={onClose}
            aria-label="Close Mission Control"
          >
            ✕
          </button>
        </div>

        {isReplay && (
          <div className="mission-readonly-note" role="status">
            Read-only Replay mode — all world reset, swarm launch, macro, goal, and drill controls
            are locked.
          </div>
        )}

        <div className="mission-modal-scroll">
          {/* 1. 1-Click 5-Step Macro + Live Stepper */}
          <section className="mission-card mission-card-highlight">
            <div className="mission-card-head">
              <div>
                <strong>1-Click Mission Macro</strong>
                <div className="panel-subtitle">
                  Stop Swarm → Reset World → Reset Broker → Apply Goal &amp; Policy → Launch Swarm
                </div>
              </div>
              <button
                type="button"
                className="btn-accent"
                disabled={!canCommand || activeMacro?.status === "running"}
                title={disabledTip || "Run full 5-step Reset World + Set Goal + Start Swarm macro"}
                onClick={() =>
                  void runBusy(() => onStartResetAndRunMacro(buildMacroPayload()))
                }
              >
                {activeMacro?.status === "running"
                  ? "Macro Running..."
                  : "Reset World + Set Goal + Start Swarm"}
              </button>
            </div>

            {activeMacro && (
              <div className="macro-stepper" aria-label="5-Step Macro Progress">
                <div className="macro-stepper-head mono">
                  <span>
                    Macro {activeMacro.macro_id} ·{" "}
                    <strong className={`macro-status-${activeMacro.status}`}>
                      {activeMacro.status.toUpperCase()}
                    </strong>
                  </span>
                  {activeMacro.error && (
                    <span style={{ color: "var(--status-error)" }}>
                      {activeMacro.error.message}
                    </span>
                  )}
                </div>
                <ol className="macro-steps-list mono">
                  {activeMacro.steps.map((step) => (
                    <li key={step.step} className={`macro-step is-${step.status}`}>
                      <span className="macro-step-dot" aria-hidden="true" />
                      <span className="macro-step-name">
                        {MACRO_STEP_LABELS[step.step] ?? step.step}
                      </span>
                      <span className="macro-step-state">{step.status.toUpperCase()}</span>
                      {(step.detail || step.error) && (
                        <span className="macro-step-detail">{step.error || step.detail}</span>
                      )}
                    </li>
                  ))}
                </ol>
              </div>
            )}
          </section>

          {/* 2. Active Goal & Preset */}
          <section className="mission-card">
            <label className="meta-cell-label" htmlFor="mc-goal-input">
              Active Goal (v{swarmControl?.goal_version ?? 1})
            </label>
            <div className="mission-inline-row">
              <input
                id="mc-goal-input"
                type="text"
                className="filter-input"
                style={{ flex: 1, width: "auto" }}
                placeholder="Describe target factory milestone..."
                value={goalDraft}
                disabled={!canCommand}
                onChange={(e) => {
                  setGoalDraft(e.target.value);
                  setGoalDirty(true);
                }}
              />
              <select
                className="logs-select mono"
                aria-label="Goal update strategy"
                value={strategy}
                disabled={!canCommand}
                onChange={(e) => setStrategy(e.target.value as "replan_tail" | "append")}
              >
                <option value="replan_tail">replan_tail</option>
                <option value="append">append</option>
              </select>
              <button
                type="button"
                className="btn-accent"
                disabled={!canCommand || goalDraft.trim().length === 0}
                title={disabledTip || "Apply live goal update"}
                onClick={() => {
                  void runBusy(async () => {
                    const ok = await onUpdateGoal(goalDraft.trim(), preset, strategy);
                    if (ok) {
                      setGoalDirty(false);
                      setPresetDirty(false);
                    }
                    return ok;
                  });
                }}
              >
                Apply Goal
              </button>
            </div>

            <div className="mission-chips-row">
              {PRESET_GOALS.map((item) => (
                <button
                  key={item.preset}
                  type="button"
                  className={`preset-chip${preset === item.preset ? " is-active" : ""}`}
                  disabled={!canCommand}
                  title={disabledTip || item.goal}
                  onClick={() => {
                    setPreset(item.preset);
                    setPresetDirty(true);
                    setGoalDraft(item.goal);
                    setGoalDirty(true);
                  }}
                >
                  {item.label}
                </button>
              ))}
            </div>
          </section>

          {/* 3. Swarm CLI Parameters & Runner Control */}
          <section className="mission-card">
            <div className="meta-cell-label">Swarm CLI Parameters &amp; Runner</div>
            <div className="mission-params-grid mono">
              <label className="mc-field">
                <span>Preset</span>
                <select
                  className="logs-select"
                  aria-label="Swarm preset"
                  value={preset}
                  disabled={!canCommand}
                  onChange={(e) => {
                    const nextPreset = e.target.value as SwarmPreset;
                    setPreset(nextPreset);
                    setPresetDirty(true);
                    const found = PRESET_GOALS.find((p) => p.preset === nextPreset);
                    if (found && !goalDirty) {
                      setGoalDraft(found.goal);
                    }
                  }}
                >
                  {PRESET_GOALS.map((p) => (
                    <option key={p.preset} value={p.preset}>
                      {p.preset}
                    </option>
                  ))}
                </select>
              </label>

              <label className="mc-field">
                <span>Mode</span>
                <select
                  className="logs-select"
                  aria-label="Swarm mode"
                  value={swarmMode}
                  disabled={!canCommand}
                  onChange={(e) => setSwarmMode(e.target.value as SwarmMode)}
                >
                  <option value="auto">auto</option>
                  <option value="gemini">gemini</option>
                  <option value="heuristic">heuristic</option>
                </select>
              </label>

              <label className="mc-field">
                <span>Map Seed</span>
                <input
                  type="text"
                  className="filter-input"
                  aria-label="Map seed"
                  placeholder="random"
                  value={seedInput}
                  disabled={!canCommand}
                  onChange={(e) => setSeedInput(e.target.value)}
                />
              </label>

              <label className="mc-field">
                <span>Duration (s)</span>
                <input
                  type="number"
                  className="filter-input"
                  aria-label="Swarm duration seconds"
                  min={0}
                  max={86400}
                  value={durationS}
                  disabled={!canCommand}
                  onChange={(e) => setDurationS(e.target.value)}
                />
              </label>

              <label className="mc-field">
                <span>Budget Cap ($)</span>
                <input
                  type="number"
                  step="0.5"
                  className="filter-input"
                  aria-label="LLM budget cap USD"
                  min={0}
                  value={budgetCapUsd}
                  disabled={!canCommand}
                  onChange={(e) => {
                    setBudgetCapUsd(e.target.value);
                    setBudgetCapDirty(true);
                  }}
                />
              </label>

              <label className="mc-field">
                <span>Max RPM</span>
                <input
                  type="number"
                  className="filter-input"
                  aria-label="Max LLM requests per minute"
                  min={1}
                  max={1000}
                  value={maxRpm}
                  disabled={!canCommand}
                  onChange={(e) => {
                    setMaxRpm(e.target.value);
                    setMaxRpmDirty(true);
                  }}
                />
              </label>
            </div>

            <div className="mission-inline-row" style={{ justifyContent: "space-between" }}>
              <div className="control-group" style={{ gap: "12px" }}>
                <label className="comms-pause-check mono">
                  <input
                    type="checkbox"
                    checked={injectFault}
                    disabled={!canCommand}
                    onChange={(e) => setInjectFault(e.target.checked)}
                  />
                  inject_fault
                </label>
                <label className="comms-pause-check mono">
                  <input
                    type="checkbox"
                    checked={autoExpandPhases}
                    disabled={!canCommand}
                    onChange={(e) => {
                      setAutoExpandPhases(e.target.checked);
                      setAutoExpandDirty(true);
                    }}
                  />
                  auto_expand_phases
                </label>
              </div>

              <div className="control-group" style={{ gap: "6px" }}>
                <button
                  type="button"
                  disabled={!canCommand}
                  onClick={() =>
                    void runBusy(async () => {
                      const ok = await onUpdateSwarmControl({
                        budget_cap_usd: parseNonNegative(budgetCapUsd, 5.0),
                        max_rpm: parsePositiveInt(maxRpm, 30),
                        auto_expand_phases: autoExpandPhases,
                        preset,
                      });
                      if (ok) {
                        setBudgetCapDirty(false);
                        setMaxRpmDirty(false);
                        setAutoExpandDirty(false);
                        setPresetDirty(false);
                      }
                      return ok;
                    })
                  }
                >
                  Save Limits
                </button>
                <button
                  type="button"
                  className="btn-accent"
                  disabled={!canCommand || runnerRunning}
                  title={disabledTip || "Launch swarm subprocess via POST /api/swarm/launch"}
                  onClick={() => void runBusy(() => onLaunchSwarm(buildLaunchPayload()))}
                >
                  Launch Swarm
                </button>
                <button
                  type="button"
                  className="btn-danger"
                  disabled={!canCommand || !runnerRunning}
                  title={disabledTip || "Stop managed swarm subprocess via POST /api/swarm/stop"}
                  onClick={() => void runBusy(() => onStopSwarm())}
                >
                  Stop Swarm
                </button>
              </div>
            </div>
          </section>

          {/* 4. Policy Circuit Breaker, World Reset & Sandboxed Drills (2-click confirm) */}
          <section className="mission-card">
            <div className="meta-cell-label">
              Policy Mode, World Reset &amp; Drills (2-Click Confirmed)
            </div>
            <div className="mission-inline-row">
              <div className="window-pills" role="group" aria-label="Live policy mode">
                <button
                  type="button"
                  className={policyMode === "gemini" && !llmFrozen ? "is-active" : ""}
                  disabled={!canCommand}
                  onClick={() =>
                    void runBusy(() =>
                      onUpdateSwarmControl({ policy_mode: "gemini", llm_frozen: false }),
                    )
                  }
                >
                  Gemini
                </button>
                <button
                  type="button"
                  className={policyMode === "heuristic" && !llmFrozen ? "is-active" : ""}
                  disabled={!canCommand}
                  onClick={() =>
                    void runBusy(() =>
                      onUpdateSwarmControl({ policy_mode: "heuristic", llm_frozen: false }),
                    )
                  }
                >
                  Heuristic
                </button>
              </div>

              <button
                type="button"
                className={llmFrozen ? "btn-accent" : "btn-danger"}
                disabled={!canCommand}
                title={
                  disabledTip ||
                  (llmFrozen
                    ? `Unfreeze LLM and restore ${preFreezePolicyMode} mode`
                    : "Freeze LLM calls (2-click confirm)")
                }
                onClick={() => {
                  if (llmFrozen) {
                    void runBusy(() => onToggleFreezeLlm());
                  } else {
                    runTwoClick("freeze_llm", () => onToggleFreezeLlm());
                  }
                }}
              >
                {llmFrozen
                  ? `Unfreeze LLM (→ ${preFreezePolicyMode})`
                  : confirmAction === "freeze_llm"
                    ? "Confirm Freeze LLM?"
                    : "Freeze LLM"}
              </button>

              <button
                type="button"
                className="btn-danger"
                disabled={!canCommand}
                title={disabledTip || "Reset Factorio world save (2-click confirm)"}
                onClick={() =>
                  runTwoClick("reset_world", () =>
                    onResetWorld({ seed: parsedSeed(), stop_swarm: true }),
                  )
                }
              >
                {confirmAction === "reset_world" ? "Confirm Reset World?" : "Reset World"}
              </button>

              <button
                type="button"
                className="btn-info"
                disabled={!canCommand}
                onClick={() => void runBusy(() => onForceReplan())}
              >
                Force Replan
              </button>
            </div>

            <div className="mission-inline-row" style={{ marginTop: "4px" }}>
              <input
                type="text"
                className="filter-input mono"
                style={{ width: "160px" }}
                aria-label="Checkpoint name"
                value={checkpointDraft}
                disabled={!canCommand}
                onChange={(e) => setCheckpointDraft(e.target.value)}
              />
              <button
                type="button"
                disabled={
                  !canCommand || !/^[A-Za-z0-9_-]{1,48}$/.test(checkpointDraft.trim())
                }
                onClick={() => void runBusy(() => onSaveCheckpoint(checkpointDraft.trim()))}
              >
                Save Checkpoint
              </button>

              {(
                [
                  ["power_outage", "Power Outage"],
                  ["furnace_loss", "Furnace Loss"],
                  ["defense_drill", "Biter Defense Drill"],
                ] as const
              ).map(([drillKind, label]) => (
                <button
                  key={drillKind}
                  type="button"
                  className="btn-danger"
                  disabled={!canCommand}
                  onClick={() =>
                    runTwoClick(`drill_${drillKind}`, () => onTriggerDrill(drillKind))
                  }
                >
                  {confirmAction === `drill_${drillKind}` ? `Confirm ${label}?` : label}
                </button>
              ))}
            </div>
          </section>

          {/* 5. Run Metadata Notes */}
          {activeRunId && (
            <section className="mission-card">
              <label className="meta-cell-label" htmlFor="mc-run-notes">
                Run Metadata Notes ({activeRunId})
              </label>
              <div className="mission-inline-row">
                <input
                  id="mc-run-notes"
                  type="text"
                  className="filter-input"
                  style={{ flex: 1, width: "auto" }}
                  placeholder="Annotate this run..."
                  value={notesDraft}
                  disabled={!canCommand}
                  onChange={(e) => {
                    setNotesDraft(e.target.value);
                    setNotesDirty(true);
                  }}
                />
                <button
                  type="button"
                  disabled={!canCommand}
                  onClick={() => {
                    void runBusy(async () => {
                      const ok = await onUpdateRunMetadata(activeRunId, {
                        notes: notesDraft,
                        goal: goalDraft.trim() || undefined,
                        mode: swarmMode,
                      });
                      if (ok) {
                        setNotesDirty(false);
                      }
                      return ok;
                    });
                  }}
                >
                  Save Notes
                </button>
              </div>
            </section>
          )}
        </div>
      </div>
    </div>
  );
}
