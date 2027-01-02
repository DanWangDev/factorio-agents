// @vitest-environment jsdom
import "@testing-library/jest-dom/vitest";
import { cleanup, fireEvent, render, screen, waitFor } from "@testing-library/react";
import { afterEach, describe, expect, it, vi } from "vitest";
import {
  MissionControlModal,
  deriveEffectiveModeDisplay,
} from "../src/components/MissionControlModal";
import {
  ReplayReadOnlyError,
  launchSwarm,
  resetBot,
  resetFactorioWorld,
  retryDagNode,
  startResetAndRunMacro,
  stopSwarm,
  upsertRunMetadata,
} from "../src/lib/api";
import type { MacroStatus, SwarmControlState } from "../src/types/events";

afterEach(() => {
  cleanup();
});

function baseControl(overrides: Partial<SwarmControlState> = {}): SwarmControlState {
  return {
    goal: "Build Green Science",
    goal_version: 2,
    preset: "green_science",
    policy_mode: "gemini",
    effective_policy_mode: "gemini",
    runner_state: "idle",
    llm_frozen: false,
    auto_expand_phases: true,
    budget_cap_usd: 5.0,
    max_rpm: 30,
    updated_ts_ms: 1_700_000_000_000,
    ...overrides,
  };
}

describe("MissionControlModal & PR-11 broker mutation guards", () => {
  it("enforces ReplayReadOnlyError on every new PR-11/PR-13 mutating API helper", async () => {
    const mockFetch = vi.fn();
    const f = mockFetch as unknown as typeof fetch;

    await expect(resetFactorioWorld({ seed: 42 }, "replay", f)).rejects.toThrow(
      ReplayReadOnlyError,
    );
    await expect(launchSwarm({ preset: "green_science" }, "replay", f)).rejects.toThrow(
      ReplayReadOnlyError,
    );
    await expect(stopSwarm({}, "replay", f)).rejects.toThrow(ReplayReadOnlyError);
    await expect(
      startResetAndRunMacro({ preset: "green_science", seed: 42 }, "replay", f),
    ).rejects.toThrow(ReplayReadOnlyError);
    await expect(upsertRunMetadata("run-1", { notes: "test" }, "replay", f)).rejects.toThrow(
      ReplayReadOnlyError,
    );
    await expect(retryDagNode("M1_power", "replay", "retry", f)).rejects.toThrow(
      ReplayReadOnlyError,
    );
    await expect(resetBot("iron-1", "replay", "reset", f)).rejects.toThrow(ReplayReadOnlyError);
    expect(mockFetch).not.toHaveBeenCalled();
  });

  it("derives honest Effective Mode badges (Gemini / Heuristic / LLM ERR -> Heuristic / FROZEN) including Replay fallback mode", () => {
    expect(deriveEffectiveModeDisplay(baseControl({ llm_frozen: true }), null).label).toBe(
      "FROZEN",
    );
    expect(
      deriveEffectiveModeDisplay(
        baseControl({ policy_mode: "gemini", effective_policy_mode: "heuristic" }),
        null,
      ).label,
    ).toBe("LLM ERR → Heuristic");
    expect(deriveEffectiveModeDisplay(baseControl({ policy_mode: "gemini" }), null).label).toBe(
      "Gemini",
    );
    expect(
      deriveEffectiveModeDisplay(
        baseControl({ policy_mode: "heuristic", effective_policy_mode: "heuristic" }),
        null,
      ).label,
    ).toBe("Heuristic");

    // Replay mode (swarmControl = null): derives from dagSnapshot/runMetadata mode & llmSummary
    expect(deriveEffectiveModeDisplay(null, null, "gemini").label).toBe("Gemini");
    expect(deriveEffectiveModeDisplay(null, null, "heuristic").label).toBe("Heuristic");
    expect(
      deriveEffectiveModeDisplay(
        null,
        {
          total_calls: 2,
          error_calls: 2,
          rate_limited_calls: 0,
          total_input_tokens: 0,
          total_output_tokens: 0,
          total_cached_tokens: 0,
          total_est_cost_usd: 0,
          avg_latency_ms: 0,
          calls_last_minute: 2,
          by_agent: {},
          by_model: {},
          recent_calls: [],
        },
        "gemini",
      ).label,
    ).toBe("LLM ERR → Heuristic");
  });

  it("preserves explicit numeric 0 for duration_s and budget_cap_usd across Launch, Macro, and Save Limits", async () => {
    const onLaunchSwarm = vi.fn().mockResolvedValue(true);
    const onStartMacro = vi.fn().mockResolvedValue(true);
    const onUpdateSwarmControl = vi.fn().mockResolvedValue(true);

    render(
      <MissionControlModal
        open={true}
        onClose={() => {}}
        mode="live"
        liveMutationsAllowed={true}
        activeRunId="run-zero"
        activeMapSeed={123}
        swarmControl={baseControl()}
        swarmRunner={null}
        activeMacro={null}
        llmSummary={null}
        runMetadata={null}
        activeGoalText="Build Green Science"
        preFreezePolicyMode="gemini"
        onUpdateGoal={vi.fn().mockResolvedValue(true)}
        onUpdateSwarmControl={onUpdateSwarmControl}
        onToggleFreezeLlm={vi.fn().mockResolvedValue(true)}
        onForceReplan={vi.fn().mockResolvedValue(true)}
        onSaveCheckpoint={vi.fn().mockResolvedValue(true)}
        onTriggerDrill={vi.fn().mockResolvedValue(true)}
        onResetWorld={vi.fn().mockResolvedValue(true)}
        onLaunchSwarm={onLaunchSwarm}
        onStopSwarm={vi.fn().mockResolvedValue(true)}
        onStartResetAndRunMacro={onStartMacro}
        onUpdateRunMetadata={vi.fn().mockResolvedValue(true)}
      />,
    );

    fireEvent.change(screen.getByLabelText("Swarm duration seconds"), { target: { value: "0" } });
    fireEvent.change(screen.getByLabelText("LLM budget cap USD"), { target: { value: "0" } });

    fireEvent.click(screen.getByRole("button", { name: "Launch Swarm" }));
    await waitFor(() => {
      expect(onLaunchSwarm).toHaveBeenCalledWith(
        expect.objectContaining({
          duration_s: 0,
          budget_cap_usd: 0,
        }),
      );
    });

    const macroBtn = screen.getByRole("button", {
      name: "Reset World + Set Goal + Start Swarm",
    });
    await waitFor(() => expect(macroBtn).not.toBeDisabled());
    fireEvent.click(macroBtn);
    await waitFor(() => {
      expect(onStartMacro).toHaveBeenCalledWith(
        expect.objectContaining({
          duration_s: 0,
          budget_cap_usd: 0,
        }),
      );
    });

    const saveLimitsBtn = screen.getByRole("button", { name: "Save Limits" });
    await waitFor(() => expect(saveLimitsBtn).not.toBeDisabled());
    fireEvent.click(saveLimitsBtn);
    await waitFor(() => {
      expect(onUpdateSwarmControl).toHaveBeenCalledWith(
        expect.objectContaining({
          budget_cap_usd: 0,
        }),
      );
    });
  });

  it("hydrates preset/budgetCapUsd/maxRpm/autoExpandPhases asynchronously without overwriting dirty user input", () => {
    const commonProps = {
      open: true,
      onClose: () => {},
      mode: "live" as const,
      liveMutationsAllowed: true,
      activeRunId: "run-hydrate",
      activeMapSeed: 77,
      swarmRunner: null,
      activeMacro: null,
      llmSummary: null,
      runMetadata: null,
      activeGoalText: "",
      preFreezePolicyMode: "gemini" as const,
      onUpdateGoal: vi.fn().mockResolvedValue(true),
      onUpdateSwarmControl: vi.fn().mockResolvedValue(true),
      onToggleFreezeLlm: vi.fn().mockResolvedValue(true),
      onForceReplan: vi.fn().mockResolvedValue(true),
      onSaveCheckpoint: vi.fn().mockResolvedValue(true),
      onTriggerDrill: vi.fn().mockResolvedValue(true),
      onResetWorld: vi.fn().mockResolvedValue(true),
      onLaunchSwarm: vi.fn().mockResolvedValue(true),
      onStopSwarm: vi.fn().mockResolvedValue(true),
      onStartResetAndRunMacro: vi.fn().mockResolvedValue(true),
      onUpdateRunMetadata: vi.fn().mockResolvedValue(true),
    };

    // Start with swarmControl = null (before async fetch finishes)
    const { rerender } = render(<MissionControlModal {...commonProps} swarmControl={null} />);

    // User edits maxRpm before async control-plane arrives (dirty field)
    fireEvent.change(screen.getByLabelText("Max LLM requests per minute"), {
      target: { value: "55" },
    });

    // Server swarmControl hydrates asynchronously with different values
    rerender(
      <MissionControlModal
        {...commonProps}
        swarmControl={baseControl({
          preset: "steam_power",
          budget_cap_usd: 12.5,
          max_rpm: 15,
          auto_expand_phases: false,
        })}
      />,
    );

    // Clean fields hydrate from server; dirty field (maxRpm) stays preserved
    expect(screen.getByLabelText("Swarm preset")).toHaveValue("steam_power");
    expect(screen.getByLabelText("LLM budget cap USD")).toHaveValue(12.5);
    expect(screen.getByLabelText("Max LLM requests per minute")).toHaveValue(55);
    expect(screen.getByLabelText("auto_expand_phases")).not.toBeChecked();
  });

  it("preserves user goal and notes drafts when onUpdateGoal / onUpdateRunMetadata fail", async () => {
    const onUpdateGoal = vi.fn().mockResolvedValue(false);
    const onUpdateRunMetadata = vi.fn().mockResolvedValue(false);

    const commonProps = {
      open: true,
      onClose: () => {},
      mode: "live" as const,
      liveMutationsAllowed: true,
      activeRunId: "run-fail",
      activeMapSeed: 77,
      swarmControl: baseControl({ goal: "Server Goal v1" }),
      swarmRunner: null,
      activeMacro: null,
      llmSummary: null,
      runMetadata: {
        run_id: "run-fail",
        started_ts_ms: 1,
        goal: "Server Goal v1",
        mode: "gemini",
        worker_model: "",
        coordinator_model: "",
        checkpoint_name: "",
        tags: [],
        notes: "Old server notes",
        updated_ts_ms: 1,
      },
      activeGoalText: "Server Goal v1",
      preFreezePolicyMode: "gemini" as const,
      onUpdateGoal,
      onUpdateSwarmControl: vi.fn().mockResolvedValue(true),
      onToggleFreezeLlm: vi.fn().mockResolvedValue(true),
      onForceReplan: vi.fn().mockResolvedValue(true),
      onSaveCheckpoint: vi.fn().mockResolvedValue(true),
      onTriggerDrill: vi.fn().mockResolvedValue(true),
      onResetWorld: vi.fn().mockResolvedValue(true),
      onLaunchSwarm: vi.fn().mockResolvedValue(true),
      onStopSwarm: vi.fn().mockResolvedValue(true),
      onStartResetAndRunMacro: vi.fn().mockResolvedValue(true),
      onUpdateRunMetadata,
    };

    const { rerender } = render(<MissionControlModal {...commonProps} />);

    const goalInput = screen.getByLabelText(/Active Goal/i);
    fireEvent.change(goalInput, { target: { value: "My unsaved goal draft" } });
    fireEvent.click(screen.getByRole("button", { name: "Apply Goal" }));
    await waitFor(() => expect(onUpdateGoal).toHaveBeenCalledTimes(1));

    const notesInput = screen.getByLabelText(/Run Metadata Notes/i);
    fireEvent.change(notesInput, { target: { value: "My unsaved notes draft" } });
    const saveNotesBtn = screen.getByRole("button", { name: "Save Notes" });
    await waitFor(() => expect(saveNotesBtn).not.toBeDisabled());
    fireEvent.click(saveNotesBtn);
    await waitFor(() => expect(onUpdateRunMetadata).toHaveBeenCalledTimes(1));

    // Even after a subsequent poll updates swarmControl/runMetadata, drafts remain intact!
    rerender(
      <MissionControlModal
        {...commonProps}
        swarmControl={baseControl({ goal: "Server Goal v2" })}
        runMetadata={{ ...commonProps.runMetadata, notes: "Updated server notes" }}
      />,
    );

    expect(screen.getByLabelText(/Active Goal/i)).toHaveValue("My unsaved goal draft");
    expect(screen.getByLabelText(/Run Metadata Notes/i)).toHaveValue("My unsaved notes draft");
  });

  it("renders CLI params, requires 2-click confirm on Reset World, renders 5-step Macro stepper, and restores preFreezePolicyMode on unfreeze", async () => {
    const onResetWorld = vi.fn().mockResolvedValue(true);
    const onStartMacro = vi.fn().mockResolvedValue(true);
    const onToggleFreezeLlm = vi.fn().mockResolvedValue(true);

    const activeMacro: MacroStatus = {
      macro_id: "macro-abc",
      kind: "reset_and_run",
      status: "running",
      current_step: "world_reset",
      started_ts_ms: 1_700_000_000_000,
      steps: [
        { step: "stop_swarm", status: "completed", detail: "idle" },
        { step: "world_reset", status: "running", detail: "regenerating save" },
        { step: "broker_reset", status: "pending", detail: "" },
        { step: "apply_goal_and_control", status: "pending", detail: "" },
        { step: "launch_swarm", status: "pending", detail: "" },
      ],
    };

    const { rerender } = render(
      <MissionControlModal
        open={true}
        onClose={() => {}}
        mode="live"
        liveMutationsAllowed={true}
        activeRunId="run-live"
        activeMapSeed={12345}
        swarmControl={baseControl()}
        swarmRunner={null}
        activeMacro={activeMacro}
        llmSummary={null}
        runMetadata={null}
        activeGoalText="Build Green Science"
        preFreezePolicyMode="gemini"
        onUpdateGoal={vi.fn().mockResolvedValue(true)}
        onUpdateSwarmControl={vi.fn().mockResolvedValue(true)}
        onToggleFreezeLlm={onToggleFreezeLlm}
        onForceReplan={vi.fn().mockResolvedValue(true)}
        onSaveCheckpoint={vi.fn().mockResolvedValue(true)}
        onTriggerDrill={vi.fn().mockResolvedValue(true)}
        onResetWorld={onResetWorld}
        onLaunchSwarm={vi.fn().mockResolvedValue(true)}
        onStopSwarm={vi.fn().mockResolvedValue(true)}
        onStartResetAndRunMacro={onStartMacro}
        onUpdateRunMetadata={vi.fn().mockResolvedValue(true)}
      />,
    );

    // 5-step macro stepper is visible
    expect(screen.getByText("1. Stop Swarm")).toBeInTheDocument();
    expect(screen.getByText("2. Reset Factorio World")).toBeInTheDocument();
    expect(screen.getByText("5. Launch Swarm")).toBeInTheDocument();

    // Seed input + 2-click confirmed Reset World
    fireEvent.change(screen.getByLabelText("Map seed"), { target: { value: "9876" } });
    const resetBtn = screen.getByRole("button", { name: "Reset World" });
    fireEvent.click(resetBtn);
    expect(onResetWorld).not.toHaveBeenCalled();
    expect(screen.getByRole("button", { name: "Confirm Reset World?" })).toBeInTheDocument();

    fireEvent.click(screen.getByRole("button", { name: "Confirm Reset World?" }));
    await waitFor(() => {
      expect(onResetWorld).toHaveBeenCalledWith({ seed: 9876, stop_swarm: true });
    });

    // When frozen, Unfreeze button explicitly shows preFreezePolicyMode ("gemini") and triggers restore
    rerender(
      <MissionControlModal
        open={true}
        onClose={() => {}}
        mode="live"
        liveMutationsAllowed={true}
        activeRunId="run-live"
        activeMapSeed={12345}
        swarmControl={baseControl({ llm_frozen: true, policy_mode: "heuristic" })}
        swarmRunner={null}
        activeMacro={null}
        llmSummary={null}
        runMetadata={null}
        activeGoalText="Build Green Science"
        preFreezePolicyMode="gemini"
        onUpdateGoal={vi.fn().mockResolvedValue(true)}
        onUpdateSwarmControl={vi.fn().mockResolvedValue(true)}
        onToggleFreezeLlm={onToggleFreezeLlm}
        onForceReplan={vi.fn().mockResolvedValue(true)}
        onSaveCheckpoint={vi.fn().mockResolvedValue(true)}
        onTriggerDrill={vi.fn().mockResolvedValue(true)}
        onResetWorld={onResetWorld}
        onLaunchSwarm={vi.fn().mockResolvedValue(true)}
        onStopSwarm={vi.fn().mockResolvedValue(true)}
        onStartResetAndRunMacro={onStartMacro}
        onUpdateRunMetadata={vi.fn().mockResolvedValue(true)}
      />,
    );

    const unfreezeBtn = screen.getByRole("button", { name: "Unfreeze LLM (→ gemini)" });
    await waitFor(() => expect(unfreezeBtn).not.toBeDisabled());
    fireEvent.click(unfreezeBtn);
    await waitFor(() => {
      expect(onToggleFreezeLlm).toHaveBeenCalledTimes(1);
    });

    // Trigger 1-click macro
    const macroBtn = screen.getByRole("button", {
      name: "Reset World + Set Goal + Start Swarm",
    });
    await waitFor(() => expect(macroBtn).not.toBeDisabled());
    fireEvent.click(macroBtn);
    await waitFor(() => {
      expect(onStartMacro).toHaveBeenCalledWith(
        expect.objectContaining({
          preset: "green_science",
          seed: 9876,
        }),
      );
    });
  });

  it("locks all mutation controls inside MissionControlModal in Replay mode", () => {
    render(
      <MissionControlModal
        open={true}
        onClose={() => {}}
        mode="replay"
        liveMutationsAllowed={false}
        activeRunId="run-replay"
        activeMapSeed={42}
        swarmControl={baseControl()}
        swarmRunner={null}
        activeMacro={null}
        llmSummary={null}
        runMetadata={null}
        activeGoalText="Build Green Science"
        preFreezePolicyMode="gemini"
        onUpdateGoal={vi.fn().mockResolvedValue(true)}
        onUpdateSwarmControl={vi.fn().mockResolvedValue(true)}
        onToggleFreezeLlm={vi.fn().mockResolvedValue(true)}
        onForceReplan={vi.fn().mockResolvedValue(true)}
        onSaveCheckpoint={vi.fn().mockResolvedValue(true)}
        onTriggerDrill={vi.fn().mockResolvedValue(true)}
        onResetWorld={vi.fn().mockResolvedValue(true)}
        onLaunchSwarm={vi.fn().mockResolvedValue(true)}
        onStopSwarm={vi.fn().mockResolvedValue(true)}
        onStartResetAndRunMacro={vi.fn().mockResolvedValue(true)}
        onUpdateRunMetadata={vi.fn().mockResolvedValue(true)}
      />,
    );

    expect(screen.getByText(/Read-only Replay mode/i)).toBeInTheDocument();
    expect(
      screen.getByRole("button", { name: "Reset World + Set Goal + Start Swarm" }),
    ).toBeDisabled();
    expect(screen.getByRole("button", { name: "Reset World" })).toBeDisabled();
    expect(screen.getByRole("button", { name: "Launch Swarm" })).toBeDisabled();
    expect(screen.getByRole("button", { name: "Apply Goal" })).toBeDisabled();
  });
});
