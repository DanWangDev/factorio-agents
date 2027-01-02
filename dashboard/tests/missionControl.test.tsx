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

  it("derives honest Effective Mode badges (Gemini / Heuristic / LLM ERR -> Heuristic / FROZEN)", () => {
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
