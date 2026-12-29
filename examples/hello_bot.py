"""Minimal Factorio 2.1 custom bot using the synchronous HTTP SDK (~35 lines).

Prerequisites:
    1. python scripts/dev.py up
    2. factorio-bridge   (or: python -m factorio_bridge.app)
    3. python examples/hello_bot.py
"""

from __future__ import annotations

import os

from factorio_bridge import FactorioApiError, SyncFactorioAgentClient


def main() -> None:
    broker_url = os.environ.get("FACTORIO_BROKER_URL", "http://127.0.0.1:8000")
    with SyncFactorioAgentClient(broker_url) as client:
        try:
            bot = client.spawn_agent("hello-1", role="scout", starter_kit="freeplay")
        except FactorioApiError as exc:
            if exc.code != "AGENT_ALREADY_EXISTS":
                raise
            bot = client.agent("hello-1")

        patches = bot.scan_resources(resource="iron-ore", radius=64)["data"]["patches"]
        if not patches:
            raise SystemExit("No iron-ore patch found within 64 tiles.")

        target = patches[0]["nearest_tile"]
        print(f"Walking to iron-ore at ({target['x']}, {target['y']})...")
        bot.move_to(target["x"], target["y"], radius=1.5, thought="Heading to iron")

        print("Mining 5x iron-ore...")
        bot.mine_nearest(resource="iron-ore", count=5, thought="Mining 5x iron-ore")

        state = bot.get_state()
        print("Agent position:", state["position"])
        print("Iron ore in inventory:", state["inventory"].get("iron-ore", 0))


if __name__ == "__main__":
    main()
