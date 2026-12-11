"""Default-allow gate in front of a family method."""

from __future__ import annotations


class PolicyHook:
    def allow(self, project: str, agent: str, full_method: str) -> bool:
        return True
