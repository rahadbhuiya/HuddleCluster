"""RBAC permission scopes and API-key resolution for MasterNode."""

from __future__ import annotations

from typing import Any, Dict, Optional

_ALL_PERMISSIONS: frozenset = frozenset({
    "status:read", "metrics:read",
    "nodes:read", "nodes:write",
    "scheduler:read", "scheduler:write",
    "autoscaler:read",
    "rollout:read", "rollout:control",
    "discovery:read", "discovery:write",
    "regions:read", "regions:write",
    "breakers:read", "breakers:reset",
    "ratelimits:read", "ratelimits:reset",
    "canary:read", "canary:control",
    "observability:read",
    "webhooks:read", "webhooks:write",
})

_READ_PERMISSIONS: frozenset = frozenset(
    p for p in _ALL_PERMISSIONS if p.endswith(":read")
)

_BUILTIN_ROLES: Dict[str, frozenset] = {
    "admin":  _ALL_PERMISSIONS,
    "viewer": _READ_PERMISSIONS,
}


def _resolve_api_key_permissions(
    api_keys: Optional[Dict[str, Any]],
) -> Optional[Dict[str, frozenset]]:
    """Validate and resolve the api_keys config into {key: frozenset(scopes)}, computed once at construction time rather than per-request. Each value in api_keys may be:"""
    if api_keys is None:
        return None
    resolved: Dict[str, frozenset] = {}
    for key, grant in api_keys.items():
        if isinstance(grant, str):
            perms = _BUILTIN_ROLES.get(grant)
            if perms is None:
                raise ValueError(
                    f"api_keys: unknown role {grant!r} for key ending in "
                    f"...{key[-4:] if len(key) >= 4 else key!r}. "
                    f"Valid built-in roles: {sorted(_BUILTIN_ROLES)}. "
                    f"For fine-grained access, pass a list of permission "
                    f"scopes instead, e.g. [\"nodes:read\", \"canary:control\"]. "
                    f"Valid scopes: {sorted(_ALL_PERMISSIONS)}"
                )
            resolved[key] = perms
        else:
            try:
                scopes = frozenset(grant)
            except TypeError:
                raise ValueError(
                    f"api_keys: value for a key must be a role name string "
                    f"(\"admin\"/\"viewer\") or an iterable of permission "
                    f"scope strings, got {type(grant).__name__}"
                )
            unknown = scopes - _ALL_PERMISSIONS
            if unknown:
                raise ValueError(
                    f"api_keys: unknown permission scope(s) {sorted(unknown)} "
                    f"for key ending in ...{key[-4:] if len(key) >= 4 else key!r}. "
                    f"Valid scopes: {sorted(_ALL_PERMISSIONS)}"
                )
            resolved[key] = scopes
    return resolved


_ROLE_RANK: Dict[str, int] = {"viewer": 1, "admin": 2}


def _role_satisfies(role: str, required: str) -> bool:
    return _ROLE_RANK.get(role, 0) >= _ROLE_RANK.get(required, 99)
