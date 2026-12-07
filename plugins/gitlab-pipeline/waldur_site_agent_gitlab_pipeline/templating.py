"""Sandboxed Jinja2 rendering of the offering's templates."""

from __future__ import annotations

import json
from typing import Any

from jinja2 import StrictUndefined, TemplateError, UndefinedError
from jinja2.sandbox import SandboxedEnvironment


def to_json(value: object) -> str:
    """JSON without HTML escaping (Jinja's own ``tojson`` escapes ``<>&'``)."""
    return json.dumps(value, ensure_ascii=False)


class TemplateRenderError(Exception):
    """A template failed to render; ``missing`` is True when it referenced an undefined value."""

    def __init__(self, message: str, *, missing: bool = False) -> None:
        """Keep whether the failure was an undefined value."""
        super().__init__(message)
        self.missing = missing


class Renderer:
    """Compiles templates once and renders them against a context."""

    def __init__(self) -> None:
        """Create the sandboxed environment with the plugin's filters."""
        self._env = SandboxedEnvironment(undefined=StrictUndefined, autoescape=False)
        self._env.filters["tojson"] = to_json
        self._cache: dict[str, Any] = {}

    def check(self, source: str, where: str) -> None:
        """Compile a template now, so a syntax error surfaces when the agent starts."""
        try:
            self._compiled(source)
        except TemplateError as e:
            msg = f"{where}: invalid template: {e}"
            raise ValueError(msg) from e

    def render(self, source: str, context: dict[str, Any], where: str) -> str:
        """Render a template; raise TemplateRenderError naming ``where`` on failure."""
        try:
            return str(self._compiled(source).render(context))
        except UndefinedError as e:
            msg = f"{where}: {e}"
            raise TemplateRenderError(msg, missing=True) from e
        except Exception as e:
            msg = f"{where}: {e}"
            raise TemplateRenderError(msg) from e

    def _compiled(self, source: str) -> Any:  # noqa: ANN401  jinja2.Template
        template = self._cache.get(source)
        if template is None:
            template = self._env.from_string(source)
            self._cache[source] = template
        return template
