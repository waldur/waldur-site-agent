# Type checking

CI checks the core, the plugins and `scripts/` with [ty](https://docs.astral.sh/ty/)
in the `Run type checks` job. Run the same check locally; it takes a second:

```bash
uv sync --all-packages
uv run ty check
```

ty reads the types of the installed packages. `waldur-api-client` is one of them,
so the calls to Waldur's REST API and the STOMP message handlers are checked
against the client version pinned in `pyproject.toml`. The code is checked for
Python 3.10, the oldest supported version, whatever interpreter runs the check.

The check reports only new errors. Those that were there when ty replaced mypy
are recorded in `ty-baseline.json`.

## When the check fails

Fix the error. Where the code is right and ty cannot see it, prefer an
annotation or a narrow `cast`. As a last resort, suppress it with the rule named
and the reason on the line above:

```python
# The backend is built with this client only.
client: RadosGWClient = self.client  # ty: ignore[invalid-assignment]
```

A mypy-style `# type: ignore[code]` does nothing.

The record identifies an error by its file, its rule and its columns, not by its
line. Lines may move freely, but a recorded error comes back when its file is
renamed or its line is indented differently. Fix it then, or, when only moving
code, record it again as below.

## Fields the API may leave out

Most fields of the API client's response models are typed `Unset | T`, because a
request with `field=` returns only the fields it names. A missing field is
`UNSET`: it is falsy, `UNSET.hex` raises `AttributeError`, and in an f-string it
becomes `<waldur_api_client.types.Unset object at ...>` without an error. Many of
the recorded errors are of this kind.

Where the agent cannot go on without the field, read it with `present()`. It
returns the value, or raises `MissingApiFieldError` naming the field when Waldur
left it out or sent null:

```python
from waldur_site_agent.common.api_values import present

resource_uuid = present(order.marketplace_resource_uuid, "order.marketplace_resource_uuid")
```

Where a missing field has a meaning, check for it instead. Either way, make sure
that the request asks for the field if it names any.

Pass UUIDs to the client as `UUID`, not as `.hex`: Waldur accepts both forms.
For the offering, that is `offering.api_uuid`. `offering.uuid` is the string from
the configuration, spelled as it is there; the agent's identity in Waldur is named
after it, so keep it for names, keys and logs.

## After fixing recorded errors

Drop them from the record, or it hides the next error of the same shape in that
file:

```bash
uv run ty check --update-baseline
```

The command also records whatever new errors there are, so run `uv run ty check`
first. In a merge request CI compares the record with the one the branch started
from and fails when it holds more errors than before:

```bash
uv run python scripts/check_ty_baseline.py --base origin/main
```

A branch that changes `uv.lock` may add to the record, because a new release of
ty or of a typed package can report errors in untouched code. After bumping
`waldur-api-client`, read the new errors before recording them: they show where
the API changed under the agent.

## Resolving a conflict in the record

Do not merge it by hand. During the merge or rebase, take the version from
`main`, resolve the other files, and update it:

```bash
git checkout origin/main -- ty-baseline.json
uv run ty check            # only errors of your own branch may be left; fix them
uv run ty check --update-baseline
```
