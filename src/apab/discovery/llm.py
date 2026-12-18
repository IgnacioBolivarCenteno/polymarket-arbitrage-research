"""LLM backends for relationship discovery.

Two interchangeable backends implement ``LLMBackend.complete_json``:

* ``ClaudeCLIBackend`` (default) - runs the Claude Code CLI in headless mode (``claude -p``),
  so usage draws from the user's Claude subscription (Pro/Max) instead of API billing.
  It shares the subscription's usage limits with the user's own Claude usage.
* ``AnthropicAPIBackend`` - the Anthropic Python SDK, billed per token (``ANTHROPIC_API_KEY``).

LLMs only *propose and review* relationships; nothing they return moves money until it has
passed deterministic checks (``apab.discovery.pipeline.check_relationship``) and the approval
policy. Every response is validated against the expected JSON schema.
"""

from __future__ import annotations

import asyncio
import contextlib
import json
import logging
import os
import re
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import UTC, datetime
from typing import Any, Protocol

log = logging.getLogger(__name__)

# Approximate USD prices per million tokens (input, output) for cost bookkeeping only.
# Source: Anthropic pricing as of 2026-10. Update if prices change. Discovery prices every call
# with these (``estimate_cost``), whatever the backend: the API-equivalent cost its caps limit.
# Claude Haiku 5.5 costs 5x more for prompts above 100K tokens; discovery prompts stay far below.
MODEL_PRICES: dict[str, tuple[float, float]] = {
    "claude-fable-5-1": (10.0, 50.0),
    "claude-opus-5-5": (4.0, 20.0),
    "claude-opus-5": (5.0, 25.0),
    "claude-sonnet-5-5": (2.0, 10.0),
    "claude-haiku-5-5": (0.10, 0.50),
}
# Models that accept the server-side refusal fallback `fallbacks: "default"`. Not Claude Haiku
# 5.5: it has no server-side fallback (a declined request stays declined; a model list is a 400).
FALLBACK_MODELS = {"claude-fable-5-1", "claude-opus-5-5", "claude-opus-5", "claude-sonnet-5-5"}
FALLBACK_BETA = "server-side-fallback-2026-07-01"


@dataclass
class LLMResult:
    data: dict[str, Any]
    model: str  # the model that answered (served), which prices the call
    backend: str
    input_tokens: int = 0  # cache reads and writes included
    output_tokens: int = 0
    cost_usd: float = 0.0  # billed: the API estimate on anthropic_api, 0 on a subscription (claude_cli)
    raw_text: str = ""
    # False when the backend reported no token counts: discovery then prices the call at a
    # conservative constant instead of 0 (pipeline.call_cost), so the cost caps stay in force
    usage_known: bool = True
    call_id: int | None = None  # llm_calls.id once discovery recorded the call (provenance)


class LLMError(RuntimeError):
    """Any failure to obtain a valid answer (transport, refusal, invalid JSON, schema mismatch)."""


class UsageLimitReached(LLMError):
    """The subscription / API usage limit was hit; stop the discovery run and retry later.
    ``retry_after``: when the backend said the limit resets (UTC, ISO), None when it did not."""

    def __init__(self, message: str = "", retry_after: str | None = None):
        super().__init__(message)
        self.retry_after = retry_after if retry_after is not None else limit_reset_time(message)


# How a usage-limit message can name its reset time: "...limit reached|1700000000" (epoch seconds,
# the CLI's machine-readable form) or an ISO-8601 UTC timestamp. Anything vaguer ("resets 3pm") is
# not trusted: a wrong time would only make the summary lie.
_RESET_EPOCH_RE = re.compile(r"\|\s*(\d{10})(?:\d{3})?\b")
_RESET_ISO_RE = re.compile(r"\b(\d{4}-\d{2}-\d{2}T\d{2}:\d{2}(?::\d{2}(?:\.\d+)?)?(?:Z|[+-]00:?00))")


def limit_reset_time(message: str) -> str | None:
    """The reset time a usage-limit message states (UTC ISO, seconds), else None."""
    text = str(message or "")
    mo = _RESET_EPOCH_RE.search(text)
    if mo:
        try:
            return datetime.fromtimestamp(int(mo.group(1)), tz=UTC).strftime("%Y-%m-%dT%H:%M:%SZ")
        except (OverflowError, OSError, ValueError):
            return None
    mo = _RESET_ISO_RE.search(text)
    if mo:
        try:
            dt = datetime.fromisoformat(mo.group(1).replace("Z", "+00:00"))
        except ValueError:
            return None
        return dt.astimezone(UTC).strftime("%Y-%m-%dT%H:%M:%SZ")
    return None


class LLMRefusal(LLMError):
    """The model declined the request (stop_reason == "refusal")."""


class LLMBackend(Protocol):
    name: str

    async def complete_json(
        self, *, system: str, prompt: str, schema: dict[str, Any], model: str, effort: str, purpose: str
    ) -> LLMResult: ...


# --------------------------------------------------------------------------------------
# JSON helpers
# --------------------------------------------------------------------------------------

_FENCE_RE = re.compile(r"```(?:json)?\s*(.*?)```", re.DOTALL)


def extract_json(text: str) -> dict[str, Any]:
    """Parse the first JSON object in ``text`` (tolerates code fences and surrounding prose).

    Lenient on purpose and therefore never used for model replies: a reply that quotes a JSON
    object (for example one copied from the untrusted market rules) before its own answer would
    be misread. Backends use ``parse_json_reply``.
    """
    text = text.strip()
    candidates = [text] + [m.group(1).strip() for m in _FENCE_RE.finditer(text)]
    for cand in candidates:
        try:
            obj = json.loads(cand)
        except json.JSONDecodeError:
            continue
        if isinstance(obj, dict):
            return obj
    start = text.find("{")
    while start != -1:
        try:
            obj, _ = json.JSONDecoder().raw_decode(text[start:])
            if isinstance(obj, dict):
                return obj
        except json.JSONDecodeError:
            pass
        start = text.find("{", start + 1)
    raise LLMError("no JSON object found in model output")


_WHOLE_FENCE_RE = re.compile(r"```(?:json)?\s*(.*?)\s*```", re.DOTALL)


def parse_json_reply(text: str) -> dict[str, Any]:
    """The JSON object a model replied with: either the whole text, or one code fence that is
    the whole text. Anything else (prose around the JSON, several objects or fences) is
    ambiguous and raises LLMError instead of guessing which object is the answer."""
    text = text.strip()
    try:
        obj = json.loads(text)
    except json.JSONDecodeError:
        fence = _WHOLE_FENCE_RE.fullmatch(text)
        if fence is None or "```" in fence.group(1):
            raise LLMError("model output is neither a JSON object nor a single fenced JSON block") from None
        try:
            obj = json.loads(fence.group(1))
        except json.JSONDecodeError as exc:
            raise LLMError(f"fenced model output is not valid JSON: {exc}") from None
    if not isinstance(obj, dict):
        raise LLMError(f"model output is JSON but not an object ({type(obj).__name__})")
    return obj


def schema_errors(data: Any, schema: dict[str, Any], path: str = "$") -> list[str]:
    """Minimal JSON-schema validator for the subset APAB uses (type, properties, required,
    additionalProperties=false, items, enum, minItems). Returns a list of problems."""
    errs: list[str] = []
    typ = schema.get("type")
    types = typ if isinstance(typ, list) else [typ] if typ else []
    py = {
        "object": dict, "array": list, "string": str, "boolean": bool, "null": type(None),
        "integer": int, "number": (int, float),
    }
    if types:
        ok = False
        for t in types:
            want = py.get(t)
            if want is None:
                ok = True
            elif t in ("integer", "number") and isinstance(data, bool):
                continue
            elif isinstance(data, want):
                ok = True
        if not ok:
            return [f"{path}: expected {typ}, got {type(data).__name__}"]
    if "enum" in schema and data not in schema["enum"]:
        errs.append(f"{path}: {data!r} not in {schema['enum']}")
    if isinstance(data, dict):
        props = schema.get("properties", {})
        for req in schema.get("required", []):
            if req not in data:
                errs.append(f"{path}: missing required key {req!r}")
        if schema.get("additionalProperties") is False:
            for k in data:
                if k not in props:
                    errs.append(f"{path}: unexpected key {k!r}")
        for k, sub in props.items():
            if k in data:
                errs.extend(schema_errors(data[k], sub, f"{path}.{k}"))
    if isinstance(data, list):
        if "minItems" in schema and len(data) < schema["minItems"]:
            errs.append(f"{path}: fewer than {schema['minItems']} items")
        if "items" in schema:
            for i, item in enumerate(data):
                errs.extend(schema_errors(item, schema["items"], f"{path}[{i}]"))
    return errs


_UNSUPPORTED_SCHEMA_KEYS = frozenset(
    {"minItems", "maxItems", "uniqueItems", "minLength", "maxLength", "pattern", "minimum", "maximum",
     "exclusiveMinimum", "exclusiveMaximum", "multipleOf", "minProperties", "maxProperties"}
)


def strict_schema(schema: Any) -> Any:
    """Copy of ``schema`` without keywords that structured outputs reject (array/string/number
    constraints). Those constraints are still enforced locally by ``schema_errors``."""
    if isinstance(schema, list):
        return [strict_schema(v) for v in schema]
    if not isinstance(schema, dict):
        return schema
    out: dict[str, Any] = {}
    for k, v in schema.items():
        if k in _UNSUPPORTED_SCHEMA_KEYS:
            continue
        if k in ("properties", "$defs", "definitions") and isinstance(v, dict):
            out[k] = {name: strict_schema(sub) for name, sub in v.items()}  # names are data, keep all
        else:
            out[k] = strict_schema(v)
    return out


def _validated(data: dict[str, Any], schema: dict[str, Any]) -> dict[str, Any]:
    errs = schema_errors(data, schema)
    if errs:
        raise LLMError("model output does not match schema: " + "; ".join(errs[:10]))
    return data


_DATE_SUFFIX_RE = re.compile(r"-\d{8}$")
_unpriced_warned: set[str] = set()


def _price_key(model: str) -> str:
    """``model`` as a MODEL_PRICES key: lower case, without a ``[...]`` option suffix (``[1m]``)
    or a snapshot date (``-20251001``)."""
    key = model.strip().lower().split("[", 1)[0].strip()
    return _DATE_SUFFIX_RE.sub("", key)


def model_prices(model: str) -> tuple[float, float]:
    """USD per million (input, output) tokens of ``model``. A model missing from MODEL_PRICES
    (an alias such as "sonnet" included) is priced like the most expensive known one - fail safe
    for the cost caps - and logged once."""
    prices = MODEL_PRICES.get(model) or MODEL_PRICES.get(_price_key(model))
    if prices is not None:
        return prices
    worst = (max(p[0] for p in MODEL_PRICES.values()), max(p[1] for p in MODEL_PRICES.values()))
    if model not in _unpriced_warned:
        _unpriced_warned.add(model)
        log.warning("model %r has no price in MODEL_PRICES: priced like the most expensive known model "
                    "(%g / %g USD per million input / output tokens)", model, *worst)
    return worst


def estimate_cost(model: str, input_tokens: int, output_tokens: int) -> float:
    """API-equivalent USD of a call: tokens x ``model_prices`` (cache reads and writes are priced as
    ordinary input tokens, so with prompt caching this is an upper bound)."""
    pin, pout = model_prices(model)
    return (max(0, input_tokens) * pin + max(0, output_tokens) * pout) / 1_000_000


# --------------------------------------------------------------------------------------
# Anthropic API backend
# --------------------------------------------------------------------------------------


class AnthropicAPIBackend:
    """Pay-per-token Claude API backend (requires the ``api`` extra and ANTHROPIC_API_KEY)."""

    name = "anthropic_api"

    def __init__(self, client: Any = None, max_tokens: int = 64_000, timeout_s: float = 900.0):
        if client is None:
            try:
                import anthropic
            except ImportError as exc:  # pragma: no cover - depends on installed extras
                raise LLMError("the 'anthropic' package is not installed: pip install 'apab[api]'") from exc
            client = anthropic.AsyncAnthropic(timeout=timeout_s)
        self.client = client
        self.max_tokens = max_tokens

    async def complete_json(
        self, *, system: str, prompt: str, schema: dict[str, Any], model: str, effort: str, purpose: str
    ) -> LLMResult:
        try:
            import anthropic
        except ImportError:  # pragma: no cover
            anthropic = None  # type: ignore[assignment]
        kwargs: dict[str, Any] = dict(
            model=model,
            max_tokens=self.max_tokens,
            # Stable system prompt first so it is cached across the many calls of a run.
            system=[{"type": "text", "text": system, "cache_control": {"type": "ephemeral"}}],
            messages=[{"role": "user", "content": prompt}],
            output_config={"format": {"type": "json_schema", "schema": strict_schema(schema)}},
        )
        if effort:  # "" = the model's default effort (for a model that takes no effort parameter)
            kwargs["output_config"]["effort"] = effort
        if model in FALLBACK_MODELS:
            kwargs["betas"] = [FALLBACK_BETA]
            kwargs["fallbacks"] = "default"
        try:
            async with self.client.beta.messages.stream(**kwargs) as stream:
                msg = await stream.get_final_message()
        except Exception as exc:
            if anthropic is not None and isinstance(exc, anthropic.RateLimitError):
                raise UsageLimitReached(f"Claude API rate limited: {exc}") from exc
            if anthropic is not None and isinstance(exc, anthropic.APIError):
                raise LLMError(f"Claude API error: {exc}") from exc
            raise
        usage = getattr(msg, "usage", None)
        usage_known = getattr(usage, "output_tokens", None) is not None
        in_tok = int(getattr(usage, "input_tokens", 0) or 0) + int(getattr(usage, "cache_read_input_tokens", 0) or 0)
        in_tok += int(getattr(usage, "cache_creation_input_tokens", 0) or 0)
        out_tok = int(getattr(usage, "output_tokens", 0) or 0)
        served_model = getattr(msg, "model", model) or model
        if msg.stop_reason == "refusal":
            details = getattr(msg, "stop_details", None)
            raise LLMRefusal(f"model declined the request ({getattr(details, 'category', None)})")
        if msg.stop_reason == "max_tokens":
            raise LLMError("model output was truncated (max_tokens); raise the limit or shrink the prompt")
        text = next((b.text for b in msg.content if getattr(b, "type", "") == "text"), "")
        data = parse_json_reply(text)
        return LLMResult(
            data=_validated(data, schema), model=served_model, backend=self.name, input_tokens=in_tok,
            output_tokens=out_tok, cost_usd=estimate_cost(served_model, in_tok, out_tok), raw_text=text,
            usage_known=usage_known,
        )


# --------------------------------------------------------------------------------------
# Claude Code CLI backend (subscription)
# --------------------------------------------------------------------------------------

# The `claude -p` child gets an ALLOWLISTED environment: what Claude Code needs to run,
# authenticate with the subscription (CLAUDE_CODE_OAUTH_TOKEN or the login stored under HOME /
# CLAUDE_CONFIG_DIR) and reach the network through a proxy. Everything else stays out - in
# particular any wallet or exchange secrets (POLYMARKET_*), APAB_* settings, ANTHROPIC_* and
# cloud-provider variables (an API key always wins in -p mode, so they would bill an API key or
# cloud account instead of the subscription) and CLAUDE_CODE_* overrides such as the effort level.
_CHILD_ENV_ALLOWLIST = frozenset({
    "PATH", "HOME", "USER", "LOGNAME", "SHELL", "LANG", "TERM", "TMPDIR", "XDG_CONFIG_HOME",
    "CLAUDE_CODE_OAUTH_TOKEN", "CLAUDE_CONFIG_DIR",
    "HTTP_PROXY", "HTTPS_PROXY", "NO_PROXY", "http_proxy", "https_proxy", "no_proxy",
    "SSL_CERT_FILE", "SSL_CERT_DIR", "NODE_EXTRA_CA_CERTS", "REQUESTS_CA_BUNDLE",
})
_CHILD_ENV_PREFIXES = ("LC_",)  # locale categories
# Load no settings files at all (an empty list of user/project/local sources). Credentials are
# not settings and still load; admin-managed policy settings always apply.
_NO_SETTING_SOURCES = ("--setting-sources", "")
# Documented Claude Code messages (code.claude.com/docs/en/errors). Plan windows and spend caps
# stop the run; transient throttling is a plain LLMError (retry later).
_PLAN_LIMIT_RE = re.compile(
    r"hit your (session|weekly|opus|sonnet|fable|haiku) limit|usage limit reached|"
    r"spend limit|shared budget|individual usage limit",
    re.IGNORECASE,
)
_NOT_A_LIMIT_RE = re.compile(r"not your usage limit", re.IGNORECASE)
_AUTH_RE = re.compile(r"failed to authenticate|oauth token|not logged in|login expired", re.IGNORECASE)
_API_KEY_LEAK_RE = re.compile(r"credit balance is too low", re.IGNORECASE)
# Aliases that may bill to usage credits without asking in -p mode.
_UNSAFE_CLI_MODELS = ("fable", "best")

_STDIN_INSTRUCTION = (
    "The complete task and its input data are provided on stdin. Follow the system prompt and "
    "reply only with the requested JSON."
)


def _token_count(usage: Mapping[str, Any], key: str) -> int:
    """A non-negative token count from the CLI's ``usage`` object (0 when missing or malformed)."""
    value = usage.get(key)
    if isinstance(value, bool):
        return 0
    try:
        return max(0, int(value or 0))
    except (TypeError, ValueError, OverflowError):
        return 0


def _served_model(model_usage: Any, requested: str) -> str:
    """The model that answered a CLI call (it prices the call): the requested one when the CLI's
    ``modelUsage`` names it or names nothing usable, else the one with the most tokens there (the
    main model - a helper model's few tokens never set the price)."""
    if not isinstance(model_usage, dict):
        return requested
    names = [k for k in model_usage if isinstance(k, str) and k.strip()]
    if not names or requested in names:
        return requested

    def tokens(name: str) -> int:
        usage = model_usage.get(name)
        if not isinstance(usage, dict):
            return 0
        return sum(_token_count(usage, k) for k in
                   ("inputTokens", "outputTokens", "cacheReadInputTokens", "cacheCreationInputTokens"))

    return max(names, key=tokens)  # the first one on a tie


class LLMAuthError(LLMError):
    """The Claude Code CLI is not (or no longer) authenticated with the subscription."""


class ClaudeCLIBackend:
    """Runs ``claude -p`` (Claude Code headless mode) so usage draws from a Claude subscription.

    Authentication: run ``claude setup-token`` once on a machine with a browser and store the
    printed token on the server as CLAUDE_CODE_OAUTH_TOKEN (valid for a year), or log in
    interactively on the server. The child process gets an allowlisted environment
    (``child_env``): no wallet or API secrets, nothing that would switch billing to an API key
    or cloud account. It loads no settings files (``--setting-sources ""``), so user-level
    hooks, plugins, ``env`` blocks and apiKeyHelper do not apply, and it runs from an empty
    working directory with every tool and MCP server disabled. Runs count against the same
    5-hour/weekly limits as your own Claude usage.
    """

    name = "claude_cli"

    def __init__(
        self,
        cli_path: str = "claude",
        timeout_s: float = 900.0,
        extra_args: Sequence[str] = (),
        runner: Callable[..., Any] | None = None,
        workdir: str | os.PathLike[str] | None = None,
        max_turns: int = 3,
    ):
        self.cli_path = cli_path
        self.timeout_s = timeout_s
        self.extra_args = list(extra_args)
        self.max_turns = max_turns
        self.workdir = os.fspath(workdir) if workdir else os.path.join("data", "claude-cli-workdir")
        self._runner = runner or self._run

    def build_command(self, *, system: str, model: str, effort: str, schema: dict[str, Any]) -> list[str]:
        """The ``claude -p`` argv. ``model`` goes to ``--model`` as given (a full id such as
        "claude-haiku-5-5" or an alias); ``effort`` "" leaves ``--effort`` out (the model's default)."""
        if any(model.strip().lower() == a or model.strip().lower().startswith(f"{a}[") for a in _UNSAFE_CLI_MODELS) \
                or "fable" in model.lower():
            raise LLMError(f"model {model!r} can bill usage credits in headless mode; pick an Opus/Sonnet/Haiku model")
        cmd = [
            self.cli_path,
            "-p", _STDIN_INSTRUCTION,
            "--output-format", "json",
            "--model", model,
            # Structured output arrives through an extra internal tool turn: allow a few turns.
            "--max-turns", str(self.max_turns),
            "--tools", "",  # no built-in tools: answer only from the provided input
            "--strict-mcp-config",  # ...and no MCP servers
            "--permission-mode", "dontAsk",
            "--no-session-persistence",
            # No user/project/local settings: user hooks, plugins, env blocks and apiKeyHelper
            # must not run (or switch billing) inside discovery calls.
            *_NO_SETTING_SOURCES,
            "--system-prompt", system,
            "--json-schema", json.dumps(strict_schema(schema)),
        ]
        if effort:
            cmd += ["--effort", effort]
        return cmd + self.extra_args

    def child_env(self) -> dict[str, str]:
        """The child's environment: only this process's ``_CHILD_ENV_ALLOWLIST`` and ``LC_*`` variables."""
        return {k: v for k, v in os.environ.items()
                if k in _CHILD_ENV_ALLOWLIST or k.startswith(_CHILD_ENV_PREFIXES)}

    async def _run(self, cmd: list[str], stdin_text: str, env: dict[str, str]) -> tuple[int, str, str]:
        os.makedirs(self.workdir, exist_ok=True)
        proc = await asyncio.create_subprocess_exec(
            *cmd,
            stdin=asyncio.subprocess.PIPE,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
            env=env,
            cwd=self.workdir,
        )
        try:
            out, err = await asyncio.wait_for(proc.communicate(stdin_text.encode()), timeout=self.timeout_s)
        except TimeoutError:
            proc.kill()
            await proc.wait()
            raise LLMError(f"claude CLI timed out after {self.timeout_s:.0f}s") from None
        except BaseException:  # cancelled (Ctrl+C, shutdown) or failed: never leave the child running
            if proc.returncode is None:
                with contextlib.suppress(ProcessLookupError):
                    proc.kill()
            raise
        return proc.returncode or 0, out.decode(errors="replace"), err.decode(errors="replace")

    async def auth_status(self) -> dict[str, Any]:
        """``claude auth status`` as a dict (``authMethod``: oauth_token / claude.ai = subscription;
        api_key / api_key_helper = API billing). Raises LLMAuthError when not logged in.

        Runs with the same environment and setting sources as the discovery calls, so it reports
        the authentication those calls will actually use."""
        cmd = [self.cli_path, *_NO_SETTING_SOURCES, "auth", "status"]  # global flag before the subcommand
        code, out, err = await self._runner(cmd, "", self.child_env())
        try:
            status = json.loads(out) if out.strip() else {}
        except json.JSONDecodeError:
            status = {"raw": out.strip()}
        if code != 0:
            raise LLMAuthError(f"Claude Code CLI is not logged in: {(err or out).strip()[:300]}")
        return status if isinstance(status, dict) else {"raw": status}

    @staticmethod
    def _classify_failure(code: int, problem: str) -> LLMError:
        text = problem.strip()
        if _PLAN_LIMIT_RE.search(text) and not _NOT_A_LIMIT_RE.search(text):
            return UsageLimitReached(f"Claude subscription limit reached: {text[:300]}")
        if _API_KEY_LEAK_RE.search(text):
            return LLMAuthError("an API key is being billed instead of the subscription "
                                f"(remove ANTHROPIC_API_KEY / apiKeyHelper): {text[:200]}")
        if _AUTH_RE.search(text):
            return LLMAuthError(f"Claude Code authentication failed - regenerate the token with "
                                f"`claude setup-token`: {text[:300]}")
        return LLMError(f"claude CLI failed (exit {code}): {text[:500]}")

    async def complete_json(
        self, *, system: str, prompt: str, schema: dict[str, Any], model: str, effort: str, purpose: str
    ) -> LLMResult:
        cmd = self.build_command(system=system, model=model, effort=effort, schema=schema)
        try:
            code, out, err = await self._runner(cmd, prompt, self.child_env())
        except FileNotFoundError as exc:
            raise LLMError(f"Claude Code CLI not found at {self.cli_path!r}; install it or set "
                           "discovery.claude_cli_path") from exc
        except OSError as exc:  # e.g. PermissionError, too many open files, unusable workdir
            raise LLMError(f"could not run the Claude Code CLI ({self.cli_path!r}): {exc}") from exc
        payload: Any = {}
        try:
            payload = json.loads(out) if out.strip() else {}
        except json.JSONDecodeError:
            payload = {}
        if isinstance(payload, list):  # tolerate a list of messages; take the result entry
            payload = next((p for p in reversed(payload) if isinstance(p, dict) and p.get("type") == "result"), {})
        if not isinstance(payload, dict):
            payload = {}
        text = str(payload.get("result") or "")
        errors = payload.get("errors") or []
        if not isinstance(errors, list):
            errors = [errors]
        subtype = payload.get("subtype")
        failed = code != 0 or bool(payload.get("is_error")) or (subtype not in (None, "success"))
        if failed or not payload:
            detail = "\n".join([err, text, *[str(e) for e in errors], f"subtype={subtype}" if subtype else ""])
            if not payload and code == 0 and not failed:
                detail = f"no JSON result on stdout: {out[:300]!r} {err[:300]!r}"
            raise self._classify_failure(code, detail)
        usage = payload.get("usage")
        usage = usage if isinstance(usage, dict) else {}
        usage_known = "input_tokens" in usage or "output_tokens" in usage
        in_tok = sum(_token_count(usage, k) for k in
                     ("input_tokens", "cache_read_input_tokens", "cache_creation_input_tokens"))
        out_tok = _token_count(usage, "output_tokens")
        structured = payload.get("structured_output")
        # Without structured output, only an unambiguous reply counts (never "the first object").
        data = structured if isinstance(structured, dict) else parse_json_reply(text)
        served = _served_model(payload.get("modelUsage"), model)
        return LLMResult(
            # total_cost_usd is an API-price estimate; on a subscription it is not billed.
            data=_validated(data, schema), model=served, backend=self.name, input_tokens=in_tok,
            output_tokens=out_tok, cost_usd=0.0, raw_text=text, usage_known=usage_known,
        )


# --------------------------------------------------------------------------------------
# Test double
# --------------------------------------------------------------------------------------


@dataclass
class FakeBackend:
    """Scripted backend for tests: ``responses`` maps purpose -> list of dicts (consumed in
    order) or a callable(system, prompt, schema) -> dict. Records every call. A purpose with a
    tier ("propose:top") falls back to its base ("propose") when it has no entry of its own; so
    does ``usage``: purpose -> (input tokens, output tokens) reported per call (default none)."""

    responses: dict[str, Any] = field(default_factory=dict)
    name: str = "fake"
    calls: list[dict[str, Any]] = field(default_factory=list)
    usage: dict[str, tuple[int, int]] = field(default_factory=dict)

    @staticmethod
    def _lookup(table: Mapping[str, Any], purpose: str) -> Any:
        found = table.get(purpose)
        return table.get(purpose.split(":", 1)[0]) if found is None else found

    async def complete_json(
        self, *, system: str, prompt: str, schema: dict[str, Any], model: str, effort: str, purpose: str
    ) -> LLMResult:
        self.calls.append({"system": system, "prompt": prompt, "schema": schema, "model": model,
                           "effort": effort, "purpose": purpose})
        spec = self._lookup(self.responses, purpose)
        if spec is None:
            raise LLMError(f"FakeBackend has no response for purpose {purpose!r}")
        if callable(spec):
            data = spec(system, prompt, schema)
        elif isinstance(spec, list):
            if not spec:
                raise LLMError(f"FakeBackend ran out of responses for {purpose!r}")
            data = spec.pop(0)
        else:
            data = spec
        if isinstance(data, Exception):
            raise data
        in_tok, out_tok = self._lookup(self.usage, purpose) or (0, 0)
        return LLMResult(data=_validated(data, schema), model=model, backend=self.name, input_tokens=in_tok,
                         output_tokens=out_tok)


def make_backend(settings: Any) -> LLMBackend | None:
    """Backend selected by ``settings.discovery.llm_backend`` ("none" -> None)."""
    kind = settings.discovery.llm_backend
    if kind == "none":
        return None
    if kind == "anthropic_api":
        return AnthropicAPIBackend(timeout_s=settings.discovery.llm_timeout_s)
    if kind == "claude_cli":
        return ClaudeCLIBackend(
            cli_path=settings.discovery.claude_cli_path,
            timeout_s=settings.discovery.llm_timeout_s,
            workdir=os.path.join(settings.general.data_dir, "claude-cli-workdir"),
        )
    raise ValueError(f"unknown llm_backend {kind!r}")
