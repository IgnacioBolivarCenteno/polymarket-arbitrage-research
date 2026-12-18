import json
from types import SimpleNamespace

import pytest

from apab.discovery.llm import (
    AnthropicAPIBackend,
    ClaudeCLIBackend,
    FakeBackend,
    LLMAuthError,
    LLMError,
    LLMRefusal,
    UsageLimitReached,
    extract_json,
    schema_errors,
    strict_schema,
)

SCHEMA = {
    "type": "object",
    "additionalProperties": False,
    "required": ["verdict", "issues"],
    "properties": {
        "verdict": {"type": "string", "enum": ["valid", "invalid"]},
        "issues": {"type": "array", "items": {"type": "string"}, "minItems": 0},
    },
}
GOOD = {"verdict": "valid", "issues": []}


def test_extract_json_variants():
    assert extract_json('{"a": 1}') == {"a": 1}
    assert extract_json('Here you go:\n```json\n{"a": 2}\n```') == {"a": 2}
    assert extract_json('prefix {"a": {"b": 3}} suffix') == {"a": {"b": 3}}
    with pytest.raises(LLMError):
        extract_json("no json here")


def test_schema_errors():
    assert schema_errors(GOOD, SCHEMA) == []
    assert schema_errors({"verdict": "maybe", "issues": []}, SCHEMA)
    assert schema_errors({"verdict": "valid"}, SCHEMA)
    assert schema_errors({"verdict": "valid", "issues": [], "extra": 1}, SCHEMA)
    assert schema_errors({"verdict": "valid", "issues": [1]}, SCHEMA)
    assert schema_errors(True, {"type": "integer"})  # bool is not an integer


def test_strict_schema_strips_only_unsupported_keywords():
    s = strict_schema(SCHEMA)
    assert "minItems" not in s["properties"]["issues"]
    assert s["required"] == ["verdict", "issues"]


# ----------------------------------------------------------------------------- CLI backend


def make_runner(code=0, out="", err="", record=None):
    async def runner(cmd, stdin_text, env):
        if record is not None:
            record.update(cmd=cmd, stdin=stdin_text, env=env)
        return code, out, err

    return runner


async def test_cli_backend_parses_structured_output(monkeypatch):
    monkeypatch.setenv("ANTHROPIC_API_KEY", "sk-should-not-leak")
    monkeypatch.setenv("CLAUDE_CODE_USE_BEDROCK", "1")
    monkeypatch.setenv("CLAUDE_CODE_OAUTH_TOKEN", "subscription-token")
    rec = {}
    payload = {"type": "result", "subtype": "success", "is_error": False, "result": "done",
               "structured_output": GOOD, "total_cost_usd": 0.12,
               "usage": {"input_tokens": 100, "cache_read_input_tokens": 50, "output_tokens": 20}}
    be = ClaudeCLIBackend(runner=make_runner(out=json.dumps(payload), record=rec))
    res = await be.complete_json(system="sys", prompt="the prompt", schema=SCHEMA, model="claude-opus-5-5",
                                 effort="high", purpose="verify")
    assert res.data == GOOD and res.input_tokens == 150 and res.output_tokens == 20
    assert rec["stdin"] == "the prompt"  # long prompts go through stdin, not argv
    env = rec["env"]
    assert "ANTHROPIC_API_KEY" not in env and "CLAUDE_CODE_USE_BEDROCK" not in env  # never bill an API key
    assert env["CLAUDE_CODE_OAUTH_TOKEN"] == "subscription-token"
    cmd = rec["cmd"]
    assert cmd[:2] == ["claude", "-p"] and "--model" in cmd and "--bare" not in cmd  # bare ignores OAuth
    assert cmd[cmd.index("--tools") + 1] == "" and "--strict-mcp-config" in cmd
    assert int(cmd[cmd.index("--max-turns") + 1]) >= 2  # structured output needs an extra turn
    assert cmd[cmd.index("--permission-mode") + 1] == "dontAsk"
    assert res.cost_usd == 0.0  # subscription usage is not billed per token


async def test_cli_backend_falls_back_to_result_text():
    payload = {"type": "result", "is_error": False, "result": "```json\n" + json.dumps(GOOD) + "\n```"}
    be = ClaudeCLIBackend(runner=make_runner(out=json.dumps(payload)))
    res = await be.complete_json(system="s", prompt="p", schema=SCHEMA, model="m", effort="", purpose="x")
    assert res.data == GOOD


@pytest.mark.parametrize(
    "message,exc",
    [
        ("You've hit your session limit · resets 3:45pm", UsageLimitReached),
        ("You've hit your weekly limit · resets Mon 12:00am", UsageLimitReached),
        ("Usage limit reached · wrapping up", UsageLimitReached),
        ("You've hit your monthly spend limit", UsageLimitReached),
        ("Server is temporarily limiting requests (not your usage limit)", LLMError),
        ("Failed to authenticate: OAuth token has expired", LLMAuthError),
        ("Not logged in · Please run /login", LLMAuthError),
        ("Credit balance is too low", LLMAuthError),
    ],
)
async def test_cli_backend_classifies_documented_errors(message, exc):
    payload = {"type": "result", "subtype": "success", "is_error": True, "result": message}
    be = ClaudeCLIBackend(runner=make_runner(code=1, out=json.dumps(payload)))
    with pytest.raises(exc) as info:
        await be.complete_json(system="s", prompt="p", schema=SCHEMA, model="m", effort="", purpose="x")
    assert type(info.value) is exc


async def test_cli_backend_error_subtypes_and_unsafe_models():
    payload = {"type": "result", "subtype": "error_max_turns", "is_error": False, "result": ""}
    be = ClaudeCLIBackend(runner=make_runner(out=json.dumps(payload)))
    with pytest.raises(LLMError, match="error_max_turns"):
        await be.complete_json(system="s", prompt="p", schema=SCHEMA, model="m", effort="", purpose="x")
    for model in ("fable", "best", "claude-fable-5-1"):
        with pytest.raises(LLMError, match="usage credits"):
            await be.complete_json(system="s", prompt="p", schema=SCHEMA, model=model, effort="", purpose="x")


async def test_cli_auth_status():
    be = ClaudeCLIBackend(runner=make_runner(out='{"loggedIn": true, "authMethod": "oauth_token"}'))
    assert (await be.auth_status())["authMethod"] == "oauth_token"
    be = ClaudeCLIBackend(runner=make_runner(code=1, out='{"loggedIn": false, "authMethod": "none"}'))
    with pytest.raises(LLMAuthError):
        await be.auth_status()


async def test_cli_backend_usage_limit_and_errors():
    be = ClaudeCLIBackend(runner=make_runner(code=1, err="Claude usage limit reached. Your limit will reset at 5pm"))
    with pytest.raises(UsageLimitReached):
        await be.complete_json(system="s", prompt="p", schema=SCHEMA, model="m", effort="", purpose="x")
    be = ClaudeCLIBackend(runner=make_runner(code=1, err="something else broke"))
    with pytest.raises(LLMError):
        await be.complete_json(system="s", prompt="p", schema=SCHEMA, model="m", effort="", purpose="x")
    bad = {"type": "result", "is_error": False, "result": json.dumps({"verdict": "nope", "issues": []})}
    be = ClaudeCLIBackend(runner=make_runner(out=json.dumps(bad)))
    with pytest.raises(LLMError, match="schema"):
        await be.complete_json(system="s", prompt="p", schema=SCHEMA, model="m", effort="", purpose="x")


async def test_cli_backend_missing_binary():
    async def runner(cmd, stdin_text, env):
        raise FileNotFoundError(cmd[0])

    be = ClaudeCLIBackend(cli_path="/nope/claude", runner=runner)
    with pytest.raises(LLMError, match="not found"):
        await be.complete_json(system="s", prompt="p", schema=SCHEMA, model="m", effort="", purpose="x")


# ----------------------------------------------------------------------------- API backend


class FakeStream:
    def __init__(self, message):
        self.message = message

    async def __aenter__(self):
        return self

    async def __aexit__(self, *exc):
        return False

    async def get_final_message(self):
        return self.message


class FakeMessages:
    def __init__(self, message):
        self.message = message
        self.kwargs = None

    def stream(self, **kwargs):
        self.kwargs = kwargs
        return FakeStream(self.message)


def fake_client(message):
    msgs = FakeMessages(message)
    return SimpleNamespace(beta=SimpleNamespace(messages=msgs)), msgs


def message(text=None, stop="end_turn", model="claude-opus-5-5"):
    content = [SimpleNamespace(type="thinking", thinking="")]
    if text is not None:
        content.append(SimpleNamespace(type="text", text=text))
    usage = SimpleNamespace(input_tokens=1000, cache_read_input_tokens=0, cache_creation_input_tokens=0,
                            output_tokens=200)
    return SimpleNamespace(content=content, stop_reason=stop, usage=usage, model=model,
                           stop_details=SimpleNamespace(category="cyber"))


async def test_api_backend_request_shape_and_cost():
    client, msgs = fake_client(message(json.dumps(GOOD)))
    be = AnthropicAPIBackend(client=client)
    res = await be.complete_json(system="sys", prompt="p", schema=SCHEMA, model="claude-opus-5-5",
                                 effort="high", purpose="verify")
    assert res.data == GOOD
    assert res.cost_usd == pytest.approx((1000 * 4 + 200 * 20) / 1e6)
    kw = msgs.kwargs
    assert kw["fallbacks"] == "default" and kw["betas"] == ["server-side-fallback-2026-07-01"]
    assert kw["output_config"]["effort"] == "high"
    assert "minItems" not in json.dumps(kw["output_config"]["format"]["schema"])
    assert kw["system"][0]["cache_control"] == {"type": "ephemeral"}
    assert "thinking" not in kw  # Opus 5.5: adaptive thinking is the default; never disable it


async def test_api_backend_refusal_and_truncation():
    client, _ = fake_client(message(None, stop="refusal"))
    with pytest.raises(LLMRefusal):
        await AnthropicAPIBackend(client=client).complete_json(
            system="s", prompt="p", schema=SCHEMA, model="claude-opus-5-5", effort="high", purpose="x")
    client, _ = fake_client(message('{"verdict": "val', stop="max_tokens"))
    with pytest.raises(LLMError, match="truncated"):
        await AnthropicAPIBackend(client=client).complete_json(
            system="s", prompt="p", schema=SCHEMA, model="claude-opus-5-5", effort="high", purpose="x")


async def test_api_backend_no_fallbacks_for_unknown_models():
    client, msgs = fake_client(message(json.dumps(GOOD), model="some-other-model"))
    await AnthropicAPIBackend(client=client).complete_json(
        system="s", prompt="p", schema=SCHEMA, model="some-other-model", effort="high", purpose="x")
    assert "fallbacks" not in msgs.kwargs and "betas" not in msgs.kwargs


async def test_fake_backend_scripts_and_records():
    fb = FakeBackend(responses={"verify": [GOOD, {"verdict": "invalid", "issues": ["x"]}]})
    r1 = await fb.complete_json(system="s", prompt="p", schema=SCHEMA, model="m", effort="e", purpose="verify")
    r2 = await fb.complete_json(system="s", prompt="p", schema=SCHEMA, model="m", effort="e", purpose="verify")
    assert r1.data["verdict"] == "valid" and r2.data["verdict"] == "invalid" and len(fb.calls) == 2
    with pytest.raises(LLMError):
        await fb.complete_json(system="s", prompt="p", schema=SCHEMA, model="m", effort="e", purpose="verify")
