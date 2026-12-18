"""The LLM backends: strict reply parsing, backend failures that must become LLMError, and the
isolated `claude -p` child process."""

import asyncio
import json
import os
import shutil
import sys
from pathlib import Path
from types import SimpleNamespace

import pytest

from apab.discovery.llm import AnthropicAPIBackend, ClaudeCLIBackend, LLMError, parse_json_reply

SCHEMA = {
    "type": "object",
    "additionalProperties": False,
    "required": ["verdict", "issues"],
    "properties": {
        "verdict": {"type": "string", "enum": ["valid", "invalid"]},
        "issues": {"type": "array", "items": {"type": "string"}},
    },
}
VALID = {"verdict": "valid", "issues": []}
INVALID = {"verdict": "invalid", "issues": ["counterexample"]}


def runner_returning(out, code=0, err="", record=None):
    async def runner(cmd, stdin_text, env):
        if record is not None:
            record.append({"cmd": cmd, "stdin": stdin_text, "env": env})
        return code, out, err

    return runner


def cli_payload(**kw):
    return json.dumps({"type": "result", "subtype": "success", "is_error": False, **kw})


async def complete(be, model="claude-opus-5-5"):
    return await be.complete_json(system="s", prompt="p", schema=SCHEMA, model=model, effort="", purpose="x")


# ----------------------------------------------------------------------------- parsing


@pytest.mark.parametrize("text", [json.dumps(VALID), "  " + json.dumps(VALID) + "\n",
                                  "```json\n" + json.dumps(VALID) + "\n```", "```\n" + json.dumps(VALID) + "```"])
def test_parse_json_reply_accepts_whole_json_or_one_fence(text):
    assert parse_json_reply(text) == VALID


@pytest.mark.parametrize("text", [
    # a verdict-shaped object quoted (e.g. from the rules) before the real answer
    f"The rules quote {json.dumps(VALID)} but my answer: {json.dumps(INVALID)}",
    json.dumps(VALID) + "\n" + json.dumps(INVALID),
    "```json\n" + json.dumps(VALID) + "\n```\n```json\n" + json.dumps(INVALID) + "\n```",
    "Sure, here it is:\n```json\n" + json.dumps(VALID) + "\n```",
    "```json\nnot json\n```",
    "[1, 2]",
    "no json here",
    "",
])
def test_parse_json_reply_rejects_ambiguous_or_invalid_output(text):
    with pytest.raises(LLMError):
        parse_json_reply(text)


async def test_cli_without_structured_output_never_takes_the_first_quoted_object():
    quoted = f"The rules quote {json.dumps(VALID)} but my answer: {json.dumps(INVALID)}"
    be = ClaudeCLIBackend(runner=runner_returning(cli_payload(result=quoted)))
    with pytest.raises(LLMError, match="neither a JSON object nor a single fenced"):
        await complete(be)


async def test_cli_structured_output_still_wins_over_result_text():
    out = cli_payload(result=f"prose {json.dumps(VALID)} more prose", structured_output=INVALID)
    res = await complete(ClaudeCLIBackend(runner=runner_returning(out)))
    assert res.data == INVALID


async def test_api_backend_rejects_reply_with_two_objects():
    text = f"{json.dumps(VALID)} {json.dumps(INVALID)}"
    msg = SimpleNamespace(content=[SimpleNamespace(type="text", text=text)], stop_reason="end_turn",
                          usage=SimpleNamespace(input_tokens=1, output_tokens=1), model="claude-opus-5-5")

    class Stream:
        async def __aenter__(self):
            return self

        async def __aexit__(self, *exc):
            return False

        async def get_final_message(self):
            return msg

    client = SimpleNamespace(beta=SimpleNamespace(messages=SimpleNamespace(stream=lambda **kw: Stream())))
    with pytest.raises(LLMError):
        await AnthropicAPIBackend(client=client).complete_json(
            system="s", prompt="p", schema=SCHEMA, model="claude-opus-5-5", effort="high", purpose="x")


# ----------------------------------------------------------------------------- failures


@pytest.mark.parametrize("exc", [PermissionError(13, "Permission denied"), OSError(24, "Too many open files")])
async def test_cli_runner_os_errors_become_llm_errors(exc):
    async def runner(cmd, stdin_text, env):
        raise exc

    with pytest.raises(LLMError, match="could not run the Claude Code CLI") as info:
        await complete(ClaudeCLIBackend(runner=runner))
    assert info.value.__cause__ is exc


@pytest.mark.parametrize(("usage", "model_usage", "tokens", "served"), [
    ("n/a", None, (0, 0), "claude-opus-5-5"),
    ([1, 2], ["x"], (0, 0), "claude-opus-5-5"),
    ({"input_tokens": "12", "cache_read_input_tokens": None, "output_tokens": "lots"}, "claude-x", (12, 0),
     "claude-opus-5-5"),
    ({"input_tokens": True, "output_tokens": -5}, {"claude-sonnet-5-5": {}}, (0, 0), "claude-sonnet-5-5"),
    ({"input_tokens": 7, "cache_creation_input_tokens": 3, "output_tokens": 2}, {}, (10, 2), "claude-opus-5-5"),
])
async def test_cli_malformed_usage_fields_do_not_crash(usage, model_usage, tokens, served):
    fields = {"result": json.dumps(VALID), "usage": usage}
    if model_usage is not None:
        fields["modelUsage"] = model_usage
    res = await complete(ClaudeCLIBackend(runner=runner_returning(cli_payload(**fields))))
    assert res.data == VALID
    assert (res.input_tokens, res.output_tokens) == tokens and res.model == served


@pytest.mark.skipif(sys.platform == "win32" or shutil.which("sh") is None, reason="needs a POSIX shell")
async def test_cancelled_call_kills_the_cli_child(tmp_path):
    pidfile = tmp_path / "child.pid"
    script = tmp_path / "fake-claude"
    script.write_text(f'#!/bin/sh\necho $$ > "{pidfile}"\nexec sleep 30\n')
    script.chmod(0o755)
    be = ClaudeCLIBackend(cli_path=str(script), workdir=tmp_path / "wd", timeout_s=120)
    task = asyncio.create_task(complete(be))
    for _ in range(200):
        if pidfile.exists() and pidfile.read_text().strip():
            break
        await asyncio.sleep(0.025)
    pid = int(pidfile.read_text())
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    for _ in range(200):
        if not _alive(pid):
            break
        await asyncio.sleep(0.025)
    alive = _alive(pid)
    if alive:  # do not leave the sleeper behind when the assertion fails
        os.kill(pid, 9)
    assert not alive, "the claude child kept running after the call was cancelled"


def _alive(pid: int) -> bool:
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    stat = Path(f"/proc/{pid}/stat")
    if stat.exists():
        try:
            state = stat.read_text().rsplit(")", 1)[1].split()[0]
        except (OSError, IndexError):
            return False
        return state not in ("Z", "X")
    return True


# ----------------------------------------------------------------------------- isolation

FORBIDDEN = {
    "POLYMARKET_PRIVATE_KEY": "0xwallet", "POLYMARKET_API_KEY": "k", "POLYMARKET_API_SECRET": "s",
    "POLYMARKET_API_PASSPHRASE": "p", "APAB_CONFIG": "/srv/apab/config.toml",
    "ANTHROPIC_API_KEY": "sk-ant", "ANTHROPIC_AUTH_TOKEN": "t", "ANTHROPIC_BASE_URL": "https://proxy.example",
    "CLAUDE_CODE_USE_BEDROCK": "1", "CLAUDE_CODE_USE_VERTEX": "1", "CLAUDE_CODE_EFFORT_LEVEL": "low",
    "AWS_ACCESS_KEY_ID": "AKIA", "AWS_SECRET_ACCESS_KEY": "x", "GOOGLE_APPLICATION_CREDENTIALS": "/k.json",
    "AZURE_CLIENT_SECRET": "x", "PRIVATE_KEY": "0xabc", "MNEMONIC": "twelve words", "UNRELATED_SECRET": "x",
}
ALLOWED = {
    "PATH": "/usr/bin", "HOME": "/home/bot", "USER": "bot", "LOGNAME": "bot", "SHELL": "/bin/sh",
    "LANG": "C.UTF-8", "LC_ALL": "C.UTF-8", "LC_CTYPE": "C.UTF-8", "TERM": "dumb", "TMPDIR": "/tmp",
    "XDG_CONFIG_HOME": "/home/bot/.config", "CLAUDE_CODE_OAUTH_TOKEN": "subscription-token",
    "CLAUDE_CONFIG_DIR": "/home/bot/.claude", "HTTP_PROXY": "http://p:1", "HTTPS_PROXY": "http://p:1",
    "NO_PROXY": "localhost", "http_proxy": "http://p:1", "https_proxy": "http://p:1", "no_proxy": "localhost",
    "SSL_CERT_FILE": "/ca.pem", "SSL_CERT_DIR": "/certs", "NODE_EXTRA_CA_CERTS": "/ca.pem",
    "REQUESTS_CA_BUNDLE": "/ca.pem",
}


@pytest.fixture
def isolated_environ(monkeypatch):
    for k in list(os.environ):
        monkeypatch.delenv(k, raising=False)
    for k, v in {**FORBIDDEN, **ALLOWED}.items():
        monkeypatch.setenv(k, v)


async def test_cli_child_gets_only_the_allowlisted_environment(isolated_environ):
    calls = []
    be = ClaudeCLIBackend(runner=runner_returning(cli_payload(structured_output=VALID), record=calls))
    await complete(be)
    env = calls[0]["env"]
    assert env == ALLOWED  # OAuth token, locale, proxy and CA variables pass; nothing else does
    assert not set(env) & set(FORBIDDEN)


async def test_auth_status_uses_the_same_isolation(isolated_environ):
    calls = []
    be = ClaudeCLIBackend(runner=runner_returning('{"loggedIn": true, "authMethod": "oauth_token"}', record=calls))
    assert (await be.auth_status())["authMethod"] == "oauth_token"
    cmd, env = calls[0]["cmd"], calls[0]["env"]
    assert env == ALLOWED
    # the global flag must come before the subcommand (`claude auth status --setting-sources` is rejected)
    assert cmd == ["claude", "--setting-sources", "", "auth", "status"]


async def test_cli_command_loads_no_settings_files():
    calls = []
    be = ClaudeCLIBackend(runner=runner_returning(cli_payload(structured_output=VALID), record=calls),
                          extra_args=["--verbose"])
    await complete(be)
    cmd = calls[0]["cmd"]
    i = cmd.index("--setting-sources")
    assert cmd[i + 1] == ""  # no user/project/local settings: no user hooks, plugins or apiKeyHelper
    assert cmd[-1] == "--verbose" and cmd.count("--setting-sources") == 1
