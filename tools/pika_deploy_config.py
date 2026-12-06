"""Load the deployment TOML, including on older bootstrap interpreters."""

import os
from pathlib import Path
import re

try:
    import tomllib
except ImportError:  # Python 3.9 and 3.10
    tomllib = None


class ConfigError(ValueError):
    """Invalid deployment settings or checkout."""


def deployment_environment(document):
    runtime_env = document.get("environment", {})
    if not isinstance(runtime_env, dict) or any(
        not re.fullmatch(r"PIKA_[A-Z0-9_]+", key)
        or key in ("PIKA_HOME", "PIKA_LAUNCHAGENTS_DIR")
        or not isinstance(value, str)
        or any(ord(char) < 32 for char in value)
        for key, value in runtime_env.items()
    ):
        raise ConfigError(
            "[environment] accepts PIKA_* string settings; use the deployment options to select the checkout and LaunchAgents paths"
        )
    if "PIKA_WORK_GENERATION" in runtime_env:
        raise ConfigError("PIKA_WORK_GENERATION must be set by each recovery command")
    return runtime_env


def read_toml(path):
    with path.open("rb") as handle:
        if tomllib is not None:
            return tomllib.load(handle)
        return _DeploymentToml(handle.read().decode("utf-8")).parse()


def runtime_config_path(home):
    """Resolve the environment override or the checkout's default TOML."""
    override = os.environ.get("PIKA_CONFIG")
    if override == "":
        return None
    return home / Path(override).expanduser() if override is not None else home / "deploy/pika.toml"


def load_runtime_environment(home):
    """Fill missing process settings from the private deployment file."""
    path = runtime_config_path(home)
    if path is None:
        return
    try:
        document = read_toml(path)
    except FileNotFoundError:
        return
    for key, value in deployment_environment(document).items():
        os.environ.setdefault(key, value)


class _DeploymentToml:
    """Read the TOML subset used by deployment configuration."""

    _space = re.compile(r"[ \t]*")
    _comment = re.compile(r"#[^\x00-\x08\x0a-\x1f\x7f]*")
    _name = re.compile(r"[A-Za-z0-9_-]+")
    _basic = re.compile(r'"(?:[^"\\\x00-\x08\x0a-\x1f\x7f]|\\(?:[btnfr"\\]|u[0-9a-fA-F]{4}|U[0-9a-fA-F]{8}))*"')
    _literal = re.compile(r"'[^'\x00-\x08\x0a-\x1f\x7f]*'")
    _escape = re.compile(r'\\(?:u[0-9a-fA-F]{4}|U[0-9a-fA-F]{8}|[btnfr"\\])')
    _escapes = dict(zip('btnfr"\\', '\b\t\n\f\r"\\'))
    _boolean = re.compile(r"true|false")
    _decimal = re.compile(r"[+-]?(?:0|[1-9](?:_?[0-9])*)")
    _based_int = re.compile(r"0(?:x[0-9a-fA-F](?:_?[0-9a-fA-F])*|o[0-7](?:_?[0-7])*|b[01](?:_?[01])*)")

    def __init__(self, text):
        self.text = text.replace("\r\n", "\n")
        self.pos = 0

    def _error(self, message):
        line = self.text.count("\n", 0, self.pos) + 1
        raise ValueError(f"{message} on line {line}")

    def _match(self, pattern):
        match = pattern.match(self.text, self.pos)
        if match:
            self.pos = match.end()
            return match[0]
        return None

    def _take(self, token):
        if self.text.startswith(token, self.pos):
            self.pos += len(token)
            return True
        return False

    def _expect(self, token):
        if not self._take(token):
            self._error(f"expected {token!r}")

    def _space_and_comment(self):
        self._match(self._space)
        self._match(self._comment)

    def _skip_lines(self):
        while True:
            self._space_and_comment()
            if not self._take("\n"):
                return

    def _decode_escape(self, match):
        escape = match[0][1:]
        if escape in self._escapes:
            return self._escapes[escape]
        codepoint = int(escape[1:], 16)
        if codepoint > 0x10FFFF or 0xD800 <= codepoint <= 0xDFFF:
            self._error("invalid Unicode escape")
        return chr(codepoint)

    def _string(self):
        if (literal := self._match(self._literal)) is not None:
            return literal[1:-1]
        if (basic := self._match(self._basic)) is not None:
            return self._escape.sub(self._decode_escape, basic[1:-1])
        self._error("expected a quoted string")

    def _key(self):
        self._match(self._space)
        key = self._match(self._name)
        if key is None:
            key = self._string()
        self._match(self._space)
        return key

    def _value(self):
        self._match(self._space)
        if self._take("["):
            values = []
            self._skip_lines()
            while not self._take("]"):
                values.append(self._string())
                self._skip_lines()
                if self._take("]"):
                    break
                self._expect(",")
                self._skip_lines()
            return values
        if (boolean := self._match(self._boolean)) is not None:
            return boolean == "true"
        if (integer := self._match(self._based_int)) is not None:
            return int(integer, 0)
        if (integer := self._match(self._decimal)) is not None:
            return int(integer)
        return self._string()

    def parse(self):
        document = current = {}
        self._skip_lines()
        while self.pos < len(self.text):
            if self._take("["):
                table = self._key()
                self._expect("]")
                if table in document:
                    self._error(f"duplicate table {table!r}")
                current = document[table] = {}
            else:
                key = self._key()
                self._expect("=")
                if key in current:
                    self._error(f"duplicate key {key!r}")
                current[key] = self._value()
            self._space_and_comment()
            if self.pos < len(self.text):
                self._expect("\n")
                self._skip_lines()
        return document
