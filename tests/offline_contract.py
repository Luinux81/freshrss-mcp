#!/usr/bin/env python3
"""Contrato offline del servidor, solo con las dependencias de ejecución (sin pytest) y FreshRSS simulado.

Uso: python -I -B tests/offline_contract.py [raíz del repo a probar]

No lee ningún .env (load_dotenv queda anulado), no abre puertos y no sale a la red.
"""
import contextlib
import importlib.util
import io
import json
import logging
import os
import runpy
import secrets
import subprocess
import sys
import time
import unittest
from pathlib import Path
from unittest import mock
from urllib.parse import parse_qs

REPO = Path(sys.argv.pop(1) if len(sys.argv) > 1 else Path(__file__).parents[1]).resolve()
sys.path.insert(0, str(REPO / "src"))

import dotenv  # noqa: E402

dotenv.load_dotenv = lambda *args, **kwargs: False
for variable in list(os.environ):
    if variable.startswith("FRESHRSS_") or variable in ("LOG_LEVEL", "DOCKER_CONTAINER"):
        del os.environ[variable]

import httpx  # noqa: E402
import uvicorn  # noqa: E402
from starlette.testclient import TestClient  # noqa: E402

from freshrss_mcp import server  # noqa: E402

assert Path(server.__file__).resolve().is_relative_to(REPO), server.__file__

INSTANCE = "https://freshrss.example.test"
FAKE_VALUES = [secrets.token_hex(16) for _ in range(3)]  # ficticios y distintos en cada ejecución
API_VALUE, AUTH_VALUE, EDIT_VALUE = FAKE_VALUES
CREDENTIALS = {
    "FRESHRSS_URL": INSTANCE,
    "FRESHRSS_EMAIL": "reader@example.test",
    "FRESHRSS_API_PASSWORD": API_VALUE,
}
READ, STARRED = "user/-/state/com.google/read", "user/-/state/com.google/starred"
EDIT = "reader/api/0/edit-tag"
SUBSCRIPTION = "reader/api/0/subscription/edit"

# herramienta -> (argumentos, endpoint que debe llamar, campos que debe enviar)
TOOLS = {
    "freshrss_authenticate": (None, "accounts/ClientLogin", {}),
    "freshrss_list_folders": (None, "reader/api/0/tag/list", {}),
    "freshrss_list_subscriptions": (None, "reader/api/0/subscription/list", {}),
    "freshrss_get_unread_count": (None, "reader/api/0/unread-count", {}),
    "freshrss_get_articles": ({"folder": "Tech", "count": 2}, "reader/api/0/stream/contents/", {}),
    "freshrss_mark_read": ({"article_ids": ["a", "b"]}, EDIT, {"a": [READ], "i": ["a", "b"]}),
    "freshrss_mark_unread": ({"article_ids": ["a"]}, EDIT, {"r": [READ], "i": ["a"]}),
    "freshrss_star_article": ({"article_ids": ["a"]}, EDIT, {"a": [STARRED]}),
    "freshrss_unstar_article": ({"article_ids": ["a"]}, EDIT, {"r": [STARRED]}),
    "freshrss_add_label": ({"article_ids": ["a"], "label": "L"}, EDIT, {"a": ["user/-/label/L"]}),
    "freshrss_remove_label": ({"article_ids": ["a"], "label": "L"}, EDIT, {"r": ["user/-/label/L"]}),
    "freshrss_subscribe": (
        {"feed_url": "https://feed.example.test/rss", "folder": "Tech"},
        SUBSCRIPTION,
        {"ac": ["subscribe"], "s": ["feed/https://feed.example.test/rss"], "a": ["user/-/label/Tech"]},
    ),
    "freshrss_unsubscribe": (
        {"feed_url": "https://feed.example.test/rss"},
        SUBSCRIPTION,
        {"ac": ["unsubscribe"], "s": ["feed/https://feed.example.test/rss"]},
    ),
}

BODIES = {
    "reader/api/0/tag/list": {"tags": [{"id": "user/-/label/Tech"}, {"id": STARRED}]},
    "reader/api/0/subscription/list": {"subscriptions": [{"id": "feed/1", "title": "Feed"}]},
    "reader/api/0/unread-count": {"unreadcounts": [{"id": "feed/1", "count": 3}]},
}


def fake_freshrss(requests):
    def handle(request):
        endpoint = request.url.path.split("/api/greader.php/", 1)[1]
        requests.append((request.url.host, endpoint, parse_qs(request.content.decode())))
        if endpoint == "accounts/ClientLogin":
            return httpx.Response(200, text=f"Auth={AUTH_VALUE}")
        if endpoint == "reader/api/0/token":
            return httpx.Response(200, text=EDIT_VALUE)
        if endpoint.startswith("reader/api/0/stream/contents/"):
            return httpx.Response(200, json={"items": [{"id": "a", "published": 0, "categories": [READ]}]})
        if endpoint in BODIES:
            return httpx.Response(200, json=BODIES[endpoint])
        return httpx.Response(200, text="OK")

    return handle


class HttpContractTest(unittest.TestCase):
    """Las 13 herramientas a través de /mcp, con la aplicación ASGI real en memoria."""

    def setUp(self):
        self.requests = []
        original = httpx.AsyncClient
        handler = fake_freshrss(self.requests)
        for patch in (
            mock.patch.dict(os.environ, CREDENTIALS),
            mock.patch.object(server, "client", None),
            mock.patch.object(httpx, "AsyncClient",
                              lambda **kwargs: original(transport=httpx.MockTransport(handler), **kwargs)),
        ):
            patch.start()
            self.addCleanup(patch.stop)
        server.mcp._session_manager = None  # cada gestor de sesiones solo puede arrancar una vez

    def open(self, host="localhost:8000"):
        client = TestClient(server.mcp.streamable_http_app(), base_url=f"http://{host}")
        client.__enter__()
        self.addCleanup(client.__exit__, None, None, None)
        return client

    def post(self, client, payload, session=None):
        headers = {"Accept": "application/json, text/event-stream"}
        if session:
            headers["mcp-session-id"] = session
        return client.post("/mcp", json={"jsonrpc": "2.0", **payload}, headers=headers)

    def message(self, response):
        if response.headers["content-type"].startswith("application/json"):
            return response.json()
        data = [line[5:].strip() for line in response.text.splitlines() if line.startswith("data:")]
        return json.loads(data[-1])

    def initialize(self, client):
        return self.post(client, {"id": 1, "method": "initialize", "params": {
            "protocolVersion": "2025-06-18", "capabilities": {},
            "clientInfo": {"name": "offline-test", "version": "0"}}})

    def session(self):
        client = self.open()
        response = self.initialize(client)
        self.assertEqual(response.status_code, 200, response.text)
        session = response.headers["mcp-session-id"]
        self.post(client, {"method": "notifications/initialized"}, session)
        return client, session

    def test_exactly_the_13_tools_and_no_credentials_in_their_schemas(self):
        client, session = self.session()
        response = self.post(client, {"id": 2, "method": "tools/list"}, session)
        tools = self.message(response)["result"]["tools"]
        self.assertEqual(sorted(tool["name"] for tool in tools), sorted(TOOLS))
        self.assertEqual(len(tools), 13)
        for tool in tools:
            text = json.dumps(tool["inputSchema"])
            for name in ("base_url", "email", "api_password"):
                self.assertNotIn(f'"{name}"', text, tool["name"])

    def test_every_tool_calls_the_expected_endpoint_and_hides_secrets(self):
        client, session = self.session()
        for number, (name, (arguments, endpoint, fields)) in enumerate(TOOLS.items(), 10):
            with self.subTest(name):
                before = len(self.requests)
                call = {"name": name, "arguments": {} if arguments is None else {"params": arguments}}
                response = self.post(client, {"id": number, "method": "tools/call", "params": call}, session)
                result = self.message(response)["result"]
                self.assertFalse(result.get("isError", False), result)
                output = json.loads(result["content"][0]["text"])
                self.assertIs(output["success"], True, output)
                for value in FAKE_VALUES:
                    self.assertNotIn(value, response.text)
                made = self.requests[before:]
                self.assertEqual({host for host, _, _ in made} - {"freshrss.example.test"}, set())
                matching = [form for _, path, form in made if path.startswith(endpoint)]
                self.assertEqual(len(matching), 1, [path for _, path, _ in made])
                for key, value in fields.items():
                    self.assertEqual(matching[0].get(key), value, key)

    def test_only_mcp_is_served(self):
        client = self.open()
        for path in ("/", "/health", "/sse", "/ws"):
            self.assertEqual(client.get(path).status_code, 404, path)

    def test_a_loopback_host_header_is_accepted(self):
        self.assertEqual(self.initialize(self.open("127.0.0.1:8000")).status_code, 200)

    def test_characterisation_another_host_header_is_refused_even_in_docker(self):
        # No es una petición de cambio: el SDK protege contra DNS rebinding y abrirlo es una decisión.
        with mock.patch.dict(os.environ, {"DOCKER_CONTAINER": "true"}):
            self.assertEqual(self.initialize(self.open("freshrss-mcp:8000")).status_code, 421)


class StartupTest(unittest.TestCase):
    def run_main(self, arguments=("--http",), **environment):
        """Ejecuta main() sin arrancar nada y devuelve (llamada a uvicorn, nivel raíz, stdout, run)."""
        seen = {}

        def fake_uvicorn(app, **kwargs):
            seen.update(kwargs, app=app, root_level=logging.getLogger().level)

        root = logging.getLogger()
        self.addCleanup(root.setLevel, root.level)
        output = io.StringIO()
        with mock.patch.dict(os.environ, environment), \
                mock.patch.object(sys, "argv", ["freshrss-mcp", *arguments]), \
                mock.patch.object(uvicorn, "run", fake_uvicorn), \
                mock.patch.object(server.mcp, "run") as run, \
                contextlib.redirect_stdout(output), contextlib.redirect_stderr(io.StringIO()):
            server.main()
        return seen, output.getvalue(), run

    def test_every_log_level_value_lets_the_http_server_start(self):
        for value in ("", "  ", "warn", "WARN", "fatal", "notset", "verbose", "basic_format", "debug", "INFO",
                      "warning", "error", "critical", "trace"):
            with self.subTest(value=value):
                seen, _, _ = self.run_main(LOG_LEVEL=value)
                seen.pop("root_level")
                uvicorn.Config(seen.pop("app"), **seen)  # valida el nivel; no abre ningún puerto

    def test_recognised_log_levels_are_applied(self):
        for value, level in (("debug", logging.DEBUG), ("WARNING", logging.WARNING), ("warn", logging.WARNING),
                             ("error", logging.ERROR), ("critical", logging.CRITICAL), ("info", logging.INFO),
                             ("trace", logging.DEBUG)):
            with self.subTest(value=value):
                seen, _, _ = self.run_main(LOG_LEVEL=value)
                self.assertEqual(seen["root_level"], level)

    def test_trace_is_passed_to_uvicorn(self):
        seen, _, _ = self.run_main(LOG_LEVEL="TRACE")
        self.assertEqual(seen["log_level"], "trace")

    def test_docker_container_selects_the_listening_address(self):
        for value, host in ((None, "localhost"), ("true", "0.0.0.0"), ("TRUE", "0.0.0.0"), ("false", "localhost"),
                            ("1", "localhost"), ("yes", "localhost"), ("", "localhost")):
            with self.subTest(value=value):
                seen, _, _ = self.run_main(**({} if value is None else {"DOCKER_CONTAINER": value}))
                self.assertEqual((seen["host"], seen["port"]), (host, 8000))

    def test_stdio_writes_nothing_but_the_protocol_to_stdout(self):
        for arguments in ((), ("--stdio",)):
            with self.subTest(arguments=arguments):
                _, output, run = self.run_main(arguments)
                run.assert_called_once_with(transport="stdio")
                self.assertEqual(output, "")


class FakeProcess:
    def __init__(self, returncode, ignores_terminate=False, interrupts_wait=False):
        self.returncode = returncode
        self.ignores_terminate = ignores_terminate
        self.interrupts_wait = interrupts_wait
        self.terminated = False
        self.calls = []

    def poll(self):
        return self.returncode

    def terminate(self):
        self.calls.append("terminate")
        self.terminated = True
        if not self.ignores_terminate:
            self.returncode = 0

    def kill(self):
        self.calls.append("kill")
        self.returncode = -9

    def wait(self, timeout=None):
        self.calls.append(f"wait({timeout})")
        if self.interrupts_wait and timeout is not None:
            raise KeyboardInterrupt
        if self.returncode is None:
            raise subprocess.TimeoutExpired("freshrss-mcp", timeout)
        return self.returncode

    def communicate(self, timeout=None):
        return None, None


class BrokenStream(io.StringIO):
    """Stdout que se rompe a partir de la escritura número `after` y ya no vuelve."""

    def __init__(self, after=None):
        super().__init__()
        self.after = after
        self.writes = 0

    def write(self, text):
        self.writes += 1
        if self.after is not None and self.writes > self.after:
            raise BrokenPipeError
        return super().write(text)


class DemoTest(unittest.TestCase):
    def run_demo(self, answer=None, returncode=None, process=None, output=None):
        spec = importlib.util.spec_from_file_location("demo_http", REPO / "demo_http.py")
        demo = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(demo)
        process = process or FakeProcess(returncode)
        output = output or io.StringIO()
        raised = None
        self.result = None
        with mock.patch.object(demo.subprocess, "Popen", return_value=process) as popen, \
                mock.patch.object(demo.time, "sleep"), \
                mock.patch("builtins.input", side_effect=answer, return_value="") as asked, \
                contextlib.redirect_stdout(output):
            try:
                self.result = demo.demo_http_server()
            except BaseException as error:  # EOFError y KeyboardInterrupt incluidos
                raised = error
        return process, popen, asked, output.getvalue(), raised

    def test_a_normal_session_returns_zero(self):
        for answer in (None, KeyboardInterrupt, EOFError):
            with self.subTest(answer=answer):
                self.run_demo(answer=answer)
                self.assertEqual(self.result, 0)

    def test_an_early_exit_returns_non_zero_even_if_the_server_exited_with_zero(self):
        for returncode in (0, 1, -15):
            with self.subTest(returncode=returncode):
                self.run_demo(returncode=returncode)
                self.assertEqual(self.result, 1)

    def test_the_script_exits_with_that_code(self):
        with mock.patch.object(subprocess, "Popen", return_value=FakeProcess(1)), \
                mock.patch.object(time, "sleep"), contextlib.redirect_stdout(io.StringIO()), \
                self.assertRaises(SystemExit) as exit_:
            runpy.run_path(str(REPO / "demo_http.py"), run_name="__main__")
        self.assertEqual(exit_.exception.code, 1)

    def test_a_server_that_dies_while_waiting_returns_non_zero(self):
        process = FakeProcess(None)

        def die():
            process.returncode = 3
            return ""

        self.run_demo(process=process, answer=die)
        self.assertEqual(self.result, 1)

    def test_ctrl_c_that_also_reached_the_server_is_not_a_failure(self):
        process = FakeProcess(None)

        def interrupt():
            process.returncode = -2
            raise KeyboardInterrupt

        self.run_demo(process=process, answer=interrupt)
        self.assertEqual(self.result, 0)

    def test_a_live_process_is_not_announced_as_running_or_ready(self):
        output = self.run_demo()[3]
        self.assertIn("availability has not been checked", output)
        self.assertNotRegex(output.lower(), r"\b(running|ready)\b|server started")

    def test_the_server_is_stopped_wherever_stdout_breaks(self):
        counter = BrokenStream()
        self.run_demo(output=counter)
        self.assertGreater(counter.writes, 20)
        for after in range(counter.writes):
            with self.subTest(after=after):
                process, popen, _, _, raised = self.run_demo(output=BrokenStream(after))
                if popen.called:
                    self.assertIsNotNone(process.returncode)
                    self.assertTrue(process.terminated)
                # Si falló antes de terminar, no puede parecer un éxito.
                self.assertTrue(isinstance(raised, BrokenPipeError) or self.result == 0, (raised, self.result))

    def test_a_server_that_ignores_terminate_is_killed_and_reaped(self):
        process, _, _, output, raised = self.run_demo(process=FakeProcess(None, ignores_terminate=True))
        self.assertIsNone(raised)
        self.assertEqual(process.calls, ["terminate", "wait(3)", "kill", "wait(None)"])
        self.assertIn("forcefully", output)

    def test_an_interrupted_wait_still_kills_and_reaps(self):
        stubborn = FakeProcess(None, ignores_terminate=True, interrupts_wait=True)
        raised = self.run_demo(process=stubborn)[4]
        self.assertIsInstance(raised, KeyboardInterrupt)
        self.assertEqual(stubborn.calls, ["terminate", "wait(3)", "kill", "wait(None)"])

    def test_announces_13_tools_and_no_websocket(self):
        output = self.run_demo()[3]
        self.assertIn("13 FreshRSS management tools", output)
        self.assertNotRegex(output.lower(), r"websocket|ws://")

    def test_the_server_is_stopped_however_the_wait_ends(self):
        for answer in (None, KeyboardInterrupt, EOFError):
            with self.subTest(answer=answer):
                process, _, _, _, raised = self.run_demo(answer=answer)
                self.assertIsNone(raised)
                self.assertTrue(process.terminated)

    def test_a_server_that_died_is_not_announced_as_running(self):
        _, _, asked, output, _ = self.run_demo(returncode=1)
        self.assertNotIn("RUNNING", output)
        asked.assert_not_called()

    def test_server_output_is_not_left_in_an_unread_pipe(self):
        popen = self.run_demo()[1]
        self.assertNotEqual(popen.call_args.kwargs.get("stdout"), subprocess.PIPE)


class EnvExampleTest(unittest.TestCase):
    """Solo estructura y nombres: los valores no se comparan ni se imprimen."""

    def test_structure_and_names(self):
        names, malformed = [], []
        for number, line in enumerate((REPO / ".env.example").read_text().splitlines(), 1):
            text = line.strip()
            if not text or text.startswith("#"):
                continue
            name, separator, _ = text.partition("=")
            if separator and name.replace("_", "").isalnum() and name == name.upper():
                names.append(name)
            else:
                malformed.append(number)
        self.assertEqual(malformed, [], "líneas que no son NOMBRE=valor")
        self.assertEqual(sorted(names), sorted(CREDENTIALS))


def describe_image():
    """Informativo: si la imagen lleva el mismo código que el que se prueba."""
    packaged = Path("/app/freshrss_mcp")
    if not packaged.is_dir():
        return
    source = REPO / "src" / "freshrss_mcp"
    different = sorted(path.name for path in source.glob("*.py")
                       if not (packaged / path.name).is_file()
                       or (packaged / path.name).read_bytes() != path.read_bytes())
    print(f"info: /app de la imagen frente a {REPO}: {', '.join(different) or 'idéntico'}", file=sys.stderr)


if __name__ == "__main__":
    describe_image()
    unittest.main()
