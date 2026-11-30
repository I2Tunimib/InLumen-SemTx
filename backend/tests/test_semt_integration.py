"""Exercise generated SemT packages through the deployment artifact contract."""

import asyncio
import hashlib
import json
import os
import subprocess
import sys
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from unittest.mock import patch

import pytest

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "backend"))

from export.deployment_agents import generate_dockerfiles_with_agent
from export.deployment_artifacts import _ARGO_PORT_RUNNER, build_deployment_bundle_files
from inlumen.contracts.artifact_runtime import CONTRACT_ID, prepare_node_environment, stage_bound_artifacts, validate_result
from inlumen.contracts.pipeline_graph_validation import validate_pipeline_graph
from plugins.runtime import plugin_main_source, plugin_runtime_spec
from plugins.store import get_installed_manifest

PLUGIN_ID = "i2t.semt"
TOKEN = "integration-fixture-token"
CITIES = b"City,Country\nMilan,Italy\nOslo,Norway\n"
OPERATIONS = ("setup", "modification", "reconciliation", "extension", "export")


def plugin_step(operation):
    return {
        "label": operation.capitalize(),
        "type": "task",
        "template_label": f"plugin:{PLUGIN_ID}",
        "ports": {
            "inputs": [{"id": "table-in", "name": "table", "type": "any"}],
            "outputs": [{"id": "table-out", "name": "table", "type": "json"}],
        },
        "param": {"operation": operation},
    }


class SemTFixture(BaseHTTPRequestHandler):
    def log_message(self, *_args):
        pass

    def do_GET(self):
        self.send_response(200 if self.path == "/api/config" else 404)
        self.send_header("Content-Length", "0")
        self.end_headers()

    def do_POST(self):
        payload = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
        self.server.requests.append((self.path, payload))
        if self.headers.get("Authorization") != f"Bearer {TOKEN}":
            self.send_error(401, "Invalid fixture token")
            return
        if self.path == "/api/modifiers/regexpModifier":
            assert payload["selectedColumns"] == ["City"]
            assert payload["items"]["City"] == {"r0": ["Milan"], "r1": ["Oslo"]}
            response = {"columns": {"City": {"cells": {"r0": {"label": "Milano"}}}}}
        elif self.path == "/api/reconcilers/inTableLinker":
            assert payload["items"][1] == {"id": "r0$City", "label": "Milano"}
            response = {
                "0": {"id": "City", "metadata": [{"type": "entity"}]},
                "1": {"id": "r0$City", "metadata": [{"id": "wd:Q490", "match": True}]},
                "2": {"id": "r1$City", "metadata": [{"id": "wd:Q585", "match": True}]},
            }
        elif self.path == "/api/extenders/reconciledColumnExt":
            assert payload["property"] == ["P17"]
            assert payload["items"]["City"] == {"r0": "wd:Q490", "r1": "wd:Q585"}
            response = {"columns": {"Country (Wikidata)": {"cells": {
                "r0": {"label": "Italy", "metadata": [{"id": "wd:Q38"}]},
                "r1": {"label": "Norway", "metadata": [{"id": "wd:Q20"}]},
            }}}}
        else:
            self.send_error(404)
            return
        content = json.dumps(response).encode()
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(content)))
        self.end_headers()
        self.wfile.write(content)


@pytest.fixture
def semt_server(monkeypatch):
    with ThreadingHTTPServer(("127.0.0.1", 0), SemTFixture) as server:
        server.requests = []
        monkeypatch.setenv("INLUMEN_SEMT_API_URL", f"http://127.0.0.1:{server.server_port}/api")
        worker = threading.Thread(target=server.serve_forever, daemon=True)
        worker.start()
        try:
            yield server
        finally:
            server.shutdown()
            worker.join()


def make_graph():
    nodes = [{
        "id": "source", "data": {
            "type": "source", "label": "Cities", "template_label": "File",
            "ports": {"inputs": [], "outputs": [{"id": "data", "name": "data", "type": "table"}]},
        },
    }]
    settings = {
        "modification": {"service_id": "regexpModifier", "column_name": "City"},
        "reconciliation": {"service_id": "inTableLinker", "column_name": "City"},
        "extension": {
            "service_id": "reconciledColumnExt", "column_name": "City",
            "service_parameters": '{"property": ["P17"]}',
        },
    }
    for name in OPERATIONS:
        data = plugin_step(name)
        if name in settings:
            data["param"].update(settings[name], semt_token=TOKEN)
            data["secret_params"] = ["semt_token"]
        nodes.append({"id": name, "data": data})
    nodes.append({
        "id": "summary",
        "data": {
            "type": "task", "label": "Ordinary Python task", "template_label": "Custom Logic",
            "ports": {
                "inputs": [{"id": "input", "name": "input", "type": "json"}],
                "outputs": [{"id": "output", "name": "output", "type": "json"}],
            },
            "files": [
                {"filename": "main.py", "role": "code", "bucket": "fixtures"},
                {"filename": "inlumen.task.json", "role": "code", "bucket": "fixtures"},
            ],
        },
    })
    nodes.append({"id": "result", "data": {
        "type": "destination", "label": "Result", "template_label": "File",
        "ports": {"inputs": [{"id": "data", "name": "data", "type": "json"}], "outputs": []},
        "param": {"filename": "summary.json"},
    }})
    edges = [
        {"id": "initial", "source": "source", "sourceHandle": "data", "target": "setup", "targetHandle": "table-in"},
        *[
            {"id": f"{upstream}-{downstream}", "source": upstream, "sourceHandle": "table-out",
             "target": downstream, "targetHandle": "table-in"}
            for upstream, downstream in zip(OPERATIONS, OPERATIONS[1:])
        ],
        {"id": "final", "source": "export", "sourceHandle": "table-out", "target": "summary", "targetHandle": "input"},
        {"id": "result-edge", "source": "summary", "sourceHandle": "output", "target": "result", "targetHandle": "data"},
    ]
    return {"nodes": nodes, "edges": edges}


SUMMARY_CODE = b"""import json
import os
from pathlib import Path

entry, = json.loads(Path(os.environ['INLUMEN_INPUT_MANIFEST']).read_text())['inputs']
table = json.loads(Path(entry['path']).read_text())
output = {
    'cities': [row['City'] for row in table['records']],
    'countries': [row['Country (Wikidata)'] for row in table['records']],
    'entity': table['semt_table']['rows']['r0']['cells']['City']['metadata'][0]['id'],
}
(Path(os.environ['PIPELINE_OUTPUT_DIR']) / 'summary.json').write_text(json.dumps(output))
"""


@pytest.mark.parametrize("runtime", ["dagster", "argo"])
def test_full_semt_pipeline_keeps_annotations_and_uses_managed_packages(tmp_path, semt_server, runtime):
    graph = make_graph()
    validation = validate_pipeline_graph(graph)
    assert validation["valid"], validation["issues"]

    async def read_object(_bucket, filename):
        return {
            "main.py": SUMMARY_CODE,
            "inlumen.task.json": b'{"version":1,"output":{"type":"file","path":"summary.json","format":"json"}}',
        }[filename]

    with patch("export.deployment_agents.read_minio_object_bytes", side_effect=read_object):
        generated = asyncio.run(generate_dockerfiles_with_agent(
            [], [], pipeline_graph=graph, require_attached_runtime=True,
        )).model_dump()
    generated["input_files"] = [{
        "flow_id": "source", "filename": "cities.csv", "content": CITIES.decode(),
        "size_bytes": len(CITIES), "sha256": "sha256:" + hashlib.sha256(CITIES).hexdigest(),
    }]
    bundle = build_deployment_bundle_files(graph, generated, targets={"argo": True, "dagster": True})
    files = {item["path"]: item["content"] for item in bundle["files"]}
    assert TOKEN not in json.dumps(bundle)
    assert "secretKeyRef" in files["argo/workflow.yaml"]
    assert "INLUMEN_PLUGIN_URL_RECONCILIATION" in files[".env.example"]
    assert json.loads(files["run-spec.json"])["schema_version"] == "inlumen.run-spec@4"

    by_id = {artifact["flow_id"]: artifact for artifact in generated["runtime_artifacts"]}
    upstream = tmp_path / "source"
    upstream.mkdir()
    (upstream / "cities.csv").write_bytes(CITIES)
    output_spec = {"name": "cities", "filename": "cities.csv", "kind": "table", "format": "csv", "representation": "file"}
    for name in (*OPERATIONS, "summary"):
        folder = tmp_path / name
        folder.mkdir()
        artifact = by_id[name]
        if name in OPERATIONS:
            assert artifact["manifest"]["adapter"]["plugin"]["id"] == PLUGIN_ID
        for file in artifact["files"]:
            (folder / file["filename"]).write_text(file["content"], encoding="utf-8")
        output = folder / "output"
        input_dir = folder / "input"
        command = [sys.executable, str(folder / "main.py")]
        env = {**os.environ, "INLUMEN_PARAM_SEMT_TOKEN": TOKEN}
        bindings = [{"source_dir": str(upstream), "artifact": output_spec, "connection_id": name}]
        contract = {"contract_id": CONTRACT_ID, "inputs": [], "outputs": artifact["data_contract"]["outputs"]}
        output_spec, = contract["outputs"]
        if runtime == "argo":
            ports = json.dumps([output_spec.get("port") or "output"])
            command = [
                sys.executable, "-c", _ARGO_PORT_RUNNER, json.dumps(command),
                ports, "[]", "[]", ports, json.dumps(contract), json.dumps(bindings),
            ]
            env.update(PIPELINE_INPUT_DIR=str(input_dir), PIPELINE_OUTPUT_DIR=str(output))
            upstream = output / (output_spec.get("port") or "output")
        else:
            descriptors = stage_bound_artifacts(bindings, input_dir)
            env.update(prepare_node_environment(input_dir, output, folder / "work", descriptors, contract))
            upstream = output
        result = subprocess.run(command, cwd=folder, env=env, capture_output=True, text=True, timeout=20)
        assert result.returncode == 0, result.stderr
        validate_result(upstream, [output_spec])

    assert json.loads((upstream / "summary.json").read_text()) == {
        "cities": ["Milano", "Oslo"], "countries": ["Italy", "Norway"], "entity": "wd:Q490",
    }
    assert [path for path, _ in semt_server.requests] == [
        "/api/modifiers/regexpModifier", "/api/reconcilers/inTableLinker", "/api/extenders/reconciledColumnExt",
    ]


def test_nested_credentials_cannot_be_embedded(semt_server):
    step = plugin_step("extension")
    step["param"]["service_parameters"] = {"nested": [{"api_key": TOKEN}]}
    with pytest.raises(ValueError, match="secret field"):
        plugin_runtime_spec(step, get_installed_manifest(PLUGIN_ID))


def test_missing_sem_t_token_fails_without_contacting_i2t(tmp_path, semt_server, monkeypatch):
    monkeypatch.delenv("INLUMEN_PARAM_SEMT_TOKEN", raising=False)
    monkeypatch.delenv("PIPELINE_PARAM_SEMT_TOKEN", raising=False)
    step = plugin_step("reconciliation")
    step["param"].update(service_id="inTableLinker", column_name="City")
    source = tmp_path / "cities.csv"
    source.write_bytes(CITIES)
    script = tmp_path / "main.py"
    script.write_text(plugin_main_source(plugin_runtime_spec(step, get_installed_manifest(PLUGIN_ID))))
    manifest = tmp_path / "inputs.json"
    manifest.write_text(json.dumps({"inputs": [{"path": str(source)}]}))
    output = tmp_path / "output"
    result = subprocess.run(
        [sys.executable, str(script)],
        env={**os.environ, "INLUMEN_INPUT_MANIFEST": str(manifest), "PIPELINE_OUTPUT_DIR": str(output)},
        capture_output=True, text=True, timeout=15,
    )
    assert result.returncode != 0
    assert "Configure the SemT API token" in result.stderr
    assert semt_server.requests == []
    assert not output.exists()


def test_python_import_extracts_operations_and_leaves_credentials_out(semt_server):
    from export.design_from_artifact import design_from_artifact

    script = b"""
from semt_py.reconciliation_manager import ReconciliationManager
base_url = 'https://example.test/'
token = 'never-import-this-token'
col = 'City'
reconciliation_manager.reconcile(tbl, col, 'inTableLinker', ['Country'])
extension_manager.extend_column(
    table=tbl, column_name=col, extender_id='reconciledColumnExt',
    other_params={'property': ['P17'], 'authorization': token, 'dates': computed_dates},
)
"""
    result = design_from_artifact(script, filename="workflow.py")
    assert result["kind"] == "semt-python"
    assert result["step_count"] == 6
    assert result["connection_count"] == 5
    params = [step["parameters"] for step in result["project"]["pipeline"]["nodes"]
              if step["kind"] == "task"]
    assert params == [
        {"operation": "setup"},
        {"operation": "reconciliation", "column_name": "City", "service_id": "inTableLinker",
         "service_parameters": {"optionalColumns": ["Country"]}},
        {"operation": "extension", "column_name": "City", "service_id": "reconciledColumnExt",
         "service_parameters": {"property": ["P17"]}},
        {"operation": "export"},
    ]
    assert len(result["secrets_to_enter"]) == 2
    assert any("computed in Python" in note for note in result["notes"])
    assert "never-import-this-token" not in json.dumps(result)
    assert "example.test" not in json.dumps(result)
