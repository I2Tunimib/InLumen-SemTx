# Modified for the I2Tunimib SemTx integration.
"""Build the deterministic runtime (main.py + contracts) for plugin-backed steps.

The generated main.py is the text of adapter_runtime.py with its
``PLUGIN_SPEC`` line replaced by the step's specification. The specification
never holds secret values; the adapter reads those from the environment at
run time.
"""
from __future__ import annotations

import json
from pathlib import Path
from typing import Any

from inlumen.contracts.node_parameters import is_sensitive_parameter_name, normalize_secret_param_keys

from inlumen.contracts.plugin_manifest import (
    DEFAULT_OUTPUT_MODE,
    OUTPUT_MODE_ENRICH,
    OUTPUT_MODES,
    parameters_for_operation,
    resolve_operation,
    secret_parameter_names,
    supports_enrich,
)

ADAPTER_TEMPLATE_PATH = Path(__file__).with_name("adapter_runtime.py")
SEMT_TEMPLATE_PATH = Path(__file__).with_name("semt_runtime.py")
SEMT_PLUGIN_ID = "i2t.semt"
_SPEC_LINE_MARKER = "# __PLUGIN_SPEC__"
ADAPTER_VALUE_NAMES = ("operation", "timeout", "output_filename", "output_mode")


def plugin_runtime_spec(step: dict[str, Any], manifest: dict[str, Any]) -> dict[str, Any]:
    """Pinned, secret-free specification embedded into the plugin adapter.

    Keeps only declared parameter values that are not secret or sensitive and
    not empty. Raises ValueError when the step type does not match the plugin
    or ``output_mode`` is not allowed.
    """
    kind = str(step.get("type") or "").strip().lower()
    if kind != manifest["step_type"]:
        raise ValueError(
            f"Plugin {manifest['id']!r} is a {manifest['step_type']} plugin and cannot "
            f"be used on a {kind or 'unknown'} step."
        )
    raw = dict(step.get("param")) if isinstance(step.get("param"), dict) else {}
    secret_names = set(normalize_secret_param_keys(step.get("secret_params"), raw))
    secret_names.update(secret_parameter_names(manifest))
    operation = resolve_operation(manifest, raw.get("operation"))
    declarations = parameters_for_operation(manifest, operation["id"])
    allowed = {item["name"] for item in declarations} | set(ADAPTER_VALUE_NAMES)
    values = {
        key: value
        for key, value in raw.items()
        if key in allowed
        and key not in secret_names
        and not is_sensitive_parameter_name(key)
        and value not in (None, "")
    }
    values["operation"] = operation["id"]
    if supports_enrich(operation):
        mode = str(values.get("output_mode") or DEFAULT_OUTPUT_MODE)
        if mode not in OUTPUT_MODES:
            raise ValueError(
                f"Plugin {manifest['id']!r} output_mode must be one of {', '.join(OUTPUT_MODES)}; got {mode!r}."
            )
        values["output_mode"] = mode
    else:
        values.pop("output_mode", None)
    if manifest["id"] == SEMT_PLUGIN_ID and "service_parameters" in values:
        values["service_parameters"] = _semt_options(values["service_parameters"])
    return {
        "plugin": {
            "id": manifest["id"],
            "version": manifest["version"],
            "name": manifest["name"],
            "publisher": manifest.get("publisher", ""),
        },
        "kind": kind,
        "base_url": manifest["endpoint"]["base_url"],
        "operation": operation,
        "parameters": declarations,
        "auth": manifest.get("auth") or {"type": "none"},
        "secrets": manifest.get("secrets") or [],
        "values": values,
    }


def _semt_options(options: Any) -> dict[str, Any]:
    """Keep SemT service options safe to embed in a portable artifact."""
    if isinstance(options, str):
        try:
            options = json.loads(options)
        except ValueError:
            raise ValueError("SemT service parameters must be a JSON object.") from None
    if not isinstance(options, dict):
        raise ValueError("SemT service parameters must be a JSON object.")
    pending = [options]
    while pending:
        value = pending.pop()
        if isinstance(value, dict):
            if any(is_sensitive_parameter_name(key) for key in value):
                raise ValueError("Enter SemT credentials in the step's secret field.")
            pending.extend(value.values())
        elif isinstance(value, list):
            pending.extend(value)
    return options


def enrich_mode(spec: dict[str, Any]) -> bool:
    """Whether the step publishes its input with the response added."""
    return (
        supports_enrich(spec["operation"])
        and spec["values"].get("output_mode") == OUTPUT_MODE_ENRICH
    )


def plugin_main_source(spec: dict[str, Any]) -> str:
    """Return the platform-owned adapter with the pinned specification embedded.

    Raises RuntimeError when adapter_runtime.py no longer has the marker line.
    """
    template_path = (
        SEMT_TEMPLATE_PATH if spec["plugin"]["id"] == SEMT_PLUGIN_ID else ADAPTER_TEMPLATE_PATH
    )
    template = template_path.read_text(encoding="utf-8")
    lines = template.splitlines(keepends=True)
    embedded = json.dumps(json.dumps(spec, sort_keys=True))
    replaced = False
    for index, line in enumerate(lines):
        if line.startswith("PLUGIN_SPEC = ") and _SPEC_LINE_MARKER in line:
            lines[index] = f"PLUGIN_SPEC = json.loads({embedded})\n"
            replaced = True
            break
    if not replaced:  # pragma: no cover - guards template edits
        raise RuntimeError("Plugin adapter template is missing the PLUGIN_SPEC marker line.")
    return "".join(lines)


def plugin_data_contract(spec: dict[str, Any], step: dict[str, Any]) -> dict[str, Any]:
    """Declared outputs, matching what the adapter writes to PIPELINE_OUTPUT_DIR."""
    if spec["kind"] == "destination":
        return {"contract_id": "inlumen.generic-node@2", "version": "2", "inputs": [], "outputs": []}
    response = spec["operation"].get("response") or {}
    enrich = enrich_mode(spec)
    default_name = response["merge"]["filename"] if enrich else response.get("filename")
    output_name = str(spec["values"].get("output_filename") or default_name)
    directory = response.get("representation") == "directory"
    ports = step.get("ports") if isinstance(step.get("ports"), dict) else {}
    outputs = ports.get("outputs") or []
    port_id = str((outputs[0] if outputs and isinstance(outputs[0], dict) else {}).get("id") or "")
    declaration = {
        "name": Path(output_name).stem if not directory else output_name,
        "filename": output_name,
        "kind": "directory" if directory else ("json" if response.get("format") == "json" else "binary"),
        "format": response.get("format") or "bin",
        "representation": "directory" if directory else "file",
        "description": (
            f"Input of {spec['plugin']['name']} with its operation {spec['operation']['id']} "
            f"response under {response['merge']['key']!r}."
            if enrich
            else f"Response of {spec['plugin']['name']} operation {spec['operation']['id']}."
        ),
    }
    if port_id:
        declaration["port"] = port_id
    return {
        "contract_id": "inlumen.generic-node@2",
        "version": "2",
        "inputs": [],
        "outputs": [declaration],
    }
