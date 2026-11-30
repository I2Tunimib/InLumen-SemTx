"""Read the static operations of a SemT-exported Python workflow."""

from __future__ import annotations

import ast
import json

from inlumen.contracts.node_parameters import is_sensitive_parameter_name

_CALLS = {
    "modify": ("modification", "modifier_name", "props"),
    "reconcile": ("reconciliation", "reconciliator_id", "extra_params"),
    "reconcile_simple": ("reconciliation", "reconciliator_id", "extra_params"),
    "extend_column": ("extension", "extender_id", "other_params"),
    "extend_simple": ("extension", "extender_id", "other_params"),
}
_SENSITIVE_VALUES = {"base_url", "api_base_url", "username", "dataset_id", "table_id", "datasetId", "tableId"}


def _literal(expression: ast.AST, names: dict):
    if isinstance(expression, ast.Name):
        return names[expression.id]
    if isinstance(expression, ast.Dict) and all(key is not None for key in expression.keys):
        return {_literal(key, names): _literal(value, names)
                for key, value in zip(expression.keys, expression.values)}
    if isinstance(expression, (ast.List, ast.Tuple)):
        return [_literal(item, names) for item in expression.elts]
    return ast.literal_eval(expression)


def _public_options(value):
    if isinstance(value, dict):
        return {key: _public_options(item) for key, item in value.items()
                if isinstance(key, str) and key not in _SENSITIVE_VALUES and not is_sensitive_parameter_name(key)}
    if isinstance(value, list):
        return [_public_options(item) for item in value]
    return value


def semt_operations(text: str) -> tuple[list[dict], list[str]]:
    try:
        tree = ast.parse(text)
    except (SyntaxError, ValueError, RecursionError) as exc:
        raise ValueError("The SemT Python file has invalid syntax.") from exc
    nodes = sorted(
        (node for node in ast.walk(tree) if isinstance(node, (ast.Assign, ast.Call, ast.Import, ast.ImportFrom))),
        key=lambda node: (node.lineno, node.col_offset),
    )
    if not any(
        isinstance(node, ast.Import) and any(alias.name.split(".")[0] == "semt_py" for alias in node.names)
        or isinstance(node, ast.ImportFrom) and (node.module or "").split(".")[0] == "semt_py"
        for node in nodes
    ):
        raise ValueError("Upload a SemT Python export that imports semt_py.")

    names = {}
    operations = []
    notes = []
    for node in nodes:
        if isinstance(node, ast.Assign):
            for target in node.targets:
                if isinstance(target, ast.Name):
                    names.pop(target.id, None)
                    if target.id not in _SENSITIVE_VALUES and not is_sensitive_parameter_name(target.id):
                        try:
                            names[target.id] = _literal(node.value, names)
                        except (KeyError, TypeError, ValueError):
                            pass
            continue
        if not isinstance(node, ast.Call) or not isinstance(node.func, ast.Attribute) or node.func.attr not in _CALLS:
            continue
        operation, service_name, options_name = _CALLS[node.func.attr]
        arguments = dict(zip(("table", "column_name", service_name, options_name), node.args))
        if operation == "reconciliation":
            arguments.pop(options_name, None)
            if len(node.args) > 3:
                arguments["optional_columns"] = node.args[3]
        elif operation == "extension":
            arguments.pop(options_name, None)
            if len(node.args) > 3:
                arguments["properties"] = node.args[3]
        arguments.update({item.arg: item.value for item in node.keywords})
        settings = {"operation": operation}
        options = {}
        unresolved = []
        for key in ("column_name", service_name, options_name, "optional_columns", "properties"):
            if key not in arguments:
                continue
            try:
                if key == options_name and isinstance(arguments[key], ast.Dict):
                    value = {}
                    for name_ast, value_ast in zip(arguments[key].keys, arguments[key].values):
                        try:
                            name = _literal(name_ast, names)
                            if isinstance(name, str) and name not in _SENSITIVE_VALUES and not is_sensitive_parameter_name(name):
                                value[name] = _literal(value_ast, names)
                        except (KeyError, TypeError, ValueError):
                            unresolved.append(key)
                else:
                    value = _literal(arguments[key], names)
                value = _public_options(value)
                json.dumps(value, allow_nan=False)
            except (KeyError, TypeError, ValueError, OverflowError, RecursionError):
                unresolved.append(key)
                continue
            if key in {"column_name", service_name} and isinstance(value, str):
                settings["service_id" if key == service_name else key] = value
            elif key == options_name and isinstance(value, dict):
                options.update(value)
            elif key in {"optional_columns", "properties"} and isinstance(value, list) and value:
                options["optionalColumns" if key == "optional_columns" else key] = value
        if options:
            settings["service_parameters"] = options
        if not {"service_id", "column_name"} <= settings.keys() or unresolved:
            notes.append(f"Review the settings for the {operation} on line {node.lineno}; some arguments were computed in Python.")
        operations.append(settings)
    if not operations:
        raise ValueError("The SemT export has no supported modification, reconciliation or extension calls.")
    return operations, notes
