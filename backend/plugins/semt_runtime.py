"""Standalone runtime generated for a SemT plugin Task."""

import csv
import json
import os
import re
from pathlib import Path
from urllib.error import HTTPError, URLError
from urllib.parse import quote, urlsplit
from urllib.request import HTTPRedirectHandler, Request, build_opener

PLUGIN_SPEC = {}  # __PLUGIN_SPEC__

SERVICE_ROUTES = {
    "modification": "modifiers",
    "reconciliation": "reconcilers",
    "extension": "extenders",
}


class NoRedirect(HTTPRedirectHandler):
    """Keep authorization on the configured I2T endpoint."""

    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None


class SemTClient:
    def __init__(self, spec, token):
        base_url = os.environ.get("INLUMEN_PLUGIN_BASE_URL") or spec["base_url"]
        url = urlsplit(base_url)
        if url.scheme not in {"http", "https"} or not url.hostname or url.username or url.query or url.fragment:
            raise ValueError("SemT endpoint must be an HTTP(S) base URL without credentials or query parameters.")
        self.base_url = base_url.rstrip("/")
        if not self.base_url.endswith("/api"):
            self.base_url += "/api"
        self.token = token
        self.timeout = float(spec["values"].get("timeout") or spec["operation"]["timeout_seconds"])
        self.opener = build_opener(NoRedirect)

    def post(self, route, payload):
        if not self.token:
            raise ValueError("Configure the SemT API token on this step before running.")
        request = Request(
            self.base_url + route,
            method="POST",
            data=json.dumps(payload, allow_nan=False).encode("utf-8"),
            headers={
                "Accept": "application/json",
                "Content-Type": "application/json",
                "Authorization": f"Bearer {self.token}",
            },
        )
        try:
            with self.opener.open(request, timeout=self.timeout) as response:
                result = json.load(response)
        except HTTPError as exc:
            raise ValueError(f"SemT operation returned HTTP {exc.code}.") from None
        except (URLError, TimeoutError, OSError):
            raise ValueError("The configured SemT API is unreachable.") from None
        except (ValueError, UnicodeError):
            raise ValueError("SemT returned an invalid JSON response.") from None
        if isinstance(result, dict) and result.get("error"):
            raise ValueError("SemT reported an error for this operation.")
        return result


def _records_to_table(records, column_names):
    if any(not isinstance(record, dict) for record in records):
        raise ValueError("SemT requires a list of record objects.")
    if any(not isinstance(name, str) or not name.strip() or "$" in name for name in column_names):
        raise ValueError("SemT column names must be non-empty and cannot contain '$'.")
    columns = {name: {"id": name, "label": name, "metadata": []} for name in column_names}
    rows = {}
    for index, record in enumerate(records):
        row_id = f"r{index}"
        rows[row_id] = {"id": row_id, "cells": {
            name: {"id": f"{row_id}${name}", "label": record.get(name, ""), "metadata": []}
            for name in column_names
        }}
    return {"table": {"columnOrder": list(columns)}, "columns": columns, "rows": rows}


def _load_table(path):
    if path.suffix.lower() == ".csv":
        with path.open(newline="", encoding="utf-8-sig") as source:
            reader = csv.DictReader(source)
            headers = reader.fieldnames or []
            if not headers or len(set(headers)) != len(headers):
                raise ValueError("SemT CSV inputs need unique column headers.")
            records = list(reader)
        if any(None in record or None in record.values() for record in records):
            raise ValueError("SemT CSV rows must have the same width as the header.")
        return _records_to_table(records, headers)

    document = json.loads(path.read_text(encoding="utf-8-sig"))
    if isinstance(document, dict):
        candidate = document.get("semt_table", document)
        if isinstance(candidate, dict) and all(isinstance(candidate.get(key), dict) for key in ("table", "columns", "rows")):
            normalized = dict(candidate)
            for section, ordering in (("columns", "columnOrder"), ("rows", None)):
                container = candidate[section]
                if isinstance(container.get("byId"), dict) and isinstance(container.get("allIds"), list):
                    normalized[section] = {key: container["byId"][key] for key in container["allIds"]}
                    if ordering:
                        normalized["table"] = {**normalized["table"], ordering: container["allIds"]}
            return normalized
        document = document.get("records", document.get("items"))
    if not isinstance(document, list) or any(not isinstance(record, dict) for record in document):
        raise ValueError("SemT input must be CSV, JSON records or a SemT table.")
    headers = list(dict.fromkeys(name for record in document for name in record))
    return _records_to_table(document, headers)


def _reconcile(table, column, payload, client, route):
    items = [{"id": column, "label": column}]
    cells = {row["cells"][column]["id"]: row["cells"][column] for row in table["rows"].values() if column in row["cells"]}
    items.extend({"id": cell_id, "label": cell["label"]} for cell_id, cell in cells.items())
    response = client.post(route, {**payload, "columnName": column, "items": items})
    if isinstance(response, dict):
        response = response.get("items", [item for key, item in response.items() if key.isdecimal()])
    if not isinstance(response, list):
        raise ValueError("SemT reconciliation must return a list of annotations.")
    for item in response:
        item_id = item["id"]
        metadata = item.get("metadata", [])
        if item_id == column:
            table["columns"][column].update({key: value for key, value in item.items() if key != "id"})
        elif item_id in cells:
            cells[item_id].update({key: value for key, value in item.items() if key not in {"id", "label"}})
            cells[item_id]["metadata"] = metadata
    table["columns"][column]["status"] = "reconciliated"


def _entity_or_label(cell):
    candidates = [item for item in cell.get("metadata", []) if isinstance(item, dict) and item.get("id")]
    matched = next((item for item in candidates if item.get("match") is True), None)
    return (matched or (candidates[0] if candidates else {})).get("id", cell.get("label", ""))


def _merge_updates(table, response):
    if not isinstance(response, dict) or not any(key in response for key in ("columns", "rows", "meta")):
        raise ValueError("SemT modification or extension returned no table updates.")
    table["table"].update(response.get("meta", {}))
    if "rows" in response:
        table["rows"] = {
            row_id: {**row, "id": row_id, "cells": {
                col: {"id": f"{row_id}${col}", "metadata": [], **cell}
                for col, cell in row["cells"].items()
            }}
            for row_id, row in response["rows"].items()
        }
    for name, update in response.get("columns", {}).items():
        column = table["columns"].setdefault(name, {"id": name, "label": name, "metadata": []})
        column.update({key: value for key, value in update.items() if key != "cells"})
        for row_id, cell in update.get("cells", {}).items():
            if row_id in table["rows"]:
                current = table["rows"][row_id]["cells"].setdefault(name, {"id": f"{row_id}${name}", "metadata": []})
                current.update(cell)


def _apply_service(table, operation, values, client):
    service = str(values.get("service_id") or "").strip()
    column = str(values.get("column_name") or "").strip()
    if not re.fullmatch(r"[A-Za-z0-9_-]+", service) or column not in table["columns"]:
        raise ValueError("Select a SemT service and an existing table column.")
    route = f"/{SERVICE_ROUTES[operation]}/{quote(service, safe='')}"
    options = dict(values.get("service_parameters") or {})
    for key in ("tableId", "datasetId"):
        if key in options:
            raise ValueError("SemT operations in inLUMEN use the input artifact as their table.")
    payload = {**options, "serviceId": service}
    if operation == "reconciliation":
        _reconcile(table, column, payload, client, route)
        return
    if operation == "modification":
        selection = options.get("selectedColumns", [])
        if not isinstance(selection, list) or any(not isinstance(name, str) or name not in table["columns"] for name in selection):
            raise ValueError("selectedColumns must be a list of existing column names.")
        selected = list(dict.fromkeys([column, *selection]))
        payload["selectedColumns"] = selected
        items = {
            name: {row_id: [row["cells"][name]["label"]] for row_id, row in table["rows"].items() if name in row["cells"]}
            for name in selected
        }
    else:
        items = {column: {
            row_id: _entity_or_label(row["cells"][column])
            for row_id, row in table["rows"].items() if column in row["cells"]
        }}
    _merge_updates(table, client.post(route, {**payload, "items": items}))


def _input_file():
    manifest = os.environ.get("INLUMEN_INPUT_MANIFEST")
    if not manifest:
        raise ValueError("SemT requires the inLUMEN input manifest.")
    entries = json.loads(Path(manifest).read_text(encoding="utf-8"))["inputs"]
    if len(entries) != 1 or not Path(entries[0]["path"]).is_file():
        raise ValueError("SemT requires exactly one connected CSV or JSON artifact.")
    return Path(entries[0]["path"])


def main():
    operation = PLUGIN_SPEC["operation"]["id"]
    values = PLUGIN_SPEC["values"]
    table = _load_table(_input_file())
    if operation in SERVICE_ROUTES:
        token = os.environ.get("INLUMEN_PARAM_SEMT_TOKEN") or os.environ.get("PIPELINE_PARAM_SEMT_TOKEN")
        _apply_service(table, operation, values, SemTClient(PLUGIN_SPEC, token))

    names = list(dict.fromkeys([*table["table"].get("columnOrder", []), *table["columns"]]))
    names = [name for name in names if name in table["columns"]]
    rows = table["rows"]
    table["table"].update(
        columnOrder=names, nRows=len(rows), nCols=len(names), nCells=len(rows) * len(names),
        nCellsReconciliated=sum(bool(cell.get("metadata")) for row in rows.values() for cell in row["cells"].values()),
    )
    result = {
        "schema_version": 1,
        "kind": "inlumen.table",
        "contract_version": "1",
        "records": [
            {name: row["cells"].get(name, {}).get("label", "") for name in names}
            for row in rows.values()
        ],
        "semt_table": table,
    }
    output_dir = Path(os.environ["PIPELINE_OUTPUT_DIR"])
    output_dir.mkdir(parents=True, exist_ok=True)
    filename = values.get("output_filename") or PLUGIN_SPEC["operation"]["response"]["filename"]
    if not filename or Path(filename).name != filename or "\\" in filename or filename in {".", ".."}:
        raise ValueError("SemT output filename must be a plain filename.")
    (output_dir / filename).write_text(json.dumps(result, ensure_ascii=False, allow_nan=False), encoding="utf-8")


if __name__ == "__main__":
    main()
