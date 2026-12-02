"""Verificarea compatibilității contractelor HTTP (increment 2).

Un document OpenAPI conține și detalii cosmetice (titluri, descrieri, ordinea cheilor) care se pot schimba
între versiuni de FastAPI fără ca un client să observe. Comparăm de aceea „suprafața” contractului:
operațiile, antetele obligatorii, câmpurile cererii (tip, obligativitate, enum), codurile de răspuns și
câmpurile răspunsurilor.

Reguli de compatibilitate înapoi (un client existent continuă să funcționeze):
- nu dispare nicio operație și niciun cod de răspuns documentat;
- cererea nu primește un câmp sau un antet obligatoriu nou; un câmp existent nu își schimbă tipul;
  valorile acceptate (enum) nu se restrâng;
- răspunsul nu pierde câmpuri, un câmp garantat nu devine opțional, tipul nu se schimbă,
  iar enum-urile din răspuns nu primesc valori noi (un client care le tratează exhaustiv ar eșua).
Câmpurile noi opționale în cerere și câmpurile noi în răspuns sunt compatibile (cititor tolerant).
"""

from __future__ import annotations

from typing import Any

HTTP_METHODS = ("get", "post", "put", "patch", "delete")


def _resolve(schema: dict, components: dict) -> dict:
    while "$ref" in schema:
        schema = components[schema["$ref"].rsplit("/", 1)[-1]]
    return schema


def _type_of(schema: dict, components: dict) -> dict:
    schema = _resolve(schema, components)
    if "anyOf" in schema:
        variants = [_type_of(s, components) for s in schema["anyOf"]]
        nullable = any(v.get("type") == "null" for v in variants)
        rest = [v for v in variants if v.get("type") != "null"]
        result = dict(rest[0]) if len(rest) == 1 else {"type": "anyOf:" + "|".join(sorted(v.get("type", "?") for v in rest))}
        result["nullable"] = nullable
        return result
    result: dict[str, Any] = {"type": schema.get("type", "object")}
    if "enum" in schema:
        result["enum"] = sorted(schema["enum"])
    if "const" in schema:
        result["enum"] = [schema["const"]]
    if schema.get("type") == "array" and "items" in schema:
        result["items"] = _type_of(schema["items"], components)["type"]
    return result


def _object(schema: dict, components: dict) -> dict:
    schema = _resolve(schema, components)
    return {
        "required": sorted(schema.get("required", [])),
        "properties": {name: _type_of(prop, components) for name, prop in sorted(schema.get("properties", {}).items())},
    }


def surface(openapi: dict) -> dict:
    components = openapi.get("components", {}).get("schemas", {})
    ops: dict[str, Any] = {}
    for path, item in sorted(openapi.get("paths", {}).items()):
        for method in HTTP_METHODS:
            if method not in item:
                continue
            op = item[method]
            body = op.get("requestBody", {}).get("content", {}).get("application/json", {}).get("schema")
            responses = {}
            for status, resp in sorted(op.get("responses", {}).items()):
                schema = resp.get("content", {}).get("application/json", {}).get("schema")
                responses[status] = _object(schema, components) if schema else {"required": [], "properties": {}}
            ops[f"{method.upper()} {path}"] = {
                "required_headers": sorted(p["name"] for p in op.get("parameters", []) if p.get("in") == "header" and p.get("required")),
                "request": _object(body, components) if body else None,
                "responses": responses,
            }
    return {"version": openapi.get("info", {}).get("version"), "operations": ops}


def breaking_changes(old: dict, new: dict) -> list[str]:
    """Lista modificărilor care ar strica un client scris pentru `old`. Listă goală = compatibil înapoi."""
    problems: list[str] = []
    for op_name, old_op in old["operations"].items():
        new_op = new["operations"].get(op_name)
        if new_op is None:
            problems.append(f"{op_name}: operația a fost eliminată")
            continue
        for header in sorted(set(new_op["required_headers"]) - set(old_op["required_headers"])):
            problems.append(f"{op_name}: antet obligatoriu nou '{header}'")
        old_req, new_req = old_op["request"], new_op["request"]
        if old_req is not None and new_req is not None:
            for field in sorted(set(new_req["required"]) - set(old_req["required"])):
                problems.append(f"{op_name}: câmp obligatoriu nou în cerere '{field}'")
            for field, old_t in old_req["properties"].items():
                new_t = new_req["properties"].get(field)
                if new_t is None:
                    continue  # câmp eliminat din cerere: serverul îl ignoră (extra="ignore")
                if new_t["type"] != old_t["type"]:
                    problems.append(f"{op_name}: tipul câmpului '{field}' din cerere s-a schimbat")
                if "enum" in old_t and set(old_t["enum"]) - set(new_t.get("enum", old_t["enum"])):
                    problems.append(f"{op_name}: valorile acceptate pentru '{field}' s-au restrâns")
        elif old_req is None and new_req is not None:
            problems.append(f"{op_name}: corp de cerere nou, obligatoriu")
        for status, old_resp in old_op["responses"].items():
            new_resp = new_op["responses"].get(status)
            if new_resp is None:
                problems.append(f"{op_name}: codul de răspuns {status} a fost eliminat")
                continue
            for field in sorted(set(old_resp["required"]) - set(new_resp["required"])):
                problems.append(f"{op_name} {status}: câmpul '{field}' nu mai este garantat")
            for field, old_t in old_resp["properties"].items():
                new_t = new_resp["properties"].get(field)
                if new_t is None:
                    problems.append(f"{op_name} {status}: câmpul '{field}' a fost eliminat din răspuns")
                    continue
                if new_t["type"] != old_t["type"]:
                    problems.append(f"{op_name} {status}: tipul câmpului '{field}' s-a schimbat")
                if "enum" in old_t and set(new_t.get("enum", [])) - set(old_t["enum"]):
                    problems.append(f"{op_name} {status}: valori noi în enum-ul '{field}'")
    return problems
