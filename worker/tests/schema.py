"""The part of JSON Schema that contracts/ uses. Any other keyword is an error."""
import json
from pathlib import Path

CONTRACTS = Path(__file__).parents[2] / "contracts"
TYPES = {"object": dict, "array": list, "string": str, "boolean": bool, "number": (int, float), "integer": int}


def load(name):
    return json.loads((CONTRACTS / name).read_text())


def valid(schema, value, root=None) -> bool:
    root = root or schema
    return all(_check(word, arg, schema, value, root) for word, arg in schema.items())


def _check(word, arg, schema, v, root) -> bool:
    match word:
        case "$schema" | "title" | "$defs":
            return True
        case "$ref":
            return valid(root["$defs"][arg.removeprefix("#/$defs/")], v, root)
        case "type":
            return isinstance(v, TYPES[arg]) and (arg == "boolean" or not isinstance(v, bool))
        case "const":
            return v == arg
        case "enum":
            return v in arg
        case "minimum":
            return v >= arg
        case "minLength":
            return len(v) >= arg
        case "required":
            return all(k in v for k in arg)
        case "properties":
            return all(valid(sub, v[k], root) for k, sub in arg.items() if k in v)
        case "additionalProperties":
            return set(v) <= set(schema["properties"])
        case "items":
            return all(valid(arg, x, root) for x in v)
        case "oneOf":
            return sum(valid(option, v, root) for option in arg) == 1
    raise NotImplementedError(word)
