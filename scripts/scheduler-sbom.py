#!/usr/bin/env python3
"""Include the embedded scheduler's own dependency graph in the native SBOM."""
import copy
import hashlib
import json
from pathlib import Path
import sys


def merge(native, guest, provenance):
    result = copy.deepcopy(native)
    root = copy.deepcopy(guest["metadata"]["component"])
    components = [root, *copy.deepcopy(guest["components"])]
    refs = {component["bom-ref"]: f"urn:wasmkeep:scheduler:{i}"
            for i, component in enumerate(components)}
    if len(refs) != len(components):
        raise ValueError("duplicate scheduler component references")
    for component in components:
        component["bom-ref"] = refs[component["bom-ref"]]
        # Local source checkout paths are not distribution download locations.
        if "file:" in component.get("purl", ""):
            component["purl"] = component["purl"].split("?", 1)[0]
    root["hashes"] = [{"alg": "SHA-256", "content": provenance["artifact"]["sha256"]}]
    root.setdefault("properties", []).append({"name": "wasmkeep:embedded-target", "value": "wasm32-wasip2"})
    dependencies = []
    for dependency in guest.get("dependencies", []):
        dependencies.append({"ref": refs[dependency["ref"]],
                             "dependsOn": [refs[ref] for ref in dependency.get("dependsOn", [])]})
    result.setdefault("components", []).extend(components)
    native_ref = result["metadata"]["component"]["bom-ref"]
    edges = result.setdefault("dependencies", [])
    edge = next((edge for edge in edges if edge["ref"] == native_ref), None)
    if edge is None:
        edge = {"ref": native_ref, "dependsOn": []}
        edges.append(edge)
    edge.setdefault("dependsOn", []).append(root["bom-ref"])
    edges.extend(dependencies)
    return result


def main():
    native, guest, provenance = map(Path, sys.argv[1:])
    metadata = json.loads(provenance.read_bytes())
    wasm = provenance.with_name("wasmkeep_scheduler.wasm").read_bytes()
    if hashlib.sha256(wasm).hexdigest() != metadata["artifact"]["sha256"]:
        raise ValueError("embedded scheduler does not match its provenance")
    result = merge(json.loads(native.read_bytes()), json.loads(guest.read_bytes()), metadata)
    native.write_text(json.dumps(result, indent=2) + "\n")


if __name__ == "__main__":
    main()
