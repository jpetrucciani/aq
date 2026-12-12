SECRET_RE = "(?i)(password|secret|token|api[_-]?key)"

def format_path(path):
    return ".".join([str(part) for part in path])

def is_leaf(doc, path):
    val = aq.get_path(doc, path)
    return type(val) != "dict" and type(val) != "list"

def redact(path_str, val):
    if aq.regex_is_match(SECRET_RE, path_str):
        return "<redacted>"
    return val

def main(data):
    base, target = data[0], data[1]
    base_leaves = {format_path(p): p for p in aq.paths(base) if is_leaf(base, p)}
    target_leaves = {format_path(p): p for p in aq.paths(target) if is_leaf(target, p)}

    added = []
    removed = []
    changed = []
    unchanged = 0

    for key in sorted(target_leaves.keys()):
        if key not in base_leaves:
            added.append({"path": key, "value": redact(key, aq.get_path(target, target_leaves[key]))})
        else:
            old_v = aq.get_path(base, base_leaves[key])
            new_v = aq.get_path(target, target_leaves[key])
            if old_v != new_v:
                changed.append({
                    "path": key,
                    "from": redact(key, old_v),
                    "to": redact(key, new_v),
                })
            else:
                unchanged += 1

    for key in sorted(base_leaves.keys()):
        if key not in target_leaves:
            removed.append({"path": key, "value": redact(key, aq.get_path(base, base_leaves[key]))})

    return {
        "summary": {
            "added": len(added),
            "removed": len(removed),
            "changed": len(changed),
            "unchanged": unchanged,
        },
        "added": added,
        "removed": removed,
        "changed": changed,
    }
