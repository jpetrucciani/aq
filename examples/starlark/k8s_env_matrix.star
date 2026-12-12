def main(data):
    app_slug = aq.kebab_case(data["app"])
    base = aq.clean_k8s_metadata(data["base"])
    plan = []

    for env_name in sorted(data["environments"].keys()):
        overlay = data["environments"][env_name]
        merged = aq.sort_keys(aq.merge(base, overlay, deep = True), recursive = True)
        config_yaml = aq.render(merged["spec"]["env"], "yaml")
        checksum = aq.hash(config_yaml, algorithm = "sha256")[:12]
        manifest = aq.set_path(
            merged,
            ["metadata", "annotations", "aq.dev/config-sha"],
            checksum,
        )
        ns = manifest["metadata"]["namespace"]
        plan.append({
            "env": env_name,
            "namespace": ns,
            "config_sha": checksum,
            "apply_cmd": "kubectl -n " + aq.shell_escape(ns) + " apply -f " + aq.shell_escape(app_slug + "-" + env_name + ".yaml"),
            "manifest": manifest,
        })

    return plan
