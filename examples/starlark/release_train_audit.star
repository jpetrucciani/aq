def drift_kind(current, target):
    if aq.semver_compare(current, target) >= 0:
        return "ahead" if aq.semver_compare(current, target) > 0 else "current"
    cur = aq.semver_parse(current)
    tgt = aq.semver_parse(target)
    if cur["major"] < tgt["major"]:
        return "major-behind"
    if cur["minor"] < tgt["minor"]:
        return "minor-behind"
    return "patch-behind"

def main(data):
    baseline = data["baseline"]
    as_of = aq.datetime(data["as_of"])
    stale_cutoff = as_of - aq.timedelta(days = 30)

    rows = []
    for svc in data["services"]:
        deployed = aq.datetime(svc["deployed_at"])
        age_days = int((as_of - deployed).total_seconds() // 86400)
        status = drift_kind(svc["version"], baseline)
        rows.append({
            "service": aq.slug(svc["name"]),
            "owner": svc["owner"],
            "version": svc["version"],
            "status": status,
            "next_minor": aq.semver_bump(svc["version"], "minor"),
            "age_days": age_days,
            "stale": deployed < stale_cutoff,
        })

    return rows
