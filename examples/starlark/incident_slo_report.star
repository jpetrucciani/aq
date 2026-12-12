SLO_MINUTES = 60

def main(data):
    header = data[0]
    by_service = {}

    for row in data[1:]:
        rec = {header[i]: row[i] for i in range(len(header))}
        svc = rec["service"]
        mins = int((aq.datetime(rec["resolved_at"]) - aq.datetime(rec["started_at"])).total_seconds() // 60)
        entry = by_service.get(svc, {"incidents": 0, "sev1": 0, "downtime_min": 0})
        entry["incidents"] += 1
        if rec["severity"] == "sev1":
            entry["sev1"] += 1
        entry["downtime_min"] += mins
        by_service[svc] = entry

    rows = []
    for svc in sorted(by_service.keys()):
        s = by_service[svc]
        rows.append({
            "service": svc,
            "incidents": s["incidents"],
            "sev1": s["sev1"],
            "downtime_min": s["downtime_min"],
            "mttr_min": s["downtime_min"] // s["incidents"],
            "slo_breached": s["downtime_min"] > SLO_MINUTES,
            "runbook": "https://runbooks.internal/" + aq.url_encode_component(aq.slug(svc)),
        })

    return rows
