def annotate(path, text):
    return "# Source: " + path.split("/")[-1] + "\n\n" + text.upper()


def main(data):
    aq.mkdir(data["out_dir"], parents = True)
    results = []
    for path in data["paths"]:
        target = data["out_dir"] + "/" + path.split("/")[-1]
        aq.copy(path, target, overwrite = True)
        results.append({"path": target, "bytes": aq.rewrite_text(target, annotate)})
    return results
