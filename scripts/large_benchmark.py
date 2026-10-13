#!/usr/bin/env python3
"""Large-input benchmark suite for aq against jq (and optionally jq master, gojq, jaq, and yq).

Generates deterministic datasets (cached by size under --data-dir), runs every case
with 1 warmup + N measured runs per tool, records min/median wall time and per-process
peak RSS (via os.wait4), checks aq output against a reference (usually jq), and writes
JSON and Markdown reports.
"""

from __future__ import annotations

import argparse
import csv
import json
import math
import os
import platform
import random
import select
import shlex
import shutil
import signal
import statistics
import subprocess
import sys
import tempfile
import time
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from pathlib import Path
from collections.abc import Iterable
from typing import Any

# Bump when the generators change so cached datasets are regenerated.
DATA_VERSION = 1
SEED = 20240611

SIZES: dict[str, int] = {
    "small": 1_000,
    "medium": 20_000,
    "large": 150_000,
}
ALL_SIZES = tuple(SIZES)
NO_SIZE = "-"
SHELL = shutil.which("sh") or "/bin/sh"

# jq (and aq) refuse to parse past depth 10000; an object level counts twice.
DEEP_ARRAY_DEPTH = 9_000
DEEP_OBJECT_DEPTH = 4_500
FOREST_TREES = 300
FOREST_DEPTH = 1_000

TOOLS = ("aq", "jq", "jq-master", "gojq", "jaq", "yq")
# Tools that run the jq program unchanged. Only jq itself is the correctness reference.
JQ_LIKE = ("jq", "jq-master", "gojq", "jaq")
# Tools reported as an aq/<tool> ratio next to the primary aq/jq ratio.
COMPARED = ("gojq", "jaq", "yq")

# Sizes each tool runs by default. yq is 5-10x slower than jq on JSON input, so it only
# runs on small inputs unless a case opts it into more.
DEFAULT_YQ_SIZES = ("small",)
LARGE_TIER = ("small", "medium", "large")
NOT_LARGE = ("small", "medium")

FIRST_NAMES = (  # noqa: SIM905
    "Ada Alan Barbara Brian Claude Dennis Donald Edsger Frances Grace Guido Ken Linus "
    "Margaret Niklaus Radia Rob Shafi Sophie Tim Barbara Yukihiro Larry Bjarne"
).split()
LAST_NAMES = (  # noqa: SIM905
    "Lovelace Turing Liskov Kernighan Shannon Ritchie Knuth Dijkstra Allen Hopper "
    "Rossum Thompson Torvalds Hamilton Wirth Perlman Pike Goldwasser Wilson Berners "
    "Matsumoto Wall Stroustrup"
).split()
CITIES = (  # noqa: SIM905
    "Amsterdam Berlin Cairo Denver Edinburgh Florence Geneva Helsinki Istanbul Jakarta "
    "Kyoto Lisbon Montreal Nairobi Oslo Prague Quito Reykjavik Santiago Toronto Utrecht "
    "Vienna Warsaw Xiamen Yerevan Zagreb"
).split()
TAGS = (  # noqa: SIM905
    "admin beta billing churn-risk dev enterprise free gold legacy mobile ops partner "
    "pro sales trial vip"
).split()
WORDS = (  # noqa: SIM905
    "the quick brown fox jumps over lazy dog lorem ipsum dolor sit amet consectetur "
    "adipiscing elit sed do eiusmod tempor incididunt ut labore et dolore magna aliqua "
    "enim ad minim veniam quis nostrud exercitation ullamco laboris nisi aliquip ex ea "
    "commodo consequat duis aute irure in reprehenderit voluptate velit esse cillum "
    "fugiat nulla pariatur excepteur sint occaecat cupidatat non proident sunt culpa"
).split()
DOMAINS = ("example.com", "example.org", "mail.test", "corp.invalid")


# --------------------------------------------------------------------------- cases

# Default for Case.jq: jq runs exactly the aq arguments.
SAME_AS_AQ: tuple[str, ...] = ("<same as aq>",)


@dataclass(frozen=True)
class Case:
    """One benchmark case.

    Command templates use placeholders: {input} is the case dataset for the current
    size, {json} the records JSON array for that size, {n} the size's row count.
    Commands omit the tool binary; it is prepended at run time.
    """

    name: str
    category: str
    dataset: str
    aq: tuple[str, ...]
    jq: tuple[str, ...] | None = SAME_AS_AQ
    yq: tuple[str, ...] | None = None
    # How aq output is compared with the reference: "json" (semantic), "text" (bytes),
    # or "none" (no reference available, e.g. YAML output).
    output: str = "json"
    # "jq" compares against the timed jq run; "yq" against the timed yq run;
    # "custom" runs jq with `custom_reference` args once (untimed) as the expected output.
    reference: str = "jq"
    custom_reference: tuple[str, ...] | None = None
    sizes: tuple[str, ...] = NOT_LARGE
    yq_sizes: tuple[str, ...] = DEFAULT_YQ_SIZES
    note: str = ""


RECORDS_JSON = "records-json"
RECORDS_JSONL = "records-jsonl"


def rec(
    name: str,
    category: str,
    query: str,
    *flags: str,
    yq: bool | str = False,
    yq_flags: tuple[str, ...] | None = None,
    dataset: str = RECORDS_JSON,
    **kwargs: Any,
) -> Case:
    """A records case where jq runs the same arguments as aq.

    yq=True runs the same query in yq, a string runs that yq-specific query. yq gets
    the -r flag when aq has it; it has no -c, so pass yq_flags=("-I0",) for compact.
    """
    yq_args = None
    if yq:
        yq_query = query if yq is True else yq
        extra = tuple(f for f in flags if f == "-r") if yq_flags is None else yq_flags
        yq_args = ("-p", "json", "-o", "json", *extra, yq_query, "{input}")
    return Case(
        name, category, dataset, (*flags, query, "{input}"), yq=yq_args, **kwargs
    )


EMAIL_REGEX_QUERY = '[.[] | select(.email | test("^[a-m][a-z]*\\\\.[a-z]+[0-9]+@example\\\\.(com|org)$"))] | length'
INTERPOLATION_QUERY = (
    '.[] | "\\(.id): \\(.name) <\\(.email)> score=\\(.score) tags=\\(.tags)"'
)
JSONL_SELECT_QUERY = "select(.age > 60) | .id"

ALL_CASES = [
    # parse + print
    rec(
        "identity_pretty", "parse+print", ".", yq=True, output="text", sizes=LARGE_TIER
    ),
    rec(
        "identity_compact",
        "parse+print",
        ".",
        "-c",
        yq=True,
        yq_flags=("-I0",),
        output="text",
    ),
    rec(
        "sort_keys_compact",
        "parse+print",
        ".",
        "-S",
        "-c",
        yq="sort_keys(..)",
        output="text",
    ),
    rec("length", "parse+print", "length", yq=True, sizes=LARGE_TIER),
    # filtering / projection
    rec(
        "select_count",
        "filter",
        "[.[] | select(.age > 50 and .active)] | length",
        yq=True,
        sizes=LARGE_TIER,
    ),
    rec(
        "map_object",
        "filter",
        "map({id, name, city: .addr.city})",
        "-c",
        yq='map({"id": .id, "name": .name, "city": .addr.city})',
    ),
    rec(
        "select_field_raw",
        "filter",
        ".[] | select(.score > 90) | .email",
        "-r",
        yq=True,
        output="text",
    ),
    rec("to_from_entries", "filter", "map(to_entries | from_entries)", "-c", yq=True),
    rec(
        "with_entries",
        "filter",
        "map(with_entries(.key |= ascii_upcase))",
        "-c",
        yq="map(with_entries(.key |= upcase))",
    ),
    rec("del_fields", "filter", "map(del(.notes, .addr.geo))", "-c", yq=True),
    rec("paths_count", "filter", "[paths] | length"),
    rec(
        "scalar_paths_count",
        "filter",
        "[paths(scalars)] | length",
        note="jq 1.8 dropped leaf_paths, so this uses paths(scalars)",
    ),
    rec(
        "walk_downcase",
        "filter",
        'walk(if type == "string" then ascii_downcase else . end)',
        "-c",
    ),
    # aggregation
    rec(
        "group_by_count",
        "aggregation",
        "group_by(.addr.city) | map({city: .[0].addr.city, n: length})",
        "-c",
        yq='group_by(.addr.city) | map({"city": .[0].addr.city, "n": length})',
        sizes=LARGE_TIER,
    ),
    rec(
        "sort_by",
        "aggregation",
        "sort_by(.score) | map(.id)",
        "-c",
        yq=True,
        sizes=LARGE_TIER,
    ),
    rec(
        "unique_by",
        "aggregation",
        "unique_by(.age) | map(.age)",
        "-c",
        yq="unique_by(.age) | map(.age) | sort",
        note="yq unique_by keeps first-seen order, so yq adds `| sort`",
    ),
    rec("min_max_by", "aggregation", "[min_by(.score).id, max_by(.score).id]", "-c"),
    rec("add_numbers", "aggregation", "map(.score) | add"),
    rec(
        "reduce_sum",
        "aggregation",
        "reduce .[] as $r (0; . + $r.age)",
        yq=".[] as $r ireduce (0; . + $r.age)",
    ),
    rec(
        "reduce_object",
        "aggregation",
        "reduce .[] as $r ({}; .[$r.addr.city] += 1)",
        "-c",
        yq=".[] as $r ireduce ({}; .[$r.addr.city] += 1)",
    ),
    Case(
        "reduce_array_append",
        "aggregation",
        "null",
        ("-n", "reduce range({n}) as $i ([]; . + [$i]) | length"),
        note="no input file; N = row count of the size",
    ),
    rec("limit_early_exit", "aggregation", "[limit(10; .[])] | map(.id)", "-c"),
    rec("first_match", "aggregation", "first(.[] | select(.age == 42)) | .id"),
    # strings
    rec(
        "split_join",
        "strings",
        '.[] | .notes | split(" ") | join("-")',
        "-r",
        yq=True,
        output="text",
    ),
    rec("test_regex", "strings", EMAIL_REGEX_QUERY, yq=True),
    rec(
        "ascii_downcase",
        "strings",
        ".[] | .name | ascii_downcase",
        "-r",
        yq=".[] | .name | downcase",
        output="text",
    ),
    rec("base64", "strings", ".[] | .email | @base64", "-r", yq=True, output="text"),
    rec("tostring_objects", "strings", ".[] | .addr | tostring", "-r", output="text"),
    rec("tojson_fromjson", "strings", "[.[] | tojson | fromjson | .score] | add"),
    rec(
        "interpolation",
        "strings",
        INTERPOLATION_QUERY,
        "-r",
        output="text",
        sizes=LARGE_TIER,
    ),
    rec(
        "ltrimstr",
        "strings",
        '.[] | .created | ltrimstr("2021-") | rtrimstr("Z")',
        "-r",
        output="text",
    ),
    rec(
        "csv_render",
        "strings",
        ".[] | [.id, .name, .age, .score, .addr.city] | @csv",
        "-r",
        yq=True,
        output="text",
    ),
    rec(
        "tsv_render",
        "strings",
        ".[] | [.id, .name, .email, .notes] | @tsv",
        "-r",
        yq=True,
        output="text",
    ),
    # numbers
    rec("floor_sum", "numbers", "map(.addr.geo.lat | floor) | add"),
    rec("sqrt_sum", "numbers", "map(.score | sqrt) | add"),
    rec("arith_map", "numbers", "map(.age * 2 + .score / 3 - 1)", "-c"),
    rec("min_max", "numbers", "map(.score) | [min, max]", "-c", yq=True),
    # JSONL
    rec(
        "jsonl_select",
        "jsonl",
        JSONL_SELECT_QUERY,
        "-c",
        yq=True,
        dataset=RECORDS_JSONL,
        sizes=LARGE_TIER,
    ),
    rec("jsonl_slurp_length", "jsonl", "length", "-s", dataset=RECORDS_JSONL),
    Case(
        "jsonl_stream_select",
        "jsonl",
        RECORDS_JSONL,
        ("--line-stream", "-c", JSONL_SELECT_QUERY, "{input}"),
        jq=("-c", JSONL_SELECT_QUERY, "{input}"),
        sizes=LARGE_TIER,
        note="aq --line-stream mode; jq runs its default per-document mode as the baseline",
    ),
    rec(
        "jsonl_compact",
        "jsonl",
        ".",
        "-c",
        yq=True,
        yq_flags=("-I0",),
        dataset=RECORDS_JSONL,
        output="text",
    ),
    # format conversion
    Case(
        "yaml_to_json",
        "formats",
        "records-yaml",
        ("-o", "json", "-c", ".", "{input}"),
        jq=None,
        yq=("-o", "json", ".", "{input}"),
        reference="custom",
        custom_reference=("-c", ".", "{json}"),
        sizes=("medium",),
        yq_sizes=("medium",),
        note="checked against jq -c over the same records as JSON; "
        "yq prints indented JSON since its -I0 encoder is far slower",
    ),
    Case(
        "yaml_identity",
        "formats",
        "records-yaml",
        (".", "{input}"),
        jq=None,
        yq=(".", "{input}"),
        output="none",
        sizes=("medium",),
        yq_sizes=("medium",),
    ),
    Case(
        "json_to_yaml",
        "formats",
        RECORDS_JSON,
        ("-o", "yaml", ".", "{input}"),
        jq=None,
        yq=("-p", "json", "-o", "yaml", ".", "{input}"),
        output="none",
        yq_sizes=("small", "medium"),
    ),
    Case(
        "csv_to_json",
        "formats",
        "records-csv",
        ("-o", "json", "-c", ".", "{input}"),
        jq=("-R", "-c", 'split(",")', "{input}"),
        sizes=LARGE_TIER,
        note="aq reads CSV rows as string arrays; jq splits raw lines (fields contain no quotes/commas)",
    ),
    Case(
        "toml_to_json",
        "formats",
        "records-toml",
        ("-o", "json", "-c", ".", "{input}"),
        jq=None,
        yq=("-p", "toml", "-o", "json", ".", "{input}"),
        reference="yq",
        note="checked against yq, which only runs at small",
    ),
    # startup
    Case(
        "null_input",
        "startup",
        "null",
        ("-n", "1"),
        yq=("-n", "1"),
        sizes=(NO_SIZE,),
        yq_sizes=(NO_SIZE,),
    ),
    Case(
        "tiny_input",
        "startup",
        "tiny",
        (".a", "{input}"),
        yq=("-p", "json", "-o", "json", ".a", "{input}"),
        sizes=(NO_SIZE,),
        yq_sizes=(NO_SIZE,),
    ),
    # deep nesting (yq is n/a: it takes >10s past depth ~5000)
    Case(
        "deep_array_identity",
        "deep",
        "deep-array",
        ("-c", ".", "{input}"),
        output="text",
        sizes=(NO_SIZE,),
        note=f"depth {DEEP_ARRAY_DEPTH}",
    ),
    Case(
        "deep_object_identity",
        "deep",
        "deep-object",
        ("-c", ".", "{input}"),
        output="text",
        sizes=(NO_SIZE,),
        note=f"depth {DEEP_OBJECT_DEPTH}",
    ),
    Case(
        "deep_object_tojson_fromjson",
        "deep",
        "deep-object",
        ("-c", "tojson | fromjson", "{input}"),
        output="text",
        sizes=(NO_SIZE,),
    ),
    Case(
        "deep_forest_identity",
        "deep",
        "deep-forest",
        ("-c", ".", "{input}"),
        output="text",
        sizes=(NO_SIZE,),
        note=f"{FOREST_TREES} trees of depth {FOREST_DEPTH}; compact, pretty output is ~300MB of indentation",
    ),
    Case(
        "deep_forest_tojson_fromjson",
        "deep",
        "deep-forest",
        ("-c", "map(tojson | fromjson)", "{input}"),
        output="text",
        sizes=(NO_SIZE,),
    ),
]
CATEGORY_ORDER = (
    "parse+print",
    "filter",
    "aggregation",
    "strings",
    "numbers",
    "jsonl",
    "formats",
    "startup",
    "deep",
)


# --------------------------------------------------------------------------- data


def make_record(rng: random.Random, i: int) -> dict[str, Any]:
    first = rng.choice(FIRST_NAMES)
    last = rng.choice(LAST_NAMES)
    created = datetime(2020, 1, 1, tzinfo=timezone.utc) + timedelta(
        seconds=rng.randrange(5 * 365 * 86400)
    )
    lat = round(rng.uniform(-90, 90), 5) or 0.5
    lon = round(rng.uniform(-180, 180), 5) or 0.5
    return {
        "id": i,
        "name": f"{first} {last}",
        "age": rng.randint(18, 90),
        "email": f"{first.lower()}.{last.lower()}{i}@{rng.choice(DOMAINS)}",
        "active": rng.random() < 0.6,
        "tags": rng.sample(TAGS, rng.randint(0, 4)),
        "addr": {
            "city": rng.choice(CITIES),
            "zip": f"{rng.randint(1000, 99999):05d}",
            "geo": {"lat": lat, "lon": lon},
        },
        "score": round(rng.uniform(0, 100), 2) or 0.5,
        "created": created.strftime("%Y-%m-%dT%H:%M:%SZ"),
        "notes": " ".join(rng.choices(WORDS, k=rng.randint(8, 24))).capitalize() + ".",
    }


def generate_records(rows: int) -> list[dict[str, Any]]:
    rng = random.Random(f"{SEED}:{rows}")
    return [make_record(rng, i) for i in range(rows)]


def compact(value: Any) -> str:
    return json.dumps(value, separators=(",", ":"), ensure_ascii=False)


def write_records_json(path: Path, records: list[dict[str, Any]]) -> None:
    with path.open("w", encoding="utf-8") as handle:
        handle.write("[\n")
        handle.write(",\n".join(compact(record) for record in records))
        handle.write("\n]\n")


def write_records_jsonl(path: Path, records: list[dict[str, Any]]) -> None:
    with path.open("w", encoding="utf-8") as handle:
        for record in records:
            handle.write(compact(record) + "\n")


def yaml_scalar(value: Any) -> str:
    # JSON strings, numbers and booleans are valid YAML flow scalars.
    return json.dumps(value, ensure_ascii=False)


def write_yaml_mapping(
    lines: list[str], mapping: dict[str, Any], indent: str, first_prefix: str
) -> None:
    prefix = first_prefix
    for key, value in mapping.items():
        if isinstance(value, dict):
            lines.append(f"{prefix}{key}:")
            write_yaml_mapping(lines, value, indent + "  ", indent + "  ")
        elif isinstance(value, list):
            if value:
                lines.append(f"{prefix}{key}:")
                lines.extend(f"{indent}  - {yaml_scalar(item)}" for item in value)
            else:
                lines.append(f"{prefix}{key}: []")
        else:
            lines.append(f"{prefix}{key}: {yaml_scalar(value)}")
        prefix = indent


def write_records_yaml(path: Path, records: list[dict[str, Any]]) -> None:
    lines: list[str] = []
    for record in records:
        write_yaml_mapping(lines, record, "  ", "- ")
    path.write_text("\n".join(lines) + "\n", encoding="utf-8")


CSV_COLUMNS = (
    "id",
    "name",
    "age",
    "email",
    "active",
    "city",
    "zip",
    "lat",
    "lon",
    "score",
    "created",
)


def write_records_csv(path: Path, records: list[dict[str, Any]]) -> None:
    with path.open("w", encoding="utf-8", newline="") as handle:
        writer = csv.writer(handle, lineterminator="\n", quoting=csv.QUOTE_MINIMAL)
        writer.writerow(CSV_COLUMNS)
        for r in records:
            writer.writerow(
                (
                    r["id"],
                    r["name"],
                    r["age"],
                    r["email"],
                    "true" if r["active"] else "false",
                    r["addr"]["city"],
                    r["addr"]["zip"],
                    r["addr"]["geo"]["lat"],
                    r["addr"]["geo"]["lon"],
                    r["score"],
                    r["created"],
                )
            )


def write_records_toml(path: Path, records: list[dict[str, Any]]) -> None:
    """One config-style TOML document: a header table plus one table per service."""
    lines = [
        'title = "aq large benchmark config"',
        "version = 3",
        "",
        "[defaults]",
        'region = "eu-west-1"',
        "replicas = 2",
        "timeout_seconds = 30.5",
        'features = ["metrics", "tracing", "audit"]',
        "",
    ]
    for r in records:
        sid = f"svc-{r['id']:07d}"
        lines.extend(
            (
                f"[services.{sid}]",
                f"owner = {yaml_scalar(r['name'])}",
                f"contact = {yaml_scalar(r['email'])}",
                f"enabled = {'true' if r['active'] else 'false'}",
                f"port = {1024 + r['id'] % 60000}",
                f"weight = {r['score']}",
                f"tags = [{', '.join(yaml_scalar(tag) for tag in r['tags'])}]",
                f"created = {yaml_scalar(r['created'])}",
                "",
                f"[services.{sid}.location]",
                f"city = {yaml_scalar(r['addr']['city'])}",
                f"lat = {r['addr']['geo']['lat']}",
                f"lon = {r['addr']['geo']['lon']}",
                "",
            )
        )
    path.write_text("\n".join(lines), encoding="utf-8")


def write_deep_array(path: Path) -> None:
    path.write_text(
        "[" * DEEP_ARRAY_DEPTH + "1" + "]" * DEEP_ARRAY_DEPTH + "\n", encoding="utf-8"
    )


def write_deep_object(path: Path) -> None:
    path.write_text(
        '{"a":' * DEEP_OBJECT_DEPTH + "1" + "}" * DEEP_OBJECT_DEPTH + "\n",
        encoding="utf-8",
    )


def write_deep_forest(path: Path) -> None:
    rng = random.Random(f"{SEED}:forest")
    trees = []
    for tree in range(FOREST_TREES):
        opening: list[str] = []
        closing: list[str] = []
        for level in range(FOREST_DEPTH):
            if rng.random() < 0.5:
                opening.append(f'{{"k{level % 7}":')
                closing.append("}")
            else:
                opening.append(f"[{level},")
                closing.append("]")
        trees.append("".join(opening) + f'"leaf-{tree}"' + "".join(reversed(closing)))
    path.write_text("[\n" + ",\n".join(trees) + "\n]\n", encoding="utf-8")


RECORD_WRITERS = {
    "records-json": ("json", write_records_json),
    "records-jsonl": ("jsonl", write_records_jsonl),
    "records-yaml": ("yaml", write_records_yaml),
    "records-csv": ("csv", write_records_csv),
    "records-toml": ("toml", write_records_toml),
}
STATIC_WRITERS = {
    "deep-array": write_deep_array,
    "deep-object": write_deep_object,
    "deep-forest": write_deep_forest,
    "tiny": lambda path: path.write_text(
        '{"a":1,"b":[true,null,"x"]}\n', encoding="utf-8"
    ),
}


def records_path(data_dir: Path, dataset: str, size: str) -> Path:
    ext = RECORD_WRITERS[dataset][0]
    return data_dir / f"v{DATA_VERSION}-{dataset}-{size}-{SIZES[size]}.{ext}"


def dataset_path(data_dir: Path, dataset: str, size: str) -> Path | None:
    if dataset == "null":
        return None
    if dataset in RECORD_WRITERS:
        return records_path(data_dir, dataset, size)
    return data_dir / f"v{DATA_VERSION}-{dataset}.json"


def write_atomic(path: Path, writer: Any, *args: Any) -> None:
    tmp = path.with_name(path.name + ".tmp")
    writer(tmp, *args)
    tmp.replace(path)


def ensure_datasets(data_dir: Path, needed: set[tuple[str, str]]) -> dict[str, Any]:
    """Generate missing datasets; returns {path: {rows, bytes}} for everything needed."""
    data_dir.mkdir(parents=True, exist_ok=True)
    by_size: dict[str, set[str]] = {}
    for dataset, size in needed:
        if dataset in RECORD_WRITERS:
            by_size.setdefault(size, set()).add(dataset)
        elif dataset in STATIC_WRITERS:
            path = data_dir / f"v{DATA_VERSION}-{dataset}.json"
            if not path.exists():
                print(f"generating {path.name}", file=sys.stderr, flush=True)
                write_atomic(path, STATIC_WRITERS[dataset])
    for size, datasets in sorted(by_size.items()):
        missing = [
            d for d in sorted(datasets) if not records_path(data_dir, d, size).exists()
        ]
        if not missing:
            continue
        print(
            f"generating {size} ({SIZES[size]} rows): {', '.join(missing)}",
            file=sys.stderr,
            flush=True,
        )
        records = generate_records(SIZES[size])
        for dataset in missing:
            path = records_path(data_dir, dataset, size)
            write_atomic(path, RECORD_WRITERS[dataset][1], records)
    info: dict[str, Any] = {}
    for dataset, size in sorted(needed):
        path = dataset_path(data_dir, dataset, size)
        if path is None:
            continue
        info[path.name] = {
            "dataset": dataset,
            "size": size,
            "rows": SIZES.get(size),
            "bytes": path.stat().st_size,
        }
    return info


# --------------------------------------------------------------------------- running


@dataclass
class RunResult:
    status: str  # ok | error | timeout
    seconds: float
    max_rss_kb: int | None
    returncode: int | None
    stderr_tail: str = ""


PR_SET_CHILD_SUBREAPER = 36


def enable_subreaper() -> bool:
    """Become a child subreaper so orphaned grandchildren are reparented to us.

    Linux records the pre-exec address space's high-water mark in the exec'd process's
    ru_maxrss. A child forked (or vforked) from this Python process therefore reports at
    least Python's own RSS. To get a tool's real peak RSS we fork it from a tiny `sh`
    instead, let `sh` exit, and wait4() the reparented tool directly.
    """
    try:
        import ctypes

        libc = ctypes.CDLL(None, use_errno=True)
        return libc.prctl(PR_SET_CHILD_SUBREAPER, 1, 0, 0, 0) == 0
    except (OSError, AttributeError):
        return False


def wait_with_timeout(pid: int, timeout: float) -> tuple[int, Any, bool]:
    pidfd = os.pidfd_open(pid)
    try:
        ready, _, _ = select.select([pidfd], [], [], timeout)
        if not ready:
            signal.pidfd_send_signal(pidfd, signal.SIGKILL)
        _, status, usage = os.wait4(pid, 0)
    finally:
        os.close(pidfd)
    return status, usage, not ready


def run_command(
    command: list[str], stdout_path: Path | None, timeout: float, measure_rss: bool
) -> RunResult:
    """Run one child and time it. With measure_rss, spawn via sh (see enable_subreaper)
    so ru_maxrss from wait4 is the tool's own peak; that path adds a fork, so it is only
    used for the untimed warmup/capture run."""
    with (
        tempfile.TemporaryFile() as stderr_file,
        open(stdout_path or os.devnull, "wb") as stdout_file,
    ):
        proc: subprocess.Popen[bytes] | None = None
        start = time.perf_counter()
        if measure_rss:
            read_fd, write_fd = os.pipe()
            shell = subprocess.Popen(
                [
                    SHELL,
                    "-c",
                    f'"$@" {write_fd}>&- & echo $! >&{write_fd}',
                    "sh",
                    *command,
                ],
                stdin=subprocess.DEVNULL,
                stdout=stdout_file,
                stderr=stderr_file,
                pass_fds=(write_fd,),
            )
            os.close(write_fd)
            with os.fdopen(read_fd) as pid_pipe:
                pid = int(pid_pipe.read().strip())
            shell.wait()
        else:
            proc = subprocess.Popen(
                command,
                stdin=subprocess.DEVNULL,
                stdout=stdout_file,
                stderr=stderr_file,
            )
            pid = proc.pid
        status, usage, timed_out = wait_with_timeout(pid, timeout)
        elapsed = time.perf_counter() - start
        returncode = os.waitstatus_to_exitcode(status)
        if proc is not None:
            proc.returncode = returncode  # already reaped, keep Popen from waiting
        stderr_file.seek(0)
        stderr = stderr_file.read()[-2000:].decode("utf-8", "replace")
    rss = usage.ru_maxrss if measure_rss else None
    if timed_out:
        return RunResult("timeout", elapsed, rss, None, stderr)
    if returncode != 0:
        return RunResult("error", elapsed, rss, returncode, stderr)
    return RunResult("ok", elapsed, rss, returncode, stderr)


def substitute(part: str, values: dict[str, str]) -> str:
    for key, value in values.items():
        part = part.replace(f"{{{key}}}", value)
    return part


def build_command(
    binary: str, template: tuple[str, ...], case: Case, size: str, data_dir: Path
) -> list[str]:
    values = {
        "input": str(dataset_path(data_dir, case.dataset, size) or ""),
        "json": str(records_path(data_dir, RECORDS_JSON, size))
        if size in SIZES
        else "",
        "n": str(SIZES.get(size, 0)),
    }
    return [binary] + [substitute(part, values) for part in template]


def summarize_samples(runs: list[RunResult], rss_kb: int | None) -> dict[str, Any]:
    seconds = [run.seconds for run in runs]
    return {
        "samples_seconds": seconds,
        "min_seconds": min(seconds),
        "median_seconds": statistics.median(seconds),
        "max_rss_mb": rss_kb / 1024 if rss_kb is not None else None,
    }


# --------------------------------------------------------------------------- correctness


def parse_json_stream(data: bytes) -> list[Any]:
    text = data.decode("utf-8")
    decoder = json.JSONDecoder()
    values: list[Any] = []
    index = 0
    length = len(text)
    while True:
        while index < length and text[index] in " \t\r\n":
            index += 1
        if index >= length:
            return values
        value, index = decoder.raw_decode(text, index)
        values.append(value)


def json_equal(left: Any, right: Any) -> bool:
    if isinstance(left, bool) or isinstance(right, bool):
        return type(left) is type(right) and left == right
    if isinstance(left, (int, float)) and isinstance(right, (int, float)):
        return left == right
    if isinstance(left, list) and isinstance(right, list):
        return len(left) == len(right) and all(
            json_equal(a, b) for a, b in zip(left, right)
        )
    if isinstance(left, dict) and isinstance(right, dict):
        return left.keys() == right.keys() and all(
            json_equal(left[k], right[k]) for k in left
        )
    return type(left) is type(right) and left == right


def snippet(data: bytes, offset: int) -> str:
    start = max(0, offset - 60)
    return data[start : offset + 60].decode("utf-8", "replace")


def first_difference(left: bytes, right: bytes) -> int:
    limit = min(len(left), len(right))
    step = 1 << 16
    base = 0
    while base < limit and left[base : base + step] == right[base : base + step]:
        base += step
    for index in range(base, min(limit, base + step)):
        if left[index] != right[index]:
            return index
    return limit


def compare_outputs(kind: str, aq_out: Path, ref_out: Path) -> dict[str, Any]:
    aq_bytes = aq_out.read_bytes()
    ref_bytes = ref_out.read_bytes()
    if aq_bytes == ref_bytes:
        return {"status": "match"}
    if kind == "json":
        try:
            aq_values = parse_json_stream(aq_bytes)
            ref_values = parse_json_stream(ref_bytes)
        except (ValueError, RecursionError) as error:
            return {
                "status": "mismatch",
                "detail": f"could not parse output as JSON: {error}",
            }
        if len(aq_values) == len(ref_values) and all(
            json_equal(a, b) for a, b in zip(aq_values, ref_values)
        ):
            return {"status": "match", "detail": "semantically equal, bytes differ"}
        detail = f"{len(aq_values)} aq values vs {len(ref_values)} reference values"
        for index, (a, b) in enumerate(zip(aq_values, ref_values)):
            if not json_equal(a, b):
                detail = f"value #{index} differs: aq={compact(a)[:200]} ref={compact(b)[:200]}"
                break
        return {"status": "mismatch", "detail": detail}
    offset = first_difference(aq_bytes, ref_bytes)
    return {
        "status": "mismatch",
        "detail": (
            f"bytes differ at offset {offset} (aq {len(aq_bytes)} bytes, ref {len(ref_bytes)} bytes); "
            f"aq: {snippet(aq_bytes, offset)!r} ref: {snippet(ref_bytes, offset)!r}"
        ),
    }


# --------------------------------------------------------------------------- driver


@dataclass
class Tool:
    name: str
    binary: str
    version: str


@dataclass
class Job:
    case: Case
    size: str
    commands: dict[str, list[str]] = field(default_factory=dict)


def resolve_binary(raw: str | None, repo_root: Path) -> str | None:
    if not raw:
        return None
    if "/" not in raw:
        return shutil.which(raw)
    path = Path(raw)
    if not path.is_absolute():
        path = repo_root / path
    return str(path) if path.exists() and os.access(path, os.X_OK) else None


def read_version(binary: str) -> str:
    try:
        result = subprocess.run(
            [binary, "--version"],
            capture_output=True,
            text=True,
            timeout=10,
            check=False,
        )
    except (OSError, subprocess.TimeoutExpired):
        return "unknown"
    return (
        (result.stdout or result.stderr).strip().splitlines()[0]
        if (result.stdout or result.stderr)
        else "unknown"
    )


def machine_info() -> dict[str, Any]:
    cpu = "unknown"
    try:
        for line in Path("/proc/cpuinfo").read_text().splitlines():
            if line.startswith("model name"):
                cpu = line.split(":", 1)[1].strip()
                break
    except OSError:
        pass
    mem_gb: float | None = None
    try:
        for line in Path("/proc/meminfo").read_text().splitlines():
            if line.startswith("MemTotal:"):
                mem_gb = int(line.split()[1]) / 1024 / 1024
                break
    except OSError:
        pass
    return {
        "cpu": cpu,
        "nproc": os.cpu_count(),
        "kernel": platform.release(),
        "os": platform.system(),
        "mem_total_gb": mem_gb,
        "python": platform.python_version(),
        "loadavg_start": os.getloadavg(),
    }


def tool_sizes(case: Case, tool: str) -> tuple[str, ...]:
    if tool == "yq":
        return case.yq_sizes if case.yq else ()
    if tool in JQ_LIKE:
        return case.sizes if case.jq else ()
    return case.sizes


def tool_template(case: Case, tool: str) -> tuple[str, ...] | None:
    if tool == "aq":
        return case.aq
    if tool in JQ_LIKE:
        return case.aq if case.jq == SAME_AS_AQ else case.jq
    return case.yq


def run_job(
    job: Job,
    args: argparse.Namespace,
    out_dir: Path,
    data_dir: Path,
) -> dict[str, Any]:
    case, size = job.case, job.size
    results: dict[str, Any] = {}
    outputs: dict[str, Path] = {}
    live: list[str] = []

    # The warmup run doubles as the output capture for the correctness check and as the
    # peak-RSS sample; it is not timed.
    rss: dict[str, int | None] = {}
    for name, command in job.commands.items():
        out_path = out_dir / f"{case.name}-{size}-{name}.out"
        warm = run_command(command, out_path, args.timeout, measure_rss=args.subreaper)
        rss[name] = warm.max_rss_kb
        outputs[name] = out_path
        if warm.status != "ok":
            results[name] = {
                "status": warm.status,
                "returncode": warm.returncode,
                "stderr_tail": warm.stderr_tail,
                "seconds": warm.seconds,
            }
        else:
            live.append(name)
            results[name] = {"status": "ok", "runs": []}

    # Measured runs, round-robin across tools so drift hits every tool equally.
    for _ in range(args.runs):
        for name in list(live):
            run = run_command(job.commands[name], None, args.timeout, measure_rss=False)
            if run.status != "ok":
                results[name] = {
                    "status": run.status,
                    "returncode": run.returncode,
                    "stderr_tail": run.stderr_tail,
                    "seconds": run.seconds,
                }
                live.remove(name)
            else:
                results[name]["runs"].append(run)
    for name in live:
        runs = results[name].pop("runs")
        results[name].update(summarize_samples(runs, rss[name]))

    check = correctness(case, size, results, outputs, args, out_dir, data_dir)
    for path in outputs.values():
        path.unlink(missing_ok=True)

    return {
        "case": case.name,
        "category": case.category,
        "size": size,
        "dataset": case.dataset,
        "note": case.note,
        "commands": {
            name: shlex.join(command) for name, command in job.commands.items()
        },
        "results": results,
        "aq_over_jq": median_ratio(results.get("aq"), results.get("jq")),
        "aq_over": {
            tool: ratio
            for tool in COMPARED
            if (ratio := median_ratio(results.get("aq"), results.get(tool))) is not None
        },
        "check": check,
    }


def median_ratio(
    numerator: dict[str, Any] | None, denominator: dict[str, Any] | None
) -> float | None:
    if not numerator or not denominator:
        return None
    if numerator["status"] != "ok" or denominator["status"] != "ok":
        return None
    return numerator["median_seconds"] / denominator["median_seconds"]


def correctness(
    case: Case,
    size: str,
    results: dict[str, Any],
    outputs: dict[str, Path],
    args: argparse.Namespace,
    out_dir: Path,
    data_dir: Path,
) -> dict[str, Any]:
    if case.output == "none":
        return {"status": "unchecked", "detail": "no reference for this output format"}
    if results.get("aq", {}).get("status") != "ok":
        return {"status": "aq_failed"}
    if case.reference == "custom" and case.custom_reference:
        jq_binary = args.resolved_jq
        if not jq_binary:
            return {"status": "unchecked", "detail": "jq unavailable"}
        command = build_command(jq_binary, case.custom_reference, case, size, data_dir)
        ref_path = out_dir / f"{case.name}-{size}-reference.out"
        run = run_command(command, ref_path, args.timeout, measure_rss=False)
        try:
            if run.status != "ok":
                return {"status": "unchecked", "detail": f"reference {run.status}"}
            outcome = compare_outputs(case.output, outputs["aq"], ref_path)
        finally:
            ref_path.unlink(missing_ok=True)
        outcome["reference"] = shlex.join(command)
        return outcome
    reference = case.reference
    if reference not in outputs or results.get(reference, {}).get("status") != "ok":
        return {
            "status": "unchecked",
            "detail": f"no successful {reference} run at this size",
        }
    outcome = compare_outputs(case.output, outputs["aq"], outputs[reference])
    outcome["reference"] = reference
    return outcome


# --------------------------------------------------------------------------- report


def fmt_time(seconds: float | None) -> str:
    if seconds is None:
        return "n/a"
    if seconds < 1:
        return f"{seconds * 1000:.1f}ms" if seconds < 0.1 else f"{seconds * 1000:.0f}ms"
    return f"{seconds:.2f}s"


def fmt_ratio(ratio: float | None) -> str:
    return "n/a" if ratio is None else f"{ratio:.2f}x"


def fmt_rss(result: dict[str, Any] | None) -> str:
    if not result or result.get("status") != "ok" or result.get("max_rss_mb") is None:
        return "n/a"
    mb = result["max_rss_mb"]
    return f"{mb:.0f}MB" if mb >= 10 else f"{mb:.1f}MB"


def fmt_cell(result: dict[str, Any] | None, with_min: bool = False) -> str:
    if not result:
        return "n/a"
    if result.get("status") != "ok":
        return result["status"].upper()
    text = fmt_time(result["median_seconds"])
    if with_min:
        text += f" ({fmt_time(result['min_seconds'])})"
    return text


def geomean(values: list[float]) -> float | None:
    return math.exp(statistics.fmean(math.log(v) for v in values)) if values else None


def compared_geomeans(rows: Iterable[dict[str, Any]]) -> dict[str, dict[str, Any]]:
    values: dict[str, list[float]] = {tool: [] for tool in COMPARED}
    for row in rows:
        for tool, ratio in row["aq_over"].items():
            values[tool].append(ratio)
    return {
        tool: {"pairs": len(ratios), "geomean": geomean(ratios)}
        for tool, ratios in values.items()
        if ratios
    }


def summarize(rows: list[dict[str, Any]], tolerance: float) -> dict[str, Any]:
    ratios = [row for row in rows if row["aq_over_jq"] is not None]
    per_category = {}
    for category in CATEGORY_ORDER:
        values = [row["aq_over_jq"] for row in ratios if row["category"] == category]
        per_category[category] = {
            "cases": len(values),
            "geomean_aq_over_jq": geomean(values),
            "geomean_aq_over": compared_geomeans(
                row for row in rows if row["category"] == category
            ),
        }
    per_size = {}
    for size in (*ALL_SIZES, NO_SIZE):
        values = [row["aq_over_jq"] for row in ratios if row["size"] == size]
        if values:
            per_size[size] = {
                "cases": len(values),
                "geomean_aq_over_jq": geomean(values),
            }
    ordered = sorted(ratios, key=lambda row: row["aq_over_jq"])
    failures = [
        {
            "case": row["case"],
            "size": row["size"],
            "tool": tool,
            **{k: v for k, v in result.items() if k != "runs"},
        }
        for row in rows
        for tool, result in row["results"].items()
        if result.get("status") != "ok"
    ]
    return {
        "compared": len(ratios),
        "geomean_aq_over_jq": geomean([row["aq_over_jq"] for row in ratios]),
        "geomean_aq_over": compared_geomeans(rows),
        "aq_faster": sum(1 for row in ratios if row["aq_over_jq"] < 1 - tolerance),
        "aq_slower": sum(1 for row in ratios if row["aq_over_jq"] > 1 + tolerance),
        "roughly_equal": sum(
            1 for row in ratios if abs(row["aq_over_jq"] - 1) <= tolerance
        ),
        "tolerance": tolerance,
        "per_category": per_category,
        "per_size": per_size,
        "biggest_wins": [
            (row["case"], row["size"], row["aq_over_jq"]) for row in ordered[:8]
        ],
        "biggest_losses": [
            (row["case"], row["size"], row["aq_over_jq"])
            for row in reversed(ordered[-8:])
        ],
        "mismatches": [
            {
                "case": row["case"],
                "size": row["size"],
                "command": row["commands"].get("aq"),
                **row["check"],
            }
            for row in rows
            if row["check"]["status"] == "mismatch"
        ],
        "failures": failures,
    }


def render_markdown(report: dict[str, Any]) -> str:
    machine = report["machine"]
    summary = report["summary"]
    tools = report["tools"]
    extra_tools = [tool for tool in ("jq-master", *COMPARED) if tool in tools]
    lines = [
        "## aq Large-Input Benchmark",
        "",
        (
            "Generated by `scripts/large_benchmark.py`. Wall times are the median of the "
            "measured runs (minimum in parentheses for aq and jq). RSS is the tool "
            "process's own peak resident set (ru_maxrss from wait4, sampled on the warmup "
            "run). aq/jq below `1.00x` means aq is faster."
        ),
        "",
        f"- Date: `{report['date']}`",
        (
            f"- Machine: `{machine['cpu']}`, `{machine['nproc']}` threads, "
            f"`{machine['mem_total_gb'] or 0:.0f}GB` RAM, kernel `{machine['kernel']}`"
        ),
        (
            f"- Load average at start: `{', '.join(f'{v:.1f}' for v in machine['loadavg_start'])}` "
            "(shared machine, expect roughly 10% noise)"
        ),
    ]
    for name, tool in tools.items():
        lines.append(f"- {name}: `{tool['version']}` (`{tool['binary']}`)")
    lines.extend(
        [
            (
                f"- Runs: 1 warmup (also the correctness capture and RSS sample) + "
                f"`{report['runs']}` measured, per-run timeout `{report['timeout_seconds']}s`"
            ),
            (
                "- Tiers: every records case runs at small and medium, a representative "
                "subset also at large; gojq and jaq run everywhere jq does (timed only, "
                "jq is the correctness reference); yq runs at small only (its JSON encoder is 10-50x "
                "slower than jq's) except for the YAML cases"
            ),
            f"- Benchmark wall time: `{report['wall_seconds']:.0f}s`",
            f"- Command: `{report['command']}`",
            "",
            "### Datasets",
            "",
            "| file | rows | size |",
            "| --- | ---: | ---: |",
        ]
    )
    for name, info in report["datasets"].items():
        rows = f"{info['rows']:,}" if info["rows"] else "-"
        lines.append(f"| `{name}` | {rows} | {info['bytes'] / 1_000_000:.2f}MB |")

    header = ["case", "size", "aq", "jq", "aq/jq"]
    header.extend(extra_tools)
    header.extend(["aq RSS", "jq RSS", "check"])
    for category in CATEGORY_ORDER:
        rows = [row for row in report["cases"] if row["category"] == category]
        if not rows:
            continue
        lines.extend(
            [
                "",
                f"### {category}",
                "",
                "| " + " | ".join(header) + " |",
                "| "
                + " | ".join(["---", "---"] + ["---:"] * (len(header) - 3) + ["---"])
                + " |",
            ]
        )
        for row in rows:
            res = row["results"]
            cells = [
                f"`{row['case']}`",
                row["size"],
                fmt_cell(res.get("aq"), True),
                fmt_cell(res.get("jq"), True),
                fmt_ratio(row["aq_over_jq"]),
            ]
            cells.extend(fmt_cell(res.get(tool)) for tool in extra_tools)
            cells.extend(
                [fmt_rss(res.get("aq")), fmt_rss(res.get("jq")), row["check"]["status"]]
            )
            lines.append("| " + " | ".join(cells) + " |")

    lines.extend(
        [
            "",
            "### Summary",
            "",
            (
                f"- Overall geometric mean aq/jq: "
                f"`{fmt_ratio(summary['geomean_aq_over_jq'])}` over "
                f"`{summary['compared']}` case/size pairs"
            ),
            (
                f"- aq faster: `{summary['aq_faster']}`, aq slower: "
                f"`{summary['aq_slower']}`, within {summary['tolerance'] * 100:.0f}%: "
                f"`{summary['roughly_equal']}`"
            ),
        ]
    )
    for tool, stats in summary["geomean_aq_over"].items():
        lines.append(
            f"- Geometric mean aq/{tool} (where {tool} succeeded): "
            f"`{fmt_ratio(stats['geomean'])}` over `{stats['pairs']}` pairs"
        )
    compared = [tool for tool in COMPARED if tool in summary["geomean_aq_over"]]
    lines.extend(
        [
            "",
            "| category | pairs | geomean aq/jq | "
            + " | ".join(f"geomean aq/{tool}" for tool in compared)
            + " |",
            "| --- | ---: | ---: |" + " ---: |" * len(compared),
        ]
    )
    for category, stats in summary["per_category"].items():
        others = stats["geomean_aq_over"]
        if stats["cases"] or others:
            cells = [
                fmt_ratio(others[tool]["geomean"]) if tool in others else "n/a"
                for tool in compared
            ]
            lines.append(
                f"| {category} | {stats['cases']} | {fmt_ratio(stats['geomean_aq_over_jq'])} | "
                + " | ".join(cells)
                + " |"
            )
    lines.extend(["", "| size | pairs | geomean aq/jq |", "| --- | ---: | ---: |"])
    for size, stats in summary["per_size"].items():
        lines.append(
            f"| {size} | {stats['cases']} | {fmt_ratio(stats['geomean_aq_over_jq'])} |"
        )
    lines.extend(["", "Biggest aq wins (aq/jq):", ""])
    lines.extend(
        f"- `{case}` ({size}): `{fmt_ratio(ratio)}`"
        for case, size, ratio in summary["biggest_wins"]
    )
    lines.extend(["", "Biggest aq losses (aq/jq):", ""])
    lines.extend(
        f"- `{case}` ({size}): `{fmt_ratio(ratio)}`"
        for case, size, ratio in summary["biggest_losses"]
    )

    lines.extend(["", "### Correctness Mismatches", ""])
    if summary["mismatches"]:
        for item in summary["mismatches"]:
            lines.append(
                f"- `{item['case']}` ({item['size']}) vs `{item.get('reference', '?')}`: {item.get('detail', '')}"
            )
            lines.append(f"  - `{item['command']}`")
    else:
        lines.append("- none")
    lines.extend(["", "### Timeouts and Errors", ""])
    if summary["failures"]:
        for item in summary["failures"]:
            tail = item.get("stderr_tail", "").strip().splitlines()
            lines.append(
                f"- `{item['case']}` ({item['size']}) {item['tool']}: `{item['status']}`"
                + (f" `{tail[-1][:200]}`" if tail else "")
            )
    else:
        lines.append("- none")

    lines.extend(
        [
            "",
            "### Case Definitions",
            "",
            "Commands as run for the first size of each case (paths point into the data dir).",
            "",
        ]
    )
    seen: set[str] = set()
    for row in report["cases"]:
        if row["case"] in seen:
            continue
        seen.add(row["case"])
        note = f" ({row['note']})" if row["note"] else ""
        lines.append(f"- `{row['case']}`{note}")
        for name, command in row["commands"].items():
            if name in JQ_LIKE and name != "jq":
                continue
            lines.append(f"  - {name}: `{command}`")
    return "\n".join(lines) + "\n"


# --------------------------------------------------------------------------- main


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Benchmark aq against jq/yq on large generated inputs."
    )
    parser.add_argument(
        "--aq-binary",
        default="target/release/aq",
        help="aq binary (relative to repo root).",
    )
    parser.add_argument("--jq-binary", default="jq", help="jq binary.")
    parser.add_argument(
        "--jq-master-binary",
        help="Optional jq master build, reported as an extra column.",
    )
    parser.add_argument(
        "--gojq-binary", default="gojq", help="gojq binary; skipped when missing."
    )
    parser.add_argument(
        "--jaq-binary", default="jaq", help="jaq binary; skipped when missing."
    )
    parser.add_argument(
        "--yq-binary", default="yq", help="mikefarah yq binary; skipped when missing."
    )
    parser.add_argument(
        "--data-dir",
        default="tmp/bench-data",
        help="Generated data cache (relative to repo root).",
    )
    parser.add_argument(
        "--sizes",
        default=",".join((*ALL_SIZES, NO_SIZE)),
        help=(
            "Comma-separated sizes to run: "
            f"{', '.join(f'{k}={v}' for k, v in SIZES.items())}, "
            f"and {NO_SIZE!r} for the fixed startup and deep-nesting cases."
        ),
    )
    parser.add_argument(
        "--only",
        action="append",
        default=[],
        help="Only run cases whose name contains this substring. Repeatable.",
    )
    parser.add_argument(
        "--runs", type=int, default=3, help="Measured runs per tool per case."
    )
    parser.add_argument(
        "--timeout", type=float, default=30.0, help="Per-run timeout in seconds."
    )
    parser.add_argument(
        "--tolerance",
        type=float,
        default=0.05,
        help="Relative band counted as roughly equal.",
    )
    parser.add_argument("--json-out", default="benchmarks/large-benchmark.json")
    parser.add_argument("--markdown-out", default="benchmarks/large-benchmark.md")
    return parser.parse_args()


def main() -> int:
    args = parse_args()
    repo_root = Path(__file__).resolve().parent.parent
    data_dir = Path(args.data_dir)
    if not data_dir.is_absolute():
        data_dir = repo_root / data_dir
    if args.runs < 1:
        print("--runs must be at least 1", file=sys.stderr)
        return 2
    sizes = [size.strip() for size in args.sizes.split(",") if size.strip()]
    unknown = [size for size in sizes if size not in SIZES and size != NO_SIZE]
    if unknown:
        print(f"unknown sizes: {', '.join(unknown)}", file=sys.stderr)
        return 2

    tools: dict[str, Tool] = {}
    for name, raw in (
        ("aq", args.aq_binary),
        ("jq", args.jq_binary),
        ("jq-master", args.jq_master_binary),
        ("gojq", args.gojq_binary),
        ("jaq", args.jaq_binary),
        ("yq", args.yq_binary),
    ):
        binary = resolve_binary(raw, repo_root)
        if binary:
            tools[name] = Tool(name, binary, read_version(binary))
        elif raw:
            print(f"{name}: not found at {raw!r}, skipping", file=sys.stderr)
    if "aq" not in tools:
        print(f"aq binary not found: {args.aq_binary}", file=sys.stderr)
        return 2
    args.resolved_jq = tools["jq"].binary if "jq" in tools else None
    args.subreaper = enable_subreaper()
    if not args.subreaper:
        print(
            "could not become a child subreaper; peak RSS will be n/a", file=sys.stderr
        )

    jobs: list[Job] = []
    for case in ALL_CASES:
        if args.only and not any(token in case.name for token in args.only):
            continue
        for size in case.sizes:
            if size not in sizes:
                continue
            job = Job(case, size)
            for name in TOOLS:
                template = tool_template(case, name)
                if (
                    name in tools
                    and template is not None
                    and size in tool_sizes(case, name)
                ):
                    job.commands[name] = build_command(
                        tools[name].binary, template, case, size, data_dir
                    )
            jobs.append(job)
    if not jobs:
        print("no cases selected", file=sys.stderr)
        return 2

    needed = {
        (job.case.dataset, job.size) for job in jobs if job.case.dataset != "null"
    }
    needed |= {
        ("records-json", job.size) for job in jobs if job.case.reference == "custom"
    }
    gen_start = time.perf_counter()
    datasets = ensure_datasets(data_dir, needed)
    print(
        f"datasets ready in {time.perf_counter() - gen_start:.1f}s",
        file=sys.stderr,
        flush=True,
    )

    out_dir = data_dir / "outputs"
    out_dir.mkdir(parents=True, exist_ok=True)
    machine = machine_info()
    start = time.perf_counter()
    rows = []
    for index, job in enumerate(jobs, start=1):
        job_start = time.perf_counter()
        row = run_job(job, args, out_dir, data_dir)
        rows.append(row)
        print(
            f"[{index}/{len(jobs)}] {job.case.name} ({job.size}) aq/jq={fmt_ratio(row['aq_over_jq'])} "
            f"check={row['check']['status']} {time.perf_counter() - job_start:.1f}s",
            file=sys.stderr,
            flush=True,
        )
    wall = time.perf_counter() - start

    report = {
        "date": datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M UTC"),
        "command": shlex.join(["scripts/large_benchmark.py", *sys.argv[1:]]),
        "machine": machine,
        "tools": {
            name: {"binary": tool.binary, "version": tool.version}
            for name, tool in tools.items()
        },
        "data_version": DATA_VERSION,
        "seed": SEED,
        "sizes": {size: SIZES[size] for size in sizes if size in SIZES},
        "datasets": datasets,
        "runs": args.runs,
        "timeout_seconds": args.timeout,
        "wall_seconds": wall,
        "cases": rows,
    }
    report["summary"] = summarize(rows, args.tolerance)

    json_out = repo_root / args.json_out
    markdown_out = repo_root / args.markdown_out
    json_out.parent.mkdir(parents=True, exist_ok=True)
    markdown_out.parent.mkdir(parents=True, exist_ok=True)
    json_out.write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")
    markdown = render_markdown(report)
    markdown_out.write_text(markdown, encoding="utf-8")
    print(markdown, end="")
    return 0


if __name__ == "__main__":
    sys.exit(main())
