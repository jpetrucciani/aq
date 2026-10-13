## yq vs aq Upstream Benchmark

- Sources: `https://raw.githubusercontent.com/jqlang/jq/master/tests/base64.test, https://raw.githubusercontent.com/jqlang/jq/master/tests/jq.test, https://raw.githubusercontent.com/jqlang/jq/master/tests/man.test, https://raw.githubusercontent.com/jqlang/jq/master/tests/manonig.test, https://raw.githubusercontent.com/jqlang/jq/master/tests/onig.test, https://raw.githubusercontent.com/jqlang/jq/master/tests/optional.test, https://raw.githubusercontent.com/jqlang/jq/master/tests/uri.test`
- Harvested direct success cases: `908`
- Warmup runs: `1`
- Measured runs: `3`
- Per-run timeout: `10.0s`
- yq binary: `yq`
- yq version: `yq (https://github.com/mikefarah/yq/) version v4.53.3`
- aq binary: `target/release/aq`
- aq version: `aq 0.2.0`
- Benchmark wall time: `33.9s`
- aq success cases: `908`
- yq success cases: `239`
- Compared overlap cases: `239`
- aq faster cases: `239`
- yq faster cases: `0`
- Roughly equal cases: `0`
- yq-incompatible or otherwise uncomparable cases: `669`
- Sum of yq medians: `1.373s`
- Sum of aq medians: `0.630s`
- Median aq/yq ratio: `0.46x`
- Geometric mean aq/yq ratio: `0.46x`

Interpretation: aq/yq ratios above `1.00x` mean aq is slower, below `1.00x` mean aq is faster.

Important: mikefarah/yq is not jq-compatible. This report benchmarks the overlap where `yq` happens to satisfy the jq upstream expected stdout. It is not a whole-language comparison.

### Biggest aq Speedups

- `https://raw.githubusercontent.com/jqlang/jq/master/tests/jq.test#338` `. * 100000 | [.[:10],.[-10:]]`, yq `9.63ms`, aq `2.55ms`, aq/yq `0.26x`
- `https://raw.githubusercontent.com/jqlang/jq/master/tests/man.test#116` `group_by(.foo)`, yq `7.21ms`, aq `2.18ms`, aq/yq `0.30x`
- `https://raw.githubusercontent.com/jqlang/jq/master/tests/jq.test#376` `{"k": {"a": 1, "b": 2}, "hello": 1} * .`, yq `8.63ms`, aq `2.85ms`, aq/yq `0.33x`
- `https://raw.githubusercontent.com/jqlang/jq/master/tests/jq.test#355` `.[] | .error = "no, it's OK"`, yq `9.20ms`, aq `3.08ms`, aq/yq `0.33x`
- `https://raw.githubusercontent.com/jqlang/jq/master/tests/jq.test#283` `[ 10 == 10, 10 != 10, 10 != 11, 10 == 11]`, yq `6.17ms`, aq `2.11ms`, aq/yq `0.34x`
- `https://raw.githubusercontent.com/jqlang/jq/master/tests/jq.test#123` `{"a":1} + {"b":2} + {"c":3}`, yq `7.00ms`, aq `2.44ms`, aq/yq `0.35x`
- `https://raw.githubusercontent.com/jqlang/jq/master/tests/jq.test#28` `.["foo"].bar`, yq `6.25ms`, aq `2.20ms`, aq/yq `0.35x`
- `https://raw.githubusercontent.com/jqlang/jq/master/tests/jq.test#102` `1 as $x | 2 as $y | [$x,$y,$x]`, yq `6.49ms`, aq `2.30ms`, aq/yq `0.35x`
- `https://raw.githubusercontent.com/jqlang/jq/master/tests/man.test#20` `.[:3]`, yq `5.35ms`, aq `1.91ms`, aq/yq `0.36x`
- `https://raw.githubusercontent.com/jqlang/jq/master/tests/jq.test#351` `unique`, yq `6.15ms`, aq `2.20ms`, aq/yq `0.36x`
- `https://raw.githubusercontent.com/jqlang/jq/master/tests/jq.test#129` `[10 * 20, 20 / .]`, yq `5.85ms`, aq `2.09ms`, aq/yq `0.36x`
- `https://raw.githubusercontent.com/jqlang/jq/master/tests/jq.test#124` `"asdf" + "jkl;" + . + . + .`, yq `5.89ms`, aq `2.13ms`, aq/yq `0.36x`
- `https://raw.githubusercontent.com/jqlang/jq/master/tests/man.test#64` `del(.foo)`, yq `6.36ms`, aq `2.31ms`, aq/yq `0.36x`
- `https://raw.githubusercontent.com/jqlang/jq/master/tests/man.test#45` `{"k": {"a": 1, "b": 2}} * {"k": {"a": 0,"c": 3}}`, yq `6.37ms`, aq `2.33ms`, aq/yq `0.37x`
- `https://raw.githubusercontent.com/jqlang/jq/master/tests/base64.test#5` `@base64d`, yq `5.88ms`, aq `2.16ms`, aq/yq `0.37x`

### Heaviest Overlap Cases

- `https://raw.githubusercontent.com/jqlang/jq/master/tests/jq.test#355` `.[] | .error = "no, it's OK"`, yq `9.20ms`, aq `3.08ms`, aq/yq `0.33x`
- `https://raw.githubusercontent.com/jqlang/jq/master/tests/jq.test#338` `. * 100000 | [.[:10],.[-10:]]`, yq `9.63ms`, aq `2.55ms`, aq/yq `0.26x`
- `https://raw.githubusercontent.com/jqlang/jq/master/tests/jq.test#376` `{"k": {"a": 1, "b": 2}, "hello": 1} * .`, yq `8.63ms`, aq `2.85ms`, aq/yq `0.33x`
- `https://raw.githubusercontent.com/jqlang/jq/master/tests/man.test#65` `del(.[1, 2])`, yq `7.20ms`, aq `3.97ms`, aq/yq `0.55x`
- `https://raw.githubusercontent.com/jqlang/jq/master/tests/man.test#115` `sort_by(.foo, .bar)`, yq `7.80ms`, aq `3.30ms`, aq/yq `0.42x`
- `https://raw.githubusercontent.com/jqlang/jq/master/tests/uri.test#10` `@urid`, yq `7.18ms`, aq `3.56ms`, aq/yq `0.50x`
- `https://raw.githubusercontent.com/jqlang/jq/master/tests/man.test#68` `setpath(["a","b"]; 1)`, yq `7.63ms`, aq `3.05ms`, aq/yq `0.40x`
- `https://raw.githubusercontent.com/jqlang/jq/master/tests/uri.test#8` `@urid`, yq `6.97ms`, aq `3.69ms`, aq/yq `0.53x`
- `https://raw.githubusercontent.com/jqlang/jq/master/tests/jq.test#97` `[.[3:2], .[-5:4], .[:-2], .[-2:], .[3:3][1:], .[10:]]`, yq `7.28ms`, aq `3.36ms`, aq/yq `0.46x`
- `https://raw.githubusercontent.com/jqlang/jq/master/tests/man.test#113` `sort`, yq `6.93ms`, aq `3.56ms`, aq/yq `0.51x`
- `https://raw.githubusercontent.com/jqlang/jq/master/tests/onig.test#18` `[test("ā")]`, yq `7.00ms`, aq `3.48ms`, aq/yq `0.50x`
- `https://raw.githubusercontent.com/jqlang/jq/master/tests/man.test#176` `@base64d`, yq `7.04ms`, aq `3.33ms`, aq/yq `0.47x`
- `https://raw.githubusercontent.com/jqlang/jq/master/tests/man.test#73` `from_entries`, yq `7.20ms`, aq `3.13ms`, aq/yq `0.43x`
- `https://raw.githubusercontent.com/jqlang/jq/master/tests/onig.test#19` `capture("(?<a>[a-z]+)-(?<n>[0-9]+)")`, yq `6.66ms`, aq `3.65ms`, aq/yq `0.55x`
- `https://raw.githubusercontent.com/jqlang/jq/master/tests/man.test#74` `with_entries(.key |= "KEY_" + .)`, yq `7.00ms`, aq `3.24ms`, aq/yq `0.46x`

### Sample yq Incompatibilities

- `https://raw.githubusercontent.com/jqlang/jq/master/tests/base64.test#6` `@base64d`, yq `failed`, aq `passed`
- `https://raw.githubusercontent.com/jqlang/jq/master/tests/base64.test#9` `. | try @base64d catch .`, yq `failed`, aq `passed`
- `https://raw.githubusercontent.com/jqlang/jq/master/tests/base64.test#10` `. | try @base64d catch .`, yq `failed`, aq `passed`
- `https://raw.githubusercontent.com/jqlang/jq/master/tests/jq.test#5` `-1`, yq `failed`, aq `passed`
- `https://raw.githubusercontent.com/jqlang/jq/master/tests/jq.test#8` `{x:-1},{x:-.},{x:-.|abs}`, yq `failed`, aq `passed`
- `https://raw.githubusercontent.com/jqlang/jq/master/tests/jq.test#9` `"Aa\r\n\t\b\f\u03bc"`, yq `failed`, aq `passed`
- `https://raw.githubusercontent.com/jqlang/jq/master/tests/jq.test#11` `"inter\("pol" + "ation")"`, yq `failed`, aq `passed`
- `https://raw.githubusercontent.com/jqlang/jq/master/tests/jq.test#12` `@text,@json,([1,.]|@csv,@tsv),@html,(@uri|.,@urid),@sh,(@base64|.,@base64d)`, yq `failed`, aq `passed`
- `https://raw.githubusercontent.com/jqlang/jq/master/tests/jq.test#17` `@html "<b>\(.)</b>"`, yq `failed`, aq `passed`
- `https://raw.githubusercontent.com/jqlang/jq/master/tests/jq.test#19` `map(tojson)`, yq `failed`, aq `passed`
- `https://raw.githubusercontent.com/jqlang/jq/master/tests/jq.test#20` `[range(18) as $i | ("\"", "\\", "\u0001", "\u007f", "é", "😀") as $c | "abcdefghijklmnopq"[:$i] + $c + "abcdefghijklmnopq"[$i:] | (tojson | fromjson) == .] | all`, yq `failed`, aq `passed`
- `https://raw.githubusercontent.com/jqlang/jq/master/tests/jq.test#21` `{a: 1}`, yq `failed`, aq `passed`
- `https://raw.githubusercontent.com/jqlang/jq/master/tests/jq.test#22` `{a,b,(.d):.a,e:.b}`, yq `failed`, aq `passed`
- `https://raw.githubusercontent.com/jqlang/jq/master/tests/jq.test#23` `{"a",b,"a$\(1+1)"}`, yq `failed`, aq `passed`
- `https://raw.githubusercontent.com/jqlang/jq/master/tests/jq.test#30` `.e0, .E1, .E-1, .E+1`, yq `failed`, aq `passed`
- `https://raw.githubusercontent.com/jqlang/jq/master/tests/jq.test#35` `[.[]|.[1:3]?]`, yq `failed`, aq `passed`
- `https://raw.githubusercontent.com/jqlang/jq/master/tests/jq.test#36` `map(try .a[] catch ., try .a.[] catch ., .a[]?, .a.[]?)`, yq `failed`, aq `passed`
- `https://raw.githubusercontent.com/jqlang/jq/master/tests/jq.test#37` `try ["OK", (.[] | error)] catch ["KO", .]`, yq `failed`, aq `passed`
- `https://raw.githubusercontent.com/jqlang/jq/master/tests/jq.test#38` `try (.foo[-1] = 0) catch .`, yq `failed`, aq `passed`
- `https://raw.githubusercontent.com/jqlang/jq/master/tests/jq.test#39` `try (.foo[-2] = 0) catch .`, yq `failed`, aq `passed`
