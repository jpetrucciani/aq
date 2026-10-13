## jq vs aq Upstream Benchmark

- Sources: `https://raw.githubusercontent.com/jqlang/jq/master/tests/base64.test, https://raw.githubusercontent.com/jqlang/jq/master/tests/jq.test, https://raw.githubusercontent.com/jqlang/jq/master/tests/man.test, https://raw.githubusercontent.com/jqlang/jq/master/tests/manonig.test, https://raw.githubusercontent.com/jqlang/jq/master/tests/onig.test, https://raw.githubusercontent.com/jqlang/jq/master/tests/optional.test, https://raw.githubusercontent.com/jqlang/jq/master/tests/uri.test`
- Harvested direct success cases: `908`
- Warmup runs: `1`
- Measured runs: `3`
- Per-run timeout: `10.0s`
- jq binary: `tmp/jq-master/build/install-pure/bin/jq`
- jq version: `jq-master-69785bf-dirty`
- aq binary: `target/release/aq`
- aq version: `aq 0.2.0`
- Benchmark wall time: `22.1s`
- Compared cases: `862`
- aq faster cases: `9`
- jq faster cases: `834`
- Roughly equal cases: `19`
- Uncomparable cases: `46`
- Sum of jq medians: `1.640s`
- Sum of aq medians: `2.203s`
- Median aq/jq ratio: `1.37x`
- Geometric mean aq/jq ratio: `1.37x`

Interpretation: aq/jq ratios above `1.00x` mean aq is slower, below `1.00x` mean aq is faster.

### Biggest aq Slowdowns

- `https://raw.githubusercontent.com/jqlang/jq/master/tests/optional.test#1` `strftime("%A, %B %e, %Y")`, jq `1.55ms`, aq `3.25ms`, aq/jq `2.10x`
- `https://raw.githubusercontent.com/jqlang/jq/master/tests/jq.test#441` `import "shadow1" as f; import "shadow2" as f; import "shadow1" as e; [e::e, f::e]`, jq `1.61ms`, aq `3.28ms`, aq/jq `2.04x`
- `https://raw.githubusercontent.com/jqlang/jq/master/tests/jq.test#27` `.foo_bar`, jq `1.86ms`, aq `3.75ms`, aq/jq `2.02x`
- `https://raw.githubusercontent.com/jqlang/jq/master/tests/jq.test#505` `123 as $label | $label`, jq `1.75ms`, aq `3.50ms`, aq/jq `2.00x`
- `https://raw.githubusercontent.com/jqlang/jq/master/tests/jq.test#520` `.[]|(try . catch (if .=="ho" then "BROKEN"|error else empty end)) | if .=="ho" then error else "\(.) there!" end`, jq `1.67ms`, aq `3.32ms`, aq/jq `1.99x`
- `https://raw.githubusercontent.com/jqlang/jq/master/tests/onig.test#41` `gsub("\\b(?<x>.)"; "\(.x|ascii_downcase)")`, jq `2.06ms`, aq `4.09ms`, aq/jq `1.99x`
- `https://raw.githubusercontent.com/jqlang/jq/master/tests/jq.test#260` `def x: .[1,2]; x=10`, jq `1.64ms`, aq `3.23ms`, aq/jq `1.97x`
- `https://raw.githubusercontent.com/jqlang/jq/master/tests/jq.test#472` `range(5;13)|IN(range(0;10;3))`, jq `1.82ms`, aq `3.58ms`, aq/jq `1.96x`
- `https://raw.githubusercontent.com/jqlang/jq/master/tests/man.test#201` `.bar as $x | .foo | . + $x`, jq `1.57ms`, aq `3.07ms`, aq/jq `1.96x`
- `https://raw.githubusercontent.com/jqlang/jq/master/tests/jq.test#121` `.a+.b`, jq `1.64ms`, aq `3.18ms`, aq/jq `1.94x`
- `https://raw.githubusercontent.com/jqlang/jq/master/tests/man.test#132` `index(1)`, jq `1.77ms`, aq `3.41ms`, aq/jq `1.92x`
- `https://raw.githubusercontent.com/jqlang/jq/master/tests/onig.test#43` `sub("(?<x>.)"; "\(.x)!")`, jq `1.67ms`, aq `3.19ms`, aq/jq `1.91x`
- `https://raw.githubusercontent.com/jqlang/jq/master/tests/jq.test#530` `map(try implode catch .)`, jq `1.57ms`, aq `2.94ms`, aq/jq `1.88x`
- `https://raw.githubusercontent.com/jqlang/jq/master/tests/man.test#192` `.foo // 42`, jq `1.57ms`, aq `2.95ms`, aq/jq `1.87x`
- `https://raw.githubusercontent.com/jqlang/jq/master/tests/jq.test#66` `[(label $here | .[] | if .>1 then break $here else . end), "hi!"]`, jq `1.74ms`, aq `3.26ms`, aq/jq `1.87x`

### Biggest aq Speedups

- `https://raw.githubusercontent.com/jqlang/jq/master/tests/jq.test#412` `last(range(365 * 67)|("1970-03-01T01:02:03Z"|strptime("%Y-%m-%dT%H:%M:%SZ")|mktime) + (86400 * .)|strftime("%Y-%m-%dT%H:%M:%SZ")|strptime("%Y-%m-%dT%H:%M:%SZ"))`, jq `27.73ms`, aq `2.92ms`, aq/jq `0.11x`
- `https://raw.githubusercontent.com/jqlang/jq/master/tests/jq.test#560` `reduce range(9999) as $_ ([];[.]) | tojson | fromjson | flatten`, jq `12.24ms`, aq `4.58ms`, aq/jq `0.37x`
- `https://raw.githubusercontent.com/jqlang/jq/master/tests/jq.test#563` `setpath([range(10000) | 0]; 0) | flatten`, jq `11.10ms`, aq `4.55ms`, aq/jq `0.41x`
- `https://raw.githubusercontent.com/jqlang/jq/master/tests/jq.test#561` `reduce range(10000) as $_ ([];[.]) | tojson | try (fromjson) catch . | (contains("<skipped: too deep>") | not) and contains("Exceeds depth limit for parsing")`, jq `5.59ms`, aq `4.37ms`, aq/jq `0.78x`
- `https://raw.githubusercontent.com/jqlang/jq/master/tests/jq.test#458` `join("-")`, jq `2.48ms`, aq `2.20ms`, aq/jq `0.89x`
- `https://raw.githubusercontent.com/jqlang/jq/master/tests/man.test#103` `[range(0; 10; -1)]`, jq `2.72ms`, aq `2.42ms`, aq/jq `0.89x`
- `https://raw.githubusercontent.com/jqlang/jq/master/tests/man.test#182` `. == false`, jq `2.39ms`, aq `2.14ms`, aq/jq `0.90x`
- `https://raw.githubusercontent.com/jqlang/jq/master/tests/jq.test#83` `try skip(-1; error) catch .`, jq `2.72ms`, aq `2.44ms`, aq/jq `0.90x`
- `https://raw.githubusercontent.com/jqlang/jq/master/tests/man.test#121` `unique_by(length)`, jq `2.37ms`, aq `2.24ms`, aq/jq `0.94x`

### Heaviest Cases

- `https://raw.githubusercontent.com/jqlang/jq/master/tests/jq.test#412` `last(range(365 * 67)|("1970-03-01T01:02:03Z"|strptime("%Y-%m-%dT%H:%M:%SZ")|mktime) + (86400 * .)|strftime("%Y-%m-%dT%H:%M:%SZ")|strptime("%Y-%m-%dT%H:%M:%SZ"))`, jq `27.73ms`, aq `2.92ms`, aq/jq `0.11x`
- `https://raw.githubusercontent.com/jqlang/jq/master/tests/jq.test#560` `reduce range(9999) as $_ ([];[.]) | tojson | fromjson | flatten`, jq `12.24ms`, aq `4.58ms`, aq/jq `0.37x`
- `https://raw.githubusercontent.com/jqlang/jq/master/tests/jq.test#563` `setpath([range(10000) | 0]; 0) | flatten`, jq `11.10ms`, aq `4.55ms`, aq/jq `0.41x`
- `https://raw.githubusercontent.com/jqlang/jq/master/tests/jq.test#571` `reduce range(10000) as $_ ({}; {a: .}) as $x | $x * $x | length`, jq `6.84ms`, aq `7.45ms`, aq/jq `1.09x`
- `https://raw.githubusercontent.com/jqlang/jq/master/tests/jq.test#561` `reduce range(10000) as $_ ([];[.]) | tojson | try (fromjson) catch . | (contains("<skipped: too deep>") | not) and contains("Exceeds depth limit for parsing")`, jq `5.59ms`, aq `4.37ms`, aq/jq `0.78x`
- `https://raw.githubusercontent.com/jqlang/jq/master/tests/jq.test#562` `reduce range(10001) as $_ ([];[.]) | tojson | contains("<skipped: too deep>")`, jq `4.29ms`, aq `4.29ms`, aq/jq `1.00x`
- `https://raw.githubusercontent.com/jqlang/jq/master/tests/jq.test#569` `reduce range(10000) as $_ ([]; [.]) | contains([[]])`, jq `3.63ms`, aq `3.95ms`, aq/jq `1.09x`
- `https://raw.githubusercontent.com/jqlang/jq/master/tests/jq.test#567` `delpaths([[range(10000) | 0]])`, jq `2.79ms`, aq `3.69ms`, aq/jq `1.32x`
- `https://raw.githubusercontent.com/jqlang/jq/master/tests/jq.test#338` `. * 100000 | [.[:10],.[-10:]]`, jq `2.71ms`, aq `3.54ms`, aq/jq `1.30x`
- `https://raw.githubusercontent.com/jqlang/jq/master/tests/jq.test#565` `getpath([range(10000) | 0])`, jq `2.91ms`, aq `3.28ms`, aq/jq `1.13x`
- `https://raw.githubusercontent.com/jqlang/jq/master/tests/onig.test#41` `gsub("\\b(?<x>.)"; "\(.x|ascii_downcase)")`, jq `2.06ms`, aq `4.09ms`, aq/jq `1.99x`
- `https://raw.githubusercontent.com/jqlang/jq/master/tests/onig.test#42` `gsub("[^a-z]*(?<x>[a-z]*)"; "Z\(.x)")`, jq `2.93ms`, aq `3.18ms`, aq/jq `1.08x`
- `https://raw.githubusercontent.com/jqlang/jq/master/tests/jq.test#470` `JOIN({"0":[0,"abc"],"1":[1,"bcd"],"2":[2,"def"],"3":[3,"efg"],"4":[4,"fgh"]}; .[0]|tostring)`, jq `2.18ms`, aq `3.92ms`, aq/jq `1.80x`
- `https://raw.githubusercontent.com/jqlang/jq/master/tests/onig.test#46` `[gsub("(?<a>.)"; "\(.a|ascii_upcase)", "\(.a|ascii_downcase)", "c")]`, jq `2.29ms`, aq `3.54ms`, aq/jq `1.54x`
- `https://raw.githubusercontent.com/jqlang/jq/master/tests/jq.test#482` `builtins|length > 10`, jq `2.21ms`, aq `3.59ms`, aq/jq `1.62x`

### Uncomparable Cases

- `https://raw.githubusercontent.com/jqlang/jq/master/tests/jq.test#62` `try range(.) catch .`, jq `failed`, aq `passed`
- `https://raw.githubusercontent.com/jqlang/jq/master/tests/jq.test#63` `try range(0;"") catch .`, jq `failed`, aq `passed`
- `https://raw.githubusercontent.com/jqlang/jq/master/tests/jq.test#64` `try range(0;1;[]) catch .`, jq `failed`, aq `passed`
- `https://raw.githubusercontent.com/jqlang/jq/master/tests/jq.test#299` `error(0) ?// 1`, jq `failed`, aq `passed`
- `https://raw.githubusercontent.com/jqlang/jq/master/tests/jq.test#320` `try _strindices("abc") catch .`, jq `failed`, aq `passed`
- `https://raw.githubusercontent.com/jqlang/jq/master/tests/jq.test#321` `try _strindices(123) catch .`, jq `failed`, aq `passed`
- `https://raw.githubusercontent.com/jqlang/jq/master/tests/jq.test#408` `try strftime("%c" * 10) catch .`, jq `failed`, aq `passed`
- `https://raw.githubusercontent.com/jqlang/jq/master/tests/jq.test#410` `try strflocaltime("%c" * 10) catch .`, jq `failed`, aq `passed`
- `https://raw.githubusercontent.com/jqlang/jq/master/tests/jq.test#413` `[("2015-03-05T23:51:47Z", "20150305T235147Z", "2015-064T23:51:47Z", "2015064T235147Z", "2015-W10-4T23:51:47Z", "2015W104T235147Z") | fromdateiso8601]`, jq `failed`, aq `passed`
- `https://raw.githubusercontent.com/jqlang/jq/master/tests/jq.test#414` `[("2015-03-05T23:51:47.25Z", "2015-03-05T23:51:47,25Z", "20150305T235147.25Z") | fromdateiso8601]`, jq `failed`, aq `passed`
- `https://raw.githubusercontent.com/jqlang/jq/master/tests/jq.test#415` `[("2015-03-06T08:51:47+09:00", "2015-03-06T08:51:47+0900", "2015-03-06T08:51:47+09", "2015-03-05T18:21:47-05:30", "2015-03-05T23:51:47z", "2015-03-05T23:51:47") | fromdateiso8601]`, jq `failed`, aq `passed`
- `https://raw.githubusercontent.com/jqlang/jq/master/tests/jq.test#416` `[("2015-03-05t23:51:47Z", "2015-03-05 23:51:47Z") | fromdateiso8601]`, jq `failed`, aq `passed`
- `https://raw.githubusercontent.com/jqlang/jq/master/tests/jq.test#417` `[("2015-w10-4t23:51:47z", "2015w104t235147z", "2015-03-05t23:51:47z") | fromdateiso8601]`, jq `failed`, aq `passed`
- `https://raw.githubusercontent.com/jqlang/jq/master/tests/jq.test#418` `[("+012015-03-05T23:51:47Z", "-000001-01-01T00:00:00Z", "+0020150305T235147Z", "+2025-03-05", "+02025-03-05", "+0002025-03-05") | try fromdateiso8601 catch "ERR"]`, jq `failed`, aq `passed`
- `https://raw.githubusercontent.com/jqlang/jq/master/tests/jq.test#419` `[("2015-03-05T24:00:00Z", "2015-03-05T24:00Z", "2015-03-05T24Z") | fromdateiso8601 | todate]`, jq `failed`, aq `passed`
- `https://raw.githubusercontent.com/jqlang/jq/master/tests/jq.test#420` `"2015-06-30T23:59:60Z" | fromdateiso8601 | todate`, jq `failed`, aq `passed`
- `https://raw.githubusercontent.com/jqlang/jq/master/tests/jq.test#421` `"2015-W53-1T00:00:00Z" | fromdateiso8601 | todate`, jq `failed`, aq `passed`
- `https://raw.githubusercontent.com/jqlang/jq/master/tests/jq.test#422` `[("2016-366T00:00:00Z", "2016-W52-7T00:00:00Z") | fromdateiso8601 | todate]`, jq `failed`, aq `passed`
- `https://raw.githubusercontent.com/jqlang/jq/master/tests/jq.test#424` `[("2015-03-05T23:51Z", "2015-03-05T23Z", "20150305T2351Z", "20150305T23Z") | fromdateiso8601]`, jq `failed`, aq `passed`
- `https://raw.githubusercontent.com/jqlang/jq/master/tests/jq.test#425` `[("2015-03-05T23:51:47,5Z", "2015-03-05T23:51,5Z", "2015-03-05T23,5Z") | fromdateiso8601]`, jq `failed`, aq `passed`
