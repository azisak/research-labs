#!/usr/bin/env python3
"""Build docs/format-guide.html from the lab's measured results.

Inputs:  docs/benchmark-results.json        (scripts/benchmark.sh)
         docs/breaking-change-results.json  (breaking schema change test)
         spark/jobs/decoders.py, common.py  (to count decoder code)
Output:  docs/format-guide.html (self-contained: no external fonts, scripts or images)
"""
import ast
import html
import json
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
bench = json.loads((ROOT / "docs/benchmark-results.json").read_text())
breaking = json.loads((ROOT / "docs/breaking-change-results.json").read_text())
F = bench["formats"]

NAME = {
    "avro_typed": "Avro (typed)",
    "avro": "Avro",
    "protobuf": "Protobuf",
    "protobuf_typed": "Protobuf (typed)",
    "json_schema": "JSON Schema",
    "plain_json_noschema": "JSON, no schema",
    "apicurio_json": "Apicurio ExtJSON",
    "plain_json": "Debezium default JSON",
}
CODECS = ["none", "gzip", "snappy", "lz4", "zstd"]
e = html.escape


# ------------------------------------------------------------------ helpers
def bar_chart(rows, unit_fmt, title, caption, max_value=None):
    """Horizontal bar chart, one series. rows = [(label, value, tooltip)]. Phone-first: viewBox 360 wide."""
    W, LABEL_W, VALUE_W, BAR_H, GAP, TOP = 360, 146, 54, 18, 12, 8
    plot_w = W - LABEL_W - VALUE_W
    vmax = max_value or max(v for _, v, _ in rows)
    H = TOP + len(rows) * (BAR_H + GAP)
    out = [f'<figure class="chart"><figcaption><b>{e(title)}</b><span>{e(caption)}</span></figcaption>',
           f'<svg viewBox="0 0 {W} {H}" role="img" aria-label="{e(title)}">']
    out.append(f'<line class="axis" x1="{LABEL_W}" y1="0" x2="{LABEL_W}" y2="{H - GAP + 4}"/>')
    for i, (label, v, tip) in enumerate(rows):
        y = TOP + i * (BAR_H + GAP)
        w = max(2.0, plot_w * v / vmax)
        r = min(4, w / 2)
        # 4px rounded data end, square at the baseline
        d = (f"M{LABEL_W},{y} H{LABEL_W + w - r} Q{LABEL_W + w},{y} {LABEL_W + w},{y + r} "
             f"V{y + BAR_H - r} Q{LABEL_W + w},{y + BAR_H} {LABEL_W + w - r},{y + BAR_H} H{LABEL_W} Z")
        out.append(f'<g class="mark"><title>{e(tip)}</title>'
                   f'<rect class="hit" x="0" y="{y - GAP / 2}" width="{W}" height="{BAR_H + GAP}"/>'
                   f'<path class="bar" d="{d}"/>'
                   f'<text class="lbl" x="{LABEL_W - 8}" y="{y + BAR_H / 2}" text-anchor="end">{e(label)}</text>'
                   f'<text class="val" x="{LABEL_W + w + 6}" y="{y + BAR_H / 2}">{e(unit_fmt(v))}</text></g>')
    out.append("</svg></figure>")
    return "\n".join(out)


def table(headers, rows, cls=""):
    th = "".join(f"<th>{h}</th>" for h in headers)
    tr = "".join("<tr>" + "".join(f"<td>{c}</td>" for c in r) + "</tr>" for r in rows)
    return f'<div class="tw"><table class="{cls}"><thead><tr>{th}</tr></thead><tbody>{tr}</tbody></table></div>'


def details(summary, body):
    return f"<details><summary>{e(summary)}</summary>{body}</details>"


def func_lines(path, names):
    tree = ast.parse((ROOT / path).read_text())
    total = 0
    for node in ast.walk(tree):
        if isinstance(node, ast.FunctionDef) and node.name in names:
            total += node.end_lineno - node.lineno + 1
    return total


# ------------------------------------------------------------------ numbers
order_size = sorted(F, key=lambda k: F[k]["avg_value_bytes"])
order_speed = sorted(F, key=lambda k: -F[k]["decode_rows_per_s"])
order_zstd = sorted(F, key=lambda k: F[k]["disk_bytes"]["zstd"])

v = {k: F[k]["avg_value_bytes"] for k in F}
spd = {k: F[k]["decode_rows_per_s"] for k in F}
disk = {k: F[k]["disk_bytes"] for k in F}
n_msgs = F["avro"]["messages"]
decode_rows = F["avro"]["decode_rows"]

code = {
    "Avro": func_lines("spark/jobs/decoders.py", {"decode_avro"}),
    "Protobuf (typed)": func_lines("spark/jobs/decoders.py", {"decode_protobuf", "protobuf_typed_fixups", "_param"})
                        + func_lines("spark/jobs/common.py", {"protobuf_descriptor"}),
    "JSON Schema": func_lines("spark/jobs/decoders.py", {"decode_json_schema"})
                   + func_lines("spark/jobs/common.py", {"json_schema_to_spark"}),
}

ratio = lambda a, b: a / b
x_size_js = ratio(v["json_schema"], v["avro"])
x_size_pj = ratio(v["plain_json"], v["avro"])
x_speed_pb = ratio(spd["avro"], spd["protobuf"])
x_speed_js = ratio(spd["avro"], spd["json_schema"])
x_speed_pj = ratio(spd["avro"], spd["plain_json"])
zstd_js = ratio(disk["json_schema"]["zstd"], disk["avro"]["zstd"]) - 1
zstd_pj = ratio(disk["plain_json"]["zstd"], disk["avro"]["zstd"]) - 1
lz4_js = ratio(disk["json_schema"]["lz4"], disk["avro"]["lz4"]) - 1
snappy_pj = ratio(disk["plain_json"]["snappy"], disk["avro"]["snappy"])
REGISTRY = ["protobuf", "protobuf_typed", "json_schema", "apicurio_json", "avro_typed"]
zstd_reg_max = max(ratio(disk[k]["zstd"], disk["avro"]["zstd"]) for k in REGISTRY) - 1
gzip_reg_max = max(ratio(disk[k]["gzip"], disk["avro"]["gzip"]) for k in REGISTRY) - 1
pct = lambda x: f"{x * 100:.0f}%"
mb = lambda b: f"{b / 1e6:.1f} MB"

# ------------------------------------------------------------------ charts
chart_size = bar_chart(
    [(NAME[k], v[k], f"{NAME[k]}: {v[k]:.0f} bytes per message on average ({n_msgs:,} messages)") for k in order_size],
    lambda x: f"{x:,.0f} B",
    "Average message size, uncompressed",
    f"Bytes per Kafka message value, {n_msgs:,} CDC events of the orders table. Lower is better.")

chart_zstd = bar_chart(
    [(NAME[k], disk[k]["zstd"] / 1e6, f"{NAME[k]}: {mb(disk[k]['zstd'])} on disk with zstd") for k in order_zstd],
    lambda x: f"{x:.1f} MB",
    "Size on Kafka disk with zstd compression",
    f"Broker log size for the same {n_msgs:,} messages, produced with compression.type=zstd. Lower is better.")

chart_speed = bar_chart(
    [(NAME[k], spd[k] / 1e6,
      f"{NAME[k]}: {spd[k] / 1e6:.2f}M rows/s (median of {bench['runs']} runs; "
      f"runs {min(F[k]['decode_seconds']):.2f}–{max(F[k]['decode_seconds']):.2f} s for {decode_rows:,} rows)")
     for k in order_speed],
    lambda x: f"{x:.2f}M",
    "Spark decode throughput",
    f"Million rows per second to decode {decode_rows:,} cached messages into columns (median of {bench['runs']} runs). Higher is better.")

codec_table = table(
    ["Format"] + [f"{c}" for c in CODECS],
    [[NAME[k]] + [f"{disk[k][c] / 1e6:.2f}" for c in CODECS] for k in order_zstd])

speed_table = table(
    ["Format", "Median s", "Fastest s", "Slowest s", "M rows/s"],
    [[NAME[k], f"{F[k]['decode_median_s']:.2f}", f"{min(F[k]['decode_seconds']):.2f}",
      f"{max(F[k]['decode_seconds']):.2f}", f"{spd[k] / 1e6:.2f}"] for k in order_speed])

size_table = table(
    ["Format", "Avg value B", "Avg key B", "vs Avro"],
    [[NAME[k], f"{v[k]:.0f}", f"{F[k]['avg_key_bytes']:.0f}", f"{v[k] / v['avro']:.2f}×"] for k in order_size])

STATUS = {
    "blocked": ('<span class="st good">✓ Blocked at producer</span>', 0),
    "crash": ('<span class="st crit">✕ Spark job crashed</span>', 1),
    "silent": ('<span class="st warn">⚠ Silent type change</span>', 2),
}
br = breaking["results"]
break_rows = [[NAME[k], STATUS[br[k]["outcome"]][0], str(br[k]["new_messages"]), e(br[k]["detail"])]
              for k in sorted(br, key=lambda k: (STATUS[br[k]["outcome"]][1], list(NAME).index(k)))]
break_table = '<div class="results">' + "".join(
    f'<div class="res"><div class="rh"><b>{fmt}</b>{chip}</div>'
    f'<div class="rd">Bad messages in Kafka: {n}. {detail}</div></div>'
    for fmt, chip, n, detail in break_rows) + "</div>"

fidelity_table = table(
    ["Column", "Untyped settings (every format)", "Avro, typed", "Protobuf, typed"],
    [["amount NUMERIC(12,2)", "double", "<b>decimal(12,2)</b>", "struct {value bytes, precision, scale}"],
     ["order_date DATE", "int (days since 1970)", "<b>date</b>", "struct {year, month, day}"],
     ["created_at TIMESTAMPTZ", "ISO string", "ISO string", "ISO string"]])

code_table = table(
    ["Format", "Format-specific decoder code (lines)", "Extra build/runtime needs"],
    [["Avro (typed)", str(code["Avro"]), "spark-avro package"],
     ["Protobuf (typed)", str(code["Protobuf (typed)"]),
      "spark-protobuf, protoc (grpcio-tools), googleapis + Confluent .proto files, decimal/date conversion"],
     ["JSON Schema", str(code["JSON Schema"]), "your own JSON Schema → Spark type mapping"]])


# ------------------------------------------------------------------ producer compression
import statistics as _st
from collections import defaultdict as _dd
_rows = [json.loads(l) for l in (ROOT / "docs/compression-results.jsonl").read_text().splitlines() if l.strip()]
_g = _dd(list)
for r in _rows:
    _g[(r["format"], r["profile"], r["codec"] + ("" if r["level"] is None else f":{r['level']}"))].append(r)
CB = {}
for k, rs in _g.items():
    CB[k] = {
        "prod": _st.median(x["produce"]["records"] / x["produce"]["seconds"] for x in rs),
        "pcpu_us": _st.median(x["produce"]["cpu_seconds"] / x["produce"]["records"] * 1e6 for x in rs),
        "disk": _st.median(x["produce"]["disk_bytes"] for x in rs),
        "cons": _st.median(x["consume"]["records"] / x["consume"]["seconds"] for x in rs),
        "n": rs[0]["produce"]["records"], "runs": len(rs),
    }
DZ = {r["codec"]: r for r in json.loads((ROOT / "docs/debezium-compression-results.json").read_text())["results"]}
DZN = {r["codec"]: r for r in json.loads((ROOT / "docs/debezium-compression-noheaders.json").read_text())["results"]}
CODEC_ORDER = ["zstd", "lz4", "snappy", "none"]
CNAME = {"none": "none (default)", "snappy": "snappy", "lz4": "lz4", "zstd": "zstd",
         "lz4:1": "lz4, level 1", "zstd:1": "zstd, level 1"}
FNAME = {"apicurio_avro": "Avro", "ccompat_jsonschema": "JSON Schema"}
PNAME = {"connect": "Connect defaults (16 KB, 5 ms)", "large": "Large batches (256 KB, 50 ms)"}
A = lambda prof, c: CB[("apicurio_avro", prof, c)]
J = lambda prof, c: CB[("ccompat_jsonschema", prof, c)]
dz = {c: DZ[c]["bytes_per_message"] for c in CODEC_ORDER}

chart_dbz = bar_chart(
    [(CNAME[c], dz[c], f"{CNAME[c]}: {dz[c]:.0f} bytes per message on the broker, {DZ[c]['records_per_batch']:.0f} records per batch")
     for c in CODEC_ORDER],
    lambda x: f"{x:.0f} B",
    "Real Debezium connector: bytes per message on disk",
    f"pg-apicurio-avro with producer.override.compression.type, {DZ['zstd']['messages']:,} change events per codec, "
    "read from the broker's segment files. Includes Debezium's context headers. Lower is better.")

chart_prod = bar_chart(
    [(CNAME[c], A("connect", c)["prod"] / 1e6,
      f"{CNAME[c]}: {A('connect', c)['prod'] / 1e6:.2f}M messages/s (median of {A('connect', c)['runs']} runs of {A('connect', c)['n']:,})")
     for c in CODEC_ORDER],
    lambda x: f"{x:.2f}M",
    "Producer throughput with Debezium's settings, Avro",
    "Million messages per second one Kafka Connect producer can send (acks=all, 1 request in flight, 16 KB batches). "
    "Higher is better. Debezium itself produced about 0.03M/s per connector in this lab.")

_cb_rows = []
for f in ["apicurio_avro", "ccompat_jsonschema"]:
    for prof in ["connect", "large"]:
        for c in ["none", "snappy", "lz4", "zstd", "lz4:1", "zstd:1"]:
            m = CB[(f, prof, c)]
            _cb_rows.append([FNAME[f], PNAME[prof], CNAME[c].replace(" (default)", ""), f"{m['prod'] / 1e6:.2f}",
                             f"{m['pcpu_us']:.2f}", f"{m['disk'] / 1e6:.0f}", f"{m['cons'] / 1e6:.2f}"])
codec_bench_table = table(["Format", "Batching", "Codec", "Produce M msg/s", "Producer CPU µs/msg",
                           "MB on disk", "Consume M msg/s"], _cb_rows, "wide")
dbz_table = table(
    ["Codec", "Bytes/msg", "vs none", "Records per batch", "Bytes/msg, headers off"],
    [[CNAME[c], f"{dz[c]:.0f}", "—" if c == "none" else f"−{pct(1 - dz[c] / dz['none'])}",
      f"{DZ[c]['records_per_batch']:.0f}",
      f"{DZN[c]['bytes_per_message']:.0f}" if c in DZN else "not run"] for c in CODEC_ORDER])

avro_c, json_c = (lambda c: A("connect", c)), (lambda c: J("connect", c))
zstd_vs_lz4_disk = 1 - dz["zstd"] / dz["lz4"]
zstd_vs_snappy_disk = 1 - dz["zstd"] / dz["snappy"]
zstd_vs_none_prod = avro_c("zstd")["prod"] / avro_c("none")["prod"] - 1
zstd_vs_lz4_prod = 1 - avro_c("zstd")["prod"] / avro_c("lz4")["prod"]
zstd_vs_lz4_large = 1 - A("large", "zstd")["prod"] / A("large", "lz4")["prod"]
json_cons_lz4 = json_c("lz4")["cons"] / json_c("zstd")["cons"] - 1
zstd1_bigger = A("large", "zstd:1")["disk"] / A("large", "zstd")["disk"] - 1
zstd1_faster = A("large", "zstd:1")["prod"] / A("large", "zstd")["prod"] - 1
lz41_slower = 1 - A("large", "lz4:1")["prod"] / A("large", "lz4")["prod"]
hdr_share = 1 - DZN["none"]["bytes_per_message"] / dz["none"]

# ------------------------------------------------------------------ page
CSS = """
:root{color-scheme:light;--bg:#ffffff;--fg:#191919;--fg2:#666666;--line:#e6e6e6;--card:#f7f7f5;
--bar:#257de0;--good:#0aac23;--warn:#b07800;--crit:#dc3c3d;--chip-good:#e8f6ea;--chip-warn:#fdf3dc;--chip-crit:#fbe9e9}
@media (prefers-color-scheme:dark){:root{color-scheme:dark;--bg:#191919;--fg:#efefef;--fg2:#9c9c9c;--line:#333333;
--card:#222222;--bar:#338ced;--good:#0aac23;--warn:#fbb315;--crit:#eb6263;--chip-good:#173a1c;--chip-warn:#3a2e10;--chip-crit:#3d1b1b}}
*{box-sizing:border-box}
body{margin:0;background:var(--bg);color:var(--fg);font:16px/1.6 -apple-system,BlinkMacSystemFont,"Segoe UI",Roboto,Helvetica,Arial,sans-serif}
main{max-width:760px;margin:0 auto;padding:20px 16px 48px}
h1{font-size:26px;line-height:1.25;margin:8px 0 4px;font-weight:650}
h2{font-size:20px;margin:36px 0 8px;font-weight:650;border-top:1px solid var(--line);padding-top:24px}
h3{font-size:17px;margin:20px 0 6px;font-weight:650}
p,li{color:var(--fg)} .sub{color:var(--fg2);margin:0 0 12px;font-size:15px}
.meta{color:var(--fg2);font-size:14px}
code{font:13.5px ui-monospace,SFMono-Regular,Menlo,monospace;background:var(--card);padding:1px 5px;border-radius:4px;word-break:break-word}
.cards{display:grid;gap:12px;margin:12px 0}
.card{background:var(--card);border-radius:12px;padding:14px 16px;border:1px solid var(--line)}
.card h3{margin:0 0 4px} .card .when{font-weight:600} .card ul{margin:6px 0 0;padding-left:20px} .card li{margin:3px 0}
.tag{display:inline-block;font-size:12px;font-weight:600;padding:2px 8px;border-radius:999px;margin-left:6px;vertical-align:2px}
.tag.rec{background:var(--chip-good);color:var(--fg)} .tag.alt{background:var(--card);border:1px solid var(--line);color:var(--fg2)}
.tag.no{background:var(--chip-crit);color:var(--fg)}
.kpis{display:grid;grid-template-columns:repeat(2,1fr);gap:10px;margin:12px 0}
.kpi{border:1px solid var(--line);border-radius:12px;padding:10px 12px}
.kpi .k{font-size:12px;font-weight:600;color:var(--fg2);letter-spacing:.02em}
.kpi .n{font-size:20px;font-weight:650;line-height:1.25;margin:2px 0}
.kpi .l{font-size:13.5px;color:var(--fg);line-height:1.4} .kpi .l span{color:var(--fg2)}
@media (min-width:640px){.kpis{grid-template-columns:repeat(4,1fr)}}
figure.chart{margin:16px 0 6px}
figure.chart figcaption b{display:block;font-size:16px} figure.chart figcaption span{display:block;color:var(--fg2);font-size:13.5px;margin-bottom:6px}
figure.chart svg{width:100%;max-width:560px;height:auto;display:block;font-family:inherit}
svg .bar{fill:var(--bar)} svg .axis{stroke:var(--line);stroke-width:1}
svg .lbl{fill:var(--fg);font-size:12px;dominant-baseline:central} svg .val{fill:var(--fg2);font-size:12px;dominant-baseline:central}
svg .hit{fill:transparent} svg .mark:hover .bar{opacity:.8}
.tw{overflow-x:auto;-webkit-overflow-scrolling:touch;margin:10px 0}
table{border-collapse:collapse;font-size:14px;min-width:100%} table.wide{min-width:640px}
th,td{text-align:left;padding:7px 10px;border-bottom:1px solid var(--line);vertical-align:top}
th{font-weight:600;color:var(--fg2);font-size:13px;white-space:nowrap}
td:not(:first-child){font-variant-numeric:tabular-nums}
details{margin:4px 0 10px} summary{cursor:pointer;color:var(--fg2);font-size:14px}
.st{display:inline-block;white-space:nowrap;font-size:13px;font-weight:600;padding:2px 8px;border-radius:6px}
.st.good{background:var(--chip-good)} .st.crit{background:var(--chip-crit)} .st.warn{background:var(--chip-warn)}
.st.good::first-letter{color:var(--good)} .st.crit::first-letter{color:var(--crit)} .st.warn::first-letter{color:var(--warn)}
.note{border-left:3px solid var(--line);padding:2px 0 2px 12px;color:var(--fg2);font-size:14.5px}
footer{margin-top:40px;color:var(--fg2);font-size:13px}\n.results{display:grid;gap:8px;margin:12px 0}\n.res{border:1px solid var(--line);border-radius:10px;padding:10px 12px}\n.rh{display:flex;justify-content:space-between;align-items:center;gap:8px;flex-wrap:wrap}\n.rd{color:var(--fg2);font-size:14px;margin-top:4px}
"""

kpis = f"""
<div class="kpis">
 <div class="kpi"><div class="k">MESSAGE SIZE</div><div class="n">Avro {x_size_js:.1f}× smaller</div>
  <div class="l">than JSON Schema <span>({v['avro']:.0f} B vs {v['json_schema']:.0f} B, uncompressed)</span></div></div>
 <div class="kpi"><div class="k">SIZE ON DISK, ZSTD</div><div class="n">Gap shrinks to {pct(zstd_js)}</div>
  <div class="l">JSON Schema is only {pct(zstd_js)} larger than Avro once compressed <span>({mb(disk['json_schema']['zstd'])} vs {mb(disk['avro']['zstd'])})</span></div></div>
 <div class="kpi"><div class="k">SPARK DECODE SPEED</div><div class="n">Avro {x_speed_pb:.1f}× faster</div>
  <div class="l">than Protobuf <span>({spd['avro'] / 1e6:.1f}M vs {spd['protobuf'] / 1e6:.1f}M rows/s)</span></div></div>
 <div class="kpi"><div class="k">BREAKING SCHEMA CHANGE</div><div class="n">0 bad messages</div>
  <div class="l">with Avro, Protobuf or JSON Schema <span>(registry blocked it)</span></div></div>
</div>"""

page = f"""<!DOCTYPE html>
<html lang="en"><head><meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<title>JSON vs Avro vs Protobuf for Debezium → Kafka → Spark</title>
<style>{CSS}</style></head>
<body><main>

<p class="meta">Schema registry POC · Apicurio Registry 3.4 · measured {breaking['date']}</p>
<h1>JSON, Avro or Protobuf? When to use each</h1>
<p class="sub">For a Debezium CDC → Kafka (MSK) → Spark batch pipeline, measured end to end in this lab on {n_msgs:,} CDC events per format (generated test data, captured by Debezium).</p>
{kpis}

<h2>The short answer</h2>
<div class="cards">
 <div class="card"><h3>Avro <span class="tag rec">Default choice</span></h3>
  <div class="when">Use for CDC topics read by Spark, data lakes and other analytics consumers.</div>
  <ul>
   <li>Smallest messages: {v['avro_typed']:.0f}–{v['avro']:.0f} B vs {v['protobuf']:.0f} B Protobuf and {v['json_schema']:.0f} B JSON Schema.</li>
   <li>Fastest Spark decode: {spd['avro'] / 1e6:.1f}–{spd['avro_typed'] / 1e6:.1f}M rows/s, {x_speed_pb:.1f}× faster than Protobuf and {x_speed_js:.1f}× faster than JSON Schema.</li>
   <li>The only one of the three with an Apicurio converter bundled in the Debezium image; Protobuf and JSON Schema need Confluent's converters.</li>
   <li>With <code>time.precision.mode=connect</code> and <code>decimal.handling.mode=precise</code> (Debezium's default), Spark gets real <code>date</code> and <code>decimal(12,2)</code> columns with {code['Avro']} lines of format-specific decoder code.</li>
   <li>Registry blocked the breaking change before any bad message reached Kafka.</li>
  </ul></div>
 <div class="card"><h3>Protobuf <span class="tag alt">When contracts are shared with services</span></h3>
  <div class="when">Use when the same topics feed microservices that already use Protobuf/gRPC, or you need generated typed clients across many languages.</div>
  <ul>
   <li>Size is close to Avro: {v['protobuf']:.0f} B vs {v['avro']:.0f} B (+{pct(v['protobuf'] / v['avro'] - 1)}); on disk with zstd within {pct(disk['protobuf']['zstd'] / disk['avro']['zstd'] - 1)}.</li>
   <li>Spark decode is {x_speed_pb:.1f}× slower than Avro ({spd['protobuf'] / 1e6:.1f}M rows/s). With typed dates and decimals, typed Protobuf is {spd['avro_typed'] / spd['protobuf_typed']:.1f}× slower than typed Avro.</li>
   <li>No Apicurio converter: you need Confluent's converter via Apicurio's Confluent-compatible API.</li>
   <li>Dates and decimals arrive as structs; the typed decoder took {code['Protobuf (typed)']} lines of format-specific code plus <code>protoc</code> and extra <code>.proto</code> files.</li>
  </ul></div>
 <div class="card"><h3>JSON Schema <span class="tag alt">When humans or simple tools read the topic</span></h3>
  <div class="when">Use for low-volume topics, debugging, or consumers that cannot handle binary formats, but still with the registry.</div>
  <ul>
   <li>Readable on the topic and in any tool.</li>
   <li>{x_size_js:.1f}× bigger than Avro uncompressed. Compression narrows it to +{pct(zstd_js)} with zstd, +{pct(lz4_js)} with lz4.</li>
   <li>Spark decode {x_speed_js:.1f}× slower than Avro ({spd['json_schema'] / 1e6:.1f}M rows/s); needs your own JSON Schema → Spark type mapping.</li>
   <li>Registry still blocked the breaking change.</li>
  </ul></div>
 <div class="card"><h3>JSON without a compatibility check <span class="tag no">Avoid in production</span></h3>
  <div class="when">Debezium's default JSON (schema in every message), JSON with no schema, and Apicurio's own ExtJSON converter (uses the registry but its schemas aren't compatibility-checked).</div>
  <ul>
   <li>Debezium's default JSON is {x_size_pj:.0f}× bigger than Avro uncompressed and {x_speed_pj:.0f}× slower to decode ({spd['plain_json'] / 1e3:.0f}K rows/s).</li>
   <li>The breaking change went straight through: two Spark jobs crashed, and with no schema at all Spark silently turned a number column into text for every row.</li>
   <li>Apicurio's ExtJSON registered the breaking schema even with the <code>BACKWARD</code> rule on.</li>
  </ul></div>
</div>
<p class="note"><b>Whatever format you pick:</b> turn on producer compression (zstd) and set a registry compatibility rule (<code>BACKWARD</code>). See sections 3 and 6.</p>

<h2>1. Size: binary wins raw, compression narrows the gap</h2>
<p>Each format was produced by its own Debezium connector from the same {n_msgs:,} change events (100,000 inserts, 30,000 updates and 2,000 deletes on an 8-column orders table, 12 fields per message including Debezium's metadata, with random amounts and free-text notes).</p>
{chart_size}
{details("Show as a table", size_table)}
<p>To see what actually lands on disk, the exact same message bytes were re-produced into Kafka once per compression codec (batch.size 128 KB, linger 50 ms) and the broker's log size was read back.</p>
{chart_zstd}
{details("All codecs, MB on disk", codec_table)}
<p><b>What it means:</b> with zstd, every registry-backed format lands within {pct(zstd_reg_max)} of Avro (within {pct(gzip_reg_max)} with gzip), and Debezium's default JSON is +{pct(zstd_pj)}. With the faster codecs the gap stays wide: with snappy, Debezium's default JSON is {snappy_pj:.1f}× Avro. <b>Turn on producer compression (zstd) whatever format you pick</b> (section 6); size alone is a weak reason to choose a format, but it adds up with lz4/snappy or no compression.</p>

<h2>2. Speed: Avro decodes fastest in Spark</h2>
{chart_speed}
{details("Show as a table", speed_table)}
<p><b>What it means:</b> for the Spark batch reader, Avro is the cheapest format to turn into columns: {x_speed_pb:.1f}× faster than Protobuf, {x_speed_js:.1f}× faster than JSON Schema and {x_speed_pj:.0f}× faster than Debezium's default JSON. Typed Protobuf is slower again because dates and decimals need converting after decoding.</p>
<p class="note">On the producer side there was no measurable difference: all 8 connectors captured the 132,000 events within {min(F[k]['produce_window_s'] for k in F):.1f}–{max(F[k]['produce_window_s'] for k in F):.1f} s. Reading the Postgres log is the bottleneck, not the converter.</p>

<h2>3. Safety: what a breaking change does</h2>
<p>Test: with the registry's global <code>BACKWARD</code> rule on, <code>quantity</code> was changed from <code>int</code> to <code>varchar</code> and a row with <code>quantity = 'two'</code> was inserted.</p>
{break_table}
<p><b>What it means:</b> with Avro, Protobuf or JSON Schema plus a compatibility rule, a bad change stops at the producer and never reaches consumers. Without that (no registry, or Apicurio's ExtJSON), the problem surfaces later in Spark, either as a crash or as silently wrong types.</p>
<p class="note">Operational lesson: a blocked connector stops the whole table's stream until someone fixes the schema. In this test the column was changed back while the connector was stopped, and Debezium then failed replaying the stuck row against the new type. Agree a runbook: either evolve schemas in compatible steps, or deploy consumers first and relax the rule deliberately.</p>

<h2>4. Types: what Spark receives</h2>
{fidelity_table}
<p>Untyped = the lab's other connectors: <code>decimal.handling.mode=double</code> (set on purpose; Debezium's default is <code>precise</code>) and Debezium's default <code>time.precision.mode=adaptive</code>. Typed = <code>precise</code> + <code>connect</code>. JSON Schema was not tested with typed settings.</p>\n<p><b>What it means:</b> only Avro carries dates and exact decimals into Spark as native types without extra code. With the untyped settings every format turns money into <code>double</code> (precision loss) and dates into day numbers. All 20,011 typed Avro and typed Protobuf rows matched exactly after conversion, including negative values and the largest values a <code>decimal(12,2)</code> can hold. <code>TIMESTAMPTZ</code> always arrives as text: convert it with <code>to_timestamp</code>.</p>

<h2>5. Effort: code and moving parts</h2>
{code_table}
<p>Line counts cover only each format's own decoding code in <code>spark/jobs</code>; the shared Kafka read and registry lookup helpers are the same for all formats and excluded.</p>\n<p><b>What it means:</b> Avro needs the least custom code because Apicurio stores the exact writer schema Spark needs. Protobuf needs a compile step and type conversion. JSON Schema needs a type mapping you maintain.</p>

<h2 id="compression">6. Producer compression for Debezium: use zstd</h2>
<p class="sub">Compared on the lab's real CDC messages: lz4, snappy and zstd, plus no compression (what Debezium does by default).</p>
<div class="cards">
 <div class="card"><h3>zstd <span class="tag rec">Recommended</span></h3>
  <div class="when">Set <code>"producer.override.compression.type": "zstd"</code> on every Debezium connector, at the default level.</div>
  <ul>
   <li>Smallest on the broker: {dz['zstd']:.0f} B per message from the real connector, vs {dz['lz4']:.0f} B lz4, {dz['snappy']:.0f} B snappy and {dz['none']:.0f} B uncompressed (−{pct(1 - dz['zstd'] / dz['none'])}). That's {pct(zstd_vs_lz4_disk)} smaller than lz4 and {pct(zstd_vs_snappy_disk)} smaller than snappy, so less storage, network and replication traffic.</li>
   <li>With Debezium's producer settings, zstd is still {pct(zstd_vs_none_prod)} faster than no compression and only {pct(zstd_vs_lz4_prod)} slower than lz4, at about {avro_c('zstd')['prod'] / 1e6:.1f}M messages/s, more than 40× what a Debezium connector produced here.</li>
   <li>Spark/consumer side: Avro consumption speed was within run-to-run noise across codecs. For JSON Schema, lz4 consumed {pct(json_cons_lz4)} faster than zstd.</li>
  </ul></div>
 <div class="card"><h3>lz4 <span class="tag alt">When producer CPU is the limit</span></h3>
  <div class="when">Choose lz4 if a producer is genuinely CPU- or throughput-bound, for example a high-volume service producer with large batches.</div>
  <ul>
   <li>With large batches (256 KB) zstd produced {pct(zstd_vs_lz4_large)} slower than lz4, but lz4 used {pct(dz['lz4'] / dz['zstd'] - 1)} more disk with Debezium.</li>
   <li>Leave <code>compression.lz4.level</code> at its default of 9. Kafka uses the fast LZ4 compressor only at level 9; any other level switches to the slow LZ4 HC compressor. In the lab, level 1 was {pct(lz41_slower)} slower than the default.</li>
  </ul></div>
 <div class="card"><h3>snappy <span class="tag no">No reason to pick it</span></h3>
  <div class="when">In every lab run snappy was about as fast as lz4 or slower, and bigger than zstd.</div>
  <ul><li>{dz['snappy']:.0f} B per message from the real connector, the largest of the three codecs.</li></ul></div>
</div>

{chart_dbz}
{details("Show as a table", dbz_table)}
<p><b>What it means:</b> Debezium sends small, repetitive records, which compress very well. Debezium 3.x also adds four <code>__debezium.context.*</code> headers to every message (connector name, task, run id). Uncompressed, those headers are {pct(hdr_share)} of the bytes on disk. zstd shrinks them to almost nothing: {DZN['zstd']['bytes_per_message']:.0f} B per message with headers off vs {dz['zstd']:.0f} B with them on. So you can keep the headers once compression is on (set <code>extended.headers.enabled=false</code> only if nobody reads them).</p>

{chart_prod}
<p><b>What it means:</b> with Debezium's producer settings (acks=all, one request in flight per connection, 16 KB batches), the producer waits on the network, not the CPU. Compressing means fewer, fuller requests, so every codec sends faster than no compression. All of them are far above what CDC capture produces, so the codec won't slow Debezium down.</p>
{details("Full benchmark table (both formats, both batch sizes, all codecs)", codec_bench_table)}
<p><b>Other settings:</b></p>
<ul>
 <li><b>zstd level:</b> keep the default (3). Level 1 was {pct(zstd1_faster)} faster with large batches but {pct(zstd1_bigger)} bigger for Avro, and no faster with Debezium's 16 KB batches.</li>
 <li><b>Topic/broker:</b> leave the topic's <code>compression.type=producer</code> (Kafka's default) so the broker stores batches as the producer compressed them instead of recompressing.</li>
 <li><b>All connectors at once:</b> set <code>producer.compression.type=zstd</code> in the Connect worker config instead of per connector. Per-connector overrides need <code>connector.client.config.override.policy=All</code>, the default since Kafka 3.0 and the setting in this lab.</li>
 <li><b>Batch size:</b> optional. Raising <code>producer.override.batch.size</code> to 256 KB with <code>linger.ms=50</code> cut zstd's Avro size by a further {pct(1 - A('large', 'zstd')['disk'] / A('connect', 'zstd')['disk'])} in the benchmark, at the cost of up to 50 ms extra latency.</li>
</ul>
<p class="note"><b>What others report:</b> published tests agree with the lab: zstd compresses best, lz4 uses the least CPU, and snappy sits in between. Those tests come from
<a href="https://blog.careem.com/posts/benchmarking-kafka-compression-for-increased-performance-and-reduced-cost">Careem</a>,
<a href="https://developer.ibm.com/articles/benefits-compression-kafka-messaging/">IBM Developer</a>,
<a href="https://miro.com/articles/engineering/how-we-optimized-our-kafka-cluster/">Miro on MSK</a> and the
<a href="https://cwiki.apache.org/confluence/spaces/KAFKA/pages/97550583/KIP-390+Support+Compression+Level">KIP-390 benchmarks</a>.
<a href="https://docs.aws.amazon.com/msk/latest/developerguide/bestpractices-kafka-client.html">AWS's MSK client best practices</a> recommend lz4 or zstd.
<a href="https://www.confluent.io/blog/apache-kafka-message-compression">Confluent</a> recommends compressing in the producer with the topic left at <code>producer</code>.
None of these tested Debezium's small CDC records with its default 16 KB, one-request-in-flight producer. That's why the lab numbers above matter.</p>

<h2>How this was measured</h2>
<ul>
 <li><b>Stack:</b> Postgres 17 → Debezium 3.7.1 (Kafka Connect) → Apache Kafka 4.4 → Spark 4.3 (local mode), Apicurio Registry 3.4 with Postgres storage. One connector per format, all reading the same table.</li>
 <li><b>Data:</b> {n_msgs:,} change events per format from a realistic generator (10,000 customers, random amounts and quantities, notes of 1–12 random words in 60% of rows, 30% updated, 2% deleted).</li>
 <li><b>Size:</b> average Kafka value bytes; disk size read from the broker after re-producing the same bytes with each codec (batch.size 131072, linger.ms 50).</li>
 <li><b>Speed:</b> Spark decode of {decode_rows:,} cached messages ({bench['scale']}× the data), {bench['runs']} timed runs after a warm-up, median reported. Excludes reading from Kafka.</li>
 <li><b>Compression:</b> a Java benchmark (<code>bench/Bench.java</code>) run inside the Connect container with Debezium's own Kafka client 4.3.1, lz4-java, snappy-java and zstd-jni jars. It replays the real Avro and JSON Schema records 20× (2.64M messages per run) with Kafka Connect's producer settings, 3 runs each, median reported. The real-connector test switched <code>pg-apicurio-avro</code> between codecs while the other connectors were paused, generated 26,400 changes per codec, and read every batch back from the broker's segment files.</li>
 <li><b>Machine:</b> Apple M5, 10 cores, Docker with 12 GB; Spark driver 6 GB.</li>
</ul>
<p class="note">Limits: generated data, one table shape and one machine; absolute speeds will differ on EMR/Glue, but the ranking should hold. The no-schema JSON timing includes Spark's schema inference pass, which is part of using it. Producer throughput was not isolated (8 connectors ran at once). Protobuf decimal conversion handles up to ~18 digits.</p>

<h3>Reproduce</h3>
<p><code>./scripts/generate-changes.sh realistic 100000</code><br>
<code>./scripts/benchmark.sh &lt;start-ms&gt; orders 5 10</code><br>
<code>./scripts/compression-bench.sh &lt;start-ms&gt; 3 20</code><br>
<code>./scripts/debezium-compression-test.sh 20000</code><br>
<code>python3 scripts/build_report.py</code></p>

<footer>Generated from <code>docs/benchmark-results.json</code>, <code>docs/breaking-change-results.json</code>, <code>docs/compression-results.jsonl</code> and <code>docs/debezium-compression-*.json</code> by <code>scripts/build_report.py</code>.</footer>
</main></body></html>
"""

out = ROOT / "docs/format-guide.html"
out.write_text(page)
print(f"wrote {out} ({len(page):,} bytes)")
