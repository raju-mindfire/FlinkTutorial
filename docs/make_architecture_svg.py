"""Generates docs/architecture.svg - an animated (SMIL, no JavaScript) diagram of the pipeline.

    python docs/make_architecture_svg.py

Timing is sped up: one event-time minute = 6 s, one 10-minute reconciler cycle = 12 s.
"""
from html import escape
from pathlib import Path

W, H = 2020, 1120
MIN = 6      # seconds per "minute" in the animation
REC = 12     # seconds per reconciler cycle
out: list[str] = []
defs: list[str] = []


def add(s: str) -> None:
    out.append(s)


def text(x, y, s, cls="t", anchor=None, extra=""):
    a = f' text-anchor="{anchor}"' if anchor else ""
    sp = ' xml:space="preserve"' if "mono" in cls else ""
    add(f'<text x="{x}" y="{y}" class="{cls}"{a}{sp} {extra}>{escape(s)}</text>')


def lines(x, y, items, cls="t", step=18, anchor=None):
    for i, s in enumerate(items):
        text(x, y + i * step, s, cls, anchor)


def box(x, y, w, h, cls="box", r=12):
    add(f'<rect x="{x}" y="{y}" width="{w}" height="{h}" rx="{r}" class="{cls}"/>')


def wire(d, dashed=False, arrow=True):
    m = ' marker-end="url(#arr)"' if arrow else ""
    c = "wire dash" if dashed else "wire"
    add(f'<path d="{d}" class="{c}"{m}/>')


def journey(pid, d):
    defs.append(f'<path id="{pid}" d="{d}"/>')


def token(pid, cls, dur, begin, move=None, shape="circle", size=7, fade_in=True):
    """A token moving along journey `pid`.
    move=None: travels the whole cycle (fades in/out at the ends).
    move=f   : travels during the first f of the cycle, then hides until the next cycle."""
    if shape == "circle":
        g = f'<circle r="{size}" class="tk {cls}"/>'
    else:
        g = f'<rect x="{-size}" y="{-size}" width="{2*size}" height="{2*size}" rx="3" class="tk {cls}"/>'
    if move is None:
        mot = f'keyPoints="0;1" keyTimes="0;1"'
        op = 'values="0;1;1;0" keyTimes="0;0.04;0.93;1"' if fade_in else 'values="1;1;1;0" keyTimes="0;0.04;0.93;1"'
    else:
        mot = f'keyPoints="0;1;1" keyTimes="0;{move};1"'
        op = f'values="0;1;1;0;0" keyTimes="0;0.02;{move};{round(move + 0.02, 3)};1"'
    add(f'<g opacity="0">{g}'
        f'<animateMotion dur="{dur}s" begin="{begin}s" repeatCount="indefinite" calcMode="linear" {mot}>'
        f'<mpath href="#{pid}"/></animateMotion>'
        f'<animate attributeName="opacity" dur="{dur}s" begin="{begin}s" repeatCount="indefinite" {op}/></g>')


# ======================================================================= frame
add(f'<rect width="{W}" height="{H}" class="bg"/>')
text(40, 52, "PropertyStream — how one page view becomes a number on the dashboard", "h1")
text(40, 80, "Top: the live path answers within seconds.   Bottom: the batch path re-checks every 10 minutes and corrects the live numbers.", "sub")

legend = [("valid", "circle", "valid event"), ("invalid", "circle", "rejected event"), ("late", "circle", "late event"),
          ("raw", "circle", "raw copy → MongoDB"), ("bucket", "rect", "minute bucket (each minute)"),
          ("fix", "rect", "correction (every 10 min)"), ("read", "circle", "dashboard read")]
lx = 40
for cls, shape, label in legend:
    if shape == "circle":
        add(f'<circle cx="{lx + 7}" cy="112" r="7" class="tk {cls}"/>')
    else:
        add(f'<rect x="{lx}" y="105" width="14" height="14" rx="3" class="tk {cls}"/>')
    text(lx + 22, 117, label, "t")
    lx += 30 + len(label) * 7.4 + 24

# ======================================================================= sources
box(40, 175, 220, 100)
lines(58, 205, ["Demo producer"], "tb")
lines(58, 228, ["~15 events / second", "valid · messy · broken · late"])
box(40, 305, 220, 100)
lines(58, 335, ["Postman / curl"], "tb")
lines(58, 358, ["POST /api/publish", "(the API forwards to Kafka)"])

# ======================================================================= Kafka
box(340, 150, 220, 600)
text(358, 178, "Apache Kafka", "h2")
text(358, 198, "topic: page-views", "t")
for i, (cy, label) in enumerate([(225, "P0"), (295, "P1"), (365, "P2")]):
    box(355, cy - 22, 190, 44, "inner", 8)
    text(366, cy + 5, label, "tb")
    for j in range(9):
        x = 395 + j * 16
        last = j == 8
        add(f'<rect x="{x}" y="{cy - 11}" width="12" height="22" rx="2" class="logblk"'
            + (f'><animate attributeName="opacity" values="0;1;1" keyTimes="0;0.3;1" dur="1.2s" begin="{i * 0.4}s" repeatCount="indefinite"/></rect>' if last else '/>'))
lines(358, 425, ["3 partitions", "key = PropertyId", "disk volume: durable", "retention: 5 hours",
                 "acks=all, idempotent", "", "2 consumer groups read", "the same events, each", "at its own pace"])

wire("M260,225 H353")
wire("M260,245 H300 V295 H353")
wire("M260,365 H353")
wire("M545,225 H575 M545,295 H575 M545,365 H575 M575,225 V365", arrow=False)
wire("M575,318 H638")
wire("M560,700 H598")
text(566, 690, "group B", "small")
text(578, 309, "group A", "small")

# ======================================================================= Flink
box(620, 150, 660, 370)
text(640, 176, "Apache Flink job · live · consumer group A", "h2")
steps = [
    (640, ["① Validate &", "standardize"], ["fix page, price,", "name, time format", "reject bad events"]),
    (798, ["② Event time"], ["UTCTime, or Kafka", "time when empty", "watermark −10 s"]),
    (956, ["③ 1-min window"], ["key: property|page", "counts while the", "minute is open"]),
    (1114, ["④ Minute bucket"], ["count · avg/min/max", "price · users", "written as a total"]),
]
for x, title, body in steps:
    box(x, 202, 140, 128, "step", 10)
    add(f'<line x1="{x + 8}" y1="318" x2="{x + 132}" y2="318" class="lane"/>')
    lines(x + 10, 224, title, "tb", 17)
    lines(x + 10, 224 + 17 * len(title) + 4, body, "s", 16)
for x in (781, 939, 1097):
    add(f'<path d="M{x},312 l8,6 l-8,6" class="chev"/>')
# window progress bar inside step 3
add('<rect x="966" y="289" width="120" height="6" rx="3" class="track"/>')
add(f'<rect x="966" y="289" width="0" height="6" rx="3" class="tk bucket"><animate attributeName="width" values="0;120" dur="{MIN}s" repeatCount="indefinite"/></rect>')

box(640, 405, 140, 50, "pill bad", 10)
lines(652, 425, ["✕ rejected", "→ invalid_events"], "s", 17)
box(956, 405, 140, 50, "pill warn", 10)
lines(968, 425, ["⏱ > 2 min late", "dropped · counted"], "s", 17)
add('<path d="M710,330 V403" class="wire thin"/><path d="M1026,330 V403" class="wire thin"/>')

wire("M710,202 V190 H1310 V215 H1353")
text(1012, 186, "recent events, for the JSON drill-down", "small")
wire("M1254,318 H1290 V257 H1353")
wire("M1325,257 V341 M1325,299 H1353 M1325,341 H1353", arrow=False)
add('<path d="M1345,299 l8,0" class="wire" marker-end="url(#arr)"/><path d="M1345,341 l8,0" class="wire" marker-end="url(#arr)"/>')
text(1258, 310, "total", "small")

wire("M710,455 V560 H1107 V643")
text(722, 552, "rejected + reason code", "small")
wire("M1184,330 V580 H1319 V643")
text(1196, 572, "upsert (skips reconciled)", "small")

# ======================================================================= Redis
box(1340, 150, 320, 330)
text(1358, 176, "Redis · hot copy (seconds)", "h2")
for i, (k, v) in enumerate([("ev:p / ev:u", "last 500 events"), ("pm:{minute}", "full bucket, zlib JSON"),
                            ("pc:{minute}", "view counts"), ("ud:{day}:{user}", "user activity"),
                            ("cache:*", "API answers, 3–10 s")]):
    y = 198 + i * 42
    box(1355, y, 290, 34, "inner", 7)
    text(1366, y + 22, k, "mono")
    text(1634, y + 22, v, "s", "end")
lines(1358, 432, ["TTL 25 h · refilled from MongoDB if lost", "Flink and reconciler use one Lua write"], "s", 17)

# ======================================================================= Archiver + MongoDB
box(600, 640, 160, 120)
lines(614, 668, ["Archiver"], "tb")
lines(614, 690, ["consumer group B", "stores every", "message as sent"], "s", 17)
wire("M760,700 H793")

box(780, 600, 880, 200)
text(798, 627, "MongoDB · persistent copy", "h2")
cols = [
    (795, "raw_logs", ["every message, as sent", "_id = partition-offset", "replay → no duplicates"]),
    (1007, "invalid_events", ["rejected events", "+ reason code", "e.g. MISSING_PRICE"]),
    (1219, "property_minute_metrics", ["same buckets as Redis", "_id = property|page|min", "reconciled: yes / no"]),
    (1431, "reconciler_runs", ["one row per run:", "new · corrected ·", "removed · Δ views"]),
]
for x, name, body in cols:
    box(x, 645, 200, 140, "inner", 9)
    text(x + 12, 670, name, "mono b")
    lines(x + 12, 694, body, "s", 18)

# ======================================================================= Reconciler
box(780, 870, 620, 150, "box recon")
add(f'<rect x="780" y="870" width="620" height="150" rx="12" class="flash"><animate attributeName="opacity" values="0;1;1;0;0" keyTimes="0;0.06;0.4;0.5;1" dur="{REC}s" repeatCount="indefinite"/></rect>')
text(798, 897, "Reconciler · every 10 minutes", "h2")
text(798, 917, "fixes what the live path missed: late events, job restarts, failed writes", "s")
lines(798, 942, ["1  take raw_logs that arrived since the last run",
                 "2  find their minutes (only minutes ≥ 4 min old: Flink is done with them)",
                 "3  recount those minutes from scratch, same rules as Flink",
                 "4  overwrite the buckets in MongoDB + Redis, mark them reconciled"], "t", 19)
add('<circle cx="1362" cy="905" r="20" class="clock"/>')
add(f'<line x1="1362" y1="905" x2="1362" y2="890" class="hand"><animateTransform attributeName="transform" type="rotate" from="0 1362 905" to="360 1362 905" dur="{REC}s" repeatCount="indefinite"/></line>')

wire("M895,785 V868")
text(905, 835, "read", "small")
wire("M1319,870 V787")
text(1329, 835, "overwrite", "small")
wire("M1400,945 H1531 V787")
wire("M1400,990 H1700 V520 H1620 V482")
text(1430, 983, "overwrite Redis too", "small")

# ======================================================================= API + dashboard
box(1745, 150, 240, 150)
text(1763, 176, "API · FastAPI", "h2")
lines(1763, 200, ["reads Redis (fast)", "MongoDB only on click", "or as a fallback", "POST /api/publish → Kafka"], "s", 19)
wire("M1660,200 H1743")
text(1668, 192, "every 5 s", "small")
wire("M1660,700 H1694 a6,6 0 0 1 12,0 H1720 V240 H1743", dashed=True)
text(1730, 470, "on click", "small", extra='transform="rotate(-90 1730 470)"')
wire("M1865,300 V338")

box(1745, 340, 240, 720)
text(1763, 368, "Dashboard", "h2")
text(1966, 368, "refresh 5 s", "small", "end")
text(1763, 400, "① Views, last hour", "tb")
rows = [("52445", 54, 43), ("29772", 46, 17), ("61750", 29, 22), ("12546", 2, 1)]
for i, (pid, l, r) in enumerate(rows):
    y = 412 + i * 25
    text(1763, y + 13, pid, "mono")
    lw, rw = l * 1.1, r * 1.1
    add(f'<rect x="1812" y="{y + 2}" width="{lw}" height="14" rx="3" class="list"><animate attributeName="width" values="{lw*0.7:.0f};{lw:.0f};{lw:.0f}" dur="{MIN}s" repeatCount="indefinite"/></rect>')
    add(f'<rect x="{1814 + lw:.0f}" y="{y + 2}" width="{rw}" height="14" rx="3" class="room"/>')
    text(1968, y + 13, str(l + r), "tb", "end")
text(1763, 538, "② Property 12546 (click)", "tb")
for x, lab, v in ((1763, "List", "54"), (1869, "Room", "43")):
    box(x, 550, 100, 52, "inner", 8)
    text(x + 10, 570, lab, "s")
    text(x + 10, 593, v, "big")
text(1763, 632, "③ Avg price · minute | hour", "tb")
add('<line x1="1763" y1="722" x2="1968" y2="722" class="track-line"/>')
import math
for i in range(12):
    base = 40 + 18 * math.sin(i / 2.0)
    hv = [base, base * 1.15, base * 0.9, base]
    vals = ";".join(f"{v:.0f}" for v in hv)
    yv = ";".join(f"{722 - v:.0f}" for v in hv)
    add(f'<rect x="{1765 + i * 17}" y="{722 - base:.0f}" width="13" height="{base:.0f}" rx="3" class="list">'
        f'<animate attributeName="height" values="{vals}" dur="{MIN * 2}s" repeatCount="indefinite"/>'
        f'<animate attributeName="y" values="{yv}" dur="{MIN * 2}s" repeatCount="indefinite"/></rect>')
text(1763, 756, "④ Users today", "tb")
for i, (n, c) in enumerate([("Sam Das", 27), ("Arjun Das", 26), ("Ravi Basu", 25)]):
    text(1763, 780 + i * 21, n, "s")
    text(1968, 780 + i * 21, f"{c} properties", "s", "end")
text(1763, 862, "⑤ Click any row → exact JSON", "tb")
box(1760, 872, 210, 172, "code", 8)
lines(1770, 893, ['{', '  "PropertyId": 12546,', '  "Price": 450.00,', '  "User": {"Id": 455,',
                  '    "Name": "Test User"},', '  "UTCTime": "",', '  "Page": "List"', '}'], "mono sm", 18)

# ======================================================================= example panel
box(40, 790, 700, 270, "box soft")
text(58, 817, "One event, before → after (example)", "h2")
text(58, 845, "As sent (raw_logs)", "tb")
lines(58, 868, ['{"PropertyId": "12546",', ' "Price": "199.999",', ' "User": {"Id": 455,',
                '   "Name": "  test   user "},', ' "UTCTime": "",', ' "Page": " room "}'], "mono sm", 18)
text(262, 930, "→", "arrow")
text(290, 845, "Standardized (Flink)", "tb")
lines(290, 868, ["propertyId  12546", "price       200.00", "userId      455", "userName    test user",
                 "page        Room", "eventTime   Kafka time"], "mono sm", 18)
text(462, 930, "→", "arrow")
text(490, 845, "Minute bucket", "tb")
lines(490, 868, ["12546 | Room | 10:31", "count     7", "avgPrice  182.40", "min/max   150 / 231",
                 "users     455×2, 463×1"], "mono sm", 18)
text(58, 1040, "Bad events never reach a bucket: they go to invalid_events with a reason code.", "s")

text(40, 1098, "Animation is sped up: 1 minute ≈ 6 s, the 10-minute reconciler cycle ≈ 12 s.  "
     "Buckets are written as totals (never +1), so replays and late window firings cannot double-count.", "sub")

# ======================================================================= journeys (invisible paths) + tokens
journey("jValidA", "M260,225 H545 H575 V318 H1026")
journey("jValidB", "M260,365 H545 H575 V318 H1026")
journey("jInvalid", "M260,245 H300 V295 H545 H575 V318 H710 V430 V560 H1107 V720")
journey("jLate", "M260,225 H545 H575 V318 H1026 V430")
journey("jRaw", "M545,295 H560 V700 H895 V730")
journey("jRecent", "M710,204 V190 H1310 V215 H1500")
journey("jB_pm", "M1026,318 H1290 V257 H1500")
journey("jB_pc", "M1026,318 H1290 V257 H1325 V299 H1500")
journey("jB_ud", "M1026,318 H1290 V257 H1325 V341 H1500")
journey("jB_mongo", "M1026,318 H1184 V580 H1319 V720")
journey("jRecRead", "M895,735 V905")
journey("jRecM", "M1319,905 V720")
journey("jRecRuns", "M1400,945 H1531 V720")
journey("jRecRedis", "M1400,990 H1700 V520 H1620 V420")
journey("jRead", "M1600,200 H1800")
journey("jDash", "M1865,240 V400")
journey("jClick", "M1600,700 H1694 H1720 V240 H1800")

for b in (0, 0.8, 1.6, 2.4, 3.2):
    token("jValidA", "valid", 4, b)
for b in (0.4, 2.4):
    token("jValidB", "valid", 4, b)
token("jInvalid", "invalid", 6, 1.0)
token("jLate", "late", 6, 3.5, move=0.75)
for b in (0, 0.7, 1.4):
    token("jRaw", "raw", 2.1, b, size=6)
for b in (0.3, 1.55):
    token("jRecent", "valid", 2.5, b, size=5)
for pid in ("jB_pm", "jB_pc", "jB_ud", "jB_mongo"):
    token(pid, "bucket", MIN, 0, move=0.3, shape="rect", size=7)
for b in (0, 0.25, 0.5):
    token("jRecRead", "raw", REC, b, move=0.12, size=6)
for pid in ("jRecM", "jRecRuns", "jRecRedis"):
    token(pid, "fix", REC, 1.6, move=0.22 if pid != "jRecRedis" else 0.3, shape="rect", size=7)
for b in (0, 1.25):
    token("jRead", "read", 2.5, b, move=0.45, size=5)
    token("jDash", "read", 2.5, b + 0.6, move=0.45, size=5)
token("jClick", "read", 8, 4, move=0.3, size=5)

STYLE = """
:root { --bg:#f7f7f5; --surface:#ffffff; --surface2:#f1f1ee; --border:#d6d6d0; --text:#191919; --muted:#5c5c5c;
  --wire:#9b9b94; --valid:#257de0; --invalid:#dc3c3d; --late:#c98500; --raw:#8a8f98; --bucket:#6a4ce2;
  --fix:#0a9a20; --room:#f47230; --code:#f3f3f0; }
@media (prefers-color-scheme: dark) { :root { --bg:#111111; --surface:#1b1b1b; --surface2:#242424; --border:#363636;
  --text:#efefef; --muted:#a3a3a3; --wire:#6e6e6e; --valid:#338ced; --invalid:#eb6263; --late:#f2a600; --raw:#9aa0a8;
  --bucket:#9887ef; --fix:#0aac23; --room:#e76624; --code:#151515; } }
text { font-family: system-ui, -apple-system, "Segoe UI", Roboto, sans-serif; fill: var(--muted); }
.bg { fill: var(--bg); }
.h1 { font-size: 26px; font-weight: 700; fill: var(--text); }
.h2 { font-size: 16px; font-weight: 700; fill: var(--text); }
.sub { font-size: 14px; }
.t { font-size: 13px; }
.tb { font-size: 13px; font-weight: 600; fill: var(--text); }
.s { font-size: 12px; }
.small { font-size: 11px; }
.big { font-size: 20px; font-weight: 700; fill: var(--text); }
.arrow { font-size: 26px; fill: var(--muted); }
.mono { font-family: ui-monospace, "Cascadia Code", Consolas, monospace; font-size: 12px; fill: var(--text);  white-space: pre; }
.mono.sm { font-size: 11.5px; }
.mono.b { font-weight: 700; }
.box { fill: var(--surface); stroke: var(--border); stroke-width: 1.5; }
.box.soft { fill: var(--surface2); }
.inner { fill: var(--surface2); stroke: var(--border); stroke-width: 1; }
.step { fill: var(--surface2); stroke: var(--border); stroke-width: 1; }
.code { fill: var(--code); stroke: var(--border); stroke-width: 1; }
.pill { stroke-width: 1.2; }
.pill.bad { fill: var(--surface); stroke: var(--invalid); }
.pill.warn { fill: var(--surface); stroke: var(--late); }
.logblk { fill: var(--valid); opacity: .35; }
.wire { fill: none; stroke: var(--wire); stroke-width: 2; }
.wire.thin { stroke-width: 1.5; stroke-dasharray: 3 4; }
.wire.dash { stroke-dasharray: 6 5; }
.chev { fill: none; stroke: var(--muted); stroke-width: 2; }
.arrowhead { fill: var(--wire); }
.track { fill: var(--border); }
.lane { stroke: var(--border); stroke-width: 1; stroke-dasharray: 2 4; }
.track-line { stroke: var(--border); stroke-width: 1; }
.tk { stroke: var(--surface); stroke-width: 2; }
.valid { fill: var(--valid); } .invalid { fill: var(--invalid); } .late { fill: var(--late); }
.raw { fill: var(--raw); } .bucket { fill: var(--bucket); } .fix { fill: var(--fix); } .read { fill: var(--text); }
.list { fill: var(--valid); } .room { fill: var(--room); }
.flash { fill: none; stroke: var(--fix); stroke-width: 3; opacity: 0; }
.clock { fill: var(--surface2); stroke: var(--muted); stroke-width: 2; }
.hand { stroke: var(--fix); stroke-width: 3; stroke-linecap: round; }
"""

svg = (f'<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 {W} {H}" width="{W}" height="{H}" role="img" '
       f'aria-label="PropertyStream architecture: events flow from producers into Kafka, through a Flink job into Redis '
       f'and MongoDB, are archived raw to MongoDB, corrected every 10 minutes by a reconciler, and served by a FastAPI API to a dashboard.">'
       f'<title>PropertyStream data flow</title><style>{STYLE}</style><defs>'
       '<marker id="arr" viewBox="0 0 10 10" refX="9" refY="5" markerWidth="7" markerHeight="7" orient="auto-start-reverse">'
       '<path d="M0,0 L10,5 L0,10 z" class="arrowhead"/></marker>'
       + "".join(defs) + "</defs>" + "".join(out) + "</svg>")

target = Path(__file__).with_name("architecture.svg")
target.write_text(svg, encoding="utf-8")
print(f"wrote {target} ({len(svg) // 1024} KB)")
