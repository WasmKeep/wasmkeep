#!/usr/bin/env python3
"""Draws docs/images/kill-a-node.svg: three nodes, one of them dies, its actors come back from the bucket.

One file without a script, so it moves on the docs site and in a README alike. What it says without motion is its last
state (also at `kill-a-node.svg#still`): node a stopped, its actors on the other two. That is what shows when motion is off on the device. The seconds on
the clock are measured (the median of 37 kills); the scene passes quickly over most of the wait.
"""

LOOP = 18.0
KILL, LEASE_OUT, BACK, RESET = 4.2, 9.2, 12.3, 16.4
CLOCK = [(KILL, 0.0), (LEASE_OUT, 14.1), (BACK, 16.4)]

NIGHT, DEEP, LIT, DIM = "#081838", "#04091a", "#f3f6fb", "#a3b4d0"
TEAL, GOLD, ALARM, SAVED, VIOLET = "#21d4fd", "#ffc94d", "#ff6f5e", "#2fd69a", "#4da3ff"

W, H = 960, 560
NODE_W, NODE_H, NODE_Y = 270, 178, 150
NODES = {"a": 50, "b": 345, "c": 640}
TUB = (130, 428, 700, 104)
SLOTS = (76, 134)
USERS = [(330, 104), (405, 104), (480, 104), (555, 104), (630, 104)]
MONO = "ui-monospace, SFMono-Regular, Menlo, Consolas, monospace"

rules, body = [], []
made = 0


def css(props):
    return ";".join(f"{k}:{v}" for k, v in props.items())


def moving(steps, ease="linear"):
    """A class that goes through `steps`, [(second, {property: value})], once in every loop."""
    global made
    made += 1
    name = f"k{made}"
    steps = sorted(steps, key=lambda s: s[0])
    if steps[0][0] > 0:
        steps.insert(0, (0, steps[0][1]))
    if steps[-1][0] < LOOP:
        steps.append((LOOP, steps[-1][1]))
    frames = "".join(f"{100 * t / LOOP:.3f}%{{{css(p)}}}" for t, p in steps)
    rules.append(f"@keyframes {name}{{{frames}}}.{name}{{animation:{name} {LOOP:g}s {ease} infinite}}")
    return name


def shown(*spans, fade=0.25, top=1):
    """A class that is there only in `spans`, [(from, to)]."""
    steps = [(0, {"opacity": top if spans[0][0] <= 0 else 0})]
    for begin, end in spans:
        if begin > 0:
            steps += [(begin, {"opacity": 0}), (begin + fade, {"opacity": top})]
        if end < LOOP:
            steps += [(end - fade, {"opacity": top}), (end, {"opacity": 0})]
    return moving(steps)


def add(text):
    body.append(text)


def text(x, y, words, size=14, fill=LIT, weight=500, anchor="start", mono=False, more=""):
    family = f' style="font-family:{MONO}"' if mono else ""
    add(f'<text x="{x}" y="{y}" font-size="{size}" fill="{fill}" font-weight="{weight}" text-anchor="{anchor}"{family}{more}>{words}</text>')


def streak(path, begin, end, color, width=2.5, tail=16):
    """A light that runs along `path`: a wide soft stroke under a narrow bright one. No filter, so it costs little."""
    run = moving([(begin, {"stroke-dashoffset": tail, "opacity": 0}), (begin + 0.02, {"stroke-dashoffset": tail, "opacity": 1}),
                  (end, {"stroke-dashoffset": -100, "opacity": 1}), (end + 0.02, {"stroke-dashoffset": -100, "opacity": 0})])
    for w, o in ((width * 4.5, 0.16), (width * 2.2, 0.3), (width, 1)):
        add(f'<g opacity="{o}"><path class="{run}" d="{path}" pathLength="100" fill="none" stroke="{color}" stroke-width="{w:g}" '
            f'stroke-linecap="round" stroke-dasharray="{tail} 300" opacity="0"/></g>')


def spot(node, slot):
    return NODES[node] + 46, NODE_Y + SLOTS[slot]


def user(i):
    return USERS[i]


def down(a, b):
    """A soft curve from a point to one below (or above) it."""
    (x1, y1), (x2, y2) = a, b
    bend = (y2 - y1) * 0.5
    return f"M{x1} {y1}C{x1} {y1 + bend:g} {x2} {y2 - bend:g} {x2} {y2}"


COPIES = {"alice": 235, "bob": 398, "carol": 561, "dan": 724}
COPY_Y = TUB[1] + 44


def copy(name):
    return COPIES[name] - 34, COPY_Y


def orb(x, y, tint, name, counts, label, classes="", ghost=False):
    """An actor: a light with its number in it. `counts`: [(number, class or None)]."""
    add(f'<g transform="translate({x} {y})"><g class="{classes}">')
    add(f'<circle r="36" fill="url(#halo-{tint})" class="breath"/><circle r="21" fill="url(#orb-{tint})"/>'
        '<ellipse cx="-6" cy="-9" rx="8" ry="5" fill="#fff" opacity=".45"/>')
    for number, cls in counts:
        add(f'<text y="6" font-size="17" font-weight="700" fill="{NIGHT}" text-anchor="middle"{cls}>{number}</text>')
    add(f'<text x="36" y="0" font-size="15" font-weight="600" fill="{LIT}" style="font-family:{MONO}">{name}</text>'
        f'<text x="36" y="18" font-size="12.5" fill="{DIM}">{label}</text>')
    add("</g></g>")


def cls(name):
    return f' class="{name}"'


# ---- The stage

add(f'<rect width="{W}" height="{H}" rx="20" fill="url(#night)"/><rect width="{W}" height="{H}" rx="20" fill="url(#dawn)"/>'
    f'<rect width="{W}" height="{H}" rx="20" fill="url(#top)"/>')

for i in range(54):
    sx, sy = (i * 197 + 31) % W, (i * i * 53 + i * 89 + 17) % 420
    if NODE_Y - 8 < sy < NODE_Y + NODE_H + 8 and any(x - 8 < sx < x + NODE_W + 8 for x in NODES.values()) or 30 < sy < 125:
        continue
    add(f'<circle cx="{sx}" cy="{sy}" r="{(0.7, 1, 1.4)[i % 3]}" fill="#d3e3ff" opacity="{(0.5, 0.28, 0.4)[i % 3]}"' + (' class="breath"' if i % 6 == 0 else "") + "/>")

# What happens now, in words. The still picture says the last of them.
SAYS = [
    (0, KILL, "Every saved write is in the bucket before you get your answer."),
    (KILL, 6.0, "Node a dies."),
    (6.0, LEASE_OUT, "The others wait until node a is certain to have stopped."),
    (LEASE_OUT, 11.4, "Its actors start again on the others, from the bucket."),
    (11.4, LOOP, "Every saved write is still there."),
]
for begin, end, words in SAYS:
    last = end == LOOP
    name = shown((begin, end if not last else LOOP - 0.3), fade=0.3)
    text(50, 54, words, 21, weight=650, more=f'{cls(name)} opacity="{1 if last else 0}"')

# The clock: whole seconds, then the measured end.
clock_on = shown((KILL - 0.05, RESET + 0.6), fade=0.2)
add(f'<g class="{clock_on}">')


def at(second):
    for (t0, s0), (t1, s1) in zip(CLOCK, CLOCK[1:]):
        if second <= s1:
            return t0 + (t1 - t0) * (second - s0) / (s1 - s0)
    return BACK


for s in range(17):
    begin, end = at(s), at(min(s + 1, 16.4))
    one = moving([(begin, {"opacity": 0}), (begin + 0.001, {"opacity": 1}), (end, {"opacity": 1}), (end + 0.001, {"opacity": 0})])
    text(910, 56, f'{s}<tspan font-size="17" font-weight="500"> s</tspan>', 34, weight=650, anchor="end", more=f'{cls(one)} opacity="0"')
done = moving([(BACK, {"opacity": 0, "transform": "scale(.9)"}), (BACK + 0.18, {"opacity": 1, "transform": "scale(1.07)"}),
               (BACK + 0.4, {"opacity": 1, "transform": "scale(1)"})], "ease-out")
add(f'<g style="transform-origin:880px 46px" class="{done}">')
text(910, 56, '16.4<tspan font-size="17" font-weight="500"> s</tspan>', 34, SAVED, 650, "end")
add("</g>")
text(910, 78, "since the kill", 13, DIM, anchor="end")
add("</g>")

# ---- Who asks

for x, y in USERS:
    add(f'<circle cx="{x}" cy="{y}" r="4" fill="{LIT}" opacity=".85"/><path d="M{x - 9} {y + 15}a9 8 0 0 1 18 0" fill="{LIT}" opacity=".55"/>')

# ---- The nodes

for node, x in NODES.items():
    dies = node == "a"
    add(f'<g style="transform-origin:{x + NODE_W / 2}px {NODE_Y + NODE_H / 2}px"' + (cls(moving([
        (KILL, {"transform": "none"}), (KILL + 0.05, {"transform": "translate(-7px,2px) rotate(-.6deg)"}),
        (KILL + 0.11, {"transform": "translate(6px,-1px) rotate(.5deg)"}), (KILL + 0.18, {"transform": "translate(-4px,1px)"}),
        (KILL + 0.26, {"transform": "translate(2px,0)"}), (KILL + 0.36, {"transform": "none"})])) if dies else "") + ">")
    alive = moving([(KILL, {"opacity": 1}), (KILL + 0.3, {"opacity": 0}), (RESET, {"opacity": 0}), (RESET + 1, {"opacity": 1})]) if dies else ""
    dead = moving([(KILL + 0.24, {"opacity": 0}), (KILL + 0.5, {"opacity": 1}), (RESET, {"opacity": 1}), (RESET + 1, {"opacity": 0})]) if dies else ""
    add(f'<g class="{alive}" opacity="{0 if dies else 1}"><rect x="{x}" y="{NODE_Y}" width="{NODE_W}" height="{NODE_H}" rx="18" fill="url(#glass)" stroke="url(#edge)" stroke-width="1.5"/>'
        f'<circle cx="{x + 22}" cy="{NODE_Y + 26}" r="4.500" fill="{SAVED}"/></g>')
    if dies:
        add(f'<g class="{dead}"><rect x="{x}" y="{NODE_Y}" width="{NODE_W}" height="{NODE_H}" rx="18" fill="#030714" fill-opacity=".62" stroke="#4b6391" stroke-width="1.5" stroke-dasharray="6 6"/>'
            f'<circle cx="{x + 22}" cy="{NODE_Y + 26}" r="4.500" fill="{ALARM}"/>')
        text(x + 90, NODE_Y + 31, "stopped", 13, ALARM, 600)
        for slot in (0, 1):
            cx, cy = spot("a", slot)
            add(f'<circle cx="{cx}" cy="{cy}" r="20" fill="none" stroke="#4b6391" stroke-width="1.5" stroke-dasharray="4 5"/>')
            text(cx + 36, cy + 5, ("alice", "bob")[slot], 15, "#8199c2", 500, mono=True)
        add("</g>")
    text(x + 36, NODE_Y + 31, f"node {node}", 15, weight=650)
    # Its lease: fifteen lights, one for each second the others must wait.
    for i in range(15):
        lx = x + NODE_W - 20 - (14 - i) * 7
        light = ""
        if dies:
            off = at(14.1 * (15 - i) / 15)
            light = cls(moving([(off - 0.12, {"opacity": 1}), (off, {"opacity": 0.12}), (RESET + 0.3 + i * 0.04, {"opacity": 0.12}), (RESET + 0.5 + i * 0.04, {"opacity": 1})]))
        add(f'<circle cx="{lx}" cy="{NODE_Y + 26}" r="2.400" fill="{GOLD if dies else VIOLET}" opacity="{0.12 if dies else 0.8}"{light}/>')
    add("</g>")

# ---- The bucket

tx, ty, tw, th = TUB
add(f'<rect x="{tx - 14}" y="{ty - 12}" width="{tw + 28}" height="{th + 26}" rx="34" fill="{VIOLET}" opacity=".10"/>'
    f'<rect x="{tx}" y="{ty}" width="{tw}" height="{th}" rx="24" fill="url(#tub)" stroke="url(#edge)" stroke-width="1.5"/>')
text(W / 2, ty + 91, "one shared bucket", 13, "#d3e3ff", 500, "middle")

LANDED, LANDED_AGAIN, LAST = 2.0, 11.55, LOOP - 0.3
# Who writes when (the start of the write), and each one's number at the start.
WRITES = {"alice": (1, [0.72, 10.25, 13.9]), "bob": (7, [13.4]), "carol": (4, [5.3, 13.0]), "dan": (9, [1.5, 7.2])}


def history(name, late):
    """[(number, from, to)]: it grows `late` seconds after a write starts."""
    first, starts = WRITES[name]
    edges = [0, *(s + late for s in starts), LOOP]
    return [(first + i, a, b) for i, (a, b) in enumerate(zip(edges, edges[1:]))]


def numbers(name):
    """The number in the light. Without motion, the last one shows."""
    return [(n, cls(shown((a, b), fade=0.05)) + f' opacity="{1 if b == LOOP else 0}"') for n, a, b in history(name, 0.65)]


for name in COPIES:
    x, y = copy(name)
    tint = TEAL if name in ("alice", "carol") else GOLD
    add(f'<g transform="translate({x} {y - 10})">')
    for i, o in ((2, 0.45), (1, 0.7), (0, 1)):
        add(f'<path d="M-15 {i * 7 - 3}v6c0 7 30 7 30 0v-6" fill="{tint}" opacity="{o}"/>')
    add(f'<ellipse cy="-3" rx="15" ry="5.500" fill="#fff" opacity=".85"/>')
    for when in [b for _, _, b in history(name, 1.3) if b < LOOP]:
        ring = moving([(when, {"opacity": 0, "transform": "scale(.5)"}), (when + 0.05, {"opacity": 0.9, "transform": "scale(.6)"}), (when + 0.8, {"opacity": 0, "transform": "scale(1.9)"})], "ease-out")
        add(f'<circle cy="6" r="24" fill="none" stroke="{SAVED}" stroke-width="2" class="{ring}" opacity="0"/>')
    add("</g>")
    text(x + 26, y - 3, name, 14, LIT, 600, mono=True)
    for n, begin, end in history(name, 1.3):
        text(x + 26, y + 15, f"{n} saved", 12.5, "#cfe0ff", more=f'{cls(shown((begin, end), fade=0.12))} opacity="{1 if end == LOOP else 0}"')

# ---- What travels

alice_a, bob_a, carol, dan = spot("a", 0), spot("a", 1), spot("b", 0), spot("c", 0)
alice_b, bob_c = spot("b", 1), spot("c", 1)


def under(name):
    x, _ = copy(name)
    return x, ty + 14


def below(p):
    return p[0], p[1] + 22


def above(p):
    return p[0], p[1] - 22


def write(who, actor, name, tint, begin):
    """Ask, save, and only then answer."""
    u = (user(who)[0], user(who)[1] + 18)
    streak(down(u, above(actor)), begin, begin + 0.6, LIT)
    streak(down(below(actor), under(name)), begin + 0.7, begin + 1.25, tint)
    streak(down(under(name), below(actor)), begin + 1.3, begin + 1.75, SAVED, 2)
    streak(down(above(actor), u), begin + 1.8, begin + 2.3, SAVED, 2)
    tick = moving([(begin + 2.3, {"opacity": 0, "transform": "translateY(4px)"}), (begin + 2.45, {"opacity": 1, "transform": "none"}),
                   (begin + 3.0, {"opacity": 1, "transform": "none"}), (begin + 3.3, {"opacity": 0, "transform": "translateY(-5px)"})], "ease-out")
    x, y = user(who)
    add(f'<path d="M{x - 6} {y - 15}l4.500 4.500l8-9" fill="none" stroke="{SAVED}" stroke-width="3" stroke-linecap="round" stroke-linejoin="round" class="{tick}" opacity="0"/>')


write(0, alice_a, "alice", TEAL, 0.72)
write(3, dan, "dan", GOLD, 1.5)
write(2, carol, "carol", TEAL, 5.3)
write(4, dan, "dan", GOLD, 7.2)
write(3, carol, "carol", TEAL, 13.0)
write(4, bob_c, "bob", GOLD, 13.4)
write(1, alice_b, "alice", TEAL, 13.9)

# A write for alice while nobody runs it: it waits, and is answered at the end.
u1 = (user(1)[0], user(1)[1] + 18)
held = moving([(4.6, {"opacity": 0}), (4.9, {"opacity": 1}), (BACK - 0.1, {"opacity": 1}), (BACK + 0.1, {"opacity": 0})])
add(f'<g class="{held}" opacity="0"><g transform="translate({user(1)[0]} {user(1)[1] - 16})"><circle r="7" fill="none" stroke="{GOLD}" stroke-width="2.500" stroke-dasharray="26 18" stroke-linecap="round" class="spin"/></g></g>')
streak(down(u1, above(alice_b)), 10.35, 10.85, LIT)
streak(down(below(alice_b), under("alice")), 10.95, 11.5, TEAL)
streak(down(under("alice"), below(alice_b)), 11.55, 11.9, SAVED, 2)
streak(down(above(alice_b), u1), 11.93, BACK, SAVED, 2)
x, y = user(1)
tick = moving([(BACK, {"opacity": 0, "transform": "scale(.6)"}), (BACK + 0.15, {"opacity": 1, "transform": "scale(1.25)"}), (BACK + 0.35, {"opacity": 1, "transform": "scale(1)"}),
               (13.6, {"opacity": 1, "transform": "scale(1)"}), (13.9, {"opacity": 0, "transform": "scale(1)"})], "ease-out")
add(f'<path style="transform-origin:{x}px {y - 14}px" d="M{x - 6} {y - 15}l4.500 4.500l8-9" fill="none" stroke="{SAVED}" stroke-width="3" stroke-linecap="round" stroke-linejoin="round" class="{tick}" opacity="0"/>')

# From the bucket back to life: a braid of lights for each of the two.
for name, goal, tint in (("alice", alice_b, TEAL), ("bob", bob_c, GOLD)):
    x0, y0 = under(name)
    x1, y1 = below(goal)
    beam = moving([(LEASE_OUT + 0.15, {"opacity": 0}), (LEASE_OUT + 0.6, {"opacity": 0.34}), (BACK - 1.6, {"opacity": 0.34}), (BACK - 1.1, {"opacity": 0})])
    middle = f"M{x0} {y0}C{x0} {y0 - 70} {x1} {y1 + 74} {x1} {y1}"
    for w, o in ((34, 0.28), (16, 0.5), (5, 0.8)):
        add(f'<g opacity="{o}"><path d="{middle}" fill="none" stroke="{tint}" stroke-width="{w}" stroke-linecap="round" class="{beam}" opacity="0"/></g>')
    for i in range(12):
        side = (-1) ** i * (10 + 7 * i)
        path = f"M{x0} {y0}C{x0 + side:g} {y0 - 58} {x1 - side * 0.8:g} {y1 + 62} {x1} {y1}"
        begin = LEASE_OUT + 0.25 + i * 0.075
        streak(path, begin, begin + 0.72, "#fff" if i % 4 == 3 else tint, 1.5, 34)
    land = moving([(10.2, {"opacity": 0, "transform": "scale(.4)"}), (10.25, {"opacity": 0.9, "transform": "scale(.5)"}), (11.1, {"opacity": 0, "transform": "scale(2.6)"})], "ease-out")
    add(f'<g transform="translate({goal[0]} {goal[1]})"><circle r="24" fill="none" stroke="{tint}" stroke-width="2" class="{land}" opacity="0"/></g>')

# ---- The actors

GONE = {"opacity": 0, "transform": "scale(.2)"}
HERE = {"opacity": 1, "transform": "scale(1)"}
leaves = moving([(KILL, HERE), (KILL + 0.1, {"opacity": 1, "transform": "scale(1.18)"}), (KILL + 0.34, GONE), (RESET + 0.3, GONE), (RESET + 1, HERE)], "ease-in")


def comes(begin):
    return moving([(begin, GONE), (begin + 0.28, {"opacity": 1, "transform": "scale(1.16)"}), (begin + 0.5, {"opacity": 1, "transform": "scale(.97)"}), (begin + 0.7, HERE),
                   (RESET, HERE), (RESET + 0.6, GONE)], "ease-out")


for p, tint, name, counts in (
    (alice_a, "teal", "alice", numbers("alice")[:2]),
    (bob_a, "gold", "bob", numbers("bob")[:1]),
):
    add('<g opacity="0" class="still-off">')
    orb(*p, tint, name, counts, "its own database", leaves)
    add("</g>")
orb(*carol, "teal", "carol", numbers("carol"), "its own database")
orb(*dan, "gold", "dan", numbers("dan"), "its own database")
orb(*alice_b, "teal", "alice", numbers("alice")[1:], "back, with its data", comes(10.15))
orb(*bob_c, "gold", "bob", numbers("bob"), "back, with its data", comes(10.3))

# The kill itself: a ring that runs out, a flash, and sparks where the two actors were.
cx, cy = NODES["a"] + NODE_W / 2, NODE_Y + NODE_H / 2
for late, width in ((0, 3), (0.12, 1.5)):
    ring = moving([(KILL + late, {"opacity": 0, "transform": "scale(.1)"}), (KILL + late + 0.03, {"opacity": 0.95, "transform": "scale(.16)"}), (KILL + late + 0.95, {"opacity": 0, "transform": "scale(1)"})], "cubic-bezier(.1,.7,.3,1)")
    add(f'<circle cx="{cx}" cy="{cy}" r="230" fill="none" stroke="{ALARM}" stroke-width="{width}" style="transform-origin:{cx}px {cy}px" class="{ring}" opacity="0"/>')
flash = moving([(KILL, {"opacity": 0}), (KILL + 0.04, {"opacity": 0.5}), (KILL + 0.4, {"opacity": 0})])
add(f'<rect x="{NODES["a"]}" y="{NODE_Y}" width="{NODE_W}" height="{NODE_H}" rx="18" fill="{ALARM}" class="{flash}" opacity="0"/>')
for (sx, sy), tint in ((alice_a, TEAL), (bob_a, GOLD)):
    for i in range(10):
        dx, dy = [(38, 4), (30, -26), (8, -40), (-16, -34), (-36, -14), (-34, 16), (-14, 36), (12, 40), (30, 26), (46, -12)][i]
        fly = moving([(KILL + 0.16, {"opacity": 0, "transform": "none"}), (KILL + 0.2, {"opacity": 1, "transform": "none"}), (KILL + 1.05 + i * 0.03, {"opacity": 0, "transform": f"translate({dx * 1.5:g}px,{dy * 1.4 + 14:g}px) scale(.3)"})], "cubic-bezier(.1,.7,.4,1)")
        add(f'<circle cx="{sx}" cy="{sy}" r="{3.4 - i % 3 * 0.7:g}" fill="{tint}" class="{fly}" opacity="0"/>')


def halo(name, tint):
    return (f'<radialGradient id="halo-{name}"><stop offset=".45" stop-color="{tint}" stop-opacity=".42"/><stop offset="1" stop-color="{tint}" stop-opacity="0"/></radialGradient>'
            f'<radialGradient id="orb-{name}" cx=".38" cy=".3" r=".8"><stop offset="0" stop-color="#fff"/><stop offset=".4" stop-color="{tint}"/><stop offset="1" stop-color="{tint}" stop-opacity=".82"/></radialGradient>')


DEFS = f"""<defs>
<linearGradient id="night" x1="0" y1="0" x2="0" y2="1"><stop offset="0" stop-color="{NIGHT}"/><stop offset="1" stop-color="{DEEP}"/></linearGradient>
<radialGradient id="dawn" cx=".5" cy="1.050" r=".62"><stop offset="0" stop-color="#1162ff" stop-opacity=".55"/><stop offset="1" stop-color="#1162ff" stop-opacity="0"/></radialGradient>
<radialGradient id="top" cx=".5" cy="-.1" r=".55"><stop offset="0" stop-color="#21d4fd" stop-opacity=".13"/><stop offset="1" stop-color="#21d4fd" stop-opacity="0"/></radialGradient>
<linearGradient id="glass" x1="0" y1="0" x2="0" y2="1"><stop offset="0" stop-color="#fff" stop-opacity=".13"/><stop offset="1" stop-color="#fff" stop-opacity=".045"/></linearGradient>
<linearGradient id="edge" x1="0" y1="0" x2="0" y2="1"><stop offset="0" stop-color="#a9ccff" stop-opacity=".75"/><stop offset="1" stop-color="#a9ccff" stop-opacity=".16"/></linearGradient>
<linearGradient id="tub" x1="0" y1="0" x2="0" y2="1"><stop offset="0" stop-color="#1f72ff"/><stop offset="1" stop-color="#0c45c4"/></linearGradient>
{halo("teal", TEAL)}{halo("gold", GOLD)}
</defs>"""

STYLE = """<style>
text{font-family:system-ui,-apple-system,"Segoe UI",Roboto,Ubuntu,sans-serif;font-variant-numeric:tabular-nums}
.breath{animation:breath 3.6s ease-in-out infinite alternate}.spin{animation:spin 1s linear infinite}
@keyframes breath{from{opacity:.65}to{opacity:1}}@keyframes spin{to{transform:rotate(360deg)}}
@media (prefers-reduced-motion:no-preference){.still-off{opacity:1}}
""" + "".join(rules) + """
@media (prefers-reduced-motion:reduce){*{animation:none!important}}
#still:target *{animation:none!important}#still:target .still-off{opacity:0}
</style>"""

print(f'<svg xmlns="http://www.w3.org/2000/svg" id="still" viewBox="0 0 {W} {H}" role="img" aria-labelledby="t d">'
      "<title id=\"t\">A node dies, and its actors come back on the others</title>"
      "<desc id=\"d\">Three nodes run actors, each with its own database. A write goes to the shared bucket before the user gets an answer. Node a is killed. "
      "The other nodes wait about 14 seconds, until it is certain that node a has stopped. Then its actors, alice and bob, start again on nodes b and c from their data in the bucket. "
      "16.4 seconds after the kill, alice answers the write that waited, with every saved write still there.</desc>"
      + DEFS + STYLE + "".join(body) + "</svg>")
