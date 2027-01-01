"""What the scenes of the docs share: colours, motion, lights and the frame. A scene sets `kit.LOOP` before it draws."""

LOOP = 18.0
NIGHT, DEEP, LIT, DIM = "#081838", "#04091a", "#f3f6fb", "#a3b4d0"
TEAL, GOLD, ALARM, SAVED, VIOLET = "#21d4fd", "#ffc94d", "#ff6f5e", "#2fd69a", "#4da3ff"
W, H = 960, 560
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


def streak(path, begin, end, color, width=2.5, tail=16, reach=100):
    """A light that runs along `path`, up to `reach` percent of it."""
    last = -reach if reach == 100 else tail - reach
    run = moving([(begin, {"stroke-dashoffset": tail, "opacity": 0}), (begin + 0.02, {"stroke-dashoffset": tail, "opacity": 1}),
                  (end, {"stroke-dashoffset": last, "opacity": 1}), (end + (0.02 if reach == 100 else 0.35), {"stroke-dashoffset": last, "opacity": 0})])
    for w, o in ((width * 4.5, 0.16), (width * 2.2, 0.3), (width, 1)):
        add(f'<g opacity="{o}"><path class="{run}" d="{path}" pathLength="100" fill="none" stroke="{color}" stroke-width="{w:g}" '
            f'stroke-linecap="round" stroke-dasharray="{tail} 300" opacity="0"/></g>')


def down(a, b):
    """A soft curve from a point to one below (or above) it."""
    (x1, y1), (x2, y2) = a, b
    bend = (y2 - y1) * 0.5
    return f"M{x1} {y1}C{x1} {y1 + bend:g} {x2} {y2 - bend:g} {x2} {y2}"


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


def sky(free=()):
    add(f'<rect width="{W}" height="{H}" rx="20" fill="url(#night)"/><rect width="{W}" height="{H}" rx="20" fill="url(#dawn)"/>'
        f'<rect width="{W}" height="{H}" rx="20" fill="url(#top)"/>')
    for i in range(54):
        sx, sy = (i * 197 + 31) % W, (i * i * 53 + i * 89 + 17) % 540
        if any(x <= sx <= x + w and y <= sy <= y + h for x, y, w, h in free):
            continue
        add(f'<circle cx="{sx}" cy="{sy}" r="{(0.7, 1, 1.4)[i % 3]}" fill="#d3e3ff" opacity="{(0.5, 0.28, 0.4)[i % 3]}"' + (' class="breath"' if i % 6 == 0 else "") + "/>")


def says(lines, x=50, y=54, size=21):
    """What happens now, in words: [(from, to, words)]. Without motion, the last shows."""
    for begin, end, words in lines:
        last = end >= LOOP
        text(x, y, words, size, weight=650, more=f'{cls(shown((begin, LOOP - 0.3 if last else end), fade=0.3))} opacity="{1 if last else 0}"')


def person(x, y):
    add(f'<circle cx="{x}" cy="{y}" r="5" fill="{LIT}" opacity=".9"/><path d="M{x - 11} {y + 18}a11 10 0 0 1 22 0" fill="{LIT}" opacity=".6"/>')


def check(x, y, begin, end, still=False):
    c = moving([(begin, {"opacity": 0, "transform": "scale(.5)"}), (begin + 0.15, {"opacity": 1, "transform": "scale(1.3)"}), (begin + 0.35, {"opacity": 1, "transform": "scale(1)"}),
                (end - 0.3, {"opacity": 1, "transform": "scale(1)"}), (end, {"opacity": 0, "transform": "scale(1)"})], "ease-out")
    add(f'<g transform="translate({x} {y})"><path d="M-7 0l5 5l9-10" fill="none" stroke="{SAVED}" stroke-width="3.2" stroke-linecap="round" stroke-linejoin="round" class="{c}" opacity="{1 if still else 0}"/></g>')


def wait(x, y, begin, end):
    add(f'<g class="{shown((begin, end))}" opacity="0"><g transform="translate({x} {y})"><circle r="7" fill="none" stroke="{GOLD}" stroke-width="2.5" stroke-dasharray="26 18" stroke-linecap="round" class="spin"/></g></g>')


def glass(x, y, w, h, more="", fill="url(#glass)", dashed=False):
    edge = 'stroke="#4b6391" stroke-dasharray="6 6"' if dashed else 'stroke="url(#edge)"'
    add(f'<rect x="{x}" y="{y}" width="{w}" height="{h}" rx="18" fill="{fill}" {edge} stroke-width="1.5"{more}/>')


def ring(x, y, begin, color, size=24, to=2.2):
    r = moving([(begin, {"opacity": 0, "transform": "scale(.4)"}), (begin + 0.05, {"opacity": 0.9, "transform": "scale(.5)"}), (begin + 0.85, {"opacity": 0, "transform": f"scale({to})"})], "ease-out")
    add(f'<g transform="translate({x} {y})"><circle r="{size}" fill="none" stroke="{color}" stroke-width="2" class="{r}" opacity="0"/></g>')


def upload(path, begin, end, tint, reach=100):
    """A write on its way to the bucket: a track, and a bright parcel on it that leaves a trail."""
    on = shown((begin - 0.15, end + 0.25), fade=0.15)
    add(f'<g class="{on}" opacity="0"><path d="{path}" fill="none" stroke="{tint}" stroke-width="1.5" stroke-dasharray="2 6" stroke-linecap="round" opacity=".7"/></g>')
    streak(path, begin, end, tint, 4.5, 30, reach)
    streak(path, begin + (end - begin) * 0.04, end, "#fff", 1.6, 12, reach)


def store(x, y, tint):
    add(f'<g transform="translate({x} {y})">' + "".join(f'<path d="M-15 {i * 7 - 3}v6c0 7 30 7 30 0v-6" fill="{tint}" opacity="{o}"/>' for i, o in ((2, 0.45), (1, 0.7), (0, 1)))
        + '<ellipse cy="-3" rx="15" ry="5.5" fill="#fff" opacity=".85"/></g>')


def changing(values, fade=0.05):
    """[(words, begin, end)] -> [(words, attributes)]: each in its time; the last without motion."""
    return [(v, cls(shown((a, b), fade=fade)) + f' opacity="{1 if b >= LOOP else 0}"') for v, a, b in values]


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

def style():
    return """<style>
text{font-family:system-ui,-apple-system,"Segoe UI",Roboto,Ubuntu,sans-serif;font-variant-numeric:tabular-nums}
.breath{animation:breath 3.6s ease-in-out infinite alternate}.spin{animation:spin 1s linear infinite}
@keyframes breath{from{opacity:.65}to{opacity:1}}@keyframes spin{to{transform:rotate(360deg)}}
@media (prefers-reduced-motion:no-preference){.still-off{opacity:1}}
""" + "".join(rules) + """
@media (prefers-reduced-motion:reduce){*{animation:none!important}}
#still:target *{animation:none!important}#still:target .still-off{opacity:0}
</style>"""

def picture(title, words):
    print(f'<svg xmlns="http://www.w3.org/2000/svg" id="still" viewBox="0 0 {W} {H}" role="img" aria-labelledby="t d"><title id="t">{title}</title><desc id="d">{words}</desc>'
          + DEFS + style() + "".join(body) + "</svg>")
