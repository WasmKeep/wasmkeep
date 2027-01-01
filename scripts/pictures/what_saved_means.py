#!/usr/bin/env python3
"""Draws docs/images/what-saved-means.svg: the same write by exec and by exec-durable, and the server dies during the upload."""
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent))
import kit
from kit import *

kit.LOOP = LOOP = 17.0
KILL, RETURN, END = 3.9, 6.7, 15.6
PANELS = {"exec": 50, "exec-durable": 495}
PW = 415
sky([(x - 5, 80, PW + 10, 460) for x in PANELS.values()] + [(40, 20, 880, 50)])
says([(0, 1.7, "The same write, made in two ways."), (1.7, KILL, "One answers at once. The other waits for the bucket."),
      (KILL, RETURN - 0.5, "The server dies before the upload is done."), (RETURN - 0.5, 9.0, "The actor comes back with what the bucket has."),
      (9.0, LOOP, "Answer after exec-durable, and “saved” stays true.")])
for name, x in PANELS.items():
    safe = name == "exec-durable"
    tint, hue = (TEAL, "teal") if safe else (GOLD, "gold")
    glass(x, 84, PW, 452, fill="#fff\" fill-opacity=\".03")
    text(x + 24, 118, name, 18, tint, 650, mono=True)
    px, user, actor, tub = x + 74, 162, 283, 448
    person(px, user)
    bx, by, bw, bh = x + 24, 228, PW - 48, 110
    # The server: a, then nobody, then b.
    alive = moving([(KILL, {"opacity": 1}), (KILL + 0.3, {"opacity": 0}), (END, {"opacity": 0}), (END + 0.8, {"opacity": 1})])
    dead = moving([(KILL + 0.2, {"opacity": 0}), (KILL + 0.5, {"opacity": 1}), (RETURN - 0.5, {"opacity": 1}), (RETURN, {"opacity": 0})])
    after = moving([(RETURN - 0.5, {"opacity": 0}), (RETURN, {"opacity": 1}), (END, {"opacity": 1}), (END + 0.6, {"opacity": 0})])
    for c, label, dot, o in ((alive, "node a", SAVED, 0), (dead, "node a stopped", ALARM, 0), (after, "node b", SAVED, 1)):
        add(f'<g class="{c}" opacity="{o}">')
        glass(bx, by, bw, bh, fill="#030714\" fill-opacity=\".62" if dot == ALARM else "url(#glass)", dashed=dot == ALARM)
        add(f'<circle cx="{bx + bw - 20}" cy="{by + 22}" r="4.5" fill="{dot}"/>')
        text(bx + bw - 32, by + 27, label, 13.5, ALARM if dot == ALARM else LIT, 600, "end")
        if dot == ALARM:
            add(f'<circle cx="{px}" cy="{actor}" r="20" fill="none" stroke="#4b6391" stroke-width="1.5" stroke-dasharray="4 5"/>')
        add("</g>")
    # The bucket.
    add(f'<rect x="{bx}" y="{tub - 32}" width="{bw}" height="84" rx="22" fill="url(#tub)" stroke="url(#edge)" stroke-width="1.5"/>')
    store(px, tub, tint)
    text(bx + bw - 20, tub + 12, "bucket", 13.5, "#d3e3ff", 600, "end")
    saves = [("1 saved", 0, 10.5), ("2 saved", 10.5, LOOP)] if safe else [("1 saved", 0, LOOP)]
    for words, attrs in changing(saves, 0.12):
        text(px + 32, tub + 12, words, 15, LIT, 600, more=attrs)
    # Ask, and the number grows.
    u, top, low, tb = (px, user + 24), (px, actor - 23), (px, actor + 23), (px, tub - 14)
    streak(down(u, top), 0.8, 1.35, LIT)
    upload(down(low, tb), 1.65, KILL, tint, 62)  # the upload that never ends
    if safe:
        wait(px - 28, user + 6, 1.5, 11.5)
        streak(down(u, top), 8.3, 8.85, LIT)
        upload(down(low, tb), 9.1, 10.5, tint)
        ring(px, tub + 4, 10.5, SAVED)
        streak(down(tb, low), 10.6, 11.0, SAVED, 2)
        streak(down(top, u), 11.05, 11.5, SAVED, 2)
        check(px - 28, user + 6, 11.5, END + 0.5, True)
        told = [("", 0, 1.5), ("no answer yet", 1.5, KILL + 0.5), ("no answer: it may try again", KILL + 0.5, 8.3), ("tries again", 8.3, 11.5), ("told “saved”, and it is", 11.5, LOOP)]
    else:
        streak(down(top, u), 1.5, 2.05, SAVED, 2)
        check(px - 28, user + 6, 2.05, 8.0)
        cross = moving([(7.9, {"opacity": 0, "transform": "scale(.5)"}), (8.1, {"opacity": 1, "transform": "scale(1.3)"}), (8.3, {"opacity": 1, "transform": "scale(1)"}), (END, {"opacity": 1, "transform": "scale(1)"}), (END + 0.5, {"opacity": 0, "transform": "scale(1)"})], "ease-out")
        add(f'<g transform="translate({px - 28} {user + 6})"><path d="M-6 -6l12 12M6 -6l-12 12" stroke="{ALARM}" stroke-width="3.2" stroke-linecap="round" class="{cross}"/></g>')
        told = [("", 0, 2.05), ("told “saved”", 2.05, 7.9), ("told “saved”, but it is gone", 7.9, LOOP)]
    for words, attrs in changing([t for t in told if t[0]], 0.15):
        last = words == told[-1][0]
        text(px + 32, user + 12, words, 15.5, (SAVED if safe else ALARM) if last else LIT, 600, more=attrs)
    # The actor, before and after.
    gone = {"opacity": 0, "transform": "scale(.2)"}; here = {"opacity": 1, "transform": "scale(1)"}
    first = moving([(KILL, here), (KILL + 0.1, {"opacity": 1, "transform": "scale(1.18)"}), (KILL + 0.34, gone), (END + 0.3, gone), (END + 0.9, here)], "ease-in")
    again = moving([(7.25, gone), (7.53, {"opacity": 1, "transform": "scale(1.16)"}), (7.9, here), (END, here), (END + 0.5, gone)], "ease-out")
    add('<g opacity="0" class="still-off">')
    orb(px, actor, hue, "alice", changing([(1, 0, 1.4), (2, 1.4, LOOP)]), "its own database", first)
    add("</g>")
    orb(px, actor, hue, "alice", changing([(1, 0, 8.95), (2, 8.95, LOOP)]) if safe else [(1, "")], "back, from the bucket", again)
    # Back from the bucket: a beam and its strands.
    beam = moving([(RETURN - 0.1, {"opacity": 0}), (RETURN + 0.2, {"opacity": 0.34}), (7.5, {"opacity": 0.34}), (7.9, {"opacity": 0})])
    for w, o in ((34, 0.28), (16, 0.5), (5, 0.8)):
        add(f'<g opacity="{o}"><path d="M{px} {tub - 14}V{actor + 23}" stroke="{tint}" stroke-width="{w}" stroke-linecap="round" class="{beam}" opacity="0"/></g>')
    for i in range(8):
        side = (-1) ** i * (8 + 5 * i)
        streak(f"M{px} {tub - 14}C{px + side} {tub - 50} {px - side} {actor + 60} {px} {actor + 23}", RETURN + i * 0.07, RETURN + 0.6 + i * 0.07, "#fff" if i % 4 == 3 else tint, 1.5, 34)
    ring(px, actor, 7.3, tint)
    # The kill.
    flash = moving([(KILL, {"opacity": 0}), (KILL + 0.04, {"opacity": 0.5}), (KILL + 0.4, {"opacity": 0})])
    glass(bx, by, bw, bh, f'{cls(flash)} opacity="0"', ALARM)
    ring(px, actor, KILL, ALARM, 60, 2.6)
picture("The same write by exec and by exec-durable", "On the left, exec: the caller is told “saved” at once, the server dies before the upload to the bucket is done, and the actor comes back on another server without the write. "
        "On the right, exec-durable: the caller gets no answer until the bucket has the write. The server dies too, the caller tries again, the write reaches the bucket, and only then the caller is told “saved”.")
