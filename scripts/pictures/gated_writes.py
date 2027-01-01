#!/usr/bin/env python3
"""Draws docs/images/gated-writes.svg: four callers write to one actor, in the modes strict and gated. An upload takes as long in both."""
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent))
import kit
from kit import *

kit.LOOP = LOOP = 15.0
UP = 1.5  # one upload, and the word that it is there
END = 13.8
PANELS = {"strict": 50, "gated": 495}
PW = 415
sky([(x - 5, 80, PW + 10, 460) for x in PANELS.values()] + [(40, 20, 880, 50)])
says([(0, 2.4, "Four callers write to one actor at the same time."), (2.4, 5.2, "gated: their writes share one upload."), (5.2, 10.3, "strict: each write waits for the upload before it."),
      (10.3, LOOP, "Both answer only once the bucket has the write.")])
for name, x in PANELS.items():
    shared = name == "gated"
    tint, hue = (TEAL, "teal") if shared else (GOLD, "gold")
    glass(x, 84, PW, 452, fill="#fff\" fill-opacity=\".03")
    text(x + 24, 118, name, 18, tint, 650, mono=True)
    text(x + PW - 24, 118, "preview" if shared else "the default", 13.5, DIM, 500, "end")
    cx, user, actor, tub = x + PW / 2, 166, 290, 448
    bx, bw = x + 24, PW - 48
    glass(bx, 236, bw, 108)
    add(f'<circle cx="{bx + bw - 20}" cy="258" r="4.5" fill="{SAVED}"/>')
    text(bx + bw - 32, 263, "node a", 13.5, LIT, 600, "end")
    add(f'<rect x="{bx}" y="{tub - 32}" width="{bw}" height="84" rx="22" fill="url(#tub)" stroke="url(#edge)" stroke-width="1.5"/>')
    text(bx + bw - 20, tub + 12, "bucket", 13.5, "#d3e3ff", 600, "end")
    ax = x + 110
    store(ax, tub, tint)
    low, top, tb = (ax, actor + 23), (ax, actor - 23), (ax, tub - 14)
    people = [x + 62 + i * 97 for i in range(4)]
    asks = [0.8 + i * 0.14 for i in range(4)]
    if shared:
        runs = [1.45 + i * 0.22 for i in range(4)]            # each event runs at once
        ups = [(2.45, 2.45 + UP * 0.72)]
        landed = [ups[0][1]] * 4
    else:
        runs = [1.45 + i * (UP + 0.55) for i in range(4)]     # each waits for the one before
        ups = [(r + 0.1, r + 0.1 + UP * 0.72) for r in runs]
        landed = [b for _, b in ups]
    for i, px in enumerate(people):
        person(px, user)
        u = (px, user + 24)
        streak(down(u, top), asks[i], asks[i] + 0.55, LIT)
        back = landed[i] + 0.1
        done = back + 0.9 + (i * 0.05 if shared else 0)
        streak(down(top, u), back + 0.42, done, SAVED, 2)
        wait(px, user - 22, 1.2, done)
        check(px, user - 22, done, END + 0.4, True)
    for n, (a, b) in enumerate(ups):
        for k in range(4 if shared else 1):
            side = (k - 1.5) * 34 if shared else 0
            upload(f"M{ax} {low[1]}C{ax + side} {low[1] + 30} {ax + side} {tb[1] - 30} {ax} {tb[1]}", a, b, tint)
        ring(ax, tub + 4, b, SAVED)
        streak(down(tb, low), b + 0.08, b + 0.5, SAVED, 2)
    edges = [0, *runs, LOOP]
    numbers = changing([(i, edges[i], edges[i + 1]) for i in range(5)])
    orb(ax, actor, hue, "orders", numbers, "one actor", "")
    for r in runs:
        ring(ax, actor, r, tint, 22, 1.7)
    spots = [0, landed[0], LOOP] if shared else [0, *landed, LOOP]
    values = [0, 4] if shared else [0, 1, 2, 3, 4]
    for words, attrs in changing([(f"{v} saved", a, b) for v, a, b in zip(values, spots, spots[1:])], 0.12):
        text(ax + 32, tub + 12, words, 15, LIT, 600, more=attrs)
    # How many uploads it took.
    for words, attrs in changing([(f"{n} upload{'s' if n > 1 else ''}", ([b for _, b in ups] + [LOOP])[n - 1], ([b for _, b in ups] + [LOOP])[n]) for n in range(1, len(ups) + 1)], 0.12):
        text(ax + 32, 388, words, 14, tint, 600, more=attrs)
picture("Four writes to one actor, in the modes strict and gated", "On the left, strict: the actor handles one write, waits until the bucket has it, answers, and takes the next. Four writes need four uploads. "
        "On the right, gated: the actor handles all four at once, they go to the bucket in one upload, and all four callers get their answers together. In both, no answer leaves before the bucket has the write.")
