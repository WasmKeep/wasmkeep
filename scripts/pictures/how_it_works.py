#!/usr/bin/env python3
"""Draws docs/images/how-it-works.svg: three nodes, their actors, one bucket; node b has stopped. A still picture."""
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent))
import kit
from kit import *

kit.H = H = 520
NODES = {"a": 40, "b": 345, "c": 650}
NW, NY, NH = 270, 124, 226
sky([(300, 20, 360, 60), (40, 370, 880, 130)] + [(x - 5, NY - 5, NW + 10, NH + 10) for x in NODES.values()])
text(480, 44, "Your users and your apps", 18, weight=650, anchor="middle")
text(480, 66, "any node answers for any actor", 14, DIM, anchor="middle")
mids = {n: x + NW / 2 for n, x in NODES.items()}


def line(a, b, tint, name):
    """A track of light that grows towards its end."""
    (x1, y1), (x2, y2) = a, b
    add(f'<linearGradient id="{name}" gradientUnits="userSpaceOnUse" x1="{x1}" y1="{y1}" x2="{x2}" y2="{y2 + 0.01}"><stop offset="0" stop-color="{tint}" stop-opacity=".12"/><stop offset="1" stop-color="{tint}"/></linearGradient>')
    for w, o in ((11, 0.14), (5.5, 0.25), (2.4, 1)):
        add(f'<path d="{down(a, b)}" fill="none" stroke="url(#{name})" stroke-width="{w}" stroke-linecap="round" opacity="{o}"/>')


line((480, 78), (mids["a"], NY - 3), TEAL, "l1")
line((480, 78), (mids["c"], NY - 3), TEAL, "l2")
add(f'<path d="M480 80V{NY - 4}" stroke="#4b6391" stroke-width="1.5" stroke-dasharray="4 6" fill="none"/>')
for n, x in NODES.items():
    dead = n == "b"
    glass(x, NY, NW, NH, fill="#030714\" fill-opacity=\".62" if dead else "url(#glass)", more=f' style="stroke:{ALARM}"' if dead else "")
    text(x + 22, NY + 32, f"node {n}", 16, DIM if dead else LIT, 650)
    if dead:
        text(x + NW - 22, NY + 32, "stopped", 14, ALARM, 600, "end")
    add(f'<path d="M{x + 22} {NY + 48}h{NW - 44}" stroke="{"#3a4a68" if dead else SAVED}" stroke-width="4" stroke-dasharray="17.500 3.400"/>')
orb(NODES["a"] + 48, NY + 94, "teal", "chat/room-7", [], "its own SQLite")
orb(NODES["a"] + 48, NY + 170, "gold", "cart/alice", [], "its own SQLite")
orb(NODES["c"] + 48, NY + 94, "gold", "limit/key-31", [], "its own SQLite")
gx, gy = NODES["b"] + 48, NY + 94
add(f'<circle cx="{gx}" cy="{gy}" r="21" fill="none" stroke="#6b82ab" stroke-width="1.5" stroke-dasharray="4 5"/>')
text(gx + 36, gy, "chat/room-42", 15, DIM, 600, mono=True)
text(gx + 36, gy + 18, "goes on, on node c", 12.5, DIM)
cx, cy = NODES["c"], NY + 170
add(f'<rect x="{cx + 12}" y="{cy - 33}" width="{NW - 24}" height="66" rx="14" fill="{TEAL}" fill-opacity=".12" stroke="{TEAL}" stroke-opacity=".7" stroke-width="1.5"/>')
orb(cx + 48, cy, "teal", "chat/room-42", [], "its own SQLite")
TUB = 418
line((mids["a"], NY + NH + 4), (mids["a"], TUB - 3), SAVED, "l3")
line((mids["c"], TUB - 3), (mids["c"], NY + NH + 5), TEAL, "l4")
text(mids["a"] + 16, 389, "each write is copied", 14)
text(mids["c"] - 16, 389, "room-42 comes back here", 14, anchor="end")
add('<radialGradient id="shine" cx=".5" cy="0" r=".6"><stop offset="0" stop-color="#8fc4ff" stop-opacity=".5"/><stop offset="1" stop-color="#8fc4ff" stop-opacity="0"/></radialGradient>'
    '<filter id="blur" x="-10%" y="-60%" width="120%" height="220%"><feGaussianBlur stdDeviation="18"/></filter>')
add(f'<rect x="40" y="{TUB}" width="880" height="78" rx="24" fill="#1162ff" opacity=".6" filter="url(#blur)"/>')
for f in ("tub", "shine"):
    add(f'<rect x="40" y="{TUB}" width="880" height="78" rx="24" fill="url(#{f})" stroke="url(#edge)" stroke-width="1.5"/>')
store(92, TUB + 34, "#8fc4ff")
text(480, TUB + 34, "One S3-compatible bucket", 17, weight=650, anchor="middle")
text(480, TUB + 57, "a copy of every database, your code, and which node runs which actor", 14, "#dbe8ff", anchor="middle")
picture("How WasmKeep works", "Requests name an actor. Three nodes run the actors, each with its own SQLite database. Every node copies the databases to one shared bucket. When node b dies, its actor room-42 starts again on node c, from the bucket.")
