#!/usr/bin/env bash
# Draws the docs' pictures again: scripts/pictures/NAME.py makes docs/images/NAME.svg.
# scripts/test_pictures.py checks that the two agree.
set -euo pipefail
cd "$(dirname "$0")"
for picture in gated_writes how_it_works kill_a_node what_saved_means; do
  python3 -I -B "$picture.py" > "../../docs/images/${picture//_/-}.svg"
done
