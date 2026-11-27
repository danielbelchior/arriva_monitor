"""Generate map marker badges for arriva_tracker: one per line, direction and state."""
from pathlib import Path

COLORS = {"154": "#2e9e4f", "156": "#1f6fd1", "157": "#e07b00"}
PASSED = "#9e9e9e"
ARROWS = {
    # down arrow (to Eindhoven) / up arrow (to Son), drawn under the number
    "to-eindhoven": "M24 41 h16 l-8 10 z",
    "to-son": "M24 51 h16 l-8 -10 z",
}
out = Path(__file__).resolve().parent / "www" / "arriva"
out.mkdir(parents=True, exist_ok=True)
for line, color in COLORS.items():
    for direction, arrow in ARROWS.items():
        for state, fill in (("next", color), ("passed", PASSED)):
            svg = f'''<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 64 64">
<circle cx="32" cy="32" r="30" fill="{fill}" stroke="#fff" stroke-width="4"/>
<text x="32" y="35" text-anchor="middle" font-family="Arial,Helvetica,sans-serif" font-size="21" font-weight="700" fill="#fff">{line}</text>
<path d="{arrow}" fill="#fff"/>
</svg>
'''
            (out / f"{line}_{direction}_{state}.svg").write_text(svg)
print(sorted(p.name for p in out.iterdir()))
