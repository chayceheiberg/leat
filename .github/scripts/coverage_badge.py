"""Writes a small SVG badge showing line coverage from a JaCoCo XML report.

Usage: python coverage_badge.py <jacocoTestReport.xml> <output.svg>
"""
import sys
import xml.etree.ElementTree as ET


def line_coverage(report_path):
    root = ET.parse(report_path).getroot()
    for counter in root.findall("counter"):
        if counter.get("type") == "LINE":
            missed = int(counter.get("missed"))
            covered = int(counter.get("covered"))
            return 100.0 * covered / (missed + covered)
    raise SystemExit("no LINE counter in " + report_path)


def colour(percent):
    if percent >= 95:
        return "#2ea44f"
    if percent >= 85:
        return "#dfb317"
    return "#d9534f"


def badge(percent):
    label, value = "coverage", "%.1f%%" % percent
    label_w, value_w = 62, 50
    total = label_w + value_w
    return f"""<svg xmlns="http://www.w3.org/2000/svg" width="{total}" height="20" role="img" aria-label="{label}: {value}">
  <title>{label}: {value}</title>
  <clipPath id="r"><rect width="{total}" height="20" rx="3"/></clipPath>
  <g clip-path="url(#r)">
    <rect width="{label_w}" height="20" fill="#555"/>
    <rect x="{label_w}" width="{value_w}" height="20" fill="{colour(percent)}"/>
  </g>
  <g fill="#fff" text-anchor="middle" font-family="Verdana,Geneva,DejaVu Sans,sans-serif" font-size="11">
    <text x="{label_w / 2}" y="14">{label}</text>
    <text x="{label_w + value_w / 2}" y="14">{value}</text>
  </g>
</svg>
"""


if __name__ == "__main__":
    if len(sys.argv) != 3:
        raise SystemExit(__doc__)
    with open(sys.argv[2], "w", encoding="utf-8") as out:
        out.write(badge(line_coverage(sys.argv[1])))
