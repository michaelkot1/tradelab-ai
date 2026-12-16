"""Parse the publisher DATA_DICTIONARY.md (pinned commit) into a column-definition JSON.

Reads a local copy of the file. Writes a NEW JSON file only. This does not touch
PostgreSQL, GCS, or Parquet. Usage::

    curl -sSL https://raw.githubusercontent.com/llimllib/nba_data/<commit>/docs/DATA_DICTIONARY.md -o /tmp/dd.md
    python3 scripts/extract_publisher_column_definitions.py /tmp/dd.md <commit> ../docs/data_sources/nba_publisher_column_definitions.json

Only the NBA sections (before the college-basketball section) are read. A table row
with several comma-separated names ("o_rating, d_rating, rating") defines each name
with the same description, as the publisher wrote it.
"""

from __future__ import annotations

import json
import re
import sys
from pathlib import Path

HEADING = re.compile(r"^#{3,4}\s+`([a-z_0-9]+)/season=[^`]*`(?: and `([a-z_0-9]+)/season=)?")
ONLY = re.compile(r"^`([a-z_0-9]+)` only:")
# The publisher says these datasets have "the same columns" as another, plus one key column.
INHERITS = {
    "epm_daily": ("epm", {"as_of_date": "The day the page was fetched (US Eastern, in the morning, so through the previous night's games). The page has no date of its own."}),
    "epm_predictive_daily": ("epm_predictive", {"as_of_date": "The day the page was fetched. Key column."}),
    "team_epm_daily": ("team_epm", {"as_of_date": "The day the page was fetched. Key column."}),
    "team_openrapm_daily": ("team_openrapm", {}),
}
BOLD = re.compile(r"^\*\*`([a-z_0-9]+)/season=")
NBA_END = "## v2 College Basketball"


def parse(text: str) -> dict[str, dict[str, dict[str, str]]]:
    datasets: dict[str, dict[str, dict[str, str]]] = {}
    current: list[str] = []
    shared: list[str] = []
    for line in text.split(NBA_END)[0].splitlines():
        match = HEADING.match(line) or BOLD.match(line)
        if match:
            current = [name for name in match.groups() if name]
            shared = list(current)
            for name in current:
                datasets.setdefault(name, {})
            continue
        only = ONLY.match(line)
        if only:
            current = [only.group(1)]
            datasets.setdefault(only.group(1), {})
            continue
        if line.startswith("## "):
            current, shared = [], []
            continue
        if not current or not line.startswith("|"):
            continue
        cells = [cell.strip() for cell in line.strip().strip("|").split(" | ")]
        if len(cells) < 3:
            continue
        names_cell, type_cell, description = cells[0], cells[1], cells[-1]
        if names_cell in {"Column", "Name"} or set(names_cell) <= {"-", " "}:
            continue
        source_field_only = False
        espn_fields: list[str] = []
        if len(cells) >= 4:  # player_box / team_box table: Column | Type | ESPN field | Description
            espn_fields = [part.strip() for part in cells[2].split(" / ")]
            if not description.strip():
                source_field_only = True
        description = description.strip()
        if description.lower() == "key":
            description = "Key column."
        if not description and not source_field_only:
            continue
        names = [n.strip().strip("`") for chunk in names_cell.split(",") for n in chunk.split(" / ")]
        for position, name in enumerate(names):
            if not re.fullmatch(r"[a-z][a-z_0-9]*", name):
                continue
            entry = {"type": type_cell, "description": description}
            if source_field_only:
                field = espn_fields[position] if len(espn_fields) == len(names) else cells[2]
                entry["description"] = f"Taken from the ESPN field {field}. The publisher gives no further description."
                entry["source_field_only"] = True
            for dataset in current:
                datasets[dataset][name] = dict(entry)
    for child, (parent, extra) in INHERITS.items():
        inherited = {
            column: {**entry, "description": entry["description"], "inherited_from": parent}
            for column, entry in datasets.get(parent, {}).items()
        }
        for column, description in extra.items():
            inherited[column] = {"type": "", "description": description, "inherited_from": f"{child} (publisher text)"}
        datasets[child] = inherited
    return {k: v for k, v in datasets.items() if v}


def main() -> int:
    source, commit, output = sys.argv[1], sys.argv[2], Path(sys.argv[3])
    if output.exists():
        print(f"Refusing to overwrite {output}", file=sys.stderr)
        return 2
    parsed = parse(Path(source).read_text(encoding="utf-8"))
    payload = {
        "source": f"https://github.com/llimllib/nba_data/blob/{commit}/docs/DATA_DICTIONARY.md",
        "commit": commit,
        "note": "Column descriptions as written by the publisher at this commit. Parsed mechanically. Rows that name several columns apply the same text to each.",
        "datasets": parsed,
    }
    output.write_text(json.dumps(payload, indent=1, sort_keys=True) + "\n", encoding="utf-8")
    print({name: len(cols) for name, cols in parsed.items()})
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
