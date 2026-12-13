import sys
from pathlib import Path

source_dir = Path(sys.argv[1])
output_path = Path(sys.argv[2])

# Each entry contains the source table, event code, and selected column indexes.
tables = [
    ("nation", "N", 4, (0, 1)),
    ("customer", "C", 8, (0, 3, 1, 5, 2, 4, 7)),
    ("orders", "O", 9, (0, 1, 4)),
    ("lineitem", "L", 16, (0, 3, 5, 6, 8)),
]
parent = {"C": "N", "O": "C", "L": "O"}
keys = {}
events = []

for table, code, width, columns in tables:
    source = source_dir / f"{table}.tbl"
    seen = set()
    with source.open(encoding="utf-8") as rows:
        for number, line in enumerate(rows, 1):
            fields = line.rstrip("\r\n").split("|")
            if len(fields) != width + 1 or fields[-1] != "":
                raise SystemExit(f"{source}:{number}: malformed DBGEN row")

            primary_key = (fields[0], fields[3]) if code == "L" else fields[0]
            if primary_key in seen:
                raise SystemExit(f"{source}:{number}: duplicate key {primary_key}")
            seen.add(primary_key)

            if code in parent:
                foreign_key = fields[0] if code == "L" else fields[columns[1]]
                if foreign_key not in keys[parent[code]]:
                    raise SystemExit(f"{source}:{number}: missing parent key {foreign_key}")

            selected = [fields[index] for index in columns]
            if any("\t" in value for value in selected):
                raise SystemExit(f"{source}:{number}: tab inside a field")
            events.append("\t".join([code, "+", *selected]))

    keys[code] = seen

with output_path.open("x", encoding="utf-8") as output:
    for event in events:
        print(event, file=output)
