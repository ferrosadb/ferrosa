import csv
import json
import sys

row, = csv.DictReader(sys.stdin)
row["id"] = int(row["id"])
row["temperature"] = int(row["temperature"])
json.dump(row, sys.stdout)
