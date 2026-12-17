import csv
import json
from collections import defaultdict

INPUT_FILE = "data/gtfs_static/stop_times.txt"
OUTPUT_FILE = "data/static/base_edges_time.json"

def to_seconds(t):
    h, m, s = map(int, t.split(":"))
    return h * 3600 + m * 60 + s

trips = defaultdict(list)

with open(INPUT_FILE, "r", encoding="utf-8") as f:
    reader = csv.DictReader(f)
    for row in reader:
        trips[row["trip_id"]].append({
            "stop_id": row["stop_id"],
            "arrival": row["arrival_time"],
            "departure": row["departure_time"],
            "seq": int(row["stop_sequence"])
        })

edges = defaultdict(list)

for trip_id, stops in trips.items():
    stops.sort(key=lambda x: x["seq"])
    for i in range(len(stops) - 1):
        s1 = stops[i]
        s2 = stops[i + 1]

        try:
            t1 = to_seconds(s1["departure"])
            t2 = to_seconds(s2["arrival"])
            travel_time = t2 - t1

            if travel_time <= 0:
                continue

            key = (s1["stop_id"], s2["stop_id"])
            edges[key].append(travel_time)

        except:
            continue

result = []

for (frm, to), times in edges.items():
    avg_time = int(sum(times) / len(times))
    result.append({
        "from": frm,
        "to": to,
        "travel_time": avg_time
    })

with open(OUTPUT_FILE, "w", encoding="utf-8") as f:
    json.dump(result, f, indent=2)

print("Done. Output:", OUTPUT_FILE)