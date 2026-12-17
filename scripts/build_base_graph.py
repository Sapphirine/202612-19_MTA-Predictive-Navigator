import csv
import json
from collections import defaultdict

print("I AM RUNNING")

stop_times_path = "data/gtfs_static/stop_times.txt"
transfers_path = "data/gtfs_static/transfers.txt"

trips = defaultdict(list)

print("Loading stop_times...")


# stop_times
try:
    with open(stop_times_path, newline='', encoding='utf-8') as f:
        reader = csv.DictReader(f)
        for row in reader:
            trip_id = row["trip_id"]
            stop_id = row["stop_id"]
            seq = int(row["stop_sequence"])
            trips[trip_id].append((seq, stop_id))
except Exception as e:
    print("ERROR reading stop_times:", e)
    exit()

print("Trips loaded:", len(trips))



edge_weights = {}

for trip in trips.values():
    trip.sort()
    for i in range(len(trip) - 1):
        a = trip[i][1]
        b = trip[i + 1][1]

        edge_weights[(a, b)] = 1
        edge_weights[(b, a)] = 1  

print("Track edges:", len(edge_weights))



# N ↔ S

station_groups = defaultdict(set)

for (a, b) in edge_weights.keys():
    station_groups[a[:-1]].add(a)
    station_groups[b[:-1]].add(b)

transfer_count_ns = 0

for base, stops in station_groups.items():
    stops = list(stops)
    if len(stops) > 1:
        for i in range(len(stops)):
            for j in range(len(stops)):
                if i != j:
                    if (stops[i], stops[j]) not in edge_weights:
                        edge_weights[(stops[i], stops[j])] = 120
                        transfer_count_ns += 1

print("N/S transfer edges:", transfer_count_ns)



# transfers.txt

print("Loading transfers...")

transfer_count = 0

try:
    with open(transfers_path, newline='', encoding='utf-8') as f:
        reader = csv.DictReader(f)

        for row in reader:
            from_stop = row["from_stop_id"]
            to_stop = row["to_stop_id"]

            if row["min_transfer_time"]:
                weight = int(row["min_transfer_time"])
            else:
                weight = 180

            edge_weights[(from_stop, to_stop)] = weight
            transfer_count += 1

except Exception as e:
    print("ERROR reading transfers:", e)

print("Transfer edges:", transfer_count)



# output JSON

result = []

for (a, b), w in edge_weights.items():
    result.append({
        "from": a,
        "to": b,
        "weight": w
    })

try:
    with open("data/static/base_edges.json", "w") as f:
        json.dump(result, f)
    print("SUCCESS: data/static/base_edges.json generated")
except Exception as e:
    print("ERROR writing file:", e)