import os
import json
import pandas as pd
import networkx as nx


import os
import json
import pandas as pd
import networkx as nx


class GTFSGraphEngine:
    """
    A unified engine to build a high-precision directed graph of the NYC subway system.
    This class handles the mapping of logical station names to dual-direction 
    physical platform nodes (e.g., 101N and 101S).
    """

    def __init__(self, gtfs_path):
        """
        Initialize the engine with the path to the GTFS directory.
        
        Args:
            gtfs_path (str): Path to the folder containing .txt GTFS files.
        """
        self.gtfs_path = gtfs_path
        self.nodes_metadata = {}  # Metadata for frontend visualization
        self.graph = nx.DiGraph()  # NetworkX directed graph

    def _calculate_seconds(self, time_str):
        """
        Converts GTFS time string (HH:MM:SS) to total seconds.
        Handles times past 24:00:00 for late-night service.
        """
        hr, mn, sec = map(int, time_str.split(':'))
        return hr * 3600 + mn * 60 + sec

    def _parse_stops(self):
        """
        Parses stops.txt to create dual-direction nodes for each station.
        Each station 'name' will map to two distinct IDs (Northbound and Southbound).
        """
        stops_path = os.path.join(self.gtfs_path, 'stops.txt')
        df = pd.read_csv(stops_path)

        # 1. Map Parent Stations (Logical Stations) for shared names and coordinates
        parent_df = df[df['location_type'] == 1].set_index('stop_id')
        parents = parent_df[['stop_name', 'stop_lat', 'stop_lon']].to_dict('index')

        # 2. Extract Child Stops (Physical Platforms) 
        child_stops = df[df['location_type'].isna() | (df['location_type'] == 0)]

        for _, row in child_stops.iterrows():
            s_id = row['stop_id']
            p_id = row['parent_station']
            
            # Inherit properties from the parent station entity
            base_info = parents.get(p_id, {
                'stop_name': row['stop_name'],
                'stop_lat': row['stop_lat'],
                'stop_lon': row['stop_lon']
            })

            # Explicitly identify directionality 
            direction = "North" if s_id.endswith('N') else "South" if s_id.endswith('S') else "Unknown"

            # Add high-precision node to graph
            # One Station Name (e.g., '242 St') -> Two Nodes (101N, 101S)
            self.graph.add_node(
                s_id,
                name=base_info['stop_name'],
                pos=(base_info['stop_lat'], base_info['stop_lon']),
                parent_id=p_id,
                direction=direction
            )
            
            # Prepare metadata for the frontend dashboard [cite: 23]
            self.nodes_metadata[s_id] = {
                "name": base_info['stop_name'],
                "lat": base_info['stop_lat'],
                "lon": base_info['stop_lon'],
                "parent": p_id,
                "dir": direction
            }
        print(f"[GTFS Graph Engine]✅ Nodes: {self.graph.number_of_nodes()} high-precision platforms created.")

    def _add_running_edges(self):
        """
        Adds directional travel edges between sequential stops.
        The weight represents the scheduled travel time in seconds:
        $$Weight = Arrival(Station_{n+1}) - Departure(Station_n)$$
        """
        path = os.path.join(self.gtfs_path, 'stop_times.txt')
        # Sort to ensure sequential order within each trip [cite: 13, 14]
        df = pd.read_csv(path).sort_values(['trip_id', 'stop_sequence'])

        edge_count = 0
        # Grouping by trip_id naturally separates Northbound and Southbound paths
        for _, group in df.groupby('trip_id'):
            stops = group.to_dict('records')
            for i in range(len(stops) - 1):
                u, v = stops[i]['stop_id'], stops[i+1]['stop_id']
                
                t1 = self._calculate_seconds(stops[i]['departure_time'])
                t2 = self._calculate_seconds(stops[i+1]['arrival_time'])
                
                # Weight is the interval between stops [cite: 14]
                weight = max(0, t2 - t1)

                if self.graph.has_edge(u, v):
                    self.graph[u][v]['weight'] = min(self.graph[u][v]['weight'], weight)
                else:
                    self.graph.add_edge(u, v, weight=weight, type='running')
                    edge_count += 1
        print(f"[GTFS Graph Engine]✅ Running Edges: {edge_count} directional segments connected.")

    def _add_transfer_edges(self):
        """
        Adds walking links between platforms for transfers[cite: 18].
        Weights are scaled based on 'min_transfer_time' from GTFS.
        """
        path = os.path.join(self.gtfs_path, 'transfers.txt')
        if not os.path.exists(path):
            return

        parent_to_children = {}
        for node, data in self.graph.nodes(data=True):
            p_id = data.get('parent_id')
            if p_id:
                parent_to_children.setdefault(p_id, []).append(node)

        df = pd.read_csv(path)
        transfer_count = 0
        for _, row in df.iterrows():
            u_p, v_p = str(row['from_stop_id']), str(row['to_stop_id'])
            weight = int(row.get('min_transfer_time', 120))

            u_children = parent_to_children.get(u_p, [u_p] if self.graph.has_node(u_p) else [])
            v_children = parent_to_children.get(v_p, [v_p] if self.graph.has_node(v_p) else [])

            for u_c in u_children:
                for v_c in v_children:
                    if u_c != v_c:
                        # Transfer edges can be scaled later for weather context [cite: 27]
                        self.graph.add_edge(u_c, v_c, weight=weight, type='transfer')
                        transfer_count += 1
        print(f"[GTFS Graph Engine]✅ Transfer Edges: {transfer_count} walking links added.")

    def build_graph(self):
        """
        External interface to execute the full construction process.
        Returns the completed NetworkX directed graph.
        """
        self._parse_stops()
        self._add_running_edges()
        self._add_transfer_edges()
        print("[GTFS Graph Engine]🚀 Full Subway Graph Construction Successful.")
        return self.graph

    def export_metadata(self, output_path):
        """Exports station metadata for frontend visualization."""
        os.makedirs(os.path.dirname(output_path), exist_ok=True)
        with open(output_path, 'w', encoding='utf-8') as f:
            json.dump(self.nodes_metadata, f, ensure_ascii=False, indent=4)
        print(f"[GTFS Graph Engine]✅ Metadata exported to: {output_path}")
        
        
import folium
def visualize_on_map(graph, output_html="frontend/subway_map.html"):
    """
    Renders the subway graph on an interactive map.
    Differentiates between running and transfer edges.
    """
    # Initialize map at NYC coordinates
    # NYC Center: [40.7128, -74.0060]
    m = folium.Map(location=[40.7128, -74.0060], zoom_start=12)
    
    # 1. Draw Edges (Routes and Transfers)
    # We draw edges first so nodes appear on top
    for u, v, data in graph.edges(data=True):
        # Get coordinates for the source and target nodes
        pos_u = graph.nodes[u]['pos']
        pos_v = graph.nodes[v]['pos']
        
        # Determine style based on edge type
        if data.get('type') == 'running':
            color = '#3388ff'  # Blue for subway lines
            weight = 3
            opacity = 0.6
            dash_array = None
        else:  # Transfer edges
            color = '#ff8833'  # Orange for transfers
            weight = 6
            opacity = 0.8
            dash_array = '5, 5'  # Dashed line for walking paths 

        # Draw the line between u and v
        folium.PolyLine(
            locations=[pos_u, pos_v],
            color=color,
            weight=weight,
            opacity=opacity,
            dash_array=dash_array,
            tooltip=f"Type: {data.get('type')}, Weight: {data.get('weight')}s"
        ).add_to(m)

    # 2. Draw Nodes (Stops)
    for node, data in graph.nodes(data=True):
        
        lat, lon = data['pos']
        # Northbound in Green, Southbound in Red
        color = '#28a745' if data['direction'] == 'North' else '#dc3545'
        
        folium.CircleMarker(
            location=[lat, lon],
            radius=2,
            popup=f"<b>{data['name']}</b><br>ID: {node}<br>Dir: {data['direction']}",
            color=color,
            fill=True,
            fill_opacity=0.7
        ).add_to(m)

    m.save(output_html)
    print(f"[GTFS Graph Engine]✅ Map visualization saved to {output_html}")


if __name__ == "__main__":
    # Define relative paths based on the /src/engine/ directory structure
    current_dir = os.path.dirname(os.path.abspath(__file__))
    gtfs_dir = os.path.join(current_dir, "../../data/gtfs_static")
    output_json = os.path.join(current_dir, "../../data/processed/stops_metadata.json")

    # Initialize and run the parser
    engine = GTFSGraphEngine(gtfs_dir)
    engine.build_graph()
    engine.export_metadata(output_json)
    visualize_on_map(engine.graph)
