import os
import json
import time
from datetime import datetime
from collections import defaultdict
from concurrent.futures import ThreadPoolExecutor # 并行抓取
import requests
from google.transit import gtfs_realtime_pb2

# --- 配置 ---
STORAGE_PATH = "./data/historical/mta_training_data"
FEEDS = ["nyct%2Fgtfs-ace", "nyct%2Fgtfs-bdfm", "nyct%2Fgtfs-g", "nyct%2Fgtfs-jz", 
         "nyct%2Fgtfs-nqrw", "nyct%2Fgtfs-l", "nyct%2Fgtfs", "nyct%2Fgtfs-si"]
BASE_URL = "https://api-endpoint.mta.info/Dataservice/mtagtfsfeeds/"
API_KEY = "48ba85ae339ce64db3099f9d4f90a9c9"
WINDOW_SIZE = 5

# 使用一个字典存储： {(route, src): {"history": [..], "last_seen": timestamp}}
# 这样我们可以定期清理过时的 Key
delay_state = {} 

def fetch_single_feed(feed_id):
    """并行调用的单个抓取函数"""
    edges = []
    try:
        url = BASE_URL + feed_id
        headers = {'x-api-key': API_KEY}
        response = requests.get(url, headers=headers, timeout=15)
        feed_msg = gtfs_realtime_pb2.FeedMessage()
        feed_msg.ParseFromString(response.content)
        
        current_iso = datetime.now().isoformat()

        for entity in feed_msg.entity:
            if entity.HasField("trip_update"):
                trip = entity.trip_update
                route_id = trip.trip.route_id
                stops = trip.stop_time_update

                for i in range(len(stops) - 1):
                    s1, s2 = stops[i], stops[i+1]
                    if s1.HasField("arrival"):
                        delay = s1.arrival.delay or 0
                        edges.append({
                            "timestamp": current_iso,
                            "trip_id": trip.trip.trip_id,
                            "route": route_id,
                            "from": s1.stop_id,
                            "to": s2.stop_id,
                            "delay": delay
                        })
    except Exception as e:
        print(f"Fetch Error [{feed_id}]: {e}")
    return edges

def process_and_save(records):
    """处理逻辑移出 Flink 框架，改为轻量化 Python 处理（适合单机抓取）"""
    if not records: return
    
    current_hour = datetime.now().strftime("%Y-%m-%d_%H")
    full_path = os.path.join(STORAGE_PATH, f"mta_data_{current_hour}.json")
    
    now_ts = time.time()
    results = []

    for r in records:
        key = (r["route"], r["from"])
        
        # 初始化或更新状态
        if key not in delay_state:
            delay_state[key] = {"history": [], "last_seen": now_ts}
        
        state = delay_state[key]
        state["history"].append(r["delay"])
        state["last_seen"] = now_ts # 更新活跃时间
        
        if len(state["history"]) > WINDOW_SIZE:
            state["history"].pop(0)
            
        avg = sum(state["history"]) / len(state["history"])
        r["avg_delay_window"] = round(avg, 2)
        r["anomaly"] = r["delay"] > avg * 2.0 if avg > 10 else False
        r["status"] = "delayed" if r["delay"] > 30 else ("early" if r["delay"] < -30 else "on_time")
        results.append(r)

    # 写入文件
    with open(full_path, "a") as f:
        for res in results:
            f.write(json.dumps(res) + "\n")
    
    # --- 关键：内存清理 ---
    # 如果 Key 超过 1 小时没更新，直接删除，防止内存溢出
    expired_keys = [k for k, v in delay_state.items() if now_ts - v["last_seen"] > 3600]
    for k in expired_keys:
        del delay_state[k]

# --- 主循环 ---
if __name__ == "__main__":
    if not os.path.exists(STORAGE_PATH): os.makedirs(STORAGE_PATH)

    while True:
        start_time = time.time()
        print(f"[{datetime.now()}] Starting cycle...")

        # 并行抓取所有 Feed，显著提高速度
        all_records = []
        with ThreadPoolExecutor(max_workers=len(FEEDS)) as executor:
            pages = list(executor.map(fetch_single_feed, FEEDS))
            for p in pages: all_records.extend(p)

        process_and_save(all_records)
        
        print(f"Cycle finished. Processed {len(all_records)} records.")
        
        # 动态计算休眠时间，确保每 5 分钟跑一次
        elapsed = time.time() - start_time
        sleep_time = max(0, 300 - elapsed)
        time.sleep(sleep_time)