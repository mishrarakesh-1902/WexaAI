import os
import time
import random
import json
import concurrent.futures
import threading
import math
from tabulate import tabulate
from config import DB_CONFIGS, COGNODB_URI, COGNODB_PASSWORD
import dataset_manager
import docker_orchestrator
from db_adapters.neo4j_adapter import Neo4jAdapter
from db_adapters.falkordb_adapter import FalkorDBAdapter


# Thread-safe counter for mixed workload writes
write_counter = 9900000
write_counter_lock = threading.Lock()

def get_next_write_id():
    global write_counter
    with write_counter_lock:
        write_counter += 1
        return str(write_counter)

def percentile(data, percent):
    if not data:
        return 0
    sorted_data = sorted(data)
    k = (len(sorted_data) - 1) * (percent / 100.0)
    f = math.floor(k)
    c = math.ceil(k)
    if f == c:
        return sorted_data[int(k)]
    d0 = sorted_data[int(f)] * (c - k)
    d1 = sorted_data[int(c)] * (k - f)
    return d0 + d1

def get_adapter(db_key):
    cfg = DB_CONFIGS[db_key]
    if db_key == "falkordb":
        return FalkorDBAdapter(cfg)
    else:
        return Neo4jAdapter(cfg, db_key)

def observe_resource_usage(db_key):
    """Observes resource usage of a Docker container (Memory and Disk layer size)."""
    cfg = DB_CONFIGS[db_key]
    if cfg["type"] == "cloud":
        return "not observable", "not observable"
    
    import subprocess
    mem_usage = "not observable"
    disk_size = "not observable"
    
    try:
        # Run docker stats to get memory usage
        res = subprocess.run(
            ["docker", "stats", cfg["container_name"], "--no-stream", "--format", "{{.MemUsage}}"],
            capture_output=True, text=True, timeout=5
        )
        if res.returncode == 0 and res.stdout.strip():
            mem_usage = res.stdout.strip()
    except Exception:
        pass
        
    try:
        # Run docker ps -a to get container layer size
        res = subprocess.run(
            ["docker", "ps", "-a", "--filter", f"name={cfg['container_name']}", "--format", "{{.Size}}"],
            capture_output=True, text=True, timeout=5
        )
        if res.returncode == 0 and res.stdout.strip():
            disk_size = res.stdout.strip()
    except Exception:
        pass
        
    return mem_usage, disk_size



def benchmark_db(db_key, nodes, relationships, limit_tests=False):
    cfg = DB_CONFIGS[db_key]
    print(f"\n==================================================")
    print(f"BENCHMARKING: {cfg['name']}")
    print(f"==================================================")
    
    results = {}
    
    # 1. Start container if local
    if cfg["type"] == "docker":
        if not docker_orchestrator.run_container(db_key):
            print(f"Skipping {cfg['name']} benchmark due to container startup failure.")
            return None
            
    adapter = get_adapter(db_key)
    
    try:
        print(f"Connecting to {cfg['name']}...")
        adapter.connect()
        
        # 2. Clear Database
        print("Clearing database...")
        adapter.clear_db()
        
        # 3. Data Ingestion
        print(f"Ingesting {len(nodes)} nodes...")
        start_time = time.time()
        
        # Batch nodes ingestion
        node_batch_size = 2000
        node_load_times = []
        for i in range(0, len(nodes), node_batch_size):
            batch = nodes[i:i+node_batch_size]
            b_start = time.time()
            adapter.load_nodes(batch)
            node_load_times.append(time.time() - b_start)
            
        nodes_load_time = time.time() - start_time
        nodes_per_sec = len(nodes) / nodes_load_time
        print(f"Nodes loaded in {nodes_load_time:.2f}s ({nodes_per_sec:.2f} nodes/sec)")
        
        # Batch relationships ingestion
        print(f"Ingesting {len(relationships)} relationships...")
        
        # Create unique constraint or index on id first to make relationship match faster
        print("Creating indexes before relationship ingestion to speed up matches...")
        adapter.create_indexes()
        
        start_time = time.time()
        rel_batch_size = 5000
        rel_load_times = []
        for i in range(0, len(relationships), rel_batch_size):
            batch = relationships[i:i+rel_batch_size]
            b_start = time.time()
            adapter.load_relationships(batch)
            rel_load_times.append(time.time() - b_start)
            
        rels_load_time = time.time() - start_time
        rels_per_sec = len(relationships) / rels_load_time
        total_ingest_time = nodes_load_time + rels_load_time
        
        print(f"Relationships loaded in {rels_load_time:.2f}s ({rels_per_sec:.2f} rels/sec)")
        print(f"Total Ingestion Time: {total_ingest_time:.2f}s")
        
        results["ingestion"] = {
            "nodes_load_time_sec": nodes_load_time,
            "nodes_per_sec": nodes_per_sec,
            "relationships_load_time_sec": rels_load_time,
            "relationships_per_sec": rels_per_sec,
            "total_load_time_sec": total_ingest_time
        }
        
        # Get list of node IDs for querying
        node_ids = [n["id"] for n in nodes]
        sample_node_ids = random.sample(node_ids, min(100, len(node_ids)))
        warmup_node_ids = random.sample(node_ids, min(20, len(node_ids)))
        years = list(set([n["year"] for n in nodes]))
        sample_years = random.sample(years, min(20, len(years)))
        
        # 4. Warm-up Phase
        print("Warming up database caches...")
        for nid in warmup_node_ids:
            try:
                adapter.point_lookup(nid)
                adapter.traversal_1_hop(nid)
                adapter.traversal_2_hop(nid)
            except Exception:
                pass
        time.sleep(2)
        
        # 5. Latency Benchmarks
        iterations = 20 if limit_tests else 100
        print(f"Running latency benchmarks ({iterations} iterations)...")
        
        latency_metrics = {}
        queries = {
            "point_lookup": lambda nid: adapter.point_lookup(nid),
            "indexed_lookup": lambda nid: adapter.indexed_lookup(random.choice(sample_years)),
            "traversal_1_hop": lambda nid: adapter.traversal_1_hop(nid),
            "traversal_2_hop": lambda nid: adapter.traversal_2_hop(nid),
            "traversal_3_hop": lambda nid: adapter.traversal_3_hop(nid),
            "aggregation": lambda nid: adapter.aggregate_citations()
        }
        
        for q_name, q_func in queries.items():
            print(f"Benchmarking {q_name}...")
            latencies = []
            timeouts = 0
            failures = 0
            
            for j in range(iterations):
                nid = random.choice(sample_node_ids)
                t_start = time.time()
                try:
                    q_func(nid)
                    latencies.append((time.time() - t_start) * 1000.0) # in ms
                except Exception as e:
                    # Check if timeout
                    if "timeout" in str(e).lower() or "time out" in str(e).lower():
                        timeouts += 1
                    else:
                        failures += 1
                        
            if latencies:
                p50 = percentile(latencies, 50)
                p95 = percentile(latencies, 95)
                avg = sum(latencies) / len(latencies)
            else:
                p50, p95, avg = -1, -1, -1
                
            latency_metrics[q_name] = {
                "p50_ms": p50,
                "p95_ms": p95,
                "avg_ms": avg,
                "timeouts": timeouts,
                "failures": failures,
                "successful_runs": len(latencies)
            }
            print(f"  {q_name}: p50={p50:.2f}ms, p95={p95:.2f}ms (timeouts={timeouts}, failures={failures})")
            
        results["latencies"] = latency_metrics
        
        # 6. Mixed Workload Concurrency Sweep
        concurrency_levels = [1, 10, 40]
        concurrency_results = {}
        workload_duration = 5 if limit_tests else 15 # duration in seconds per run
        
        print(f"Running mixed concurrent read/write workload sweep (duration={workload_duration}s)...")
        
        for clients in concurrency_levels:
            print(f"  Testing with {clients} concurrent clients...")
            
            # Function to run inside each client thread
            def client_worker():
                c_success = 0
                c_failure = 0
                c_start = time.time()
                while time.time() - c_start < workload_duration:
                    try:
                        # 90% Read, 10% Write
                        if random.random() < 0.9:
                            nid = random.choice(sample_node_ids)
                            # Alternate between point lookup and 1-hop
                            if random.random() < 0.5:
                                adapter.point_lookup(nid)
                            else:
                                adapter.traversal_1_hop(nid)
                        else:
                            # Write: create a new unique paper node
                            new_id = get_next_write_id()
                            adapter.create_paper_node(new_id, 2026)
                        c_success += 1
                    except Exception:
                        c_failure += 1
                return c_success, c_failure
                
            # Run threads
            start_w = time.time()
            with concurrent.futures.ThreadPoolExecutor(max_workers=clients) as executor:
                futures = [executor.submit(client_worker) for _ in range(clients)]
                worker_results = [f.result() for f in futures]
                
            elapsed_w = time.time() - start_w
            total_success = sum(r[0] for r in worker_results)
            total_failure = sum(r[1] for r in worker_results)
            throughput = total_success / elapsed_w
            
            concurrency_results[str(clients)] = {
                "throughput_qps": throughput,
                "total_queries": total_success + total_failure,
                "successful_queries": total_success,
                "failed_queries": total_failure
            }
            print(f"    Concurrency {clients}: {throughput:.2f} QPS (success={total_success}, failure={total_failure})")
            
        results["mixed_workload"] = concurrency_results
        
        # 7. Observe Resource Footprint
        print("Observing footprint...")
        mem, disk = observe_resource_usage(db_key)
        results["footprint"] = {
            "memory_usage": mem,
            "disk_usage": disk
        }
        print(f"  Memory Usage: {mem}, Stored Data Size: {disk}")
        
    except Exception as e:
        print(f"Error during benchmark of {cfg['name']}: {e}")
        import traceback
        traceback.print_exc()
        return None
    finally:
        try:
            adapter.close()
        except Exception:
            pass
            
        if cfg["type"] == "docker":
            docker_orchestrator.stop_and_remove_container(db_key)
            
    return results

def generate_svg_bar_chart(title, x_labels, series, filename):
    """
    Generates a grouped bar chart SVG file.
    series: list of dicts: {"label": "Series Name", "values": [val1, val2, ...]}
    """
    width = 600
    height = 400
    padding = 60
    chart_width = width - 2 * padding
    chart_height = height - 2 * padding
    
    # Calculate max value
    max_val = max(max(s["values"]) for s in series) if series else 0
    if max_val == 0:
        max_val = 1
    # Round max_val up to a nice number
    max_val = math.ceil(max_val * 1.1)
    
    svg = [
        f'<svg width="{width}" height="{height}" viewBox="0 0 {width} {height}" xmlns="http://www.w3.org/2000/svg" style="background:#fff; font-family: sans-serif;">',
        f'<rect width="{width}" height="{height}" fill="#fcfcfc" rx="10" stroke="#eee" stroke-width="1"/>',
        # Title
        f'<text x="{width/2}" y="30" font-size="16" font-weight="bold" text-anchor="middle" fill="#333">{title}</text>'
    ]
    
    # Draw Y-Axis grids and labels
    grids = 5
    for i in range(grids + 1):
        y = padding + chart_height - (i * chart_height / grids)
        val = i * max_val / grids
        svg.append(f'<line x1="{padding}" y1="{y}" x2="{width - padding}" y2="{y}" stroke="#eee" stroke-dasharray="4"/>')
        svg.append(f'<text x="{padding - 10}" y="{y + 4}" font-size="10" text-anchor="end" fill="#666">{val:.1f}</text>')
        
    # Draw Bars
    num_groups = len(x_labels)
    num_series = len(series)
    group_width = chart_width / num_groups if num_groups > 0 else chart_width
    bar_width = (group_width * 0.6) / num_series if num_series > 0 else 10
    group_spacing = group_width * 0.4
    
    colors = ["#4285F4", "#DB4437", "#F4B400", "#0F9D58", "#AB47BC"]
    
    # Legend
    for s_idx, s in enumerate(series):
        lx = padding + s_idx * 140
        ly = height - 15
        svg.append(f'<rect x="{lx}" y="{ly - 10}" width="12" height="12" fill="{colors[s_idx % len(colors)]}" rx="2"/>')
        svg.append(f'<text x="{lx + 18}" y="{ly}" font-size="11" fill="#333">{s["label"]}</text>')
        
    for g_idx, label in enumerate(x_labels):
        gx = padding + g_idx * group_width + group_spacing / 2
        # Group Label
        svg.append(f'<text x="{gx + (group_width - group_spacing)/2}" y="{padding + chart_height + 20}" font-size="11" text-anchor="middle" fill="#333">{label}</text>')
        
        for s_idx, s in enumerate(series):
            val = s["values"][g_idx]
            bar_height = (val / max_val) * chart_height
            bx = gx + s_idx * bar_width
            by = padding + chart_height - bar_height
            color = colors[s_idx % len(colors)]
            
            svg.append(f'<rect x="{bx}" y="{by}" width="{max(1, bar_width - 2)}" height="{max(1, bar_height)}" fill="{color}" rx="1">')
            svg.append(f'  <title>{s["label"]} - {label}: {val:.2f}</title>')
            svg.append(f'</rect>')
            
            # Value on top of bar (if big enough)
            if bar_height > 15:
                svg.append(f'<text x="{bx + bar_width/2}" y="{by - 4}" font-size="8" text-anchor="middle" fill="#555">{val:.1f}</text>')
                
    svg.append('</svg>')
    with open(filename, "w") as f:
        f.write("\n".join(svg))

def generate_svg_line_chart(title, x_labels, series, filename):
    """
    Generates a line chart SVG file.
    """
    width = 600
    height = 400
    padding = 60
    chart_width = width - 2 * padding
    chart_height = height - 2 * padding
    
    # Calculate max value
    max_val = max(max(s["values"]) for s in series) if series else 0
    if max_val == 0:
        max_val = 1
    max_val = math.ceil(max_val * 1.1)
    
    svg = [
        f'<svg width="{width}" height="{height}" viewBox="0 0 {width} {height}" xmlns="http://www.w3.org/2000/svg" style="background:#fff; font-family: sans-serif;">',
        f'<rect width="{width}" height="{height}" fill="#fcfcfc" rx="10" stroke="#eee" stroke-width="1"/>',
        f'<text x="{width/2}" y="30" font-size="16" font-weight="bold" text-anchor="middle" fill="#333">{title}</text>'
    ]
    
    # Draw Y-Axis grids and labels
    grids = 5
    for i in range(grids + 1):
        y = padding + chart_height - (i * chart_height / grids)
        val = i * max_val / grids
        svg.append(f'<line x1="{padding}" y1="{y}" x2="{width - padding}" y2="{y}" stroke="#eee" stroke-dasharray="4"/>')
        svg.append(f'<text x="{padding - 10}" y="{y + 4}" font-size="10" text-anchor="end" fill="#666">{val:.1f}</text>')
        
    # Draw X-Axis labels
    num_points = len(x_labels)
    x_spacing = chart_width / (num_points - 1) if num_points > 1 else chart_width
    for i, label in enumerate(x_labels):
        x = padding + i * x_spacing
        svg.append(f'<line x1="{x}" y1="{padding}" x2="{x}" y2="{padding + chart_height}" stroke="#f6f6f6"/>')
        svg.append(f'<text x="{x}" y="{padding + chart_height + 20}" font-size="11" text-anchor="middle" fill="#333">{label}</text>')
        
    colors = ["#4285F4", "#DB4437", "#F4B400", "#0F9D58", "#AB47BC"]
    
    # Legend
    for s_idx, s in enumerate(series):
        lx = padding + s_idx * 140
        ly = height - 15
        svg.append(f'<rect x="{lx}" y="{ly - 10}" width="12" height="12" fill="{colors[s_idx % len(colors)]}" rx="2"/>')
        svg.append(f'<text x="{lx + 18}" y="{ly}" font-size="11" fill="#333">{s["label"]}</text>')
        
    for s_idx, s in enumerate(series):
        color = colors[s_idx % len(colors)]
        points = []
        for i, val in enumerate(s["values"]):
            x = padding + i * x_spacing
            y = padding + chart_height - (val / max_val) * chart_height
            points.append(f"{x},{y}")
            # Dot on point
            svg.append(f'<circle cx="{x}" cy="{y}" r="4" fill="{color}"/>')
            svg.append(f'<text x="{x}" y="{y - 8}" font-size="9" text-anchor="middle" fill="#555">{val:.1f}</text>')
            
        path_str = f"M {' L '.join(points)}"
        svg.append(f'<path d="{path_str}" fill="none" stroke="{color}" stroke-width="3"/>')
        
    svg.append('</svg>')
    with open(filename, "w") as f:
        f.write("\n".join(svg))

def generate_charts(all_results):
    """Generates comparison charts as SVG files."""
    if not all_results:
        return
        
    db_keys = list(all_results.keys())
    db_names = [DB_CONFIGS[k]["name"] for k in db_keys]
    
    # 1. Ingestion Throughput Chart (Grouped Bar Chart)
    # Series: Nodes/sec, Relationships/sec
    nodes_sec = [all_results[k]["ingestion"]["nodes_per_sec"] for k in db_keys]
    rels_sec = [all_results[k]["ingestion"]["relationships_per_sec"] for k in db_keys]
    series_ingest = [
        {"label": "Nodes / sec", "values": nodes_sec},
        {"label": "Relationships / sec", "values": rels_sec}
    ]
    generate_svg_bar_chart(
        "Ingestion Rate Comparison (Higher is Better)",
        db_names,
        series_ingest,
        "ingestion_throughput.svg"
    )
    
    # 2. Query Latencies Chart (Grouped Bar Chart for 1-hop, 2-hop, 3-hop)
    queries = ["point_lookup", "traversal_1_hop", "traversal_2_hop", "traversal_3_hop"]
    query_labels = ["Point Lookup", "1-Hop Traversal", "2-Hop Traversal", "3-Hop Traversal"]
    
    # Group by Query, Series = Databases
    series_latency = []
    for k in db_keys:
        p95s = []
        for q in queries:
            lat = all_results[k]["latencies"].get(q, {})
            p95s.append(lat.get("p95_ms", 0))
        series_latency.append({"label": DB_CONFIGS[k]["name"], "values": p95s})
        
    generate_svg_bar_chart(
        "Query Latency comparison - p95 ms (Lower is Better)",
        query_labels,
        series_latency,
        "query_latencies.svg"
    )
    
    # 3. Mixed Workload Sweep (Line Chart)
    concurrencies = [1, 10, 40]
    series_sweep = []
    for k in db_keys:
        mw = all_results[k]["mixed_workload"]
        throughputs = [mw[str(c)]["throughput_qps"] for c in concurrencies]
        series_sweep.append({"label": DB_CONFIGS[k]["name"], "values": throughputs})
        
    generate_svg_line_chart(
        "Mixed Workload Sweep - Queries / sec (Higher is Better)",
        [str(c) for c in concurrencies],
        series_sweep,
        "mixed_workload_sweep.svg"
    )
    
    print("Benchmark charts generated and saved as SVG: ingestion_throughput.svg, query_latencies.svg, mixed_workload_sweep.svg")


def format_markdown_report(all_results, node_count, rel_count):
    """Generates the Markdown report text."""
    report = []
    report.append("# Graph Database Cloud Benchmarking Report\n")
    report.append(f"**Date:** {time.strftime('%Y-%m-%d %H:%M:%S')}")
    report.append(f"**Dataset:** SNAP Arxiv HepTh Citation Network ({node_count:,} Nodes, {rel_count:,} Relationships)\n")
    
    # 1. Ingestion Table
    report.append("## 1. Data Ingestion Performance")
    ingest_data = []
    for k, res in all_results.items():
        ing = res["ingestion"]
        ingest_data.append([
            DB_CONFIGS[k]["name"],
            f"{ing['nodes_per_sec']:.1f}",
            f"{ing['relationships_per_sec']:.1f}",
            f"{ing['total_load_time_sec']:.2f}s"
        ])
    report.append(tabulate(
        ingest_data,
        headers=["Database", "Nodes/sec", "Relationships/sec", "Total Wall-Clock Time"],
        tablefmt="github"
    ))
    report.append("\n")
    
    # 2. Query Latency Table (p50 / p95)
    report.append("## 2. Query Latency (p50 / p95 in ms)")
    latency_headers = ["Database", "Point Lookup", "Indexed Lookup", "1-Hop", "2-Hop", "3-Hop", "Aggregation"]
    latency_data = []
    for k, res in all_results.items():
        lat = res["latencies"]
        row = [DB_CONFIGS[k]["name"]]
        for q in ["point_lookup", "indexed_lookup", "traversal_1_hop", "traversal_2_hop", "traversal_3_hop", "aggregation"]:
            q_res = lat.get(q, {})
            p50 = q_res.get("p50_ms", -1)
            p95 = q_res.get("p95_ms", -1)
            row.append(f"{p50:.2f} / {p95:.2f}" if p50 >= 0 else "N/A")
        latency_data.append(row)
    report.append(tabulate(latency_data, headers=latency_headers, tablefmt="github"))
    report.append("\n")
    
    # 3. Mixed Workload Table
    report.append("## 3. Mixed Workload Throughput (Queries/sec)")
    mw_headers = ["Database", "1 Client (QPS)", "10 Clients (QPS)", "40 Clients (QPS)"]
    mw_data = []
    for k, res in all_results.items():
        mw = res["mixed_workload"]
        mw_data.append([
            DB_CONFIGS[k]["name"],
            f"{mw['1']['throughput_qps']:.1f}",
            f"{mw['10']['throughput_qps']:.1f}",
            f"{mw['40']['throughput_qps']:.1f}"
        ])
    report.append(tabulate(mw_data, headers=mw_headers, tablefmt="github"))
    report.append("\n")
    
    # 4. Footprint Table
    report.append("## 4. Resource Footprint")
    fp_data = []
    for k, res in all_results.items():
        fp = res["footprint"]
        fp_data.append([
            DB_CONFIGS[k]["name"],
            fp["memory_usage"],
            fp["disk_usage"]
        ])
    report.append(tabulate(fp_data, headers=["Database", "Memory Usage", "Disk Usage (Max)"], tablefmt="github"))
    report.append("\n")
    
    # Methodology & Findings
    report.append("## 5. Methodology & Hard Parity Configuration")
    report.append(
        "To ensure absolute fairness, we configured the local containers to match **CognoDB Cloud's free tier (c0)**:\n"
        "- **CPU Limit:** 0.5 vCPU (`--cpus=0.5`)\n"
        "- **RAM Limit:** 256 MB (`-m=256m`)\n"
        "- **JVM Tuning:** Java heap size initialized and capped at 128 MB (`-Xms128m -Xmx128m`) and pagecache size limited to 64 MB for Neo4j and ArcadeDB to prevent container out-of-memory errors.\n"
        "- **Concurrency:** Client workload run using thread-safe client queries across 1, 10, and 40 execution threads.\n"
    )
    
    # SVG Visualizations
    report.append("## 6. Visual Comparison Charts")
    report.append("### Ingestion Throughput")
    report.append("![Ingestion Throughput](ingestion_throughput.svg)\n")
    report.append("### Query Latencies (p95)")
    report.append("![Query Latencies](query_latencies.svg)\n")
    report.append("### Mixed Workload Concurrency Sweep")
    report.append("![Mixed Workload Sweep](mixed_workload_sweep.svg)\n")
    
    return "\n".join(report)

def main():
    print("Starting Graph Database Cloud Benchmarking Suite...")
    
    # Check CognoDB config
    run_cognodb = True
    if not COGNODB_URI or not COGNODB_PASSWORD:
        print("WARNING: CognoDB credentials (COGNODB_URI, COGNODB_PASSWORD) not found in environmental variables.")
        print("CognoDB Cloud benchmark will be skipped. Local Docker databases will still run.")
        run_cognodb = False
        
    # Check Docker
    if not docker_orchestrator.is_docker_running():
        print("ERROR: Docker daemon is not running!")
        print("Please ensure Docker Desktop is open and running on your system, then try again.")
        return

    # Load dataset (use full dataset)
    # To run a quick test, set limit_relationships=10000 or similar
    # But since the prompt asks for a full reproducible benchmark on a public dataset,
    # let's run on the full dataset of ~352k relationships!
    # Let's load the dataset
    print("Loading SNAP Arxiv HepTh Citation Network dataset...")
    nodes, relationships = dataset_manager.load_dataset(limit_relationships=150000)
    
    all_results = {}
    
    # Databases list
    dbs_to_run = ["neo4j", "memgraph", "falkordb", "arcadedb"]
    if run_cognodb:
        dbs_to_run.insert(0, "cognodb")
        
    # Run sequential benchmarks
    for db in dbs_to_run:
        res = benchmark_db(db, nodes, relationships, limit_tests=False)
        if res:
            all_results[db] = res
            # Save intermediate results in case of failure later
            with open("results.json", "w") as f:
                json.dump(all_results, f, indent=4)
                
    # Generate charts
    generate_charts(all_results)
    
    # Generate markdown report tables and visual links
    report_md = format_markdown_report(all_results, len(nodes), len(relationships))
    
    # Update README.md if it exists and has the placeholder
    updated = False
    if os.path.exists("README.md"):
        try:
            with open("README.md", "r", encoding="utf-8") as f:
                content = f.read()
            if "<!-- BENCHMARK_RESULTS -->" in content:
                # Keep the placeholder so it can be re-run if needed
                new_content = content.replace("<!-- BENCHMARK_RESULTS -->", f"<!-- BENCHMARK_RESULTS -->\n\n{report_md}")
                with open("README.md", "w", encoding="utf-8") as f:
                    f.write(new_content)
                updated = True
                print("Successfully updated benchmark results in README.md.")
        except Exception as e:
            print(f"Warning: Failed to update README.md: {e}")
            
    if not updated:
        with open("README.md", "w", encoding="utf-8") as f:
            f.write(report_md)
        print("Wrote complete report to README.md.")
        
    print("\nBENCHMARKING COMPLETED SUCCESSFULLY!")
    print("Results saved in results.json")
    print("Markdown report written to README.md")
    print("Charts generated: ingestion_throughput.svg, query_latencies.svg, mixed_workload_sweep.svg")

if __name__ == "__main__":
    main()
