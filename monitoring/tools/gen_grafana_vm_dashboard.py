"""Write the Grafana dashboard "VM & Containers" as JSON (dashboard as code).

Edit this script, never the JSON, then:
    python3 monitoring/tools/gen_grafana_vm_dashboard.py
    docker compose restart grafana        # on VM2, in monitoring/
"""
import json
from pathlib import Path

OUT = Path(__file__).resolve().parents[1] / "grafana/provisioning/dashboards/json/vm_health.json"
DS = {"type": "prometheus", "uid": "prometheus"}   # uid from datasources/prometheus.yaml

panel_id = [0]
def next_id():
    panel_id[0] += 1
    return panel_id[0]

def thresholds(*steps):
    """thresholds("green", 70, "orange", 85, "red"): green below 70, orange 70-85, red above 85."""
    s = [{"color": steps[0], "value": None}]
    for value, color in zip(steps[1::2], steps[2::2]):
        s.append({"color": color, "value": value})
    return {"mode": "absolute", "steps": s}

def query(expr, legend="", instant=False, ref="A"):
    return {"refId": ref, "datasource": DS, "expr": expr, "legendFormat": legend, "range": not instant, "instant": instant}

def stat(title, expr, x, y, w, h, unit, steps, desc="", legend="", mappings=None, text="auto", decimals=None, minmax=None):
    """A big number with a coloured background."""
    d = {"unit": unit, "thresholds": steps, "color": {"mode": "thresholds"}, "mappings": mappings or []}
    if decimals is not None:
        d["decimals"] = decimals
    if minmax:
        d["min"], d["max"] = minmax
    return {"id": next_id(), "type": "stat", "title": title, "description": desc, "datasource": DS,
            "gridPos": {"x": x, "y": y, "w": w, "h": h}, "targets": [query(expr, legend)],
            "fieldConfig": {"defaults": d, "overrides": []},
            "options": {"reduceOptions": {"calcs": ["lastNotNull"], "fields": "", "values": False},
                        "colorMode": "background", "graphMode": "area", "textMode": text,
                        "justifyMode": "auto", "orientation": "auto", "wideLayout": True}}

def timeseries(title, targets, x, y, w, h, unit, desc="", steps=None, minmax=None, fill=10):
    """A line chart over time."""
    d = {"unit": unit, "color": {"mode": "palette-classic"},
         "custom": {"lineWidth": 2, "fillOpacity": fill, "showPoints": "never", "spanNulls": True,
                    "thresholdsStyle": {"mode": "dashed" if steps else "off"}}}
    if steps:
        d["thresholds"] = steps
    if minmax:
        d["min"], d["max"] = minmax
    return {"id": next_id(), "type": "timeseries", "title": title, "description": desc, "datasource": DS,
            "gridPos": {"x": x, "y": y, "w": w, "h": h}, "targets": targets,
            "fieldConfig": {"defaults": d, "overrides": []},
            "options": {"legend": {"displayMode": "list", "placement": "bottom", "showLegend": True},
                        "tooltip": {"mode": "multi", "sort": "desc"}}}

def row(title, y):
    return {"id": next_id(), "type": "row", "title": title, "collapsed": False,
            "gridPos": {"x": 0, "y": y, "w": 24, "h": 1}, "panels": []}

# PromQL
CPU = '100 - avg(rate(node_cpu_seconds_total{mode="idle"}[$__rate_interval])) * 100'
RAM = '100 * (1 - node_memory_MemAvailable_bytes / node_memory_MemTotal_bytes)'
FS = 'fstype=~"ext4|xfs|btrfs"'
DISK = f'100 - 100 * node_filesystem_avail_bytes{{{FS}}} / node_filesystem_size_bytes{{{FS}}}'
CORES = 'count(count by (cpu) (node_cpu_seconds_total))'
# Short container names: big-project-2-airflow-airflow-scheduler-1 -> scheduler, big-project-2-airflow-redis-1 -> redis
SHORT = lambda e: f'label_replace({e}, "name", "$1", "name", "big-project-2-airflow-(?:airflow-)?(.*)-1")'

panels = []
panels.append(row("VM overview · healthy or not in 5 seconds", 0))
panels.append(stat("CPU used", CPU, 0, 1, 4, 5, "percent", thresholds("green", 70, "orange", 85, "red"),
                   "Share of CPU time not idle, average of all cores. Above 85% for long = the worker is overloaded.",
                   decimals=1, minmax=(0, 100)))
panels.append(stat("RAM used", RAM, 4, 1, 4, 5, "percent", thresholds("green", 80, "orange", 90, "red"),
                   "Based on MemAvailable (RAM really usable), not MemFree. Above 90% = containers may be OOM killed.",
                   decimals=1, minmax=(0, 100)))
panels.append(stat("Disk used (fullest disk)", f"max({DISK})", 8, 1, 4, 5, "percent", thresholds("green", 80, "orange", 90, "red"),
                   "A full disk (growing logs) is what kills Airflow most often. Above 80% = clean up.",
                   decimals=1, minmax=(0, 100)))
panels.append(stat("Load 5 min / cores", f"node_load5 / scalar({CORES})", 12, 1, 4, 5, "percentunit",
                   thresholds("green", 0.8, "orange", 1.2, "red"),
                   "Above 100% = more work is waiting than the CPU cores can handle.", decimals=0))
panels.append(stat("Uptime", "time() - node_boot_time_seconds", 16, 1, 3, 5, "s", thresholds("blue"),
                   "Time since the last boot. Dropping to 0 = the VM was just restarted."))
panels.append(stat("Exporters", "up", 19, 1, 5, 5, "none", thresholds("red", 1, "green"),
                   "Can Prometheus reach each exporter? DOWN = we are blind on that part.",
                   legend="{{job}}", text="value_and_name",
                   mappings=[{"type": "value", "options": {"0": {"text": "DOWN", "color": "red", "index": 0},
                                                           "1": {"text": "UP", "color": "green", "index": 1}}}]))

panels.append(row("Over time · change the time range (top right) to see minutes, hours or days", 6))
panels.append(timeseries("CPU (%)", [query(CPU, "CPU used")], 0, 7, 12, 8, "percent",
                         "Last 1 hour to see minutes, Last 7 days to see the 07:20-08:30 DAG peaks.",
                         thresholds("green", 85, "red"), (0, 100)))
panels.append(timeseries("RAM", [query("node_memory_MemTotal_bytes - node_memory_MemAvailable_bytes", "Used", ref="A"),
                                 query("node_memory_MemTotal_bytes", "Total RAM", ref="B")], 12, 7, 12, 8, "bytes",
                         "When 'Used' touches 'Total RAM', containers start being killed.", fill=15))
panels.append(timeseries("Disk used per device (%)", [query(f"max by (device) ({DISK})", "{{device}}")], 0, 15, 12, 8, "percent",
                         "Dashed line at 80%. A line rising every day is usually Airflow logs with no retention.",
                         thresholds("green", 80, "red"), (0, 100)))
panels.append(timeseries("Load average", [query("node_load1", "1 min", ref="A"), query("node_load5", "5 min", ref="B"),
                                          query("node_load15", "15 min", ref="C"), query(CORES, "CPU cores", ref="D")],
                         12, 15, 12, 8, "short", "Load above the 'CPU cores' line = work is queuing for the CPU.", fill=0))

panels.append(row("Each container (cAdvisor) · who uses the resources?", 23))
panels.append({"id": next_id(), "type": "bargauge", "title": "RAM per container (now)", "datasource": DS,
               "description": "Working set: the number closest to what triggers an OOM kill.",
               "gridPos": {"x": 0, "y": 24, "w": 10, "h": 10},
               "targets": [query("sort_desc(" + SHORT('sum by (name) (container_memory_working_set_bytes{name!=""})') + ")",
                                 "{{name}}", instant=True)],
               "fieldConfig": {"defaults": {"unit": "bytes", "color": {"mode": "continuous-BlYlRd"}, "min": 0,
                                            "thresholds": thresholds("green")}, "overrides": []},
               "options": {"orientation": "horizontal", "displayMode": "gradient", "valueMode": "color", "showUnfilled": True,
                           "reduceOptions": {"calcs": ["lastNotNull"], "fields": "", "values": False},
                           "namePlacement": "left", "sizing": "auto"}})
panels.append(timeseries("CPU per container (% of 1 core)",
                         [query(SHORT('sum by (name) (rate(container_cpu_usage_seconds_total{name!=""}[$__rate_interval])) * 100'), "{{name}}")],
                         10, 24, 14, 10, "percent", "100% = one full CPU core. The worker jumping while the DAGs run is normal.", fill=0))

dashboard = {"uid": "vm-health", "title": "Big Project 2 · VM & Containers", "tags": ["vm", "prometheus", "big-project-2"],
             "timezone": "browser", "refresh": "1m", "schemaVersion": 39, "version": 1, "editable": True,
             "time": {"from": "now-1h", "to": "now"},
             "timepicker": {"refresh_intervals": ["15s", "30s", "1m", "5m", "15m", "1h"]},
             "description": "Health of the Airflow VM: node-exporter (whole VM) + cAdvisor (each container), read by Prometheus every 15 seconds.",
             "panels": panels, "templating": {"list": []}, "annotations": {"list": []}}

OUT.write_text(json.dumps(dashboard, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
print("wrote", OUT, len(panels), "panels")
