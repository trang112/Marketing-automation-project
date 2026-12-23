# Monitoring: Prometheus + Grafana on a second VM

Watches the Airflow VM from outside: if Airflow or VM1 goes down, the monitoring VM is still up and shows it.

```
VM1 marketing-automation-etl (Airflow)          VM2 monitoring-grafana
┌──────────────────────────────────┐            ┌─────────────────────────────────────┐
│ node-exporter :9100  (whole VM)  │◄── every ──│ Prometheus :9090 (keeps 15 days)    │
│ cAdvisor      :8088  (containers)│    15 s    │        │                            │
└──────────────────────────────────┘ internal IP│        ▼                            │
                                                 │ Grafana :3000 ──► BigQuery (ops.*)  │
                                                 └─────────────────────────────────────┘
```

| Path | What it is for |
|---|---|
| `docker-compose.yaml` | VM2: starts Prometheus and Grafana, both on `127.0.0.1` only |
| `prometheus/prometheus.yml` | Which exporters Prometheus reads, and how often (15 s) |
| `grafana/provisioning/datasources/prometheus.yaml` | Grafana data source "Prometheus" (uid `prometheus`) |
| `grafana/provisioning/datasources/bigquery.yaml` | Grafana data source "BigQuery" (uid `bigquery`), logs in with the VM's service account |
| `grafana/provisioning/dashboards/provider.yaml` | Loads every `.json` in `json/` into the folder "Data Platform" |
| `grafana/provisioning/dashboards/json/vm_health.json` | Dashboard "VM & Containers" (generated, do not edit by hand) |
| `grafana/provisioning/dashboards/json/pipeline_cost.json` | Dashboard "Pipeline & BigQuery cost" from `ops.gold_sla` and `ops.cost_monitoring` (generated) |
| `grafana/provisioning/alerting/contact_points.yaml` | Discord contact point (webhook from `.env`) and the notification policy |
| `grafana/provisioning/alerting/rules.yaml` | Alert rules (see below) |
| `tools/gen_grafana_vm_dashboard.py`, `tools/gen_grafana_pipeline_dashboard.py` | Write the two dashboard JSON files |
| `exporters/docker-compose.yaml` | VM1: node-exporter and cAdvisor, a separate compose project from Airflow |
| `.env.example` | `GRAFANA_ADMIN_PASSWORD`, `GCP_PROJECT_ID`, `DISCORD_WEBHOOK_URL` |

## Alerts (Discord, monitoring channel)

| Rule | Fires when | Checked |
|---|---|---|
| VM1 unreachable | node-exporter or cAdvisor does not answer for 5 min (VM stopped or exporter down) | every minute |
| VM1 disk above 80% | for 10 min | every minute |
| VM1 RAM above 90% | for 10 min | every minute |
| Airflow container stopped | fewer than 7 running `big-project-2-airflow-*` containers for 5 min (counted by name, `airflow-init` left out) | every minute |
| Gold not on time today | after 09:00 VN, fewer than 4 sources on time in `ops.gold_sla` today | every hour (BigQuery) |

Gold lateness and BigQuery cost are already reported by the `ops_monitoring` DAG in the Airflow channel.
The last rule covers what the DAG cannot report: Airflow not running at all.
A firing alert is repeated every 4 hours until it is resolved.

## Security

- **No key file.** VM2 runs with the service account `grafana-reader` attached
  (BigQuery Data Viewer + BigQuery Job User, access scope `cloud-platform`).
  Grafana uses `authenticationType: gce`: it gets a token that lives 1 hour from the VM's metadata server.
- **No port open to the internet.** Prometheus and Grafana listen on `127.0.0.1`; open them through an SSH tunnel.
  The exporters on VM1 listen on VM1's internal IP only; the firewall has no rule for 9100 or 8088.
- `.env` (Grafana admin password, Discord webhook) stays on VM2, `chmod 600`, never committed.

## Run

**VM1 (Airflow)**: the exporters. A separate compose project, Airflow is not restarted.
Start them outside the DAG window (07:20-08:30).

```bash
cd ~/big_project_2/monitoring/exporters
docker compose up -d
curl -s 10.148.0.5:9100/metrics | head -3      # node-exporter answers
curl -s 10.148.0.5:8088/metrics | head -3      # cAdvisor answers
```

**VM2 (monitoring)**: Prometheus and Grafana.

```bash
cd ~/big_project_2/monitoring
cp .env.example .env && chmod 600 .env          # fill in the 3 values
docker compose up -d
```

**Laptop**: open both UIs through an SSH tunnel.

```bash
ssh -i ~/.ssh/<key> -N -L 3000:localhost:3000 -L 9090:localhost:9090 <vm2_user>@<vm2_ip>
```

- http://localhost:9090/targets: the 3 jobs (prometheus, node, cadvisor) must be **UP**.
- http://localhost:3000: user `admin`, dashboards in the folder **Data Platform**.

## Change the dashboard

Edit `tools/gen_grafana_vm_dashboard.py` or `tools/gen_grafana_pipeline_dashboard.py`, then:

```bash
python3 monitoring/tools/gen_grafana_vm_dashboard.py
python3 monitoring/tools/gen_grafana_pipeline_dashboard.py
docker compose restart grafana                  # on VM2
```

The pipeline dashboard does not refresh by itself: each panel is a small BigQuery query (about 10 MB billed).

Edits in the Grafana UI are allowed for trying things, but the JSON file wins after a restart.
To keep a UI edit: Dashboard → Export → JSON, copy it over the file.

## Watch another VM

1. On that VM, run `exporters/docker-compose.yaml` (change the IP in `ports`).
2. Add its targets to `prometheus/prometheus.yml` with its own `vm:` label.
3. `docker compose restart prometheus` on VM2.
