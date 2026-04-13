"""
Genera un CSV de telemetría de ejemplo para probar el pipeline.
Incluye algunos nulos y un huérfano para validar el gate de DQ.
"""
import csv
import json
import random
from datetime import datetime, timedelta
from pathlib import Path

DEVICES = ["dev-001", "dev-002", "dev-003", "dev-004", "dev-005"]
ORPHAN_DEVICE = "dev-999" # no existe en silver.dim_device
METRICS = ["cpu_pct", "mem_pct", "temp_c", "disk_iops"]

def generate(ds: str, n_rows: int = 5000, out_dir: str = ".") -> Path:
    base = datetime.fromisoformat(f"{ds}T00:00:00+00:00")
    out_path = Path(out_dir) / f"telemetry_{ds}.csv"

    with out_path.open("w", newline="", encoding="utf-8") as fh:
        w = csv.writer(fh)
        w.writerow(["device_id", "event_ts", "metric_name", "metric_value", "payload"])

        for i in range(n_rows):
            # 2% nulos en device_id (bajo el umbral del 5%)
            device = "" if random.random() < 0.02 else random.choice(DEVICES)
            # 1% huérfanos → van a quarantine
            if random.random() < 0.01:
                device = ORPHAN_DEVICE

            ts = base + timedelta(seconds=i * 17)
            metric = random.choice(METRICS)
            value = round(random.uniform(0, 100), 2)
            payload = json.dumps({"region": random.choice(["us-east", "eu-west"])})

            w.writerow([device, ts.isoformat(), metric, value, payload])

    print(f" Generado {out_path} con {n_rows} filas")
    return out_path

if __name__ == "__main__":
    import sys
    ds = sys.argv[1] if len(sys.argv) > 1 else "2026-04-12"
    n = int(sys.argv[2]) if len(sys.argv) > 2 else 5000
    generate(ds, n, out_dir=str(Path(__file__).parent))
