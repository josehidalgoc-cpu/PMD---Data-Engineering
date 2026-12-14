#!/usr/bin/env python3
import json
import socket
import sys
from pathlib import Path


marker = Path(sys.argv[1])
if not marker.is_file():
    raise SystemExit(1)
payload = json.loads(marker.read_text(encoding="utf-8"))
if not payload.get("query_id"):
    raise SystemExit(1)
for host, port in (("kafka", 9092), ("namenode", 9000), ("spark-master", 7077)):
    with socket.create_connection((host, port), timeout=2):
        pass
