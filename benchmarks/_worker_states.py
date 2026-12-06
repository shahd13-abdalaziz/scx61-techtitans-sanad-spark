#!/usr/bin/env python3
"""Print '<STATE> <host>:<port>' for every worker the Spark master knows. Runs inside the master container."""
import json
import sys
import urllib.request

url = sys.argv[1] if len(sys.argv) > 1 else "http://master:8080/json"
data = json.load(urllib.request.urlopen(url, timeout=10))
for w in data.get("workers", []):
    print(w.get("state"), f'{w.get("host")}:{w.get("port")}')
