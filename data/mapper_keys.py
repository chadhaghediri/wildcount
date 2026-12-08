#!/usr/bin/env python3
import sys

for line in sys.stdin:
    key = line.strip()
    if key:
        print(f"{key}\t1")