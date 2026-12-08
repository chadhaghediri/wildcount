#!/usr/bin/env python3
import sys

current, total = None, 0
for line in sys.stdin:
    key, value = line.strip().split("\t")
    if key != current:
        if current is not None:
            print(f"{current}\t{total}")
        current, total = key, 0
    total += int(value)
if current is not None:
    print(f"{current}\t{total}")
