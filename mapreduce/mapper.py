#!/usr/bin/env python3
import sys
key_idx = [int(k) for k in sys.argv[1].split(',')]
val_idx = sys.argv[2].split(',')
for line in sys.stdin:
    f = line.rstrip('\n').split(',')
    if len(f) < 14:
        continue
    try:
        key = '|'.join(f[k] for k in key_idx)
        vals = ['1' if v == 'ONE' else f[int(v)] for v in val_idx]
        print(key + '\t' + ','.join(vals))
    except (ValueError, IndexError):
        continue
