#!/usr/bin/env python3
import sys
def fmt(x):
    return str(int(x)) if x == int(x) else str(round(x, 2))
current, sums = None, None
for line in sys.stdin:
    key, val = line.rstrip('\n').split('\t', 1)
    nums = [float(v) for v in val.split(',')]
    if key != current:
        if current is not None:
            print(current + '\t' + ','.join(fmt(s) for s in sums))
        current, sums = key, [0.0] * len(nums)
    for i, n in enumerate(nums): sums[i] += n
if current is not None:
    print(current + '\t' + ','.join(fmt(s) for s in sums))
