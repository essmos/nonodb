#!/usr/bin/env python3
"""Merge measured suite/threshold rows into the functional harness result."""
from __future__ import annotations
import argparse,json
from pathlib import Path

def main() -> int:
    ap=argparse.ArgumentParser()
    ap.add_argument('--harness',type=Path,default=Path('data/coverage/after-harness.json'))
    ap.add_argument('--suites',type=Path,default=Path('data/coverage/suites.json'))
    ap.add_argument('--out',type=Path,default=Path('data/coverage/after-harness.json'))
    a=ap.parse_args()
    payload=json.loads(a.harness.read_text()); suites=json.loads(a.suites.read_text())['results']
    payload.setdefault('results',{}).update(suites)
    a.out.write_text(json.dumps(payload,indent=2)+'\n')
    print(f'merged {len(suites)} suite rows into {a.out}')
    return 0
if __name__=='__main__': raise SystemExit(main())
