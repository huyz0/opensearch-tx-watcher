#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
#
# Reads a _bulk response on stdin and prints "<seq_no> <doc_id>" for each item OpenSearch confirmed.
# Only confirmed writes count: anything the client never heard back about is not something the event
# stream owes us, so recording it would manufacture false loss.

import json
import sys

try:
    body = json.load(sys.stdin)
except Exception:
    sys.exit(0)

for item in body.get("items", []):
    result = next(iter(item.values()))
    if result.get("status") in (200, 201) and "_seq_no" in result:
        print(f"{result['_seq_no']} {result['_id']}")
