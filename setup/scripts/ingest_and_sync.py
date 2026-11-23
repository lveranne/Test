#!/home/ubuntu/Bigdata-NASA-Eonet-Pipeline/venv/bin/python
"""Compatibility wrapper delegating single-shot ingestion & closure sync to producer/kafka_producer.py."""
import os
import sys

ROOT_DIR = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", ".."))
sys.path.insert(0, os.path.join(ROOT_DIR, "producer"))

from kafka_producer import main  # noqa: E402

if __name__ == "__main__":
    if "--once" not in sys.argv:
        sys.argv.append("--once")
    main()
