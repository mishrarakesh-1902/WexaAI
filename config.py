import os
from dotenv import load_dotenv

# Load .env file from workspace root
load_dotenv()

# CognoDB Cloud Config
COGNODB_URI = os.getenv("COGNODB_URI")
COGNODB_PASSWORD = os.getenv("COGNODB_PASSWORD")
COGNODB_USER = os.getenv("COGNODB_USER", "cognodb")

# Dataset Config
DATASET_URL = "http://snap.stanford.edu/data/cit-HepTh.txt.gz"
DATA_DIR = os.path.join(os.path.dirname(os.path.abspath(__file__)), "data")
DATASET_PATH = os.path.join(DATA_DIR, "cit-HepTh.txt")
DATASET_GZ_PATH = os.path.join(DATA_DIR, "cit-HepTh.txt.gz")

# Target Resource limits
CPU_LIMIT = 0.5
MEMORY_LIMIT = "256m"

# Databases configuration
DB_CONFIGS = {
    "cognodb": {
        "name": "CognoDB Cloud",
        "type": "cloud",
        "uri": COGNODB_URI,
        "user": COGNODB_USER,
        "password": COGNODB_PASSWORD,
    },
    "neo4j": {
        "name": "Neo4j",
        "type": "docker",
        "image": "neo4j:5.20.0",  # Pinned stable version
        "container_name": "benchmark-neo4j",
        "ports": {7687: 7687, 7474: 7474},
        "uri": "bolt://localhost:7687",
        "user": "neo4j",
        "password": "password",
        "env": {
            "NEO4J_AUTH": "neo4j/password",
            "NEO4J_server_memory_heap_initial__size": "128m",
            "NEO4J_server_memory_heap_max__size": "128m",
            "NEO4J_server_memory_pagecache_size": "64m"
        }
    },
    "memgraph": {
        "name": "Memgraph",
        "type": "docker",
        "image": "memgraph/memgraph:latest",
        "container_name": "benchmark-memgraph",
        "ports": {7688: 7687},
        "uri": "bolt://localhost:7688",
        "user": "",
        "password": "",
        "env": {}
    },
    "falkordb": {
        "name": "FalkorDB",
        "type": "docker",
        "image": "falkordb/falkordb:latest",
        "container_name": "benchmark-falkordb",
        "ports": {7689: 6379},
        "uri": "redis://localhost:7689",
        "user": "",
        "password": "",
        "env": {}
    },
    "arcadedb": {
        "name": "ArcadeDB",
        "type": "docker",
        "image": "arcadedb/arcadedb:latest",
        "container_name": "benchmark-arcadedb",
        "ports": {7690: 7687, 8585: 8585},
        "uri": "bolt://localhost:7690",
        "user": "root",
        "password": "password",
        "env": {
            "ARCADEDB_ADMIN_PASSWORD": "password",
            "JAVA_OPTS": "-Xms128m -Xmx128m"
        }
    }
}
