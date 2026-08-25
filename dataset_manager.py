import os
import urllib.request
import gzip
import shutil
from config import DATASET_URL, DATA_DIR, DATASET_PATH, DATASET_GZ_PATH

def download_and_extract():
    """Downloads the SNAP cit-HepTh dataset and extracts it."""
    if not os.path.exists(DATA_DIR):
        os.makedirs(DATA_DIR)
        print(f"Created directory: {DATA_DIR}")

    if not os.path.exists(DATASET_PATH):
        if not os.path.exists(DATASET_GZ_PATH):
            print(f"Downloading dataset from {DATASET_URL}...")
            urllib.request.urlretrieve(DATASET_URL, DATASET_GZ_PATH)
            print("Download completed.")
        
        print("Extracting dataset...")
        with gzip.open(DATASET_GZ_PATH, 'rb') as f_in:
            with open(DATASET_PATH, 'wb') as f_out:
                shutil.copyfileobj(f_in, f_out)
        print("Extraction completed.")
    else:
        print("Dataset already downloaded and extracted.")

def get_year_from_id(node_id):
    """
    Computes the publication year from the arXiv HepTh ID.
    HepTh IDs are 7 digits:
    - First two digits represent the year (e.g. 9211012 -> 1992, 0103123 -> 2001).
    """
    id_str = str(node_id).zfill(7)
    prefix = id_str[:2]
    try:
        val = int(prefix)
        if val >= 90:
            return 1900 + val
        else:
            return 2000 + val
    except ValueError:
        return 2000  # Fallback

def load_dataset(limit_relationships=None):
    """
    Loads and parses the dataset.
    Returns:
        nodes: list of dicts {"id": str, "year": int}
        relationships: list of dicts {"from_id": str, "to_id": str}
    """
    download_and_extract()
    
    unique_nodes = set()
    relationships = []
    
    print("Parsing dataset file...")
    with open(DATASET_PATH, 'r') as f:
        for line in f:
            if line.startswith('#') or not line.strip():
                continue
            parts = line.strip().split()
            if len(parts) == 2:
                from_id, to_id = parts[0], parts[1]
                relationships.append({"from_id": from_id, "to_id": to_id})
                unique_nodes.add(from_id)
                unique_nodes.add(to_id)
                
                if limit_relationships and len(relationships) >= limit_relationships:
                    break
                    
    # Generate nodes with year attribute
    nodes = [{"id": node, "year": get_year_from_id(node)} for node in unique_nodes]
    
    print(f"Loaded {len(nodes)} nodes and {len(relationships)} relationships.")
    return nodes, relationships

if __name__ == "__main__":
    # Test dataset parsing
    nodes, edges = load_dataset(limit_relationships=1000)
    print(f"Sample node: {nodes[0]}")
    print(f"Sample relationship: {edges[0]}")
