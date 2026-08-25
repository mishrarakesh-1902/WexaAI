import sys
from config import DB_CONFIGS
from db_adapters.neo4j_adapter import Neo4jAdapter
from db_adapters.falkordb_adapter import FalkorDBAdapter
import docker_orchestrator

def get_adapter(db_key):
    cfg = DB_CONFIGS[db_key]
    if db_key == "falkordb":
        return FalkorDBAdapter(cfg)
    else:
        return Neo4jAdapter(cfg, db_key)

def run_integration_test(db_key):
    print(f"\n======================================")
    print(f"Running Integration Test for: {db_key.upper()}")
    print(f"======================================")
    
    cfg = DB_CONFIGS[db_key]
    
    # 1. Start container if local
    if cfg["type"] == "docker":
        if not docker_orchestrator.run_container(db_key):
            print(f"Skipping {db_key} integration test (container failed to start).")
            return False
            
    try:
        # 2. Get adapter and connect
        adapter = get_adapter(db_key)
        print(f"Connecting to {db_key}...")
        adapter.connect()
        
        # 3. Clear DB
        print("Clearing database...")
        adapter.clear_db()
        
        # 4. Create Indexes
        print("Creating indexes...")
        adapter.create_indexes()
        
        # 5. Load mock nodes
        mock_nodes = [
            {"id": "1", "year": 1999},
            {"id": "2", "year": 2000},
            {"id": "3", "year": 2000},
            {"id": "4", "year": 2001},
        ]
        print(f"Loading {len(mock_nodes)} nodes...")
        adapter.load_nodes(mock_nodes)
        
        # 6. Load mock relationships
        # 1 -> 2 -> 3 -> 4
        mock_edges = [
            {"from_id": "1", "to_id": "2"},
            {"from_id": "2", "to_id": "3"},
            {"from_id": "3", "to_id": "4"},
            {"from_id": "1", "to_id": "3"}, # 1 also cites 3 directly
        ]
        print(f"Loading {len(mock_edges)} relationships...")
        adapter.load_relationships(mock_edges)
        
        # 7. Verify lookups
        print("Testing point lookup...")
        p_res = adapter.point_lookup("2")
        print(f"Point lookup for '2' result: {p_res}")
        assert p_res == "2", f"Expected '2', got '{p_res}'"
        
        print("Testing indexed lookup...")
        idx_res = adapter.indexed_lookup(2000)
        print(f"Indexed lookup for year 2000: {idx_res}")
        assert "2" in idx_res and "3" in idx_res, "Expected nodes 2 and 3 in results"
        
        # 8. Verify traversals
        print("Testing 1-hop traversal...")
        hop1 = adapter.traversal_1_hop("1")
        print(f"1-hop from '1': {hop1}")
        assert set(hop1) == {"2", "3"}, f"Expected {{'2', '3'}}, got {hop1}"
        
        print("Testing 2-hop traversal...")
        hop2 = adapter.traversal_2_hop("1")
        print(f"2-hop from '1': {hop2}")
        assert "3" in hop2 or "4" in hop2, f"Expected path to reach 3 or 4"
        
        print("Testing 3-hop traversal...")
        hop3 = adapter.traversal_3_hop("1")
        print(f"3-hop from '1': {hop3}")
        assert "4" in hop3, f"Expected path to reach 4"
        
        # 9. Verify aggregations
        print("Testing aggregation...")
        agg = adapter.aggregate_citations()
        print(f"Aggregation result (most cited): {agg}")
        # Node 3 is cited by 1 and 2, Node 2 is cited by 1, Node 4 is cited by 3
        # So Node 3 should have 2 citations
        top_cited = agg[0]
        assert top_cited["id"] == "3" and top_cited["citations"] == 2, f"Expected node 3 to have 2 citations, got {top_cited}"
        
        # 10. Verify write query
        print("Testing node creation...")
        adapter.create_paper_node("5", 2002)
        p_res = adapter.point_lookup("5")
        assert p_res == "5", "Failed to create node 5"
        
        print("ALL TESTS PASSED SUCCESSFULLY!")
        return True
        
    except Exception as e:
        print(f"TEST FAILED with error: {e}")
        import traceback
        traceback.print_exc()
        return False
        
    finally:
        # Close connection
        try:
            adapter.close()
        except Exception:
            pass
            
        # Clean up container if local
        if cfg["type"] == "docker":
            docker_orchestrator.stop_and_remove_container(db_key)

if __name__ == "__main__":
    if len(sys.argv) > 1:
        db_to_test = sys.argv[1]
        run_integration_test(db_to_test)
    else:
        # Default test FalkorDB since it starts extremely fast
        print("No database specified. Testing FalkorDB by default.")
        if docker_orchestrator.is_docker_running():
            run_integration_test("falkordb")
        else:
            print("Docker daemon not running. Cannot run local integration tests.")
