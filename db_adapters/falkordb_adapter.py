from falkordb import FalkorDB
from db_adapters.base_adapter import BaseAdapter
from urllib.parse import urlparse

class FalkorDBAdapter(BaseAdapter):
    def __init__(self, config):
        super().__init__(config)
        self.client = None
        self.g = None

    def connect(self):
        uri = self.config["uri"]
        # Parse connection URI (e.g. redis://localhost:7689)
        parsed = urlparse(uri)
        host = parsed.hostname or "localhost"
        port = parsed.port or 6379
        
        self.client = FalkorDB(host=host, port=port)
        self.g = self.client.select_graph("cit_graph")

    def close(self):
        if self.client:
            # FalkorDB client doesn't need explicit close, but we can set to None
            self.client = None
            self.g = None

    def clear_db(self):
        try:
            self.g.delete()
        except Exception:
            pass
        # Re-initialize the graph object
        self.g = self.client.select_graph("cit_graph")

    def create_indexes(self):
        try:
            self.g.query("CREATE INDEX FOR (p:Paper) ON (p.id)")
        except Exception as e:
            print(f"FalkorDB ID index warning: {e}")
        try:
            self.g.query("CREATE INDEX FOR (p:Paper) ON (p.year)")
        except Exception as e:
            print(f"FalkorDB Year index warning: {e}")

    def load_nodes(self, batch):
        query = "UNWIND $batch AS row CREATE (:Paper {id: row.id, year: row.year})"
        self.g.query(query, {'batch': batch})

    def load_relationships(self, batch):
        query = """
        UNWIND $batch AS row
        MATCH (a:Paper {id: row.from_id}), (b:Paper {id: row.to_id})
        CREATE (a)-[:CITES]->(b)
        """
        self.g.query(query, {'batch': batch})

    def point_lookup(self, node_id):
        query = "MATCH (p:Paper {id: $id}) RETURN p.id"
        result = self.g.query(query, {'id': node_id})
        return result.result_set[0][0] if result.result_set else None

    def indexed_lookup(self, year):
        query = "MATCH (p:Paper {year: $year}) RETURN p.id LIMIT 10"
        result = self.g.query(query, {'year': year})
        return [row[0] for row in result.result_set]

    def traversal_1_hop(self, node_id):
        query = "MATCH (p:Paper {id: $id})-[:CITES]->(m) RETURN m.id"
        result = self.g.query(query, {'id': node_id})
        return [row[0] for row in result.result_set]

    def traversal_2_hop(self, node_id):
        query = "MATCH (p:Paper {id: $id})-[:CITES]->()-[:CITES]->(m) RETURN m.id"
        result = self.g.query(query, {'id': node_id})
        return [row[0] for row in result.result_set]

    def traversal_3_hop(self, node_id):
        query = "MATCH (p:Paper {id: $id})-[:CITES]->()-[:CITES]->()-[:CITES]->(m) RETURN m.id"
        result = self.g.query(query, {'id': node_id})
        return [row[0] for row in result.result_set]

    def aggregate_citations(self):
        query = """
        MATCH (p:Paper)<-[r:CITES]-()
        RETURN p.id, count(r) AS citations
        ORDER BY citations DESC
        LIMIT 10
        """
        result = self.g.query(query)
        return [{"id": row[0], "citations": row[1]} for row in result.result_set]

    def create_paper_node(self, node_id, year):
        query = "CREATE (:Paper {id: $id, year: $year})"
        self.g.query(query, {'id': node_id, 'year': year})
