from neo4j import GraphDatabase
from db_adapters.base_adapter import BaseAdapter
import time

class Neo4jAdapter(BaseAdapter):
    def __init__(self, config, db_type):
        super().__init__(config)
        self.db_type = db_type  # 'neo4j', 'cognodb', 'memgraph', 'arcadedb'
        self.driver = None

    def connect(self):
        uri = self.config["uri"]
        user = self.config["user"]
        password = self.config["password"]
        
        # If there's no auth (like Memgraph by default), we can connect with None or empty
        if not user and not password:
            self.driver = GraphDatabase.driver(uri)
        else:
            self.driver = GraphDatabase.driver(uri, auth=(user, password))
            
        # Verify connectivity
        self.driver.verify_connectivity()

    def close(self):
        if self.driver:
            self.driver.close()

    def clear_db(self):
        with self.driver.session() as session:
            # Drop indexes first if needed, or just delete data
            # To be simple and fast, we delete all nodes and relationships
            session.run("MATCH (n) DETACH DELETE n")

    def create_indexes(self):
        with self.driver.session() as session:
            if self.db_type in ["neo4j", "cognodb"]:
                try:
                    session.run("CREATE INDEX paper_id_idx FOR (p:Paper) ON (p.id)")
                except Exception as e:
                    print(f"Index ID creation warning: {e}")
                try:
                    session.run("CREATE INDEX paper_year_idx FOR (p:Paper) ON (p.year)")
                except Exception as e:
                    print(f"Index Year creation warning: {e}")
                
                # Await indexes to be online
                try:
                    session.run("CALL db.awaitIndexes()")
                except Exception:
                    pass  # If not supported, proceed
            elif self.db_type == "memgraph":
                try:
                    session.run("CREATE INDEX ON :Paper(id)")
                except Exception as e:
                    print(f"Memgraph index ID creation warning: {e}")
                try:
                    session.run("CREATE INDEX ON :Paper(year)")
                except Exception as e:
                    print(f"Memgraph index Year creation warning: {e}")
            elif self.db_type == "arcadedb":
                try:
                    session.run("CREATE INDEX ON Paper(id) UNIQUE")
                except Exception as e:
                    print(f"ArcadeDB index ID creation warning: {e}")
                try:
                    session.run("CREATE INDEX ON Paper(year) NOTUNIQUE")
                except Exception as e:
                    print(f"ArcadeDB index Year creation warning: {e}")
                time.sleep(2)  # Give ArcadeDB a moment to apply schema changes

    def load_nodes(self, batch):
        with self.driver.session() as session:
            query = "UNWIND $batch AS row CREATE (:Paper {id: row.id, year: row.year})"
            session.run(query, batch=batch)

    def load_relationships(self, batch):
        with self.driver.session() as session:
            query = """
            UNWIND $batch AS row
            MATCH (a:Paper {id: row.from_id}), (b:Paper {id: row.to_id})
            CREATE (a)-[:CITES]->(b)
            """
            session.run(query, batch=batch)

    def point_lookup(self, node_id):
        with self.driver.session() as session:
            query = "MATCH (p:Paper {id: $id}) RETURN p.id AS id"
            result = session.run(query, id=node_id)
            record = result.single()
            return record["id"] if record else None

    def indexed_lookup(self, year):
        with self.driver.session() as session:
            query = "MATCH (p:Paper {year: $year}) RETURN p.id AS id LIMIT 10"
            result = session.run(query, year=year)
            return [record["id"] for record in result]

    def traversal_1_hop(self, node_id):
        with self.driver.session() as session:
            query = "MATCH (p:Paper {id: $id})-[:CITES]->(m) RETURN m.id AS id"
            result = session.run(query, id=node_id)
            return [record["id"] for record in result]

    def traversal_2_hop(self, node_id):
        with self.driver.session() as session:
            query = "MATCH (p:Paper {id: $id})-[:CITES]->()-[:CITES]->(m) RETURN m.id AS id"
            result = session.run(query, id=node_id)
            return [record["id"] for record in result]

    def traversal_3_hop(self, node_id):
        with self.driver.session() as session:
            query = "MATCH (p:Paper {id: $id})-[:CITES]->()-[:CITES]->()-[:CITES]->(m) RETURN m.id AS id"
            result = session.run(query, id=node_id)
            return [record["id"] for record in result]

    def aggregate_citations(self):
        with self.driver.session() as session:
            # Query the papers that are cited the most
            query = """
            MATCH (p:Paper)<-[r:CITES]-()
            RETURN p.id AS id, count(r) AS citations
            ORDER BY citations DESC
            LIMIT 10
            """
            result = session.run(query)
            return [{"id": record["id"], "citations": record["citations"]} for record in result]

    def create_paper_node(self, node_id, year):
        with self.driver.session() as session:
            query = "CREATE (:Paper {id: $id, year: $year})"
            session.run(query, id=node_id, year=year)
