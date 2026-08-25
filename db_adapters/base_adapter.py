from abc import ABC, abstractmethod

class BaseAdapter(ABC):
    def __init__(self, config):
        """
        Initialize the database adapter.
        config: dict containing keys like uri, user, password, name, type, etc.
        """
        self.config = config

    @abstractmethod
    def connect(self):
        """Establishes connection to the database."""
        pass

    @abstractmethod
    def close(self):
        """Closes the connection to the database."""
        pass

    @abstractmethod
    def clear_db(self):
        """Clears all data from the database."""
        pass

    @abstractmethod
    def create_indexes(self):
        """Creates indexes on Paper(id) and Paper(year)."""
        pass

    @abstractmethod
    def load_nodes(self, batch):
        """Loads a batch of nodes. batch is a list of dicts: [{'id': str, 'year': int}, ...]"""
        pass

    @abstractmethod
    def load_relationships(self, batch):
        """Loads a batch of relationships. batch is a list of dicts: [{'from_id': str, 'to_id': str}, ...]"""
        pass

    @abstractmethod
    def point_lookup(self, node_id):
        """Performs a point lookup on a node by ID. Returns the node ID."""
        pass

    @abstractmethod
    def indexed_lookup(self, year):
        """Performs a lookup on nodes filtered by year (indexed). Returns count or list of IDs."""
        pass

    @abstractmethod
    def traversal_1_hop(self, node_id):
        """Performs a 1-hop traversal (outgoing edges). Returns list of target IDs."""
        pass

    @abstractmethod
    def traversal_2_hop(self, node_id):
        """Performs a 2-hop traversal (outgoing edges). Returns list of target IDs."""
        pass

    @abstractmethod
    def traversal_3_hop(self, node_id):
        """Performs a 3-hop traversal (outgoing edges). Returns list of target IDs."""
        pass

    @abstractmethod
    def aggregate_citations(self):
        """Runs a count/group-by query. Returns top 10 papers with most citations."""
        pass

    @abstractmethod
    def create_paper_node(self, node_id, year):
        """Creates a single paper node (for concurrent read/write mixes)."""
        pass
