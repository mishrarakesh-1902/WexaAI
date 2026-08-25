import subprocess
import time
import socket
from config import DB_CONFIGS, CPU_LIMIT, MEMORY_LIMIT

def is_docker_running():
    """Checks if the Docker daemon is running."""
    try:
        result = subprocess.run(
            ["docker", "info"],
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
            check=True
        )
        return True
    except (subprocess.CalledProcessError, FileNotFoundError):
        return False

def wait_for_port(port, timeout=60):
    """Waits until a port on localhost is open."""
    start_time = time.time()
    while True:
        try:
            with socket.create_connection(("localhost", port), timeout=1):
                # Small extra buffer to let DB engine initialize after port opens
                time.sleep(3)
                return True
        except (socket.timeout, ConnectionRefusedError):
            if time.time() - start_time > timeout:
                return False
            time.sleep(1)

def run_container(db_key):
    """
    Spins up the Docker container for the specified database with resource limits.
    """
    cfg = DB_CONFIGS[db_key]
    if cfg["type"] == "cloud":
        print(f"{cfg['name']} is a cloud instance. No local container setup needed.")
        return True

    if not is_docker_running():
        print("ERROR: Docker daemon is not running!")
        print("Please ensure Docker Desktop is open and running on your system, then try again.")
        return False

    # Check if a container with the same name already exists and remove it
    print(f"Cleaning up any existing container named {cfg['container_name']}...")
    subprocess.run(["docker", "stop", cfg["container_name"]], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    subprocess.run(["docker", "rm", cfg["container_name"]], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)

    # Build the docker run command
    cmd = [
        "docker", "run", "-d",
        "--name", cfg["container_name"],
        f"--cpus={CPU_LIMIT}",
        f"-m={MEMORY_LIMIT}",
    ]

    # Add port mappings
    for host_port, container_port in cfg["ports"].items():
        cmd.extend(["-p", f"{host_port}:{container_port}"])

    # Add environment variables
    for k, v in cfg["env"].items():
        cmd.extend(["-e", f"{k}={v}"])

    # Add image name
    cmd.append(cfg["image"])

    print(f"Launching {cfg['name']} container with limits: CPU={CPU_LIMIT}, Memory={MEMORY_LIMIT}...")
    print(f"Command: {' '.join(cmd)}")
    
    try:
        subprocess.run(cmd, check=True)
    except subprocess.CalledProcessError as e:
        print(f"Failed to start container: {e}")
        return False

    # Wait for the main database port to be open
    primary_port = list(cfg["ports"].keys())[0]
    print(f"Waiting for {cfg['name']} to start on port {primary_port}...")
    if wait_for_port(primary_port):
        print(f"{cfg['name']} is ready.")
        # Give JVM databases (Neo4j, ArcadeDB) an extra moment to warm up internal services
        if db_key in ["neo4j", "arcadedb"]:
            time.sleep(5)
        return True
    else:
        print(f"Timeout waiting for {cfg['name']} to start on port {primary_port}.")
        return False

def stop_and_remove_container(db_key):
    """Stops and removes the container for the specified database."""
    cfg = DB_CONFIGS[db_key]
    if cfg["type"] == "cloud":
        return

    print(f"Stopping and removing container {cfg['container_name']}...")
    subprocess.run(["docker", "stop", cfg["container_name"]], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    subprocess.run(["docker", "rm", cfg["container_name"]], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    print(f"Container {cfg['container_name']} cleaned up.")

if __name__ == "__main__":
    # Test orchestrator
    if is_docker_running():
        print("Docker is running.")
        # Let's try to run falkordb as a test
        if run_container("falkordb"):
            stop_and_remove_container("falkordb")
    else:
        print("Docker is not running.")
