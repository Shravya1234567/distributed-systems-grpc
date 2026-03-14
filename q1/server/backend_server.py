import grpc
import time
from concurrent import futures
import threading
from protofiles import load_balancer_pb2
from protofiles import load_balancer_pb2_grpc
import sys
import psutil
import os

def compute_primes(n):
    primes = []
    num = 2
    while len(primes) < n:
        if all(num % p != 0 for p in primes):
            primes.append(num)
        num += 1
    return len(primes)
    
def get_server_cpu_usage():
    process = psutil.Process(os.getpid())
    return process.cpu_percent(interval=1)

class backend_server_service(load_balancer_pb2_grpc.backend_serverServicer):
    def __init__(self, server_id):
        self.server_id = server_id
        self.lock = threading.Lock()
    
    def manage_client(self, request, context):
        with self.lock:
            print(f"Request received from client with load {request.n}")
            result = compute_primes(request.n)
        return load_balancer_pb2.status(msg = f"request processed, result = {result}")
    
def register(server_id, server_address):
    try:
        channel = grpc.insecure_channel("localhost:50051")
        stub = load_balancer_pb2_grpc.LoadBalancingStub(channel)
        status = stub.register_server(load_balancer_pb2.server_info(server_id = server_id, server_address = server_address))
        print(status.msg)
    except Exception as e:
        print("Load balancer server is down. Exiting...")
        sys.exit(1)

def report_load(server_id, servicer):
    channel = grpc.insecure_channel("localhost:50051")
    stub = load_balancer_pb2_grpc.LoadBalancingStub(channel)
    while True:
        current_load = get_server_cpu_usage()
        status = stub.report_load(load_balancer_pb2.load_info(server_id=server_id, cpu_usage=current_load))
        time.sleep(1) 

if __name__ == "__main__":
    
    if len(sys.argv) < 3:
        print("Usage: python backend_server.py <server_id> <server_port>")
        sys.exit(1)

    server_id = sys.argv[1]
    server_port = sys.argv[2]
    server_address = "localhost:" + server_port

    server = grpc.server(futures.ThreadPoolExecutor(max_workers = 5))

    servicer = backend_server_service(server_id)
    load_balancer_pb2_grpc.add_backend_serverServicer_to_server(servicer, server)
    server.add_insecure_port("[::]:" + server_port)
    server.start()
    print("Server started at port " + server_port)

    register(server_id, server_address)

    threading.Thread(target = report_load, args = (server_id, servicer), daemon = True).start()

    server.wait_for_termination()