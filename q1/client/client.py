import grpc
from protofiles import load_balancer_pb2
from protofiles import load_balancer_pb2_grpc
import sys
import argparse


class Client:
    def __init__(self, strategy, n):
        self.strategy = strategy
        self.n = n
    
    def get_server(self):
        try:
            channel = grpc.insecure_channel('localhost:50051')
            stub = load_balancer_pb2_grpc.LoadBalancingStub(channel)
            request = load_balancer_pb2.request(strategy=self.strategy)
            server_info = stub.get_server(request)
            return server_info
        except Exception as e:
            print("Load balancer server is down. Exiting...")
            sys.exit(1)

    
    def send_request(self, server_info):
        channel = grpc.insecure_channel(server_info.server_address)
        stub = load_balancer_pb2_grpc.backend_serverStub(channel)
        request = load_balancer_pb2.client_request(n=self.n)
        status = stub.manage_client(request)
        print(status.msg)
        return status
    
def main(strategy, n):
    client = Client(strategy, n)
    server_info = client.get_server()
    if server_info.server_id == "":
        print("No server available")
        sys.exit(1)
    print(f"Server ID: {server_info.server_id}, Server Address: {server_info.server_address}")
    client.send_request(server_info)

if __name__ == '__main__':
    parser = argparse.ArgumentParser()
    parser.add_argument("--strategy", type=str, choices=["pick_first", "round_robin", "least_load"], required=True)
    parser.add_argument("--n", type=int, required=True)
    args = parser.parse_args()

    main(args.strategy, args.n)