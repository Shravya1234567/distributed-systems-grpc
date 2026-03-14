import grpc
from concurrent import futures
import threading
import time
from protofiles import load_balancer_pb2
from protofiles import load_balancer_pb2_grpc

class LoadBalancingService(load_balancer_pb2_grpc.LoadBalancingServicer):
    def __init__(self):
        self.server_list = {}
        self.lock = threading.Lock()
        self.rr_index = 0

    def register_server(self, request, context):
        with self.lock:
            self.server_list[request.server_id] = {"address": request.server_address, "cpu_usage": 0, "last_report_time": time.time()}
        return load_balancer_pb2.status(msg = "successfully registered")
    
    def report_load(self, request, context):
        with self.lock:
            if request.server_id not in self.server_list:
                return load_balancer_pb2.status(msg = "server not registered")
            print(f"Load reported from server {request.server_id} is {request.cpu_usage}")
            self.server_list[request.server_id]["cpu_usage"] = request.cpu_usage
            self.server_list[request.server_id]["last_report_time"] = time.time()
        return load_balancer_pb2.status(msg = "successfully reported")
    
    def get_server(self, request, context):
        with self.lock:
            self.server_list = {k:v for k,v in self.server_list.items() if time.time() - v["last_report_time"] <= 3}

            if len(self.server_list) == 0:
                return load_balancer_pb2.server_info(server_id = "", server_address = "")
            
            servers_list = list(self.server_list.items())

            if request.strategy == "pick_first":
                server_id, server_info = servers_list[0]
            elif request.strategy == "round_robin":
                server_id, server_info = servers_list[self.rr_index]
                self.rr_index = (self.rr_index + 1) % len(servers_list)
            else:
                server_id, server_info = min(servers_list, key = lambda x: x[1]["cpu_usage"])

        return load_balancer_pb2.server_info(server_id = server_id, server_address = server_info["address"])
    
if __name__ == "__main__":
    server = grpc.server(futures.ThreadPoolExecutor(max_workers = 10))
    load_balancer_pb2_grpc.add_LoadBalancingServicer_to_server(LoadBalancingService(), server)
    server.add_insecure_port("[::]:50051")
    server.start()
    print("Server started at port 50051")
    server.wait_for_termination()