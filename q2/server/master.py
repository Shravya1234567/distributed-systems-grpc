import os
import socket
import subprocess
import argparse
import time
import grpc
from protofiles import mapreduce_pb2
from protofiles import mapreduce_pb2_grpc

CHUNK_SIZE_MB = 5

class Master:
    def __init__(self, input_dir, num_reduce, task_type="wordcount"):
        self.input_dir = input_dir
        self.num_reduce = num_reduce
        self.task_type = task_type
        self.mappers = []
        self.reducers = []

        input_splits = self.prepare_input_splits()

        print("Starting mapper workers...")

        mapper_processes = []
        for i, file_chunk in enumerate(input_splits):
            port = self.find_free_port()
            self.mappers.append((file_chunk, port))
            p = subprocess.Popen(["python3", "-m", "server.worker", "mapper", str(port), str(self.num_reduce), self.task_type])
            mapper_processes.append(p)

        time.sleep(2)

        for file_chunk, port in self.mappers:
            with grpc.insecure_channel(f'localhost:{port}') as channel:
                stub = mapreduce_pb2_grpc.WorkerServiceStub(channel)
                response = stub.MapTask(mapreduce_pb2.MapRequest(input_file=file_chunk))
                print(response.message)

        for p in mapper_processes:
            p.wait()

        print("All mappers finished. Starting reducer workers...")

        reducer_processes = []
        for i in range(self.num_reduce):
            port = self.find_free_port()
            self.reducers.append((i, port))
            p = subprocess.Popen(["python3","-m", "server.worker", "reducer", str(port), str(self.num_reduce), self.task_type])
            reducer_processes.append(p)

        time.sleep(2)

        for reducer_id, port in self.reducers:
            with grpc.insecure_channel(f'localhost:{port}') as channel:
                stub = mapreduce_pb2_grpc.WorkerServiceStub(channel)
                response = stub.ReduceTask(mapreduce_pb2.ReduceRequest(reducer_id=reducer_id))
                print(response.message)

        for p in reducer_processes:
            p.wait()

        print("All reducers finished.")

    def prepare_input_splits(self):
        input_splits = []
        
        for filename in os.listdir(self.input_dir):
            filepath = os.path.join(self.input_dir, filename)
            if os.path.isfile(filepath):
                file_size = os.path.getsize(filepath) / (1024 * 1024)

                if file_size > CHUNK_SIZE_MB:
                    with open(filepath, "r") as f:
                        chunk_id = 0
                        leftover = ""
                        
                        while True:
                            f.seek(chunk_id * CHUNK_SIZE_MB * 1024 * 1024) 
                            chunk_data = f.read(CHUNK_SIZE_MB * 1024 * 1024)

                            if not chunk_data:
                                break

                            last_whitespace = max(chunk_data.rfind(" "), chunk_data.rfind("\n"))

                            if last_whitespace == -1:  
                                chunk_to_write = leftover + chunk_data
                                leftover = ""
                            else:
                                chunk_to_write = leftover + chunk_data[:last_whitespace]
                                leftover = chunk_data[last_whitespace + 1:]

                            chunk_filename = f"{filename}_chunk{chunk_id}.txt"
                            chunk_filepath = os.path.join(self.input_dir, chunk_filename)
                            
                            with open(chunk_filepath, "w") as chunk_file:
                                chunk_file.write(chunk_to_write)
                            
                            input_splits.append(chunk_filepath)
                            chunk_id += 1
                        
                        if leftover:
                            chunk_filename = f"{filename}_chunk{chunk_id}.txt"
                            chunk_filepath = os.path.join(self.input_dir, chunk_filename)
                            with open(chunk_filepath, "w") as chunk_file:
                                chunk_file.write(leftover)
                            input_splits.append(chunk_filepath)

                else:
                    input_splits.append(filepath)
        
        return input_splits


    def find_free_port(self):
        with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
            s.bind(("", 0))
            s.listen(1)
            return s.getsockname()[1]

if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("input_dir", help="Directory containing input files")
    parser.add_argument("num_reduce", type=int, help="Number of reduce workers")
    parser.add_argument("--task-type", choices=["wordcount", "invertedindex"], default="wordcount",
                        help="Type of MapReduce job")
    args = parser.parse_args()

    master = Master(args.input_dir, args.num_reduce, args.task_type)
