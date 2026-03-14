import sys
import grpc
import time
import os
import hashlib
from protofiles import mapreduce_pb2
from protofiles import mapreduce_pb2_grpc
from concurrent import futures
import fcntl
import re

class WorkerServicer(mapreduce_pb2_grpc.WorkerServiceServicer):
    def __init__(self, worker_type, port, num_reducers, task_type="wordcount"):
        self.worker_type = worker_type
        self.port = port
        self.num_reducers = num_reducers
        self.task_type = task_type

    def extract_original_filename(self, chunk_filename):
        return re.sub(r'_chunk\d+\.txt$', '', chunk_filename)

    def MapTask(self, request, context):
        input_file = request.input_file
        doc_name = self.extract_original_filename(os.path.basename(input_file))
        word_data = {}

        with open(input_file, "r") as f:
            for line in f:
                for word in line.strip().split():
                    word = word.lower()
                    if self.task_type == "wordcount":
                        word_data[word] = word_data.get(word, 0) + 1
                    elif self.task_type == "invertedindex":
                        if word not in word_data:
                            word_data[word] = set()
                        word_data[word].add(doc_name)

        for word, data in word_data.items():
            reducer_index = self.get_partition(word)
            output_filename = f"map_files/map_output_{reducer_index}.txt"
            with open(output_filename, "a") as f:
                fcntl.flock(f, fcntl.LOCK_EX)
                if self.task_type == "wordcount":
                    f.write(f"{word} {data}\n")
                elif self.task_type == "invertedindex":
                    f.write(f"{word} {' '.join(data)}\n")
                fcntl.flock(f, fcntl.LOCK_UN)

        return mapreduce_pb2.MapResponse(message=f"Mapper on port {self.port} processed {input_file}")

    def ReduceTask(self, request, context):
        reduce_index = request.reducer_id
        output_file = f"reduce_files/reduce_output_{reduce_index}.txt"
        word_data = {}

        file = f"map_files/map_output_{reduce_index}.txt"
        with open(file, "r") as f:
            for line in f:
                parts = line.strip().split()
                word = parts[0]
                if self.task_type == "wordcount":
                    count = int(parts[1])
                    word_data[word] = word_data.get(word, 0) + count
                elif self.task_type == "invertedindex":
                    doc_list = parts[1:]
                    if word not in word_data:
                        word_data[word] = set()
                    word_data[word].update(doc_list)

        with open(output_file, "w") as f:
            for word, data in sorted(word_data.items()):
                if self.task_type == "wordcount":
                    f.write(f"{word} {data}\n")
                elif self.task_type == "invertedindex":
                    f.write(f"{word}: {', '.join(sorted(data))}\n")

        return mapreduce_pb2.ReduceResponse(message=f"Reducer on port {self.port} processed {output_file}")

    def get_partition(self, key):
        return int(hashlib.md5(key.encode()).hexdigest(), 16) % self.num_reducers

def run_worker(worker_type, port, num_reducers, task_type="wordcount"):
    server = grpc.server(futures.ThreadPoolExecutor(max_workers=4))
    worker_service = WorkerServicer(worker_type, port, num_reducers, task_type)
    mapreduce_pb2_grpc.add_WorkerServiceServicer_to_server(worker_service, server)
    server.add_insecure_port(f'[::]:{port}')
    server.start()
    print(f"{worker_type.capitalize()} Worker started on port {port}")

    try:
        server.wait_for_termination(timeout=10)
    except Exception:
        pass
    finally:
        server.stop(0)

if __name__ == "__main__":
    worker_type = sys.argv[1]
    port = int(sys.argv[2])
    num_reducers = int(sys.argv[3])
    task_type = sys.argv[4]

    run_worker(worker_type, port, num_reducers, task_type)