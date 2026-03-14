import subprocess
import time
import random
import matplotlib.pyplot as plt
from collections import defaultdict

NUM_SERVERS = 10
NUM_CLIENTS_PER_STRATEGY = 100
STRATEGIES = ["least_load", "pick_first", "round_robin"]
N_RANGE = (1000, 15000)

def start_load_balancer():
    return subprocess.Popen(["python3","-m", "server.load_balancer"], stdout=subprocess.PIPE, stderr=subprocess.PIPE)

def start_server(server_id, port):
    return subprocess.Popen(["python3", "-m","server.backend_server", str(server_id), str(port)], stdout=subprocess.PIPE, stderr=subprocess.PIPE)

def run_client(strategy, n):
    start_time = time.time()
    
    process = subprocess.Popen(
        ["python3","-m", "client.client", "--strategy", strategy, "--n", str(n)],
        stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True
    )
    
    output, error = process.communicate()
    end_time = time.time()
    
    return end_time - start_time, output

def run_strategy(strategy):

    print("Starting Load Balancer...")
    lb_process = start_load_balancer()
    time.sleep(5)

    print("Starting Backend Servers...")
    server_processes = []
    ports = [50052 + i for i in range(NUM_SERVERS)]
    for i, port in enumerate(ports):
        server_processes.append(start_server(i, port))
    
    time.sleep(5)

    response_times = []
    load_distribution = defaultdict(int)

    for _ in range(NUM_CLIENTS_PER_STRATEGY):
        n = random.randint(*N_RANGE)
        response_time, output = run_client(strategy, n)
        response_times.append(response_time)

        for line in output.split("\n"):
            if "Server ID:" in line:
                server_id = line.split("Server ID:")[-1].strip().split(",")[0]
                load_distribution[server_id] += 1

    print("Stopping Load Balancer and Servers...")
    lb_process.terminate()
    for p in server_processes:
        p.terminate()

    total_requests = len(response_times)
    total_time = sum(response_times)
    throughput = total_requests / total_time if total_time > 0 else 0

    return response_times, throughput, load_distribution

def main():

    print("Running Strategy Tests...")

    all_response_times = {}
    all_throughputs = {}
    all_load_distributions = {}

    for strategy in STRATEGIES:
        print(f"\nTesting Strategy: {strategy}")
        response_times, throughput, load_distribution = run_strategy(strategy)

        all_response_times[strategy] = response_times
        all_throughputs[strategy] = throughput
        all_load_distributions[strategy] = load_distribution

        time.sleep(10)


    print("\n========== Performance Metrics for Each Strategy ==========")
    for strategy in STRATEGIES:
        times = all_response_times[strategy]
        if times:
            print(f"\nStrategy: {strategy}")
            print(f"  Min Response Time: {min(times):.4f} sec")
            print(f"  Max Response Time: {max(times):.4f} sec")
            print(f"  Avg Response Time: {sum(times) / len(times):.4f} sec")
            print(f"  Throughput: {all_throughputs[strategy]:.2f} requests/sec")

    print("\n========== Load Distribution for Each Strategy ==========")
    for strategy in STRATEGIES:
        print(f"\nStrategy: {strategy}")
        for server, count in sorted(all_load_distributions[strategy].items()):
            print(f"  Server {server}: {count} requests")

    print("\nGenerating Performance Graphs...")
    plt.figure(figsize=(12, 6))
    for strategy, times in all_response_times.items():
        plt.plot(times, label=strategy)
    plt.xlabel("Request Number")
    plt.ylabel("Response Time (s)")
    plt.title("Load Balancer Performance: Response Time Comparison")
    plt.legend()
    plt.show()

if __name__ == "__main__":
    main()