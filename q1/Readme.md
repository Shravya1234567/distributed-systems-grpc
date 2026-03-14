# Question 1

```
Q1
├── client
│   ├── client.py
├── protofiles
│   ├── load_balancer_pb2_grpc.py
│   ├── load_balancer_pb2.py
│   ├── load_balancer.proto
├── server
│   ├── backend_server.py
│   ├── load_balancer.py
├── Report.pdf
├── Readme.pdf
├── test_script.py
```
---

To simulate the system, run the following processes in order:

1. Run the LB server using the following command
```bash
python3 -m server.load_balancer
```
2. Now simulate backend_servers and clients
- To run backend_server
```bash
python3 -m server.backend_server <server_id> <port>
```
- To run client
```bash
python3 -m client.client --strategy <strategy> --n <N>
```