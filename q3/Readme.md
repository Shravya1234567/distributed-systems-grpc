# Question 3

```
Q3
├── bank_txns
│   ├── contains transaction details of banks
├── certs
├── client
│   ├── client.py
├── client_queues
│   ├── contains clients offline queues
├── gateway_txns
│   ├── contains gateway's transaction details
├── protofiles
│   ├── payment_pb2_grpc.py
│   ├── payment_pb2.py
│   ├── payment.proto
├── server
│   ├── bank_server.py
│   ├── gateway.py
├── utils
│   ├── logging_interceptor.py
│   ├── register.py
├── bank_data.json
├── certs.sh
├── gateway_users.json
├── payment_logs.log
├── Report.pdf
├── Readme.md
```

To run the bank_server
```bash
python3 -m server.bank_server <bank_name> <port>
```
To run the gateway
```bash
python3 -m server.gateway
```
To run client
```bash
python3 -m client.client
```
To register a user run
```bash
python3 utils/register.py
```