# Question 2

```
Q2
├── input_files
│   ├── contains input files for the task
├── map_files
│   ├── contains map output files
├── protofiles
│   ├── mapreduce_pb2_grpc.py
│   ├── mapreduce_pb2.py
│   ├── mapreduce.proto
├── reduce_files
│   ├── contains reduce output files
├── server
│   ├── master.py
│   ├── worker.py
├── Readme.md
├── Report.pdf
```

- To run this, keep you input files int input_files directory and run the follwing command

```bash
python3 -m server.master input_files <num_reduce> --task-type <task>
```

where <task> might be **wordcount** or **invertedindex**