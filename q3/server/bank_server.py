import grpc
from concurrent import futures
import json
from protofiles import payment_pb2
from protofiles import payment_pb2_grpc
from utils.logging_interceptor import get_logging_interceptor
import threading
import os
import time

gateway_address = "localhost:50051"

SERVER_CERT = "certs/server.crt"
SERVER_KEY = "certs/server.key"
CA_CERT = "certs/ca.crt"
CLIENT_CERT = "certs/client.crt"
CLIENT_KEY = "certs/client.key"

BANK_DATA_FILE = "bank_data.json"

with open(SERVER_CERT, "rb") as f:
    server_cert = f.read()
with open(SERVER_KEY, "rb") as f:
    server_key = f.read()
with open(CA_CERT, "rb") as f:
    ca_cert = f.read()
with open(CLIENT_CERT, "rb") as f:
    client_cert = f.read()
with open(CLIENT_KEY, "rb") as f:
    client_key = f.read()

with open("bank_data.json") as f:
    bank_data = json.load(f)

bank_data_lock = threading.RLock()

def load_json(filename):
    if os.path.exists(filename):
        with open(filename, "r") as f:
            return json.load(f)
    return {}

def save_json(filename, data):
    with open(filename, "w") as f:
        json.dump(data, f, indent=4)

def load_bank_data():
    with bank_data_lock:
        return load_json(BANK_DATA_FILE)

def save_bank_data():
    with bank_data_lock:
        save_json(BANK_DATA_FILE, bank_data)


class BankService(payment_pb2_grpc.BankServicer):
    def __init__(self, bank_name):
        self.bank_name = bank_name
        self.accounts = load_bank_data().get(bank_name, {}).get("accounts", {})
        self.idempotency_file = f"bank_txns/idempotency_{bank_name}.json"
        self.idempotency_data = load_json(self.idempotency_file)
        self.pending_transactions = {}
        self.committed_transactions = {}
    
    def save_idempotency_data(self):
        save_json(self.idempotency_file, self.idempotency_data)

    def is_transaction_processed(self, transaction_id):
        return self.idempotency_data.get(transaction_id, {}).get("processed", False)
    
    def mark_transaction_processed(self, transaction_id, response):
        self.idempotency_data[transaction_id] = {
            "processed": True,
            "response": {
                "success": response.success,
                "message": response.message
            }
        }
        self.save_idempotency_data()

    def mark_transaction_unprocessed(self, transaction_id):
        if transaction_id in self.idempotency_data:
            self.idempotency_data[transaction_id]["processed"] = False
            self.save_idempotency_data()

    def GetBalance(self, request, context):
        print(f"Received GetBalance request for account {request.account_number}")
        account_number = request.account_number
        if account_number not in self.accounts:
            return payment_pb2.BalanceResponse(success=False, message="Account not found", balance=0)
        balance = self.accounts[account_number]["balance"]
        return payment_pb2.BalanceResponse(success=True, message="Success", balance=balance)

    def Transfer(self, request, context):
        print(f"Received Transfer request from {request.sender_account} to {request.recipient_account}")
        transaction_id = request.transaction_id
        sender_account = request.sender_account
        recipient_account = request.recipient_account
        recipient_bank = request.recipient_bank
        amount = request.amount

        if self.is_transaction_processed(transaction_id):
            saved_response = self.idempotency_data[transaction_id]["response"]
            return payment_pb2.BankTransferResponse(success=saved_response["success"], message=saved_response["message"])

        with bank_data_lock:
            global bank_data
            bank_data = load_bank_data()

            if sender_account not in self.accounts:
                response = payment_pb2.BankTransferResponse(success=False, message="Sender account not found")
                self.mark_transaction_processed(transaction_id, response)
                return response

            if self.accounts[sender_account]["balance"] < amount:
                response = payment_pb2.BankTransferResponse(success=False, message="Insufficient funds")
                self.mark_transaction_processed(transaction_id, response)
                return response

            if recipient_bank == self.bank_name:
                if recipient_account in self.accounts:
                    self.accounts[sender_account]["balance"] -= amount
                    self.accounts[recipient_account]["balance"] += amount
                    bank_data[self.bank_name]["accounts"] = self.accounts
                    save_bank_data()
                    response = payment_pb2.BankTransferResponse(success=True, message="Transfer successful")
                    self.mark_transaction_processed(transaction_id, response)
                    return response
                else:
                    response = payment_pb2.BankTransferResponse(success=False, message="Recipient account not found")
                    self.mark_transaction_processed(transaction_id, response)
                    return response

        response = payment_pb2.BankTransferResponse(success=False, message="Use 2PC for inter-bank transfers")
        self.mark_transaction_processed(transaction_id, response)
        return response

    def PreparePayment(self, request, context):
        print(f"Received PreparePayment for account {request.account_number}, amount {request.amount}, transaction {request.transaction_id}, operation {request.operation}")
        account_number = request.account_number
        amount = request.amount
        operation = request.operation
        transaction_id = request.transaction_id

        if account_number not in self.accounts:
            response = payment_pb2.PreparePaymentResponse(ready=False, message="Account not found")
            self.mark_transaction_processed(transaction_id, response)
            return response

        original_balance = self.accounts[account_number]["balance"]

        if operation == "debit":
            if original_balance < amount:
                response = payment_pb2.PreparePaymentResponse(ready=False, message="Insufficient funds")
                self.mark_transaction_processed(transaction_id, response)
                return response
        

        self.pending_transactions[request.transaction_id] = {
            "account_number": account_number,
            "amount": amount,
            "operation": operation,
            "original_balance": original_balance
        }

        return payment_pb2.PreparePaymentResponse(ready=True, message="Ready")


    def CommitPayment(self, request, context):
        print(f"Received CommitPayment for transaction {request.transaction_id}")

        if self.is_transaction_processed(request.transaction_id):
            saved_response = self.idempotency_data[request.transaction_id]["response"]
            if request.transaction_id in self.pending_transactions:
                self.pending_transactions.pop(request.transaction_id)
            return payment_pb2.CommitPaymentResponse(success=saved_response["success"], message=saved_response["message"])

        if request.transaction_id not in self.pending_transactions:
            response = payment_pb2.CommitPaymentResponse(success=False, message="Transaction not found")
            self.mark_transaction_processed(request.transaction_id, response)
            return response

        txn = self.pending_transactions.pop(request.transaction_id)
        account_number = txn["account_number"]
        amount = txn["amount"]
        operation = txn["operation"]

        with bank_data_lock:
            global bank_data
            bank_data = load_bank_data()
            self.accounts = bank_data[self.bank_name]["accounts"]

            if operation == "credit":
                self.accounts[account_number]["balance"] += amount
            elif operation == "debit":
                self.accounts[account_number]["balance"] -= amount

            bank_data[self.bank_name]["accounts"] = self.accounts
            save_bank_data()

        response = payment_pb2.CommitPaymentResponse(success=True, message="Committed")
        self.mark_transaction_processed(request.transaction_id, response)
        self.committed_transactions[request.transaction_id] = txn
        # print("sleeping for 60 seconds")
        # time.sleep(60)
        return response

    def AbortPayment(self, request, context):
        print(f"Received AbortPayment for transaction {request.transaction_id}")

        txn = self.pending_transactions.pop(request.transaction_id, None)
        if not txn:
            txn = self.committed_transactions.pop(request.transaction_id, None)

        if txn:
            account_number = txn["account_number"]
            original_balance = txn["original_balance"]
            with bank_data_lock:
                global bank_data
                bank_data = load_bank_data()
                if self.accounts[account_number]["balance"] != original_balance:
                    print(f"Undoing changes: resetting balance for account {account_number} to {original_balance}")
                    self.accounts[account_number]["balance"] = original_balance
                bank_data[self.bank_name]["accounts"] = self.accounts
                save_bank_data()

        response = payment_pb2.AbortPaymentResponse(success=True, message="Aborted and changes undone")
        print("marked as unprocessed")
        self.mark_transaction_unprocessed(request.transaction_id)
        return response

def load_server_credentials():
    creds = grpc.ssl_server_credentials(
        [(server_key, server_cert)],
        root_certificates=ca_cert,
        require_client_auth=True
    )
    return creds

def serve(bank_name, port):
    server = grpc.server(futures.ThreadPoolExecutor(max_workers=10), interceptors=[get_logging_interceptor()])

    credentials = load_server_credentials()
    payment_pb2_grpc.add_BankServicer_to_server(BankService(bank_name), server)
    
    server.add_secure_port(f"[::]:{port}", credentials)
    
    server.start()
    print(f"{bank_name} Bank Server (Secure) started on port {port}...")
    server.wait_for_termination()

if __name__ == "__main__":
    import sys
    if len(sys.argv) != 3:
        print("Usage: python bank_server.py <BankName> <Port>")
        sys.exit(1)
    bank_name = sys.argv[1]
    port = sys.argv[2]
    serve(bank_name, port)