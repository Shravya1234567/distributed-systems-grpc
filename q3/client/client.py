import grpc
from protofiles import payment_pb2
from protofiles import payment_pb2_grpc
import uuid
import threading
import time
import json
import os


def load_offline_queue(file_name):
    if os.path.exists(file_name):
        with open(file_name, "r") as f:
            return json.load(f)
    return []

def save_offline_queue(queue, file_name):
    with open(file_name,"w") as f:
        json.dump(queue, f, indent=4)

def add_to_offline_queue(payment_request, file_name):
    queue = load_offline_queue(file_name)
    queue.append(payment_request)
    save_offline_queue(queue, file_name)

def retry_offline_payments(stub, credentials, file_name, token):
    while True:
        time.sleep(30)
        queue = load_offline_queue(file_name)
        if not queue:
            continue
        print("Retrying offline payments...")
        for req in queue[:]:
            transfer_req = payment_pb2.TransferRequest(
                sender_account=req["sender_account"],
                sender_bank=req["sender_bank"],
                recipient_account=req["recipient_account"],
                recipient_bank=req["recipient_bank"],
                amount=req["amount"],
                token=token,
                idempotency_key=req["idempotency_key"]
            )
            try:
                response = stub.TransferFunds(transfer_req, metadata=[("token", token)], timeout=10)
                if response.success:
                    print(f"Offline payment {req['idempotency_key']} processed successfully.")
                    queue.remove(req)
                    save_offline_queue(queue, file_name)
                elif not response.message == "Network error":
                    print(f"Offline payment {req['idempotency_key']} failed: {response.message}")
                    queue.remove(req)
                    save_offline_queue(queue, file_name)
                else:
                    print(f"Network error during offline payment {req['idempotency_key']}, retrying later.")
            except grpc.RpcError as e:
                # print(str(e))
                print(f"Network error during offline payment {req['idempotency_key']}, retrying later.")

def load_client_credentials():
    with open("certs/ca.crt", "rb") as f:
        root_cert = f.read()
    with open("certs/client.crt", "rb") as f:
        client_cert = f.read()
    with open("certs/client.key", "rb") as f:
        client_key = f.read()
    credentials = grpc.ssl_channel_credentials(root_cert, client_key, client_cert)
    return credentials

def run():
    credentials = load_client_credentials()
    channel = grpc.secure_channel("localhost:50051", credentials)
    stub = payment_pb2_grpc.PaymentGatewayStub(channel)

    username = input("Username: ")
    password = input("Password: ")

    auth_response = stub.Authenticate(payment_pb2.AuthRequest(username=username, password=password))
    
    if not auth_response.success:
        print("Authentication failed:", auth_response.message)
        return

    token = auth_response.token
    print("Authenticated successfully!")

    file_name = "client_queues/offline_queue_{username}.json".format(username=username)

    threading.Thread(target=retry_offline_payments, args=(stub, credentials, file_name, token), daemon=True).start()

    while True:
        print("\n1. Check Balance\n2. Transfer Funds\n3. Exit")
        choice = input("Choose an option: ")

        if choice == "1":
            bank_name = input("Enter Bank Name: ")
            account_number = input("Enter Account Number: ")
            try:
                balance_response = stub.GetBalance(payment_pb2.BalanceRequest(
                    account_number=account_number,
                    bank_name=bank_name,
                    token=token
                    ),
                metadata=[("token", token)], timeout=10)
            except grpc.RpcError as e:
                print("Network error while checking balance.")
                continue

            print(f"Balance at {bank_name}: {balance_response.balance}")

        elif choice == "2":
            sender_bank = input("Your Bank: ")
            sender_account = input("Your Account Number: ")
            recipient_bank = input("Recipient's Bank: ")
            recipient_account = input("Recipient's Account Number: ")
            amount = float(input("Amount: "))

            idempotency_key = str(uuid.uuid4())

            transfer_req = payment_pb2.TransferRequest(
                sender_account=sender_account,
                sender_bank=sender_bank,
                recipient_account=recipient_account,
                recipient_bank=recipient_bank,
                amount=amount,
                idempotency_key=idempotency_key,
                token=token
            )
            try:
                timeout = 10
                transfer_response = stub.TransferFunds(transfer_req, metadata=[("token", token)], timeout=timeout)
                print(transfer_response.message)
                if transfer_response.message == "Network error":
                    add_to_offline_queue({
                        "sender_account": sender_account,
                        "sender_bank": sender_bank,
                        "recipient_account": recipient_account,
                        "recipient_bank": recipient_bank,
                        "amount": amount,
                        "token": token,
                        "idempotency_key": idempotency_key
                    }, file_name)
            except grpc.RpcError as e:
                print("Network error during transfer, queuing for retry.")
                add_to_offline_queue({
                    "sender_account": sender_account,
                    "sender_bank": sender_bank,
                    "recipient_account": recipient_account,
                    "recipient_bank": recipient_bank,
                    "amount": amount,
                    "token": token,
                    "idempotency_key": idempotency_key
                }, file_name)

        elif choice == "3":
            break

if __name__ == "__main__":
    run()
