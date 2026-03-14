import grpc
from concurrent import futures
import json
import time
from protofiles import payment_pb2
from protofiles import payment_pb2_grpc
from utils.logging_interceptor import get_logging_interceptor
import bcrypt
from uuid import uuid4
import os

SERVER_CERT = "certs/server.crt"
SERVER_KEY = "certs/server.key"
CA_CERT = "certs/ca.crt"
CLIENT_CERT = "certs/client.crt"
CLIENT_KEY = "certs/client.key"

IDEMPOTENCY_FILE = "gateway_txns/gateway_idempotency.json"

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

with open("gateway_users.json") as f:
    gateway_data = json.load(f)

users = gateway_data["users"]
bank_addresses = gateway_data["banks"]
tokens = {}

def load_idempotency_store():
    if os.path.exists(IDEMPOTENCY_FILE):
        with open(IDEMPOTENCY_FILE, "r") as f:
            return json.load(f)
    return {}

def save_idempotency_store(store):
    with open(IDEMPOTENCY_FILE, "w") as f:
        json.dump(store, f, indent=4)

idempotency_store = load_idempotency_store()

def verify_password(input_password, stored_hash):
    return bcrypt.checkpw(input_password.encode(), stored_hash.encode())

class AuthInterceptor(grpc.ServerInterceptor):
    def intercept_service(self, continuation, handler_call_details):
        method_name = handler_call_details.method
        if method_name not in ["/payment.PaymentGateway/Authenticate", "/payment.PaymentGateway/Process2PCPayment"]:
            metadata = dict(handler_call_details.invocation_metadata)
            token = metadata.get("token", None)
            if token not in tokens:
                return grpc.unary_unary_rpc_method_handler(lambda req, ctx: ctx.abort(grpc.StatusCode.UNAUTHENTICATED, "Invalid token"))
        return continuation(handler_call_details)


class PaymentGateway(payment_pb2_grpc.PaymentGatewayServicer):
    def Authenticate(self, request, context):
        username, password = request.username, request.password
        if username in users:
            stored = users[username]["password"]
            try:
                valid = verify_password(password, stored)
            except Exception as e:
                context.abort(grpc.StatusCode.INTERNAL, f"Password verification error: {str(e)}")
            if valid:
                token = f"{username}-{int(time.time())}"
                tokens[token] = username
                return payment_pb2.AuthResponse(success=True, message="Authenticated", token=token)
        return payment_pb2.AuthResponse(success=False, message="Invalid credentials", token="")

    def GetBalance(self, request, context):
        username = tokens.get(request.token)
        if not username:
            return payment_pb2.BalanceResponse(success=False, message="Unauthorized", balance=0)

        bank_name = request.bank_name
        if bank_name not in users[username]["banks"]:
            return payment_pb2.BalanceResponse(success=False, message="Bank account not found", balance=0)
        
        account_number = request.account_number

        credentials = grpc.ssl_channel_credentials(ca_cert, client_key, client_cert)
        try:
            with grpc.secure_channel(bank_addresses[bank_name], credentials) as channel:
                bank_stub = payment_pb2_grpc.BankStub(channel)
                response = bank_stub.GetBalance(payment_pb2.BankBalanceRequest(account_number=account_number), timeout=10)
                return response 
        except grpc.RpcError as e:
            return payment_pb2.BalanceResponse(success=False, message="Network error", balance=0)
    
    def TransferFunds(self, request, context):
        username = tokens.get(request.token)
        if not username:
            return payment_pb2.TransferResponse(success=False, message="Unauthorized")

        if (request.idempotency_key in idempotency_store and idempotency_store[request.idempotency_key].get("status") == "processed"):
            stored = idempotency_store[request.idempotency_key]["response"]
            return payment_pb2.TransferResponse(success=stored["success"], message=stored["message"])

        sender_bank = request.sender_bank
        recipient_bank = request.recipient_bank

        if sender_bank not in bank_addresses or recipient_bank not in bank_addresses:
            response = payment_pb2.TransferResponse(success=False, message="Invalid bank")
            idempotency_store[request.idempotency_key] = {"status": "processed", "response": {"success": response.success, "message": response.message}}
            save_idempotency_store(idempotency_store)
            return response

        if sender_bank not in users[username]["banks"]:
            response = payment_pb2.TransferResponse(success=False, message="Sender account not found")
            idempotency_store[request.idempotency_key] = {"status": "processed", "response": {"success": response.success, "message": response.message}}
            save_idempotency_store(idempotency_store)
            return response

        sender_account = request.sender_account
        recipient_account = request.recipient_account
        amount = request.amount

        credentials = grpc.ssl_channel_credentials(ca_cert, client_key, client_cert)

        if sender_bank == recipient_bank:
            try:
                with grpc.secure_channel(bank_addresses[sender_bank], credentials) as channel:
                    bank_stub = payment_pb2_grpc.BankStub(channel)
                    response = bank_stub.Transfer(payment_pb2.BankTransferRequest(
                        sender_account=sender_account,
                        recipient_account=recipient_account,
                        recipient_bank=recipient_bank,
                        amount=amount,
                        transaction_id=request.idempotency_key
                    ), timeout=10)
            except grpc.RpcError as e:
                response = payment_pb2.TransferResponse(success=False, message="Network error")
                idempotency_store[request.idempotency_key] = {
                    "status": "failed",
                    "response": {"success": response.success, "message": response.message}
                }
                save_idempotency_store(idempotency_store)
                return response

            idempotency_store[request.idempotency_key] = {
                "status": "processed",
                "response": {"success": response.success, "message": response.message}
            }
            save_idempotency_store(idempotency_store)
            return response
        else:
            try:
                process_2pc_request = payment_pb2.Process2PCPaymentRequest(
                    sender_bank=sender_bank,
                    recipient_bank=recipient_bank,
                    sender_account=sender_account,
                    recipient_account=recipient_account,
                    amount=amount,
                    transaction_id=request.idempotency_key,
                    token = request.token
                )
                response = self.Process2PCPayment(process_2pc_request, context)
                if response.message == "Network error":
                    idempotency_store[request.idempotency_key] = {
                        "status": "failed",
                        "response": {"success": response.success, "message": response.message}
                    }
                    save_idempotency_store(idempotency_store)
                    return response
            except grpc.RpcError as e:
                response = payment_pb2.TransferResponse(success=False, message="Network error")
                idempotency_store[request.idempotency_key] = {
                    "status": "failed",
                    "response": {"success": response.success, "message": response.message}
                }
                save_idempotency_store(idempotency_store)
                return response
            
            idempotency_store[request.idempotency_key] = {
                "status": "processed",
                "response": {"success": response.success, "message": response.message}
            }
            save_idempotency_store(idempotency_store)
            return response

    def Process2PCPayment(self, request, context):
        transaction_id = request.transaction_id
        sender_bank = request.sender_bank
        recipient_bank = request.recipient_bank
        sender_account = request.sender_account
        recipient_account = request.recipient_account
        amount = request.amount


        timeout = 10

        prepare_sender = self.send_prepare(sender_bank, sender_account, amount, transaction_id, "debit", timeout)
        prepare_recipient = self.send_prepare(recipient_bank, recipient_account, amount, transaction_id, "credit", timeout)

        if not (prepare_sender.ready and prepare_recipient.ready):
            self.send_abort(sender_bank, transaction_id)
            self.send_abort(recipient_bank, transaction_id)
            if not prepare_sender.ready:
                response = payment_pb2.Process2PCPaymentResponse(success=False, message=prepare_sender.message)
            else:
                response = payment_pb2.Process2PCPaymentResponse(success=False, message=prepare_recipient.message)
            return response

        commit_sender = self.send_commit(sender_bank, transaction_id)
        commit_recipient = self.send_commit(recipient_bank, transaction_id)

        if commit_sender.success and commit_recipient.success:
            response = payment_pb2.Process2PCPaymentResponse(success=True, message="2PC Transaction committed successfully")
        else:
            self.send_abort(sender_bank, transaction_id)
            self.send_abort(recipient_bank, transaction_id)
            response = payment_pb2.Process2PCPaymentResponse(success=False, message="Network error")
        return response

    def send_prepare(self, bank, account, amount, transaction_id, operation, timeout):
        credentials = grpc.ssl_channel_credentials(ca_cert, client_key, client_cert)
        with grpc.secure_channel(bank_addresses[bank], credentials) as channel:
            bank_stub = payment_pb2_grpc.BankStub(channel)
            try:
                response = bank_stub.PreparePayment(
                    payment_pb2.PreparePaymentRequest(
                        account_number=account,
                        amount=amount,
                        transaction_id=transaction_id,
                        operation= operation
                    ),
                    timeout=timeout
                )
                return response
            except grpc.RpcError as e:
                return payment_pb2.PreparePaymentResponse(ready=False, message = "Network error")

    def send_commit(self, bank, transaction_id):
        credentials = grpc.ssl_channel_credentials(ca_cert, client_key, client_cert)
        with grpc.secure_channel(bank_addresses[bank], credentials) as channel:
            bank_stub = payment_pb2_grpc.BankStub(channel)
            try:
                response = bank_stub.CommitPayment(
                    payment_pb2.CommitPaymentRequest(transaction_id=transaction_id)
                )
                return response
            except grpc.RpcError as e:
                return payment_pb2.CommitPaymentResponse(success=False, message="Network error")

    def send_abort(self, bank, transaction_id):
        credentials = grpc.ssl_channel_credentials(ca_cert, client_key, client_cert)
        with grpc.secure_channel(bank_addresses[bank], credentials) as channel:
            bank_stub = payment_pb2_grpc.BankStub(channel)
            try:
                response = bank_stub.AbortPayment(
                    payment_pb2.AbortPaymentRequest(transaction_id=transaction_id)
                )
                return response
            except grpc.RpcError as e:
                return payment_pb2.AbortPaymentResponse(success=False, message=str(e))

def serve():
    server = grpc.server(futures.ThreadPoolExecutor(max_workers=10),
                         interceptors=[AuthInterceptor(), get_logging_interceptor()])

    credentials = grpc.ssl_server_credentials([(server_key, server_cert)], root_certificates=ca_cert, require_client_auth=True)
    payment_pb2_grpc.add_PaymentGatewayServicer_to_server(PaymentGateway(), server)
    
    server.add_secure_port("[::]:50051", credentials)
    server.start()
    print("Payment Gateway (Secure) started on port 50051...")
    server.wait_for_termination()

if __name__ == "__main__":
    serve()