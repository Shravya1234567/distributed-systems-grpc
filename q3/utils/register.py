import json
import bcrypt
import os

gateway_users_file = "gateway_users.json"
bank_data_file = "bank_data.json"

def hash_password(password):
    return bcrypt.hashpw(password.encode(), bcrypt.gensalt()).decode()

def load_json(file):
    if os.path.exists(file):
        with open(file, "r") as f:
            return json.load(f)
    return {}

def save_json(file, data):
    with open(file, "w") as f:
        json.dump(data, f, indent=4)

def register_user():
    username = input("Enter username: ")
    password = input("Enter password: ")
    hashed_pw = hash_password(password)
    
    gateway_data = load_json(gateway_users_file)
    bank_data = load_json(bank_data_file)
    
    if username in gateway_data.get("users", {}):
        print("User already exists!")
        return
    
    gateway_data.setdefault("users", {})[username] = {"password": hashed_pw, "banks": []}
    
    while True:
        bank_name = input("Enter bank name (or 'done' to finish): ")
        if bank_name.lower() == "done":
            break
        
        account_number = input("Enter account number: ")
        balance = float(input("Enter initial balance: "))
        
        bank_data.setdefault(bank_name, {"accounts": {}})["accounts"][account_number] = {
            "username": username,
            "balance": balance
        }
        
        gateway_data["users"][username]["banks"].append(bank_name)
        
    save_json(gateway_users_file, gateway_data)
    save_json(bank_data_file, bank_data)
    
    print("User registered successfully!")

if __name__ == "__main__":
    register_user()
