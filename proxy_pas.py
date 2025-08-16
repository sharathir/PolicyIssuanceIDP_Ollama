import pika
import json
from flask import Flask, request, jsonify

app = Flask(__name__)

policy_database = {}

@app.route('/api/policies/commit', methods=['POST'])
def commit_policy():
    data = request.json
    policy_id = data.get('policyId')
    
    if policy_id not in policy_database:
        policy_database[policy_id] = data
        return jsonify({"message": "Policy committed successfully", "policyId": policy_id}), 201
    else:
        return jsonify({"error": "Policy ID already exists"}), 409

def print_server_log(message):
    print(f"[PAS Server] {message}")

if __name__ == '__main__':
    print_server_log("Starting on http://127.0.0.1:8080")
    app.run(port=8080, debug=True, use_reloader=False)