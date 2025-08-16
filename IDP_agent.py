import pika
import json
import requests
import sys

connection = pika.BlockingConnection(pika.ConnectionParameters('localhost'))
channel = connection.channel()
channel.queue_declare(queue='unstructured_documents')
channel.queue_declare(queue='application_submitted')

def extract_structured_data(file_content):
    prompt = """
    You are an expert at extracting structured information from insurance application forms.
    Extract the following key-value pairs from the document below and format them as a JSON object.
    
    Keys to extract:
    - customerInfo: Object with firstName, lastName, dob, and address.
    - vehicleInfo: Object with vin, year, make, and model.
    - coverage: Object with liability and collision (should be boolean true/false).

    Return only the JSON object, without any additional text or formatting.
    
    Document:
    {text}
    """
    
    payload = {
        "model": "llama3.2:latest",
        "prompt": prompt.format(text=file_content),
        "stream": False
    }

    try:
        response = requests.post("http://localhost:11434/api/generate", json=payload)
        response_json = response.json()
        
        extracted_content = response_json['response'].strip()
        
        # Some models may generate a bit of prose before the JSON, so we look for the start
        json_start = extracted_content.find('{')
        if json_start != -1:
            extracted_content = extracted_content[json_start:]
            structured_data = json.loads(extracted_content)
            print("[IDP Agent] Data extraction successful.")
            return structured_data
        
        print("[IDP Agent] Error: LLM output was not a valid JSON object.")
        print(f"LLM output: {extracted_content}")
        return None
        
    except requests.exceptions.ConnectionError:
        print("[IDP Agent] Error: Ollama server is not running or is unreachable.")
        #sys.exit(1)
    except json.JSONDecodeError:
        print("[IDP Agent] Error: LLM output was not a valid JSON object.")
        print(f"LLM output: {extracted_content}")
        return None
    except Exception as e:
        print(f"[IDP Agent] An unexpected error occurred: {e}")
        return None

def handle_file_message(ch, method, properties, body):
    print("[IDP Agent] Callback triggered. Message received!")
    payload = json.loads(body)
    file_path = payload['filePath']
    transaction_id = payload['transactionId']
    
    try:
        with open(file_path, 'r') as f:
            file_content = f.read()
    except FileNotFoundError:
        print(f"[IDP Agent] Error: File not found at {file_path}")
        ch.basic_ack(delivery_tag=method.delivery_tag)
        return
    
    structured_data = extract_structured_data(file_content)
    
    if structured_data:
        message_payload = {
            "applicationId": transaction_id,
            "applicationData": structured_data
        }
        channel.basic_publish(exchange='', routing_key='application_submitted', body=json.dumps(message_payload))
        print(f"[IDP Agent] Published structured data to 'application_submitted'.")
    else:
        print("[IDP Agent] Failed to extract data. Not publishing to next queue.")

    ch.basic_ack(delivery_tag=method.delivery_tag)

print("[IDP Agent] Waiting for documents to process.")
channel.basic_consume(queue='unstructured_documents', on_message_callback=handle_file_message, auto_ack=False)
channel.start_consuming()