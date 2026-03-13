import threading
import requests
import time
import random
import concurrent.futures

def send_request(idx):
    payload = f"Message-{idx}"
    start = time.time()
    try:
        response = requests.post("http://localhost:8080/process", data=payload, timeout=15)
        duration = time.time() - start
        
        expected = f"Processed: {payload.upper()}"
        
        if response.status_code == 200:
            resp_json = response.json()
            actual = resp_json.get('result')
            if actual == expected:
                print(f"Request {idx:3}: Expected '{expected}', got '{actual}' >> OK ({duration:.2f}s)")
                return idx, payload, actual, duration
            else:
                print(f"Request {idx:3}: MISMATCH! Expected '{expected}', got '{actual}'")
                return idx, payload, actual, duration
        else:
            actual = f"ERROR {response.status_code}"
            print(f"Request {idx:3}: MISMATCH! Expected '{expected}', got '{actual}'")
            return idx, payload, actual, duration
    except Exception as e:
        expected = f"PROCESSED: {payload.upper()}"
        actual = f"FAILED: {e}"
        print(f"Request {idx:3}: MISMATCH! Expected '{expected}', got '{actual}'")
        return idx, payload, actual, 0

if __name__ == "__main__":
    num_requests = 100
    print(f"Starting load test with {num_requests} concurrent requests...")
    
    start_total = time.time()
    results = []
    
    with concurrent.futures.ThreadPoolExecutor(max_workers=50) as executor:
        futures = [executor.submit(send_request, i) for i in range(num_requests)]
        for future in concurrent.futures.as_completed(futures):
            results.append(future.result())

    total_duration = time.time() - start_total
    print(f"\nLoad test complete in {total_duration:.2f}s")
    
    # Sort by index for summary count
    results.sort(key=lambda x: x[0])
    
    success_count = sum(1 for idx, req_payload, resp_result, duration in results 
                       if resp_result == f"PROCESSED: {req_payload.upper()}")
    
    print(f"\nSummary: {success_count}/{num_requests} successful matches.")
