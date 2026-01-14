import requests
# This asks an external service what your current public IP is
public_ip = requests.get('https://api.ipify.org').text
print(f"Your Cluster's Public IP is: {public_ip}")