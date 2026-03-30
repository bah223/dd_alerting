import json
import urllib.request

url = 'http://localhost:8000/test/notification'
headers = {
    'Content-Type': 'application/json',
    'X-Webhook-Token': 'dd-alerting-webhook-token-change-me'
}
payload = {'channel': 'telegram', 'message': 'test from assistant via venv python'}

data = json.dumps(payload).encode('utf-8')
req = urllib.request.Request(url, data=data, headers=headers, method='POST')

try:
    with urllib.request.urlopen(req, timeout=10) as resp:
        print(resp.read().decode())
except Exception as e:
    print('ERROR:', e)
