
import json
from http.server import BaseHTTPRequestHandler, HTTPServer

class MockOllamaHandler(BaseHTTPRequestHandler):
    def do_POST(self):
        if self.path == '/api/generate':
            self.send_response(200)
            self.send_header('Content-type', 'application/json')
            self.end_headers()
            
            # The exact JSON schema LangChain expects to receive
            mock_response = {
                "model": "llama3",
                "created_at": "2026-04-16T12:00:00Z",
                "response": "Command: kubectl get pods\nJustification: [MOCK API] Simulating Anecdotes Integration Lab response.",
                "done": True
            }
            self.wfile.write(json.dumps(mock_response).encode('utf-8'))
        else:
            self.send_response(404)
            self.end_headers()

if __name__ == '__main__':
    print("Starting Mock Ollama Server on port 11434...")
    HTTPServer(('0.0.0.0', 11434), MockOllamaHandler).serve_forever()