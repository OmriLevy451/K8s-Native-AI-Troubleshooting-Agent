FROM python:3.10-slim

WORKDIR /app


COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt


COPY agent.py .

CMD ["python", "-u", "agent.py"]python -m venv venv
source venv/bin/activate  # Windows: venv\Scripts\activate
