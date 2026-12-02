FROM python:3.13-slim
ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1
WORKDIR /app
COPY requirements.txt ./
RUN python -m pip install --no-cache-dir -r requirements.txt
COPY kalshi_bot.py kalshi_api_helpers.py live_18h.py strategy.py strategy.json shared.py v19_control.py preflight.py liquidity.py ./
CMD ["python","-u","live_18h.py"]
